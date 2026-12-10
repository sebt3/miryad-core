//! Gestion du cycle de vie des sessions interactives — socle commun REST+SSE et Matrix
//! (`src/lymaille/interactive/manager.sdd`).
//!
//! Le `SessionManager` est le **socle commun** que les canaux appellent sans logique propre
//! (DSD `FR-11`, `DEC-6`) : ouvrir (nature portée par le type du contexte, `DEC-28`), envoyer,
//! suivre les événements par le hub, annuler, reprendre, fermer. Une session ne persiste que le
//! `subject` de son utilisateur ; le principal est reconstruit en base à **chaque appel**
//! (`../identity.sdd`, DSD `DEC-3`). Au plus un tour actif par session et par processus
//! (`TurnGate` de `lymaille`, `try_begin` dans `send`) ; aucun conflit inter-processus n'est
//! détecté (`session#DEC-1` de `lymaille`, dernier `save` gagne) — la crate cible un déploiement
//! mono-réplique, plusieurs répliques exigeraient de l'affinité de session. Un tour est une tâche
//! `tokio` **détachée** de la requête qui l'a lancé : fermer le client SSE n'annule pas le tour.
//!
//! L'assemblage (`./assemble.rs`) est refait à **chaque tour** dans la tâche du tour : le jeton
//! `forward` d'un tour n'y vit que pendant ce tour, jamais dans la mémoire du gestionnaire. La
//! colonne `context` de la ligne de session est posée à l'ouverture et **immuable** depuis : le
//! `save` du state par les tours met `state`/`kind`/`updated_at` à jour et ne l'écrit jamais
//! (`DEC-28`).

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use sea_orm::ConnectionTrait;
use sea_orm::sea_query::Alias;
use sea_orm::sea_query::Expr;
use sea_orm::sea_query::ExprTrait;
use sea_orm::sea_query::Query;
use zeroize::Zeroizing;

use ::lymaille::AgentDefinition;
use ::lymaille::AgentKind;
use ::lymaille::AgentRef;
use ::lymaille::AgentStore as _;
use ::lymaille::CancelHandle;
use ::lymaille::ContextStore as _;
use ::lymaille::ContextType;
use ::lymaille::Event;
use ::lymaille::EventKind;
use ::lymaille::EventSink as _;
use ::lymaille::Outcome;
use ::lymaille::Redactor;
use ::lymaille::SessionError;
use ::lymaille::SessionFilter;
use ::lymaille::SessionId;
use ::lymaille::SessionIndex as _;
use ::lymaille::SessionKind;
use ::lymaille::SessionState;
use ::lymaille::SessionStore as _;
use ::lymaille::SessionSummary;
use ::lymaille::ToolsetContext;
use ::lymaille::ToolsetStore as _;
use ::lymaille::TurnGate;
use ::lymaille::TurnId;
use ::lymaille::select_toolsets;

use crate::lymaille::error::LymailleError;
use crate::lymaille::identity::CallerPrincipal;
use crate::lymaille::identity::IdKind;
use crate::lymaille::identity::Identity;
use crate::lymaille::identity::classify;
use crate::lymaille::resource_module::ResourceRegistry;
use crate::lymaille::secret::SecretResolver;
use crate::lymaille::store::LymailleStores;

use super::assemble::AssembleDeps;
#[cfg(feature = "workflow")]
use super::assemble::AssembledSession;
#[cfg(feature = "workflow")]
use super::assemble::assemble_auto_session;
use super::assemble::assemble_session;
use super::event::SessionEventKind;
use super::hub::EventHub;
use super::hub::RelayCommand;
use super::hub::Subscription;

/// Table des sessions, nom complet (`../migration.rs`) — le gestionnaire y pose et relit la
/// colonne `context`, que le store de sessions n'écrit jamais.
const SESSIONS_TABLE: &str = "miryad_lymaille_sessions";
/// Table des contextes privés (`../migration.rs`) — lecture de `context_type` au propriétaire.
const USER_CONTEXTS_TABLE: &str = "miryad_lymaille_user_contexts";
/// Table des contextes du catalogue (`../migration.rs`) — lecture de `context_type`.
const CATALOG_CONTEXTS_TABLE: &str = "miryad_lymaille_catalog_contexts";
/// Table des types de contexte (`../migration.rs`) — nature, agent par défaut, agents autorisés.
const CATALOG_CONTEXT_TYPES_TABLE: &str = "miryad_lymaille_catalog_context_types";

/// Texte de `NotFound` des sessions : absent et invisible rendent le **même** texte, l'existence
/// d'une session d'un autre n'est jamais révélée (`Must not` de `./manager.sdd`).
const SESSION_NOT_FOUND: &str = "session not found";
/// Réponse fixe du `TurnEnded` d'échec d'assemblage : le détail de l'erreur ne sort pas du serveur.
const ASSEMBLY_FAILED_TEXT: &str = "session assembly failed";
/// Texte de `NotFound` des contextes à l'ouverture — même indiscernabilité (absent ou invisible).
const CONTEXT_NOT_FOUND: &str = "context not found";
/// Texte de `Forbidden` d'un agent hors de l'ensemble autorisé du type (`MRD-LYMAILLE-002`,
/// AC-19 de la DSD) — l'agent retenu n'appartient pas à `allowed_agents` ou n'a pas la nature
/// du type.
const AGENT_NOT_ALLOWED: &str = "agent not allowed for this context type";

/// Limites appliquées par le gestionnaire (`Must` de `./manager.sdd` : défauts 8 et 30 min).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Limits {
    /// Plafond de sessions par utilisateur non admin (l'admin est exempté).
    pub max_open_per_user: usize,
    /// Inactivité au-delà de laquelle la session est déchargée de la mémoire (jamais de l'état
    /// persisté). Verrou et déchargement **par processus** (limite mono-réplique de la spec).
    pub idle_ttl: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_open_per_user: 8,
            idle_ttl: Duration::from_mins(30),
        }
    }
}

/// Ce que l'application fournit au gestionnaire : l'attirail d'assemblage (connexion, hub,
/// lecteurs de ressources, secrets, horloge, hôte optionnel, coutures de test), le verrou de
/// tour et les limites.
pub struct ManagerDeps {
    /// Dependances d'assemblage (`./assemble.rs`) — le moteur d'une session est assemblé à chaque
    /// tour avec elles.
    pub assemble: AssembleDeps,
    /// Verrou des tours actifs, partagé par toutes les sessions (`lymaille`).
    pub gate: TurnGate,
    /// Porte de tour **partagée** (`../turn_lock.sdd`, amendement #81 lot 1, DSD `DEC-31`) :
    /// `None` par défaut — porte locale seule, comportement inchangé. L'application y met
    /// `pg_turn_lock(..)` quand la base est PostgreSQL ; `send` prend alors un second permis,
    /// et le jeton de perte de bail de ce permis traverse l'assemblage (`./assemble.rs`).
    pub turn_lock: Option<Arc<dyn ::lymaille::TurnLock>>,
    /// Plafond et déchargement mémoire.
    pub limits: Limits,
}

impl ManagerDeps {
    /// Deps de production : assemblage `AssembleDeps::new`, verrou neuf, porte partagée **absente**
    /// (comportement mono-réplique inchangé), limites par défaut.
    #[must_use]
    pub fn new(
        db: sea_orm::DatabaseConnection,
        readers: Arc<ResourceRegistry>,
        secrets: Arc<dyn SecretResolver>,
        hub: Arc<EventHub>,
    ) -> Self {
        Self {
            assemble: AssembleDeps::new(db, readers, secrets, hub),
            gate: TurnGate::new(),
            turn_lock: None,
            limits: Limits::default(),
        }
    }

    /// Attache la porte de tour partagée (`./manager.sdd`, amendement #81 lot 1) : l'application
    /// y met `pg_turn_lock(..)` de `../turn_lock.sdd` quand la base est PostgreSQL.
    #[must_use]
    pub fn with_turn_lock(mut self, lock: Arc<dyn ::lymaille::TurnLock>) -> Self {
        self.turn_lock = Some(lock);
        self
    }
}

/// La session rendue par `open` et `resume` : identifiant opaque, nature résolue, agent retenu,
/// contexte persisté, et les avis de provenance de la reprise (`OI-8`).
#[derive(Debug, Clone)]
pub struct SessionHandle {
    /// Identifiant opaque de la session (UUID v4 à l'ouverture).
    pub id: SessionId,
    /// Nature résolue à l'ouverture — portée par le type du contexte (`DEC-28`), jamais demandée.
    pub kind: SessionKind,
    /// Agent retenu (`agent` explicite ou `default_agent` du type).
    pub agent_id: String,
    /// Contexte sur lequel la session est ouverte — colonne immuable de la ligne.
    pub context: String,
    /// Avis de provenance de la reprise (empreinte ou version changée) ; vide à l'ouverture.
    pub notices: Vec<String>,
}

/// Mémoire d'une session ouverte : l'anse d'annulation du tour courant (publiée dès que le moteur
/// est assemblé), le drapeau d'annulation demandée avant cette publication, et l'instant du
/// dernier usage pour le déchargement `idle_ttl`.
struct Entry {
    cancel: Mutex<Option<CancelHandle>>,
    cancel_requested: AtomicBool,
    last_used: AtomicU64,
}

impl Entry {
    fn new(now_ms: u64) -> Self {
        Self {
            cancel: Mutex::new(None),
            cancel_requested: AtomicBool::new(false),
            last_used: AtomicU64::new(now_ms),
        }
    }
}

struct Inner {
    deps: ManagerDeps,
    identity: Identity,
    turns: Mutex<Table>,
    /// Sérialisation de [`SessionManager::tick_once`] (`Must` (c) de ./manager.sdd, amendement du
    /// 2026-12-07) : une session épinglée n'est jamais avancée deux fois en parallèle.
    #[cfg(feature = "workflow")]
    advance_lock: tokio::sync::Mutex<()>,
    /// L'anse de la tâche d'avance unique par processus (`Must` (c) de ./manager.sdd) : interrompue
    /// quand le dernier clone du gestionnaire tombe ([`Drop`] ci-dessous) ; `None` sans table des
    /// pilotes ni runtime courant.
    #[cfg(feature = "workflow")]
    advance_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

/// Le dernier clone du gestionnaire tombe : la tâche d'avance est interrompue (`Must` (c) de
/// ./manager.sdd, amendement du 2026-12-07). La tâche s'arrête aussi d'elle-même quand son `Weak`
/// ne se promeut plus — les deux voies convergent vers la même fin.
#[cfg(feature = "workflow")]
impl Drop for Inner {
    fn drop(&mut self) {
        if let Some(handle) = lock(&self.advance_task).take() {
            handle.abort();
        }
    }
}

/// Mémoire des sessions ouvertes de ce processus : entrées par session (annulation, dernier
/// usage), plafond `max_open_per_user` — les sessions fermées ou déchargées ne comptent plus —
/// et marques de fermeture : une session `close`ée rend le même `NotFound` qu'une session absente
/// jusqu'à une `resume` (`Scenario` « fermer libère la session » de ./manager.sdd).
/// Mono-réplique : la table ne dit rien des autres processus (`session#DEC-1` de `lymaille`).
#[derive(Default)]
struct Table {
    by_id: HashMap<SessionId, (String, Arc<Entry>)>,
    closed: HashSet<SessionId>,
}

impl Table {
    /// Enregistre l'usage de la session `id` par `subject` : rend son entrée (créée si needed)
    /// et date son dernier usage.
    fn touch(&mut self, subject: &str, id: &SessionId, now_ms: u64) -> Arc<Entry> {
        let entry = self
            .by_id
            .entry(id.clone())
            .or_insert_with(|| (subject.to_owned(), Arc::new(Entry::new(now_ms))))
            .1
            .clone();
        entry.last_used.store(now_ms, Ordering::SeqCst);
        entry
    }

    /// Nombre de sessions ouvertes en mémoire par `subject` (source du plafond).
    fn count(&self, subject: &str) -> usize {
        self.by_id.values().filter(|entry| entry.0 == subject).count()
    }

    /// Décharge une session de la mémoire (fermeture) et la marque fermée : `send` rend dès lors
    /// le même `NotFound` qu'une session absente, jusqu'à une reprise. L'état persisté demeure.
    fn close(&mut self, id: &SessionId) {
        let _removed: Option<(String, Arc<Entry>)> = self.by_id.remove(id);
        let _closed = self.closed.insert(id.clone());
    }

    /// Une session fermée (non encore reprise) dans ce processus.
    fn is_closed(&self, id: &SessionId) -> bool {
        self.closed.contains(id)
    }

    /// Reprise : la marque de fermeture est levée, la session accepte de nouveau des tours
    /// (l'état persisté relisu la rend disponible « à la demande », ./manager.sdd).
    fn reopen(&mut self, id: &SessionId) {
        let _gone = self.closed.remove(id);
    }

    /// Déchargement `idle_ttl` : les sessions inactives depuis le plafond quittent la mémoire,
    /// jamais un tour en cours (`Must` de `./manager.sdd` ; verrou et déchargement par
    /// processus — limite mono-réplique). Amendement du 2026-12-07 (`Must` (b)) : une session
    /// **épinglée** est exempte en plus ; les sessions déchargées sont rendues, pour que
    /// l'appelant oublie leur pilote (`forget`).
    fn sweep(
        &mut self,
        gate: &TurnGate,
        now_ms: u64,
        idle_ttl_ms: u64,
        is_pinned: &dyn Fn(&SessionId) -> bool,
    ) -> Vec<SessionId> {
        let mut dechargees = Vec::new();
        self.by_id.retain(|id, (_, entry)| {
            let idle_ms = now_ms.saturating_sub(entry.last_used.load(Ordering::SeqCst));
            if idle_ms < idle_ttl_ms || gate.is_active(id) || is_pinned(id) {
                return true;
            }
            dechargees.push(id.clone());
            false
        });
        dechargees
    }
}

/// Gestionnaire des sessions interactives (`./manager.sdd`) — `Clone` : tous les clones partagent
/// la mémoire des sessions ouvertes et le verrou des tours.
#[derive(Clone)]
pub struct SessionManager {
    inner: Arc<Inner>,
}

impl SessionManager {
    /// Attache un gestionnaire aux dépendances fournies. Le hub géré reçoit ici le branchement
    /// des commandes du relais (`EventHub::on_command`, amendement #81 lot 2 de ./manager.sdd) :
    /// `Cancel`/`Close` reçus d'une autre réplique s'exécutent localement sans cloisonnement
    /// supplémentaire — le cloisonnement a été fait par la réplique qui a reçu la requête.
    #[must_use]
    pub fn new(deps: ManagerDeps) -> Self {
        let identity = Identity::new(deps.assemble.db.clone());
        let hub = Arc::clone(&deps.assemble.hub);
        let inner = Arc::new(Inner {
            deps,
            identity,
            turns: Mutex::new(Table::default()),
            #[cfg(feature = "workflow")]
            advance_lock: tokio::sync::Mutex::new(()),
            #[cfg(feature = "workflow")]
            advance_task: Mutex::new(None),
        });
        // `Weak` : le hub tient le gestionnaire par sa couture de commandes, le gestionnaire
        // tient le hub par ses deps — un `Arc` ici serait un cycle.
        let weak = Arc::downgrade(&inner);
        hub.on_command(Arc::new(move |command: RelayCommand| {
            if let Some(inner) = weak.upgrade() {
                apply_relay_command(&inner, command);
            }
        }));
        // Amendement du 2026-12-07 (`Must` (c)) : la tâche d'avance unique par processus — sans
        // table des pilotes ni runtime courant, aucune tâche n'est lancée.
        #[cfg(feature = "workflow")]
        spawn_advance(&inner);
        Self { inner }
    }

    /// Ouvre une session sur le contexte `context` (arbitrage `DEC-28` : l'utilisateur choisit un
    /// contexte, pas un agent parmi N) — voir le `Must` de `./manager.sdd`.
    ///
    /// # Errors
    ///
    /// [`LymailleError::Forbidden`] (`agent not allowed for this context type`,
    /// `too many open sessions`, principal inconnu), [`LymailleError::NotFound`] (contexte
    /// invisible, agent insoluble — textes indiscernables), [`LymailleError::InvalidDefinition`]
    /// (contexte hôte sans agent explicite, `Config` sur `H_…`, type inutilisable).
    pub async fn open(
        &self,
        subject: &str,
        context: &str,
        agent: Option<&str>,
    ) -> Result<SessionHandle, LymailleError> {
        let caller = self.principal(subject).await?;
        let stores = self.stores(subject);
        // Résolution (`DEC-28`) : la nature vient du TYPE du contexte, l'agent retenu est
        // l'agent explicite sinon le défaut du type ; un contexte hôte `H_…` exige un agent
        // de travail explicite, aucun type n'étant en table.
        let (kind, agent_id, definition) = match classify(context)? {
            IdKind::Host => {
                let Some(agent) = agent else {
                    return Err(LymailleError::InvalidDefinition(
                        "host sessions need an explicit agent".to_string(),
                    ));
                };
                self.host_context_exists(&caller, context).await?;
                let definition = self.resolve_agent(&stores, agent).await?;
                if definition.kind() != AgentKind::Work {
                    return Err(LymailleError::InvalidDefinition(
                        "host contexts do not open config sessions".to_string(),
                    ));
                }
                (SessionKind::Work, agent.to_owned(), definition)
            }
            kind @ (IdKind::Catalog | IdKind::Private) => {
                self.resolve_type_start(&stores, &caller, kind, context, agent)
                    .await?
            }
        };
        // Plafond de sessions ouvertes en mémoire (l'admin est exemptée).
        if !caller.is_admin
            && lock(&self.inner.turns).count(subject) >= self.inner.deps.limits.max_open_per_user
        {
            return Err(LymailleError::Forbidden("too many open sessions".to_string()));
        }
        let versions = self.toolset_versions(&stores, &definition, context).await?;
        let id = SessionId::new(uuid::Uuid::new_v4().to_string())
            .ok_or_else(|| LymailleError::Store("generated session identifier was rejected".to_string()))?;
        let state = SessionState::new(
            id.clone(),
            AgentRef::new(definition.id(), definition.fingerprint()),
            context,
            versions,
            self.inner.deps.assemble.clock.now(),
        )
        .with_kind(kind);
        stores.sessions().save(&state).await.map_err(from_session)?;
        // La colonne `context` est posée ici et nulle part ailleurs : le `save` du state par
        // les tours ne l'écrit jamais (`DEC-28`).
        self.stamp_context(subject, &id, context).await?;
        self.inner.deps.assemble.hub.register(&id, subject);
        self.touch(subject, &id);
        Ok(SessionHandle {
            id,
            kind,
            agent_id,
            context: context.to_owned(),
            notices: Vec::new(),
        })
    }

    /// Lance le tour `text` de la session `id` en tâche détachée ; le jeton `forward` ne vit que
    /// pendant ce tour. Délègue au chemin partagé [`start_turn`](Self::start_turn) avec le jeton
    /// interactif et aucun watcher (`Must` (d) de ./manager.sdd : `send` et `send_auto` partagent
    /// un même chemin interne).
    ///
    /// # Errors
    ///
    /// [`LymailleError::NotFound`] (session absente ou d'un autre), [`LymailleError::Conflict`]
    /// (`turn active`).
    pub async fn send(
        &self,
        subject: &str,
        id: &SessionId,
        text: String,
        token: Option<Zeroizing<String>>,
    ) -> Result<(), LymailleError> {
        self.start_turn(subject, id, text, token, None).await
    }

    /// Lance un tour automatique demandé par des watchers (`Must` (d) de ./manager.sdd, case H4) :
    /// le message fixe des watchers (`text`) et les identifiants des demandeurs (`watchers`).
    /// Délègue au chemin partagé [`start_turn`](Self::start_turn) avec le jeton `None` et
    /// `watchers` — `AutoTurnStarted` est publié après les permis et avant la tâche détachée. Une
    /// session fermée ou absente rend `NotFound` et son pilote est oublié ; un tour actif abandonne
    /// la demande (`Conflict`, trace à message fixe — la source se redéclenchera).
    ///
    /// # Errors
    ///
    /// [`LymailleError::NotFound`] (session absente, fermée ou d'un autre),
    /// [`LymailleError::Forbidden`] (principal inconnu), [`LymailleError::Conflict`] (`turn active`).
    #[cfg(feature = "workflow")]
    pub(crate) async fn send_auto(
        &self,
        subject: &str,
        id: &SessionId,
        text: String,
        watchers: Vec<String>,
    ) -> Result<(), LymailleError> {
        match self.start_turn(subject, id, text, None, Some(watchers)).await {
            Ok(()) => Ok(()),
            // Session fermée ou absente : le `NotFound` indiscernable, et le pilote est oublié de
            // la table (épinglage compris).
            Err(error @ LymailleError::NotFound(_)) => {
                forget_pilot(&self.inner, id);
                Err(error)
            }
            // Tour actif : la demande est abandonnée — la source se redéclenchera (le watcher reste
            // armé) ; trace à message fixe, sans contenu.
            Err(error @ LymailleError::Conflict(_)) => {
                warn_auto_turn_abandoned();
                Err(error)
            }
            // Toute autre erreur remonte telle quelle ; le pilote reste en place.
            Err(other) => Err(other),
        }
    }

    /// Chemin interne partagé par [`send`](Self::send) et [`send_auto`](Self::send_auto)
    /// (`Must` (d) de ./manager.sdd) : seuls l'origine du jeton (`None` pour un tour automatique)
    /// et l'assemblage diffèrent. `watchers` à `Some` désigne un tour automatique : `AutoTurnStarted`
    /// est publié après les permis (porte locale, puis partagée) et **avant** la tâche détachée —
    /// jamais après un `Conflict` — et la tâche est assemblée par
    /// [`assemble_auto_session`](super::assemble::assemble_auto_session) (jeton `None`).
    ///
    /// # Errors
    ///
    /// [`LymailleError::NotFound`] (session absente, fermée ou d'un autre),
    /// [`LymailleError::Forbidden`] (principal inconnu), [`LymailleError::Conflict`] (`turn active`).
    // manager.sdd (`Must` (d)) : le chemin partagé `send`/`send_auto` suit la spec dans l'ordre
    // cloisonnement → session fermée → permis locaux → permis partagés → publication de
    // `AutoTurnStarted` → tâche détachée ; le découper en sous-fonctions masquerait l'ordre du
    // contrat (précédent `assemble.rs` `assemble_with`).
    #[allow(
        clippy::too_many_lines,
        reason = "manager.sdd Must (d) : le chemin partagé suit l'ordre du contrat, le découper masquerait l'ordre"
    )]
    async fn start_turn(
        &self,
        subject: &str,
        id: &SessionId,
        text: String,
        token: Option<Zeroizing<String>>,
        watchers: Option<Vec<String>>,
    ) -> Result<(), LymailleError> {
        let caller = self.principal(subject).await?;
        let state = self.readable(subject, id).await?;
        // Session fermée par `close` et non encore reprise : le même `NotFound` indiscernable
        // qu'une session absente (`Scenario` « fermer libère la session » de ./manager.sdd).
        if lock(&self.inner.turns).is_closed(id) {
            return Err(LymailleError::NotFound(SESSION_NOT_FOUND.to_string()));
        }
        let permit = match self.inner.deps.gate.try_begin(id.clone()) {
            Ok(permit) => permit,
            Err(SessionError::TurnActive(_)) => {
                return Err(LymailleError::Conflict("turn active".to_string()));
            }
            Err(other) => return Err(from_session(other)),
        };
        // Porte partagée (`Must` amendé de `./manager.sdd`, issue #81 lot 1) : second permis,
        // pris **après** le permis local et tenu comme lui jusqu'à la fin du tour. Un conflit
        // de l'autre réplique relâche aussitôt le permis local et répond comme en local ;
        // toute autre panne de la porte remonte par `from_session` (retryable).
        let shared = match self.inner.deps.turn_lock.as_ref() {
            None => None,
            Some(lock) => match lock.try_begin(id.clone()).await {
                Ok(shared) => Some(shared),
                Err(SessionError::TurnActive(_)) => {
                    drop(permit);
                    return Err(LymailleError::Conflict("turn active".to_string()));
                }
                Err(other) => {
                    drop(permit);
                    return Err(from_session(other));
                }
            },
        };
        // Le jeton de perte de bail du permis partagé traverse l'assemblage : le `TurnRunner`
        // partage ce bail au lieu de reprendre un second verrou (`./assemble.rs`).
        let lease = shared.as_ref().map(::lymaille::TurnPermit::lost);
        // Tour automatique (`Must` (d)) : `AutoTurnStarted` est publié après les permis — jamais
        // après un `Conflict` — et avant la tâche détachée ; les watchers du rapport nomment les
        // demandeurs.
        if let Some(watchers) = &watchers {
            publier_auto_turn_demarre(&self.inner, id, watchers);
        }
        let entry = self.touch(subject, id);
        // L'entrée repart vierge d'annulation : l'anse du tour précédent n'a plus de prise,
        // le drapeau attend une annulation arrivée avant la publication de l'anse du tour.
        *lock(&entry.cancel) = None;
        entry.cancel_requested.store(false, Ordering::SeqCst);
        let kind = state.kind();
        let agent_id = state.agent().name().to_owned();
        // Rang du tour tenté, comme le `TurnRunner` le numérote (dernier rang de signaux + 1) :
        // il sert au `TurnEnded` d'échec d'assemblage (amendement du 2026-12-03, case A7).
        let turn = state
            .signals()
            .keys()
            .next_back()
            .map_or(TurnId::new(1), |last| last.next());
        let inner = Arc::clone(&self.inner);
        let session = id.clone();
        #[cfg(feature = "workflow")]
        let auto = watchers.is_some();
        // Le tour est une tâche **détachée** : ni la requête ni l'abonné SSE ne l'annulent ;
        // les deux permis du verrou meurent avec elle (`Must` de `./manager.sdd`). Le jeton
        // `forward` ne vit que dans cette tâche, jamais dans la mémoire du gestionnaire. Un tour
        // automatique s'assemble avec le jeton `None` (`Must` (d)).
        tokio::spawn(async move {
            let permis_local = permit;
            let permis_partage = shared;
            let mut assembled = {
                #[cfg(feature = "workflow")]
                let result = if auto {
                    assemble_auto_session(&inner.deps.assemble, &caller, kind, &agent_id, &session, lease)
                        .await
                } else {
                    assemble_session(
                        &inner.deps.assemble,
                        &caller,
                        kind,
                        &agent_id,
                        &session,
                        token,
                        lease,
                    )
                    .await
                };
                #[cfg(not(feature = "workflow"))]
                let result = assemble_session(
                    &inner.deps.assemble,
                    &caller,
                    kind,
                    &agent_id,
                    &session,
                    token,
                    lease,
                )
                .await;
                match result {
                    Ok(assembled) => assembled,
                    Err(error) => {
                        // Le détail reste dans la trace serveur ; le client ne voit que le texte fixe.
                        tracing::warn!(error = %error, "lymaille manager: assembly failed, turn abandoned");
                        // Le tour est fini : les permis sont rendus **avant** de l'annoncer, pour
                        // qu'un client qui répond à `TurnEnded` ne soit pas refusé « turn active ».
                        drop(permis_partage);
                        drop(permis_local);
                        let at = inner.deps.assemble.clock.now();
                        inner.deps.assemble.hub.emit(Event::new(
                            session.clone(),
                            at,
                            EventKind::TurnEnded {
                                turn,
                                outcome: Outcome::Failed,
                                response: ASSEMBLY_FAILED_TEXT.to_owned(),
                            },
                        ));
                        return;
                    }
                }
            };
            *lock(&entry.cancel) = Some(assembled.cancel().clone());
            if entry.cancel_requested.load(Ordering::SeqCst) {
                assembled.cancel().cancel();
            }
            match assembled.run_turn(&text).await {
                Ok(output) => {
                    tracing::debug!(outcome = ?output.outcome(), "lymaille manager: turn ended");
                }
                Err(error) => {
                    tracing::warn!(error = %error, "lymaille manager: turn failed");
                }
            }
            // Fin de tour (`Must` (a) de ./manager.sdd, amendement du 2026-12-07) : la portée du
            // pilote est effacée puis l'épinglage rafraîchi, quelle qu'ait été l'issue.
            #[cfg(feature = "workflow")]
            refresh_pin(&inner, &session, &assembled);
        });
        Ok(())
    }

    /// Abonnement aux événements de la session, après cloisonnement. Vaut
    /// [`subscribe_from`](Self::subscribe_from) sans curseur (amendement #81 lot 3 de
    /// ./manager.sdd).
    ///
    /// # Errors
    ///
    /// [`LymailleError::NotFound`] (session absente ou d'un autre).
    pub async fn subscribe(&self, subject: &str, id: &SessionId) -> Result<Subscription, LymailleError> {
        self.subscribe_from(subject, id, None).await
    }

    /// Abonnement avec reprise après un curseur du journal, après cloisonnement (amendement #81
    /// lot 3 de ./manager.sdd) : cloisonne comme [`subscribe`](Self::subscribe) puis délègue à
    /// [`EventHub::subscribe_from`] (./hub.sdd). Le cloisonnement est vérifié **avant** toute
    /// lecture du journal : une session d'un autre `subject` rend le même `NotFound`
    /// indiscernable, sans révéler l'existence d'un journal.
    ///
    /// # Errors
    ///
    /// [`LymailleError::NotFound`] (session absente ou d'un autre) ; [`LymailleError::Store`]
    /// (`MRD-LYMAILLE-009`) si la lecture du journal de reprise échoue.
    pub async fn subscribe_from(
        &self,
        subject: &str,
        id: &SessionId,
        after: Option<u64>,
    ) -> Result<Subscription, LymailleError> {
        self.principal(subject).await?;
        self.readable(subject, id).await?;
        self.inner
            .deps
            .assemble
            .hub
            .subscribe_from(subject, id, after)
            .await
    }

    /// Le hub du gestionnaire porte-t-il un journal ? Interne à la crate, pour la ligne `id:` du
    /// flux SSE (curseur vs compteur de connexion — amendement du 2026-11-14 de ../http/sse.sdd,
    /// issue #81 lot 3).
    #[must_use]
    pub(crate) fn has_journal(&self) -> bool {
        self.inner.deps.assemble.hub.has_journal()
    }

    /// Annule (coopérativement) le tour actif ; `true` si un tour était actif **ici**.
    /// Amendement #81 lot 2 : l'annulation est aussi relayée aux autres répliques — un tour
    /// ailleurs n'est pas visible d'ici ; dans ce cas la valeur rendue reste `false` et vaut
    /// « annulation demandée » (./manager.sdd).
    ///
    /// # Errors
    ///
    /// [`LymailleError::NotFound`] (session absente ou d'un autre).
    pub async fn cancel(&self, subject: &str, id: &SessionId) -> Result<bool, LymailleError> {
        self.principal(subject).await?;
        self.readable(subject, id).await?;
        let active = self.inner.deps.gate.is_active(id);
        if active {
            self.signal(id);
        }
        self.inner.deps.assemble.hub.request_cancel(id);
        Ok(active)
    }

    /// Reprend une session persistée : état relu via le store, avis de provenance rendus.
    ///
    /// # Errors
    ///
    /// [`LymailleError::NotFound`] (session absente, invisible, ou sans colonne `context`), puis
    /// les erreurs de l'assemblage de la reprise.
    pub async fn resume(&self, subject: &str, id: &SessionId) -> Result<SessionHandle, LymailleError> {
        let caller = self.principal(subject).await?;
        let state = self.readable(subject, id).await?;
        // La colonne `context` de la ligne est la source du contexte rendu ; une ligne qui n'en
        // porte pas (session d'avant le lot 2 — garde) est un `NotFound` indiscernable.
        let context = self
            .read_context_column(subject, id)
            .await?
            .ok_or_else(|| LymailleError::NotFound(SESSION_NOT_FOUND.to_string()))?;
        let kind = state.kind();
        let agent_id = state.agent().name().to_owned();
        // La restauration proprement dite est celle de `lymaille` (`restore_session` sous
        // l'assemblage) : les avis de provenance remontent à l'appelant, la reprise continue.
        let assembled = assemble_session(
            &self.inner.deps.assemble,
            &caller,
            kind,
            &agent_id,
            id,
            None,
            None,
        )
        .await?;
        self.inner.deps.assemble.hub.register(id, subject);
        // Une session fermée que l'on reprend est rouverte : la marque de fermeture est levée,
        // les tours sont de nouveau acceptés (l'état relisu est seul juge de sa disponibilité).
        lock(&self.inner.turns).reopen(id);
        self.touch(subject, id);
        Ok(SessionHandle {
            id: id.clone(),
            kind,
            agent_id,
            context,
            notices: assembled.notices().to_vec(),
        })
    }

    /// Ferme la session : annule un tour actif, ferme le hub, décharge la mémoire et la marque
    /// fermée — `send` rend dès lors le même `NotFound` qu'une session absente, jusqu'à une
    /// `resume`. L'état persisté demeure (la purge est `../store/purge.sdd`). Silencieuse sur
    /// session inconnue. Amendement #81 lot 2 : la fermeture est aussi relayée aux autres
    /// répliques (sans relais : sans effet). Amendement du 2026-12-07 (`Must` (b)) : le pilote de
    /// la session est oublié de la table, épinglage compris.
    pub async fn close(&self, subject: &str, id: &SessionId) {
        if self.principal(subject).await.is_err() || self.readable(subject, id).await.is_err() {
            tracing::debug!("lymaille manager: close on an unknown or invisible session");
            return;
        }
        if self.inner.deps.gate.is_active(id) {
            self.signal(id);
        }
        self.inner.deps.assemble.hub.close(id);
        lock(&self.inner.turns).close(id);
        forget_pilot(&self.inner, id);
        self.inner.deps.assemble.hub.request_close(id);
    }

    /// Résumés expurgés (titre masqué) des sessions de `subject` selon le filtre.
    ///
    /// # Errors
    ///
    /// [`LymailleError::Forbidden`] (principal inconnu), [`LymailleError::Store`] (panne d'index).
    pub async fn list(
        &self,
        subject: &str,
        filter: &SessionFilter,
    ) -> Result<Vec<SessionSummary>, LymailleError> {
        self.principal(subject).await?;
        let stores = self.stores(subject);
        let ids = stores.session_index().list(filter).await.map_err(from_session)?;
        let mut summaries = Vec::new();
        for id in ids {
            if let Some(state) = stores.sessions().load(&id).await.map_err(from_session)? {
                // Résumés expurgés : le titre passe par le `Redactor` (`from_state`).
                summaries.push(SessionSummary::from_state(&state, &Redactor::new()));
            }
        }
        Ok(summaries)
    }

    /// La session `id` est-elle épinglée dans la table des pilotes ? (`Must` (a) de
    /// ./manager.sdd, amendement du 2026-12-07) — sans table de délégation, jamais. Consommée par
    /// l'indicateur `armed` de ../http/routes.sdd (case H7).
    #[cfg(feature = "workflow")]
    #[must_use]
    pub(crate) fn is_pinned(&self, id: &SessionId) -> bool {
        is_pinned_here(&self.inner, id)
    }

    /// Une avance de la délégation (`Must` (c) de ./manager.sdd, amendement du 2026-12-07) :
    /// (1) `maintenant` de l'horloge du gestionnaire ; (2) `expire` — les épinglages atteints de
    /// `max_pin_duration` sont désépinglés, leur pilote reste jusqu'au déchargement ; (3) chaque
    /// session épinglée est avancée (`DelegationDriver::tick`) — une erreur de `tick` laisse une
    /// trace `warn` à message fixe et passe à la session suivante ; chaque watcher désarmé du
    /// rapport est publié (`WatcherDisarmed`) ; le tour automatique du rapport est lancé
    /// ([`send_auto`](Self::send_auto)) sous le sujet de la session et compte dans le nombre de
    /// tours **démarrés** (`Must` (d), case H4) — `NotFound` et `Forbidden` oublient le pilote,
    /// `Conflict` est déjà tracé ; un pilote qui n'est plus armé est désépinglé. Sérialisée par le
    /// verrou async du gestionnaire : une session épinglée n'est jamais avancée deux fois en
    /// parallèle. Sans table des pilotes, inert.
    ///
    /// Rend le nombre de tours automatiques **démarrés** par cette avance (`send_auto` a rendu
    /// `Ok`).
    #[cfg(feature = "workflow")]
    pub(crate) async fn tick_once(&self) -> usize {
        let _garde = self.inner.advance_lock.lock().await;
        let Some(table) = self.inner.deps.assemble.delegation.as_ref() else {
            return 0;
        };
        let maintenant = self.inner.deps.assemble.clock.now();
        // (2) Les épinglages expirés sont désépinglés ; leur pilote reste jusqu'au déchargement.
        let _expires = table.expire(maintenant);
        let mut demarres = 0usize;
        // (3) Les sessions épinglées sont avancées, une par une.
        for (id, entree) in table.pinned() {
            let Ok(rapport) = entree
                .driver
                .tick(maintenant, self.inner.deps.gate.is_active(&id))
            else {
                tracing::warn!("lymaille manager: delegation tick failed, session skipped");
                continue;
            };
            for watcher in &rapport.disarmed {
                publier_watcher_desarme(&self.inner, &id, watcher);
            }
            // Case H4 (`Must` (d)) : le tour automatique du rapport est lancé sous le sujet de la
            // session ; `NotFound` et `Forbidden` oublient le pilote, `Conflict` est déjà tracé
            // par `send_auto`, toute autre erreur laisse le pilote en place.
            if let Some(auto_turn) = rapport.auto_turn {
                match self
                    .send_auto(&entree.subject, &id, auto_turn.text, auto_turn.watchers)
                    .await
                {
                    Ok(()) => demarres = demarres.saturating_add(1),
                    Err(LymailleError::NotFound(_) | LymailleError::Forbidden(_)) => {
                        table.forget(&id);
                    }
                    Err(_) => {}
                }
            }
            if !entree.driver.is_armed() {
                table.unpin(&id);
            }
        }
        demarres
    }

    // ── Aides internes ──────────────────────────────────────────────────────

    /// Principal relu en base à cet appel ; un compte retiré entre deux appels échoue l'appel
    /// (`Must` : `UnknownSubject` → `Forbidden`).
    async fn principal(&self, subject: &str) -> Result<CallerPrincipal, LymailleError> {
        self.inner
            .identity
            .resolve(subject)
            .await
            .map_err(|error| match error {
                LymailleError::UnknownSubject => {
                    LymailleError::Forbidden("no local account for this session subject".to_string())
                }
                other => other,
            })
    }

    /// Stores liés au `subject`, hôte compris (résolution `H_…` des contextes à l'assemblage).
    fn stores(&self, subject: &str) -> LymailleStores {
        let stores = LymailleStores::new(self.inner.deps.assemble.db.clone(), subject.to_owned());
        match &self.inner.deps.assemble.host {
            Some(host) => stores.with_host(Arc::clone(host)),
            None => stores,
        }
    }

    /// Cloisonnement : la ligne (state) de la session lue par le store indexé `(subject, id)` —
    /// absente comme tenue par un autre rend le même `NotFound` (`Must not` de la spec).
    async fn readable(&self, subject: &str, id: &SessionId) -> Result<SessionState, LymailleError> {
        self.stores(subject)
            .sessions()
            .load(id)
            .await
            .map_err(from_session)?
            .ok_or_else(|| LymailleError::NotFound(SESSION_NOT_FOUND.to_string()))
    }

    /// Contexte d'un identifiant `H_…` : rendu par l'hôte pour ce principal ; absent comme
    /// hôte inexistant est le même `NotFound` indiscernable (`host.sdd`, échec fermé).
    async fn host_context_exists(
        &self,
        caller: &CallerPrincipal,
        context: &str,
    ) -> Result<(), LymailleError> {
        // Échec fermé (`host.sdd`) : hôte absent, `None` ou `Err` rendent le même `NotFound`.
        let found = match &self.inner.deps.assemble.host {
            Some(host) => host.resolve_context(context, caller).await.unwrap_or_default(),
            None => None,
        };
        if found.is_none() {
            return Err(LymailleError::NotFound(CONTEXT_NOT_FOUND.to_string()));
        }
        Ok(())
    }

    /// Résolution (`DEC-28` révisé le 2026-11-05) d'un contexte non hôte pour `open` : référence
    /// visible du type, `ContextType` amont (colonne `active`) et colonne `allowed_agents`,
    /// `lymaille::resolve_start` contre le catalogue d'agents (0.2.0), agent retenu et nature de
    /// la session. Référence absente ou type inexistant/inutilisable :
    /// `InvalidDefinition("context has no usable type")` ; type sans défaut sans agent explicite :
    /// `InvalidDefinition("agent required: the context type has no default agent")` ; agent hors
    /// de l'ensemble autorisé ou de nature incompatible avec le `session_kind` du type :
    /// `Forbidden`.
    async fn resolve_type_start(
        &self,
        stores: &LymailleStores,
        caller: &CallerPrincipal,
        kind: IdKind,
        context: &str,
        agent: Option<&str>,
    ) -> Result<(SessionKind, String, AgentDefinition), LymailleError> {
        let reference = self.visible_context_type(caller, kind, context).await?;
        let Some(reference) = reference else {
            return Err(LymailleError::InvalidDefinition(
                "context has no usable type".to_string(),
            ));
        };
        let Some((context_type, allowed)) = self.context_type(&reference).await? else {
            return Err(LymailleError::InvalidDefinition(
                "context has no usable type".to_string(),
            ));
        };
        // `lymaille::resolve_start` (0.2.0) : le `default_agent` du type résolu contre le
        // catalogue d'agents — introuvable, sous-agent ou nature incohérente avec le
        // `session_kind` du type → `InvalidDefinition`. Un type sans défaut ne résout
        // rien et le catalogue n'est pas lu.
        let start = ::lymaille::resolve_start(&context_type, &stores.agents())
            .await
            .map_err(|error| match error {
                ::lymaille::ToolsetsError::Store(text) => LymailleError::Store(text),
                other => LymailleError::InvalidDefinition(other.to_string()),
            })?;
        let agent_id = match agent.or_else(|| context_type.default_agent()) {
            Some(agent) => agent.to_owned(),
            None => {
                return Err(LymailleError::InvalidDefinition(
                    "agent required: the context type has no default agent".to_string(),
                ));
            }
        };
        if !allowed.iter().any(|allowed| allowed == &agent_id) {
            return Err(LymailleError::Forbidden(AGENT_NOT_ALLOWED.to_string()));
        }
        // L'agent retenu : le défaut déjà résolu par `resolve_start` (catalogue vérifié), un
        // agent explicite relu pour ce principal. Un `start` `None` équivaut à l'absence de
        // `default_agent` : atteint plus haut par le refus « agent required ».
        let definition = match (agent, start) {
            (Some(_), _) => self.resolve_agent(stores, &agent_id).await?,
            (None, Some(target)) => target.agent().clone(),
            (None, None) => {
                return Err(LymailleError::InvalidDefinition(
                    "agent required: the context type has no default agent".to_string(),
                ));
            }
        };
        // Nature (`DEC-28` révisé) : le `session_kind` du type quand il en porte un — la nature
        // de l'agent doit l'égaler — sinon la nature de l'agent résolu. Les `Sub` (et toute
        // nature amont inconnue d'ici) ne sont pas des natures de session interactive
        // (`Must not`).
        let kind = match context_type.session_kind() {
            Some(kind @ (SessionKind::Work | SessionKind::Config)) => {
                if definition.kind() != agent_kind_of(kind) {
                    return Err(LymailleError::Forbidden(AGENT_NOT_ALLOWED.to_string()));
                }
                kind
            }
            Some(_) | None => match definition.kind() {
                AgentKind::Work => SessionKind::Work,
                AgentKind::Config => SessionKind::Config,
                _ => {
                    return Err(LymailleError::Forbidden(AGENT_NOT_ALLOWED.to_string()));
                }
            },
        };
        Ok((kind, agent_id, definition))
    }

    /// Visibilité du contexte et colonne `context_type` de sa ligne : `G_…` du catalogue
    /// (public), sinon la table privée de l'appelant — un contexte d'un autre est un `NotFound`
    /// indiscernable.
    async fn visible_context_type(
        &self,
        caller: &CallerPrincipal,
        kind: IdKind,
        context: &str,
    ) -> Result<Option<String>, LymailleError> {
        let mut select = Query::select();
        select
            .column(Alias::new("context_type"))
            .from(Alias::new(if kind == IdKind::Catalog {
                CATALOG_CONTEXTS_TABLE
            } else {
                USER_CONTEXTS_TABLE
            }))
            .and_where(Expr::col(Alias::new("name")).eq(context));
        if kind == IdKind::Private {
            select.and_where(Expr::col(Alias::new("owner_id")).eq(caller.user_id));
        }
        let row = self
            .inner
            .deps
            .assemble
            .db
            .query_one(&select)
            .await
            .map_err(|error| LymailleError::Store(crate::lymaille::store::db_text(&error)))?;
        let Some(row) = row else {
            return Err(LymailleError::NotFound(CONTEXT_NOT_FOUND.to_string()));
        };
        row.try_get::<Option<String>>("", "context_type")
            .map_err(|error| LymailleError::Store(crate::lymaille::store::db_text(&error)))
    }

    /// Ligne du type de contexte (`DEC-28` révisé le 2026-11-05) : le `ContextType` amont (colonne
    /// `active`), qui porte la nature (`session_kind`) et l'agent par défaut (`default_agent`),
    /// plus la colonne miryad `allowed_agents`. Ligne absente, `active` nul ou JSON illisible —
    /// type inexistant ou inutilisable : `Ok(None)`, le refus « aucun type exploitable » est posé
    /// par l'appelant.
    async fn context_type(&self, name: &str) -> Result<Option<(ContextType, Vec<String>)>, LymailleError> {
        let select = Query::select()
            .columns([Alias::new("active"), Alias::new("allowed_agents")])
            .from(Alias::new(CATALOG_CONTEXT_TYPES_TABLE))
            .and_where(Expr::col(Alias::new("name")).eq(name))
            .to_owned();
        let row = self
            .inner
            .deps
            .assemble
            .db
            .query_one(&select)
            .await
            .map_err(|error| LymailleError::Store(crate::lymaille::store::db_text(&error)))?;
        let Some(row) = row else { return Ok(None) };
        let db_text = |error: sea_orm::DbErr| LymailleError::Store(crate::lymaille::store::db_text(&error));
        let active: Option<serde_json::Value> = row.try_get("", "active").map_err(db_text)?;
        let Some(brute) = active.filter(|version| !version.is_null()) else {
            return Ok(None);
        };
        let Ok(context_type) = serde_json::from_value::<ContextType>(brute) else {
            return Ok(None);
        };
        let allowed: serde_json::Value = row.try_get("", "allowed_agents").map_err(db_text)?;
        let allowed: Vec<String> = allowed.as_array().map_or_else(Vec::new, |values| {
            values
                .iter()
                .filter_map(serde_json::Value::as_str)
                .map(str::to_owned)
                .collect()
        });
        Ok(Some((context_type, allowed)))
    }

    /// Définition de l'agent relue pour ce principal (privé ou catalogue) ; insoluble : le même
    /// `NotFound` indiscernable qu'un contexte invisible (`Raises` de `open`).
    async fn resolve_agent(
        &self,
        stores: &LymailleStores,
        agent_id: &str,
    ) -> Result<AgentDefinition, LymailleError> {
        stores
            .agents()
            .get_agent(agent_id)
            .await
            .map_err(|error| match error {
                ::lymaille::AgentsError::Store(text) => LymailleError::Store(text),
                other => LymailleError::InvalidDefinition(other.to_string()),
            })?
            .ok_or_else(|| LymailleError::NotFound(CONTEXT_NOT_FOUND.to_string()))
    }

    /// Versions effectives des toolsets **actifs** de la session — l'état initial posé à
    /// l'ouverture porte les mêmes versions que l'assemblage, la reprise du premier tour
    /// n'émet donc aucun avis fantôme. `DEC-32` : les toolsets sont la liste du contexte lié,
    /// restreinte pour un sous-agent par `select_toolsets` (`lymaille` 0.4.0) — la définition de
    /// `Work` ou `Config` n'en porte pas ; la sélection est celle de
    /// `./assemble.rs::resolve_scope`, sans restriction étendue : les noms hors liste sont ignorés
    /// ici comme à l'assemblage.
    async fn toolset_versions(
        &self,
        stores: &LymailleStores,
        definition: &AgentDefinition,
        context: &str,
    ) -> Result<BTreeMap<String, String>, LymailleError> {
        let contexte = if context.is_empty() {
            None
        } else {
            stores
                .contexts()
                .get_context(context)
                .await
                .map_err(from_toolsets)?
        };
        let selection = if let Some(contexte) = &contexte {
            select_toolsets(contexte, definition)
        } else {
            let vide = ToolsetContext::new("empty".to_owned(), ::lymaille::ContextLevel::Session)
                .map_err(from_toolsets)?;
            select_toolsets(&vide, definition)
        };
        let mut versions = BTreeMap::new();
        for name in selection.names() {
            let toolset = stores
                .toolsets()
                .get_active(name)
                .await
                .map_err(from_toolsets)?
                .ok_or_else(|| LymailleError::NotFound(format!("unknown toolset: {name}")))?;
            let _entered: Option<String> = versions.insert(name.to_owned(), toolset.version().to_string());
        }
        Ok(versions)
    }

    /// Pose la colonne `context` de la ligne (immuable depuis l'ouverture — `DEC-28`).
    async fn stamp_context(&self, subject: &str, id: &SessionId, context: &str) -> Result<(), LymailleError> {
        let update = Query::update()
            .table(Alias::new(SESSIONS_TABLE))
            .values([(Alias::new("context"), Expr::val(context.to_owned()))])
            .and_where(Expr::col(Alias::new("subject")).eq(subject))
            .and_where(Expr::col(Alias::new("session_id")).eq(id.as_str()))
            .to_owned();
        self.inner
            .deps
            .assemble
            .db
            .execute(&update)
            .await
            .map_err(|error| LymailleError::Store(crate::lymaille::store::db_text(&error)))?;
        Ok(())
    }

    /// Colonne `context` brute de la ligne `(subject, id)`.
    async fn read_context_column(
        &self,
        subject: &str,
        id: &SessionId,
    ) -> Result<Option<String>, LymailleError> {
        let select = Query::select()
            .column(Alias::new("context"))
            .from(Alias::new(SESSIONS_TABLE))
            .and_where(Expr::col(Alias::new("subject")).eq(subject))
            .and_where(Expr::col(Alias::new("session_id")).eq(id.as_str()))
            .to_owned();
        let db_text = |error: sea_orm::DbErr| LymailleError::Store(crate::lymaille::store::db_text(&error));
        let row = self
            .inner
            .deps
            .assemble
            .db
            .query_one(&select)
            .await
            .map_err(db_text)?;
        match row {
            Some(row) => row.try_get::<Option<String>>("", "context").map_err(db_text),
            None => Ok(None),
        }
    }

    /// Touche mémoire : décharge les oisives (`idle_ttl`) et date l'usage de `id`. Amendement du
    /// 2026-12-07 (`Must` (b)) : les sessions déchargées sont oubliées de la table des pilotes.
    fn touch(&self, subject: &str, id: &SessionId) -> Arc<Entry> {
        let now_ms = self.inner.deps.assemble.clock.now().as_millis();
        let idle_ttl_ms = u64::try_from(self.inner.deps.limits.idle_ttl.as_millis()).unwrap_or(u64::MAX);
        let mut table = lock(&self.inner.turns);
        let dechargees = table.sweep(&self.inner.deps.gate, now_ms, idle_ttl_ms, &|session_id| {
            is_pinned_here(&self.inner, session_id)
        });
        for dechargee in &dechargees {
            forget_pilot(&self.inner, dechargee);
        }
        table.touch(subject, id, now_ms)
    }

    /// Signale l'annulation au tour actif : l'anse publiée est annulée (coopératif), sinon le
    /// drapeau attend que la tâche du tour la publie.
    fn signal(&self, id: &SessionId) {
        signal_inner(&self.inner, id);
    }
}

/// Signale l'annulation au tour actif de `inner` (corps partagé par la méthode
/// [`SessionManager::signal`] et par les commandes du relais, qui n'ont pas de
/// [`SessionManager`] sous la main).
fn signal_inner(inner: &Inner, id: &SessionId) {
    let entry = lock(&inner.turns)
        .by_id
        .get(id)
        .map(|(_, entry)| Arc::clone(entry));
    let Some(entry) = entry else { return };
    match lock(&entry.cancel).as_ref().cloned() {
        Some(handle) => handle.cancel(),
        None => entry.cancel_requested.store(true, Ordering::SeqCst),
    }
}

/// Exécute localement une commande reçue du relais (amendement #81 lot 2 de ./manager.sdd) :
/// sans cloisonnement supplémentaire — le cloisonnement a été fait par la réplique qui a reçu
/// la requête. `Cancel` annule le tour si la session est **active ici** ; `Close` ferme la
/// session si elle est active **ou chargée ici**. Une commande pour une session inconnue d'ici
/// est ignorée sans erreur.
fn apply_relay_command(inner: &Inner, command: RelayCommand) {
    let (id, is_close) = match command {
        RelayCommand::Cancel(id) => (id, false),
        RelayCommand::Close(id) => (id, true),
    };
    let active = inner.deps.gate.is_active(&id);
    let loaded = lock(&inner.turns).by_id.contains_key(&id);
    if !active && !loaded {
        tracing::debug!("lymaille manager: relay command for a session unknown here ignored");
        return;
    }
    if active {
        signal_inner(inner, &id);
    }
    if is_close {
        inner.deps.assemble.hub.close(&id);
        lock(&inner.turns).close(&id);
        // Amendement du 2026-12-07 (`Must` (b)) : la fermeture reçue du relais oublie le pilote
        // comme `close` local — épinglage compris.
        forget_pilot(inner, &id);
    }
}

/// Fin de tour (`Must` (a) de ./manager.sdd, amendement du 2026-12-07) : la portée de tour du
/// pilote est effacée, puis l'épinglage rafraîchi — pilote armé (`DelegationDriver::is_armed`) →
/// épinglage à l'instant de l'horloge du gestionnaire ; un refus de plafond ne fait **rien** de
/// plus (`FR-4` rattrape la session déchargeable) ; pilote désarmé ou absent → désépinglage.
/// Sans table des pilotes (`deps.assemble.delegation` à `None`), tout est inerte.
#[cfg(feature = "workflow")]
fn refresh_pin(inner: &Inner, session: &SessionId, assembled: &AssembledSession) {
    assembled.end_turn();
    let Some(table) = inner.deps.assemble.delegation.as_ref() else {
        return;
    };
    let armee = table.get(session).is_some_and(|pilote| pilote.driver.is_armed());
    if armee {
        let maintenant = inner.deps.assemble.clock.now();
        // L'issue est écartée exprès : un refus de plafond ne fait rien de plus (`Must` (a)).
        let _issue = table.pin(session, maintenant);
    } else {
        table.unpin(session);
    }
}

/// Oublie le pilote de la session dans la table des pilotes (`Must` (b) de ./manager.sdd,
/// amendement du 2026-12-07) : le pilote part, l'état persisté à la dernière sauvegarde demeure.
/// Sans table des pilotes, inerte.
#[cfg(feature = "workflow")]
fn forget_pilot(inner: &Inner, id: &SessionId) {
    if let Some(table) = inner.deps.assemble.delegation.as_ref() {
        table.forget(id);
    }
}

/// Sans la feature `workflow`, pas de table des pilotes : inerte (les appelantes — `close`,
/// `touch` — ne sont pas gateées par la feature).
#[cfg(not(feature = "workflow"))]
fn forget_pilot(_inner: &Inner, _id: &SessionId) {}

/// Lance la tâche d'avance unique par processus (`Must` (c) de ./manager.sdd, amendement du
/// 2026-12-07) : elle tient un `Weak` du gestionnaire, appelle `tick_once` toutes les
/// `tick_interval` (rattrapage `Skip`) et s'arrête quand le `Weak` ne se promeut plus. Son
/// `JoinHandle` est interrompu quand le dernier clone du gestionnaire tombe ([`Drop`] de `Inner`).
/// Sans table des pilotes ou sans runtime `tokio` courant, aucune tâche n'est lancée (les tests
/// pilotent `tick_once` à la main).
#[cfg(feature = "workflow")]
fn spawn_advance(inner: &Arc<Inner>) {
    let Some(table) = inner.deps.assemble.delegation.as_ref() else {
        return;
    };
    if tokio::runtime::Handle::try_current().is_err() {
        tracing::debug!("lymaille manager: no tokio runtime, the advance task is not launched");
        return;
    }
    let tick_interval = table.limits().tick_interval;
    let weak = Arc::downgrade(inner);
    let handle = tokio::spawn(async move {
        let mut interval = tokio::time::interval(tick_interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            let Some(inner) = weak.upgrade() else {
                break;
            };
            let _demarres = SessionManager { inner }.tick_once().await;
        }
        tracing::debug!("lymaille manager: advance task stopped");
    });
    *lock(&inner.advance_task) = Some(handle);
}

/// Publie `WatcherDisarmed` pour un watcher désarmé (`Must` (c) de ./manager.sdd) : un refus du
/// hub laisse une trace `warn` à message fixe, sans contenu, et n'arrête pas l'avance.
#[cfg(feature = "workflow")]
fn publier_watcher_desarme(inner: &Inner, id: &SessionId, watcher: &str) {
    let kind = SessionEventKind::WatcherDisarmed {
        watcher: watcher.to_owned(),
    };
    if inner.deps.assemble.hub.publish_delegation(id, kind).is_err() {
        tracing::warn!("lymaille manager: watcher disarmed event refused");
    }
}

/// Publie `AutoTurnStarted` pour un tour automatique (`Must` (d) de ./manager.sdd, case H4) :
/// publié après les permis (porte locale, puis partagée) et **avant** la tâche détachée — jamais
/// après un `Conflict`. Un refus du hub laisse une trace `warn` à message fixe, sans contenu, et
/// n'arrête pas le tour.
fn publier_auto_turn_demarre(inner: &Inner, id: &SessionId, watchers: &[String]) {
    let kind = SessionEventKind::AutoTurnStarted {
        watchers: watchers.to_vec(),
    };
    if inner.deps.assemble.hub.publish_delegation(id, kind).is_err() {
        tracing::warn!("lymaille manager: auto turn started event refused");
    }
}

/// Trace `warn` à message fixe d'une demande automatique abandonnée (`Must` (d) de
/// ./manager.sdd, case H4) : un tour de la session est actif, la demande est abandonnée — la
/// source se redéclenchera (le watcher reste armé). Fonction pure : la trace est à message fixe,
/// sans contenu (CON-6 — aucun abonné tracing dans les tests, la trace n'est pas observable ici).
#[cfg(feature = "workflow")]
fn warn_auto_turn_abandoned() {
    tracing::warn!("lymaille manager: auto turn abandoned, a turn is active");
}

/// La session `id` est-elle épinglée dans la table des pilotes ? (`Must` (a) de ./manager.sdd,
/// amendement du 2026-12-07) — sans table des pilotes, jamais.
#[cfg(feature = "workflow")]
#[must_use]
fn is_pinned_here(inner: &Inner, id: &SessionId) -> bool {
    inner
        .deps
        .assemble
        .delegation
        .as_ref()
        .is_some_and(|table| table.is_pinned(id))
}

/// Sans la feature `workflow`, pas de table des pilotes : jamais épinglée.
#[cfg(not(feature = "workflow"))]
#[must_use]
fn is_pinned_here(_inner: &Inner, _id: &SessionId) -> bool {
    false
}

/// Verrou d'une table du gestionnaire : un verrou empoisonné est récupéré — l'état est une
/// `HashMap` simple qui ne peut pas rester à demi écrit (précédent `./hub.rs`).
/// Nature d'agent correspondant à une nature de session (`DEC-28` révisé : `work` ↔ `Work`,
/// `config` ↔ `Config` ; `Sub` n'est pas une nature de session interactive).
const fn agent_kind_of(kind: SessionKind) -> AgentKind {
    match kind {
        SessionKind::Work => AgentKind::Work,
        SessionKind::Config => AgentKind::Config,
        _ => AgentKind::Sub,
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Erreur de session (`SessionError`) d'un store de sessions : panne de stockage → `Store`,
/// refus → `Run` non retryable (motif de `from_session` dans `./assemble.rs` ; la fonction y
/// est privée, le gestionnaire n'importe pas l'assemblage pour un simple mappage).
fn from_session(error: SessionError) -> LymailleError {
    match error {
        SessionError::Store(text) => LymailleError::Store(text),
        // Panne d'infrastructure de la porte de tour remplaçable (`../error.sdd`, amendement
        // `lymaille` 0.3.0) : une erreur que l'appelant peut relancer ; le conflit `TurnActive`
        // ne passe jamais ici (traité en `Conflict("turn active")` par l'appelant).
        SessionError::TurnLock(text) => LymailleError::Run {
            message: format!("turn lock failed: {text}"),
            retryable: true,
        },
        other => LymailleError::Run {
            message: other.to_string(),
            retryable: false,
        },
    }
}

/// Erreur d'un store de toolsets (`ToolsetsError`) : panne de stockage → `Store`, refus →
/// `InvalidDefinition` (même mappage que `from_toolsets` de `./assemble.rs`, privé à son fichier).
fn from_toolsets(error: ::lymaille::ToolsetsError) -> LymailleError {
    match error {
        ::lymaille::ToolsetsError::Store(text) => LymailleError::Store(text),
        other => LymailleError::InvalidDefinition(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
    use std::time::Duration;

    #[cfg(feature = "workflow")]
    use crate::lymaille::DelegationLimits;
    #[cfg(feature = "workflow")]
    use crate::lymaille::DelegationSessions;
    #[cfg(feature = "workflow")]
    use crate::workflow::subagent_step::SubagentDeps;
    #[cfg(feature = "workflow")]
    use crate::workflow::subagent_step::SubagentStep;
    #[cfg(feature = "workflow")]
    use ::lymaille::Clock;
    #[cfg(feature = "workflow")]
    use ::lymaille::ManualClock;
    #[cfg(feature = "workflow")]
    use ::lymaille::Timestamp;
    #[cfg(feature = "workflow")]
    use ::lymaille::ToolCall;
    #[cfg(feature = "workflow")]
    use ::lymaille::Toolset;
    #[cfg(feature = "workflow")]
    use ::lymaille::WatchSettings;
    #[cfg(feature = "workflow")]
    use ::lymaille::Watcher;
    #[cfg(feature = "workflow")]
    use ::lymaille::WatcherAction;

    #[cfg(feature = "workflow")]
    use sea_orm::ColumnTrait as _;
    use sea_orm::ConnectionTrait as _;
    use sea_orm::DatabaseConnection;
    #[cfg(feature = "workflow")]
    use sea_orm::EntityTrait as _;
    #[cfg(feature = "workflow")]
    use sea_orm::QueryFilter as _;
    use sea_orm::sea_query::Alias;
    use sea_orm::sea_query::Expr;
    use sea_orm::sea_query::ExprTrait;
    use sea_orm::sea_query::Query;
    use serde_json::json;
    use zeroize::Zeroizing;

    use ::lymaille::AgentDefinition;
    use ::lymaille::AgentKind;
    use ::lymaille::AgentStore as _;
    use ::lymaille::CancelHandle;
    use ::lymaille::ContextLevel;
    use ::lymaille::ContextType;
    use ::lymaille::InferenceRequest;
    use ::lymaille::InferenceResponse;
    use ::lymaille::Message;
    use ::lymaille::ModelProfile;
    use ::lymaille::ProfileStore as _;
    use ::lymaille::Provider;
    use ::lymaille::ProviderLevel;
    use ::lymaille::ProviderStore as _;
    use ::lymaille::Redactor;
    use ::lymaille::ScriptedProvider;
    use ::lymaille::SessionError;
    use ::lymaille::SessionFilter;
    use ::lymaille::SessionId;
    use ::lymaille::SessionKind;
    use ::lymaille::SessionStore as _;
    use ::lymaille::SystemClock;
    use ::lymaille::ToolsetContext;
    use ::lymaille::TurnGate;
    use ::lymaille::TurnPermit;
    use async_trait::async_trait;
    use vynil_core::Semver;

    use super::Entry;
    use super::Limits;
    use super::ManagerDeps;
    use super::SESSIONS_TABLE;
    use super::SessionManager;
    #[cfg(feature = "workflow")]
    use super::lock;
    use crate::lymaille::host::HostError;
    use crate::lymaille::host::LymailleHost;
    use crate::lymaille::host::SharedHost;
    use crate::lymaille::identity::CallerPrincipal;
    use crate::lymaille::identity::Identity;
    use crate::lymaille::interactive::assemble::AssembleDeps;
    use crate::lymaille::interactive::assemble::DynInference;
    use crate::lymaille::interactive::assemble::InferenceFactory;
    #[cfg(feature = "workflow")]
    use crate::lymaille::interactive::event::SessionEvent;
    use crate::lymaille::interactive::event::SessionEventKind;
    use crate::lymaille::interactive::hub::EventHub;
    use crate::lymaille::interactive::hub::EventRelay;
    use crate::lymaille::interactive::hub::RelayBody;
    use crate::lymaille::interactive::hub::RelayMessage;
    use crate::lymaille::interactive::hub::Subscription;
    use crate::lymaille::interactive::hub::SubscriptionError;
    use crate::lymaille::mcp_mount::McpConnectorFactory;
    use crate::lymaille::resource_module::ResourceRegistry;
    use crate::lymaille::secret::SecretResolver;
    use crate::lymaille::store::LymailleStores;
    use crate::lymaille::store::test_support::test_db;
    use crate::users::group;
    use crate::users::membership::sync_group_memberships;
    use crate::users::resolve_user;
    use tokio::sync::mpsc;

    // ── Fixtures ────────────────────────────────────────────────────────────
    //
    // Base SQLite mémoire migrée (`test_support::test_db`), catalogue câblé par `root` (profil
    // `qwen`, provider `local` d'auth `FIXED_KEY`), agents privés écrits par leur propriétaire
    // via les stores, lignes de contextes et de types posées en SQL brut (colonnes DEC-28 hors
    // objet `lymaille`). Les idiommes sont ceux de `./assemble.rs`.

    /// Compte local (éventuellement admin par le groupe), principal relu par `Identity`.
    async fn compte(db: &DatabaseConnection, subject: &str, admin: bool) -> CallerPrincipal {
        let account = resolve_user(db, subject, None)
            .await
            .expect("compte local de test cree");
        if admin {
            sync_group_memberships(db, account.id, &[group::ADMIN_GROUP_NAME.to_owned()])
                .await
                .expect("appartenance au groupe admin");
        }
        Identity::new(db.clone())
            .resolve(subject)
            .await
            .expect("principal relu")
    }

    /// Catalogue câblé par `root` (admin) : profil `qwen`, provider `local` d'auth `FIXED_KEY`.
    async fn wire_catalog(db: &DatabaseConnection) {
        let root = compte(db, "root", true).await;
        let _ = root;
        let stores = LymailleStores::new(db.clone(), "root".to_owned());
        stores
            .profiles()
            .put_profile(
                &ModelProfile::new("qwen".to_owned(), "local".to_owned(), "qwen-test".to_owned())
                    .with_context_size(262_144),
            )
            .await
            .expect("l'admin ecrit le profil");
        stores
            .providers()
            .put_provider(
                &Provider::new(
                    "local".to_owned(),
                    "openai".to_owned(),
                    "http://inference.invalid/v1".to_owned(),
                    Some("FIXED_KEY".to_owned()),
                    ProviderLevel::User,
                )
                .expect("des references simples font un provider"),
            )
            .await
            .expect("l'admin ecrit le provider");
    }

    /// Définition d'agent de test, sans toolset : DEC-32, la liste vient du contexte (ici vide,
    /// donc aucune présentation ; `with_modules` supprimé en `lymaille` 0.4.0).
    fn agent(id: &str, kind: AgentKind) -> AgentDefinition {
        AgentDefinition::new(id.to_owned(), kind, "le prompt".to_owned()).with_profile("qwen".to_owned())
    }

    /// Écrit un agent privé (par son propriétaire).
    async fn put_agent(db: &DatabaseConnection, owner: &CallerPrincipal, definition: &AgentDefinition) {
        LymailleStores::new(db.clone(), owner.subject.clone())
            .agents()
            .put_agent(definition)
            .await
            .expect("le proprietaire ecrit son agent");
    }

    /// Construit le JSON du `ContextType` de fixture : la nature (`session_kind` amont, `None` :
    /// le JSON n'en porte pas) et l'agent par défaut vivent dans le `ContextType` de `lymaille`
    /// 0.2.0 (DSD `DEC-28` révisé le 2026-11-05), colonne `active` (ou `draft` pour la ligne au
    /// seul brouillon).
    fn brut_type(
        name: &str,
        session_kind: Option<SessionKind>,
        default_agent: Option<&str>,
    ) -> serde_json::Value {
        let context_type = ContextType::new(
            name.to_owned(),
            Semver::parse("1.0.0").expect("la version de fixture se parse"),
            json!({}),
        )
        .expect("le type de fixture se construit");
        let context_type = match session_kind {
            Some(kind) => context_type
                .with_session_kind(kind)
                .expect("la nature de fixture se pose"),
            None => context_type,
        };
        let context_type = match default_agent {
            Some(agent) => context_type
                .with_default_agent(agent.to_owned())
                .expect("l'agent par défaut de fixture se pose"),
            None => context_type,
        };
        serde_json::to_value(context_type).expect("le type se serialise")
    }

    /// Pose une ligne de `catalog_context_types` avec les colonnes DEC-28 (`allowed_agents`,
    /// `../migration.sdd`) et l'`created_at` courant, les colonnes `active` et `draft` telles que
    /// passées.
    async fn insert_type(
        db: &DatabaseConnection,
        name: &str,
        allowed: &[&str],
        active: sea_orm::sea_query::SimpleExpr,
        draft: sea_orm::sea_query::SimpleExpr,
    ) {
        let mut insert = Query::insert();
        insert
            .into_table(Alias::new(super::CATALOG_CONTEXT_TYPES_TABLE))
            .columns([
                "name",
                "version",
                "allowed_agents",
                "active",
                "draft",
                "created_at",
            ])
            .values(vec![
                Expr::val(name),
                Expr::val("1.0.0"),
                Expr::val(serde_json::Value::Array(
                    allowed.iter().map(|agent| json!(*agent)).collect(),
                )),
                active,
                draft,
                Expr::val(chrono::Utc::now()),
            ])
            .expect("les colonnes et valeurs de fixture correspondent");
        db.execute(&insert).await.expect("ligne de type inseree");
    }

    /// Écrit une ligne de `catalog_context_types` active : le JSON du type en colonne `active`,
    /// `draft` nul, `allowed_agents` en colonne DEC-28.
    async fn put_type(
        db: &DatabaseConnection,
        name: &str,
        session_kind: Option<SessionKind>,
        default_agent: Option<&str>,
        allowed: &[&str],
    ) {
        let active = brut_type(name, session_kind, default_agent);
        insert_type(db, name, allowed, Expr::val(active), Expr::null()).await;
    }

    /// Écrit une ligne de `catalog_context_types` au **seul brouillon** (troisième cas du
    /// `Scenario` « un contexte sans type exploitable est refusé », arbitrage du 2026-11-06) :
    /// `active` nul, `draft` porteur d'un type par ailleurs exploitable — c'est le refus du
    /// repli sur le brouillon qui se joue ici, pas la forme du type.
    async fn put_type_au_seul_draft(
        db: &DatabaseConnection,
        name: &str,
        session_kind: Option<SessionKind>,
        default_agent: Option<&str>,
        allowed: &[&str],
    ) {
        let draft = brut_type(name, session_kind, default_agent);
        insert_type(db, name, allowed, Expr::null(), Expr::val(draft)).await;
    }

    /// Ligne de contexte privé `(owner, name)` de type `context_type` (`None` : colonne non
    /// posée — le Given des deux refus « aucun type exploitable »).
    async fn inserer_contexte_prive(
        db: &DatabaseConnection,
        owner_id: i32,
        name: &str,
        context_type: Option<&str>,
    ) {
        let context = ToolsetContext::new(name.to_owned(), ContextLevel::User)
            .expect("le contexte de fixture se construit");
        let value = serde_json::to_value(context).expect("le contexte se serialise");
        let mut insert = Query::insert();
        insert
            .into_table(Alias::new(super::USER_CONTEXTS_TABLE))
            .columns(["owner_id", "name", "context", "context_type", "created_at"])
            .values(vec![
                Expr::val(owner_id),
                Expr::val(name),
                Expr::val(value),
                context_type.map_or_else(Expr::null, |name| Expr::val(name.to_owned())),
                Expr::val(chrono::Utc::now()),
            ])
            .expect("les colonnes et valeurs de fixture correspondent");
        db.execute(&insert).await.expect("ligne de contexte inseree");
    }

    /// Dépendances de test : fabrique d'inférence injectée, connecteurs MCP sans usage (aucun
    /// toolset dans les fixtures), horloge système, limites par défaut.
    fn deps_with(
        db: DatabaseConnection,
        inference: Arc<dyn InferenceFactory>,
        host: Option<SharedHost>,
        limits: Limits,
    ) -> ManagerDeps {
        ManagerDeps {
            assemble: AssembleDeps {
                db,
                host_modules: Arc::new(crate::lymaille::host_module::HostModules::new()),
                upstream: Arc::default(),
                readers: Arc::new(ResourceRegistry::new()),
                secrets: Arc::new(FixedSecret("cle-fixe")),
                hub: Arc::new(EventHub::new(None, 256)),
                clock: Arc::new(SystemClock::new()),
                host,
                #[cfg(feature = "embedding")]
                embedding: None,
                #[cfg(feature = "workflow")]
                delegation: None,
                inference,
                mcp: Arc::new(NoMcp),
            },
            gate: TurnGate::new(),
            turn_lock: None,
            limits,
        }
    }

    /// Deps avec verrou local et porte partagée explicites (`Scenario` issue #81 lot 1) : le
    /// test garde une prise sur le `TurnGate` (clone — état partagé) pour interroger
    /// `is_active`, et sur la porte partagée pour piloter son mode.
    fn deps_porte(
        db: DatabaseConnection,
        inference: Arc<dyn InferenceFactory>,
        gate: TurnGate,
        turn_lock: Option<Arc<dyn ::lymaille::TurnLock>>,
    ) -> ManagerDeps {
        ManagerDeps {
            assemble: AssembleDeps {
                db,
                host_modules: Arc::new(crate::lymaille::host_module::HostModules::new()),
                upstream: Arc::default(),
                readers: Arc::new(ResourceRegistry::new()),
                secrets: Arc::new(FixedSecret("cle-fixe")),
                hub: Arc::new(EventHub::new(None, 256)),
                clock: Arc::new(SystemClock::new()),
                host: None,
                #[cfg(feature = "embedding")]
                embedding: None,
                #[cfg(feature = "workflow")]
                delegation: None,
                inference,
                mcp: Arc::new(NoMcp),
            },
            gate,
            turn_lock,
            limits: Limits::default(),
        }
    }

    // ── Porte de test (issue #81 lot 1, DSD `DEC-31`) ────────────────────────

    /// Mode de la porte de test : partagée (ensemble actif commun), refus systématique de
    /// `TurnActive`, ou panne nommée `TurnLock`.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum ModePorte {
        Partagee,
        Refuse,
        Panne,
    }

    /// `TurnLock` de test : l'ensemble `active` partagé entre gestionnaires simule les deux
    /// répliques sur un même verrou ; `lost` est le signal que le test peut déclencher pour
    /// tous les permis délivrés depuis lors.
    struct PorteDeTest {
        active: Arc<std::sync::Mutex<std::collections::HashSet<SessionId>>>,
        mode: std::sync::Mutex<ModePorte>,
        lost: CancelHandle,
    }

    impl PorteDeTest {
        fn partagee() -> Arc<Self> {
            Arc::new(Self {
                active: Arc::new(std::sync::Mutex::new(std::collections::HashSet::new())),
                mode: std::sync::Mutex::new(ModePorte::Partagee),
                lost: CancelHandle::new(),
            })
        }

        fn set_mode(&self, mode: ModePorte) {
            *self.mode.lock().expect("verrou de porte") = mode;
        }

        /// Perte de bail : annule le signal parent, donc celui de tous les permis délivrés.
        fn signal_perte(&self) {
            self.lost.cancel();
        }
    }

    impl ::lymaille::TurnLock for PorteDeTest {
        fn try_begin(
            &self,
            session: SessionId,
        ) -> std::pin::Pin<Box<dyn Future<Output = Result<TurnPermit, SessionError>> + Send>> {
            let mode = *self.mode.lock().expect("verrou de mode");
            let active = Arc::clone(&self.active);
            let lost = self.lost.clone();
            Box::pin(async move {
                match mode {
                    ModePorte::Refuse => Err(SessionError::TurnActive(session)),
                    ModePorte::Panne => Err(SessionError::TurnLock("down".to_owned())),
                    ModePorte::Partagee => {
                        let insere = active
                            .lock()
                            .expect("verrou de la table active")
                            .insert(session.clone());
                        if !insere {
                            return Err(SessionError::TurnActive(session));
                        }
                        let table = Arc::clone(&active);
                        let relache = session.clone();
                        Ok(TurnPermit::new(
                            session,
                            move || {
                                let _retire =
                                    table.lock().expect("verrou de la table active").remove(&relache);
                            },
                            lost,
                        ))
                    }
                }
            })
        }
    }

    /// Fabrique qui rend le même provider scripté à chaque assemblage (motif de `./assemble.rs`).
    struct ScriptFactory(Arc<ScriptedProvider>);

    impl InferenceFactory for ScriptFactory {
        fn make(&self, _address: String, _api_key: Option<String>) -> Arc<dyn DynInference> {
            let provider: Arc<dyn DynInference> = self.0.clone();
            provider
        }
    }
    /// Réponse finale sans appel d'outil.
    fn final_text(text: &str) -> InferenceResponse {
        InferenceResponse::new(Message::assistant(text.to_owned(), None, Vec::new()), None)
    }

    /// Fabrique qui **bloque** dans `complete` jusqu'à `add_permits` : le tour reste actif
    /// jusqu'à l'annulation (le tour de `lymaille` abandonne le futur au premier sondage
    /// d'annulation). `entered` est posé dès que le provider est appelé — l'attente que le tour
    /// est lancé. Le sémaphore démarre à zéro permis : le provider ne peut pas rendre la main
    /// de lui-même, seul le test le libère.
    struct HangFactory(Arc<Hang>);

    struct Hang {
        entered: AtomicBool,
        release: tokio::sync::Semaphore,
    }

    impl Hang {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                entered: AtomicBool::new(false),
                release: tokio::sync::Semaphore::new(0),
            })
        }
    }

    impl InferenceFactory for HangFactory {
        fn make(&self, _address: String, _api_key: Option<String>) -> Arc<dyn DynInference> {
            Arc::new(HangInference(Arc::clone(&self.0)))
        }
    }

    struct HangInference(Arc<Hang>);

    impl DynInference for HangInference {
        fn complete_dyn(
            &self,
            _request: InferenceRequest,
        ) -> std::pin::Pin<
            Box<dyn Future<Output = Result<InferenceResponse, ::lymaille::InferenceError>> + Send + '_>,
        > {
            let hang = Arc::clone(&self.0);
            Box::pin(async move {
                hang.entered.store(true, AtomicOrdering::SeqCst);
                match hang.release.acquire().await {
                    Ok(_permit) => Ok(final_text("jamais rendu")),
                    Err(_closed) => Ok(final_text("libere")),
                }
            })
        }
    }

    /// Fabrique MCP sans usage : aucun toolset dans les fixtures, donc jamais appelée ; si elle
    /// l'était, un connecteur qui ne liste aucun outil.
    struct NoMcp;

    impl McpConnectorFactory for NoMcp {
        fn make(
            &self,
            _url: &str,
            _request_timeout: Duration,
            _connect_timeout: Duration,
            _auth: Option<Arc<dyn crate::lymaille::mcp_mount::DynMcpAuth>>,
        ) -> Arc<dyn crate::lymaille::mcp_mount::DynMcpConnector> {
            Arc::new(NoConnector)
        }
    }

    struct NoConnector;

    impl ::lymaille::McpLister for NoConnector {
        fn list_tools(
            &self,
        ) -> impl Future<Output = Result<Vec<::lymaille::McpTool>, ::lymaille::McpError>> + Send {
            std::future::ready(Ok(Vec::new()))
        }
    }

    impl ::lymaille::McpConnector for NoConnector {
        fn call_tool(
            &self,
            _name: &str,
            _arguments: &serde_json::Value,
        ) -> impl Future<Output = Result<serde_json::Value, ::lymaille::McpError>> + Send {
            std::future::ready(Ok(json!({})))
        }

        fn reconnect(&self) -> impl Future<Output = ()> + Send {
            std::future::ready(())
        }
    }

    /// Résolveur de secrets de test (`./assemble.rs`).
    struct FixedSecret(&'static str);

    impl SecretResolver for FixedSecret {
        fn resolve(
            &self,
            reference: &str,
        ) -> Result<Zeroizing<String>, crate::lymaille::error::LymailleError> {
            if reference == "FIXED_KEY" {
                Ok(Zeroizing::new(self.0.to_owned()))
            } else {
                Err(crate::lymaille::error::LymailleError::SecretUnresolved(
                    reference.to_owned(),
                ))
            }
        }
    }

    /// Hôte factice : rend le contexte `H_sbx` au seul `alice`.
    struct SpyHost;

    #[async_trait]
    impl LymailleHost for SpyHost {
        async fn resolve_context(
            &self,
            id: &str,
            caller: &CallerPrincipal,
        ) -> Result<Option<ToolsetContext>, HostError> {
            if id == "H_sbx" && caller.subject == "alice" {
                Ok(Some(
                    ToolsetContext::new("H_sbx".to_owned(), ContextLevel::Shared)
                        .expect("le contexte hote de fixture se construit"),
                ))
            } else {
                Ok(None)
            }
        }
    }

    /// Le tour d'installation d'un scénario type : catalogue, agent `dev` (nature `work`) privé
    /// d'alice, type `t` (`work`, défaut `dev`, autorisé `dev`) et contexte privé `c1` de ce type.
    /// Rend le principal d'alice.
    async fn setup_work(db: &DatabaseConnection) -> CallerPrincipal {
        wire_catalog(db).await;
        let alice = compte(db, "alice", false).await;
        put_agent(db, &alice, &agent("dev", AgentKind::Work)).await;
        put_type(db, "t", Some(SessionKind::Work), Some("dev"), &["dev"]).await;
        inserer_contexte_prive(db, alice.user_id, "c1", Some("t")).await;
        alice
    }

    /// Insertion brute d'une définition privée, sans contrôle d'écriture (fixture de test, motif
    /// de `./assemble.rs` : `put_agent` refuse un gabarit invalide).
    async fn inserer_agent_brut(db: &DatabaseConnection, owner_id: i32, definition: &AgentDefinition) {
        let value = serde_json::to_value(definition).expect("la définition se sérialise");
        let kind = serde_json::to_value(definition.kind())
            .expect("la nature se sérialise")
            .as_str()
            .expect("la nature est un texte")
            .to_owned();
        let mut insert = Query::insert();
        insert
            .into_table(Alias::new("miryad_lymaille_agents"))
            .columns([
                Alias::new("owner_id"),
                Alias::new("agent_id"),
                Alias::new("kind"),
                Alias::new("profile"),
                Alias::new("definition"),
                Alias::new("created_at"),
            ])
            .values(vec![
                Expr::val(owner_id),
                Expr::val(definition.id().to_owned()),
                Expr::val(kind),
                Expr::val(definition.profile().unwrap_or_default().to_owned()),
                Expr::val(value),
                Expr::val(chrono::Utc::now()),
            ])
            .expect("les colonnes et valeurs de fixture correspondent");
        db.execute(&insert)
            .await
            .expect("ligne d'agent insérée à la main");
    }

    /// Draine les événements jusqu'à `TurnEnded` (ou 5 s) ; la liste des kinds reçus.
    async fn drain(sub: &mut Subscription) -> Vec<SessionEventKind> {
        let mut kinds = Vec::new();
        loop {
            let rendu = tokio::time::timeout(Duration::from_secs(5), sub.recv())
                .await
                .expect("un evenement arrive avant 5 s");
            let kind = rendu.expect("le canal est ouvert").kind;
            let termine = matches!(kind, SessionEventKind::TurnEnded { .. });
            kinds.push(kind);
            if termine {
                return kinds;
            }
        }
    }

    /// Attend (5 s max) que le prédicat sur l'état persisté de la session soit vrai.
    async fn wait_state(db: &DatabaseConnection, subject: &str, id: &SessionId, want: impl Fn(&str) -> bool) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let stores = LymailleStores::new(db.clone(), subject.to_owned());
            let charge = stores
                .sessions()
                .load(id)
                .await
                .expect("lecture de l'etat de session");
            if let Some(state) = charge {
                let texte = state.to_json().expect("l'etat se serialise");
                if want(&texte) {
                    return;
                }
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "l'etat attendu n'est jamais apparu"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Attend (5 s max) que le provider bloqué ait été appelé — le tour est lancé.
    async fn wait_entered(hang: &Hang) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !hang.entered.load(AtomicOrdering::SeqCst) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "le provider n'a jamais ete appele"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Colonne `context` brute de la ligne de session.
    async fn context_column(db: &DatabaseConnection, subject: &str, id: &SessionId) -> Option<String> {
        let select = Query::select()
            .columns([Alias::new("context")])
            .from(Alias::new(SESSIONS_TABLE))
            .and_where(Expr::col(Alias::new("subject")).eq(subject))
            .and_where(Expr::col(Alias::new("session_id")).eq(id.as_str()))
            .to_owned();
        db.query_one(&select)
            .await
            .expect("relecture de la ligne de session")
            .and_then(|row| {
                row.try_get::<Option<String>>("", "context")
                    .expect("colonne relue")
            })
    }

    /// Nombre de lignes de sessions persistées.
    async fn session_count(db: &DatabaseConnection) -> usize {
        let select = Query::select()
            .columns([Alias::new("session_id")])
            .from(Alias::new(SESSIONS_TABLE))
            .to_owned();
        db.query_all(&select).await.expect("comptage des sessions").len()
    }

    /// L'anse d'annulation d'une entrée de test — vérifie que la mémoire du gestionnaire est
    /// bien l'objet de ces scénarios (`Entry` n'est pas une surface publique).
    #[test]
    fn une_entree_neuve_nest_annulee_ni_publiee() {
        let entree = Entry::new(0);
        assert!(!entree.cancel_requested.load(AtomicOrdering::SeqCst));
        assert!(
            entree
                .cancel
                .lock()
                .expect("verrou d entree non empoisonne")
                .is_none()
        );
    }

    // ── Scénarios ───────────────────────────────────────────────────────────

    /// Scenario « ouvrir, envoyer, recevoir la réponse par le hub » : la nature vient du type,
    /// l'agent est le défaut du type, les événements arrivent en ordre et l'état est sauvegardé.
    #[tokio::test(flavor = "multi_thread")]
    async fn ouvrir_envoyer_recevoir_par_le_hub() {
        let db = test_db().await;
        setup_work(&db).await;
        let provider = Arc::new(ScriptedProvider::new(vec![Ok(final_text("bonjour toi"))]));
        let manager = SessionManager::new(deps_with(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            None,
            Limits::default(),
        ));

        let handle = manager
            .open("alice", "c1", None)
            .await
            .expect("la session s'ouvre sur le contexte de type work");
        assert_eq!(handle.kind, SessionKind::Work, "la nature vient du type");
        assert_eq!(handle.agent_id, "dev", "l'agent est le defaut du type");
        assert_eq!(handle.context, "c1", "le contexte est rendu");
        assert!(handle.notices.is_empty(), "une ouverture n'emmet aucun avis");

        let mut sub = manager
            .subscribe("alice", &handle.id)
            .await
            .expect("l'abonnement de la proprietaire reussit");
        manager
            .send("alice", &handle.id, "bonjour".to_owned(), None)
            .await
            .expect("le tour est lance");
        let kinds = drain(&mut sub).await;
        assert!(
            matches!(kinds.first(), Some(SessionEventKind::TurnStarted { .. })),
            "le tour commence par TurnStarted : {kinds:?}"
        );
        assert!(
            kinds
                .iter()
                .any(|kind| matches!(kind, SessionEventKind::TextDelta { .. })),
            "le texte du tour est diffuse par fragments : {kinds:?}"
        );
        assert!(
            matches!(kinds.last(), Some(SessionEventKind::TurnEnded { .. })),
            "le tour se termine par TurnEnded : {kinds:?}"
        );
        wait_state(&db, "alice", &handle.id, |etat| etat.contains("bonjour")).await;
    }

    /// Scenario « un échec d'assemblage termine le tour en échec visible » (amendement du
    /// 2026-12-03, lot 6 case A7) : le gabarit de l'agent est invalide (ligne posée à la main,
    /// `put_agent` le refuse). L'abonné reçoit `TurnEnded` `Failed` au texte fixe, sans détail
    /// d'erreur, et un second envoi n'est pas refusé « turn active ».
    #[tokio::test(flavor = "multi_thread")]
    async fn un_echec_dassemblage_termine_le_tour_en_echec_visible() {
        let db = test_db().await;
        wire_catalog(&db).await;
        let alice = compte(&db, "alice", false).await;
        let gabarit = AgentDefinition::new(
            "dev".to_owned(),
            AgentKind::Work,
            "Cluster {{context.params.inconnu}}".to_owned(),
        )
        .with_profile("qwen".to_owned());
        inserer_agent_brut(&db, alice.user_id, &gabarit).await;
        put_type(&db, "t", Some(SessionKind::Work), Some("dev"), &["dev"]).await;
        inserer_contexte_prive(&db, alice.user_id, "c1", Some("t")).await;

        let provider = Arc::new(ScriptedProvider::new(vec![Ok(final_text("jamais rendu"))]));
        let manager = SessionManager::new(deps_with(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            None,
            Limits::default(),
        ));
        let handle = manager
            .open("alice", "c1", None)
            .await
            .expect("l'ouverture n'assemble pas : la session s'ouvre");
        let mut sub = manager
            .subscribe("alice", &handle.id)
            .await
            .expect("l'abonnement de la proprietaire reussit");

        for message in ["bonjour", "encore"] {
            manager
                .send("alice", &handle.id, message.to_owned(), None)
                .await
                .expect("le tour est lance et le tour suivant n'est pas refuse « turn active »");
            let kinds = drain(&mut sub).await;
            match kinds.last() {
                Some(SessionEventKind::TurnEnded {
                    turn,
                    outcome: crate::lymaille::interactive::event::SessionOutcome::Failed,
                    response,
                }) => {
                    assert_eq!(*turn, 1, "le rang du tour tente est 1 : {kinds:?}");
                    assert_eq!(
                        response, "session assembly failed",
                        "la reponse est le texte fixe, sans detail d'erreur"
                    );
                }
                autre => panic!("TurnEnded failed attendu en dernier : {autre:?} ({kinds:?})"),
            }
        }
        assert!(
            provider.requests().is_empty(),
            "le fournisseur n'est jamais appele : l'assemblage a echoue"
        );
    }

    /// Scenario « un second tour est refusé » : `Conflict("turn active")` pendant que le premier
    /// court, et le premier poursuit jusqu'au bout.
    #[tokio::test(flavor = "multi_thread")]
    async fn un_second_tour_est_refuse() {
        let db = test_db().await;
        setup_work(&db).await;
        let hang = Hang::new();
        let manager = SessionManager::new(deps_with(
            db.clone(),
            Arc::new(HangFactory(Arc::clone(&hang))),
            None,
            Limits::default(),
        ));
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let sub = manager.subscribe("alice", &handle.id).await.expect("abonnement");
        manager
            .send("alice", &handle.id, "premier".to_owned(), None)
            .await
            .expect("le premier tour est lance");
        wait_entered(&hang).await;

        let refus = manager
            .send("alice", &handle.id, "second".to_owned(), None)
            .await
            .expect_err("un tour est deja actif");
        match refus {
            crate::lymaille::error::LymailleError::Conflict(message) => {
                assert_eq!(message, "turn active", "le conflit nomme l'etat : {message}");
            }
            autre => panic!("une `Conflict` est attendue, obtenu : {autre:?}"),
        }
        drop(sub);
        let sub = manager
            .subscribe("alice", &handle.id)
            .await
            .expect("reabonnement");
        let mut sub = sub;
        // Le premier tour poursuit : il etait bloque dans le provider, on le libere et il
        // s'acheve sans que le refus du second l'ait interrompu.
        hang.release.add_permits(1);
        let kinds = drain(&mut sub).await;
        assert!(
            matches!(kinds.last(), Some(SessionEventKind::TurnEnded { .. })),
            "le premier tour se termine normalement : {kinds:?}"
        );
    }

    /// Scenario « les sessions sont cloisonnées » : `send`, `subscribe`, `cancel`, `resume` par
    /// un autre, comme par un identifiant inconnu, sont le même `NotFound`.
    #[tokio::test(flavor = "multi_thread")]
    async fn les_sessions_sont_cloisonnees() {
        let db = test_db().await;
        setup_work(&db).await;
        let bob = compte(&db, "bob", false).await;
        let _ = bob;
        let provider = Arc::new(ScriptedProvider::new(Vec::new()));
        let manager = SessionManager::new(deps_with(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            None,
            Limits::default(),
        ));
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let inconnu = SessionId::new("s-inconnu").expect("identifiant de test");

        let textes: Vec<String> = vec![
            manager
                .send("bob", &handle.id, "x".to_owned(), None)
                .await
                .expect_err("bob ne parle pas dans la session d'une autre")
                .to_string(),
            format!(
                "{}",
                manager
                    .subscribe("bob", &handle.id)
                    .await
                    .expect_err("bob ne s'abonne pas a la session d'une autre")
            ),
            format!(
                "{}",
                manager
                    .cancel("bob", &handle.id)
                    .await
                    .expect_err("bob n'annule pas le tour d'une autre")
            ),
            format!(
                "{}",
                manager
                    .resume("bob", &handle.id)
                    .await
                    .expect_err("bob ne reprend pas la session d'une autre")
            ),
            format!(
                "{}",
                manager
                    .resume("bob", &inconnu)
                    .await
                    .expect_err("une session inconnue est le meme refus")
            ),
        ];
        for texte in &textes[1..] {
            assert_eq!(texte, &textes[0], "les refus sont indiscernables");
        }
        assert!(
            textes[0].contains("MRD-LYMAILLE-010"),
            "le refus cite NotFound (MRD-LYMAILLE-010) : {}",
            textes[0]
        );
    }

    /// Scenario « un tour survit à la déconnexion du client » : l'abonné détruit, le tour se
    /// termine et l'état est sauvegardé (la tâche du tour est détachée de la requête).
    #[tokio::test(flavor = "multi_thread")]
    async fn un_tour_survit_a_la_deconnexion_du_client() {
        let db = test_db().await;
        setup_work(&db).await;
        let provider = Arc::new(ScriptedProvider::new(vec![Ok(final_text("reponse finale"))]));
        let manager = SessionManager::new(deps_with(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            None,
            Limits::default(),
        ));
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let sub = manager.subscribe("alice", &handle.id).await.expect("abonnement");
        manager
            .send("alice", &handle.id, "bonjour".to_owned(), None)
            .await
            .expect("le tour est lance");
        drop(sub);
        // Le client est parti ; `TurnEnded` a ete emis vers une file sans abonné (diffusion
        // abandonnee, `./hub.sdd`) — la trace en est l'etat sauvegarde par le tour acheve.
        wait_state(&db, "alice", &handle.id, |etat| {
            etat.contains("bonjour") && etat.contains("reponse finale")
        })
        .await;
    }

    /// Scenario « annuler » : `true` pendant le tour, fin `Cancelled`, `false` ensuite.
    #[tokio::test(flavor = "multi_thread")]
    async fn annuler_un_tour() {
        let db = test_db().await;
        setup_work(&db).await;
        let hang = Hang::new();
        // Le provider bloque jusqu'a liberation explicite ; l'annulation doit l'interrompre
        // avant : seul le sondage d'annulation arrete le tour.
        let manager = SessionManager::new(deps_with(
            db.clone(),
            Arc::new(HangFactory(Arc::clone(&hang))),
            None,
            Limits::default(),
        ));
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let mut sub = manager.subscribe("alice", &handle.id).await.expect("abonnement");
        manager
            .send("alice", &handle.id, "long".to_owned(), None)
            .await
            .expect("le tour long est lance");
        wait_entered(&hang).await;

        assert!(
            manager.cancel("alice", &handle.id).await.expect("cancel"),
            "un tour etait actif"
        );
        let kinds = drain(&mut sub).await;
        match kinds.last() {
            Some(SessionEventKind::TurnEnded { outcome, .. }) => assert_eq!(
                *outcome,
                crate::lymaille::interactive::event::SessionOutcome::Cancelled,
                "le tour se termine annule : {kinds:?}"
            ),
            autre => panic!("TurnEnded attendu en dernier : {autre:?}"),
        }
        assert!(
            !manager.cancel("alice", &handle.id).await.expect("cancel"),
            "plus aucun tour actif apres la fin"
        );
    }

    /// Scenario « reprendre après redémarrage » : gestionnaire neuf, `resume` puis `send` —
    /// l'historique précédent est présent dans la reprise comme dans la requête au modèle.
    #[tokio::test(flavor = "multi_thread")]
    async fn reprendre_apres_redemarrage() {
        let db = test_db().await;
        setup_work(&db).await;
        let premier = Arc::new(ScriptedProvider::new(vec![Ok(final_text("reponse un"))]));
        let manager = SessionManager::new(deps_with(
            db.clone(),
            Arc::new(ScriptFactory(premier)),
            None,
            Limits::default(),
        ));
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let mut sub = manager.subscribe("alice", &handle.id).await.expect("abonnement");
        manager
            .send("alice", &handle.id, "bonjour".to_owned(), None)
            .await
            .expect("premier tour lance");
        drain(&mut sub).await;
        drop(sub);

        // « Redémarrage » : un gestionnaire neuf sur la même base.
        let second = Arc::new(ScriptedProvider::new(vec![Ok(final_text("reponse deux"))]));
        let manager = SessionManager::new(deps_with(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&second))),
            None,
            Limits::default(),
        ));
        let repris = manager
            .resume("alice", &handle.id)
            .await
            .expect("la reprise reussit");
        assert_eq!(repris.kind, SessionKind::Work, "la nature est rechargee");
        assert_eq!(repris.agent_id, "dev", "l'agent est recharge");
        assert_eq!(repris.context, "c1", "le contexte est recharge");
        let mut sub = manager
            .subscribe("alice", &handle.id)
            .await
            .expect("reabonnement");
        manager
            .send("alice", &handle.id, "la suite".to_owned(), None)
            .await
            .expect("le tour est relance");
        drain(&mut sub).await;

        let requetes = second.requests();
        let premier = requetes.last().expect("le modele a ete appele apres la reprise");
        let messages =
            serde_json::to_value(premier.messages()).expect("les messages de la requete se serialisent");
        let texte = messages.to_string();
        assert!(
            texte.contains("bonjour") && texte.contains("reponse un"),
            "l'historique precedent est present dans la reprise : {texte}"
        );
    }

    /// Scenario « reprise avec avis » : l'agent modifié depuis le dernier tour est rendu en
    /// `notices` non vides, la reprise continue.
    #[tokio::test(flavor = "multi_thread")]
    async fn reprise_avec_avis() {
        let db = test_db().await;
        setup_work(&db).await;
        let provider = Arc::new(ScriptedProvider::new(vec![Ok(final_text("reponse un"))]));
        let manager = SessionManager::new(deps_with(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            None,
            Limits::default(),
        ));
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let mut sub = manager.subscribe("alice", &handle.id).await.expect("abonnement");
        manager
            .send("alice", &handle.id, "bonjour".to_owned(), None)
            .await
            .expect("tour lance");
        drain(&mut sub).await;
        drop(sub);

        let alice = compte(&db, "alice", false).await;
        // [B2] `with_modules` supprimé (`lymaille` 0.4.0).
        let modifie = AgentDefinition::new("dev".to_owned(), AgentKind::Work, "un prompt revise".to_owned())
            .with_profile("qwen".to_owned());
        put_agent(&db, &alice, &modifie).await;

        let second = Arc::new(ScriptedProvider::new(Vec::new()));
        let manager = SessionManager::new(deps_with(
            db.clone(),
            Arc::new(ScriptFactory(second)),
            None,
            Limits::default(),
        ));
        let repris = manager
            .resume("alice", &handle.id)
            .await
            .expect("la reprise continue malgré l'écart");
        assert!(
            !repris.notices.is_empty(),
            "l'empreinte changee est rendue en avis"
        );
    }

    /// Scenario « la nature vient du type, l'agent doit être autorisé » : ouvrir une `Config`
    /// n'exige aucun admin (FR-9) ; l'agent hors `allowed_agents` est le `Forbidden` typé
    /// `MRD-LYMAILLE-002` (AC-19). Les noms d'agents portent `_` : la grammaire d'identifiants
    /// de `lymaille` (`DEC-9`) refuse le tiret, les noms du scenario sont illustratifs.
    #[tokio::test(flavor = "multi_thread")]
    async fn la_nature_vient_du_type_l_agent_doit_etre_autorise() {
        let db = test_db().await;
        wire_catalog(&db).await;
        let alice = compte(&db, "alice", false).await;
        put_agent(&db, &alice, &agent("a_config", AgentKind::Config)).await;
        put_agent(&db, &alice, &agent("a_work", AgentKind::Work)).await;
        put_type(
            &db,
            "t",
            Some(SessionKind::Config),
            Some("a_config"),
            &["a_config"],
        )
        .await;
        inserer_contexte_prive(&db, alice.user_id, "c1", Some("t")).await;

        let provider = Arc::new(ScriptedProvider::new(Vec::new()));
        let manager = SessionManager::new(deps_with(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            None,
            Limits::default(),
        ));

        let handle = manager
            .open("alice", "c1", None)
            .await
            .expect("ouvrir une Config n'exige aucun admin (FR-9)");
        assert_eq!(handle.kind, SessionKind::Config, "la nature vient du type");
        assert_eq!(handle.agent_id, "a_config", "l'agent est le defaut du type");

        let refus = manager
            .open("alice", "c1", Some("a_work"))
            .await
            .expect_err("a_work n'appartient pas a allowed_agents");
        match &refus {
            crate::lymaille::error::LymailleError::Forbidden(message) => {
                assert_eq!(
                    message, "agent not allowed for this context type",
                    "le refus nomme la regle : {message}"
                );
            }
            autre => panic!("un `Forbidden` est attendu, obtenu : {autre:?}"),
        }
        assert!(
            refus.to_string().contains("MRD-LYMAILLE-002"),
            "l'erreur typée cite MRD-LYMAILLE-002 (AC-19) : {refus}"
        );
    }

    /// Tâche « Alignement `lymaille` 0.2.0 » (`./manager.sdd`, `Must` `DEC-28` révisé) : un type
    /// sans `default_agent` (lu dans le `ContextType` amont, plus en colonne) exige un agent
    /// explicite — `InvalidDefinition("agent required: the context type has no default agent")` ;
    /// avec un agent explicite autorisé, la session s'ouvre et la nature vient de cet agent.
    #[tokio::test(flavor = "multi_thread")]
    async fn un_type_sans_defaut_exige_un_agent_explicite() {
        let db = test_db().await;
        wire_catalog(&db).await;
        let alice = compte(&db, "alice", false).await;
        put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
        put_type(&db, "t", None, None, &["dev"]).await;
        inserer_contexte_prive(&db, alice.user_id, "c1", Some("t")).await;

        let provider = Arc::new(ScriptedProvider::new(Vec::new()));
        let manager = SessionManager::new(deps_with(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            None,
            Limits::default(),
        ));

        let refus = manager
            .open("alice", "c1", None)
            .await
            .expect_err("un type sans agent par défaut sans agent explicite est refusé");
        match &refus {
            crate::lymaille::error::LymailleError::InvalidDefinition(message) => {
                assert_eq!(
                    message, "agent required: the context type has no default agent",
                    "le refus nomme la regle : {message}"
                );
            }
            autre => panic!("un `InvalidDefinition` est attendu, obtenu : {autre:?}"),
        }

        let handle = manager
            .open("alice", "c1", Some("dev"))
            .await
            .expect("un agent explicite autorise l'ouverture sur un type sans defaut");
        assert_eq!(
            handle.kind,
            SessionKind::Work,
            "sans session_kind du type, la nature vient de l'agent"
        );
        assert_eq!(handle.agent_id, "dev");
    }

    /// Tâche « Alignement `lymaille` 0.2.0 » (`./manager.sdd`, `Must`) : `lymaille::resolve_start`
    /// résout le `default_agent` du type contre le catalogue d'agents — un défaut introuvable est
    /// un `InvalidDefinition`, aucune session n'est créée.
    #[tokio::test(flavor = "multi_thread")]
    async fn un_defaut_de_type_introuvable_refuse_l_ouverture() {
        let db = test_db().await;
        wire_catalog(&db).await;
        let alice = compte(&db, "alice", false).await;
        put_type(&db, "t", Some(SessionKind::Work), Some("ghost"), &["ghost"]).await;
        inserer_contexte_prive(&db, alice.user_id, "c1", Some("t")).await;

        let provider = Arc::new(ScriptedProvider::new(Vec::new()));
        let manager = SessionManager::new(deps_with(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            None,
            Limits::default(),
        ));

        let refus = manager
            .open("alice", "c1", None)
            .await
            .expect_err("le default_agent du type doit exister dans le catalogue");
        assert!(
            matches!(refus, crate::lymaille::error::LymailleError::InvalidDefinition(_)),
            "resolve_start rend un `InvalidDefinition`, obtenu : {refus:?}"
        );
        let compte_sessions = Query::select()
            .column(Alias::new("session_id"))
            .from(Alias::new(super::SESSIONS_TABLE))
            .to_owned();
        let lignes = db
            .query_all(&compte_sessions)
            .await
            .expect("comptage des sessions");
        assert!(
            lignes.is_empty(),
            "aucune session n'est creee sur un defaut insoluble"
        );
    }

    /// Tâche « Test de garde (C-TESTS) » (`./manager.sdd`, arbitrage du 2026-11-06) : un
    /// `default_agent` de type absent du catalogue refuse l'ouverture **même avec un agent
    /// explicite valide** — `resolve_start` du type précède la sélection d'agent (`agent.or_else`
    /// sur le défaut, puis `allowed_agents`). Type `t` dont le défaut nomme `ghost` (jamais écrit
    /// dans le catalogue), agent explicite `dev` existant et autorisé : `InvalidDefinition`,
    /// aucune session créée.
    #[tokio::test(flavor = "multi_thread")]
    async fn un_default_agent_introuvable_refuse_meme_avec_agent_explicite() {
        let db = test_db().await;
        wire_catalog(&db).await;
        let alice = compte(&db, "alice", false).await;
        put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
        put_type(&db, "t", Some(SessionKind::Work), Some("ghost"), &["dev"]).await;
        inserer_contexte_prive(&db, alice.user_id, "c1", Some("t")).await;

        let provider = Arc::new(ScriptedProvider::new(Vec::new()));
        let manager = SessionManager::new(deps_with(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            None,
            Limits::default(),
        ));

        let refus = manager
            .open("alice", "c1", Some("dev"))
            .await
            .expect_err("un default_agent introuvable refuse l'ouverture meme avec un agent explicite");
        assert!(
            matches!(refus, crate::lymaille::error::LymailleError::InvalidDefinition(_)),
            "resolve_start precede la selection d'agent et rend un `InvalidDefinition`, obtenu : {refus:?}"
        );
        assert_eq!(session_count(&db).await, 0, "aucune session creee");
    }

    /// Scenario « un contexte sans type exploitable est refusé », premier cas : un contexte dont
    /// la colonne `context_type` n'est pas posée. Aucun type résolvable : `InvalidDefinition` au
    /// message exact, aucune session créée.
    #[tokio::test(flavor = "multi_thread")]
    async fn un_contexte_sans_context_type_est_refuse() {
        let db = test_db().await;
        wire_catalog(&db).await;
        let alice = compte(&db, "alice", false).await;
        inserer_contexte_prive(&db, alice.user_id, "c_sans_type", None).await;

        let provider = Arc::new(ScriptedProvider::new(Vec::new()));
        let manager = SessionManager::new(deps_with(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            None,
            Limits::default(),
        ));

        let refus = manager
            .open("alice", "c_sans_type", None)
            .await
            .expect_err("un contexte sans context_type ne doit ouvrir de session");
        match refus {
            crate::lymaille::error::LymailleError::InvalidDefinition(message) => assert_eq!(
                message, "context has no usable type",
                "le refus nomme la regle : {message}"
            ),
            autre => panic!("un `InvalidDefinition` est attendu : {autre:?}"),
        }
        assert_eq!(session_count(&db).await, 0, "aucune session creee");
    }

    /// Scenario « un contexte sans type exploitable est refusé », deuxième cas : le
    /// `context_type` du contexte ne désigne aucun type existant. Le type introuvable rend le même
    /// `InvalidDefinition` que l'absence de référence, aucune session créée.
    #[tokio::test(flavor = "multi_thread")]
    async fn un_contexte_de_type_inexistant_est_refuse() {
        let db = test_db().await;
        wire_catalog(&db).await;
        let alice = compte(&db, "alice", false).await;
        inserer_contexte_prive(&db, alice.user_id, "c_fantome", Some("t_fantome")).await;

        let provider = Arc::new(ScriptedProvider::new(Vec::new()));
        let manager = SessionManager::new(deps_with(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            None,
            Limits::default(),
        ));

        let refus = manager
            .open("alice", "c_fantome", None)
            .await
            .expect_err("un context_type sans type existant ne doit ouvrir de session");
        match refus {
            crate::lymaille::error::LymailleError::InvalidDefinition(message) => assert_eq!(
                message, "context has no usable type",
                "le refus nomme la regle : {message}"
            ),
            autre => panic!("un `InvalidDefinition` est attendu : {autre:?}"),
        }
        assert_eq!(session_count(&db).await, 0, "aucune session creee");
    }

    /// Scenario « un contexte sans type exploitable est refusé », troisième cas (spec amendée par
    /// l'arbitrage du 2026-11-06) : un contexte dont le type n'a qu'un `draft` (`active` nul) est
    /// refusé par le même `InvalidDefinition("context has no usable type")` — l'ouverture se lit
    /// sur la version **active** comme `get_type`, sans repli sur le brouillon, même si le
    /// brouillon porte un type par ailleurs exploitable. Aucune session créée.
    #[tokio::test(flavor = "multi_thread")]
    async fn un_contexte_de_type_au_seul_draft_est_refuse() {
        let db = test_db().await;
        wire_catalog(&db).await;
        let alice = compte(&db, "alice", false).await;
        put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
        put_type_au_seul_draft(&db, "t_brouillon", Some(SessionKind::Work), Some("dev"), &["dev"]).await;
        inserer_contexte_prive(&db, alice.user_id, "c_brouillon", Some("t_brouillon")).await;

        let provider = Arc::new(ScriptedProvider::new(Vec::new()));
        let manager = SessionManager::new(deps_with(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            None,
            Limits::default(),
        ));

        let refus = manager
            .open("alice", "c_brouillon", None)
            .await
            .expect_err("un type au seul draft ne doit ouvrir de session");
        match refus {
            crate::lymaille::error::LymailleError::InvalidDefinition(message) => assert_eq!(
                message, "context has no usable type",
                "le refus nomme la regle : {message}"
            ),
            autre => panic!("un `InvalidDefinition` est attendu : {autre:?}"),
        }
        assert_eq!(session_count(&db).await, 0, "aucune session creee");
    }

    /// Scenario « un contexte créé par le CRUD s'ouvre » (issue #74) : cohérence hooks ↔
    /// ouverture. Un contexte du catalogue `G_home` de type `G_home` est créé par le CRUD d'un
    /// administrateur (hooks réels de `../definitions/catalog_context.rs`, politique `AdminOnly`
    /// du moteur), un contexte privé `dev` de type `G_home` par le CRUD d'alice (hooks réels de
    /// `../definitions/user_context.rs`) ; les deux sessions s'ouvrent ensuite sur `alice` : ce
    /// que les hooks acceptent comme `context_type` (`G_…`) est exactement ce que
    /// `resolve_start` résout à l'ouverture.
    #[tokio::test(flavor = "multi_thread")]
    async fn un_contexte_cree_par_le_crud_souvre() {
        use crate::auth::AuthPrincipal;
        use crate::auth::PrincipalSource;
        use crate::lymaille::definitions::catalog_context;
        use crate::lymaille::definitions::user_context;

        fn principal_avec(subject: &str) -> AuthPrincipal {
            AuthPrincipal {
                subject: subject.to_owned(),
                email: None,
                preferred_username: None,
                source: PrincipalSource::ApiToken { token_id: 1 },
            }
        }

        let db = test_db().await;
        wire_catalog(&db).await;
        let alice = compte(&db, "alice", false).await;
        compte(&db, "admin", true).await;
        put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
        put_type(&db, "G_home", Some(SessionKind::Work), Some("dev"), &["dev"]).await;

        // Given — catalogue : un contexte `G_home` de type `G_home` créé par le CRUD d'un admin
        // (le hook `before_create` de `catalog_context.rs` valide et dérive `name`, la politique
        // `AdminOnly` est celle du moteur).
        let brute = serde_json::to_value(
            ToolsetContext::new("G_home".to_owned(), ContextLevel::Shared)
                .expect("le contexte de fixture se construit"),
        )
        .expect("le contexte se serialise");
        crate::rest::core::create::<catalog_context::Entity>(
            &db,
            &principal_avec("admin"),
            catalog_context::Model {
                id: 0,
                name: "que-le-hook-reecrit".to_owned(),
                context: brute,
                context_type: Some("G_home".to_owned()),
                created_at: chrono::Utc::now(),
                managed_by: None,
                managed_version: None,
                managed_digest: None,
            },
        )
        .await
        .expect("l'admin cree le contexte du catalogue par le CRUD (hook reel)");

        // Given — privé : un contexte `dev` de type `G_home` créé par le CRUD d'alice (hook réel
        // de `user_context.rs`, `owner_id` posé par l'injection du propriétaire).
        let brute_prive = serde_json::to_value(
            ToolsetContext::new("dev".to_owned(), ContextLevel::User)
                .expect("le contexte de fixture se construit"),
        )
        .expect("le contexte se serialise");
        crate::rest::core::create::<user_context::Entity>(
            &db,
            &principal_avec("alice"),
            user_context::Model {
                id: 0,
                owner_id: 0,
                name: "que-le-hook-reecrit".to_owned(),
                context: brute_prive,
                context_type: Some("G_home".to_owned()),
                created_at: chrono::Utc::now(),
            },
        )
        .await
        .expect("alice cree son contexte prive par le CRUD (hook reel)");

        let provider = Arc::new(ScriptedProvider::new(Vec::new()));
        let manager = SessionManager::new(deps_with(
            db.clone(),
            Arc::new(ScriptFactory(provider)),
            None,
            Limits::default(),
        ));

        // Then — les deux contextes acceptés par les hooks s'ouvrent à l'identique.
        for contexte in ["G_home", "dev"] {
            let handle = manager
                .open("alice", contexte, None)
                .await
                .unwrap_or_else(|erreur| {
                    panic!(
                        "le contexte {contexte} accepte par les hooks doit ouvrir une session : {erreur:?}"
                    )
                });
            assert_eq!(
                handle.kind,
                SessionKind::Work,
                "la nature vient du type `G_home` pour {contexte}"
            );
            assert_eq!(
                handle.agent_id, "dev",
                "l'agent par défaut du type pour {contexte}"
            );
            assert_eq!(handle.context, contexte, "le contexte est celui ouvert");
        }
    }

    /// Scenario « un contexte hôte exige un agent de travail explicite » : les trois volets de
    /// l'arbitrage hôte (`H_…` sans type, agent obligatoire, nature `Work` seulement).
    #[tokio::test(flavor = "multi_thread")]
    async fn un_contexte_hote_exige_un_agent_de_travail_explicite() {
        let db = test_db().await;
        wire_catalog(&db).await;
        let alice = compte(&db, "alice", false).await;
        put_agent(&db, &alice, &agent("a_work", AgentKind::Work)).await;
        put_agent(&db, &alice, &agent("a_config", AgentKind::Config)).await;

        let host = Arc::new(SpyHost) as SharedHost;
        let provider = Arc::new(ScriptedProvider::new(Vec::new()));
        let manager = SessionManager::new(deps_with(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            Some(host),
            Limits::default(),
        ));

        let refus = manager
            .open("alice", "H_sbx", None)
            .await
            .expect_err("le contexte hote n'a pas de defaut");
        assert!(
            matches!(&refus, crate::lymaille::error::LymailleError::InvalidDefinition(message)
                if message == "host sessions need an explicit agent"),
            "un agent explicite est exige : {refus:?}"
        );

        let handle = manager
            .open("alice", "H_sbx", Some("a_work"))
            .await
            .expect("une session Work s'ouvre sur le contexte hote");
        assert_eq!(
            handle.kind,
            SessionKind::Work,
            "la nature d'un contexte hote est Work"
        );
        assert_eq!(handle.context, "H_sbx", "le contexte hote est persiste");

        let refus = manager
            .open("alice", "H_sbx", Some("a_config"))
            .await
            .expect_err("une Config ne s'ouvre pas sur un contexte hote");
        assert!(
            matches!(&refus, crate::lymaille::error::LymailleError::InvalidDefinition(message)
                if message == "host contexts do not open config sessions"),
            "la Config est refusee sur H_ : {refus:?}"
        );
    }

    /// Scenario « le contexte de la session est immuable » : le tour qui sauvegarde la ligne
    /// laisse `context` à `c1` alors que `state` et `updated_at` bougent, et `resume` rend `c1`.
    #[tokio::test(flavor = "multi_thread")]
    async fn le_contexte_de_la_session_est_immuable() {
        let db = test_db().await;
        setup_work(&db).await;
        let provider = Arc::new(ScriptedProvider::new(vec![Ok(final_text("reponse"))]));
        let manager = SessionManager::new(deps_with(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            None,
            Limits::default(),
        ));
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        assert_eq!(
            context_column(&db, "alice", &handle.id).await.as_deref(),
            Some("c1"),
            "la colonne context est posee a l'ouverture"
        );
        let avant = {
            let stores = LymailleStores::new(db.clone(), "alice".to_owned());
            let state = stores
                .sessions()
                .load(&handle.id)
                .await
                .expect("etat relu")
                .expect("etat present");
            state.to_json().expect("l'etat se serialise")
        };

        let mut sub = manager.subscribe("alice", &handle.id).await.expect("abonnement");
        manager
            .send("alice", &handle.id, "bonjour".to_owned(), None)
            .await
            .expect("le tour est lance");
        drain(&mut sub).await;

        assert_eq!(
            context_column(&db, "alice", &handle.id).await.as_deref(),
            Some("c1"),
            "le save du tour n'a pas touche la colonne context (DEC-28)"
        );
        let apres = {
            let stores = LymailleStores::new(db.clone(), "alice".to_owned());
            let state = stores
                .sessions()
                .load(&handle.id)
                .await
                .expect("etat relu")
                .expect("etat present");
            state.to_json().expect("l'etat se serialise")
        };
        assert_ne!(avant, apres, "l'etat a bien change sous le tour");

        let repris = manager.resume("alice", &handle.id).await.expect("reprise");
        assert_eq!(repris.context, "c1", "la reprise rend le contexte persiste");
    }

    /// Scenario « plafond de sessions ouvertes » : `max_open_per_user = 2`, la troisième d'un
    /// non admin est refusée ; l'admin y parvient.
    #[tokio::test(flavor = "multi_thread")]
    async fn plafond_de_sessions_ouvertes() {
        let db = test_db().await;
        wire_catalog(&db).await;
        let alice = compte(&db, "alice", false).await;
        put_agent(&db, &alice, &agent("dev", AgentKind::Work)).await;
        put_type(&db, "t", Some(SessionKind::Work), Some("dev"), &["dev"]).await;
        inserer_contexte_prive(&db, alice.user_id, "c1", Some("t")).await;
        let root = compte(&db, "root", true).await;
        put_agent(&db, &root, &agent("dev", AgentKind::Work)).await;
        inserer_contexte_prive(&db, root.user_id, "c1", Some("t")).await;

        let provider = Arc::new(ScriptedProvider::new(Vec::new()));
        let manager = SessionManager::new(deps_with(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            None,
            Limits {
                max_open_per_user: 2,
                ..Limits::default()
            },
        ));
        manager.open("alice", "c1", None).await.expect("premiere session");
        manager.open("alice", "c1", None).await.expect("seconde session");
        let refus = manager
            .open("alice", "c1", None)
            .await
            .expect_err("le plafond s'applique");
        match refus {
            crate::lymaille::error::LymailleError::Forbidden(message) => {
                assert_eq!(message, "too many open sessions", "le refus nomme le plafond");
            }
            autre => panic!("un `Forbidden` est attendu, obtenu : {autre:?}"),
        }
        manager
            .open("root", "c1", None)
            .await
            .expect("l'admin est exempte du plafond");
    }

    /// Scenario « le jeton n'est jamais persisté » : ni l'état sauvegardé, ni les événements ne
    /// portent le jeton `forward` du tour (les traces n'en portent pas non plus : le jeton
    /// n'est jamais passé à `tracing`, vérifié à la lecture du chemin d'assemblage).
    #[tokio::test(flavor = "multi_thread")]
    async fn le_jeton_nest_jamais_persiste() {
        let db = test_db().await;
        setup_work(&db).await;
        let provider = Arc::new(ScriptedProvider::new(vec![Ok(final_text("reponse"))]));
        let manager = SessionManager::new(deps_with(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            None,
            Limits::default(),
        ));
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let mut sub = manager.subscribe("alice", &handle.id).await.expect("abonnement");
        manager
            .send(
                "alice",
                &handle.id,
                "bonjour".to_owned(),
                Some(Zeroizing::new("JETON-NE-PAS-PERSISTER".to_owned())),
            )
            .await
            .expect("le tour est lance avec le jeton");
        let kinds = drain(&mut sub).await;

        let etat = {
            let stores = LymailleStores::new(db.clone(), "alice".to_owned());
            let state = stores
                .sessions()
                .load(&handle.id)
                .await
                .expect("etat relu")
                .expect("etat present");
            state.to_json().expect("l'etat se serialise")
        };
        assert!(
            !etat.contains("JETON-NE-PAS-PERSISTER"),
            "l'etat sauvegarde ne porte pas le jeton"
        );
        let evenements = serde_json::to_value(&kinds).expect("les kinds des evenements se serialisent");
        assert!(
            !evenements.to_string().contains("JETON-NE-PAS-PERSISTER"),
            "les diffuses ne portent pas le jeton"
        );
    }

    /// Scenario « fermer libère la session » (spec amendée 2026-11-05) : `close` pendant un tour
    /// actif — le tour est annulé, le hub est fermé, et `send` rend ensuite le même `NotFound`
    /// qu'une session absente ; l'état persisté demeure relisible par `resume`.
    #[tokio::test(flavor = "multi_thread")]
    async fn fermer_libere_la_session() {
        let db = test_db().await;
        setup_work(&db).await;
        let hang = Hang::new();
        // Le provider bloque jusqu'a liberation explicite : seul l'annulation termine le tour.
        let manager = SessionManager::new(deps_with(
            db.clone(),
            Arc::new(HangFactory(Arc::clone(&hang))),
            None,
            Limits::default(),
        ));
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let mut sub = manager.subscribe("alice", &handle.id).await.expect("abonnement");
        manager
            .send("alice", &handle.id, "long".to_owned(), None)
            .await
            .expect("le tour long est lance");
        wait_entered(&hang).await;

        manager.close("alice", &handle.id).await;

        // Le tour en vol est annulé : le provider bloque éternellement, seule l'annulation a pu
        // le terminer — le verrou rend un tour inactif.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while manager
            .cancel("alice", &handle.id)
            .await
            .expect("la session cloisonnee repond de son tour")
        {
            assert!(
                tokio::time::Instant::now() < deadline,
                "le tour n'a jamais ete annule"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // Hub fermé : après les événements mis en file, l'abonné est rupture par `Closed`.
        loop {
            let rendu = tokio::time::timeout(Duration::from_secs(5), sub.recv())
                .await
                .expect("un evenement ou une rupture dans le delai");
            if rendu.is_err() {
                assert_eq!(
                    rendu.expect_err("le hub est ferme"),
                    SubscriptionError::Closed,
                    "la rupture est la fermeture du canal"
                );
                break;
            }
        }

        // `send` ultérieur : le même `NotFound` qu'une session absente.
        let refuse = manager
            .send("alice", &handle.id, "relance".to_owned(), None)
            .await
            .expect_err("une session fermee n'accepte plus de tour");
        let inconnu = SessionId::new("s-inconnu").expect("identifiant de test");
        let absent = manager
            .send("alice", &inconnu, "x".to_owned(), None)
            .await
            .expect_err("session absente de reference");
        assert_eq!(
            refuse.to_string(),
            absent.to_string(),
            "les refus sont indiscernables"
        );
        assert!(
            refuse.to_string().contains("MRD-LYMAILLE-010"),
            "le refus cite NotFound (MRD-LYMAILLE-010) : {refuse}"
        );

        // L'état persisté demeure : `resume` le relit et rend le contexte persisté.
        let repris = manager
            .resume("alice", &handle.id)
            .await
            .expect("l'etat persiste demeure relisible par resume");
        assert_eq!(repris.context, "c1", "la reprise relit le contexte de la ligne");
        assert_eq!(session_count(&db).await, 1, "la fermeture ne purge pas l'etat");
    }

    /// Scenario « list résume les sessions de l'appelant » (spec amendée 2026-11-05) : deux
    /// sessions d'alice (dont une dont le titre sensible est expurgé par le `Redactor` — le titre
    /// rendu est le titre d'affichage borné, jamais le contenu brut) et une de bob : la liste
    /// d'alice rend deux résumés, aucune trace de la session de bob.
    #[tokio::test(flavor = "multi_thread")]
    async fn list_resume_les_sessions_de_l_appelant() {
        let db = test_db().await;
        setup_work(&db).await;
        let bob = compte(&db, "bob", false).await;
        put_agent(&db, &bob, &agent("dev", AgentKind::Work)).await;
        inserer_contexte_prive(&db, bob.user_id, "c1", Some("t")).await;

        let provider = Arc::new(ScriptedProvider::new(vec![
            Ok(final_text("reponse alice")),
            Ok(final_text("reponse bob")),
        ]));
        let manager = SessionManager::new(deps_with(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            None,
            Limits::default(),
        ));
        let s1 = manager
            .open("alice", "c1", None)
            .await
            .expect("session 1 d'alice");
        let s2 = manager
            .open("alice", "c1", None)
            .await
            .expect("session 2 d'alice");
        let s3 = manager.open("bob", "c1", None).await.expect("session de bob");

        // Titre sensible d'alice : un premier message dont la queue dépasse la borne de
        // l'extrait ; celui de bob ne doit jamais traverser la liste d'alice.
        let mut sub = manager.subscribe("alice", &s1.id).await.expect("abonnement");
        manager
            .send(
                "alice",
                &s1.id,
                format!("MARQUEUR-SENSIBLE-{}-FIN-DE-LIGNE-SECRET", "x".repeat(80)),
                None,
            )
            .await
            .expect("le tour d'alice est lance");
        drain(&mut sub).await;
        let mut sub_bob = manager.subscribe("bob", &s3.id).await.expect("abonnement bob");
        manager
            .send("bob", &s3.id, "SECRET-DE-BOB-A-NE-JAMAIS-VOIR".to_owned(), None)
            .await
            .expect("le tour de bob est lance");
        drain(&mut sub_bob).await;

        let resumes = manager
            .list("alice", &SessionFilter::new())
            .await
            .expect("la liste d'alice reussit");
        assert_eq!(resumes.len(), 2, "deux resumés, ni plus ni moins : {resumes:?}");
        let mut rendus: Vec<&str> = resumes.iter().map(|resume| resume.id().as_str()).collect();
        rendus.sort_unstable();
        let mut attendus = vec![s1.id.as_str(), s2.id.as_str()];
        attendus.sort_unstable();
        assert_eq!(rendus, attendus, "les deux sessions d'alice, aucune de bob");

        for resume in &resumes {
            let etat = LymailleStores::new(db.clone(), "alice".to_owned())
                .sessions()
                .load(resume.id())
                .await
                .expect("etat relu")
                .expect("etat present");
            assert_eq!(
                resume.title(),
                etat.display_title(&Redactor::new()),
                "le titre du résumé est le titre d'affichage masqué par le `Redactor`"
            );
            assert_eq!(resume.agent(), "dev", "l'agent est celui de l'etat");
            assert_eq!(resume.kind(), SessionKind::Work, "la nature vient du type");
        }
        let titre_s1 = resumes
            .iter()
            .find(|resume| resume.id() == &s1.id)
            .expect("le résumé de la session au titre sensible")
            .title()
            .to_owned();
        assert!(
            titre_s1.contains("MARQUEUR-SENSIBLE"),
            "le titre d'affichage porte l'extrait de la premiere emission : {titre_s1}"
        );
        assert!(
            !titre_s1.contains("FIN-DE-LIGNE-SECRET"),
            "l'extrait est borné : la queue du titre sensible n'est pas affichee : {titre_s1}"
        );
        let rendu = format!("{resumes:?}");
        assert!(
            !rendu.contains("SECRET-DE-BOB") && !rendu.contains(s3.id.as_str()),
            "aucune trace de la session de bob : {rendu}"
        );
    }

    // ── Issue #81 lot 1 — porte de tour partagée (DSD `DEC-31`) ──────────────

    /// Scenario « deux répliques, un seul tour » : deux `SessionManager` sur la même base
    /// partagent un `TurnLock` de test ; le second `send` rend `Conflict("turn active")` sans
    /// lancer de tâche, et réussit une fois le premier tour fini.
    #[tokio::test(flavor = "multi_thread")]
    async fn deux_repliches_un_seul_tour() {
        let db = test_db().await;
        setup_work(&db).await;
        let porte = PorteDeTest::partagee();
        let hang_a = Hang::new();
        let hang_b = Hang::new();
        let manager_a = SessionManager::new(deps_porte(
            db.clone(),
            Arc::new(HangFactory(Arc::clone(&hang_a))),
            TurnGate::new(),
            Some(Arc::clone(&porte) as Arc<dyn ::lymaille::TurnLock>),
        ));
        let manager_b = SessionManager::new(deps_porte(
            db.clone(),
            Arc::new(HangFactory(Arc::clone(&hang_b))),
            TurnGate::new(),
            Some(Arc::clone(&porte) as Arc<dyn ::lymaille::TurnLock>),
        ));
        let handle = manager_a
            .open("alice", "c1", None)
            .await
            .expect("ouverture depuis la premiere replique");
        let mut sub_a = manager_a
            .subscribe("alice", &handle.id)
            .await
            .expect("abonnement a");
        manager_a
            .send("alice", &handle.id, "premier".to_owned(), None)
            .await
            .expect("le premier tour est lance");
        wait_entered(&hang_a).await;

        let refus = manager_b
            .send("alice", &handle.id, "second".to_owned(), None)
            .await
            .expect_err("la porte partagee refuse la seconde replique");
        match refus {
            crate::lymaille::error::LymailleError::Conflict(message) => {
                assert_eq!(message, "turn active", "le conflit nomme l'etat : {message}");
            }
            autre => panic!("une `Conflict` est attendue, obtenu : {autre:?}"),
        }
        assert!(
            !hang_b.entered.load(AtomicOrdering::SeqCst),
            "aucune tache de tour n'est lancee sur la seconde replique"
        );

        // Le premier tour se termine ; la porte partagée est alors libre — la marque du
        // relâchement étant asynchrone (fin de tâche détachée), le second y parvient au plus
        // tard après cette attente.
        hang_a.release.add_permits(1);
        let kinds_a = drain(&mut sub_a).await;
        assert!(
            matches!(kinds_a.last(), Some(SessionEventKind::TurnEnded { .. })),
            "le premier tour se termine : {kinds_a:?}"
        );
        let mut sub_b = manager_b
            .subscribe("alice", &handle.id)
            .await
            .expect("abonnement b");
        let delai = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match manager_b
                    .send("alice", &handle.id, "second bis".to_owned(), None)
                    .await
                {
                    Ok(()) => return,
                    Err(crate::lymaille::error::LymailleError::Conflict(_)) => {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                    Err(autre) => panic!("un autre refus que le conflit : {autre:?}"),
                }
            }
        })
        .await;
        assert!(
            delai.is_ok(),
            "la porte partagée s'est libérée après le premier tour"
        );
        wait_entered(&hang_b).await;
        hang_b.release.add_permits(1);
        let kinds_b = drain(&mut sub_b).await;
        assert!(
            matches!(kinds_b.last(), Some(SessionEventKind::TurnEnded { .. })),
            "le tour de la seconde replique aboutit : {kinds_b:?}"
        );
    }

    /// Scenario « la porte partagée refuse sans retenir la porte locale » : le refus de la
    /// porte partagée relâche le permis local aussitôt ; libérée, le `send` suivant réussit.
    #[tokio::test(flavor = "multi_thread")]
    async fn la_porte_partagee_refuse_sans_retenir_la_porte_locale() {
        let db = test_db().await;
        setup_work(&db).await;
        let gate = TurnGate::new();
        let porte = PorteDeTest::partagee();
        porte.set_mode(ModePorte::Refuse);
        let provider = Arc::new(ScriptedProvider::new(vec![Ok(final_text("enfin"))]));
        let manager = SessionManager::new(deps_porte(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            gate.clone(),
            Some(Arc::clone(&porte) as Arc<dyn ::lymaille::TurnLock>),
        ));
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let refus = manager
            .send("alice", &handle.id, "refuse".to_owned(), None)
            .await
            .expect_err("la porte partagee refuse");
        match refus {
            crate::lymaille::error::LymailleError::Conflict(message) => {
                assert_eq!(message, "turn active", "le conflit nomme l'etat : {message}");
            }
            autre => panic!("une `Conflict` est attendue, obtenu : {autre:?}"),
        }
        assert!(
            !gate.is_active(&handle.id),
            "le refus de la porte partagee ne retient pas la porte locale"
        );

        porte.set_mode(ModePorte::Partagee);
        let mut sub = manager.subscribe("alice", &handle.id).await.expect("abonnement");
        manager
            .send("alice", &handle.id, "enfin".to_owned(), None)
            .await
            .expect("le second send reussit une fois la porte partagee liberee");
        let kinds = drain(&mut sub).await;
        assert!(
            matches!(kinds.last(), Some(SessionEventKind::TurnEnded { .. })),
            "le tour part quand la porte partagee accepte : {kinds:?}"
        );
    }

    /// Scenario « une panne de la porte partagée est une erreur retryable » : `TurnLock` de
    /// test en panne → `Run { retryable: true }`, aucun tour lancé, porte locale libre.
    #[tokio::test(flavor = "multi_thread")]
    async fn une_panne_de_la_porte_partagee_est_une_erreur_retryable() {
        let db = test_db().await;
        setup_work(&db).await;
        let gate = TurnGate::new();
        let porte = PorteDeTest::partagee();
        porte.set_mode(ModePorte::Panne);
        let hang = Hang::new();
        let manager = SessionManager::new(deps_porte(
            db.clone(),
            Arc::new(HangFactory(Arc::clone(&hang))),
            gate.clone(),
            Some(Arc::clone(&porte) as Arc<dyn ::lymaille::TurnLock>),
        ));
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let erreur = manager
            .send("alice", &handle.id, "x".to_owned(), None)
            .await
            .expect_err("la porte est en panne");
        match erreur {
            crate::lymaille::error::LymailleError::Run { message, retryable } => {
                assert!(retryable, "une panne de porte est retryable : {message}");
                assert!(
                    !message.contains(handle.id.as_str()),
                    "le message ne porte pas l'identifiant de session"
                );
            }
            autre => panic!("un `Run` retryable est attendu, obtenu : {autre:?}"),
        }
        assert!(
            !hang.entered.load(AtomicOrdering::SeqCst),
            "aucun tour n'est lance quand la porte partagee est en panne"
        );
        assert!(!gate.is_active(&handle.id), "la porte locale est liberee");
    }

    /// Scenario « la perte du bail abandonne le tour sans sauvegarde » : le jeton `lost` du
    /// permis partagé est annulé pendant l'inférence — l'abonné reçoit `TurnLeaseLost` avant
    /// un `TurnEnded` sans réponse, l'état n'est pas sauvegardé par ce tour, porte libre.
    #[tokio::test(flavor = "multi_thread")]
    async fn la_perte_du_bail_abandonne_le_tour_sans_sauvegarde() {
        let db = test_db().await;
        setup_work(&db).await;
        let gate = TurnGate::new();
        let porte = PorteDeTest::partagee();
        let hang = Hang::new();
        let manager = SessionManager::new(deps_porte(
            db.clone(),
            Arc::new(HangFactory(Arc::clone(&hang))),
            gate.clone(),
            Some(Arc::clone(&porte) as Arc<dyn ::lymaille::TurnLock>),
        ));
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let mut sub = manager.subscribe("alice", &handle.id).await.expect("abonnement");
        manager
            .send("alice", &handle.id, "interdis".to_owned(), None)
            .await
            .expect("le tour est lance");
        wait_entered(&hang).await;
        porte.signal_perte();

        let delai = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if !gate.is_active(&handle.id) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        assert!(delai.is_ok(), "le tour abandonne libere la porte locale");
        let mut kinds = Vec::new();
        loop {
            let rendu = sub.recv().await.expect("le canal est ouvert");
            let termine = matches!(rendu.kind, SessionEventKind::TurnEnded { .. });
            kinds.push(rendu.kind);
            if termine {
                break;
            }
        }
        let position_perte = kinds
            .iter()
            .position(|kind| matches!(kind, SessionEventKind::TurnLeaseLost { .. }))
            .expect("TurnLeaseLost est emis");
        let position_fin = kinds
            .iter()
            .position(|kind| matches!(kind, SessionEventKind::TurnEnded { .. }))
            .expect("TurnEnded clot le tour");
        assert!(
            position_perte < position_fin,
            "TurnLeaseLost precede TurnEnded : {kinds:?}"
        );
        assert!(
            matches!(
                kinds.last(),
                Some(SessionEventKind::TurnEnded {
                    outcome: crate::lymaille::interactive::event::SessionOutcome::Cancelled,
                    response,
                    ..
                }) if response.is_empty()
            ),
            "TurnEnded est annule et sans réponse : {kinds:?}"
        );
        let etat = LymailleStores::new(db.clone(), "alice".to_owned())
            .sessions()
            .load(&handle.id)
            .await
            .expect("lecture de l'etat")
            .expect("la session est persistee depuis l'ouverture");
        assert!(
            !etat.to_json().expect("l'etat se serialise").contains("interdis"),
            "le tour perdu n'a pas sauvegarde l'etat"
        );
    }

    // ── Commandes entre répliques (issue #81, lot 2) ─────────────────────────

    /// Canal de test : le hub prend le récepteur par `incoming()` (une fois) ; le test injecte
    /// les messages « venus d'ailleurs » par l'émetteur qu'il garde. `publish` est sans usage —
    /// la réplique de test n'émet rien sur le bus.
    struct CanalDeTest {
        entree: std::sync::Mutex<Option<mpsc::Receiver<RelayMessage>>>,
    }

    impl EventRelay for CanalDeTest {
        fn publish(&self, _message: RelayMessage) {}

        fn incoming(&self) -> mpsc::Receiver<RelayMessage> {
            let mut garde = self
                .entree
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(receiver) = garde.take() {
                return receiver;
            }
            let (sender, receiver) = mpsc::channel(1);
            drop(sender);
            receiver
        }
    }

    /// Deps avec un hub fourni (le reste comme `deps_with`) : le test branche le relais du hub
    /// avant de monter le gestionnaire.
    fn deps_hub(
        db: DatabaseConnection,
        inference: Arc<dyn InferenceFactory>,
        hub: Arc<EventHub>,
    ) -> ManagerDeps {
        ManagerDeps {
            assemble: AssembleDeps {
                db,
                host_modules: Arc::new(crate::lymaille::host_module::HostModules::new()),
                upstream: Arc::default(),
                readers: Arc::new(ResourceRegistry::new()),
                secrets: Arc::new(FixedSecret("cle-fixe")),
                hub,
                clock: Arc::new(SystemClock::new()),
                host: None,
                #[cfg(feature = "embedding")]
                embedding: None,
                #[cfg(feature = "workflow")]
                delegation: None,
                inference,
                mcp: Arc::new(NoMcp),
            },
            gate: TurnGate::new(),
            turn_lock: None,
            limits: Limits::default(),
        }
    }

    /// Scenario « une annulation reçue du relais annule le tour local » : un tour actif sur ce
    /// gestionnaire, une `Cancel` de la session injectée par le relais — le tour est annulé
    /// comme par `cancel` ; la même commande (`Cancel` puis `Close`) pour une session inactive
    /// et inconnue d'ici est ignorée sans erreur.
    #[tokio::test(flavor = "multi_thread")]
    async fn une_annulation_recue_du_relais_annule_le_tour_local() {
        let db = test_db().await;
        setup_work(&db).await;
        let hang = Hang::new();
        let (entree, recu) = mpsc::channel::<RelayMessage>(64);
        let canal = Arc::new(CanalDeTest {
            entree: std::sync::Mutex::new(Some(recu)),
        });
        let hub = Arc::new(EventHub::new(None, 256).with_relay(canal));
        let manager = SessionManager::new(deps_hub(
            db.clone(),
            Arc::new(HangFactory(Arc::clone(&hang))),
            hub,
        ));
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let mut sub = manager.subscribe("alice", &handle.id).await.expect("abonnement");
        manager
            .send("alice", &handle.id, "long".to_owned(), None)
            .await
            .expect("le tour long est lance");
        wait_entered(&hang).await;

        entree
            .send(RelayMessage {
                origin: "autre-replique".to_owned(),
                session: handle.id.as_str().to_owned(),
                body: RelayBody::Cancel,
            })
            .await
            .expect("la commande est injectee par le relais");
        let kinds = drain(&mut sub).await;
        match kinds.last() {
            Some(SessionEventKind::TurnEnded { outcome, .. }) => assert_eq!(
                *outcome,
                crate::lymaille::interactive::event::SessionOutcome::Cancelled,
                "la commande recue annule le tour local : {kinds:?}"
            ),
            autre => panic!("TurnEnded attendu en dernier : {autre:?}"),
        }

        // La même commande pour une session inactive et inconnue d'ici : ignorée sans erreur.
        for corps in [RelayBody::Cancel, RelayBody::Close] {
            entree
                .send(RelayMessage {
                    origin: "autre-replique".to_owned(),
                    session: "session-inconnue-ici".to_owned(),
                    body: corps,
                })
                .await
                .expect("la commande est injectee");
        }
        // Rien n'a bougé : la session ouverte demeure utilisable et sans tour actif.
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !manager.cancel("alice", &handle.id).await.expect("cancel"),
            "aucun tour actif local après l'annulation"
        );
        manager
            .subscribe("alice", &handle.id)
            .await
            .expect("la commande fantôme n'a rien fermé ici");
    }

    /// Scenario « un abonné reprend après un curseur » (issue #81, lot 3) : journal 1 à 5,
    /// `subscribe_from(.., Some(3))`, sixième publié par le hub — 4, 5 puis 6, chacun avec son
    /// curseur ; une session d'un autre `subject` rend le même `NotFound` que `subscribe`.
    #[tokio::test(flavor = "multi_thread")]
    async fn un_abonne_reprend_apres_un_curseur() {
        use crate::lymaille::interactive::event::SessionEvent;
        use crate::lymaille::interactive::hub::LogConfig;
        use crate::lymaille::store::SeaEventLog;
        use ::lymaille::Event as UpstreamEvent;
        use ::lymaille::EventKind as UpstreamKind;
        use ::lymaille::EventSink as _;
        use ::lymaille::Timestamp;
        use ::lymaille::TurnId;

        let db = test_db().await;
        setup_work(&db).await;
        let bob = compte(&db, "bob", false).await;
        let _ = bob;
        let provider = Arc::new(ScriptedProvider::new(Vec::new()));
        let mut deps = deps_with(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            None,
            Limits::default(),
        );
        let log = SeaEventLog::new(db.clone());
        let hub = Arc::new(EventHub::new(None, 256).with_log(
            SeaEventLog::new(db.clone()),
            LogConfig {
                flush_interval: Duration::from_millis(10),
                ..LogConfig::default()
            },
        ));
        deps.assemble.hub = Arc::clone(&hub);
        let manager = SessionManager::new(deps);
        let handle = manager
            .open("alice", "c1", None)
            .await
            .expect("la session s'ouvre sur le contexte de type work");

        let at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let seeded: Vec<SessionEvent> = (1..=5)
            .map(|turn| SessionEvent {
                session: handle.id.as_str().to_owned(),
                at: at.clone(),
                kind: SessionEventKind::TurnStarted { turn },
            })
            .collect();
        log.append(&handle.id, &seeded, chrono::Utc::now())
            .await
            .expect("les cinq lignes du journal sont posées");

        let mut subscriber = manager
            .subscribe_from("alice", &handle.id, Some(3))
            .await
            .expect("la reprise depuis le curseur 3 réussit");
        hub.emit(UpstreamEvent::new(
            handle.id.clone(),
            Timestamp::from_millis(1_730_000_000_000),
            UpstreamKind::TurnStarted { turn: TurnId::new(6) },
        ));
        for want in [4, 5, 6] {
            let (cursor, _event) = tokio::time::timeout(Duration::from_secs(5), subscriber.recv_cursor())
                .await
                .expect("la ligne attendue dans le délai")
                .expect("aucune rupture sur la reprise");
            assert_eq!(cursor, Some(want), "les curseurs 4, 5 puis 6, chacun une fois");
        }

        let autre = manager
            .subscribe_from("bob", &handle.id, Some(0))
            .await
            .expect_err("bob ne se reprend pas dans la session d'une autre");
        let même = manager
            .subscribe("bob", &handle.id)
            .await
            .expect_err("le même refus que subscribe, indiscernable");
        assert_eq!(
            autre.to_string(),
            même.to_string(),
            "`NotFound` indiscernable de celui de `subscribe`"
        );
    }

    // ── Lot 9, run H-a (./manager.sdd, `Must` (a) et (b)) : épinglage et déchargement ──

    /// Inférence qui ne revient jamais : le step de la table ne lance aucun run dans ces
    /// `Scenario`. Le trait de `../../workflow/subagent_step.rs` se nomme par son chemin
    /// complet : importé, il entre en résolution méthode et entre en collision avec le
    /// `DynInference` de ce fichier (motif de `./assemble.rs`).
    #[cfg(feature = "workflow")]
    struct JamaisInference;

    #[cfg(feature = "workflow")]
    impl crate::workflow::subagent_step::DynInference for JamaisInference {
        fn complete_dyn(
            &self,
            _request: InferenceRequest,
        ) -> std::pin::Pin<
            Box<dyn Future<Output = Result<InferenceResponse, ::lymaille::InferenceError>> + Send + '_>,
        > {
            Box::pin(std::future::pending())
        }
    }

    /// Fabrique d'inférence du step de la table : une inférence qui ne revient jamais.
    #[cfg(feature = "workflow")]
    struct JamaisFabrique;

    #[cfg(feature = "workflow")]
    impl crate::workflow::subagent_step::InferenceFactory for JamaisFabrique {
        fn make(
            &self,
            _address: String,
            _api_key: Option<String>,
        ) -> Arc<dyn crate::workflow::subagent_step::DynInference> {
            Arc::new(JamaisInference)
        }
    }

    /// Le step de la table des pilotes : base de test, secrets de fixture, inférence qui ne
    /// revient jamais (motif de `./assemble.rs`).
    #[cfg(feature = "workflow")]
    fn step_delegation(db: DatabaseConnection) -> Arc<SubagentStep> {
        let step = SubagentStep::with_inference(
            SubagentDeps {
                db,
                secrets: Arc::new(FixedSecret("cle-fixe")),
                registry: Arc::new(ResourceRegistry::new()),
                host: None,
                upstream: Arc::default(),
                #[cfg(feature = "embedding")]
                embedding: None,
            },
            Arc::new(JamaisFabrique),
        );
        Arc::new(step)
    }

    /// Fabrique d'inférence du step portant le provider scripté des runs de sous-agent (case H9) :
    /// le trait du step se nomme par son chemin complet — même raison que [`JamaisFabrique`]
    /// (motif de `FabriqueScriptee` de `./assemble.rs`).
    #[cfg(feature = "workflow")]
    struct FabriqueScriptee(Arc<ScriptedProvider>);

    #[cfg(feature = "workflow")]
    impl crate::workflow::subagent_step::InferenceFactory for FabriqueScriptee {
        fn make(
            &self,
            _address: String,
            _api_key: Option<String>,
        ) -> Arc<dyn crate::workflow::subagent_step::DynInference> {
            let provider: Arc<dyn crate::workflow::subagent_step::DynInference> = self.0.clone();
            provider
        }
    }

    /// Le step dont les runs de sous-agent lisent leur réponse dans le provider scripté (case H9) :
    /// mêmes `SubagentDeps` que [`step_delegation`], le run lancé par `delegate` se mène jusqu'à
    /// son `result::submit`.
    #[cfg(feature = "workflow")]
    fn step_delegation_avec_provider(
        db: DatabaseConnection,
        provider: Arc<ScriptedProvider>,
    ) -> Arc<SubagentStep> {
        let step = SubagentStep::with_inference(
            SubagentDeps {
                db,
                secrets: Arc::new(FixedSecret("cle-fixe")),
                registry: Arc::new(ResourceRegistry::new()),
                host: None,
                upstream: Arc::default(),
                #[cfg(feature = "embedding")]
                embedding: None,
            },
            Arc::new(FabriqueScriptee(provider)),
        );
        Arc::new(step)
    }

    /// La table des pilotes de test : bornes passées, step [`step_delegation`].
    #[cfg(feature = "workflow")]
    fn table_pilotes_avec(db: DatabaseConnection, limites: DelegationLimits) -> Arc<DelegationSessions> {
        Arc::new(
            DelegationSessions::new(limites, step_delegation(db)).expect("la table de test se construit"),
        )
    }

    /// Toolset de test qui déclare `watch` en dépendance : `minuter` arme un minuteur d'échéance
    /// (motif de `./assemble.rs`).
    #[cfg(feature = "workflow")]
    fn toolset_watch() -> Toolset {
        let mut toolset = Toolset::new(
            "G_watch".to_owned(),
            "the toolset G_watch".to_owned(),
            Semver::parse("1.0.0").expect("la version de fixture se parse"),
            "import \"watch\" as w;\nfn minuter(id, secondes) { w::after(id, secondes) }".to_owned(),
        )
        .expect("le toolset de fixture se construit");
        toolset = toolset
            .with_dependency("watch".to_owned())
            .expect("une dependance distincte est acceptee");
        toolset
    }

    /// Écrit la version **active** d'un toolset au catalogue (motif de `./assemble.rs`).
    #[cfg(feature = "workflow")]
    async fn put_active_toolset(db: &DatabaseConnection, toolset: &Toolset) {
        let active = serde_json::to_value(toolset).expect("l'actif se serialise");
        let mut insert = Query::insert();
        insert
            .into_table(Alias::new("miryad_lymaille_catalog_toolsets"))
            .columns([
                Alias::new("toolset_id"),
                Alias::new("version"),
                Alias::new("active"),
                Alias::new("draft"),
                Alias::new("created_at"),
            ])
            .values(vec![
                Expr::val(toolset.name()),
                Expr::val(toolset.version().to_string()),
                Expr::val(active),
                Expr::null(),
                Expr::val(chrono::Utc::now()),
            ])
            .expect("les colonnes et valeurs de fixture correspondent");
        db.execute(&insert)
            .await
            .expect("ligne active de toolset inseree");
    }

    /// Ligne de contexte privé `(owner, name)` de type `context_type` listant `toolsets`
    /// (DEC-32 : la liste du contexte est la source des toolsets de la session).
    #[cfg(feature = "workflow")]
    async fn inserer_contexte_prive_avec_toolsets(
        db: &DatabaseConnection,
        owner_id: i32,
        name: &str,
        context_type: Option<&str>,
        toolsets: &[&str],
    ) {
        let mut context = ToolsetContext::new(name.to_owned(), ContextLevel::User)
            .expect("le contexte de fixture se construit");
        for toolset in toolsets {
            context = context
                .with_toolset((*toolset).to_owned())
                .expect("la liste du contexte accepte le toolset");
        }
        let value = serde_json::to_value(context).expect("le contexte se serialise");
        let mut insert = Query::insert();
        insert
            .into_table(Alias::new(super::USER_CONTEXTS_TABLE))
            .columns(["owner_id", "name", "context", "context_type", "created_at"])
            .values(vec![
                Expr::val(owner_id),
                Expr::val(name),
                Expr::val(value),
                context_type.map_or_else(Expr::null, |nom| Expr::val(nom.to_owned())),
                Expr::val(chrono::Utc::now()),
            ])
            .expect("les colonnes et valeurs de fixture correspondent");
        db.execute(&insert).await.expect("ligne de contexte inseree");
    }

    /// Agent principal déclarant les sous-agents nommés (motif de `./assemble.rs`).
    #[cfg(feature = "workflow")]
    fn agent_deleguant(id: &str, sous_agents: &[&str]) -> AgentDefinition {
        agent(id, AgentKind::Work).with_delegable(sous_agents.iter().map(|name| (*name).to_owned()).collect())
    }

    /// Sous-agent de test portant un schéma de sortie (motif de `./assemble.rs`).
    #[cfg(feature = "workflow")]
    fn sous_agent_avec_schema(id: &str, schema: serde_json::Value) -> AgentDefinition {
        AgentDefinition::new(id.to_owned(), AgentKind::Sub, "le prompt".to_owned())
            .with_profile("qwen".to_owned())
            .with_toolset_restriction(Vec::new())
            .with_output_schema(schema)
    }

    /// Réponse appelant l'outil `rhai_pad` avec `script` (motif de `./assemble.rs`).
    #[cfg(feature = "workflow")]
    fn pad_call(script: &str) -> InferenceResponse {
        InferenceResponse::new(
            ::lymaille::Message::assistant(
                String::new(),
                None,
                vec![ToolCall::new(
                    "call-1",
                    ::lymaille::RHAI_PAD_TOOL,
                    json!({ "script": script }),
                )],
            ),
            None,
        )
    }

    /// L'installation d'un `Scenario` d'épinglage : catalogue, agent `dev` délégant (sous-agent
    /// `reviewer`), toolset `G_watch` actif, type `t` (nature `work`, défaut `dev`) et contexte
    /// privé `c1` de ce type listant `G_watch`.
    #[cfg(feature = "workflow")]
    async fn setup_work_delegation(db: &DatabaseConnection) {
        wire_catalog(db).await;
        let alice = compte(db, "alice", false).await;
        put_active_toolset(db, &toolset_watch()).await;
        put_agent(db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
        put_agent(
            db,
            &alice,
            &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
        )
        .await;
        put_type(db, "t", Some(SessionKind::Work), Some("dev"), &["dev"]).await;
        inserer_contexte_prive_avec_toolsets(db, alice.user_id, "c1", Some("t"), &["G_watch"]).await;
    }

    /// Deps avec table des pilotes, horloge et limites choisies par le `Scenario` (les tests
    /// pilotent `sweep` et l'épinglage depuis l'extérieur).
    #[cfg(feature = "workflow")]
    fn deps_delegation(
        db: DatabaseConnection,
        inference: Arc<dyn InferenceFactory>,
        clock: Arc<dyn Clock>,
        gate: TurnGate,
        table: Option<Arc<DelegationSessions>>,
        limits: Limits,
    ) -> ManagerDeps {
        ManagerDeps {
            assemble: AssembleDeps {
                db,
                host_modules: Arc::new(crate::lymaille::host_module::HostModules::new()),
                upstream: Arc::default(),
                readers: Arc::new(ResourceRegistry::new()),
                secrets: Arc::new(FixedSecret("cle-fixe")),
                hub: Arc::new(EventHub::new(None, 256)),
                clock,
                host: None,
                #[cfg(feature = "embedding")]
                embedding: None,
                #[cfg(feature = "workflow")]
                delegation: table,
                inference,
                mcp: Arc::new(NoMcp),
            },
            gate,
            turn_lock: None,
            limits,
        }
    }

    /// Attend (5 s max) que la tâche détachée du tour soit finie : le permis du `TurnGate` meurt
    /// avec elle, **après** le rafraîchissement de l'épinglage — la porte libérée prouve que le
    /// rafraîchissement a eu lieu.
    #[cfg(feature = "workflow")]
    async fn attendre_tour_fin(gate: &TurnGate, id: &SessionId) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while gate.is_active(id) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "le tour n'a jamais libere sa porte"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Scenario « une session armée est épinglée en fin de tour » (2026-12-07) : le pilote reçoit
    /// un minuteur d'échéance lointaine pendant le premier tour — la session est épinglée à la fin
    /// du tour ; le minuteur retiré, un second tour la désépingle.
    #[cfg(feature = "workflow")]
    #[tokio::test(flavor = "multi_thread")]
    async fn une_session_armee_est_epinglee_en_fin_de_tour() {
        let db = test_db().await;
        setup_work_delegation(&db).await;
        let table = table_pilotes_avec(db.clone(), DelegationLimits::default());
        let gate = TurnGate::new();
        let provider = Arc::new(ScriptedProvider::new(vec![
            Ok(pad_call("G_watch::minuter(\"t-h1\", 3600)")),
            Ok(final_text("arme")),
            Ok(final_text("suite")),
        ]));
        let deps = deps_delegation(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            Arc::new(SystemClock::new()),
            gate.clone(),
            Some(Arc::clone(&table)),
            Limits::default(),
        );
        let manager = SessionManager::new(deps);
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let mut sub = manager.subscribe("alice", &handle.id).await.expect("abonnement");
        manager
            .send("alice", &handle.id, "arme un minuteur".to_owned(), None)
            .await
            .expect("le premier tour est lance");
        drain(&mut sub).await;
        attendre_tour_fin(&gate, &handle.id).await;
        assert!(
            manager.is_pinned(&handle.id),
            "une session armee est epinglee en fin de tour"
        );
        // Le minuteur est retiré du pilote ; le second tour le trouve désarmé.
        let pilote = table.get(&handle.id).expect("le pilote est dans la table");
        pilote
            .driver
            .timers()
            .remove("t-h1")
            .expect("le minuteur se retire");
        manager
            .send("alice", &handle.id, "suite".to_owned(), None)
            .await
            .expect("le second tour est lance");
        drain(&mut sub).await;
        attendre_tour_fin(&gate, &handle.id).await;
        assert!(
            !manager.is_pinned(&handle.id),
            "le minuteur retire, le second tour desepingle la session"
        );
    }

    /// Scenario « une session épinglée n'est pas déchargée par l'inactivité » (2026-12-07) : une
    /// session épinglée et une session non armée, toutes deux inactives au-delà de `idle_ttl` —
    /// un accès déclenche `sweep` : la première reste chargée (pilote conservé), la seconde est
    /// déchargée et son pilote est `forget`.
    #[cfg(feature = "workflow")]
    #[tokio::test(flavor = "multi_thread")]
    async fn une_session_epinglee_n_est_pas_dechargee_par_l_inactivite() {
        let db = test_db().await;
        setup_work_delegation(&db).await;
        let table = table_pilotes_avec(db.clone(), DelegationLimits::default());
        let horloge = Arc::new(ManualClock::new(Timestamp::from_millis(1_000_000)));
        let gate = TurnGate::new();
        let provider = Arc::new(ScriptedProvider::new(vec![
            Ok(pad_call("G_watch::minuter(\"t-h2\", 3600)")),
            Ok(final_text("arme")),
            Ok(final_text("non armee")),
        ]));
        let limites = Limits {
            idle_ttl: Duration::from_secs(60),
            ..Limits::default()
        };
        let brute = Arc::clone(&horloge);
        let clock: Arc<dyn Clock> = brute;
        let deps = deps_delegation(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            clock,
            gate.clone(),
            Some(Arc::clone(&table)),
            limites,
        );
        let manager = SessionManager::new(deps);
        let epinglee = manager.open("alice", "c1", None).await.expect("ouverture 1");
        let mut sub = manager
            .subscribe("alice", &epinglee.id)
            .await
            .expect("abonnement");
        manager
            .send("alice", &epinglee.id, "arme".to_owned(), None)
            .await
            .expect("tour de la session armee");
        drain(&mut sub).await;
        attendre_tour_fin(&gate, &epinglee.id).await;
        assert!(manager.is_pinned(&epinglee.id), "la session armee est epinglee");
        // Session non armée : un tour ordinaire, le pilote existe mais n'est pas armé.
        let non_armee = manager.open("alice", "c1", None).await.expect("ouverture 2");
        manager
            .send("alice", &non_armee.id, "simple".to_owned(), None)
            .await
            .expect("tour de la session non armee");
        attendre_tour_fin(&gate, &non_armee.id).await;
        assert!(
            table.get(&non_armee.id).is_some(),
            "le pilote de la session non armee est dans la table"
        );
        // Les deux sessions deviennent inactives au-delà de `idle_ttl` ; un accès déclenche
        // `sweep`.
        horloge.advance(Duration::from_secs(120));
        let _tierce = manager
            .open("alice", "c1", None)
            .await
            .expect("ouverture qui decline le sweep");
        assert!(
            table.get(&epinglee.id).is_some(),
            "la session epinglee reste chargee, son pilote est conserve"
        );
        assert!(
            manager.is_pinned(&epinglee.id),
            "l'epinglage de la session epinglee persiste"
        );
        assert!(
            table.get(&non_armee.id).is_none(),
            "la session inactive non armee est dechargee et son pilote est oublie"
        );
        assert!(!manager.is_pinned(&non_armee.id));
    }

    /// Scenario « le plafond d'épinglage refuse sans rien casser » (2026-12-07) : limites à 1
    /// session épinglée, deux sessions armées — la première est épinglée, la seconde refusée ;
    /// elle fonctionne normalement, se décharge à l'inactivité et son état persisté porte son
    /// minuteur (`FR-4`).
    #[cfg(feature = "workflow")]
    #[tokio::test(flavor = "multi_thread")]
    async fn le_plafond_d_epinglage_refuse_sans_rien_casser() {
        let db = test_db().await;
        setup_work_delegation(&db).await;
        let table = table_pilotes_avec(
            db.clone(),
            DelegationLimits {
                max_pinned_sessions: 1,
                ..DelegationLimits::default()
            },
        );
        let horloge = Arc::new(ManualClock::new(Timestamp::from_millis(1_000_000)));
        let gate = TurnGate::new();
        let provider = Arc::new(ScriptedProvider::new(vec![
            Ok(pad_call("G_watch::minuter(\"t-h3a\", 3600)")),
            Ok(final_text("arme")),
            Ok(pad_call("G_watch::minuter(\"t-h3b\", 3600)")),
            Ok(final_text("arme aussi")),
            Ok(final_text("suite")),
        ]));
        let limites = Limits {
            idle_ttl: Duration::from_secs(60),
            ..Limits::default()
        };
        let brute = Arc::clone(&horloge);
        let clock: Arc<dyn Clock> = brute;
        let deps = deps_delegation(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            clock,
            gate.clone(),
            Some(Arc::clone(&table)),
            limites,
        );
        let manager = SessionManager::new(deps);
        let s1 = manager.open("alice", "c1", None).await.expect("session 1");
        let mut sub1 = manager.subscribe("alice", &s1.id).await.expect("abonnement 1");
        manager
            .send("alice", &s1.id, "arme".to_owned(), None)
            .await
            .expect("tour de s1");
        drain(&mut sub1).await;
        attendre_tour_fin(&gate, &s1.id).await;
        assert!(manager.is_pinned(&s1.id), "s1 est epinglee");
        let s2 = manager.open("alice", "c1", None).await.expect("session 2");
        manager
            .send("alice", &s2.id, "arme".to_owned(), None)
            .await
            .expect("tour de s2");
        attendre_tour_fin(&gate, &s2.id).await;
        assert!(
            !manager.is_pinned(&s2.id),
            "le plafond refuse s2 sans rien casser"
        );
        // s2 fonctionne normalement.
        manager
            .send("alice", &s2.id, "suite".to_owned(), None)
            .await
            .expect("s2 fonctionne normalement");
        attendre_tour_fin(&gate, &s2.id).await;
        // Inactivité : s2 se décharge, s1 (épinglée) reste.
        horloge.advance(Duration::from_secs(120));
        let _tierce = manager
            .open("alice", "c1", None)
            .await
            .expect("ouverture qui decline le sweep");
        assert!(table.get(&s2.id).is_none(), "s2 se decharge a l'inactivite");
        assert!(table.get(&s1.id).is_some(), "s1 reste, il est epingle");
        // Son état persisté porte son minuteur (`FR-4`).
        let etat = LymailleStores::new(db.clone(), "alice".to_owned())
            .sessions()
            .load(&s2.id)
            .await
            .expect("etat relu")
            .expect("la session est persistee");
        assert_eq!(etat.timers().len(), 1, "l'etat persiste de s2 porte son minuteur");
    }

    /// Scenario « close libère le pilote et l'épinglage » (2026-12-07) : `is_pinned` faux, la
    /// table sans pilote, `send` rendu `NotFound`.
    #[cfg(feature = "workflow")]
    #[tokio::test(flavor = "multi_thread")]
    async fn close_libere_le_pilote_et_l_epinglage() {
        let db = test_db().await;
        setup_work_delegation(&db).await;
        let table = table_pilotes_avec(db.clone(), DelegationLimits::default());
        let gate = TurnGate::new();
        let provider = Arc::new(ScriptedProvider::new(vec![
            Ok(pad_call("G_watch::minuter(\"t-h4\", 3600)")),
            Ok(final_text("arme")),
        ]));
        let deps = deps_delegation(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            Arc::new(SystemClock::new()),
            gate.clone(),
            Some(Arc::clone(&table)),
            Limits::default(),
        );
        let manager = SessionManager::new(deps);
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let mut sub = manager.subscribe("alice", &handle.id).await.expect("abonnement");
        manager
            .send("alice", &handle.id, "arme".to_owned(), None)
            .await
            .expect("tour");
        drain(&mut sub).await;
        attendre_tour_fin(&gate, &handle.id).await;
        assert!(manager.is_pinned(&handle.id), "la session est epinglee");
        manager.close("alice", &handle.id).await;
        assert!(!manager.is_pinned(&handle.id), "close desepingle");
        assert!(
            table.get(&handle.id).is_none(),
            "close oublie le pilote de la table"
        );
        let refuse = manager
            .send("alice", &handle.id, "x".to_owned(), None)
            .await
            .expect_err("une session fermee n'accepte plus de tour");
        assert!(
            refuse.to_string().contains("MRD-LYMAILLE-010"),
            "send rend le meme NotFound qu'une session absente : {refuse}"
        );
    }

    // ── Lot 9, run H-b (./manager.sdd, `Must` (b) relais et `Must` (c)) ──

    /// Scenario « une fermeture reçue du relais oublie le pilote » (`Must` (b) de
    /// ./manager.sdd, amendement du 2026-12-07) : une session épinglée, une commande `Close`
    /// injectée par le relais — le pilote quitte la table, épinglage compris, comme par `close`
    /// local.
    #[cfg(feature = "workflow")]
    #[tokio::test(flavor = "multi_thread")]
    async fn une_fermeture_recue_du_relais_oublie_le_pilote() {
        let db = test_db().await;
        setup_work_delegation(&db).await;
        let table = table_pilotes_avec(db.clone(), DelegationLimits::default());
        let gate = TurnGate::new();
        let provider = Arc::new(ScriptedProvider::new(vec![
            Ok(pad_call("G_watch::minuter(\"t-hb-relais\", 3600)")),
            Ok(final_text("arme")),
        ]));
        let mut deps = deps_delegation(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            Arc::new(SystemClock::new()),
            gate.clone(),
            Some(Arc::clone(&table)),
            Limits::default(),
        );
        let (entree, recu) = mpsc::channel::<RelayMessage>(64);
        let canal = Arc::new(CanalDeTest {
            entree: std::sync::Mutex::new(Some(recu)),
        });
        deps.assemble.hub = Arc::new(EventHub::new(None, 256).with_relay(canal));
        let manager = SessionManager::new(deps);
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let mut sub = manager.subscribe("alice", &handle.id).await.expect("abonnement");
        manager
            .send("alice", &handle.id, "arme".to_owned(), None)
            .await
            .expect("le tour est lance");
        drain(&mut sub).await;
        attendre_tour_fin(&gate, &handle.id).await;
        assert!(manager.is_pinned(&handle.id), "la session est epinglee");
        entree
            .send(RelayMessage {
                origin: "autre-replique".to_owned(),
                session: handle.id.as_str().to_owned(),
                body: RelayBody::Close,
            })
            .await
            .expect("la commande est injectee par le relais");
        // La tâche de lecture du relais applique la commande : le pilote quitte la table (attente
        // bornée — la fermeture est asynchrone côté relais).
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while table.get(&handle.id).is_some() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "la fermeture recue du relais n'a jamais oublie le pilote"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            !manager.is_pinned(&handle.id),
            "la fermeture recue du relais desepingle, epinglage compris"
        );
    }

    /// Scenario « la tâche d'avance s'arrête avec le dernier clone » (`Must` (c) de
    /// ./manager.sdd, amendement du 2026-12-07) : un gestionnaire avec délégation sous un runtime
    /// à horloge en pause, et un clone ; les deux lâchés, le temps avance de `tick_interval` — le
    /// `JoinHandle` de la tâche est fini. L'anse est reprise de la mémoire pour être observée :
    /// l'interruption par [`Drop`] et l'arrêt propre du `Weak` convergent vers la même fin.
    #[cfg(feature = "workflow")]
    #[tokio::test(start_paused = true)]
    async fn la_tache_d_avance_s_arrete_avec_le_dernier_clone() {
        // L'horloge est reprise le temps d'ouvrir la base : une horloge en pause auto-avance
        // vers l'échéance du pool de connexion, qui expirerait (`PoolTimedOut`).
        tokio::time::resume();
        let db = test_db().await;
        tokio::time::pause();
        let table = table_pilotes_avec(db.clone(), DelegationLimits::default());
        let cadence = table.limits().tick_interval;
        let provider = Arc::new(ScriptedProvider::new(Vec::new()));
        let deps = deps_delegation(
            db,
            Arc::new(ScriptFactory(provider)),
            Arc::new(SystemClock::new()),
            TurnGate::new(),
            Some(Arc::clone(&table)),
            Limits::default(),
        );
        let manager = SessionManager::new(deps);
        let clone = manager.clone();
        let handle = lock(&manager.inner.advance_task)
            .take()
            .expect("la tache d'avance est lancee sous un runtime courant");
        assert!(
            !handle.is_finished(),
            "la tache d'avance vit tant qu'un clone du gestionnaire vit"
        );
        drop(manager);
        drop(clone);
        // Le temps avance par pas de `tick_interval` : selon que la tâche ait eu sa première
        // poll avant ou après l'avance (l'intervalle est créé à sa première poll), son tick
        // suivant chute dans un pas ; le `Weak` ne se promeut plus, et la tâche s'arrête.
        // Boucle bornée — aucun `sleep` réel.
        let mut pas = 0;
        while !handle.is_finished() && pas < 4 {
            tokio::time::advance(cadence).await;
            let mut tours = 0;
            while !handle.is_finished() && tours < 100 {
                tokio::task::yield_now().await;
                tours += 1;
            }
            pas += 1;
        }
        assert!(
            handle.is_finished(),
            "la tache d'avance s'arrete avec le dernier clone du gestionnaire"
        );
    }

    /// Scenario « sans délégation, aucune tâche d'avance n'est lancée » (seconde branche du
    /// Scenario « la tâche d'avance s'arrête avec le dernier clone » de ./manager.sdd,
    /// `Must` (c)) : `delegation: None`, runtime courant ayant — aucune tâche n'est jamais
    /// lancée.
    #[cfg(feature = "workflow")]
    #[tokio::test]
    async fn sans_dlegation_aucune_tache_d_avance_n_est_lancee() {
        let db = test_db().await;
        let provider = Arc::new(ScriptedProvider::new(Vec::new()));
        let deps = deps_delegation(
            db,
            Arc::new(ScriptFactory(provider)),
            Arc::new(SystemClock::new()),
            TurnGate::new(),
            None,
            Limits::default(),
        );
        let manager = SessionManager::new(deps);
        assert!(
            lock(&manager.inner.advance_task).is_none(),
            "sans table des pilotes, aucune tache d'avance n'est lancee"
        );
    }

    /// Scenario « sans runtime courant, aucune tâche d'avance n'est lancée » (seconde branche du
    /// Scenario « la tâche d'avance s'arrête avec le dernier clone » de ./manager.sdd,
    /// `Must` (c)) : le gestionnaire est construit hors de tout runtime `tokio` courant — aucune
    /// tâche n'est jamais lancée (les tests pilotent `tick_once` à la main).
    #[cfg(feature = "workflow")]
    #[test]
    fn sans_runtime_courant_aucune_tache_d_avance_n_est_lancee() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            // `enable_all` : la base de test peut être un PostgreSQL réel, qui exige les E/S.
            .enable_all()
            .build()
            .expect("le runtime de test se construit");
        let db = runtime.block_on(test_db());
        let table = table_pilotes_avec(db.clone(), DelegationLimits::default());
        let provider = Arc::new(ScriptedProvider::new(Vec::new()));
        let deps = deps_delegation(
            db,
            Arc::new(ScriptFactory(provider)),
            Arc::new(SystemClock::new()),
            TurnGate::new(),
            Some(Arc::clone(&table)),
            Limits::default(),
        );
        // Construit hors de tout contexte de runtime : `try_current` échoue, aucune tâche.
        let manager = SessionManager::new(deps);
        assert!(
            lock(&manager.inner.advance_task).is_none(),
            "sans runtime courant, aucune tache d'avance n'est lancee"
        );
    }

    /// Scenario « `tick_once` n'avance que les pilotes épinglés » (`Must` (c) de ./manager.sdd,
    /// amendement du 2026-12-07) : deux sessions portant chacune un minuteur échu, dont une seule
    /// épinglée — `tick_once` tire le minuteur du pilote épinglé ; l'autre reste armé. `tick_once`
    /// est piloté à la main ; la cadence d'avance est repoussée loin pour que la tâche de fond
    /// n'intervienne jamais (la borne `tick_interval <= auto_turn_min_interval` de `validate`
    /// l'impose).
    #[cfg(feature = "workflow")]
    #[tokio::test(flavor = "multi_thread")]
    async fn tick_once_n_avance_que_les_pilotes_epingles() {
        let db = test_db().await;
        setup_work_delegation(&db).await;
        let horloge = Arc::new(ManualClock::new(Timestamp::from_millis(1_000_000)));
        let table = table_pilotes_avec(
            db.clone(),
            DelegationLimits {
                max_pinned_sessions: 1,
                auto_turn_min_interval: Duration::from_secs(3_600),
                tick_interval: Duration::from_secs(3_600),
                ..DelegationLimits::default()
            },
        );
        let gate = TurnGate::new();
        let provider = Arc::new(ScriptedProvider::new(vec![
            Ok(pad_call("G_watch::minuter(\"t-hb-d1\", 60)")),
            Ok(final_text("arme")),
            Ok(pad_call("G_watch::minuter(\"t-hb-d2\", 60)")),
            Ok(final_text("arme aussi")),
        ]));
        let limites = Limits {
            idle_ttl: Duration::from_secs(60),
            ..Limits::default()
        };
        let brute = Arc::clone(&horloge);
        let clock: Arc<dyn Clock> = brute;
        let deps = deps_delegation(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            clock,
            gate.clone(),
            Some(Arc::clone(&table)),
            limites,
        );
        let manager = SessionManager::new(deps);
        let s1 = manager.open("alice", "c1", None).await.expect("session 1");
        let mut sub1 = manager.subscribe("alice", &s1.id).await.expect("abonnement 1");
        manager
            .send("alice", &s1.id, "arme".to_owned(), None)
            .await
            .expect("tour de s1");
        drain(&mut sub1).await;
        attendre_tour_fin(&gate, &s1.id).await;
        assert!(manager.is_pinned(&s1.id), "s1 est epinglee");
        let s2 = manager.open("alice", "c1", None).await.expect("session 2");
        let mut sub2 = manager.subscribe("alice", &s2.id).await.expect("abonnement 2");
        manager
            .send("alice", &s2.id, "arme".to_owned(), None)
            .await
            .expect("tour de s2");
        drain(&mut sub2).await;
        attendre_tour_fin(&gate, &s2.id).await;
        assert!(
            !manager.is_pinned(&s2.id),
            "le plafond refuse s2 : elle n'est pas epinglee"
        );
        // Les deux minuteurs sont échus (120 s écoulées) ; seul le pilote épinglé est avancé.
        horloge.advance(Duration::from_secs(120));
        let demarres = manager.tick_once().await;
        assert_eq!(demarres, 0, "aucun tour automatique ne demarre a cette case");
        let pilote1 = table.get(&s1.id).expect("le pilote de s1 est dans la table");
        assert!(
            pilote1.driver.timers().to_values().is_empty(),
            "le minuteur du pilote epingle est tire"
        );
        let pilote2 = table.get(&s2.id).expect("le pilote de s2 est dans la table");
        assert!(
            !pilote2.driver.timers().to_values().is_empty(),
            "le pilote non epingle n'a pas vu de tick, son minuteur reste armé"
        );
    }

    /// Scenario « une expiration désépingle sans décharger » (`Must` (c) de ./manager.sdd,
    /// amendement du 2026-12-07) : une session épinglée à `t0`, l'horloge à `t0 + 4 h` —
    /// `tick_once` la désépingle ; le pilote reste dans la table jusqu'au prochain déchargement.
    #[cfg(feature = "workflow")]
    #[tokio::test(flavor = "multi_thread")]
    async fn une_expiration_desepingle_sans_decharger() {
        let db = test_db().await;
        setup_work_delegation(&db).await;
        let horloge = Arc::new(ManualClock::new(Timestamp::from_millis(1_000_000)));
        let table = table_pilotes_avec(
            db.clone(),
            DelegationLimits {
                auto_turn_min_interval: Duration::from_secs(3_600),
                tick_interval: Duration::from_secs(3_600),
                ..DelegationLimits::default()
            },
        );
        let gate = TurnGate::new();
        let provider = Arc::new(ScriptedProvider::new(vec![
            Ok(pad_call("G_watch::minuter(\"t-hb-e\", 3600)")),
            Ok(final_text("arme")),
        ]));
        let brute = Arc::clone(&horloge);
        let clock: Arc<dyn Clock> = brute;
        let deps = deps_delegation(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            clock,
            gate.clone(),
            Some(Arc::clone(&table)),
            Limits::default(),
        );
        let manager = SessionManager::new(deps);
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let mut sub = manager.subscribe("alice", &handle.id).await.expect("abonnement");
        manager
            .send("alice", &handle.id, "arme".to_owned(), None)
            .await
            .expect("le tour est lance");
        drain(&mut sub).await;
        attendre_tour_fin(&gate, &handle.id).await;
        assert!(manager.is_pinned(&handle.id), "la session est epinglee a t0");
        // 4 h écoulées : l'épinglage atteint `max_pin_duration` (4 h par défaut).
        horloge.advance(Duration::from_secs(14_400));
        let demarres = manager.tick_once().await;
        assert_eq!(demarres, 0, "aucun tour automatique ne demarre a cette case");
        assert!(
            !manager.is_pinned(&handle.id),
            "l'expiration desepingle la session"
        );
        assert!(
            table.get(&handle.id).is_some(),
            "le pilote reste dans la table jusqu'au prochain dechargement"
        );
    }

    /// Scenario « un watcher désarmé est publié » (`Must` (c) de ./manager.sdd, amendement du
    /// 2026-12-07 ; repris par la case H4 des `Tasks`, « le plafond horaire désarme avec
    /// événement ») : un watcher `LaunchTurn` et un abonné, plafond abaissé à 1 tour par heure —
    /// la première avance démarre le tour automatique (`AutoTurnStarted` puis `TurnStarted`,
    /// `TurnEnded`), la seconde — plafond atteint — publie `WatcherDisarmed { watcher }` et
    /// retire le watcher du pilote ; trois requêtes au fournisseur : le tour humain puis le tour
    /// automatique, aucun autre tour.
    #[cfg(feature = "workflow")]
    #[tokio::test(flavor = "multi_thread")]
    async fn un_watcher_desarme_est_publie() {
        let db = test_db().await;
        setup_work_delegation(&db).await;
        let horloge = Arc::new(ManualClock::new(Timestamp::from_millis(1_000_000)));
        let table = table_pilotes_avec_tours_autorises(
            db.clone(),
            DelegationLimits {
                auto_turns_per_hour: 1,
                auto_turn_min_interval: Duration::from_secs(3_600),
                tick_interval: Duration::from_secs(3_600),
                ..DelegationLimits::default()
            },
        );
        let gate = TurnGate::new();
        let provider = Arc::new(ScriptedProvider::new(vec![
            Ok(pad_call("G_watch::minuter(\"t-hb-f\", 3600)")),
            Ok(final_text("arme")),
            Ok(final_text("relance servie")),
        ]));
        let brute = Arc::clone(&horloge);
        let clock: Arc<dyn Clock> = brute;
        let deps = deps_delegation(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            clock,
            gate.clone(),
            Some(Arc::clone(&table)),
            Limits::default(),
        );
        let manager = SessionManager::new(deps);
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let mut sub = manager.subscribe("alice", &handle.id).await.expect("abonnement");
        manager
            .send("alice", &handle.id, "arme".to_owned(), None)
            .await
            .expect("le tour est lance");
        drain(&mut sub).await;
        attendre_tour_fin(&gate, &handle.id).await;
        assert!(manager.is_pinned(&handle.id), "la session est epinglee");
        let pilote = table.get(&handle.id).expect("le pilote est dans la table");
        // Le watcher s'arme sur le concentrateur de session ; la première avance le déclenche et
        // démarre le tour automatique (plafond non atteint), la seconde — plafond atteint — le
        // désarme.
        let watcher = Watcher::new(
            "w-hb",
            "mcp",
            "true",
            WatcherAction::LaunchTurn("relance".to_owned()),
        )
        .expect("le watcher de test se construit");
        pilote.driver.watchers().add(watcher).expect("le watcher s'arme");
        pilote
            .driver
            .hub()
            .notify("mcp", "x", json!({}), horloge.now())
            .expect("la premiere notification est recue par le concentrateur");
        let premier = manager.tick_once().await;
        assert_eq!(
            premier, 1,
            "le tour automatique démarre : le plafond horaire n'est pas encore atteint"
        );
        // Le tour automatique doit être fini avant l'avance suivante : la garde diffère toute
        // décision tant qu'un tour de la session est actif (pas de désarmement possible).
        attendre_tour_fin(&gate, &handle.id).await;
        let kinds = drain(&mut sub).await;
        assert!(
            matches!(kinds.first(), Some(SessionEventKind::AutoTurnStarted { .. })),
            "l'abonné reçoit AutoTurnStarted avant le tour : {kinds:?}"
        );
        pilote
            .driver
            .hub()
            .notify("mcp", "x", json!({}), horloge.now())
            .expect("la seconde notification est recue par le concentrateur");
        let second = manager.tick_once().await;
        assert_eq!(
            second, 0,
            "le plafond horaire atteint ne démarre aucun tour automatique"
        );
        let evenement = tokio::time::timeout(Duration::from_secs(5), sub.recv())
            .await
            .expect("un evenement arrive avant 5 s")
            .expect("le canal est ouvert");
        match &evenement.kind {
            SessionEventKind::WatcherDisarmed { watcher } => assert_eq!(
                watcher, "w-hb",
                "l'abonné reçoit le watcher désarmé : {evenement:?}"
            ),
            autre => panic!("WatcherDisarmed attendu en receipt : {autre:?}"),
        }
        assert!(
            pilote.driver.watchers().watchers().is_empty(),
            "le watcher désarmé est retiré du pilote"
        );
        assert_eq!(
            provider.requests().len(),
            3,
            "le tour humain puis le tour automatique ont appelé le fournisseur"
        );
    }

    // ── Lot 9, run H-b, case H4 — tour automatique (`Must` (d) de ./manager.sdd) ─────────

    /// La table des pilotes dont l'hôte autorise les tours automatiques : l'interrupteur
    /// `allow_turn_launch` est ouvert à la construction du pilote (`./assemble.rs`, DSD `DEC-9`)
    /// — sans lui, `tick` révoque les watchers de tour au lieu d'offrir leurs lancements à la
    /// garde. Bornes et step de [`table_pilotes_avec`].
    #[cfg(feature = "workflow")]
    fn table_pilotes_avec_tours_autorises(
        db: DatabaseConnection,
        limites: DelegationLimits,
    ) -> Arc<DelegationSessions> {
        Arc::new(
            DelegationSessions::new(limites, step_delegation(db))
                .expect("la table de test se construit")
                .with_watch(WatchSettings::default().allow_turn_launch(true)),
        )
    }

    /// Le texte du dernier message utilisateur d'une requête du fournisseur — le texte du tour
    /// lancé (humain ou automatique).
    #[cfg(feature = "workflow")]
    fn dernier_texte_utilisateur(requete: &InferenceRequest) -> &str {
        requete
            .messages()
            .iter()
            .rev()
            .find_map(|message| match message {
                Message::User { content, .. } => Some(content.as_str()),
                _ => None,
            })
            .expect("un message utilisateur est présent dans la requête")
    }

    /// Scenario « un minuteur échu lance un tour sous le sujet de la session » (Tasks de
    /// ./manager.sdd, case H4 ; `Must` (d)) : session épinglée dont le minuteur armé pendant le
    /// tour humain est échu, watcher `LaunchTurn` sur la source `timer` — l'avance tire le
    /// minuteur, offre le lancement à la garde et `tick_once` rend 1. L'abonné reçoit
    /// `AutoTurnStarted` (watchers du rapport) puis `TurnStarted`, `TurnEnded` ; le tour s'est
    /// assemblé par `assemble_auto_session` (jeton `None`) sous le sujet de la session — l'historique
    /// de la session est présent dans la requête — ; le texte du tour est le message fixe du
    /// watcher ; la session reste épinglée (le watcher n'est pas retiré à son tir).
    // manager.sdd (Scenario « un minuteur échu lance un tour sous le sujet de la session », case
    // H4) : le test vérifie chaque assertion du Scenario d'un tenant — découper le test en
    // sous-fonctions masquerait la couverture du Scenario (précédent `assemble.rs`
    // `assemble_with`).
    #[allow(
        clippy::too_many_lines,
        reason = "manager.sdd Scenario case H4 : le test vérifie chaque assertion d'un tenant, le découper masquerait la couverture"
    )]
    #[cfg(feature = "workflow")]
    #[tokio::test(flavor = "multi_thread")]
    async fn un_minuteur_echu_lance_un_tour_sous_le_sujet_de_la_session() {
        let db = test_db().await;
        setup_work_delegation(&db).await;
        let horloge = Arc::new(ManualClock::new(Timestamp::from_millis(1_000_000)));
        let table = table_pilotes_avec_tours_autorises(
            db.clone(),
            DelegationLimits {
                auto_turn_min_interval: Duration::from_secs(3_600),
                tick_interval: Duration::from_secs(3_600),
                ..DelegationLimits::default()
            },
        );
        let gate = TurnGate::new();
        let provider = Arc::new(ScriptedProvider::new(vec![
            Ok(pad_call("G_watch::minuter(\"t-h4-a\", 60)")),
            Ok(final_text("arme")),
            Ok(final_text("relance servie")),
        ]));
        let brute = Arc::clone(&horloge);
        let clock: Arc<dyn Clock> = brute;
        let deps = deps_delegation(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            clock,
            gate.clone(),
            Some(Arc::clone(&table)),
            Limits::default(),
        );
        let manager = SessionManager::new(deps);
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let mut sub = manager.subscribe("alice", &handle.id).await.expect("abonnement");
        manager
            .send("alice", &handle.id, "arme".to_owned(), None)
            .await
            .expect("le tour humain est lance");
        drain(&mut sub).await;
        attendre_tour_fin(&gate, &handle.id).await;
        assert!(
            manager.is_pinned(&handle.id),
            "la session est epinglee a la fin du tour"
        );
        let pilote = table.get(&handle.id).expect("le pilote est dans la table");
        let watcher = Watcher::new(
            "w-h4-a",
            "timer",
            "true",
            WatcherAction::LaunchTurn("relance".to_owned()),
        )
        .expect("le watcher de test se construit");
        pilote.driver.watchers().add(watcher).expect("le watcher s'arme");
        // Le minuteur armé pendant le tour humain échoit 60 s plus tard ; l'avance le tire.
        horloge.advance(Duration::from_secs(120));
        let demarres = manager.tick_once().await;
        assert_eq!(demarres, 1, "un tour automatique démarre à cette avance");
        let evenement = tokio::time::timeout(Duration::from_secs(5), sub.recv())
            .await
            .expect("un evenement arrive avant 5 s")
            .expect("le canal est ouvert");
        match &evenement.kind {
            SessionEventKind::AutoTurnStarted { watchers } => assert_eq!(
                watchers,
                &vec!["w-h4-a".to_owned()],
                "l'abonné reçoit les watchers du rapport : {evenement:?}"
            ),
            autre => panic!("AutoTurnStarted attendu en receipt : {autre:?}"),
        }
        attendre_tour_fin(&gate, &handle.id).await;
        let kinds = drain(&mut sub).await;
        assert!(
            matches!(kinds.first(), Some(SessionEventKind::TurnStarted { .. })),
            "le tour automatique démarre : {kinds:?}"
        );
        assert!(
            matches!(
                kinds.last(),
                Some(SessionEventKind::TurnEnded {
                    response,
                    ..
                }) if response == "relance servie"
            ),
            "le tour automatique rend la réponse scriptée : {kinds:?}"
        );
        assert_eq!(
            provider.requests().len(),
            3,
            "deux requêtes pour le tour humain, une pour le tour automatique"
        );
        let requetes = provider.requests();
        let derniere = requetes.last().expect("le tour a appelé le fournisseur");
        assert_eq!(
            dernier_texte_utilisateur(derniere),
            "relance",
            "le texte du tour est le message fixe du watcher"
        );
        let texte = serde_json::to_value(derniere.messages())
            .expect("les messages de la requête se serialisent")
            .to_string();
        assert!(
            texte.contains("arme"),
            "le tour s'est assemblé sous le sujet de la session : l'historique est présent : {texte}"
        );
        assert!(
            manager.is_pinned(&handle.id),
            "le watcher n'est pas retiré à son tir : la session reste épinglée"
        );
    }

    /// Scenario « un tour actif diffère le tour automatique puis le démarre » (Tasks de
    /// ./manager.sdd, case H4 ; `Must` (d)) : un tour humain est actif — la porte du `TurnGate`
    /// est tenue par le test, `tick_once` ne lisant que `TurnGate::is_active` — et deux watchers
    /// `LaunchTurn` se déclenchent pendant ce tour. La première avance rend 0 (la garde diffère,
    /// l'attente reste) ; la seconde — porte libérée — rend 1 et fusionne les deux demandes en un
    /// seul tour (« relance un\nrelance deux »), `AutoTurnStarted` nommant les deux watchers.
    // manager.sdd (Scenario « un tour actif diffère le tour automatique puis le démarre », case
    // H4) : le test vérifie chaque assertion du Scenario d'un tenant — la mise en situation, la
    // première avance différée puis la seconde qui démarre le tour fusionné — ; découper le test
    // masquerait la couverture du Scenario (précédent `assemble.rs` `assemble_with`).
    #[allow(
        clippy::too_many_lines,
        reason = "manager.sdd Scenario case H4 : le test vérifie chaque assertion d'un tenant, le découper masquerait la couverture"
    )]
    #[cfg(feature = "workflow")]
    #[tokio::test(flavor = "multi_thread")]
    async fn un_tour_actif_differe_le_tour_automatique_puis_le_demarre() {
        let db = test_db().await;
        setup_work_delegation(&db).await;
        let horloge = Arc::new(ManualClock::new(Timestamp::from_millis(1_000_000)));
        let table = table_pilotes_avec_tours_autorises(
            db.clone(),
            DelegationLimits {
                auto_turn_min_interval: Duration::from_secs(3_600),
                tick_interval: Duration::from_secs(3_600),
                ..DelegationLimits::default()
            },
        );
        let gate = TurnGate::new();
        let provider = Arc::new(ScriptedProvider::new(vec![
            Ok(pad_call("G_watch::minuter(\"t-h4-b\", 3600)")),
            Ok(final_text("arme")),
            Ok(final_text("relance servie")),
        ]));
        let brute = Arc::clone(&horloge);
        let clock: Arc<dyn Clock> = brute;
        let deps = deps_delegation(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            clock,
            gate.clone(),
            Some(Arc::clone(&table)),
            Limits::default(),
        );
        let manager = SessionManager::new(deps);
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let mut sub = manager.subscribe("alice", &handle.id).await.expect("abonnement");
        manager
            .send("alice", &handle.id, "arme".to_owned(), None)
            .await
            .expect("le tour humain est lance");
        drain(&mut sub).await;
        attendre_tour_fin(&gate, &handle.id).await;
        let pilote = table.get(&handle.id).expect("le pilote est dans la table");
        let watcher_un = Watcher::new(
            "w-h4-b1",
            "mcp",
            "true",
            WatcherAction::LaunchTurn("relance un".to_owned()),
        )
        .expect("le watcher de test se construit");
        let watcher_deux = Watcher::new(
            "w-h4-b2",
            "mcp",
            "true",
            WatcherAction::LaunchTurn("relance deux".to_owned()),
        )
        .expect("le watcher de test se construit");
        pilote
            .driver
            .watchers()
            .add(watcher_un)
            .expect("le watcher s'arme");
        pilote
            .driver
            .watchers()
            .add(watcher_deux)
            .expect("le watcher s'arme");
        // Un tour humain est actif : la porte du gestionnaire est tenue par le test ; les deux
        // watchers se déclenchent pendant ce tour.
        let permis = gate
            .try_begin(handle.id.clone())
            .expect("la porte du tour est libre");
        pilote
            .driver
            .hub()
            .notify("mcp", "x", json!({}), horloge.now())
            .expect("la premiere notification est recue par le concentrateur");
        pilote
            .driver
            .hub()
            .notify("mcp", "x", json!({}), horloge.now())
            .expect("la seconde notification est recue par le concentrateur");
        let premier = manager.tick_once().await;
        assert_eq!(
            premier, 0,
            "un tour actif diffère le tour automatique : rien ne démarre"
        );
        assert_eq!(
            provider.requests().len(),
            2,
            "seul le tour humain a appelé le fournisseur"
        );
        // La porte est libérée : l'avance suivante démarre le tour fusionné.
        drop(permis);
        let second = manager.tick_once().await;
        assert_eq!(second, 1, "la demande différée démarre à l'avance suivante");
        let evenement = tokio::time::timeout(Duration::from_secs(5), sub.recv())
            .await
            .expect("un evenement arrive avant 5 s")
            .expect("le canal est ouvert");
        match &evenement.kind {
            SessionEventKind::AutoTurnStarted { watchers } => assert_eq!(
                watchers,
                &vec!["w-h4-b1".to_owned(), "w-h4-b2".to_owned()],
                "l'abonné reçoit les deux watchers demandeurs : {evenement:?}"
            ),
            autre => panic!("AutoTurnStarted attendu en receipt : {autre:?}"),
        }
        attendre_tour_fin(&gate, &handle.id).await;
        let kinds = drain(&mut sub).await;
        assert!(
            matches!(kinds.last(), Some(SessionEventKind::TurnEnded { .. })),
            "le tour fusionné se conclut : {kinds:?}"
        );
        assert_eq!(
            provider.requests().len(),
            3,
            "le tour automatique a appelé le fournisseur"
        );
        let requetes = provider.requests();
        let derniere = requetes.last().expect("le tour a appelé le fournisseur");
        assert_eq!(
            dernier_texte_utilisateur(derniere),
            "relance un\nrelance deux",
            "les deux demandes fusionnent en un seul tour, dans l'ordre d'arrivée"
        );
    }

    /// Scenario « une course avec un humain abandonne la demande » (Tasks de ./manager.sdd, case
    /// H4 ; `Must` (d)) : `send_auto` appelée pendant qu'un tour humain est actif rend
    /// `Conflict("turn active")`, ne prend aucun permis (la porte reste active) et ne publie aucun
    /// `AutoTurnStarted` ; la trace `warn` de l'abandon est à message fixe (fonction pure
    /// `warn_auto_turn_abandoned`, non observable ici — CON-6 : aucun abonné tracing dans les
    /// tests). Le tour humain se conclut ; une seconde `send_auto` démarre et publie son
    /// `AutoTurnStarted` — un seul sur les deux drained.
    #[cfg(feature = "workflow")]
    #[tokio::test(flavor = "multi_thread")]
    async fn une_course_avec_un_humain_abandonne_la_demande() {
        let db = test_db().await;
        setup_work_delegation(&db).await;
        let horloge = Arc::new(ManualClock::new(Timestamp::from_millis(1_000_000)));
        let hang = Hang::new();
        let gate = TurnGate::new();
        let brute = Arc::clone(&horloge);
        let clock: Arc<dyn Clock> = brute;
        let deps = deps_delegation(
            db.clone(),
            Arc::new(HangFactory(Arc::clone(&hang))),
            clock,
            gate.clone(),
            None,
            Limits::default(),
        );
        let manager = SessionManager::new(deps);
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let mut sub = manager.subscribe("alice", &handle.id).await.expect("abonnement");
        manager
            .send("alice", &handle.id, "arme".to_owned(), None)
            .await
            .expect("le tour humain est lance");
        wait_entered(&hang).await;
        // La course : `send_auto` pendant que le tour humain est actif.
        let conflit = manager
            .send_auto(
                "alice",
                &handle.id,
                "relance".to_owned(),
                vec!["w-h4-c".to_owned()],
            )
            .await
            .expect_err("la course est abandonnée");
        match conflit {
            crate::lymaille::error::LymailleError::Conflict(texte) => {
                assert_eq!(texte, "turn active", "le conflit porte le texte fixe");
            }
            autre => panic!("Conflict attendu pour la course : {autre}"),
        }
        assert!(
            gate.is_active(&handle.id),
            "la demande abandonnée n'a pris aucun permis : la porte reste active"
        );
        // Le tour humain se conclut.
        hang.release.add_permits(1);
        attendre_tour_fin(&gate, &handle.id).await;
        let kinds = drain(&mut sub).await;
        assert!(
            !kinds
                .iter()
                .any(|kind| matches!(kind, SessionEventKind::AutoTurnStarted { .. })),
            "aucun AutoTurnStarted pour la demande abandonnée : {kinds:?}"
        );
        // La seconde demande démarre.
        manager
            .send_auto(
                "alice",
                &handle.id,
                "relance".to_owned(),
                vec!["w-h4-c".to_owned()],
            )
            .await
            .expect("la seconde demande démarre");
        hang.release.add_permits(1);
        attendre_tour_fin(&gate, &handle.id).await;
        let kinds_seconde = drain(&mut sub).await;
        let demarres = kinds
            .iter()
            .chain(kinds_seconde.iter())
            .filter(|kind| matches!(kind, SessionEventKind::AutoTurnStarted { .. }))
            .count();
        assert_eq!(
            demarres, 1,
            "un seul AutoTurnStarted sur les deux drained : {kinds:?} {kinds_seconde:?}"
        );
    }

    /// Scenario « un compte retiré arrête l'automatisme » (Tasks de ./manager.sdd, case H4 ;
    /// `Must` (d)) : le compte de la session est supprimé entre deux avances ; le minuteur échu et
    /// le watcher se déclenchent, mais `send_auto` reconstruit le principal — `UnknownSubject` →
    /// `Forbidden` — et `tick_once` oublie le pilote : aucun tour ne démarre, la session est
    /// désépinglée, son pilote `forget`.
    #[cfg(feature = "workflow")]
    #[tokio::test(flavor = "multi_thread")]
    async fn un_compte_retire_arrete_l_automatisme() {
        let db = test_db().await;
        setup_work_delegation(&db).await;
        let horloge = Arc::new(ManualClock::new(Timestamp::from_millis(1_000_000)));
        let table = table_pilotes_avec_tours_autorises(
            db.clone(),
            DelegationLimits {
                auto_turn_min_interval: Duration::from_secs(3_600),
                tick_interval: Duration::from_secs(3_600),
                ..DelegationLimits::default()
            },
        );
        let gate = TurnGate::new();
        let provider = Arc::new(ScriptedProvider::new(vec![
            Ok(pad_call("G_watch::minuter(\"t-h4-d\", 60)")),
            Ok(final_text("arme")),
        ]));
        let brute = Arc::clone(&horloge);
        let clock: Arc<dyn Clock> = brute;
        let deps = deps_delegation(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            clock,
            gate.clone(),
            Some(Arc::clone(&table)),
            Limits::default(),
        );
        let manager = SessionManager::new(deps);
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        manager
            .send("alice", &handle.id, "arme".to_owned(), None)
            .await
            .expect("le tour humain est lance");
        attendre_tour_fin(&gate, &handle.id).await;
        assert!(manager.is_pinned(&handle.id), "la session est epinglee");
        let pilote = table.get(&handle.id).expect("le pilote est dans la table");
        let watcher = Watcher::new(
            "w-h4-d",
            "timer",
            "true",
            WatcherAction::LaunchTurn("relance".to_owned()),
        )
        .expect("le watcher de test se construit");
        pilote.driver.watchers().add(watcher).expect("le watcher s'arme");
        // Le compte est retiré entre deux avances.
        let supprime = crate::users::user::Entity::delete_many()
            .filter(crate::users::user::Column::Subject.eq("alice"))
            .exec(&db)
            .await
            .expect("compte supprime");
        assert_eq!(supprime.rows_affected, 1, "le compte alice est retire");
        horloge.advance(Duration::from_secs(120));
        let demarres = manager.tick_once().await;
        assert_eq!(demarres, 0, "le compte retiré arrête l'automatisme");
        assert!(
            table.get(&handle.id).is_none(),
            "le pilote est oublié de la table"
        );
        assert!(!manager.is_pinned(&handle.id), "la session est désépinglée");
        assert_eq!(
            provider.requests().len(),
            2,
            "seul le tour humain a appelé le fournisseur"
        );
    }

    /// Scenario « session fermée » (Tasks de ./manager.sdd, case H4 ; `Must` (d)) : la session est
    /// marquée fermée sans oublier le pilote (la fermeture réelle oublie déjà le pilote — le test
    /// isole le chemin `NotFound` + `forget` de `send_auto`) ; `send_auto` rend `NotFound` au
    /// texte indiscernable d'une session absente et oublie le pilote de la table.
    #[cfg(feature = "workflow")]
    #[tokio::test(flavor = "multi_thread")]
    async fn une_session_fermie_arrete_le_tour_automatique() {
        let db = test_db().await;
        setup_work_delegation(&db).await;
        let horloge = Arc::new(ManualClock::new(Timestamp::from_millis(1_000_000)));
        let table = table_pilotes_avec_tours_autorises(
            db.clone(),
            DelegationLimits {
                auto_turn_min_interval: Duration::from_secs(3_600),
                tick_interval: Duration::from_secs(3_600),
                ..DelegationLimits::default()
            },
        );
        let gate = TurnGate::new();
        let provider = Arc::new(ScriptedProvider::new(vec![
            Ok(pad_call("G_watch::minuter(\"t-h4-e\", 3600)")),
            Ok(final_text("arme")),
        ]));
        let brute = Arc::clone(&horloge);
        let clock: Arc<dyn Clock> = brute;
        let deps = deps_delegation(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            clock,
            gate.clone(),
            Some(Arc::clone(&table)),
            Limits::default(),
        );
        let manager = SessionManager::new(deps);
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        manager
            .send("alice", &handle.id, "arme".to_owned(), None)
            .await
            .expect("le tour humain est lance");
        attendre_tour_fin(&gate, &handle.id).await;
        assert!(manager.is_pinned(&handle.id), "la session est epinglee");
        assert!(table.get(&handle.id).is_some(), "le pilote est dans la table");
        // La session est marquée fermée sans oublier le pilote : le test isole le chemin
        // `NotFound` + `forget` de `send_auto`.
        lock(&manager.inner.turns).close(&handle.id);
        let erreur = manager
            .send_auto(
                "alice",
                &handle.id,
                "relance".to_owned(),
                vec!["w-h4-e".to_owned()],
            )
            .await
            .expect_err("une session fermée rend NotFound");
        match erreur {
            crate::lymaille::error::LymailleError::NotFound(texte) => assert_eq!(
                texte,
                super::SESSION_NOT_FOUND,
                "le texte est celui d'une session absente"
            ),
            autre => panic!("NotFound attendu pour une session fermée : {autre}"),
        }
        assert!(
            table.get(&handle.id).is_none(),
            "le pilote est oublié de la table"
        );
        assert!(!manager.is_pinned(&handle.id), "la session est désépinglée");
        assert_eq!(
            provider.requests().len(),
            2,
            "seul le tour humain a appelé le fournisseur"
        );
    }

    // ── Lot 9, run H-c, case H9 — tour relancé par un watcher (`Must` (d) de ./manager.sdd) ──

    /// Toolset de test qui déclare `watch` et `delegate` en dépendances : `armer` pose un watcher
    /// `LaunchTurn` sur la source `subagent`, `lancer` démarre un run de `reviewer` (case H9 ;
    /// DEC-32 : le pad n'atteint ces modules que par un jeu d'outils qui les déclare — motif de
    /// `./assemble.rs`).
    #[cfg(feature = "workflow")]
    fn toolset_h9() -> Toolset {
        let mut toolset = Toolset::new(
            "G_h9".to_owned(),
            "the toolset G_h9".to_owned(),
            Semver::parse("1.0.0").expect("la version de fixture se parse"),
            "import \"watch\" as w;\nimport \"delegate\" as d;\nfn armer(id, texte) { w::launch_on(id, \"subagent\", \"true\", texte) }\nfn lancer(texte) { d::start(\"reviewer\", texte) }".to_owned(),
        )
        .expect("le toolset de fixture se construit");
        toolset = toolset
            .with_dependency("watch".to_owned())
            .expect("une dependance distincte est acceptee");
        toolset = toolset
            .with_dependency("delegate".to_owned())
            .expect("une dependance distincte est acceptee");
        toolset
    }

    /// Table des pilotes dont l'hôte autorise les tours automatiques et dont le step porte le
    /// provider scripté des runs de sous-agent (case H9) : le run lancé par `delegate` se mène
    /// jusqu'à son `result::submit`. Bornes et [`step_delegation_avec_provider`].
    #[cfg(feature = "workflow")]
    fn table_pilotes_avec_tours_autorises_et_step(
        db: DatabaseConnection,
        limites: DelegationLimits,
        provider: Arc<ScriptedProvider>,
    ) -> Arc<DelegationSessions> {
        Arc::new(
            DelegationSessions::new(limites, step_delegation_avec_provider(db, provider))
                .expect("la table de test se construit")
                .with_watch(WatchSettings::default().allow_turn_launch(true)),
        )
    }

    /// Attend (5 s max) le `TurnEnded` du tour humain **et** le `RunEnded` du run, dans l'ordre
    /// qu'ils prennent sur le flux (le run peut se conclure pendant le tour comme après) ; rend
    /// tous les événements reçus — l'absence de la tâche du run et de son résultat se lit sur
    /// l'ensemble (case H9).
    #[cfg(feature = "workflow")]
    async fn attend_tour_et_run(sub: &mut Subscription) -> Vec<SessionEvent> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let mut recus = Vec::new();
        let mut tour_fin = false;
        let mut run_fin = false;
        while !(tour_fin && run_fin) {
            let evenement = tokio::time::timeout(Duration::from_secs(5), sub.recv())
                .await
                .expect("un evenement arrive avant 5 s")
                .expect("le canal est ouvert");
            if matches!(evenement.kind, SessionEventKind::TurnEnded { .. }) {
                tour_fin = true;
            } else if matches!(evenement.kind, SessionEventKind::RunEnded { .. }) {
                run_fin = true;
            }
            recus.push(evenement);
            assert!(
                tokio::time::Instant::now() < deadline,
                "le tour humain et le run ne se sont pas conclus"
            );
        }
        recus
    }

    /// Scenario « un watcher d'une session épinglée relance le tour de l'agent » (lot 9, run H-c,
    /// case H9 ; `Must` (d) de ./manager.sdd) : le premier tour arme un watcher `LaunchTurn` sur
    /// la source `subagent` et lance un run de `reviewer` (toolset `G_h9`) ; le run se conclut —
    /// `RunEnded` arrive sur le flux sans la tâche du run ni son résultat — puis l'avance déclenche
    /// le watcher : un tour automatique se déroule avec le texte fixe du watcher,
    /// `AutoTurnStarted` précède `TurnStarted`, et la session reste épinglée (le watcher n'est pas
    /// retiré à son tir — le watcher armé tient l'épinglage).
    // manager.sdd (Scenario « un watcher d'une session épinglée relance le tour de l'agent »,
    // case H9) : le test vérifie chaque assertion du Scenario d'un tenant — découper le test en
    // sous-fonctions masquerait la couverture du Scenario (précédent `assemble.rs` `assemble_with`).
    #[allow(
        clippy::too_many_lines,
        reason = "manager.sdd Scenario case H9 : le test vérifie chaque assertion d'un tenant, le découper masquerait la couverture"
    )]
    #[cfg(feature = "workflow")]
    #[tokio::test(flavor = "multi_thread")]
    async fn un_watcher_d_une_session_epinglee_relance_le_tour_de_l_agent() {
        // Les deux marqueurs dont l'absence est vérifiée sur le flux : la tâche du run lancé au
        // premier tour et le résultat de ce run (les `const` précèdent les statements).
        const TACHE: &str = "inspecter la chose";
        const RAPPORT: &str = "rapport-h9";
        let db = test_db().await;
        wire_catalog(&db).await;
        let alice = compte(&db, "alice", false).await;
        put_active_toolset(&db, &toolset_h9()).await;
        put_agent(&db, &alice, &agent_deleguant("dev", &["reviewer"])).await;
        put_agent(
            &db,
            &alice,
            &sous_agent_avec_schema("reviewer", json!({"type": "object"})),
        )
        .await;
        put_type(&db, "t", Some(SessionKind::Work), Some("dev"), &["dev"]).await;
        inserer_contexte_prive_avec_toolsets(&db, alice.user_id, "c1", Some("t"), &["G_h9"]).await;
        let horloge = Arc::new(ManualClock::new(Timestamp::from_millis(1_000_000)));
        // Le run de sous-agent lit sa réponse dans le provider scripté : `result::submit` conclut
        // le run — le résultat porte le marqueur [`RAPPORT`] dont l'absence est vérifiée sur le flux.
        let sous_provider = Arc::new(ScriptedProvider::new(vec![Ok(pad_call(
            r#"result::submit(#{ verdict: "rapport-h9" })"#,
        ))]));
        let table = table_pilotes_avec_tours_autorises_et_step(
            db.clone(),
            DelegationLimits {
                auto_turn_min_interval: Duration::from_secs(3_600),
                tick_interval: Duration::from_secs(3_600),
                ..DelegationLimits::default()
            },
            Arc::clone(&sous_provider),
        );
        let gate = TurnGate::new();
        // Le premier tour arme le watcher sur la source `subagent` puis lance le run — la tâche
        // ([`TACHE`]) et le résultat ([`RAPPORT`]) sont les deux marqueurs dont l'absence est
        // vérifiée sur le flux.
        let provider = Arc::new(ScriptedProvider::new(vec![
            Ok(pad_call(
                "G_h9::armer(\"w-h9\", \"relance\"); G_h9::lancer(\"inspecter la chose\")",
            )),
            Ok(final_text("arme et lance")),
            Ok(final_text("relance servie")),
        ]));
        let brute = Arc::clone(&horloge);
        let clock: Arc<dyn Clock> = brute;
        let deps = deps_delegation(
            db.clone(),
            Arc::new(ScriptFactory(Arc::clone(&provider))),
            clock,
            gate.clone(),
            Some(Arc::clone(&table)),
            Limits::default(),
        );
        let manager = SessionManager::new(deps);
        let handle = manager.open("alice", "c1", None).await.expect("ouverture");
        let mut sub = manager.subscribe("alice", &handle.id).await.expect("abonnement");
        manager
            .send("alice", &handle.id, "arme et lance".to_owned(), None)
            .await
            .expect("le tour humain est lance");
        // Le tour humain et le run se concluent — dans l'ordre qu'ils prennent sur le flux.
        let recus = attend_tour_et_run(&mut sub).await;
        attendre_tour_fin(&gate, &handle.id).await;
        assert!(
            manager.is_pinned(&handle.id),
            "la session est epinglee : le watcher arme en fin de tour"
        );
        // Ni la tâche du run ni son résultat n'apparaissent dans le flux : chaque événement reçu
        // est sérialisé et vérifié — `RunEnded` ne porte que l'identifiant du run et sa classe.
        for evenement in &recus {
            let rendu = serde_json::to_string(evenement).expect("l'evenement se serialise");
            assert!(
                !rendu.contains(TACHE) && !rendu.contains(RAPPORT),
                "ni la tache du run ni son resultat ne paraissent dans le flux : {rendu}"
            );
        }
        // L'avance déclenche le watcher : un tour automatique démarre avec le texte fixe du
        // watcher ; `AutoTurnStarted` précède le tour.
        // `lymaille` émet `RunEnded` **avant** de notifier la source `subagent` : le flux peut
        // devancer le concentrateur d'un instant, l'avance est rejouée jusqu'au départ du tour.
        let demarres = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let demarres = manager.tick_once().await;
                if demarres > 0 {
                    break demarres;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("le watcher declenche un tour avant 5 s");
        assert_eq!(demarres, 1, "le watcher declenche un tour automatique");
        let evenement = tokio::time::timeout(Duration::from_secs(5), sub.recv())
            .await
            .expect("un evenement arrive avant 5 s")
            .expect("le canal est ouvert");
        match &evenement.kind {
            SessionEventKind::AutoTurnStarted { watchers } => assert_eq!(
                watchers,
                &vec!["w-h9".to_owned()],
                "l'abonne recoit les watchers du rapport : {evenement:?}"
            ),
            autre => panic!("AutoTurnStarted attendu en receipt : {autre:?}"),
        }
        attendre_tour_fin(&gate, &handle.id).await;
        let kinds = drain(&mut sub).await;
        assert!(
            matches!(kinds.first(), Some(SessionEventKind::TurnStarted { .. })),
            "auto_turn_started precede turn_started : {kinds:?}"
        );
        assert!(
            matches!(
                kinds.last(),
                Some(SessionEventKind::TurnEnded { response, .. }) if response == "relance servie"
            ),
            "le tour automatique rend la reponse scriptee : {kinds:?}"
        );
        let requetes = provider.requests();
        let derniere = requetes.last().expect("le tour a appele le fournisseur");
        assert_eq!(
            dernier_texte_utilisateur(derniere),
            "relance",
            "le texte du tour est le message fixe du watcher"
        );
        // La session reste épinglée : le watcher n'est pas retiré à son tir — le watcher armé
        // tient l'épinglage (`Must` (a) de ./manager.sdd).
        assert!(
            manager.is_pinned(&handle.id),
            "la session reste epinglee apres le tir"
        );
        let pilote = table.get(&handle.id).expect("le pilote est dans la table");
        assert!(
            !pilote.driver.watchers().watchers().is_empty(),
            "le watcher est toujours arme dans le pilote"
        );
    }
}
