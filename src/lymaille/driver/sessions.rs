//! Table des pilotes de délégation des sessions interactives (`./sessions.sdd`, DSD
//! `miryad-core/delegation-sessions`, `FR-6`, `DEC-2`, `DEC-7`, `DEC-8` (a)) : l'assemblage est
//! refait à chaque tour et le gestionnaire charge et décharge les sessions, alors que le pilote
//! (`./delegation.sdd`) doit survivre entre les tours. Cette table tient, par processus, le
//! pilote de chaque session armée. Elle ne lance aucune tâche, ne lit aucune horloge et ne parle
//! ni à la base ni au fournisseur.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard};

use ::lymaille::SessionId;

use crate::lymaille::driver::delegation::DelegationDriver;
use crate::lymaille::driver::launcher::{LauncherScope, SessionSubagentLauncher};
use crate::lymaille::driver::limits::DelegationLimits;
use crate::lymaille::driver::pump::McpPump;
use crate::lymaille::error::LymailleError;
use crate::workflow::subagent_step::SubagentStep;

/// Le pilote et son contexte pour **une** session (`./sessions.sdd`) : le pilote tenu entre les
/// tours, la portée de tour partagée avec le lanceur, un clone de la pompe du pilote (les clones
/// partagent leurs sources), le sujet de la session et l'empreinte des sous-agents déclarés au
/// montage (`DEC-8` (c)). Le `Debug` est manuel — jamais le sujet ni un contenu.
// Allow provisoire : les champs sont lus par ./../interactive/assemble.sdd (G4, G8) et
// ./../interactive/manager.sdd (run H-a) ; cet assemblage (G2) ne fait que les écrire.
// ./sessions.sdd ; l'allow disparaît avec ses consommateurs.
#[allow(dead_code)]
pub(crate) struct SessionDelegation {
    /// Le pilote de la session (`./delegation.sdd`).
    pub(crate) driver: Arc<DelegationDriver<SessionSubagentLauncher>>,
    /// La portée de tour, partagée avec le lanceur de sous-agents (`./launcher.sdd`).
    pub(crate) scope: LauncherScope,
    /// Clone de la pompe du pilote : les clones partagent leurs sources (`./pump.sdd`).
    pub(crate) pump: McpPump,
    /// Le sujet de la session — jamais rendu par le `Debug`.
    pub(crate) subject: String,
    /// L'empreinte des sous-agents déclarés au montage (`DEC-8` (c)) — jamais rendue par le
    /// `Debug`.
    pub(crate) fingerprint: String,
}

impl fmt::Debug for SessionDelegation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SessionDelegation").finish_non_exhaustive()
    }
}

/// La table des pilotes de délégation des sessions (`./sessions.sdd`) : un état partagé par
/// clone (`Arc`), bornes et step fixés à la construction.
pub struct DelegationSessions {
    limits: DelegationLimits,
    step: Arc<SubagentStep>,
    inner: Arc<Mutex<HashMap<SessionId, Arc<SessionDelegation>>>>,
}

impl Clone for DelegationSessions {
    fn clone(&self) -> Self {
        Self {
            limits: self.limits,
            step: Arc::clone(&self.step),
            inner: Arc::clone(&self.inner),
        }
    }
}

impl fmt::Debug for DelegationSessions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Seulement des nombres : jamais un identifiant de session ni un sujet (`Must`). Un
        // verrou occupé ou empoisonné compte zéro — un `Debug` n'avorte jamais.
        let drivers = self.inner.try_lock().map_or(0, |table| table.len());
        f.debug_struct("DelegationSessions")
            .field("driver_count", &drivers)
            .finish_non_exhaustive()
    }
}

impl DelegationSessions {
    /// Construit la table : les bornes sont validées (`DelegationLimits::validate`).
    ///
    /// # Errors
    ///
    /// [`LymailleError::InvalidDefinition`] (`MRD-LYMAILLE-004`) pour des bornes invalides.
    pub fn new(limits: DelegationLimits, step: Arc<SubagentStep>) -> Result<Self, LymailleError> {
        limits.validate()?;
        Ok(Self {
            limits,
            step,
            inner: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    /// Les bornes de la délégation (`Copy`).
    #[must_use]
    pub fn limits(&self) -> DelegationLimits {
        self.limits
    }

    /// Le step de workflow des lanceurs de sous-agents (`./launcher.sdd`).
    #[must_use]
    pub fn step(&self) -> Arc<SubagentStep> {
        Arc::clone(&self.step)
    }

    /// Le pilote de la session, s'il y en a un. Un verrou empoisonné rend `None` (`Raises`).
    #[must_use]
    pub(crate) fn get(&self, id: &SessionId) -> Option<Arc<SessionDelegation>> {
        let table = lock(&self.inner)?;
        table.get(id).map(Arc::clone)
    }

    /// Rend l'entrée **déjà présente** si elle existe (celle fournie est alors ignorée), sinon
    /// insère et rend la fournie — atomique : deux assemblages concurrents de la même session
    /// obtiennent le même pilote (`Must`).
    pub(crate) fn get_or_insert(
        &self,
        id: &SessionId,
        entry: Arc<SessionDelegation>,
    ) -> Arc<SessionDelegation> {
        let Some(mut table) = lock(&self.inner) else {
            return entry;
        };
        if let Some(existante) = table.get(id) {
            return Arc::clone(existante);
        }
        table.insert(id.clone(), Arc::clone(&entry));
        entry
    }

    /// Remplace l'entrée de la session (reconstruction, `DEC-8` (c)) et rend l'ancienne.
    // Allow provisoire : consommateur ./../interactive/assemble.sdd (case G8, reconstruction du
    // registre) ; l'allow disparaît avec lui. ./sessions.sdd.
    #[allow(dead_code)]
    pub(crate) fn replace(
        &self,
        id: &SessionId,
        entry: Arc<SessionDelegation>,
    ) -> Option<Arc<SessionDelegation>> {
        let mut table = lock(&self.inner)?;
        table.insert(id.clone(), entry)
    }

    /// Retire le pilote de la session ; `false` si elle n'en portait pas.
    // Allow provisoire : consommateur ./../interactive/manager.sdd (run H-a, déchargement) ;
    // l'allow disparaît avec lui. ./sessions.sdd.
    #[allow(dead_code)]
    pub(crate) fn forget(&self, id: &SessionId) -> bool {
        let Some(mut table) = lock(&self.inner) else {
            return false;
        };
        table.remove(id).is_some()
    }
}

/// Verrou de la table, poison récupéré (`./sessions.sdd`, `Raises`) — même motif que
/// `./launcher.rs`.
fn lock(
    table: &Mutex<HashMap<SessionId, Arc<SessionDelegation>>>,
) -> Option<MutexGuard<'_, HashMap<SessionId, Arc<SessionDelegation>>>> {
    match table.lock() {
        Ok(guard) => Some(guard),
        Err(_poisoned) => {
            warn_table_poisoned();
            None
        }
    }
}

/// Trace d'un verrou empoisonné : message **fixe**, sans identifiant de session ni contenu.
/// Fonction à part pour que les `Scenario` en prouvent le contenu sans capture de trace
/// (`CON-6`).
fn warn_table_poisoned() {
    tracing::warn!("lymaille driver: sessions table lock poisoned");
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::future::Future;
    use std::num::NonZeroU64;
    use std::pin::Pin;
    use std::sync::Arc;

    use serde_json::json;
    use zeroize::Zeroizing;

    use ::lymaille::{
        EventHub, InferenceError, InferenceLimiter, InferenceRequest, InferenceResponse, LocalCounter,
        NullSink, Redactor, RunRegistry, SessionId, SystemClock, TimerSource, UserInbox, WatcherSet,
    };

    use crate::lymaille::driver::delegation::{DelegationDriver, DriverDeps};
    use crate::lymaille::driver::launcher::{LauncherScope, SessionSubagentLauncher};
    use crate::lymaille::driver::limits::DelegationLimits;
    use crate::lymaille::driver::pump::McpPump;
    use crate::lymaille::driver::sessions::{DelegationSessions, SessionDelegation};
    use crate::lymaille::error::LymailleError;
    use crate::lymaille::resource_module::ResourceRegistry;
    use crate::lymaille::secret::SecretResolver;
    use crate::lymaille::store::test_support::test_db;
    use crate::workflow::subagent_step::{DynInference, InferenceFactory, SubagentDeps, SubagentStep};

    /// Identifiant de session **unique par test** (DSD `CON-5`).
    fn session_id(tag: &str) -> SessionId {
        SessionId::new(format!("sessions-{tag}")).expect("un identifiant non vide est valide")
    }

    /// Le step de la table : base mémoire, résolveur de secrets qui ne résout rien, inférence qui
    /// ne revient jamais — la table ne l'invoque jamais, elle ne le tient que pour ses lanceurs.
    async fn step() -> Arc<SubagentStep> {
        let db = test_db().await;
        let step = SubagentStep::with_inference(
            SubagentDeps {
                db,
                secrets: Arc::new(RienNeResolveRien),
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

    /// Résolveur de secrets de test : ne résout aucune référence.
    struct RienNeResolveRien;

    impl SecretResolver for RienNeResolveRien {
        fn resolve(&self, reference: &str) -> Result<Zeroizing<String>, LymailleError> {
            Err(LymailleError::SecretUnresolved(reference.to_owned()))
        }
    }

    /// Fabrique d'inférence de test : une inférence qui ne revient jamais (la table ne lance
    /// aucun run).
    struct JamaisFabrique;

    impl InferenceFactory for JamaisFabrique {
        fn make(&self, _address: String, _api_key: Option<String>) -> Arc<dyn DynInference> {
            Arc::new(JamaisInference)
        }
    }

    /// Inférence qui ne revient jamais.
    struct JamaisInference;

    impl DynInference for JamaisInference {
        fn complete_dyn(
            &self,
            _request: InferenceRequest,
        ) -> Pin<Box<dyn Future<Output = Result<InferenceResponse, InferenceError>> + Send + '_>> {
            Box::pin(std::future::pending())
        }
    }

    /// Le pilote d'une entrée : lanceur de session sur le step, registre avec un sous-agent
    /// déclaré — le lanceur est celui de `./launcher.sdd`, jamais lancé ici (la table n'avance
    /// personne).
    fn driver(step: Arc<SubagentStep>, tag: &str) -> Arc<DelegationDriver<SessionSubagentLauncher>> {
        let scope = LauncherScope::default();
        let launcher = Arc::new(SessionSubagentLauncher::new(
            step,
            "alice".to_owned(),
            session_id(tag),
            scope,
        ));
        let hub = Arc::new(EventHub::new());
        let mut declared = BTreeMap::new();
        declared.insert("worker".to_owned(), (json!({"type": "object"}), 0));
        let registry = Arc::new(
            RunRegistry::new(
                launcher,
                declared,
                Arc::new(NullSink::new()),
                Arc::new(SystemClock::new()),
                Arc::clone(&hub),
                session_id(tag),
            )
            .expect("le registre se construit sur un schéma valide"),
        );
        let driver = DelegationDriver::new(DriverDeps {
            registry,
            limiter: Arc::new(InferenceLimiter::new(
                NonZeroU64::new(8).expect("la limite de test est non nulle"),
                Arc::new(LocalCounter::new()),
            )),
            hub,
            watchers: Arc::new(WatcherSet::new()),
            timers: Arc::new(TimerSource::new()),
            inbox: UserInbox::default(),
            pump: McpPump::new(Vec::new(), Arc::new(Redactor::new())),
            limits: DelegationLimits::default(),
        })
        .expect("un pilote neuf se construit");
        Arc::new(driver)
    }

    /// L'entrée de la table : pilote, portée vide, pompe sans source, sujet et empreinte.
    fn entry(
        driver: Arc<DelegationDriver<SessionSubagentLauncher>>,
        subject: &str,
    ) -> Arc<SessionDelegation> {
        Arc::new(SessionDelegation {
            driver,
            scope: LauncherScope::default(),
            pump: McpPump::new(Vec::new(), Arc::new(Redactor::new())),
            subject: subject.to_owned(),
            fingerprint: "empreinte-test".to_owned(),
        })
    }

    // Scenario: un assemblage concurrent rend le même pilote
    #[tokio::test]
    async fn un_assemblage_concurrent_rend_le_meme_pilote() {
        let step = step().await;
        let table = DelegationSessions::new(DelegationLimits::default(), Arc::clone(&step))
            .expect("la table se construit sur des bornes valides");
        let s1 = session_id("concurrent");
        let a = entry(driver(Arc::clone(&step), "concurrent-a"), "alice");
        let b = entry(driver(step, "concurrent-b"), "alice");
        let premier = table.get_or_insert(&s1, Arc::clone(&a));
        let second = table.get_or_insert(&s1, b);
        assert!(
            Arc::ptr_eq(&premier, &a),
            "le premier appel rend l'entrée fournie"
        );
        assert!(
            Arc::ptr_eq(&second, &premier),
            "le second appel rend l'entrée déjà présente"
        );
        assert!(
            table.get(&s1).is_some(),
            "la table porte un pilote pour la session"
        );
        let rendu = format!("{table:?}");
        assert!(
            rendu.contains("driver_count: 1"),
            "la table ne porte qu'un pilote : {rendu}"
        );
    }

    // Scenario: forget retire le pilote et l'épinglage — adapté à la partie livrée (l'épinglage
    // est du run H-a) : `get` rend `None` et un second `forget` rend `false`.
    #[tokio::test]
    async fn forget_retire_le_pilote() {
        let step = step().await;
        let table = DelegationSessions::new(DelegationLimits::default(), Arc::clone(&step))
            .expect("la table se construit sur des bornes valides");
        let s1 = session_id("forget");
        table.get_or_insert(&s1, entry(driver(step, "forget"), "alice"));
        assert!(table.get(&s1).is_some(), "le pilote est dans la table");
        assert!(table.forget(&s1), "forget retire le pilote");
        assert!(
            table.get(&s1).is_none(),
            "un pilote retiré n'est plus rendu par get"
        );
        assert!(!table.forget(&s1), "un second forget rend false");
    }

    // Scenario: replace conserve l'épinglage — adapté à la partie livrée (sans l'épinglage, run
    // H-a) : `replace` rend l'ancienne entrée et `get` rend la nouvelle.
    #[tokio::test]
    async fn replace_rend_l_ancienne_entree() {
        let step = step().await;
        let table = DelegationSessions::new(DelegationLimits::default(), Arc::clone(&step))
            .expect("la table se construit sur des bornes valides");
        let s1 = session_id("replace");
        let a = entry(driver(Arc::clone(&step), "replace-a"), "alice");
        let b = entry(driver(step, "replace-b"), "alice");
        table.get_or_insert(&s1, Arc::clone(&a));
        let old = table.replace(&s1, Arc::clone(&b));
        assert!(
            old.is_some(),
            "replace rend l'entrée remplacée, si la session en portait une"
        );
        assert!(
            Arc::ptr_eq(&old.expect("l'ancienne entrée est rendue"), &a),
            "l'entrée remplacée est `a`"
        );
        let actuel = table.get(&s1).expect("la session porte un pilote");
        assert!(
            Arc::ptr_eq(&actuel, &b),
            "la table porte maintenant `b` (reconstruction, `DEC-8` (c))"
        );
    }

    // Scenario: des limites invalides sont refusées
    #[tokio::test]
    async fn des_limites_invalides_sont_refusees() {
        let limites = DelegationLimits {
            max_pinned_sessions: 0,
            ..DelegationLimits::default()
        };
        let error =
            DelegationSessions::new(limites, step().await).expect_err("des bornes invalides sont refusées");
        assert!(
            matches!(error, LymailleError::InvalidDefinition(_)),
            "le refus est une définition invalide, obtenu `{error}`"
        );
    }

    // Scenario: les Debug ne révèlent rien — adapté à la partie livrée (sans les épinglés, run
    // H-a) : le sujet ne figure dans aucun `Debug` et le nombre de pilotes y figure.
    #[tokio::test]
    async fn les_debug_ne_revelent_rien() {
        let step = step().await;
        let table = DelegationSessions::new(DelegationLimits::default(), Arc::clone(&step))
            .expect("la table se construit sur des bornes valides");
        let s1 = session_id("debug");
        table.get_or_insert(&s1, entry(driver(step, "debug"), "alice"));
        let rendu = format!("{:?} {:?}", table, table.get(&s1));
        assert!(
            !rendu.contains("alice"),
            "le sujet ne figure dans aucun Debug : {rendu}"
        );
        assert!(
            rendu.contains("driver_count: 1"),
            "le nombre de pilotes figure dans le Debug de la table : {rendu}"
        );
    }
}
