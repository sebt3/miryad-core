//! Table des pilotes de délégation des sessions interactives (`./sessions.sdd`, DSD
//! `miryad-core/delegation-sessions`, `FR-6`, `DEC-2`, `DEC-7`, `DEC-8` (a)) : l'assemblage est
//! refait à chaque tour et le gestionnaire charge et décharge les sessions, alors que le pilote
//! (`./delegation.sdd`) doit survivre entre les tours. Cette table tient, par processus, le
//! pilote de chaque session armée. Elle ne lance aucune tâche, ne lit aucune horloge et ne parle
//! ni à la base ni au fournisseur.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard};

use ::lymaille::{SessionId, WatchSettings};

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
pub(crate) struct SessionDelegation {
    /// Le pilote de la session (`./delegation.sdd`).
    pub(crate) driver: Arc<DelegationDriver<SessionSubagentLauncher>>,
    /// La portée de tour, partagée avec le lanceur de sous-agents (`./launcher.sdd`).
    pub(crate) scope: LauncherScope,
    /// Clone de la pompe du pilote : les clones partagent leurs sources (`./pump.sdd`).
    pub(crate) pump: McpPump,
    /// Le sujet de la session — jamais rendu par le `Debug`.
    // Allow conservé : champ contractuel de ./sessions.sdd dont les lecteurs de production sont
    // la boucle d'avance et le tour automatique de ./../interactive/manager.sdd (run H-b) ;
    // l'assemblage ne fait que l'écrire. ./sessions.sdd.
    #[allow(dead_code)]
    pub(crate) subject: String,
    /// L'empreinte des sous-agents déclarés au montage (`DEC-8` (c)) — jamais rendue par le
    /// `Debug`.
    pub(crate) fingerprint: String,
    /// La restauration de l'état persisté a été refusée (`../interactive/assemble.sdd`,
    /// amendement du 2026-12-07 (e2)) : tant que ce pilote vit, les extras du tour n'écrivent ni
    /// watchers, ni minuteurs, ni handles de runs — l'état en base reste intact. Jamais rendu par
    /// le `Debug`.
    pub(crate) preserve_state: bool,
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
    watch_settings: WatchSettings,
    inner: Arc<Mutex<HashMap<SessionId, Arc<SessionDelegation>>>>,
}

impl Clone for DelegationSessions {
    fn clone(&self) -> Self {
        Self {
            limits: self.limits,
            step: Arc::clone(&self.step),
            watch_settings: self.watch_settings.clone(),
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
            watch_settings: WatchSettings::default(),
            inner: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    /// Pose les réglages du module `watch` que l'assemblage monte
    /// (`./sessions.sdd`, amendement du 2026-12-08, lot 9 run W) : sans cet appel,
    /// [`WatchSettings::default`] — tours automatiques refusés à l'agent. Amendement du
    /// 2026-12-09 (lot 9, run W2, `Scenario` « les sources déclarées par l'hôte sont écartées ») :
    /// les **sources déclarées sont écartées** — aucune voie de notification n'existant pour une
    /// source d'hôte, un watcher sur une telle source serait refusé comme source inconnue ;
    /// l'autorisation des tours et les bornes posées par `with_watch` sont conservées.
    #[must_use]
    // Allow harnais : la signature par valeur est celle que prescribe ./sessions.sdd (Exposes,
    // 2026-12-08) ; `settings` n'est lu que par accesseurs, jamais consumé.
    #[allow(clippy::needless_pass_by_value)]
    pub fn with_watch(self, settings: WatchSettings) -> Self {
        Self {
            watch_settings: WatchSettings::default()
                .allow_turn_launch(settings.turn_launch_allowed())
                .max_watchers(settings.watcher_limit())
                .max_timers(settings.timer_limit())
                .min_period(settings.minimum_period())
                .max_text_chars(settings.text_char_limit()),
            ..self
        }
    }

    /// Les réglages du module `watch` (`./sessions.sdd`, amendement du 2026-12-08), rendus en
    /// clone.
    #[must_use]
    pub fn watch_settings(&self) -> WatchSettings {
        self.watch_settings.clone()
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
            preserve_state: false,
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

    // Scenario « Réglages de watch » (lot 9, run W, 2026-12-08, ./sessions.sdd) : sans
    // `with_watch`, les réglages par défaut (tours automatiques refusés à l'agent) ; la valeur
    // posée est vue par un clone et la table d'origine conserve les siens.
    #[tokio::test]
    async fn les_reglages_de_watch_sont_partages_par_les_clones() {
        let step = step().await;
        let table = DelegationSessions::new(DelegationLimits::default(), Arc::clone(&step))
            .expect("la table se construit sur des bornes valides");
        assert_eq!(
            table.watch_settings(),
            ::lymaille::WatchSettings::default(),
            "sans with_watch, les réglages par défaut"
        );
        let reglee = table
            .clone()
            .with_watch(::lymaille::WatchSettings::default().allow_turn_launch(true));
        assert!(
            reglee.watch_settings().turn_launch_allowed(),
            "with_watch pose l'autorisation des tours automatiques"
        );
        assert!(
            reglee.clone().watch_settings().turn_launch_allowed(),
            "un clone partage les réglages"
        );
        assert!(
            !table.watch_settings().turn_launch_allowed(),
            "la table sans with_watch garde les réglages par défaut"
        );
    }

    // Scenario « les sources déclarées par l'hôte sont écartées » (lot 9, run W2, 2026-12-09,
    // ./sessions.sdd) : `with_watch` ne retient que l'autorisation des tours et les bornes —
    // aucune voie de notification n'existant pour une source d'hôte, les sources déclarées sont
    // écartées ; un watcher sur une telle source serait refusé comme source inconnue.
    #[tokio::test]
    async fn les_sources_declarees_sont_ecartees() {
        let step = step().await;
        let posees = ::lymaille::WatchSettings::default()
            .allow_turn_launch(true)
            .max_watchers(7)
            .max_timers(3)
            .min_period(std::time::Duration::from_secs(5))
            .max_text_chars(100)
            .source("forge");
        let table = DelegationSessions::new(DelegationLimits::default(), Arc::clone(&step))
            .expect("la table se construit sur des bornes valides")
            .with_watch(posees);
        let reglus = table.watch_settings();
        assert!(
            reglus.sources().is_empty(),
            "les sources déclarées sont écartées : {:?}",
            reglus.sources()
        );
        assert!(
            reglus.turn_launch_allowed(),
            "l'autorisation des tours posée par `with_watch` est conservée"
        );
        assert_eq!(reglus.watcher_limit(), 7, "la borne des watchers est conservée");
        assert_eq!(reglus.timer_limit(), 3, "la borne des minuteurs est conservée");
        assert_eq!(
            reglus.minimum_period(),
            std::time::Duration::from_secs(5),
            "la période minimale est conservée"
        );
        assert_eq!(reglus.text_char_limit(), 100, "la borne de texte est conservée");
        assert!(
            table.clone().watch_settings().sources().is_empty(),
            "un clone partage les réglages écartés"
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
