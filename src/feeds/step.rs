//! Step de workflow `feeds_poll` et sa liaison interne (`./step.sdd`, DSD `miryad-core/feeds`
//! `FR-7`, `DEC-3` ; DSD `miryad-core/triggers` `DEC-3`) : l'interrogation des flux dus
//! ([`poll_due`](super::poll::poll_due)) enveloppée dans un kind de step, plus le constructeur
//! de la liaison interne `feeds-poll` qui le réveille à intervalle fixe sous `SYSTEM_SUBJECT`.
//!
//! Pour l'hôte :
//!
//! - enregistrer le step dans le `StepRegistry` de l'application :
//!   `registry.register(FeedsPollStep::new(service))?` — kind `"feeds_poll"` ;
//! - déclarer la liaison par `TriggersConfig::with_internal(feeds_poll_binding(300)?)` : son DAG
//!   d'un step `poll` est lancé à chaque tir, toujours sous le sujet réservé ;
//! - la durée d'un run peut atteindre `poll_batch × timeout_secs` : le lot lit jusqu'à
//!   `poll_batch` flux à la suite, chacun sous le `timeout_secs` effectif de la politique réseau
//!   — c'est à l'hôte de dimensionner ses timeouts de run en conséquence.
//!
//! Le step ne boucle, ne dort et ne se replanifie jamais : l'horloge est la liaison.

use std::collections::BTreeMap;
use std::collections::HashMap;

use super::config::FeedsService;
use super::error::FeedsFailure;
use super::poll::poll_due;
use super::poll::poll_due_avec;
use crate::events::config::EventsConfig;
use crate::events::config::current;
use crate::triggers::config::InternalBinding;
use crate::triggers::error::TriggersError;
use crate::users::user::SYSTEM_SUBJECT;
use crate::workflow::definition::DagSteps;
use crate::workflow::definition::OnFailure;
use crate::workflow::definition::StepDefinition;
use crate::workflow::step::MiryadWorkflowStep;
use crate::workflow::step::RunInfo;
use crate::workflow::step::StepError;

/// `kind` du step : la clé du `StepRegistry` et la valeur du champ `kind` du step `poll` de la
/// liaison (`./step.sdd`, `Exposes`).
const KIND: &str = "feeds_poll";

/// Nom de la liaison interne : dans la grammaire `[a-z0-9-]` d'`InternalBinding`, donc une clé
/// de run valide (`../triggers/config.sdd`).
const LIAISON: &str = "feeds-poll";

/// Step de workflow de kind `"feeds_poll"` (`./step.sdd`) : interroge les flux dus
/// ([`poll_due`](super::poll::poll_due)) et rend leur [`PollReport`](super::poll::PollReport)
/// sérialisé. Réservé aux runs des liaisons internes : un run porté par un autre `trigger`
/// qu'un `Some(SYSTEM_SUBJECT)` est refusé sans lecture ni requête. `config` et `inputs` sont
/// ignorés — le step n'a ni configuration ni dépendance.
pub struct FeedsPollStep {
    service: FeedsService,
}

impl FeedsPollStep {
    /// Construit le step autour du service de flux que l'hôte construit une fois
    /// (`./config.sdd`).
    #[must_use]
    pub fn new(service: FeedsService) -> Self {
        Self { service }
    }
}

#[async_trait::async_trait]
impl MiryadWorkflowStep for FeedsPollStep {
    fn kind(&self) -> &'static str {
        KIND
    }

    async fn run(
        &self,
        run: &RunInfo,
        config: serde_json::Value,
        inputs: HashMap<String, serde_json::Value>,
    ) -> Result<serde_json::Value, StepError> {
        let _ = (config, inputs);
        run_avec(&self.service, current().ok(), run).await
    }
}

/// La couture du step (`./step.sdd`, `Exposes`) : configuration d'`events` et identité du run
/// en paramètre. Le garde-fou de `trigger` précède **toute** lecture ; `events` absent, la
/// relecture de la cellule par [`poll_due`] rend le `MRD-FEEDS-005` d'usage.
///
/// # Errors
///
/// [`StepError`] `retryable: false` au message `"feeds_poll is reserved to internal bindings"`
/// pour un run non système ; `retryable: true` au message `"feeds poll database error"` sur un
/// `DbErr` (détail tracé au `warn`, jamais repris dans le message) ; `retryable: false` au
/// `Display` de l'erreur `MRD-FEEDS-*` sinon.
pub(crate) async fn run_avec(
    service: &FeedsService,
    events: Option<&EventsConfig>,
    run: &RunInfo,
) -> Result<serde_json::Value, StepError> {
    if run.trigger.as_deref() != Some(SYSTEM_SUBJECT) {
        return Err(StepError {
            message: "feeds_poll is reserved to internal bindings".to_string(),
            retryable: false,
        });
    }
    let rapport = match events {
        Some(events) => poll_due_avec(service, events, chrono::Utc::now()).await,
        None => poll_due(service).await,
    };
    match rapport {
        Ok(rapport) => serde_json::to_value(rapport).map_err(|defaut| StepError {
            message: format!("feeds poll report serialization failed: {defaut}"),
            retryable: false,
        }),
        Err(FeedsFailure::Db(defaut)) => {
            tracing::warn!("feeds poll step: database error : {defaut}");
            Err(StepError {
                message: "feeds poll database error".to_string(),
                retryable: true,
            })
        }
        Err(FeedsFailure::Invalid(defaut)) => Err(StepError {
            message: defaut.to_string(),
            retryable: false,
        }),
    }
}

/// Construit la liaison interne `feeds-poll` (`./step.sdd`, `Exposes`) : un réveil tous les
/// `interval_secs` secondes sur un DAG d'un step `poll` du kind [`KIND`], sans dépendance,
/// `config` objet vide, sans condition. À poser sur la configuration des déclencheurs par
/// `TriggersConfig::with_internal` (`../triggers/config.sdd`).
///
/// # Errors
///
/// [`TriggersError::InvalidRegistration`] (`MRD-TRIGGERS-006`) si `interval_secs` sort des
/// bornes contractuelles `MIN_INTERVAL_SECS`..=`MAX_INTERVAL_SECS`
/// (`../triggers/model.sdd`) — le nom, fixe, est dans la grammaire des liaisons internes.
pub fn feeds_poll_binding(interval_secs: i64) -> Result<InternalBinding, TriggersError> {
    let dag = DagSteps(vec![StepDefinition {
        id: "poll".to_string(),
        depends_on: Vec::new(),
        kind: KIND.to_string(),
        config: serde_json::Value::Object(serde_json::Map::new()),
        when: None,
        run_if_skipped: false,
        exports: BTreeMap::new(),
        on_failure: OnFailure::default(),
    }]);
    InternalBinding::new(LIAISON, interval_secs, dag)
}

#[cfg(test)]
mod tests {
    use super::FeedsPollStep;
    use super::feeds_poll_binding;
    use super::run_avec;
    use crate::events::config::EventKinds;
    use crate::events::config::EventsConfig;
    use crate::feeds::audience::register_feed_events;
    use crate::feeds::config::FeedsLimits;
    use crate::feeds::config::FeedsService;
    use crate::feeds::entity::feed;
    use crate::feeds::error::FeedsError;
    use crate::feeds::fetch::Resolver;
    use crate::feeds::policy::FeedsNetPolicy;
    use crate::feeds::policy::IpNet;
    use crate::migration::Migrator;
    use crate::triggers::config::InternalBinding;
    use crate::triggers::error::TriggersError;
    use crate::users::user::SYSTEM_SUBJECT;
    use crate::workflow::definition::DagSteps;
    use crate::workflow::step::MiryadWorkflowStep;
    use crate::workflow::step::RunInfo;
    use async_trait::async_trait;
    use sea_orm::ActiveModelTrait as _;
    use sea_orm::ActiveValue::NotSet;
    use sea_orm::ActiveValue::Set;
    use sea_orm::ConnectOptions;
    use sea_orm::DbBackend;
    use sea_orm::DbErr;
    use sea_orm::MockDatabase;
    use sea_orm_migration::MigratorTrait as _;
    use std::collections::HashMap;
    use std::net::IpAddr;
    use std::net::Ipv4Addr;
    use std::sync::Arc;
    use tokio::net::TcpListener;

    // ── Banc ─────────────────────────────────────────────────────────────────────────
    //
    // Deux bases : SQLite en mémoire monté par le `Migrator` de la crate (patron de ./poll.rs)
    // pour les runs qui interrogent vraiment la base, et `MockDatabase` SQLite à **zéro
    // attente** (patron de ./config.rs) pour prouver qu'aucune requête ne part.

    /// Base SQLite en mémoire migrée, une seule connexion.
    async fn base() -> sea_orm::DatabaseConnection {
        let mut opts = ConnectOptions::new("sqlite::memory:");
        opts.max_connections(1).min_connections(1);
        let db = sea_orm::Database::connect(opts)
            .await
            .expect("base SQLite mémoire ouverte");
        Migrator::up(&db, None)
            .await
            .expect("les migrations de la crate montent la base de test");
        db
    }

    /// Base factice à zéro attente : la moindre requête rend une `DbErr`, ce qui distingue
    /// un run refusé sans lecture d'un run qui a interrogé la base.
    fn base_zero_attente() -> sea_orm::DatabaseConnection {
        MockDatabase::new(DbBackend::Sqlite).into_connection()
    }

    /// Résolveur de test : rend toujours la boucle locale, ne touche jamais le DNS (patron de
    /// ./poll.rs et ./subscriptions.rs).
    struct BoucleLocal;

    #[async_trait]
    impl Resolver for BoucleLocal {
        async fn resolve(&self, _host: &str, _port: u16) -> std::io::Result<Vec<IpAddr>> {
            Ok(vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        }
    }

    /// Service de test : politique n'autorisant que `127.0.0.1/32`, environnement vide,
    /// résolveur factice sur la boucle locale (patron de ./poll.rs).
    fn service_de_test(db: sea_orm::DatabaseConnection) -> FeedsService {
        let politique = FeedsNetPolicy {
            allowed_cidrs: vec!["127.0.0.1/32".parse::<IpNet>().expect("cidr de test")],
            ..Default::default()
        };
        FeedsService::with_lookup(
            db,
            politique,
            FeedsLimits::default(),
            |_| None,
            Arc::new(BoucleLocal),
        )
        .expect("le service de test se construit")
    }

    /// Configuration d'`events` déclarant `FEED_ENTRY_CREATED` avec son audience (la pose de
    /// l'hôte, par ./audience.rs — patron de ./poll.rs).
    fn config_evenements() -> EventsConfig {
        let mut kinds = EventKinds::default();
        register_feed_events(&mut kinds).expect("le type de flux se déclare");
        EventsConfig::new(kinds)
    }

    /// `RunInfo` de Scenario : seul le `trigger` varie, identité de run fixe sinon.
    fn run_info(trigger: Option<&str>) -> RunInfo {
        RunInfo {
            run_key: "run-test".to_string(),
            step_id: "poll".to_string(),
            depth: 0,
            vars: serde_json::Value::Object(serde_json::Map::new()),
            trigger: trigger.map(str::to_string),
        }
    }

    /// Flux de fixture échu à `next_fetch_at`, posé par l'entité (patron de ./poll.rs).
    async fn inserer_flux(
        db: &sea_orm::DatabaseConnection,
        url: &str,
        next_fetch_at: chrono::DateTime<chrono::Utc>,
    ) -> feed::Model {
        feed::ActiveModel {
            id: NotSet,
            url_hash: Set(format!("hash-{url}")),
            url: Set(url.to_string()),
            title: Set(Some("Titre".to_string())),
            etag: Set(None),
            last_modified: Set(None),
            last_fetched_at: Set(None),
            last_success_at: Set(None),
            next_fetch_at: Set(next_fetch_at),
            created_at: Set(chrono::Utc::now()),
            failure_count: Set(0),
        }
        .insert(db)
        .await
        .expect("le flux de fixture s'insère")
    }

    /// Les cinq compteurs du `PollReport` sérialisé, par leurs clés JSON exactes.
    const COMPTEURS: [&str; 5] = ["claimed", "fetched", "not_modified", "failed", "new_entries"];

    /// Instant de Scenario, pris à l'horloge du poll : `run_avec` appelle `poll_due_avec` à
    /// `Utc::now()` ; l'échéance est posée une minute en amont pour être sûre d'être échue.
    fn maintenant() -> chrono::DateTime<chrono::Utc> {
        chrono::Utc::now()
    }

    // ── Scenario « un run d'utilisateur est refusé » ──────────────────────────────────

    /// Runs de `trigger` absent puis `ana` : erreur non retentable au message fixe, et
    /// **aucune requête** — la base est un `MockDatabase` à zéro attente : toute
    /// interpellation rendrait une `DbErr` dont le message et le `retryable` diffèrent de
    /// ceux attendus ici.
    #[tokio::test]
    async fn scenario_un_run_d_utilisateur_est_refuse() {
        let step = FeedsPollStep::new(service_de_test(base_zero_attente()));
        for trigger in [None, Some("ana")] {
            let run = run_info(trigger);
            let refus = step
                .run(&run, serde_json::json!({}), HashMap::new())
                .await
                .expect_err("un run dont le trigger n'est pas le sujet système doit être refusé");
            assert!(
                !refus.retryable,
                "un refus de trigger est définitif, jamais retentable : {refus}"
            );
            assert_eq!(
                refus.message, "feeds_poll is reserved to internal bindings",
                "message fixe attendu, sans détail"
            );
        }
    }

    // ── Scenario « la liaison interne interroge » ─────────────────────────────────────

    /// Un flux échu, un run de `trigger` `SYSTEM_SUBJECT` : le résultat JSON porte les cinq
    /// compteurs du rapport. Tranche la plus simple : aucune sortie réseau saine — le flux
    /// pointe un port refermé, la récupération échoue et le rendu porte `failed: 1` ; les
    /// compteurs sérialisés sont tous assertions, y compris ceux à zéro.
    #[tokio::test]
    async fn scenario_la_liaison_interne_interroge() {
        // Port refermé avant toute requête : la récupération échoue sans serveur factice.
        let ecouteur = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("écouteur TCP libre sur la boucle locale");
        let port = ecouteur.local_addr().expect("port de l'écouteur").port();
        drop(ecouteur);
        let db = base().await;
        inserer_flux(
            &db,
            &format!("http://127.0.0.1:{port}/ferme.xml"),
            maintenant() - chrono::TimeDelta::seconds(60),
        )
        .await;
        let service = service_de_test(db.clone());
        let events = config_evenements();
        let run = run_info(Some(SYSTEM_SUBJECT));

        let sortie = run_avec(&service, Some(&events), &run)
            .await
            .expect("un poll sous le sujet système rend le rapport sérialisé");
        for cle in COMPTEURS {
            assert!(
                sortie.get(cle).is_some(),
                "le JSON porte le compteur {cle} : {sortie}"
            );
        }
        assert_eq!(sortie["claimed"], serde_json::json!(1), "un flux réservé");
        assert_eq!(sortie["fetched"], serde_json::json!(0), "rien de lu");
        assert_eq!(sortie["not_modified"], serde_json::json!(0));
        assert_eq!(sortie["failed"], serde_json::json!(1), "le port fermé échoue");
        assert_eq!(sortie["new_entries"], serde_json::json!(0));
    }

    // ── Scenario « les erreurs disent si l'on réessaie » ──────────────────────────────

    /// Base en panne (`MockDatabase` dont la file rend une `DbErr`) : retentable, message
    /// fixe sans aucun détail de base. Puis `events: None` (`current()` jamais posé dans le
    /// binaire de test de la librairie) : non retentable, message = `Display` portant
    /// `MRD-FEEDS-005`.
    #[tokio::test]
    async fn scenario_les_erreurs_disent_si_l_on_reessaie() {
        let mock = MockDatabase::new(DbBackend::Sqlite)
            .append_query_errors(vec![DbErr::Custom("détail de base jamais repris".to_string())]);
        let service = service_de_test(mock.into_connection());
        let events = config_evenements();
        let run = run_info(Some(SYSTEM_SUBJECT));

        let refus = run_avec(&service, Some(&events), &run)
            .await
            .expect_err("une base en panne doit faire échouer le step");
        assert!(refus.retryable, "une panne de base est transitoire : {refus}");
        assert_eq!(
            refus.message, "feeds poll database error",
            "message fixe, sans le détail de la base"
        );
        assert!(
            !refus.message.contains("détail de base jamais repris"),
            "le détail de la panne ne doit jamais remonter dans le message : {}",
            refus.message
        );

        // Aucune configuration d'events : la cellule du journal n'est jamais posée dans le
        // processus de test de la librairie ; `run_avec` sans events relit `current()` et
        // rend le 005, non retentable, message = Display de l'erreur.
        let service = service_de_test(base_zero_attente());
        let refus = run_avec(&service, None, &run)
            .await
            .expect_err("sans configuration d'events, le step doit refuser");
        assert!(
            !refus.retryable,
            "une configuration absente est une erreur de montage, jamais retentable : {refus}"
        );
        assert_eq!(
            refus.message,
            FeedsError::NotConfigured.to_string(),
            "le message est le Display de l'erreur interne"
        );
        assert!(
            refus.message.contains("MRD-FEEDS-005"),
            "le message porte MRD-FEEDS-005 : {}",
            refus.message
        );
    }

    // ── Scenario « la liaison se construit et se valide » ─────────────────────────────

    /// `feeds_poll_binding(300)` : la liaison `feeds-poll`, DAG d'un step `poll` de kind
    /// `feeds_poll`, sans dépendance, `config` objet vide, sans condition.
    /// `feeds_poll_binding(5)` : sous `MIN_INTERVAL_SECS` (10), `InvalidRegistration`.
    #[test]
    fn scenario_la_liaison_se_construit_et_se_valide() {
        let liaison = feeds_poll_binding(300).expect("300 s est dans les bornes de l'intervalle");
        assert_eq!(liaison.name(), "feeds-poll", "le nom de la liaison interne");
        assert_eq!(liaison.interval_secs(), 300);
        let DagSteps(steps) = liaison.dag();
        assert_eq!(steps.len(), 1, "le DAG est d'un step");
        let etape = steps.first().expect("le DAG a un step");
        assert_eq!(etape.id, "poll");
        assert_eq!(etape.kind, "feeds_poll");
        assert!(etape.depends_on.is_empty(), "sans dépendance");
        assert_eq!(
            etape.config,
            serde_json::json!({}),
            "config objet vide : le step n'interprète rien"
        );
        assert!(etape.when.is_none(), "sans condition");

        let refus = feeds_poll_binding(5);
        assert!(
            matches!(refus, Err(TriggersError::InvalidRegistration)),
            "5 s est sous la borne inférieure (10 s) : {refus:?}"
        );
        // Le nom est bien celui que la grammaire d'InternalBinding accepte (patron de
        // ../triggers/config.rs) : la liaison valide passe son propre constructeur.
        assert!(
            InternalBinding::new("feeds-poll", 300, DagSteps(vec![])).is_ok(),
            "le nom « feeds-poll » est dans la grammaire `[a-z0-9-]`"
        );
    }
}
