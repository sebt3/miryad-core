//! Tâche périodique des liaisons horaires (`./schedule.sdd`).
//!
//! [`TriggersJob`] est une `PeriodicJob` de l'horloge `/src/workflow/periodic.rs` (DSD
//! `miryad-core/triggers`, `FR-1`, `FR-2`, `FR-3`, `DEC-1`, `DEC-3`, `OI-1`), préfixe
//! `"triggers"`, à trois formes de clé : `triggers:sync` (la chaîne de synchronisation qui
//! **démarre** idempotemment chaque chaîne, DSD `DEC-6`/`OI-1`), `triggers:internal-{nom}`
//! (liaison interne, `./config.rs`) et `triggers:{id}` (liaison de données `schedule`). Le
//! `run_key` est **dérivé du créneau** (`slot_of`, `./model.rs`) : un seul run par créneau et
//! par liaison, jamais de rafale de rattrapage (`OI-4`).

use std::time::Duration;

use async_trait::async_trait;
use sea_orm::ColumnTrait;
use sea_orm::DatabaseConnection;
use sea_orm::EntityTrait;
use sea_orm::Order;
use sea_orm::QueryFilter;
use sea_orm::QueryOrder;

use super::config::TriggersConfig;
use super::config::current;
use super::entity;
use super::error::TriggersError;
use super::error::TriggersFailure;
use super::model::internal_run_key;
use super::model::schedule_run_key;
use super::model::schedule_vars;
use super::model::slot_of;
use crate::users::user;
use crate::users::user::SYSTEM_SUBJECT;
use crate::workflow::client::WorkflowConfig;
use crate::workflow::client::trigger_run_keyed;
use crate::workflow::client::workflow_name_or_none;
use crate::workflow::definition;
use crate::workflow::periodic::JobUnavailable;
use crate::workflow::periodic::PeriodicJob;
use crate::workflow::periodic::start_periodic;

/// La clé de la chaîne de synchronisation (`./schedule.sdd`, DSD `DEC-6`).
const CLE_SYNC: &str = "triggers:sync";

/// Préfixe des clés de liaisons internes.
const CLE_INTERNE: &str = "triggers:internal-";

/// Préfixe de toute clé de la tâche.
const CLE_PREFIX: &str = "triggers:";

/// Les trois formes de clé de la tâche, plus la forme inconnue.
enum Forme<'a> {
    Sync,
    Interne(&'a str),
    Donnees(i32),
    Autre,
}

/// Classe une clé : `triggers:sync`, puis `triggers:internal-{nom}` (nom non vide), puis
/// `triggers:{id}` entier ; toute autre forme est `Autre` (`Exposes`).
fn forme_cle(cle: &str) -> Forme<'_> {
    if cle == CLE_SYNC {
        return Forme::Sync;
    }
    if let Some(nom) = cle.strip_prefix(CLE_INTERNE) {
        return if nom.is_empty() {
            Forme::Autre
        } else {
            Forme::Interne(nom)
        };
    }
    if let Some(reste) = cle.strip_prefix(CLE_PREFIX)
        && let Ok(id) = reste.parse::<i32>()
    {
        return Forme::Donnees(id);
    }
    Forme::Autre
}

/// L'instant courant en millisecondes UTC — lu par le tick, hors du contexte Restate de
/// `/src/workflow/periodic.rs` (le tick est extérieur à `ctx.run`, comme le purge d'`events`).
fn maintenant_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// La tâche `triggers` de l'horloge (`./schedule.sdd`, `Exposes`).
pub struct TriggersJob {
    db: DatabaseConnection,
}

impl TriggersJob {
    /// Attache la base des liaisons à la tâche ; l'hôte l'enregistre dans les `PeriodicJobs` de
    /// son endpoint Restate.
    #[must_use]
    pub fn new(db: DatabaseConnection) -> Self {
        Self { db }
    }
}

#[async_trait]
impl PeriodicJob for TriggersJob {
    fn prefix(&self) -> &'static str {
        "triggers"
    }

    async fn interval(&self, key: &str) -> Result<Option<Duration>, JobUnavailable> {
        Ok(interval_avec(current().ok(), &self.db, key).await)
    }

    async fn tick(&self, key: &str, _due_ms: i64) -> Result<(), JobUnavailable> {
        tick_avec(current().ok(), &self.db, key).await;
        Ok(())
    }
}

/// Le corps d'`interval`, configuration en paramètre (couture interne, même patron que
/// `lancer_pour_evenement` de ./consumer.rs) : `sync` → la période posée ; `internal-{nom}` →
/// l'intervalle de la liaison interne si elle existe ; `{id}` → la ligne `schedule` `enabled`,
/// sinon `None` — la chaîne s'arrête (liaison supprimée ou désactivée). Les branches sans forme
/// reconnue ne consultent jamais la base.
pub(crate) async fn interval_avec(
    config: Option<&TriggersConfig>,
    db: &DatabaseConnection,
    key: &str,
) -> Option<Duration> {
    match forme_cle(key) {
        Forme::Sync => config.map(|c| Duration::from_secs(c.sync_interval_secs())),
        Forme::Interne(nom) => config
            .and_then(|c| c.internal_named(nom))
            .and_then(|b| u64::try_from(b.interval_secs()).ok())
            .map(Duration::from_secs),
        Forme::Donnees(id) => match entity::Entity::find_by_id(id).one(db).await {
            Ok(Some(liaison)) if est_liaison_horaire_active(&liaison) => liaison
                .interval_secs
                .and_then(|secs| u64::try_from(secs).ok())
                .map(Duration::from_secs),
            Ok(_) => None,
            Err(err) => {
                tracing::error!(key, %err, "triggers interval query failed");
                None
            }
        },
        Forme::Autre => None,
    }
}

/// Le corps de `tick`, configuration en paramètre (couture interne) : sans configuration,
/// journalise `004` et rend — un tick ne rompt jamais la chaîne (`Must`). Sinon, dispatch par
/// forme de clé.
pub(crate) async fn tick_avec(config: Option<&TriggersConfig>, db: &DatabaseConnection, key: &str) {
    let Some(config) = config else {
        tracing::error!(
            key,
            code = TriggersError::NotConfigured.code(),
            "triggers periodic tick without configuration"
        );
        return;
    };
    match forme_cle(key) {
        Forme::Sync => match sync_chains_avec(config, db).await {
            Ok(count) => tracing::debug!(key, chains = count, "triggers sync cycle"),
            Err(err) => tracing::error!(key, %err, "triggers sync cycle failed"),
        },
        Forme::Interne(nom) => tick_interne(config, key, nom).await,
        Forme::Donnees(id) => tick_donnees(config, db, key, id).await,
        Forme::Autre => {}
    }
}

/// Le tir d'une liaison interne : toujours sous `SYSTEM_SUBJECT`, clé `internal_run_key(nom,
/// créneau)` — deux ticks du même créneau rendent `PreviouslyAccepted`, jamais un second run.
async fn tick_interne(config: &TriggersConfig, key: &str, nom: &str) {
    let Some(liaison) = config.internal_named(nom) else {
        tracing::warn!(key, "triggers internal binding no longer declared");
        return;
    };
    let creneau = slot_of(maintenant_ms(), liaison.interval_secs());
    let cle = internal_run_key(nom, creneau);
    if trigger_run_keyed(
        config.workflow(),
        config.http(),
        liaison.dag(),
        liaison.vars(),
        Some(SYSTEM_SUBJECT),
        &cle,
        // Liaison interne (lot correctif C1, case 17) : aucune définition nommée en base, `None` —
        // portée `-` de l'événement de fin de run.
        None,
    )
    .await
    .is_err()
    {
        // Jamais le `Display` de l'erreur : `RestateRejected` porte le corps de la réponse
        // (`Must` de ./schedule.sdd). Clé et code seulement.
        tracing::error!(
            key,
            code = TriggersError::RunRejected.code(),
            "triggers internal tick launch failed"
        );
    }
}

/// Le tir d'une liaison de données : relire la ligne (une liaison désactivée ou supprimée
/// entre-temps ne tire pas), le `subject` du propriétaire (`011` sinon), la définition **du
/// propriétaire** (`010` sinon), puis lancer sous ce `subject` avec `schedule_run_key(id,
/// créneau)` et `schedule_vars`.
async fn tick_donnees(config: &TriggersConfig, db: &DatabaseConnection, key: &str, id: i32) {
    let Ok(Some(liaison)) = entity::Entity::find_by_id(id).one(db).await else {
        return; // ligne absente ou erreur de base : rien à tirer, la chaîne est reprise par sync.
    };
    if !est_liaison_horaire_active(&liaison) {
        return;
    }
    let proprietaire = match user::Entity::find_by_id(liaison.owner_id).one(db).await {
        Ok(Some(utilisateur)) => utilisateur,
        Ok(None) => {
            tracing::error!(
                key,
                code = TriggersError::UnknownOwner.code(),
                "triggers binding owner has no user account"
            );
            return;
        }
        Err(err) => {
            tracing::error!(key, %err, "triggers tick owner query failed");
            return;
        }
    };
    let lecture = definition::Entity::find()
        .filter(definition::Column::Name.eq(liaison.workflow_name.as_str()))
        .filter(definition::Column::OwnerId.eq(proprietaire.id))
        .one(db)
        .await;
    let definition_lue = match lecture {
        Ok(Some(definition)) => definition,
        Ok(None) => {
            tracing::error!(
                key,
                code = TriggersError::DefinitionUnavailable.code(),
                "triggers binding workflow definition is unavailable"
            );
            return;
        }
        Err(err) => {
            tracing::error!(key, %err, "triggers binding definition query failed");
            return;
        }
    };
    let creneau = slot_of(maintenant_ms(), liaison.interval_secs.unwrap_or(0));
    let cle = schedule_run_key(id, creneau);
    let vars = schedule_vars(&liaison.vars, id, creneau);
    if trigger_run_keyed(
        config.workflow(),
        config.http(),
        &definition_lue.steps,
        &vars,
        Some(proprietaire.subject.as_str()),
        &cle,
        // Tir de données (lot correctif C1, case 17) : le nom de la définition du propriétaire,
        // filtré par la grammaire ; jamais lu par un step, seulement la portée de l'événement de
        // fin de run.
        workflow_name_or_none(&liaison.workflow_name),
    )
    .await
    .is_err()
    {
        tracing::error!(
            key,
            code = TriggersError::RunRejected.code(),
            "triggers schedule tick launch failed"
        );
    }
}

/// Démarre de façon idempotente la chaîne de chaque liaison interne et de chaque liaison de
/// données `schedule` `enabled` (`Exposes`, DSD `DEC-6`/`OI-1`) : un échec de démarrage est
/// journalisé et **n'interrompt pas** les autres ; seul un `DbErr` de la sélection remonte.
/// Rend le nombre de chaînes démarrées (ou confirmées).
///
/// # Errors
///
/// [`TriggersFailure::Db`] : un `DbErr` nu de la sélection des liaisons horaires. Les échecs de
/// démarrage individuels ne remontent pas — ils sont journalisés (`Raises` de ./schedule.sdd).
pub async fn sync_chains(db: &DatabaseConnection) -> Result<u32, TriggersFailure> {
    let Ok(config) = current() else {
        tracing::error!(
            code = TriggersError::NotConfigured.code(),
            "triggers sync without configuration"
        );
        return Ok(0);
    };
    sync_chains_avec(config, db).await
}

/// Le corps de [`sync_chains`], configuration en paramètre (couture interne).
pub(crate) async fn sync_chains_avec(
    config: &TriggersConfig,
    db: &DatabaseConnection,
) -> Result<u32, TriggersFailure> {
    let mut chainees: u32 = 0;
    for liaison in config.internal() {
        let cle = format!("{}{}", CLE_INTERNE, liaison.name());
        if start_periode(config, &cle).await.is_ok() {
            chainees = chainees.saturating_add(1);
        }
    }
    let liaisons = entity::Entity::find()
        .filter(entity::Column::SourceKind.eq("schedule"))
        .filter(entity::Column::Enabled.eq(true))
        .order_by(entity::Column::Id, Order::Asc)
        .all(db)
        .await?;
    for liaison in liaisons {
        // Re-filtre défensif, identique au `WHERE` : une ligne `event` ou désactivée rendue hors
        // filtre ne démarre aucune chaîne — `Must not` « démarrer une chaîne pour une liaison
        // event ».
        if !est_liaison_horaire_active(&liaison) {
            continue;
        }
        let cle = format!("{}{}", CLE_PREFIX, liaison.id);
        if start_periode(config, &cle).await.is_ok() {
            chainees = chainees.saturating_add(1);
        }
    }
    Ok(chainees)
}

/// Un `start_periodic` avec la trace d'échec du `Must` : la clé et le code `009`, jamais le
/// corps de la réponse ni une URL.
async fn start_periode(config: &TriggersConfig, cle: &str) -> Result<(), ()> {
    let rendu = start_periodic(config.workflow(), config.http(), cle).await;
    if rendu.is_err() {
        tracing::error!(
            cle,
            code = TriggersError::RunRejected.code(),
            "triggers chain start failed"
        );
    }
    rendu.map_err(|_| ())
}

/// La ligne est-elle une liaison horaire active : source `schedule`, `enabled`, intervalle
/// positif (`Exposes`).
fn est_liaison_horaire_active(liaison: &entity::Model) -> bool {
    liaison.source_kind == "schedule" && liaison.enabled && liaison.interval_secs.is_some_and(|secs| secs > 0)
}

/// Arme la chaîne de synchronisation (`Exposes`) : `start_periodic` sur `triggers:sync`,
/// idempotent, à appeler au démarrage de chaque réplique — la synchronisation démarre le reste.
///
/// # Errors
///
/// Les codes de `start_periodic` (`/src/workflow/periodic.sdd`) : `MRD-WORKFLOW-001` (ingress
/// injoignable), `MRD-WORKFLOW-002` (ingress hors `2xx`), `MRD-WORKFLOW-007` (configuration
/// invalide — la clé de cette fonction est par construction valide).
pub async fn start_triggers(
    config: &WorkflowConfig,
    http: &reqwest::Client,
) -> Result<(), crate::workflow::error::WorkflowError> {
    start_periodic(config, http, CLE_SYNC).await
}

#[cfg(test)]
mod tests {
    use super::CLE_SYNC;
    use super::TriggersJob;
    use super::interval_avec;
    use super::start_triggers;
    use super::sync_chains;
    use super::sync_chains_avec;
    use super::tick_avec;
    use crate::triggers::config::InternalBinding;
    use crate::triggers::config::TriggersConfig;
    use crate::triggers::entity;
    use crate::users::user;
    use crate::users::user::SYSTEM_SUBJECT;
    use crate::workflow::client::WorkflowConfig;
    use crate::workflow::definition;
    use crate::workflow::definition::DagSteps;
    use crate::workflow::definition::StepDefinition;
    use crate::workflow::periodic::PeriodicJob as _;
    use sea_orm::DatabaseConnection;
    use sea_orm::DbBackend;
    use sea_orm::MockDatabase;
    use serde_json::json;
    use std::collections::VecDeque;
    use std::io::Read as _;
    use std::io::Write as _;
    use std::net::TcpListener;
    use std::net::TcpStream;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::time::Duration;

    // ── Banc ──
    //
    // `MockDatabase` (backend `Postgres`) à file de jeux de résultats + stub d'ingress HTTP de
    // purs threads avec file de réponses programmées (patrons de ./consumer.rs et de
    // `crate::workflow::client::tests`). Les branches chaîne réelle (banc Restate) vivent dans
    // `/tests/workflow_periodic.rs`, rattaché à `/src/workflow/periodic.sdd`.

    fn instant_fixe() -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::from_timestamp(1_763_942_400, 0).expect("instant de fixture valide")
    }

    fn dag_fixture() -> DagSteps {
        DagSteps(vec![StepDefinition {
            id: "wake".to_string(),
            depends_on: vec![],
            kind: "rhai".to_string(),
            config: json!({ "script": "1 + 1" }),
            when: None,
            run_if_skipped: false,
            exports: std::collections::BTreeMap::new(),
        }])
    }

    fn utilisateur(id: i32, subject: &str) -> user::Model {
        user::Model {
            id,
            subject: subject.to_string(),
            email: None,
            display_name: None,
            created_at: instant_fixe(),
        }
    }

    fn definition_ligne(id: i32, owner_id: i32) -> definition::Model {
        definition::Model {
            id,
            name: "rapport".to_string(),
            steps: dag_fixture(),
            owner_id: Some(owner_id),
            created_at: instant_fixe(),
        }
    }

    /// Liaison `schedule` de la base.
    fn liaison_schedule(id: i32, interval_secs: i64) -> entity::Model {
        entity::Model {
            id,
            owner_id: 11,
            name: format!("liaison-{id}"),
            enabled: true,
            source_kind: "schedule".to_string(),
            interval_secs: Some(interval_secs),
            event_kind: None,
            scope_prefix: None,
            workflow_name: "rapport".to_string(),
            vars: json!({}),
            created_at: instant_fixe(),
            updated_at: instant_fixe(),
        }
    }

    /// Liaison `event` — aucune horloge n'est nécessaire, `sync` ne la démarre jamais.
    fn liaison_event(id: i32) -> entity::Model {
        entity::Model {
            source_kind: "event".to_string(),
            interval_secs: None,
            event_kind: Some("feeds.entry.created".to_string()),
            ..liaison_schedule(id, 60)
        }
    }

    fn config_interne(url: &str) -> TriggersConfig {
        let acces = WorkflowConfig {
            admin_url: url.to_string(),
            ingress_url: url.to_string(),
            deployment_url: "http://miryad-app.restate-callback.svc.cluster.local:9080".to_string(),
        };
        TriggersConfig::new(acces, reqwest::Client::new())
            .with_internal(
                InternalBinding::new("feeds-poll", 300, dag_fixture())
                    .expect("la liaison interne de test est valide"),
            )
            .expect("le nom est libre")
    }

    fn config_seche(url: &str) -> TriggersConfig {
        let acces = WorkflowConfig {
            admin_url: url.to_string(),
            ingress_url: url.to_string(),
            deployment_url: "http://miryad-app.restate-callback.svc.cluster.local:9080".to_string(),
        };
        TriggersConfig::new(acces, reqwest::Client::new())
    }

    // ── Stub d'ingress (patron de ./consumer.rs) ──

    #[derive(Clone)]
    struct ReponseStub {
        statut: u16,
        corps: String,
    }

    fn accepted() -> ReponseStub {
        ReponseStub {
            statut: 202,
            corps: "{\"invocationId\":\"inv_test123\",\"status\":\"Accepted\"}".to_string(),
        }
    }

    fn refuse() -> ReponseStub {
        ReponseStub {
            statut: 500,
            corps: "{\"detail\":\"corps-restate\"}".to_string(),
        }
    }

    struct StubIngress {
        url: String,
        requetes: Arc<Mutex<Vec<(String, String, serde_json::Value)>>>,
    }

    impl StubIngress {
        fn spawn(reponses: Vec<ReponseStub>) -> StubIngress {
            let Ok(listener) = TcpListener::bind("127.0.0.1:0") else {
                panic!("impossible de binder un port libre sur 127.0.0.1");
            };
            let Ok(addr) = listener.local_addr() else {
                panic!("adresse locale indisponible");
            };
            let url = format!("http://127.0.0.1:{}", addr.port());
            let requetes = Arc::new(Mutex::new(Vec::new()));
            let journal = Arc::clone(&requetes);
            let file = Arc::new(Mutex::new(VecDeque::from(reponses)));
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    let Ok(mut stream) = stream else { return };
                    let Ok(()) = stream.set_read_timeout(Some(Duration::from_secs(10))) else {
                        continue;
                    };
                    let Some((methode, uri, corps)) = lire_requete(&mut stream) else {
                        continue;
                    };
                    let reponse = {
                        let mut file = file.lock().expect("file du stub");
                        if file.len() > 1 {
                            file.pop_front().expect("file non vide")
                        } else {
                            file.front().cloned().expect("au moins une réponse")
                        }
                    };
                    journal
                        .lock()
                        .expect("journal du stub")
                        .push((methode, uri, corps));
                    let message = format!(
                        "HTTP/1.1 {} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                        reponse.statut,
                        reponse.corps.len(),
                        reponse.corps
                    );
                    if stream.write_all(message.as_bytes()).is_err() {
                        return;
                    }
                    let _ = stream.flush();
                }
            });
            StubIngress { url, requetes }
        }

        fn requetes(&self) -> Vec<(String, String, serde_json::Value)> {
            self.requetes.lock().expect("journal du stub").clone()
        }
    }

    /// Lit exactement une requête HTTP (patron de `crate::workflow::client::tests`).
    fn lire_requete(stream: &mut TcpStream) -> Option<(String, String, serde_json::Value)> {
        let mut buffer: Vec<u8> = Vec::new();
        let mut chunk = [0u8; 1024];
        let head_end = loop {
            if buffer.len() > 1024 * 1024 {
                return None;
            }
            let Ok(read) = stream.read(&mut chunk) else {
                return None;
            };
            if read == 0 {
                return None;
            }
            buffer.extend_from_slice(&chunk[..read]);
            if let Some(position) = buffer.windows(4).position(|fenetre| fenetre == b"\r\n\r\n") {
                break position;
            }
        };
        let head = std::str::from_utf8(&buffer[..head_end]).ok()?;
        let mut lignes = head.split("\r\n");
        let mut ligne_requete = lignes.next()?.split(' ');
        let methode = ligne_requete.next()?.to_string();
        let uri = ligne_requete.next()?.to_string();
        let mut content_length = 0usize;
        for ligne in lignes {
            let Some((nom, valeur)) = ligne.split_once(':') else {
                continue;
            };
            if nom.trim().eq_ignore_ascii_case("content-length") {
                content_length = valeur.trim().parse().ok()?;
            }
        }
        let total = head_end + 4 + content_length;
        while buffer.len() < total {
            let Ok(read) = stream.read(&mut chunk) else {
                return None;
            };
            if read == 0 {
                return None;
            }
            buffer.extend_from_slice(&chunk[..read]);
        }
        let corps: serde_json::Value =
            serde_json::from_slice(buffer.get(head_end + 4..total)?).unwrap_or(serde_json::Value::Null);
        Some((methode, uri, corps))
    }

    /// Port libre relâché sitôt observé : toute connexion suivante est refusée.
    fn port_firme() -> String {
        let Ok(listener) = TcpListener::bind("127.0.0.1:0") else {
            panic!("impossible de binder un port libre sur 127.0.0.1");
        };
        let Ok(addr) = listener.local_addr() else {
            panic!("adresse locale indisponible");
        };
        drop(listener);
        format!("http://127.0.0.1:{}", addr.port())
    }

    fn db_vierge() -> DatabaseConnection {
        MockDatabase::new(DbBackend::Postgres).into_connection()
    }

    // ── Capture des traces (patron de ./consumer.rs) ──

    #[derive(Clone, Default)]
    struct TracesCapturees(Arc<Mutex<Vec<(tracing::Level, String)>>>);

    impl TracesCapturees {
        fn lignes(&self) -> Vec<(tracing::Level, String)> {
            self.0.lock().expect("mutex de test").clone()
        }
    }

    struct CoucheCapture(Arc<Mutex<Vec<(tracing::Level, String)>>>);

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for CoucheCapture {
        fn on_event(&self, event: &tracing::Event<'_>, _ctx: tracing_subscriber::layer::Context<'_, S>) {
            if !event.metadata().target().starts_with("miryad_core") {
                return;
            }
            let mut visiteur = VisiteurMessage::default();
            event.record(&mut visiteur);
            self.0
                .lock()
                .expect("mutex de test")
                .push((*event.metadata().level(), visiteur.finir()));
        }
    }

    #[derive(Default)]
    struct VisiteurMessage {
        rendu: String,
    }

    impl VisiteurMessage {
        fn finir(&self) -> String {
            self.rendu.clone()
        }
    }

    impl tracing::field::Visit for VisiteurMessage {
        fn record_debug(&mut self, field: &tracing::field::Field, valeur: &dyn std::fmt::Debug) {
            use std::fmt::Write as _;

            if !self.rendu.is_empty() {
                self.rendu.push(' ');
            }
            let _ = write!(&mut self.rendu, "{}={valeur:?}", field.name());
        }
    }

    fn capturer_traces() -> (tracing::subscriber::DefaultGuard, TracesCapturees) {
        use tracing_subscriber::layer::SubscriberExt as _;

        let captured = TracesCapturees::default();
        let subscriber =
            tracing_subscriber::registry::Registry::default().with(CoucheCapture(Arc::clone(&captured.0)));
        let garde = tracing::subscriber::set_default(subscriber);
        (garde, captured)
    }

    /// La clé est-elle `prefixe-{slot}` avec le slot attendu (ou le suivant : un test peut
    /// chevaucher la frontière de créneau) ?
    fn cle_sur_le_creneau(cle_extraite: &str, prefixe: &str, interval_secs: i64) -> bool {
        let maintenant = chrono::Utc::now().timestamp_millis();
        let slot = crate::triggers::model::slot_of(maintenant, interval_secs);
        let attendue: Vec<String> = vec![format!("{prefixe}-{slot}"), format!("{prefixe}-{}", slot + 1)];
        attendue.iter().any(|attendue| cle_extraite == attendue)
    }

    // ── Scénarios ──

    /// Scenario « les intervalles suivent le type de clé » : `sync` → 30 s ; `internal-feeds-poll`
    /// → 300 s ; `7` actif → 60 s ; `8` désactivé, `9` absent, `autre` → `None`.
    #[tokio::test]
    async fn scenario_les_intervalles_suivent_le_type_de_cle() {
        let config = config_interne("http://127.0.0.1:1");
        assert_eq!(
            interval_avec(Some(&config), &db_vierge(), "triggers:sync").await,
            Some(Duration::from_secs(30)),
            "sync suit sync_interval_secs"
        );
        assert_eq!(
            interval_avec(Some(&config), &db_vierge(), "triggers:internal-feeds-poll").await,
            Some(Duration::from_secs(300)),
            "internal suit l'intervalle de la liaison déclarée"
        );
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![vec![liaison_schedule(7, 60)]])
            .into_connection();
        assert_eq!(
            interval_avec(Some(&config), &db, "triggers:7").await,
            Some(Duration::from_secs(60)),
            "liaison de données active : son intervalle"
        );
        let mut inactive = liaison_schedule(8, 60);
        inactive.enabled = false;
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![vec![inactive]])
            .into_connection();
        assert_eq!(
            interval_avec(Some(&config), &db, "triggers:8").await,
            None,
            "liaison désactivée : la chaîne s'arrête"
        );
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![Vec::<entity::Model>::new()])
            .into_connection();
        assert_eq!(
            interval_avec(Some(&config), &db, "triggers:9").await,
            None,
            "liaison supprimée : la chaîne s'arrête"
        );
        assert_eq!(
            interval_avec(Some(&config), &db_vierge(), "triggers:autre").await,
            None,
            "forme inconnue : None, et la base n'est pas consultée (file vide)"
        );
    }

    /// Scenario « une liaison interne tire sous le subject système, une clé par créneau » :
    /// deux ticks du même créneau → deux requêtes, **même clé** `trg-i-feeds-poll-{slot}` et
    /// `trigger` `miryad:system` (`SYSTEM_SUBJECT`, DSD `DEC-3`). Aucune base consultée.
    #[tokio::test]
    async fn scenario_une_liaison_interne_tire_sous_le_subject_systeme_une_cle_par_creneau() {
        let stub = StubIngress::spawn(vec![accepted(), accepted()]);
        let config = config_interne(&stub.url);
        tick_avec(Some(&config), &db_vierge(), "triggers:internal-feeds-poll").await;
        tick_avec(Some(&config), &db_vierge(), "triggers:internal-feeds-poll").await;
        let requetes = stub.requetes();
        assert_eq!(requetes.len(), 2, "deux requêtes envoyées");
        let uris: Vec<&str> = requetes.iter().map(|(_, uri, _)| uri.as_str()).collect();
        assert_eq!(
            uris[0], uris[1],
            "deux ticks du même créneau : la même clé : {uris:?}"
        );
        let extraite = uris[0]
            .strip_prefix("/DagInterpreter/trg-i-")
            .and_then(|reste| reste.strip_suffix("/run/send"))
            .unwrap_or(uris[0]);
        assert!(
            extraite.starts_with("feeds-poll-") && cle_sur_le_creneau(extraite, "feeds-poll", 300),
            "la clé est trg-i-feeds-poll-{{slot}} : {}",
            uris[0]
        );
        for (_, _, corps) in &requetes {
            assert_eq!(
                corps.get("trigger"),
                Some(&json!(SYSTEM_SUBJECT)),
                "le trigger est le subject système réservé : {corps}"
            );
        }
    }

    /// Scenario « une liaison de données tire sous le subject du propriétaire » : requête avec
    /// `trg-s7-{slot}`, `trigger` `s-ana`, `vars.schedule.binding = 7`.
    #[tokio::test]
    async fn scenario_une_liaison_de_donnees_tire_sous_le_subject_du_proprietaire() {
        let stub = StubIngress::spawn(vec![accepted()]);
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![vec![liaison_schedule(7, 60)]])
            .append_query_results(vec![vec![utilisateur(11, "s-ana")]])
            .append_query_results(vec![vec![definition_ligne(5, 11)]])
            .into_connection();
        tick_avec(Some(&config_seche(&stub.url)), &db, "triggers:7").await;
        let requetes = stub.requetes();
        assert_eq!(requetes.len(), 1, "une requête envoyée");
        let Some((_, uri, corps)) = requetes.first() else {
            panic!("une requête est attendue");
        };
        let extraite = uri
            .strip_prefix("/DagInterpreter/trg-s")
            .and_then(|reste| reste.strip_suffix("/run/send"))
            .unwrap_or(uri.as_str());
        assert!(
            extraite.starts_with("7-") && cle_sur_le_creneau(extraite, "7", 60),
            "la clé est trg-s7-{{slot}} : {uri}"
        );
        assert_eq!(
            corps.get("trigger"),
            Some(&json!("s-ana")),
            "le trigger est le subject du propriétaire : {corps}"
        );
        assert_eq!(
            corps.pointer("/vars/schedule/binding"),
            Some(&json!(7)),
            "les vars portent schedule.binding = 7 : {corps}"
        );
    }

    /// Scenario « une liaison désactivée ou supprimée entre-temps ne tire pas » : la relance du
    /// tick relit la ligne — désactivée, aucune requête ne part.
    #[tokio::test]
    async fn scenario_une_liaison_desactivee_entre_temps_ne_tire_pas() {
        let stub = StubIngress::spawn(vec![accepted()]);
        let mut inactive = liaison_schedule(7, 60);
        inactive.enabled = false;
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![vec![inactive]])
            .into_connection();
        tick_avec(Some(&config_seche(&stub.url)), &db, "triggers:7").await;
        assert!(stub.requetes().is_empty(), "aucune requête ne part");
    }

    /// Scenario « un échec ne rompt pas la chaîne » : ingress injoignable — le tick rend sans
    /// panique et journalise clé et code `009`, sans corps Restate (il n'y en a pas ; le
    /// `Display` de l'erreur, qui le porterait, n'est pas journalisé).
    #[tokio::test]
    async fn scenario_un_echec_ne_rompt_pas_la_chaine() {
        let config = config_interne(&port_firme());
        let (_garde, traces) = capturer_traces();
        tick_avec(Some(&config), &db_vierge(), "triggers:internal-feeds-poll").await;
        assert!(
            traces
                .lignes()
                .iter()
                .any(|(niveau, ligne)| *niveau == tracing::Level::ERROR
                    && ligne.contains("MRD-TRIGGERS-009")),
            "l'échec est journalisé en 009 : {:?}",
            traces.lignes()
        );
    }

    /// Scenario « la synchronisation démarre chaque chaîne, un échec n'arrête pas les autres » :
    /// deux liaisons de données activées et une interne, l'ingress refuse le premier démarrage —
    /// les trois démarrages sont tentés, le compte rendu est de deux, l'échec est journalisé.
    #[tokio::test]
    async fn scenario_la_synchronisation_demarre_chaque_chaine_un_echec_n_arrete_pas_les_autres() {
        let stub = StubIngress::spawn(vec![refuse(), accepted(), accepted()]);
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![vec![liaison_schedule(7, 60), liaison_schedule(8, 120)]])
            .into_connection();
        let (_garde, traces) = capturer_traces();
        let rendu = sync_chains_avec(&config_interne(&stub.url), &db).await;
        assert_eq!(rendu.ok(), Some(2), "deux chaînes confirmées sur trois tentées");
        let uris: Vec<String> = stub.requetes().into_iter().map(|(_, uri, _)| uri).collect();
        assert_eq!(uris.len(), 3, "les trois démarrages sont tentés : {uris:?}");
        assert!(
            uris.first()
                .is_some_and(|uri| uri.ends_with("/Periodic/triggers:internal-feeds-poll/start/send")),
            "l'interne est tentée en premier : {uris:?}"
        );
        assert!(
            uris.iter()
                .any(|uri| uri.ends_with("/Periodic/triggers:7/start/send"))
                && uris
                    .iter()
                    .any(|uri| uri.ends_with("/Periodic/triggers:8/start/send")),
            "les deux liaisons de données sont démarrées : {uris:?}"
        );
        assert!(
            traces
                .lignes()
                .iter()
                .any(|(niveau, ligne)| *niveau == tracing::Level::ERROR
                    && ligne.contains("MRD-TRIGGERS-009")
                    && ligne.contains("triggers:internal-feeds-poll")),
            "l'échec de démarrage est journalisé, jamais le corps : {:?}",
            traces.lignes()
        );
    }

    /// Scenario « une liaison d'événement n'a pas de chaîne » : `sync` ne démarre rien pour elle.
    #[tokio::test]
    async fn scenario_une_liaison_devenement_na_pas_de_chaine() {
        let stub = StubIngress::spawn(vec![accepted()]);
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![vec![liaison_event(9)]])
            .into_connection();
        let rendu = sync_chains_avec(&config_seche(&stub.url), &db).await;
        assert_eq!(
            rendu.ok(),
            Some(0),
            "aucune chaîne démarrée pour une liaison event"
        );
        assert!(stub.requetes().is_empty(), "aucun démarrage n'est fait pour elle");
    }

    /// `Exposes` « `start_triggers` » : arme `triggers:sync` — `POST /Periodic/triggers:sync/start`.
    #[tokio::test]
    async fn start_triggers_arme_la_chaine_de_synchronisation() {
        let stub = StubIngress::spawn(vec![accepted()]);
        let acces = WorkflowConfig {
            admin_url: stub.url.clone(),
            ingress_url: stub.url.clone(),
            deployment_url: "http://miryad-app.restate-callback.svc.cluster.local:9080".to_string(),
        };
        start_triggers(&acces, &reqwest::Client::new())
            .await
            .expect("le démarrage de la chaîne de synchronisation réussit");
        let uris: Vec<String> = stub.requetes().into_iter().map(|(_, uri, _)| uri).collect();
        assert_eq!(uris, vec![format!("/Periodic/{CLE_SYNC}/start/send")]);
    }

    /// Le câblage des surfaces publiques sur la cellule : ce processus de test ne pose jamais la
    /// cellule — `tick` journalise `004` et rend sans lancer, `interval` rend `None` sur les
    /// formes à config, `sync_chains` rend `Ok(0)` et ne contacte personne.
    #[tokio::test]
    async fn les_surfaces_publiques_ne_posent_rien_sans_configuration() {
        let stub = StubIngress::spawn(vec![accepted()]);
        let tache = TriggersJob::new(db_vierge());
        assert_eq!(tache.prefix(), "triggers");
        assert!(
            tache
                .interval("triggers:sync")
                .await
                .expect("l'interval ne rend jamais Err ici")
                .is_none(),
            "sans config, sync n'a pas d'intervalle"
        );
        tick_avec(None, &db_vierge(), "triggers:internal-feeds-poll").await;
        assert_eq!(
            sync_chains(&db_vierge()).await.ok(),
            Some(0),
            "sync_chains sans configuration journalise 004 et rend Ok(0)"
        );
        assert!(stub.requetes().is_empty(), "rien n'est lancé sans configuration");
    }
}
