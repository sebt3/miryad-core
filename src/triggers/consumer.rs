//! Consommateur `triggers` du journal d'événements (`./consumer.sdd`).
//!
//! Pour chaque événement remis par `../events/dispatch.rs` (DSD `miryad-core/triggers`,
//! `FR-1`, `FR-3`, `FR-4`, `DEC-2`, `DEC-3`, `DEC-4`), [`TriggersConsumer`] lance — sous le
//! `subject` du **propriétaire de la liaison**, jamais celui de l'émetteur ni `SYSTEM_SUBJECT` —
//! la définition de workflow de chaque liaison `event` `enabled` qui correspond. Le `run_key`
//! est **dérivé** de (liaison, événement) par `event_run_key` (`./model.sdd`) : un rejeu après
//! crash n'exécute pas un second run (Restate répond `PreviouslyAccepted`, DSD `DEC-2`).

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
use super::model::event_run_key;
use super::model::event_vars;
use crate::events::dispatch::Delivery;
use crate::events::dispatch::EventConsumer;
use crate::events::entity::Model as Event;
use crate::users::user;
use crate::workflow::client::trigger_run_keyed;
use crate::workflow::client::workflow_name_or_none;
use crate::workflow::definition;

/// Message fixe rendu quand la configuration n'est pas posée : la remise sera retentée
/// (`./consumer.sdd`, `Exposes` (1)).
const ERREUR_SANS_CONFIGURATION: &str = "triggers not configured";

/// Message fixe rendu quand au moins un lancement retentable a échoué — jamais le corps d'une
/// réponse Restate ni la charge utile de l'événement (`./consumer.sdd`, `Exposes` (4)).
const ERREUR_LANCEMENT: &str = "trigger run dispatch failed";

/// L'issue du tir d'une liaison : exécuté (lancé ou rejeu), cassé (définitif — journalisé, ne
/// fait pas échouer la remise), ou retentable (Restate injoignable/rejeté, `DbErr`).
enum Tirage {
    Fait,
    Casse,
    Retentable,
}

/// Le consommateur `triggers` du journal (`./consumer.sdd`, `Exposes`) : sans état propre — la
/// configuration et la base viennent de l'appel.
#[derive(Default)]
pub struct TriggersConsumer;

impl TriggersConsumer {
    /// Construit le consommateur ; `name()` est `"triggers"`, à enregistrer dans les
    /// consommateurs de la configuration `../events/config.rs`.
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

#[async_trait]
impl EventConsumer for TriggersConsumer {
    fn name(&self) -> &'static str {
        "triggers"
    }

    /// `Exposes` (1) : sans configuration posée, `Err` à message fixe — la remise sera
    /// retentée. Sinon, [`lancer_pour_evenement`] sous la configuration posée : succès →
    /// [`Delivery::Done`] (`../events/dispatch.sdd`, amendement 2026-11-26), échec retentable →
    /// `Err` à message fixe.
    async fn handle(&self, db: &DatabaseConnection, event: &Event) -> Result<Delivery, String> {
        let Ok(config) = current() else {
            return Err(ERREUR_SANS_CONFIGURATION.to_string());
        };
        lancer_pour_evenement(db, config, event)
            .await
            .map(|()| Delivery::Done)
    }
}

/// Le corps de `handle`, configuration en paramètre (couture interne, même patron que
/// `tick_a_l_abri` de `/src/workflow/periodic.rs`) : `handle` n'est que `current()` suivi de cet
/// appel — les `Scenario` avec configuration posée s'exercent ici, la cellule du processus de
/// test ne pouvant être posée qu'une fois.
///
/// `Exposes` (2)(3)(4) : lire les liaisons `event` `enabled` du type de l'événement, `ORDER BY
/// id`, puis **toutes** les tirer — une liaison en échec ne prive jamais les autres. `Ok(())` si
/// aucune n'a échoué de façon retentable ; sinon `Err` à message fixe. Les échecs **permanents**
/// (`010`, `011`) sont journalisés et ne font pas échouer la remise.
pub(crate) async fn lancer_pour_evenement(
    db: &DatabaseConnection,
    config: &TriggersConfig,
    event: &Event,
) -> Result<(), String> {
    let liaisons = match entity::Entity::find()
        .filter(entity::Column::SourceKind.eq("event"))
        .filter(entity::Column::Enabled.eq(true))
        .filter(entity::Column::EventKind.eq(event.kind.as_str()))
        .order_by(entity::Column::Id, Order::Asc)
        .all(db)
        .await
    {
        Ok(liaisons) => liaisons,
        Err(err) => {
            tracing::error!(event_id = event.id, %err, "trigger bindings query failed");
            return Err(ERREUR_LANCEMENT.to_string());
        }
    };
    let mut retentable = false;
    for liaison in liaisons {
        // Re-filtre défensif, identique au `WHERE` ci-dessus : une ligne rendue hors filtre
        // (base contournée, concurrence entre l'émission et la remise) ne tire pas.
        if liaison.source_kind != "event"
            || !liaison.enabled
            || liaison.event_kind.as_deref() != Some(event.kind.as_str())
        {
            continue;
        }
        if liaison
            .scope_prefix
            .as_deref()
            .is_some_and(|prefixe| !event.scope.starts_with(prefixe))
        {
            continue;
        }
        match tirer_liaison(db, config, &liaison, event).await {
            Tirage::Fait | Tirage::Casse => {}
            Tirage::Retentable => retentable = true,
        }
    }
    if retentable {
        return Err(ERREUR_LANCEMENT.to_string());
    }
    Ok(())
}

/// Le tir d'une liaison (`Exposes` (3)) : sujet du propriétaire (`011` si le compte a disparu),
/// définition **du propriétaire** (`010` si absente ou illisible), variables et clé déterministes,
/// puis `trigger_run_keyed` sous le `subject` du propriétaire — un `already_accepted` est un
/// succès (rejeu). Jamais deux écritures, jamais l'attente d'un run.
async fn tirer_liaison(
    db: &DatabaseConnection,
    config: &TriggersConfig,
    liaison: &entity::Model,
    event: &Event,
) -> Tirage {
    let proprietaire = match user::Entity::find_by_id(liaison.owner_id).one(db).await {
        Ok(Some(utilisateur)) => utilisateur,
        Ok(None) => {
            tracing::error!(
                binding = liaison.id,
                code = TriggersError::UnknownOwner.code(),
                "trigger binding owner has no user account"
            );
            return Tirage::Casse;
        }
        Err(err) => {
            tracing::error!(binding = liaison.id, %err, "trigger binding owner query failed");
            return Tirage::Retentable;
        }
    };
    let definition_lue = match definition::Entity::find()
        .filter(definition::Column::Name.eq(liaison.workflow_name.as_str()))
        .filter(definition::Column::OwnerId.eq(proprietaire.id))
        .one(db)
        .await
    {
        Ok(Some(definition)) => definition,
        Ok(None) => {
            tracing::error!(
                binding = liaison.id,
                code = TriggersError::DefinitionUnavailable.code(),
                "trigger binding workflow definition is unavailable"
            );
            return Tirage::Casse;
        }
        Err(err) => {
            tracing::error!(binding = liaison.id, %err, "trigger binding definition query failed");
            return Tirage::Retentable;
        }
    };
    let vars = event_vars(&liaison.vars, event);
    let cle = event_run_key(liaison.id, event.id);
    if trigger_run_keyed(
        config.workflow(),
        config.http(),
        &definition_lue.steps,
        &vars,
        Some(proprietaire.subject.as_str()),
        &cle,
        // Liaison de données (lot correctif C1, case 17) : le nom de sa définition, filtré par la
        // grammaire ; jamais lu par un step, seulement la portée de l'événement de fin de run.
        workflow_name_or_none(&liaison.workflow_name),
    )
    .await
    .is_err()
    {
        // Jamais le `Display` de l'erreur : `RestateRejected` porte le corps de la réponse,
        // que le `Must` de ./consumer.sdd interdit de journaliser. Code et liaison seulement.
        tracing::error!(
            binding = liaison.id,
            code = TriggersError::RunRejected.code(),
            "trigger run launch failed"
        );
        Tirage::Retentable
    } else {
        // `Ok` : première émission ou rejeu (`already_accepted`) — dans les deux cas, succès.
        Tirage::Fait
    }
}

#[cfg(test)]
mod tests {
    use super::ERREUR_LANCEMENT;
    use super::ERREUR_SANS_CONFIGURATION;
    use super::TriggersConsumer;
    use super::lancer_pour_evenement;
    use crate::events::dispatch::EventConsumer;
    use crate::triggers::config::TriggersConfig;
    use crate::triggers::entity;
    use crate::users::user;
    use crate::workflow::client::WorkflowConfig;
    use crate::workflow::definition;
    use crate::workflow::definition::DagSteps;
    use crate::workflow::definition::StepDefinition;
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
    // `MockDatabase` (backend `Postgres` — `triggers` porte `db`, seul le graphe PostgreSQL
    // compte) à file de jeux de résultats : liaisons d'abord, puis par liaison tirée l'utilisateur
    // et la définition. Le `WHERE` n'étant pas appliqué par le mock, le re-filtre défensif de
    // ./consumer.rs est ce qui trie les lignes — le journal d'énoncés prouve en plus le filtre en
    // SQL. L'ingress Restate est un stub HTTP de purs threads (patron de
    // `crate::workflow::client::tests`) avec file de réponses programmées.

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

    /// Liaison `event` de fixture, `enabled`, sans préfixe de portée.
    fn liaison(id: i32, event_kind: &str, owner_id: i32) -> entity::Model {
        entity::Model {
            id,
            owner_id,
            name: format!("liaison-{id}"),
            enabled: true,
            source_kind: "event".to_string(),
            interval_secs: None,
            event_kind: Some(event_kind.to_string()),
            scope_prefix: None,
            workflow_name: "rapport".to_string(),
            vars: json!({}),
            created_at: instant_fixe(),
            updated_at: instant_fixe(),
        }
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

    fn evenement(id: i64, kind: &str, scope: &str, payload: serde_json::Value) -> crate::events::Event {
        crate::events::Event {
            id,
            kind: kind.to_string(),
            scope: scope.to_string(),
            payload,
            created_at: instant_fixe(),
            dedup_key: None,
        }
    }

    /// Jeu de base : liaison `3` d'`ana` (`s-ana`) sur `rapport` ; événements de type
    /// `feeds.entry.created`.
    fn db_liaison_ana() -> DatabaseConnection {
        MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![vec![liaison(3, "feeds.entry.created", 11)]])
            .append_query_results(vec![vec![utilisateur(11, "s-ana")]])
            .append_query_results(vec![vec![definition_ligne(5, 11)]])
            .into_connection()
    }

    // ── Stub d'ingress ──

    #[derive(Clone, Debug)]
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

    fn previously_accepted() -> ReponseStub {
        ReponseStub {
            statut: 202,
            corps: "{\"invocationId\":\"inv_test123\",\"status\":\"PreviouslyAccepted\"}".to_string(),
        }
    }

    struct StubIngress {
        url: String,
        requetes: Arc<Mutex<Vec<(String, String, serde_json::Value)>>>,
    }

    impl StubIngress {
        /// Démarre un stub répondant `reponses` dans l'ordre, la dernière en boucle ensuite.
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

    /// Lit exactement une requête HTTP (head jusqu'à `\r\n\r\n`, corps selon `content-length`) ;
    /// le corps est parsé comme JSON, vide rendu `Null`. Patron de `crate::workflow::client::tests`.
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

    /// Port libre relâché sitôt observé : toute connexion suivante est refusée — l'« ingress
    /// injoignable » des scénarios (patron de `crate::workflow::periodic::tests`).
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

    fn config_vers(url: &str) -> TriggersConfig {
        let acces = WorkflowConfig {
            admin_url: url.to_string(),
            ingress_url: url.to_string(),
            deployment_url: "http://miryad-app.restate-callback.svc.cluster.local:9080".to_string(),
        };
        TriggersConfig::new(acces, reqwest::Client::new())
    }

    // ── Capture des traces (patron de `tests/events_config.rs`) ──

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

    /// Les énoncés effectivement émis, rendus par `Display` (patron de `tests/events_config.rs`).
    fn enonces(db: DatabaseConnection) -> Vec<String> {
        db.into_transaction_log()
            .iter()
            .flat_map(sea_orm::Transaction::statements)
            .map(ToString::to_string)
            .collect()
    }

    // ── Scénarios ──

    /// Scenario « un événement lance le workflow lié sous le subject du propriétaire » : une
    /// requête `POST …/DagInterpreter/trg-e3-42/run/send` part avec le `trigger` `s-ana` et des
    /// `vars` portant `event.id = 42`, et le rendu est `Ok`. Le journal d'énoncés porte la
    /// sélection filtrée triée par `id`.
    #[tokio::test]
    async fn scenario_un_evenement_lance_le_workflow_lie_sous_le_subject_du_proprietaire() {
        let stub = StubIngress::spawn(vec![accepted()]);
        let db = db_liaison_ana();
        let rendu = lancer_pour_evenement(
            &db,
            &config_vers(&stub.url),
            &evenement(42, "feeds.entry.created", "feed/1", json!({"title": "n"})),
        )
        .await;
        assert_eq!(rendu, Ok(()), "le tir sous le subject du propriétaire réussit");
        let requetes = stub.requetes();
        assert_eq!(requetes.len(), 1, "une seule requête : {requetes:?}");
        let Some((methode, uri, corps)) = requetes.first() else {
            panic!("une requête est attendue");
        };
        assert_eq!(methode, "POST", "{methode}");
        assert_eq!(uri, "/DagInterpreter/trg-e3-42/run/send", "{uri}");
        assert_eq!(
            corps.get("trigger"),
            Some(&json!("s-ana")),
            "le trigger est le subject du propriétaire : {corps}"
        );
        assert_eq!(
            corps.pointer("/vars/event/id"),
            Some(&json!(42)),
            "les vars portent event.id = 42 : {corps}"
        );
        let enonces = enonces(db);
        let selection = match enonces.first() {
            Some(enonce) => enonce.clone(),
            None => panic!("la sélection des liaisons est émise : {enonces:?}"),
        };
        assert!(
            selection.contains("source_kind")
                && selection.contains("enabled")
                && selection.contains("event_kind")
                && selection.contains("ORDER BY"),
            "la sélection filtre le type, l'activation et le type d'événement, triée par id : {selection}"
        );
    }

    /// Scenario « un rejeu ne lance pas un second run » : `Accepted` puis
    /// `PreviouslyAccepted` — les deux appels rendent `Ok` et **la même clé** est envoyée : la
    /// détermination de la clé (`./model.sdd`) est la seule protection, l'`invocationId` est
    /// celui retrouvé par Restate (`DEC-2`).
    #[tokio::test]
    async fn scenario_un_rejeu_ne_lance_pas_un_second_run() {
        let stub = StubIngress::spawn(vec![accepted(), previously_accepted()]);
        let config = config_vers(&stub.url);
        let evenement = evenement(42, "feeds.entry.created", "feed/1", json!({"title": "n"}));
        lancer_pour_evenement(&db_liaison_ana(), &config, &evenement)
            .await
            .expect("la première émission réussit");
        lancer_pour_evenement(&db_liaison_ana(), &config, &evenement)
            .await
            .expect("un PreviouslyAccepted est un succès : le rejeu ne relance rien");
        let uris: Vec<String> = stub.requetes().into_iter().map(|(_, uri, _)| uri).collect();
        assert_eq!(uris.len(), 2, "deux requêtes envoyées : {uris:?}");
        assert_eq!(
            uris[0], uris[1],
            "la même clé a été envoyée aux deux appels : {uris:?}"
        );
        assert!(
            uris.first().is_some_and(|uri| uri.contains("trg-e3-42")),
            "la clé est celle de (liaison 3, événement 42) : {uris:?}"
        );
    }

    /// Scenario « seules les liaisons correspondantes tirent » : type d'événement différent,
    /// liaison désactivée, préfixe de portée non préfixe de la portée de l'événement, et une qui
    /// correspond — **une seule requête** part, et elle porte la clé de la correspondante.
    #[tokio::test]
    async fn scenario_seules_les_liaisons_correspondantes_tirent() {
        let stub = StubIngress::spawn(vec![accepted()]);
        let mut hors_portee = liaison(3, "feeds.entry.created", 11);
        hors_portee.scope_prefix = Some("nope/".to_string());
        let mut inactive = liaison(2, "feeds.entry.created", 11);
        inactive.enabled = false;
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![vec![
                liaison(1, "workflow.run.completed", 11),
                inactive,
                hors_portee,
                liaison(4, "feeds.entry.created", 11),
            ]])
            .append_query_results(vec![vec![utilisateur(11, "s-ana")]])
            .append_query_results(vec![vec![definition_ligne(5, 11)]])
            .into_connection();
        lancer_pour_evenement(
            &db,
            &config_vers(&stub.url),
            &evenement(42, "feeds.entry.created", "feed/1", json!({})),
        )
        .await
        .expect("la liaison correspondante tire malgré les trois autres");
        let uris: Vec<String> = stub.requetes().into_iter().map(|(_, uri, _)| uri).collect();
        assert_eq!(uris.len(), 1, "une seule requête part : {uris:?}");
        assert!(
            uris.first().is_some_and(|uri| uri.contains("trg-e4-42")),
            "seule la liaison 4 correspond : {uris:?}"
        );
    }

    /// Scenario « une liaison cassée ne bloque pas les autres » : la première vise une
    /// définition disparue (`010` journalisé), la seconde est lancée, et le rendu est `Ok` —
    /// l'échec permanent ne fait pas échouer la remise.
    #[tokio::test]
    async fn scenario_une_liaison_cassee_ne_bloque_pas_les_autres() {
        let stub = StubIngress::spawn(vec![accepted()]);
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![vec![
                liaison(1, "feeds.entry.created", 11),
                liaison(2, "feeds.entry.created", 11),
            ]])
            .append_query_results(vec![vec![utilisateur(11, "s-ana")]])
            .append_query_results(vec![Vec::<definition::Model>::new()])
            .append_query_results(vec![vec![utilisateur(11, "s-ana")]])
            .append_query_results(vec![vec![definition_ligne(5, 11)]])
            .into_connection();
        let (_garde, traces) = capturer_traces();
        lancer_pour_evenement(
            &db,
            &config_vers(&stub.url),
            &evenement(42, "feeds.entry.created", "feed/1", json!({})),
        )
        .await
        .expect("une liaison cassée ne fait pas échouer la remise");
        let uris: Vec<String> = stub.requetes().into_iter().map(|(_, uri, _)| uri).collect();
        assert_eq!(uris.len(), 1, "une seule liaison est lancée : {uris:?}");
        assert!(
            uris.first().is_some_and(|uri| uri.contains("trg-e2-42")),
            "la seconde liaison est lancée : {uris:?}"
        );
        assert!(
            traces
                .lignes()
                .iter()
                .any(|(niveau, ligne)| *niveau == tracing::Level::ERROR
                    && ligne.contains("MRD-TRIGGERS-010")
                    && ligne.contains("binding=1")),
            "la liaison 1 est journalisée en 010 : {:?}",
            traces.lignes()
        );
    }

    /// Scenario « Restate injoignable fait réessayer la remise » : l'ingress est un port refusé —
    /// le rendu est l'`Err` à message fixe, nu, sans rien d'une réponse Restate.
    #[tokio::test]
    async fn scenario_restate_injoignable_fait_reessayer_la_remise() {
        let db = db_liaison_ana();
        let rendu = lancer_pour_evenement(
            &db,
            &config_vers(&port_firme()),
            &evenement(42, "feeds.entry.created", "feed/1", json!({})),
        )
        .await;
        assert_eq!(
            rendu.err().as_deref(),
            Some(ERREUR_LANCEMENT),
            "l'échec de lancement rend le message fixe pour que le dispatcher retente"
        );
    }

    /// Scenario « la charge utile ne fuit pas » : un événement dont la charge utile et le corps
    /// de la réponse Restate portent des marques — ni le journal ni l'erreur rendue ne les
    /// contiennent.
    #[tokio::test]
    async fn scenario_la_charge_utile_ne_fuit_pas() {
        let stub = StubIngress::spawn(vec![ReponseStub {
            statut: 500,
            corps: "{\"detail\":\"corps-restate\"}".to_string(),
        }]);
        let db = db_liaison_ana();
        let (_garde, traces) = capturer_traces();
        let rendu = lancer_pour_evenement(
            &db,
            &config_vers(&stub.url),
            &evenement(42, "feeds.entry.created", "feed/1", json!({"token": "secret"})),
        )
        .await;
        assert_eq!(
            rendu.err().as_deref(),
            Some(ERREUR_LANCEMENT),
            "message fixe rendu"
        );
        for (_, ligne) in traces.lignes() {
            assert!(
                !ligne.contains("secret") && !ligne.contains("corps-restate"),
                "aucune trace ne porte la charge utile ni le corps Restate : {ligne}"
            );
        }
    }

    /// Scenario « un propriétaire sans compte est une liaison cassée » : plus de ligne
    /// `miryad_users` — `011` est journalisé, aucun run n'est lancé et le rendu est `Ok`.
    #[tokio::test]
    async fn scenario_un_proprietaire_sans_compte_est_une_liaison_cassee() {
        let stub = StubIngress::spawn(vec![accepted()]);
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results(vec![vec![liaison(3, "feeds.entry.created", 11)]])
            .append_query_results(vec![Vec::<user::Model>::new()])
            .into_connection();
        let (_garde, traces) = capturer_traces();
        lancer_pour_evenement(
            &db,
            &config_vers(&stub.url),
            &evenement(42, "feeds.entry.created", "feed/1", json!({})),
        )
        .await
        .expect("une liaison sans compte est un échec permanent, pas une remise en échec");
        assert!(stub.requetes().is_empty(), "aucun run n'est lancé");
        assert!(
            traces
                .lignes()
                .iter()
                .any(|(niveau, ligne)| *niveau == tracing::Level::ERROR
                    && ligne.contains("MRD-TRIGGERS-011")),
            "le compte disparu est journalisé en 011 : {:?}",
            traces.lignes()
        );
    }

    /// `Exposes` (1) sur la surface publique réelle : sans pose de cellule — ce processus de
    /// test n'en pose jamais — `handle` rend le message fixe « triggers not configured » et le
    /// nom du consommateur est `"triggers"`.
    #[tokio::test]
    async fn handle_sans_configuration_rend_le_message_fixe() {
        let consommateur = TriggersConsumer::new();
        assert_eq!(
            consommateur.name(),
            "triggers",
            "le nom de remise est \"triggers\""
        );
        let db = db_liaison_ana();
        let rendu = consommateur
            .handle(&db, &evenement(42, "feeds.entry.created", "feed/1", json!({})))
            .await;
        assert_eq!(
            rendu.err().as_deref(),
            Some(ERREUR_SANS_CONFIGURATION),
            "la cellule vierge de ce processus rend le message fixe de la spec"
        );
    }
}
