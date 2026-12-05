//! Crate d'intégration rattachée à `src/events/dispatch.sdd` : les neuf `Scenario` du
//! dispatcher, prouvés sur `MockDatabase` (journal d'énoncés — la voie du graphe PostgreSQL,
//! `events` implique `db`) et, quand `MIRYAD_TEST_PG_URL` est posée, complétés sur PostgreSQL
//! réel (`FOR UPDATE SKIP LOCKED` et l'évaluation des filtres `EXISTS` n'existent nulle part
//! ailleurs — `Tasks` de la spec).
//!
//! Protocole de la cellule : `dispatch_once` lit la configuration posée de `./config.sdd`, une
//! `OnceLock` par processus, et les scénarios exigent des jeux de consommateurs différents
//! (deux, un seul, un faillible, aucun). Chaque scénario s'exerce donc dans un **processus
//! dédié** : chaque `#[test]` se relance lui-même en fils (patron de
//! `./src/lymaille/secret.rs`, `std::env::current_exe` + variable d'environnement
//! `MIRYAD_EVENTS_DISPATCH_MODE`, filtré sur lui-même), où la cellule est posée une fois avec
//! les consommateurs du scénario. En dehors de la relance, le test parent orchestre : il lance
//! le fils et exige son vert. Le scénario « deux répliques » est le seul sans preuve `MockDatabase`
//! possible (le parallélisme réel de `SKIP LOCKED` exige la base) : il est `#[ignore]`, comme
//! les scénarios PostgreSQL de `./emit.sdd`, et documenté ci-dessous.
//!
//! Un seul runtime par scénario (case W6b, `OI-2` du Domain, arbitrée le 2026-12-05) : le corps
//! de chaque scénario — voie `MockDatabase` comprise — s'exécute **entier** dans un unique runtime
//! tokio (`block` / `block_multi`), dans lequel le pool PostgreSQL du complément est créé ; aucun
//! pool ne traverse deux runtimes. Le helper historique `block()` (un runtime neuf par appel)
//! faisait échouer parfois `scenario_la_purge_respecte_la_retention_et_la_remise_a_tous` sous PostgreSQL
//! (« Tokio context … being shutdown ») : le pool sqlx, créé dans un runtime déjà terminé, était
//! réutilisé depuis les runtimes suivants.
//!
//! Preuves par journal d'énoncés (leçon du cycle, consignée dans la spec) : la remise est
//! conditionnelle — un événement sans ligne de remise pour le consommateur, prouvé par le
//! `NOT EXISTS` dans le `SELECT` — et n'est jamais reprise deux fois : un second cycle ne
//! produit aucune ligne de remise de plus dans le journal.

// Famille panic/unwrap/indexation tolérée dans cette crate de test : en-tête d'exemption
// équivalent à celui de `src/lib.rs`, posé d'après le `Must` de `tooling.sdd` — une crate
// d'intégration n'hérite pas des attributs de la librairie. Groupes `pedantic` et `cargo`
// restent `deny` sous `cfg(test)`.
#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::unreachable,
        clippy::dbg_macro,
        clippy::todo,
        clippy::unimplemented,
        clippy::print_stdout,
        clippy::print_stderr,
        clippy::arithmetic_side_effects,
        clippy::indexing_slicing,
        clippy::unwrap_in_result,
        clippy::panic_in_result_fn
    )
)]
#![cfg(feature = "events")]

use std::collections::BTreeSet;
use std::process::Command;
use std::process::Output;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use miryad_core::events::config::EventKinds;
use miryad_core::events::config::EventLimits;
use miryad_core::events::config::EventsConfig;
use miryad_core::events::config::configure;
use miryad_core::events::delivery;
use miryad_core::events::dispatch::Delivery;
use miryad_core::events::dispatch::DispatchReport;
use miryad_core::events::dispatch::EventConsumer;
use miryad_core::events::dispatch::EventsDispatcher;
use miryad_core::events::dispatch::dispatch_once;
use miryad_core::events::entity;
use miryad_core::events::error::EventsFailure;
use miryad_core::workflow::periodic::PeriodicJob;
use sea_orm::ConnectionTrait;
use sea_orm::DatabaseConnection;
use sea_orm::DbBackend;
use sea_orm::DbErr;
use sea_orm::MockDatabase;
use sea_orm::MockExecResult;
use sea_orm::RuntimeErr;

/// Variable de relance du processus fils (patron `./src/lymaille/secret.rs`).
const MODE: &str = "MIRYAD_EVENTS_DISPATCH_MODE";

/// Variable portant l'URL PostgreSQL de test (jamais affichée — elle porte un mot de passe).
const PG_URL_VAR: &str = "MIRYAD_TEST_PG_URL";

// ——— Consommateur factice ———

/// Comportement d'un consommateur de test : réussite, échec permanent, échec ciblé sur des
/// `id` donnés, échec à la toute première vue d'un `id` (puis réussite au cycle suivant —
/// simulation d'un défaut transitoire).
#[derive(Clone, PartialEq, Eq)]
enum Comportement {
    Reussite,
    EchecPermanent,
    EchecSurIds(Vec<i64>),
    /// Échec sur le tout premier appel de `handle`, réussite ensuite (défaut transitoire du
    /// Scenario « un échec ne bloque pas les autres événements »).
    EchecPremierAppel,
    /// Mixte (scénario PostgreSQL des échéances) : échec **permanent** sur les `echec_toujours`,
    /// report `Deferred` de 2 s à la **première vue** des `report_premiere_vue`, réussite sinon.
    Mixte {
        echec_toujours: Vec<i64>,
        report_premiere_vue: Vec<i64>,
    },
}

/// Consommateur de test : enregistre dans `recus` les `id` dont `handle` a rendu `Ok` ;
/// `tentes` porte les `id` déjà vus (mode `EchecPremiereVue`). `coute`, si posée, est une
/// attente réelle de `handle` (scénario des deux répliques). Le message d'`Err` ne porte que
/// le consommateur et l'`id` — jamais de charge utile.
struct Conso {
    nom: &'static str,
    comportement: Mutex<Comportement>,
    recus: Mutex<Vec<i64>>,
    tentes: Mutex<BTreeSet<i64>>,
    appels: Mutex<usize>,
    coute: Option<Duration>,
}

impl Conso {
    fn nouvelle(nom: &'static str, comportement: Comportement) -> Arc<Self> {
        Arc::new(Self {
            nom,
            comportement: Mutex::new(comportement),
            recus: Mutex::new(Vec::new()),
            tentes: Mutex::new(BTreeSet::new()),
            appels: Mutex::new(0),
            coute: None,
        })
    }

    fn lente(nom: &'static str, coute: Duration) -> Arc<Self> {
        Arc::new(Self {
            nom,
            comportement: Mutex::new(Comportement::Reussite),
            recus: Mutex::new(Vec::new()),
            tentes: Mutex::new(BTreeSet::new()),
            appels: Mutex::new(0),
            coute: Some(coute),
        })
    }

    fn recus(&self) -> Vec<i64> {
        self.recus.lock().expect("test mutex is not poisoned").clone()
    }

    fn appels(&self) -> usize {
        *self.appels.lock().expect("test mutex is not poisoned")
    }
}

#[async_trait]
impl EventConsumer for Conso {
    fn name(&self) -> &'static str {
        self.nom
    }

    async fn handle(&self, _db: &DatabaseConnection, event: &entity::Model) -> Result<Delivery, String> {
        // Lot 3, case C6 : le compteur d'appels doit être incrémenté — la relance du
        // consommateur par la case 14 l'avait oublié, et le scénario « échéances PG », jamais
        // joué sous PostgreSQL avant le banc, échouait sur `appels` désynchronisé (0 au lieu
        // de 3). C'est bien `handle` qui compte : un appel = une vue de l'événement.
        *self.appels.lock().expect("test mutex is not poisoned") += 1;
        if let Some(duree) = self.coute {
            std::thread::sleep(duree);
        }
        let comportement = self
            .comportement
            .lock()
            .expect("test mutex is not poisoned")
            .clone();
        let etait_vierge = self.tentes.lock().expect("test mutex is not poisoned").is_empty();
        let premiere_vue = self
            .tentes
            .lock()
            .expect("test mutex is not poisoned")
            .insert(event.id);
        if let Comportement::Mixte {
            echec_toujours,
            report_premiere_vue,
        } = &comportement
        {
            if echec_toujours.contains(&event.id) {
                return Err(format!(
                    "consommateur {} rejette l'événement {}",
                    self.nom, event.id
                ));
            }
            if report_premiere_vue.contains(&event.id) && premiere_vue {
                return Ok(Delivery::Deferred {
                    until: chrono::Utc::now()
                        + chrono::TimeDelta::try_seconds(2).expect("2 s tiennent dans un TimeDelta"),
                });
            }
        }
        let echoue = match comportement {
            Comportement::Reussite | Comportement::Mixte { .. } => false,
            Comportement::EchecPermanent => true,
            Comportement::EchecSurIds(ids) => ids.contains(&event.id),
            Comportement::EchecPremierAppel => {
                // Un seul et unique appel échoue : le premier du consommateur.
                etait_vierge
            }
        };
        if echoue {
            return Err(format!(
                "consommateur {} rejette l'événement {}",
                self.nom, event.id
            ));
        }
        self.recus
            .lock()
            .expect("test mutex is not poisoned")
            .push(event.id);
        Ok(Delivery::Done)
    }
}

// ——— Cellule et fixtures ———

/// Les bornes posées par tous les scénarios de cette crate : lot de 10, rétention de 60 s
/// (les événements « anciens » de la purge sont à 3 600 s), tick de 5 s ; essais et remises
/// différées aux valeurs par défaut du DSD `DEC-3`.
fn limites() -> EventLimits {
    EventLimits {
        max_payload_bytes: 1_024,
        batch_size: 10,
        retention_secs: 60,
        tick_secs: 5,
        max_attempts: 48,
        retry_base_secs: 5,
        retry_max_secs: 3_600,
    }
}

/// Pose la cellule du processus fils avec les consommateurs donnés, aux bornes du scénario.
/// Un registre de types vide est légal (`./config.sdd`) : le dispatcher n'émet rien.
fn poser_cellule_avec(consommateurs: Vec<Arc<dyn EventConsumer>>, limites: EventLimits) {
    let mut config = EventsConfig::new(EventKinds::default()).with_limits(limites);
    for consommateur in consommateurs {
        config = config
            .with_consumer(consommateur)
            .expect("les consommateurs de test sont bien nommés");
    }
    configure(config).expect("première pose du processus fils : ne peut pas échouer");
}

/// Pose la cellule du processus fils avec les consommateurs donnés, aux bornes par défaut
/// de cette crate (`limites()`).
fn poser_cellule(consommateurs: Vec<Arc<dyn EventConsumer>>) {
    poser_cellule_avec(consommateurs, limites());
}

/// Un événement de fixture, `created_at` à l'instant courant.
fn ev(id: i64) -> entity::Model {
    ev_au(
        id,
        chrono::Utc::now()
            - chrono::TimeDelta::try_seconds(3_600).expect("3 600 s tiennent dans un TimeDelta"),
    )
}

/// Un événement de fixture horodaté (scénario de la purge : anciens et récents).
fn ev_au(id: i64, created_at: chrono::DateTime<chrono::Utc>) -> entity::Model {
    entity::Model {
        id,
        kind: "feeds.entry.created".to_string(),
        scope: format!("feed/{id}"),
        payload: serde_json::json!({}),
        created_at,
        dedup_key: None,
    }
}

/// La ligne de remise attendue pour (`id`, consommateur) — fixture des `RETURNING` de
/// `MockDatabase` ; le dispatcher n'en lit pas le contenu. Ligne soldée `delivered`
/// (`Exposes` amendé de `./delivery.sdd`, 2026-11-26).
fn liv(id: i64, consommateur: &str) -> delivery::Model {
    delivery::Model {
        event_id: id,
        consumer: consommateur.to_string(),
        state: "delivered".to_string(),
        attempts: 1,
        next_attempt_at: chrono::Utc::now(),
        settled_at: Some(chrono::Utc::now()),
    }
}

/// Ligne de remise `pending` de fixture — jeu de résultats du `SELECT` par clé primaire que
/// la reprise (sélection (2)) émet avant de mettre à jour.
fn liv_pending(id: i64, consommateur: &str, attempts: i32) -> delivery::Model {
    delivery::Model {
        event_id: id,
        consumer: consommateur.to_string(),
        state: "pending".to_string(),
        attempts,
        next_attempt_at: chrono::Utc::now(),
        settled_at: None,
    }
}

/// File vide pour les slots `SELECT` (sélection (2), purge) du journal `MockDatabase`.
fn vide_ev() -> Vec<entity::Model> {
    Vec::new()
}

// Les slots d'`INSERT … RETURNING` portent la ligne réellement insérée (une remise réussie
// `liv`, un échec `liv_pending`) : `MockDatabase` rend `RecordNotFound` sur un `INSERT` dont le
// `RETURNING` ne rend aucune ligne — le contenu n'est lu par personne, mais il doit exister.

// ——— Relance du processus fils ———

fn mode() -> Option<String> {
    std::env::var(MODE).ok()
}

fn relance(mode_valeur: &str, nom_test: &str) -> Output {
    let exe = std::env::current_exe().expect("le binaire de test doit être relançable");
    Command::new(exe)
        .arg(nom_test)
        .env(MODE, mode_valeur)
        .output()
        .expect("relance du binaire de test impossible")
}

fn assert_fils_vert(output: &Output, quoi: &str) {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success() && stdout.contains("test result: ok. 1 passed"),
        "{quoi} : fils en échec, statut {:?}, stdout :\n{stdout}\nstderr :\n{stderr}",
        output.status.code(),
    );
}

/// Exécute le corps dans un runtime courant dédié (fonctions de scénario synchrones, séquence
/// du processus fils). Case W6b : chaque scénario appelle ce helper **une seule fois**, pour son
/// corps entier — le pool PostgreSQL du complément y est créé et n'est jamais traversé par un
/// autre runtime (un pool partagé entre runtimes fait échouer parfois la purge sous PostgreSQL).
fn block<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime de test pour attendre dispatch_once")
        .block_on(future)
}

/// Idem `block`, en multi-thread : le scénario des deux répliques y exécute son corps **entier**
/// (case W6b) — le pool PostgreSQL y est créé dans ce même runtime, puis le `tokio::join!` des
/// deux cycles, les compteurs et la fermeture.
fn block_multi<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("runtime multi-thread pour le scénario des deux répliques")
        .block_on(future)
}

// ——— Journal d'énoncés (preuve « si et seulement si ») ———

/// Les énoncés effectivement émis par une connexion `MockDatabase`, rendus par `Display`
/// (valeurs injectées dans le SQL) — la file ne sélectionnant rien elle-même.
fn statements_du_log(db: DatabaseConnection) -> Vec<String> {
    db.into_transaction_log()
        .iter()
        .flat_map(sea_orm::Transaction::statements)
        .map(ToString::to_string)
        .collect()
}

fn compte_contenant(statements: &[String], motif: &str) -> usize {
    statements.iter().filter(|s| s.contains(motif)).count()
}

// ——— PostgreSQL réel (complément des scénarios, `MIRYAD_TEST_PG_URL`) ———

fn pg_url() -> Option<String> {
    std::env::var(PG_URL_VAR).ok().filter(|v| !v.is_empty())
}

/// Les messages d'échec ne contiennent jamais l'URL (elle porte un mot de passe).
fn scrub_url(texte: &str, url: &str) -> String {
    texte.replace(url, "<url>")
}

/// Schéma neuf portant le miroir DDL nu du `Must « up pose »` de `./migration.sdd`
/// (`m20261124_000002`, cycle non clos — ces scénarios n'éprouvent aucune migration, seulement
/// la remise et la purge) ; rend la connexion sur ce schéma.
///
/// Lot 3, case C6 : le miroir est aligné sur `up` de `./migration.rs` (amendement 2026-11-26) —
/// `events::migration` est `pub(crate)` et la `Migrator` publique de `/src/migration/mod.rs`
/// applique la liste de **tous** les modules, pas celle d'`events` seule : la migration n'est
/// pas atteignable depuis cette crate d'intégration. Colonne et index alignés : `dedup_key`
/// (`varchar(255)` nullable) et son index unique `uq_miryad_events_dedup_key` sur
/// `miryad_events` — sans eux, le `SELECT` de l'entité, qui nomme `dedup_key`, échoue en
/// `column miryad_events.dedup_key does not exist` (constaté au banc 2026-11-29) — et
/// l'index de due `ix_miryad_event_deliveries_due` (`consumer`, `state`, `next_attempt_at`) sur
/// `miryad_event_deliveries`, déjà à six colonnes (`state`/`attempts`/`next_attempt_at`/
/// `settled_at`, clé primaire composite) depuis le même amendement.
async fn pg_schema_neuf(url: &str) -> DatabaseConnection {
    let amorçage = sea_orm::Database::connect(url).await.unwrap_or_else(|err| {
        panic!(
            "connexion PostgreSQL impossible : {}",
            scrub_url(&err.to_string(), url)
        )
    });
    let maintenant = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |duree| duree.as_secs());
    let schema = format!("t_{maintenant:010}_{:08x}", rand::random::<u32>());
    amorçage
        .execute_unprepared(&format!("CREATE SCHEMA \"{schema}\""))
        .await
        .unwrap_or_else(|err| {
            panic!(
                "création du schéma de test impossible : {}",
                scrub_url(&err.to_string(), url)
            )
        });
    amorçage.close().await.expect("fermeture de l'amorçage");
    let mut opts = sea_orm::ConnectOptions::new(url.to_string());
    opts.set_schema_search_path(schema);
    let db = sea_orm::Database::connect(opts).await.unwrap_or_else(|err| {
        panic!(
            "pool sur le schéma de test impossible : {}",
            scrub_url(&err.to_string(), url)
        )
    });
    db.execute_unprepared(
        "CREATE TABLE \"miryad_events\" (\"id\" bigserial NOT NULL, \
             \"kind\" varchar(128) NOT NULL, \"scope\" varchar(255) NOT NULL, \
             \"payload\" json NOT NULL, \"created_at\" timestamp with time zone NOT NULL, \
             \"dedup_key\" varchar(255) NULL, \
             PRIMARY KEY (\"id\"))",
    )
    .await
    .expect("le miroir du DDL de ./migration.sdd se pose (miryad_events)");
    db.execute_unprepared(
        "CREATE INDEX \"ix_miryad_events_created_at\" ON \"miryad_events\" (\"created_at\")",
    )
    .await
    .expect("l'index de created_at se pose");
    db.execute_unprepared(
        "CREATE UNIQUE INDEX \"uq_miryad_events_dedup_key\" ON \"miryad_events\" (\"dedup_key\")",
    )
    .await
    .expect("l'index unique de dedup_key se pose");
    db.execute_unprepared(
        "CREATE TABLE \"miryad_event_deliveries\" (\"event_id\" bigint NOT NULL, \
             \"consumer\" varchar(64) NOT NULL, \
             \"state\" varchar(16) NOT NULL, \
             \"attempts\" integer NOT NULL, \
             \"next_attempt_at\" timestamp with time zone NOT NULL, \
             \"settled_at\" timestamp with time zone NULL, \
             PRIMARY KEY (\"event_id\", \"consumer\"))",
    )
    .await
    .expect("le miroir du DDL de ./migration.sdd se pose (miryad_event_deliveries)");
    db.execute_unprepared(
        "CREATE INDEX \"ix_miryad_event_deliveries_due\" ON \"miryad_event_deliveries\" \
             (\"consumer\", \"state\", \"next_attempt_at\")",
    )
    .await
    .expect("l'index de due des remises se pose");
    db
}

/// Insère `n` événements récents, rend leurs `id` dans l'ordre.
async fn inserer_evenements(db: &DatabaseConnection, n: i64) -> Vec<i64> {
    let mut ids = Vec::new();
    for i in 1..=n {
        db.execute_unprepared(&format!(
            "INSERT INTO \"miryad_events\" (\"kind\", \"scope\", \"payload\", \"created_at\") \
                 VALUES ('feeds.entry.created', 'feed/{i}', '{{}}', now())"
        ))
        .await
        .expect("l'insertion d'événement de fixture réussit");
    }
    let lignes = db
        .query_all_raw(sea_orm::Statement::from_string(
            db.get_database_backend(),
            "SELECT \"id\" FROM \"miryad_events\" ORDER BY \"id\"".to_string(),
        ))
        .await
        .expect("la lecture des identifiants réussit");
    for ligne in &lignes {
        ids.push(ligne.try_get::<i64>("", "id").expect("id est un entier"));
    }
    ids
}

/// Insère un événement horodaté `secondes` dans le passé, rend son `id`.
async fn inserer_evenement_ancien(db: &DatabaseConnection, secondes: i64) -> i64 {
    db.execute_unprepared(&format!(
        "INSERT INTO \"miryad_events\" (\"kind\", \"scope\", \"payload\", \"created_at\") \
             VALUES ('feeds.entry.created', 'feed/ancien', '{{}}', \
             now() - interval '{secondes} seconds') RETURNING \"id\""
    ))
    .await
    .expect("l'insertion de l'événement ancien réussit");
    let lignes = db
        .query_all_raw(sea_orm::Statement::from_string(
            db.get_database_backend(),
            "SELECT \"id\" FROM \"miryad_events\" ORDER BY \"id\" DESC LIMIT 1".to_string(),
        ))
        .await
        .expect("la lecture de l'identifiant réussit");
    match lignes.first() {
        Some(ligne) => ligne.try_get::<i64>("", "id").expect("id est un entier"),
        None => panic!("l'événement inséré est présent"),
    }
}

/// Insère une ligne de remise `delivered` de fixture (PG).
async fn inserer_remise(db: &DatabaseConnection, id: i64, consommateur: &str) {
    inserer_remise_etat(db, id, consommateur, "delivered").await;
}

/// Insère une ligne de remise de fixture à l'état donné, `settled_at` posé si soldée (PG).
async fn inserer_remise_etat(db: &DatabaseConnection, id: i64, consommateur: &str, etat: &str) {
    let solde = matches!(etat, "delivered" | "abandoned");
    let settled = if solde { "now()" } else { "NULL" };
    let attempts = if etat == "abandoned" { "2" } else { "1" };
    db.execute_unprepared(&format!(
        "INSERT INTO \"miryad_event_deliveries\" \
             (\"event_id\", \"consumer\", \"state\", \"attempts\", \"next_attempt_at\", \"settled_at\") \
             VALUES ({id}, '{consommateur}', '{etat}', {attempts}, now(), {settled})"
    ))
    .await
    .expect("l'insertion de la ligne de remise de fixture réussit");
}

async fn compter_remises(db: &DatabaseConnection, consommateur: &str) -> i64 {
    let lignes = db
        .query_all_raw(sea_orm::Statement::from_string(
            db.get_database_backend(),
            format!(
                "SELECT COUNT(*) AS n FROM \"miryad_event_deliveries\" WHERE \"consumer\" = '{consommateur}'"
            ),
        ))
        .await
        .expect("le comptage des remises réussit");
    match lignes.first() {
        Some(ligne) => ligne.try_get::<i64>("", "n").expect("COUNT rend un entier"),
        None => panic!("COUNT rend exactement une ligne"),
    }
}

/// L'état et le nombre d'essais de la ligne (`id`, `consommateur`) (PG).
async fn ligne_de(db: &DatabaseConnection, id: i64, consommateur: &str) -> (String, i32) {
    let lignes = db
        .query_all_raw(sea_orm::Statement::from_string(
            db.get_database_backend(),
            format!(
                "SELECT \"state\", \"attempts\" FROM \"miryad_event_deliveries\" \
                     WHERE \"event_id\" = {id} AND \"consumer\" = '{consommateur}'"
            ),
        ))
        .await
        .expect("la lecture de la ligne de remise réussit");
    match lignes.first() {
        Some(ligne) => (
            ligne
                .try_get::<String>("", "state")
                .expect("state est une chaîne"),
            ligne
                .try_get::<i32>("", "attempts")
                .expect("attempts est un entier"),
        ),
        None => panic!("la ligne de remise demandée est présente"),
    }
}

/// Comptage des lignes d'un consommateur par état (PG).
async fn compter_remises_etat(db: &DatabaseConnection, consommateur: &str, etat: &str) -> i64 {
    let lignes = db
        .query_all_raw(sea_orm::Statement::from_string(
            db.get_database_backend(),
            format!(
                "SELECT COUNT(*) AS n FROM \"miryad_event_deliveries\" \
                     WHERE \"consumer\" = '{consommateur}' AND \"state\" = '{etat}'"
            ),
        ))
        .await
        .expect("le comptage des remises par état réussit");
    match lignes.first() {
        Some(ligne) => ligne.try_get::<i64>("", "n").expect("COUNT rend un entier"),
        None => panic!("COUNT rend exactement une ligne"),
    }
}

async fn compter_evenements(db: &DatabaseConnection) -> i64 {
    let lignes = db
        .query_all_raw(sea_orm::Statement::from_string(
            db.get_database_backend(),
            "SELECT COUNT(*) AS n FROM \"miryad_events\"".to_string(),
        ))
        .await
        .expect("le comptage des événements réussit");
    match lignes.first() {
        Some(ligne) => ligne.try_get::<i64>("", "n").expect("COUNT rend un entier"),
        None => panic!("COUNT rend exactement une ligne"),
    }
}

/// Nombre de lignes de remise attachées à un événement donné (PG).
async fn compter_remises_dun(db: &DatabaseConnection, id: i64) -> i64 {
    let lignes = db
        .query_all_raw(sea_orm::Statement::from_string(
            db.get_database_backend(),
            format!("SELECT COUNT(*) AS n FROM \"miryad_event_deliveries\" WHERE \"event_id\" = {id}"),
        ))
        .await
        .expect("le comptage des remises d'un événement réussit");
    match lignes.first() {
        Some(ligne) => ligne.try_get::<i64>("", "n").expect("COUNT rend un entier"),
        None => panic!("COUNT rend exactement une ligne"),
    }
}

/// Complément PostgreSQL d'un scénario : trace `stderr` explicite quand `MIRYAD_TEST_PG_URL`
/// est absente (convention des scénarios PostgreSQL de `./emit.sdd`).
fn saut_pg(scenario: &str) {
    eprintln!(
        "complément PostgreSQL du scénario « {scenario} » sauté : {PG_URL_VAR} absente, \
         évaluation réelle de NOT EXISTS / FOR UPDATE SKIP LOCKED non exercée"
    );
}

// ============================================================================
// Scenario : chaque événement est remis une fois à chaque consommateur
// ============================================================================

const MODE_REMISE: &str = "chaque_evenement_remis_une_fois";

fn corps_remise_une_fois() {
    // Case W6b : le corps s'exécute entier dans un seul runtime — le pool PostgreSQL du
    // complément y est créé, aucun pool ne traverse deux runtimes.
    block(async {
        let a = Conso::nouvelle("a", Comportement::Reussite);
        let b = Conso::nouvelle("b", Comportement::Reussite);
        poser_cellule(vec![
            Arc::clone(&a) as Arc<dyn EventConsumer>,
            Arc::clone(&b) as Arc<dyn EventConsumer>,
        ]);
        let db = MockDatabase::new(DbBackend::Postgres)
            // consommateur a : sélection (1) [e1..3], trois lignes insérées, sélection (2) vide.
            .append_query_results([[ev(1), ev(2), ev(3)]])
            .append_query_results([[liv(1, "a")], [liv(2, "a")], [liv(3, "a")]])
            .append_query_results([vide_ev()])
            // consommateur b : idem.
            .append_query_results([[ev(1), ev(2), ev(3)]])
            .append_query_results([[liv(1, "b")], [liv(2, "b")], [liv(3, "b")]])
            .append_query_results([vide_ev()])
            // purge : candidats vides.
            .append_query_results([vide_ev()])
            .into_connection();
        let rapport = dispatch_once(&db).await.expect("la remise doit réussir");
        assert_eq!(
            rapport,
            DispatchReport {
                delivered: 6,
                failed: 0,
                deferred: 0,
                abandoned: 0,
                purged: 0,
            },
            "`delivered` vaut 6 (trois événements × deux consommateurs)"
        );
        assert_eq!(a.recus(), vec![1, 2, 3], "a reçoit les trois dans l'ordre des id");
        assert_eq!(b.recus(), vec![1, 2, 3], "b reçoit les trois dans l'ordre des id");
        let statements = statements_du_log(db);
        assert_eq!(
            compte_contenant(&statements, "NOT EXISTS"),
            2,
            "deux sélections (1) — une par consommateur — sans ligne de remise : {statements:?}"
        );
        assert_eq!(
            statements
                .iter()
                .filter(|s| {
                    s.starts_with("SELECT") && s.contains("FOR UPDATE") && s.contains("SKIP LOCKED")
                })
                .count(),
            4,
            "les deux sélections par consommateur verrouillent `FOR UPDATE SKIP LOCKED` : {statements:?}"
        );
        assert_eq!(
            compte_contenant(&statements, "INSERT INTO \"miryad_event_deliveries\""),
            6,
            "six lignes de remise écrites : {statements:?}"
        );
        for nom in ["'a'", "'b'"] {
            assert_eq!(
                statements
                    .iter()
                    .filter(|s| s.starts_with("INSERT INTO \"miryad_event_deliveries\"")
                        && s.contains(&format!(", {nom},")))
                    .count(),
                3,
                "trois lignes de remise pour le consommateur {nom}"
            );
        }
        assert_eq!(
            compte_contenant(&statements, "DELETE FROM"),
            0,
            "aucun événement remis récemment n'est purgé : {statements:?}"
        );
        if let Some(url) = pg_url() {
            let db = pg_schema_neuf(&url).await;
            inserer_evenements(&db, 3).await;
            // Lot 3, case C6 : le complément PG tourne dans le même fils que la voie MockDatabase,
            // qui a déjà alimenté `recus` (ids 1, 2, 3). Remise à zéro avant le cycle PG — le
            // schéma neuf rebascule les ids à 1..3, la phase PG doit être muette sur MockDatabase.
            // (Jusqu'ici le complément échouait plus tôt sur le miroir sans `dedup_key` ; jamais
            // joué, ce compteur partagé n'avait jamais été constaté.)
            *a.recus.lock().expect("test mutex is not poisoned") = Vec::new();
            *b.recus.lock().expect("test mutex is not poisoned") = Vec::new();
            let rapport = dispatch_once(&db)
                .await
                .expect("la remise PostgreSQL doit réussir");
            assert_eq!(
                rapport,
                DispatchReport {
                    delivered: 6,
                    failed: 0,
                    deferred: 0,
                    abandoned: 0,
                    purged: 0,
                },
                "PostgreSQL réel : six remises, rien de purgé"
            );
            assert_eq!(a.recus(), vec![1, 2, 3]);
            assert_eq!(b.recus(), vec![1, 2, 3]);
            assert_eq!(compter_remises(&db, "a").await, 3, "trois lignes 'a' en base");
            assert_eq!(compter_remises(&db, "b").await, 3, "trois lignes 'b' en base");
            let _ = db.close().await;
        } else {
            saut_pg("chaque événement est remis une fois à chaque consommateur");
        }
    });
}

#[test]
fn scenario_chaque_evenement_est_remis_une_fois_a_chaque_consommateur() {
    if mode().as_deref() == Some(MODE_REMISE) {
        corps_remise_une_fois();
        return;
    }
    assert_fils_vert(
        &relance(
            MODE_REMISE,
            "scenario_chaque_evenement_est_remis_une_fois_a_chaque_consommateur",
        ),
        "scenario chaque événement remis une fois",
    );
}

// ============================================================================
// Scenario : un second cycle ne remet rien
// ============================================================================

const MODE_SECOND: &str = "second_cycle";

fn corps_second_cycle() {
    // Case W6b : le corps s'exécute entier dans un seul runtime — le pool PostgreSQL du
    // complément y est créé, aucun pool ne traverse deux runtimes.
    block(async {
        let a = Conso::nouvelle("a", Comportement::Reussite);
        let b = Conso::nouvelle("b", Comportement::Reussite);
        poser_cellule(vec![
            Arc::clone(&a) as Arc<dyn EventConsumer>,
            Arc::clone(&b) as Arc<dyn EventConsumer>,
        ]);
        // État simulé : toutes les lignes de remise existent déjà → chaque sélection (1) est vide
        // et chaque sélection (2) aussi (aucune ligne `pending` : tout est `delivered`).
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results([vide_ev()])
            .append_query_results([vide_ev()])
            .append_query_results([vide_ev()])
            .append_query_results([vide_ev()])
            .append_query_results([vide_ev()])
            .into_connection();
        let rapport = dispatch_once(&db).await.expect("le second cycle doit réussir");
        assert_eq!(
            rapport,
            DispatchReport {
                delivered: 0,
                failed: 0,
                deferred: 0,
                abandoned: 0,
                purged: 0,
            },
            "`delivered` vaut 0 : aucune remise, donc aucun appel"
        );
        assert!(
            a.recus().is_empty() && b.recus().is_empty(),
            "aucun consommateur n'est appelé"
        );
        let statements = statements_du_log(db);
        assert_eq!(
            compte_contenant(&statements, "NOT EXISTS"),
            2,
            "la sélection (1) porte toujours la condition « sans ligne de remise » : {statements:?}"
        );
        assert_eq!(
            statements
                .iter()
                .filter(|s| {
                    s.starts_with("SELECT") && s.contains("FOR UPDATE") && s.contains("SKIP LOCKED")
                })
                .count(),
            4,
            "les deux sélections par consommateur sont émis sous verrou `SKIP LOCKED` : {statements:?}"
        );
        assert_eq!(
            compte_contenant(&statements, "INSERT INTO"),
            0,
            "le second cycle n'écrit aucune ligne de remise : {statements:?}"
        );
        if let Some(url) = pg_url() {
            complement_second_cycle(&a, &b, &url).await;
        } else {
            saut_pg("un second cycle ne remet rien");
        }
    });
}

/// Complément PostgreSQL du scénario « un second cycle ne remet rien » : premier cycle puis
/// second silencieux, en base réelle.
async fn complement_second_cycle(a: &Conso, b: &Conso, url: &str) {
    let db = pg_schema_neuf(url).await;
    inserer_evenements(&db, 3).await;
    dispatch_once(&db).await.expect("première remise PostgreSQL");
    // reset des compteurs de consommation : seul le second cycle doit être silencieux.
    {
        *a.recus.lock().expect("test mutex") = Vec::new();
        *b.recus.lock().expect("test mutex") = Vec::new();
    }
    let rapport = dispatch_once(&db).await.expect("second cycle PostgreSQL");
    assert_eq!(
        rapport,
        DispatchReport {
            delivered: 0,
            failed: 0,
            deferred: 0,
            abandoned: 0,
            purged: 0,
        },
        "PostgreSQL réel : le second cycle ne remet rien"
    );
    assert!(a.recus().is_empty() && b.recus().is_empty());
    let _ = db.close().await;
}

#[test]
fn scenario_un_second_cycle_ne_remiet_rien() {
    if mode().as_deref() == Some(MODE_SECOND) {
        corps_second_cycle();
        return;
    }
    assert_fils_vert(
        &relance(MODE_SECOND, "scenario_un_second_cycle_ne_remiet_rien"),
        "scenario un second cycle ne remet rien",
    );
}

// ============================================================================
// Scenario : un échec ne bloque pas les autres événements
// ============================================================================

const MODE_ECHEC: &str = "echec_ne_bloque_pas";

fn corps_echec_ne_bloque_pas() {
    // Case W6b : le corps s'exécute entier dans un seul runtime — le pool PostgreSQL du
    // complément y est créé, aucun pool ne traverse deux runtimes.
    block(async {
        let a = Conso::nouvelle("a", Comportement::EchecPremierAppel);
        poser_cellule(vec![Arc::clone(&a) as Arc<dyn EventConsumer>]);
        let db = MockDatabase::new(DbBackend::Postgres)
            // cycle 1 : trois sans ligne ; e1 échoue → ligne `pending` à attempts 1, e2 et e3 →
            // lignes `delivered` ; sélection (2) vide (échéance pas encore venue) ; purge vide.
            .append_query_results([[ev(1), ev(2), ev(3)]])
            .append_query_results(vec![
                vec![liv_pending(1, "a", 1)],
                vec![liv(2, "a")],
                vec![liv(3, "a")],
            ])
            .append_query_results([vide_ev()])
            .append_query_results([vide_ev()])
            // cycle 2 : plus rien sans ligne ; la sélection (2) rend e1, ligne lue à attempts 1,
            // réussite → UPDATE `delivered` ; purge vide.
            .append_query_results([vide_ev()])
            .append_query_results([[ev(1)]])
            .append_query_results([[liv_pending(1, "a", 1)]])
            .append_query_results([[liv(1, "a")]])
            .append_query_results([vide_ev()])
            .into_connection();
        let premier = dispatch_once(&db)
            .await
            .expect("le premier cycle doit rendre un rapport");
        assert_eq!(
            premier,
            DispatchReport {
                delivered: 2,
                failed: 1,
                deferred: 0,
                abandoned: 0,
                purged: 0,
            },
            "le premier cycle remet 2 événements, `failed` vaut 1"
        );
        let second = dispatch_once(&db)
            .await
            .expect("le second cycle doit rendre un rapport");
        assert_eq!(
            second,
            DispatchReport {
                delivered: 1,
                failed: 0,
                deferred: 0,
                abandoned: 0,
                purged: 0,
            },
            "le second cycle, l'échéance passée, retente le premier et le remet"
        );
        assert_eq!(
            a.recus(),
            vec![2, 3, 1],
            "l'événement en échec n'a pas bloqué les suivants ; le retentement a lieu"
        );
        let statements = statements_du_log(db);
        assert_eq!(
            compte_contenant(&statements, "INSERT INTO \"miryad_event_deliveries\""),
            3,
            "trois lignes de remise au total, la ligne du premier étant écrite au premier cycle : {statements:?}"
        );
        assert_eq!(
            statements
                .iter()
                .filter(|s| {
                    s.starts_with("INSERT INTO \"miryad_event_deliveries\"")
                        && s.contains("(1, 'a', 'pending', 1,")
                })
                .count(),
            1,
            "l'échec du premier cycle écrit une ligne `pending` à attempts 1 : {statements:?}"
        );
        assert_eq!(
            statements
                .iter()
                .filter(|s| {
                    s.starts_with("UPDATE \"miryad_event_deliveries\"") && s.contains("'delivered'")
                })
                .count(),
            1,
            "la reprise du second cycle solde la ligne par un UPDATE `delivered` : {statements:?}"
        );
        if let Some(url) = pg_url() {
            complement_echec_ne_bloque_pas(&a, &url).await;
        } else {
            saut_pg("un échec ne bloque pas les autres événements");
        }
    });
}

/// Complément PostgreSQL du scénario « un échec ne bloque pas les autres événements » : le
/// premier échec pose `next_attempt_at = maintenant + retry_base_secs` (5 s aux bornes du
/// scénario) ; sans ce saut, la sélection (2) ne rendrait rien — c'est exactement la moitié PG
/// que `MockDatabase` ne peut pas prouver.
///
/// Lot 3, case C6 : le consommateur `a` (`EchecPremierAppel`) a déjà consommé son unique échec
/// dans la voie `MockDatabase` du même fils. Le comportement est re-posé à neuf (compteur `tentes`
/// vidé : « premier appel » redevient l'appel suivant) pour que la phase PG rejoue le scénario
/// complet — jusqu'ici jamais exécutée, le miroir sans `dedup_key` faisait échouer le premier
/// `dispatch_once` avant toute assertion.
async fn complement_echec_ne_bloque_pas(a: &Conso, url: &str) {
    *a.comportement.lock().expect("test mutex is not poisoned") = Comportement::EchecPremierAppel;
    a.tentes.lock().expect("test mutex is not poisoned").clear();
    a.recus.lock().expect("test mutex is not poisoned").clear();
    let db = pg_schema_neuf(url).await;
    inserer_evenements(&db, 3).await;
    let premier = dispatch_once(&db).await.expect("premier cycle PostgreSQL");
    assert_eq!(
        premier,
        DispatchReport {
            delivered: 2,
            failed: 1,
            deferred: 0,
            abandoned: 0,
            purged: 0,
        },
        "PostgreSQL réel : l'échec sur le premier n'a pas bloqué les deux autres"
    );
    tokio::time::sleep(Duration::from_secs(6)).await;
    let second = dispatch_once(&db).await.expect("second cycle PostgreSQL");
    assert_eq!(
        second,
        DispatchReport {
            delivered: 1,
            failed: 0,
            deferred: 0,
            abandoned: 0,
            purged: 0,
        },
        "PostgreSQL réel : le premier événement, échéance passée, est retenté puis remis"
    );
    assert_eq!(
        compter_remises(&db, "a").await,
        3,
        "les trois lignes existent à la fin"
    );
    assert_eq!(
        ligne_de(&db, 1, "a").await,
        ("delivered".to_string(), 1),
        "la ligne du premier événement, retentée puis soldée, porte attempts 1"
    );
    let _ = db.close().await;
}

#[test]
fn scenario_un_echec_ne_bloque_pas_les_autres_evenements() {
    if mode().as_deref() == Some(MODE_ECHEC) {
        corps_echec_ne_bloque_pas();
        return;
    }
    assert_fils_vert(
        &relance(
            MODE_ECHEC,
            "scenario_un_echec_ne_bloque_pas_les_autres_evenements",
        ),
        "scenario un échec ne bloque pas les autres événements",
    );
}

// ============================================================================
// Scenario : un consommateur ne dépend pas de l'autre
// ============================================================================

const MODE_INDEPENDANCE: &str = "consommateurs_independants";

fn corps_independance() {
    // Case W6b : le corps s'exécute entier dans un seul runtime — le pool PostgreSQL du
    // complément y est créé, aucun pool ne traverse deux runtimes.
    block(async {
        let a = Conso::nouvelle("a", Comportement::EchecPermanent);
        let b = Conso::nouvelle("b", Comportement::Reussite);
        poser_cellule(vec![
            Arc::clone(&a) as Arc<dyn EventConsumer>,
            Arc::clone(&b) as Arc<dyn EventConsumer>,
        ]);
        let db = MockDatabase::new(DbBackend::Postgres)
            // a : sélection (1) [e1..3], trois échecs → trois lignes `pending` (l'échec
            // s'enregistre, case 14) ; sélection (2) vide (échéance pas venue).
            .append_query_results([[ev(1), ev(2), ev(3)]])
            .append_query_results(vec![
                vec![liv_pending(1, "a", 1)],
                vec![liv_pending(2, "a", 1)],
                vec![liv_pending(3, "a", 1)],
            ])
            .append_query_results([vide_ev()])
            // b : idem, mais réussites → lignes `delivered`.
            .append_query_results([[ev(1), ev(2), ev(3)]])
            .append_query_results([[liv(1, "b")], [liv(2, "b")], [liv(3, "b")]])
            .append_query_results([vide_ev()])
            // purge : candidats vides.
            .append_query_results([vide_ev()])
            .into_connection();
        let rapport = dispatch_once(&db).await.expect("le cycle doit rendre un rapport");
        assert_eq!(
            rapport,
            DispatchReport {
                delivered: 3,
                failed: 3,
                deferred: 0,
                abandoned: 0,
                purged: 0,
            },
            "b remet les trois (delivered 3), a échoue sur les trois (failed 3)"
        );
        assert_eq!(b.recus(), vec![1, 2, 3], "b a reçu tous les événements");
        assert!(a.recus().is_empty(), "a n'a rien enregistré");
        let statements = statements_du_log(db);
        let inserts: Vec<&String> = statements
            .iter()
            .filter(|s| s.starts_with("INSERT INTO \"miryad_event_deliveries\""))
            .collect();
        assert_eq!(
            inserts.len(),
            6,
            "six lignes écrites : trois tentatives pour a, trois remises pour b"
        );
        assert!(
            inserts
                .iter()
                .all(|s| !s.contains(", 'a',") || s.contains("'pending'")),
            "les lignes de a sont toutes `pending` — un échec s'enregistre mais ne se solde pas : {inserts:?}"
        );
        assert_eq!(
            inserts
                .iter()
                .filter(|s| s.contains(", 'a',") && s.contains("'pending'"))
                .count(),
            3,
            "a a trois lignes `pending` : {inserts:?}"
        );
        assert_eq!(
            inserts
                .iter()
                .filter(|s| s.contains(", 'b',") && s.contains("'delivered'"))
                .count(),
            3,
            "b a trois lignes `delivered` : {inserts:?}"
        );
        if let Some(url) = pg_url() {
            let db = pg_schema_neuf(&url).await;
            inserer_evenements(&db, 3).await;
            let rapport = dispatch_once(&db).await.expect("cycle PostgreSQL");
            assert_eq!(
                rapport,
                DispatchReport {
                    delivered: 3,
                    failed: 3,
                    deferred: 0,
                    abandoned: 0,
                    purged: 0,
                },
                "PostgreSQL réel : b n'est pas retenu par l'échec de a"
            );
            assert_eq!(
                compter_remises_etat(&db, "b", "delivered").await,
                3,
                "b a enregistré tous les événements"
            );
            assert_eq!(
                compter_remises_etat(&db, "a", "pending").await,
                3,
                "a a trois lignes en attente de reprise, rien de soldé"
            );
            let _ = db.close().await;
        } else {
            saut_pg("un consommateur ne dépend pas de l'autre");
        }
    });
}

#[test]
fn scenario_un_consommateur_ne_depend_pas_de_l_autre() {
    if mode().as_deref() == Some(MODE_INDEPENDANCE) {
        corps_independance();
        return;
    }
    assert_fils_vert(
        &relance(
            MODE_INDEPENDANCE,
            "scenario_un_consommateur_ne_depend_pas_de_l_autre",
        ),
        "scenario un consommateur ne dépend pas de l'autre",
    );
}

// ============================================================================
// Scenario : un crash entre handle et l'écriture de remise provoque une seconde
// remise (la transaction de remise est perdue → le cycle suivant re-remet)
// ============================================================================

const MODE_CRASH: &str = "crash_entre_handle_et_remise";

fn corps_crash() {
    // Case W6b : le corps s'exécute entier dans un seul runtime (aucun pool PG ici — le crash
    // n'est pas injectable —, mais le scénario suit le même protocole).
    block(async {
        let c = Conso::nouvelle("c", Comportement::Reussite);
        poser_cellule(vec![Arc::clone(&c) as Arc<dyn EventConsumer>]);
        // Cycle 1 simulé : handle réussit, puis l'écriture de la ligne de remise échoue (crash
        // avant commit — aucune ligne de remise n'existe après coup). MockDatabase rejette l'INSERT.
        let db = MockDatabase::new(DbBackend::Postgres)
            .append_query_results([[ev(1)]])
            .append_query_errors(vec![DbErr::Query(RuntimeErr::Internal(
                "crash simulé avant la ligne de remise".to_string(),
            ))])
            // Cycle 2 : l'événement est toujours sans ligne → re-remis, écriture réussie cette
            // fois, puis sélections (2) et purge vides.
            .append_query_results([[ev(1)]])
            .append_query_results([[liv(1, "c")]])
            .append_query_results([vide_ev()])
            .append_query_results([vide_ev()])
            .into_connection();
        let premier = dispatch_once(&db).await;
        assert!(
            matches!(premier, Err(EventsFailure::Db(_))),
            "la perte de l'écriture de remise atteint EventsFailure::Db, jamais une perte silencieuse : {premier:?}"
        );
        assert_eq!(c.recus(), vec![1], "handle a bien été appelé une première fois");
        let second = dispatch_once(&db).await.expect("le second cycle doit réussir");
        assert_eq!(
            second,
            DispatchReport {
                delivered: 1,
                failed: 0,
                deferred: 0,
                abandoned: 0,
                purged: 0,
            },
            "sans ligne de remise, l'événement est re-sélectionné et re-remis"
        );
        assert_eq!(
            c.recus(),
            vec![1, 1],
            "l'événement est passé deux fois au consommateur (au moins une fois), jamais zéro"
        );
        let statements = statements_du_log(db);
        assert!(
            compte_contenant(&statements, "INSERT INTO \"miryad_event_deliveries\"") >= 1,
            "la ligne de remise est écrite au cycle 2 (la transaction du cycle 1 est annulée, \
         seule sa trace committed figure au journal) : {statements:?}"
        );
        // Complément PostgreSQL : le crash (SIGKILL entre handle et commit) n'est pas injectable
        // par la surface publique ; la voie MockDatabase est la preuve contractuelle de l'ordre
        // handle-puis-ligne. Rien d'autre à exercer ici.
        if pg_url().is_none() {
            eprintln!(
                "scénario « un crash entre handle et l'écriture de remise » : la preuve est la voie \
             MockDatabase (écriture de remise rejetée puis re-remise) ; le SIGKILL réel n'est \
             pas injectable par la surface publique — {PG_URL_VAR} n'y change rien"
            );
        }
    });
}

#[test]
fn scenario_un_crash_entre_handle_et_ecriture_de_remise_provoque_une_seconde_remise() {
    if mode().as_deref() == Some(MODE_CRASH) {
        corps_crash();
        return;
    }
    assert_fils_vert(
        &relance(
            MODE_CRASH,
            "scenario_un_crash_entre_handle_et_ecriture_de_remise_provoque_une_seconde_remise",
        ),
        "scenario un crash entre handle et l'écriture de remise",
    );
}

// ============================================================================
// Scenario : deux répliques ne remettent pas le même événement en parallèle
// ============================================================================

#[test]
#[ignore = "exige PostgreSQL réel (MIRYAD_TEST_PG_URL) : le parallélisme de FOR UPDATE SKIP LOCKED \
            n'existe que sur PostgreSQL ; banc : MIRYAD_TEST_PG_URL=postgres://… cargo test \
            --no-default-features --features events -- --ignored"]
fn scenario_deux_repliques_ne_remettent_pas_le_meme_evenement_en_parallele() {
    if mode().as_deref() != Some("repliques_paralleles") {
        // Parent : le parallélisme réel exige PostgreSQL ; sans lui, saut tracé (le test est
        // déjà `#[ignore]` — ce corps ne tourne que sous `--ignored`).
        if pg_url().is_none() {
            eprintln!("scénario « deux répliques » sauté : {PG_URL_VAR} absente — SKIP LOCKED réel requis");
            return;
        }
        // Le fils est lui-même `#[ignore]` : sans `--ignored`, sa course filtrée ne lancerait
        // rien et `assert_fils_vert` échouerait (patron du scénario « échéances PG »).
        let exe = std::env::current_exe().expect("le binaire de test doit être relançable");
        let sortie = Command::new(exe)
            .arg("scenario_deux_repliques_ne_remettent_pas_le_meme_evenement_en_parallele")
            .arg("--ignored")
            .env(MODE, "repliques_paralleles")
            .output()
            .expect("relance du binaire de test impossible");
        assert_fils_vert(&sortie, "scenario deux répliques en parallèle");
        return;
    }
    let url = pg_url().expect("le fils du scénario des répliques exige PostgreSQL");
    let a = Conso::lente("a", Duration::from_millis(20));
    let b = Conso::lente("b", Duration::from_millis(20));
    poser_cellule(vec![
        Arc::clone(&a) as Arc<dyn EventConsumer>,
        Arc::clone(&b) as Arc<dyn EventConsumer>,
    ]);
    // Case W6b : le corps du fils s'exécute **entier** dans le runtime multi-thread ci-dessous —
    // le pool PostgreSQL y est créé dans ce même runtime, puis le `tokio::join!` des deux
    // cycles, les compteurs et la fermeture.
    block_multi(async {
        let db = pg_schema_neuf(&url).await;
        inserer_evenements(&db, 6).await;
        let (db1, db2) = (db.clone(), db.clone());
        let (r1, r2) = tokio::join!(dispatch_once(&db1), dispatch_once(&db2));
        let (r1, r2) = (r1.expect("dispatch réplique 1"), r2.expect("dispatch réplique 2"));
        let recus_a = {
            let mut v = a.recus();
            v.sort_unstable();
            v
        };
        let recus_b = {
            let mut v = b.recus();
            v.sort_unstable();
            v
        };
        let attendu: Vec<i64> = (1..=6).collect();
        assert_eq!(
            recus_a, attendu,
            "a reçoit chaque événement une fois seule, appels réunis"
        );
        assert_eq!(
            recus_b, attendu,
            "b reçoit chaque événement une fois seule, appels réunis"
        );
        assert_eq!(
            r1.delivered + r2.delivered,
            12,
            "six remises par consommateur au total, sans doublon ({r1:?} + {r2:?})"
        );
        assert_eq!(compter_remises(&db, "a").await, 6);
        assert_eq!(compter_remises(&db, "b").await, 6);
        let _ = db.close().await;
    });
}

// ============================================================================
// Scenario : la purge respecte la rétention et la remise à tous
// ============================================================================

const MODE_RETENTION: &str = "purge_retention";

fn corps_purge_retention() {
    // Case W6b : le corps s'exécute entier dans un seul runtime — le pool PostgreSQL du
    // complément y est créé, aucun pool ne traverse deux runtimes.
    block(async {
        // Les consommateurs échouent sur les ids 2 et 3 : par construction du scénario, ces
        // événements restent « non soldés pour tous » au moment de la purge (une ligne `pending`
        // n'est pas soldée — `Must`). e1 (ancien, ligne `delivered` pour a et **`abandoned` pour
        // b** — une ligne abandonnée compte comme soldée, amendement 2026-11-26) et e4 (récent,
        // remis à tous) ne sont pas repris en phase de remise : leurs lignes existent déjà.
        let a = Conso::nouvelle("a", Comportement::EchecSurIds(vec![2, 3]));
        let b = Conso::nouvelle("b", Comportement::EchecSurIds(vec![2, 3]));
        poser_cellule(vec![
            Arc::clone(&a) as Arc<dyn EventConsumer>,
            Arc::clone(&b) as Arc<dyn EventConsumer>,
        ]);
        let recent = chrono::Utc::now();
        let ancien = recent - chrono::TimeDelta::try_seconds(3_600).expect("3 600 s tiennent");
        let db = MockDatabase::new(DbBackend::Postgres)
            // remise — a : n'attend que e3 (e1, e2, e4 ont leur ligne 'a') ; échec → ligne
            // `pending`. Sélection (2) vide (échéance pas venue).
            .append_query_results([[ev_au(3, ancien)]])
            .append_query_results([vec![liv_pending(3, "a", 1)]])
            .append_query_results([vide_ev()])
            // remise — b : attend e2 et e3 ; deux échecs → deux lignes `pending`. (2) vide.
            .append_query_results([[ev_au(2, ancien), ev_au(3, ancien)]])
            .append_query_results([vec![liv_pending(2, "b", 1)], vec![liv_pending(3, "b", 1)]])
            .append_query_results([vide_ev()])
            // purge : seul e1 est à la fois ancien et **soldé** pour chacun (delivered ou abandoned).
            .append_query_results([[ev_au(1, ancien)]])
            .append_exec_results([
                MockExecResult {
                    last_insert_id: 0,
                    rows_affected: 2,
                },
                MockExecResult {
                    last_insert_id: 0,
                    rows_affected: 1,
                },
            ])
            .into_connection();
        let rapport = dispatch_once(&db)
            .await
            .expect("le cycle avec purge doit réussir");
        assert_eq!(
            rapport,
            DispatchReport {
                delivered: 0,
                failed: 3,
                deferred: 0,
                abandoned: 0,
                purged: 1,
            },
            "seul le premier est purgé ; les tentatives sur e2 et e3 échouent"
        );
        let statements = statements_du_log(db);
        let purge_selects: Vec<&String> = statements
            .iter()
            .filter(|s| s.starts_with("SELECT") && s.contains("LIMIT 1000"))
            .collect();
        assert_eq!(
            purge_selects.len(),
            1,
            "la sélection des candidats à la purge est unique : {statements:?}"
        );
        let select = match purge_selects.first() {
            Some(s) => *s,
            None => panic!("le SELECT de purge est présent"),
        };
        // Retouche consignée (2026-11-26) : un EXISTS **par consommateur**, chacun borné aux
        // états soldés (`delivered` ou `abandoned`) — une seule sous-requête ne passerait pas.
        assert_eq!(
            select.matches("EXISTS").count(),
            2,
            "un EXISTS par consommateur configuré : {select}"
        );
        assert_eq!(
            select.matches("'delivered'").count(),
            2,
            "chaque EXISTS ne retient que les lignes soldées `delivered` : {select}"
        );
        assert_eq!(
            select.matches("'abandoned'").count(),
            2,
            "chaque EXISTS compte aussi `abandoned` comme soldé : {select}"
        );
        assert!(
            select.contains("LIMIT 1000"),
            "au plus 1 000 candidats par cycle : {select}"
        );
        let ordre_delete = |motif: &str| {
            statements
                .iter()
                .position(|s| s.starts_with(motif))
                .unwrap_or(usize::MAX)
        };
        let d_lignes = ordre_delete("DELETE FROM \"miryad_event_deliveries\"");
        let d_events = ordre_delete("DELETE FROM \"miryad_events\"");
        assert!(
            d_lignes < d_events && d_events != usize::MAX,
            "les lignes de remise sont supprimées avant les événements : {statements:?}"
        );
        if let Some(url) = pg_url() {
            complement_purge_retention(&a, &b, &url).await;
        } else {
            saut_pg("la purge respecte la rétention et la remise à tous");
        }
    });
}

/// Complément PostgreSQL du scénario de la purge : e1 ancien **soldé à deux** (`delivered` pour
/// a, `abandoned` pour b — une ligne abandoned compte comme soldée), e2 ancien soldé à un seul,
/// e3 ancien non soldé, e4 récent soldé à deux. Les consommateurs échouent sur e2 et e3, dont
/// les lignes `pending` bloquent la purge.
async fn complement_purge_retention(a: &Conso, b: &Conso, url: &str) {
    let db = pg_schema_neuf(url).await;
    let e1 = inserer_evenement_ancien(&db, 3_600).await;
    let e2 = inserer_evenement_ancien(&db, 3_600).await;
    let e3 = inserer_evenement_ancien(&db, 3_600).await;
    let e4 = inserer_evenement_ancien(&db, 0).await; // récent, remis à tous
    inserer_remise(&db, e1, "a").await;
    inserer_remise_etat(&db, e1, "b", "abandoned").await;
    inserer_remise(&db, e2, "a").await;
    inserer_remise(&db, e4, "a").await;
    inserer_remise(&db, e4, "b").await;
    // e4 doit être récent : le fixture l'a horodaté à `now() - 0 s` ; les consommateurs
    // échouent précisément sur les ids des deux événements qui doivent survivre en attente.
    *a.comportement.lock().expect("test mutex is not poisoned") = Comportement::EchecSurIds(vec![e2, e3]);
    *b.comportement.lock().expect("test mutex is not poisoned") = Comportement::EchecSurIds(vec![e2, e3]);
    let rapport = dispatch_once(&db).await.expect("cycle de purge PostgreSQL");
    assert_eq!(
        rapport.purged, 1,
        "seul l'événement ancien soldé à deux — dont par une ligne `abandoned` — est purgé"
    );
    assert_eq!(
        compter_evenements(&db).await,
        3,
        "les trois autres restent en base"
    );
    assert_eq!(
        compter_remises_dun(&db, e1).await,
        0,
        "les lignes de remise de l'événement purgé sont supprimées d'abord"
    );
    let _ = db.close().await;
}

#[test]
fn scenario_la_purge_respecte_la_retention_et_la_remise_a_tous() {
    if mode().as_deref() == Some(MODE_RETENTION) {
        corps_purge_retention();
        return;
    }
    assert_fils_vert(
        &relance(
            MODE_RETENTION,
            "scenario_la_purge_respecte_la_retention_et_la_remise_a_tous",
        ),
        "scenario la purge respecte la rétention et la remise à tous",
    );
}

// ============================================================================
// Scenario : sans consommateur, rien n'est purgé
// ============================================================================

const MODE_SANS: &str = "sans_consommateur";

fn corps_sans_consommateur() {
    // Case W6b : le corps s'exécute entier dans un seul runtime — le pool PostgreSQL du
    // complément y est créé, aucun pool ne traverse deux runtimes.
    block(async {
        poser_cellule(Vec::new());
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let rapport = dispatch_once(&db).await.expect("dispatch sans consommateur");
        assert_eq!(
            rapport,
            DispatchReport {
                delivered: 0,
                failed: 0,
                deferred: 0,
                abandoned: 0,
                purged: 0,
            },
            "sans consommateur, aucun événement n'est « remis à tous » : rien n'est purgé"
        );
        let statements = statements_du_log(db);
        assert!(
            statements.is_empty(),
            "aucun énoncé — pas même une sélection de candidats — n'est émis sans consommateur : {statements:?}"
        );
        if let Some(url) = pg_url() {
            let db = pg_schema_neuf(&url).await;
            inserer_evenement_ancien(&db, 3_600).await;
            let rapport = dispatch_once(&db)
                .await
                .expect("dispatch sans consommateur, PostgreSQL");
            assert_eq!(rapport.purged, 0, "rien n'est purgé sans consommateur configuré");
            assert_eq!(
                compter_evenements(&db).await,
                1,
                "l'événement ancien reste en base"
            );
            let _ = db.close().await;
        } else {
            saut_pg("sans consommateur, rien n'est purgé");
        }
    });
}

#[test]
fn scenario_sans_consommateur_rien_n_est_purge() {
    if mode().as_deref() == Some(MODE_SANS) {
        corps_sans_consommateur();
        return;
    }
    assert_fils_vert(
        &relance(MODE_SANS, "scenario_sans_consommateur_rien_n_est_purge"),
        "scenario sans consommateur, rien n'est purgé",
    );
}

// ============================================================================
// Scenario : le dispatcher est une tâche périodique
// ============================================================================

const MODE_PERIODIQUE: &str = "dispatcher_periodique";

/// Le corps du fils : `EventsDispatcher` est une `PeriodicJob` de préfixe `"events"` ; son
/// `interval` rend le tick **posé dans la configuration** (`tick_secs: 7`, distinct du défaut 5
/// — la preuve que c'est bien la cellule qui parle) pour `events:dispatch`, et `None` pour toute
/// autre clé. Aucune base réelle n'est nécessaire : `interval` ne lit que la cellule.
fn corps_dispatcher_periodique() {
    // Case W6b : le corps s'exécute entier dans un seul runtime (aucun pool PG ici, mais le
    // scénario suit le même protocole).
    block(async {
        let config = EventsConfig::new(EventKinds::default()).with_limits(EventLimits {
            tick_secs: 7,
            ..limites()
        });
        configure(config).expect("première pose du processus fils : ne peut pas échouer");
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let dispatcher = EventsDispatcher::new(db);
        assert_eq!(
            dispatcher.prefix(),
            "events",
            "le préfixe du dispatcher est « events »"
        );
        assert_eq!(
            dispatcher.interval("events:dispatch").await,
            Ok(Some(Duration::from_secs(7))),
            "`interval` de la clé de dispatch rend le tick posé dans la configuration"
        );
        assert_eq!(
            dispatcher.interval("events:autre").await,
            Ok(None),
            "toute autre clé rend None : la chaîne s'arrête"
        );
    });
}

#[test]
fn scenario_le_dispatcher_est_une_tache_periodique() {
    if mode().as_deref() == Some(MODE_PERIODIQUE) {
        corps_dispatcher_periodique();
        return;
    }
    assert_fils_vert(
        &relance(MODE_PERIODIQUE, "scenario_le_dispatcher_est_une_tache_periodique"),
        "scenario le dispatcher est une tâche périodique",
    );
}

// ============================================================================
// Scénarios PostgreSQL seul (#[ignore]) : ce que MockDatabase ne peut pas prouver
// ============================================================================

const MODE_ECHEANCE: &str = "echeances_pg";

/// Échéances, reports et abandons sur PostgreSQL réel — la moitié des Scenarios « un report
/// n'est pas un essai » et « un échec est abandonné au dernier essai » que `MockDatabase` ne
/// peut pas éprouver : la file de jeux de résultats **n'évalue pas le `WHERE`**, si bien que
/// le filtre `next_attempt_at <= maintenant` de la sélection (2) — rien avant l'échéance, une
/// reprise après — et l'`ORDER BY next_attempt_at, id` n'existent que sur PostgreSQL. Le
/// compteur d'appels du consommateur tranche : zéro appel avant l'échéance, reprise après.
///
/// Montage : trois événements ; `m` échoue toujours sur le premier (reprise à +1 s, essai 2
/// sur 2 → abandon), rend un report à +2 s à la première vue du second (puis réussit), remet
/// le troisième. `retry_base_secs` ramené à 1 s pour que l'attente reste courte.
#[test]
#[ignore = "exige PostgreSQL réel (MIRYAD_TEST_PG_URL) : le filtre d'échéance next_attempt_at <= \
            maintenant et l'ORDER BY next_attempt_at de la sélection (2) ne s'évaluent pas sur \
            MockDatabase ; banc : MIRYAD_TEST_PG_URL=postgres://… cargo test \
            --no-default-features --features events -- --ignored"]
fn scenario_echeances_reports_et_abandons_sur_postgres_reel() {
    if mode().as_deref() != Some(MODE_ECHEANCE) {
        // Parent : sans PostgreSQL, saut tracé (le test est déjà `#[ignore]`).
        if pg_url().is_none() {
            eprintln!(
                "scénario « échéances PG » sauté : {PG_URL_VAR} absente — filtre d'échéance réel requis"
            );
            return;
        }
        let exe = std::env::current_exe().expect("le binaire de test doit être relançable");
        let sortie = Command::new(exe)
            .arg("scenario_echeances_reports_et_abandons_sur_postgres_reel")
            .arg("--ignored")
            .env(MODE, MODE_ECHEANCE)
            .output()
            .expect("relance du binaire de test impossible");
        assert_fils_vert(&sortie, "scénario échéances PG");
        return;
    }
    let url = pg_url().expect("le fils du scénario des échéances exige PostgreSQL");
    let m = Conso::nouvelle(
        "m",
        Comportement::Mixte {
            echec_toujours: vec![1],
            report_premiere_vue: vec![2],
        },
    );
    poser_cellule_avec(
        vec![Arc::clone(&m) as Arc<dyn EventConsumer>],
        EventLimits {
            max_attempts: 2,
            retry_base_secs: 1,
            ..limites()
        },
    );
    // Case W6b : le corps du fils s'exécute **entier** dans le runtime ci-dessous — le pool
    // PostgreSQL y est créé, aucun pool ne traverse deux runtimes.
    block(async {
        let db = pg_schema_neuf(&url).await;
        inserer_evenements(&db, 3).await;
        let premier = dispatch_once(&db).await.expect("cycle 1 PostgreSQL");
        assert_eq!(
            premier,
            DispatchReport {
                delivered: 1,
                failed: 1,
                deferred: 1,
                abandoned: 0,
                purged: 0,
            },
            "un appel par événement : remise, échec, report"
        );
        assert_eq!(m.appels(), 3, "les trois événements ont été vus une fois");
        // Second cycle **avant** toute échéance : la sélection (2) ne rend rien — moitié que
        // MockDatabase ne peut pas prouver (le `WHERE` n'y est pas évalué).
        let second = dispatch_once(&db).await.expect("cycle 2 PostgreSQL");
        assert_eq!(
            second,
            DispatchReport {
                delivered: 0,
                failed: 0,
                deferred: 0,
                abandoned: 0,
                purged: 0,
            },
            "rien avant l'échéance : le filtre next_attempt_at <= maintenant est évalué"
        );
        assert_eq!(m.appels(), 3, "aucun rappel avant échéance");
        tokio::time::sleep(Duration::from_millis(2_500)).await;
        // Les deux échéances sont passées : reprise de e1 — second essai sur deux → abandon —
        // et de e2, qui était différé et réussit cette fois.
        let troisieme = dispatch_once(&db).await.expect("cycle 3 PostgreSQL");
        assert_eq!(
            troisieme,
            DispatchReport {
                delivered: 1,
                failed: 0,
                deferred: 0,
                abandoned: 1,
                purged: 0,
            },
            "e2 est remis après son report, e1 est abandonné à son dernier essai"
        );
        assert_eq!(
            ligne_de(&db, 1, "m").await,
            ("abandoned".to_string(), 2),
            "la ligne de e1 est abandonnée à attempts 2"
        );
        assert_eq!(
            ligne_de(&db, 2, "m").await,
            ("delivered".to_string(), 0),
            "la ligne de e2 est delivered à attempts 0 : un report n'est pas un essai"
        );
        // Cycle de plus : plus aucun appel (abandonné et soldé ne sont plus sélectionnés).
        let quatrieme = dispatch_once(&db).await.expect("cycle 4 PostgreSQL");
        assert_eq!(
            quatrieme,
            DispatchReport {
                delivered: 0,
                failed: 0,
                deferred: 0,
                abandoned: 0,
                purged: 0,
            },
            "une ligne soldée n'est plus jamais remise"
        );
        assert_eq!(m.appels(), 5, "deux rappels seulement, aux échéances passées");
        let _ = db.close().await;
    });
}
