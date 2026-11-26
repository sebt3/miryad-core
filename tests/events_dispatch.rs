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
    coute: Option<Duration>,
}

impl Conso {
    fn nouvelle(nom: &'static str, comportement: Comportement) -> Arc<Self> {
        Arc::new(Self {
            nom,
            comportement: Mutex::new(comportement),
            recus: Mutex::new(Vec::new()),
            tentes: Mutex::new(BTreeSet::new()),
            coute: None,
        })
    }

    fn lente(nom: &'static str, coute: Duration) -> Arc<Self> {
        Arc::new(Self {
            nom,
            comportement: Mutex::new(Comportement::Reussite),
            recus: Mutex::new(Vec::new()),
            tentes: Mutex::new(BTreeSet::new()),
            coute: Some(coute),
        })
    }

    fn recus(&self) -> Vec<i64> {
        self.recus.lock().expect("test mutex is not poisoned").clone()
    }
}

#[async_trait]
impl EventConsumer for Conso {
    fn name(&self) -> &'static str {
        self.nom
    }

    async fn handle(&self, _db: &DatabaseConnection, event: &entity::Model) -> Result<(), String> {
        if let Some(duree) = self.coute {
            std::thread::sleep(duree);
        }
        let comportement = self
            .comportement
            .lock()
            .expect("test mutex is not poisoned")
            .clone();
        let echoue = match comportement {
            Comportement::Reussite => false,
            Comportement::EchecPermanent => true,
            Comportement::EchecSurIds(ids) => ids.contains(&event.id),
            Comportement::EchecPremierAppel => {
                // Un seul et unique appel échoue : le premier du consommateur.
                self.tentes.lock().expect("test mutex is not poisoned").is_empty()
            }
        };
        self.tentes
            .lock()
            .expect("test mutex is not poisoned")
            .insert(event.id);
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
        Ok(())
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

/// Pose la cellule du processus fils avec les consommateurs donnés. Un registre de types vide
/// est légal (`./config.sdd`) : le dispatcher n'émet rien.
fn poser_cellule(consommateurs: Vec<Arc<dyn EventConsumer>>) {
    let mut config = EventsConfig::new(EventKinds::default()).with_limits(limites());
    for consommateur in consommateurs {
        config = config
            .with_consumer(consommateur)
            .expect("les consommateurs de test sont bien nommés");
    }
    configure(config).expect("première pose du processus fils : ne peut pas échouer");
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
/// du processus fils).
fn block<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime de test pour attendre dispatch_once")
        .block_on(future)
}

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
fn pg_schema_neuf(url: &str) -> DatabaseConnection {
    block(async {
        let amorçage = sea_orm::Database::connect(url).await.unwrap_or_else(|err| {
            panic!(
                "connexion PostgreSQL impossible : {}",
                scrub_url(&err.to_string(), url)
            )
        });
        let schema = format!("t_{:016x}", rand::random::<u64>());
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
        db
    })
}

/// Insère `n` événements récents, rend leurs `id` dans l'ordre.
fn inserer_evenements(db: &DatabaseConnection, n: i64) -> Vec<i64> {
    block(async {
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
    })
}

/// Insère un événement horodaté `secondes` dans le passé, rend son `id`.
fn inserer_evenement_ancien(db: &DatabaseConnection, secondes: i64) -> i64 {
    block(async {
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
    })
}

fn inserer_remise(db: &DatabaseConnection, id: i64, consommateur: &str) {
    block(async {
        db.execute_unprepared(&format!(
            "INSERT INTO \"miryad_event_deliveries\" \
             (\"event_id\", \"consumer\", \"state\", \"attempts\", \"next_attempt_at\", \"settled_at\") \
             VALUES ({id}, '{consommateur}', 'delivered', 1, now(), now())"
        ))
        .await
        .expect("l'insertion de la ligne de remise de fixture réussit");
    });
}

fn compter_remises(db: &DatabaseConnection, consommateur: &str) -> i64 {
    block(async {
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
    })
}

fn compter_evenements(db: &DatabaseConnection) -> i64 {
    block(async {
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
    })
}

/// Nombre de lignes de remise attachées à un événement donné (PG).
fn compter_remises_dun(db: &DatabaseConnection, id: i64) -> i64 {
    block(async {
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
    })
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
    let a = Conso::nouvelle("a", Comportement::Reussite);
    let b = Conso::nouvelle("b", Comportement::Reussite);
    poser_cellule(vec![
        Arc::clone(&a) as Arc<dyn EventConsumer>,
        Arc::clone(&b) as Arc<dyn EventConsumer>,
    ]);
    let db = MockDatabase::new(DbBackend::Postgres)
        .append_query_results([[ev(1), ev(2), ev(3)]])
        .append_query_results([[liv(1, "a")], [liv(2, "a")], [liv(3, "a")]])
        .append_query_results([[ev(1), ev(2), ev(3)]])
        .append_query_results([[liv(1, "b")], [liv(2, "b")], [liv(3, "b")]])
        .append_query_results([Vec::<entity::Model>::new()])
        .into_connection();
    let rapport = block(dispatch_once(&db)).expect("la remise doit réussir");
    assert_eq!(
        rapport,
        DispatchReport {
            delivered: 6,
            failed: 0,
            purged: 0
        },
        "`delivered` vaut 6 (trois événements × deux consommateurs)"
    );
    assert_eq!(a.recus(), vec![1, 2, 3], "a reçoit les trois dans l'ordre des id");
    assert_eq!(b.recus(), vec![1, 2, 3], "b reçoit les trois dans l'ordre des id");
    let statements = statements_du_log(db);
    assert_eq!(
        compte_contenant(&statements, "NOT EXISTS"),
        2,
        "deux sélection pending (une par consommateur) : {statements:?}"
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
        let db = pg_schema_neuf(&url);
        inserer_evenements(&db, 3);
        let rapport = block(dispatch_once(&db)).expect("la remise PostgreSQL doit réussir");
        assert_eq!(
            rapport,
            DispatchReport {
                delivered: 6,
                failed: 0,
                purged: 0
            },
            "PostgreSQL réel : six remises, rien de purgé"
        );
        assert_eq!(a.recus(), vec![1, 2, 3]);
        assert_eq!(b.recus(), vec![1, 2, 3]);
        assert_eq!(compter_remises(&db, "a"), 3, "trois lignes 'a' en base");
        assert_eq!(compter_remises(&db, "b"), 3, "trois lignes 'b' en base");
        let _ = block(db.close());
    } else {
        saut_pg("chaque événement est remis une fois à chaque consommateur");
    }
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
    let a = Conso::nouvelle("a", Comportement::Reussite);
    let b = Conso::nouvelle("b", Comportement::Reussite);
    poser_cellule(vec![
        Arc::clone(&a) as Arc<dyn EventConsumer>,
        Arc::clone(&b) as Arc<dyn EventConsumer>,
    ]);
    // État simulé : toutes les lignes de remise existent déjà → chaque sélection pending est vide.
    let db = MockDatabase::new(DbBackend::Postgres)
        .append_query_results([Vec::<entity::Model>::new()])
        .append_query_results([Vec::<entity::Model>::new()])
        .append_query_results([Vec::<entity::Model>::new()])
        .into_connection();
    let rapport = block(dispatch_once(&db)).expect("le second cycle doit réussir");
    assert_eq!(
        rapport,
        DispatchReport {
            delivered: 0,
            failed: 0,
            purged: 0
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
        "la sélection porte toujours la condition « sans ligne de remise » : {statements:?}"
    );
    assert_eq!(
        compte_contenant(&statements, "INSERT INTO"),
        0,
        "le second cycle n'écrit aucune ligne de remise : {statements:?}"
    );
    if let Some(url) = pg_url() {
        let db = pg_schema_neuf(&url);
        inserer_evenements(&db, 3);
        block(dispatch_once(&db)).expect("première remise PostgreSQL");
        // reset des compteurs de consommation : seul le second cycle doit être silencieux.
        {
            *a.recus.lock().expect("test mutex") = Vec::new();
            *b.recus.lock().expect("test mutex") = Vec::new();
        }
        let rapport = block(dispatch_once(&db)).expect("second cycle PostgreSQL");
        assert_eq!(
            rapport,
            DispatchReport {
                delivered: 0,
                failed: 0,
                purged: 0
            },
            "PostgreSQL réel : le second cycle ne remet rien"
        );
        assert!(a.recus().is_empty() && b.recus().is_empty());
        let _ = block(db.close());
    } else {
        saut_pg("un second cycle ne remet rien");
    }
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
    let a = Conso::nouvelle("a", Comportement::EchecPremierAppel);
    poser_cellule(vec![Arc::clone(&a) as Arc<dyn EventConsumer>]);
    let db = MockDatabase::new(DbBackend::Postgres)
        // cycle 1 : trois pending, e1 échoue → deux lignes écrites (2 et 3) ; purge vide.
        .append_query_results([[ev(1), ev(2), ev(3)]])
        .append_query_results([[liv(2, "a")], [liv(3, "a")]])
        .append_query_results([Vec::<entity::Model>::new()])
        // cycle 2 : seul e1 reste sans ligne ; réussite → une ligne ; purge vide.
        .append_query_results([[ev(1)]])
        .append_query_results([[liv(1, "a")]])
        .append_query_results([Vec::<entity::Model>::new()])
        .into_connection();
    let premier = block(dispatch_once(&db)).expect("le premier cycle doit rendre un rapport");
    assert_eq!(
        premier,
        DispatchReport {
            delivered: 2,
            failed: 1,
            purged: 0
        },
        "le premier cycle remet 2 événements, `failed` vaut 1"
    );
    let second = block(dispatch_once(&db)).expect("le second cycle doit rendre un rapport");
    assert_eq!(
        second,
        DispatchReport {
            delivered: 1,
            failed: 0,
            purged: 0
        },
        "le second cycle retente le premier et le remet"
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
        "trois lignes de remise au total, dont une seule pour l'id 1 (au cycle 2) : {statements:?}"
    );
    assert_eq!(
        statements
            .iter()
            .filter(|s| {
                s.starts_with("INSERT INTO \"miryad_event_deliveries\"") && s.contains("VALUES (1, ")
            })
            .count(),
        1,
        "la ligne de l'id 1 n'est écrite qu'une fois : {statements:?}"
    );
    if let Some(url) = pg_url() {
        let db = pg_schema_neuf(&url);
        inserer_evenements(&db, 3);
        let premier = block(dispatch_once(&db)).expect("premier cycle PostgreSQL");
        assert_eq!(
            premier,
            DispatchReport {
                delivered: 2,
                failed: 1,
                purged: 0
            },
            "PostgreSQL réel : l'échec sur le premier n'a pas bloqué les deux autres"
        );
        let second = block(dispatch_once(&db)).expect("second cycle PostgreSQL");
        assert_eq!(
            second,
            DispatchReport {
                delivered: 1,
                failed: 0,
                purged: 0
            },
            "PostgreSQL réel : le premier événement est retenté puis remis"
        );
        assert_eq!(compter_remises(&db, "a"), 3, "les trois lignes existent à la fin");
        let _ = block(db.close());
    } else {
        saut_pg("un échec ne bloque pas les autres événements");
    }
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
    let a = Conso::nouvelle("a", Comportement::EchecPermanent);
    let b = Conso::nouvelle("b", Comportement::Reussite);
    poser_cellule(vec![
        Arc::clone(&a) as Arc<dyn EventConsumer>,
        Arc::clone(&b) as Arc<dyn EventConsumer>,
    ]);
    let db = MockDatabase::new(DbBackend::Postgres)
        .append_query_results([[ev(1), ev(2), ev(3)]])
        .append_query_results([[ev(1), ev(2), ev(3)]])
        .append_query_results([[liv(1, "b")], [liv(2, "b")], [liv(3, "b")]])
        .append_query_results([Vec::<entity::Model>::new()])
        .into_connection();
    let rapport = block(dispatch_once(&db)).expect("le cycle doit rendre un rapport");
    assert_eq!(
        rapport,
        DispatchReport {
            delivered: 3,
            failed: 3,
            purged: 0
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
    assert_eq!(inserts.len(), 3, "trois lignes de remise, toutes pour b");
    assert!(
        inserts.iter().all(|s| s.contains(", 'b',")),
        "aucune ligne de remise pour a (un échec n'écrit rien) : {inserts:?}"
    );
    if let Some(url) = pg_url() {
        let db = pg_schema_neuf(&url);
        inserer_evenements(&db, 3);
        let rapport = block(dispatch_once(&db)).expect("cycle PostgreSQL");
        assert_eq!(
            rapport,
            DispatchReport {
                delivered: 3,
                failed: 3,
                purged: 0
            },
            "PostgreSQL réel : b n'est pas retenu par l'échec de a"
        );
        assert_eq!(compter_remises(&db, "b"), 3, "b a enregistré tous les événements");
        assert_eq!(compter_remises(&db, "a"), 0, "a n'a aucune ligne de remise");
        let _ = block(db.close());
    } else {
        saut_pg("un consommateur ne dépend pas de l'autre");
    }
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
    let c = Conso::nouvelle("c", Comportement::Reussite);
    poser_cellule(vec![Arc::clone(&c) as Arc<dyn EventConsumer>]);
    // Cycle 1 simulé : handle réussit, puis l'écriture de la ligne de remise échoue (crash
    // avant commit — aucune ligne de remise n'existe après coup). MockDatabase rejette l'INSERT.
    let db = MockDatabase::new(DbBackend::Postgres)
        .append_query_results([[ev(1)]])
        .append_query_errors(vec![DbErr::Query(RuntimeErr::Internal(
            "crash simulé avant la ligne de remise".to_string(),
        ))])
        // Cycle 2 : l'événement est toujours sans ligne → re-remis, écriture réussie cette fois.
        .append_query_results([[ev(1)]])
        .append_query_results([[liv(1, "c")]])
        .append_query_results([Vec::<entity::Model>::new()])
        .into_connection();
    let premier = block(dispatch_once(&db));
    assert!(
        matches!(premier, Err(EventsFailure::Db(_))),
        "la perte de l'écriture de remise atteint EventsFailure::Db, jamais une perte silencieuse : {premier:?}"
    );
    assert_eq!(c.recus(), vec![1], "handle a bien été appelé une première fois");
    let second = block(dispatch_once(&db)).expect("le second cycle doit réussir");
    assert_eq!(
        second,
        DispatchReport {
            delivered: 1,
            failed: 0,
            purged: 0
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
        assert_fils_vert(
            &relance(
                "repliques_paralleles",
                "scenario_deux_repliques_ne_remettent_pas_le_meme_evenement_en_parallele",
            ),
            "scenario deux répliques en parallèle",
        );
        return;
    }
    let url = pg_url().expect("le fils du scénario des répliques exige PostgreSQL");
    let a = Conso::lente("a", Duration::from_millis(20));
    let b = Conso::lente("b", Duration::from_millis(20));
    poser_cellule(vec![
        Arc::clone(&a) as Arc<dyn EventConsumer>,
        Arc::clone(&b) as Arc<dyn EventConsumer>,
    ]);
    let db = pg_schema_neuf(&url);
    inserer_evenements(&db, 6);
    let (r1, r2) = block_multi(async {
        let (db1, db2) = (db.clone(), db.clone());
        tokio::join!(dispatch_once(&db1), dispatch_once(&db2))
    });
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
    assert_eq!(compter_remises(&db, "a"), 6);
    assert_eq!(compter_remises(&db, "b"), 6);
    let _ = block(db.close());
}

// ============================================================================
// Scenario : la purge respecte la rétention et la remise à tous
// ============================================================================

const MODE_RETENTION: &str = "purge_retention";

fn corps_purge_retention() {
    // Les consommateurs échouent sur les ids 2 et 3 : par construction du scénario, ces
    // événements restent « non remis à tous » au moment de la purge (un événement en attente
    // n'est jamais purgé — `Must`). e1 (ancien, remis à tous par les fixtures) et e4 (récent,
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
        // phase de remise : a n'attend que e3 (e1, e2, e4 ont leur ligne 'a') ; b attend e2 et e3.
        .append_query_results([[ev_au(3, ancien)]])
        .append_query_results([[ev_au(2, ancien), ev_au(3, ancien)]])
        // phase de purge : seul e1 est à la fois ancien et remis à tous.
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
    let rapport = block(dispatch_once(&db)).expect("le cycle avec purge doit réussir");
    assert_eq!(
        rapport,
        DispatchReport {
            delivered: 0,
            failed: 3,
            purged: 1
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
    assert!(
        select.contains("EXISTS") && select.contains("miryad_event_deliveries"),
        "le candidat doit avoir une ligne de remise par consommateur (EXISTS ×2) : {select}"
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
        let db = pg_schema_neuf(&url);
        // Même construction en base réelle : e1 ancien remis à deux, e2 ancien remis à un seul,
        // e3 ancien non remis, e4 récent remis à deux. Les consommateurs échouent sur e2 et e3,
        // qui restent donc non remis à tous.
        let e1 = inserer_evenement_ancien(&db, 3_600);
        let e2 = inserer_evenement_ancien(&db, 3_600);
        let e3 = inserer_evenement_ancien(&db, 3_600);
        let e4 = inserer_evenement_ancien(&db, 0); // récent, remis à tous
        inserer_remise(&db, e1, "a");
        inserer_remise(&db, e1, "b");
        inserer_remise(&db, e2, "a");
        inserer_remise(&db, e4, "a");
        inserer_remise(&db, e4, "b");
        // e4 doit être récent : le fixture l'a horodaté à `now() - 0 s` ; les consommateurs
        // échouent précisément sur les ids des deux événements qui doivent survivre en attente.
        *a.comportement.lock().expect("test mutex is not poisoned") = Comportement::EchecSurIds(vec![e2, e3]);
        *b.comportement.lock().expect("test mutex is not poisoned") = Comportement::EchecSurIds(vec![e2, e3]);
        let rapport = block(dispatch_once(&db)).expect("cycle de purge PostgreSQL");
        assert_eq!(
            rapport.purged, 1,
            "seul l'événement ancien remis à tous est purgé"
        );
        assert_eq!(compter_evenements(&db), 3, "les trois autres restent en base");
        assert_eq!(
            compter_remises_dun(&db, e1),
            0,
            "les lignes de remise de l'événement purgé sont supprimées d'abord"
        );
        let _ = block(db.close());
    } else {
        saut_pg("la purge respecte la rétention et la remise à tous");
    }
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
    poser_cellule(Vec::new());
    let db = MockDatabase::new(DbBackend::Postgres).into_connection();
    let rapport = block(dispatch_once(&db)).expect("dispatch sans consommateur");
    assert_eq!(
        rapport,
        DispatchReport {
            delivered: 0,
            failed: 0,
            purged: 0
        },
        "sans consommateur, aucun événement n'est « remis à tous » : rien n'est purgé"
    );
    let statements = statements_du_log(db);
    assert!(
        statements.is_empty(),
        "aucun énoncé — pas même une sélection de candidats — n'est émis sans consommateur : {statements:?}"
    );
    if let Some(url) = pg_url() {
        let db = pg_schema_neuf(&url);
        inserer_evenement_ancien(&db, 3_600);
        let rapport = block(dispatch_once(&db)).expect("dispatch sans consommateur, PostgreSQL");
        assert_eq!(rapport.purged, 0, "rien n'est purgé sans consommateur configuré");
        assert_eq!(compter_evenements(&db), 1, "l'événement ancien reste en base");
        let _ = block(db.close());
    } else {
        saut_pg("sans consommateur, rien n'est purgé");
    }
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
        block(dispatcher.interval("events:dispatch")),
        Ok(Some(Duration::from_secs(7))),
        "`interval` de la clé de dispatch rend le tick posé dans la configuration"
    );
    assert_eq!(
        block(dispatcher.interval("events:autre")),
        Ok(None),
        "toute autre clé rend None : la chaîne s'arrête"
    );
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
