//! Migration `SeaORM` interne du module `events` (`src/events/migration.sdd`) :
//! pose les tables `miryad_events` (avec l'index `ix_miryad_events_created_at` et l'index
//! unique `uq_miryad_events_dedup_key`) et `miryad_event_deliveries` (avec l'index
//! `ix_miryad_event_deliveries_due`).
//!
//! Phase test-first : les tests des `Scenario` sont écrits avant le comportement de production.

use sea_orm_migration::prelude::*;

/// Nom de migration `SeaORM` (`src/events/migration.sdd` `Must`), explicite : le
/// `DeriveMigrationName` donnerait le stem du fichier (`migration`).
const NAME: &str = "m20261124_000002_create_events";

/// Migrations du module à assembler par l'hôte (`/src/migration/mod.sdd`, en fin de liste
/// **après** les entrées `dashboards`) : une seule entrée.
///
/// Consommée par le `Migrator` de `/src/migration/mod.rs` sous `#[cfg(feature = "events")]`
/// (amendement 2026-11-24) : la feature gate de l'appelant est celle de ce module, l'item n'est
/// donc jamais mort.
#[must_use]
pub(crate) fn migrations() -> Vec<Box<dyn sea_orm_migration::MigrationTrait>> {
    vec![Box::new(Migration)]
}

/// Migration unique du module : pose `miryad_events` puis ses deux index, puis
/// `miryad_event_deliveries` à clé primaire composite puis son index.
struct Migration;

impl MigrationName for Migration {
    fn name(&self) -> &str {
        NAME
    }
}

#[derive(DeriveIden)]
enum Event {
    #[sea_orm(iden = "miryad_events")]
    Table,
    Id,
    Kind,
    Scope,
    Payload,
    CreatedAt,
    DedupKey,
}

#[derive(DeriveIden)]
enum EventDelivery {
    #[sea_orm(iden = "miryad_event_deliveries")]
    Table,
    EventId,
    Consumer,
    State,
    Attempts,
    NextAttemptAt,
    SettledAt,
}

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        // Table du journal aux six colonnes du contrat amendé (2026-11-26), dans l'ordre de
        // ./entity.sdd. Aucun défaut serveur : le peuplement de `created_at` et `dedup_key`
        // incombe à ./emit.sdd (`Must` de la spec). `payload` est en `json`
        // (`ColumnDef::json()`), jamais `json_binary` (`Must not` de la spec).
        manager
            .create_table(
                Table::create()
                    .table(Event::Table)
                    .if_not_exists()
                    .col(
                        ColumnDef::new(Event::Id)
                            .big_integer()
                            .not_null()
                            .auto_increment()
                            .primary_key(),
                    )
                    .col(ColumnDef::new(Event::Kind).string_len(128).not_null())
                    .col(ColumnDef::new(Event::Scope).string_len(255).not_null())
                    .col(ColumnDef::new(Event::Payload).json().not_null())
                    .col(
                        ColumnDef::new(Event::CreatedAt)
                            .timestamp_with_time_zone()
                            .not_null(),
                    )
                    .col(ColumnDef::new(Event::DedupKey).string_len(255).null())
                    .to_owned(),
            )
            .await?;
        // Index de service de la purge et des lectures par fenêtre de temps.
        manager
            .create_index(
                Index::create()
                    .if_not_exists()
                    .name("ix_miryad_events_created_at")
                    .table(Event::Table)
                    .col(Event::CreatedAt)
                    .to_owned(),
            )
            .await?;
        // Index **unique** de déduplication (`Must` amendé, DSD `events#FR-8`) : les
        // `NULL` (événements sans clé) n'y créent jamais de conflit, PostgreSQL les admet
        // en plusieurs exemplaires.
        manager
            .create_index(
                Index::create()
                    .unique()
                    .if_not_exists()
                    .name("uq_miryad_events_dedup_key")
                    .table(Event::Table)
                    .col(Event::DedupKey)
                    .to_owned(),
            )
            .await?;
        // Table de remise, dans l'ordre de ./delivery.sdd amendé (2026-11-26) : **clé
        // primaire composite** (`event_id`, `consumer`) posée par un `Index::create()` rendu
        // `primary` par `TableCreateStatement::primary_key` (sea-query 1.0.2,
        // `src/table/create.rs:250` ; même idiomatisme que `src/lymaille/migration.rs`).
        // Aucun défaut serveur : `state`, `attempts`, `next_attempt_at` et `settled_at` sont
        // posés par ./dispatch.sdd. Aucune clé étrangère (`Must not`).
        let mut statement = Table::create();
        statement
            .table(EventDelivery::Table)
            .if_not_exists()
            .col(ColumnDef::new(EventDelivery::EventId).big_integer().not_null())
            .col(ColumnDef::new(EventDelivery::Consumer).string_len(64).not_null())
            .col(ColumnDef::new(EventDelivery::State).string_len(16).not_null())
            .col(ColumnDef::new(EventDelivery::Attempts).integer().not_null())
            .col(
                ColumnDef::new(EventDelivery::NextAttemptAt)
                    .timestamp_with_time_zone()
                    .not_null(),
            )
            .col(
                ColumnDef::new(EventDelivery::SettledAt)
                    .timestamp_with_time_zone()
                    .null(),
            );
        let mut primary_key = Index::create();
        primary_key
            .col(EventDelivery::EventId)
            .col(EventDelivery::Consumer);
        statement.primary_key(&mut primary_key);
        manager.create_table(statement.take()).await?;
        // Index de service de la sélection des remises à reprendre (`Must` amendé).
        manager
            .create_index(
                Index::create()
                    .if_not_exists()
                    .name("ix_miryad_event_deliveries_due")
                    .table(EventDelivery::Table)
                    .col(EventDelivery::Consumer)
                    .col(EventDelivery::State)
                    .col(EventDelivery::NextAttemptAt)
                    .to_owned(),
            )
            .await
    }

    /// Deux `DROP TABLE` dans l'ordre inverse de `up` — remises puis journal — sans
    /// `IF EXISTS` (`Must`) : la purge de ./dispatch.sdd supprime les deux tables
    /// explicitement et dans l'ordre, sans clé étrangère entre elles (`Must not`).
    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .drop_table(Table::drop().table(EventDelivery::Table).to_owned())
            .await?;
        manager
            .drop_table(Table::drop().table(Event::Table).to_owned())
            .await
    }
}

#[cfg(test)]
mod tests {
    use sea_orm::{ConnectOptions, ConnectionTrait, Database, DatabaseConnection, Statement};
    use sea_orm_migration::prelude::*;

    /// Scenario « up pose les deux tables et l'index » : les deux tables du `Must`, sous
    /// leur forme de sonde SQL (préfixe `miryad_` de `miryad-core#CON-6`).
    const EVENTS_TABLE: &str = "miryad_events";
    const DELIVERIES_TABLE: &str = "miryad_event_deliveries";

    /// Les six colonnes de `miryad_events` du `Must` amendé (2026-11-26), dans l'ordre d'`up`.
    const EVENT_COLUMNS: [&str; 6] = ["id", "kind", "scope", "payload", "created_at", "dedup_key"];

    /// Les six colonnes de `miryad_event_deliveries` du `Must` amendé (2026-11-26), dans
    /// l'ordre d'`up` — `delivered_at` n'existe plus.
    const DELIVERY_COLUMNS: [&str; 6] = [
        "event_id",
        "consumer",
        "state",
        "attempts",
        "next_attempt_at",
        "settled_at",
    ];

    /// Les deux index de `miryad_events` du `Must` amendé.
    const EVENTS_INDEXES: [&str; 2] = ["ix_miryad_events_created_at", "uq_miryad_events_dedup_key"];

    /// L'index de `miryad_event_deliveries` du `Must` amendé.
    const DELIVERIES_INDEXES: [&str; 1] = ["ix_miryad_event_deliveries_due"];

    // ── Scénarios contre PostgreSQL réel (`#[ignore]`, convention du banc : variable
    // `MIRYAD_TEST_PG_URL`, pattern de `src/dashboards/migration.rs`) ──────────────────
    //
    // Hôte de test : PostgreSQL uniquement (question de portée des tests SQLite reprise de
    // `../dashboards/migration.sdd` — purge en deux temps et `DROP TABLE` sans `IF EXISTS`
    // ne se prouvent que là). Chaque test monte un schéma neuf `t_<16 hex>` (pattern
    // `src/matrix/store/test_support.rs`) pour repartir d'une base vide sans gêner les
    // autres. Le connecteur PostgreSQL vient de la dépendance `sea-orm` du graphe `db`
    // (`sqlx-postgres`, `/Cargo.toml`), jamais d'une dépendance de la feature `events`.

    /// Variable d'environnement portant l'URL PostgreSQL de test (jamais affichée).
    const PG_URL_VAR: &str = "MIRYAD_TEST_PG_URL";

    fn pg_url() -> Option<String> {
        std::env::var(PG_URL_VAR).ok().filter(|v| !v.is_empty())
    }

    /// Les messages d'échec ne contiennent jamais l'URL (elle porte un mot de passe) :
    /// l'`DbErr` d'origine est écarté, pas affiché.
    fn scrub_url(text: &str, url: &str) -> String {
        text.replace(url, "<url>")
    }

    /// Base neuve d'un test : un schéma `t_<16 hex>` créé via une connexion d'amorçage,
    /// puis un pool dont le `search_path` est ce schéma. Les schémas créés restent : la
    /// base de test est jetable.
    async fn pg_schema_db() -> DatabaseConnection {
        let url = pg_url().expect("MIRYAD_TEST_PG_URL posée pour ce test");
        let boot = Database::connect(url.as_str()).await.unwrap_or_else(|err| {
            panic!(
                "connexion PostgreSQL impossible : {}",
                scrub_url(&err.to_string(), &url)
            )
        });
        let schema = format!("t_{:016x}", rand::random::<u64>());
        boot.execute_unprepared(&format!("CREATE SCHEMA \"{schema}\""))
            .await
            .unwrap_or_else(|err| {
                panic!(
                    "création du schéma de test impossible : {}",
                    scrub_url(&err.to_string(), &url)
                )
            });
        boot.close().await.unwrap_or_else(|err| {
            panic!(
                "fermeture de l'amorçage impossible : {}",
                scrub_url(&err.to_string(), &url)
            )
        });
        let mut opts = ConnectOptions::new(url.clone());
        opts.set_schema_search_path(schema);
        Database::connect(opts).await.unwrap_or_else(|err| {
            panic!(
                "pool sur le schéma de test impossible : {}",
                scrub_url(&err.to_string(), &url)
            )
        })
    }

    /// Index présents sur `table`, interrogés via `pg_indexes`, restreinte au schéma courant
    /// (`schemaname = current_schema()` — lot 3 case C5 : sans ce filtre la sonde voit les
    /// index homonymes des schémas `t_*` résiduels d'autres tests).
    async fn index_names(db: &DatabaseConnection, table: &str, expected: &[&str]) -> Vec<String> {
        let list = expected
            .iter()
            .map(|name| format!("'{name}'"))
            .collect::<Vec<_>>()
            .join(", ");
        let rows = db
            .query_all_raw(Statement::from_string(
                db.get_database_backend(),
                format!(
                    "SELECT indexname FROM pg_indexes WHERE schemaname = current_schema() \
                     AND tablename = '{table}' AND indexname = ANY(ARRAY[{list}])"
                ),
            ))
            .await
            .expect("sonde pg_indexes réussit");
        let mut names: Vec<String> = rows
            .iter()
            .map(|row| {
                row.try_get::<String>("", "indexname")
                    .expect("indexname est une chaîne")
            })
            .collect();
        names.sort_unstable();
        names
    }

    /// Ligne de remise complète (`Scenario` de la clé composite) : `settled_at` est laissé
    /// `NULL` (ligne `pending`) — aucun défaut serveur dans la table (`Must` amendé de
    /// ./migration.sdd, 2026-11-26).
    async fn insert_delivery(
        db: &DatabaseConnection,
        event_id: i64,
        consumer: &str,
    ) -> Result<(), sea_orm::DbErr> {
        db.execute_unprepared(&format!(
            "INSERT INTO {DELIVERIES_TABLE} (event_id, consumer, state, attempts, next_attempt_at) \
             VALUES ({event_id}, '{consumer}', 'pending', 0, '2026-11-24T00:00:00Z')"
        ))
        .await
        .map(|_| ())
    }

    /// Ligne d'événement (`Scenario` de la clé de déduplication) : `dedup_key` est posé à
    /// `NULL` ou à la clé donnée ; aucun défaut serveur (`Must` de ./migration.sdd).
    async fn insert_event(db: &DatabaseConnection, dedup_key: Option<&str>) -> Result<(), sea_orm::DbErr> {
        let key = dedup_key.map_or_else(|| "NULL".to_string(), |k| format!("'{k}'"));
        db.execute_unprepared(&format!(
            "INSERT INTO {EVENTS_TABLE} (kind, scope, payload, created_at, dedup_key) \
             VALUES ('test.event', 'scope/1', '{{}}', '2026-11-24T00:00:00Z', {key})"
        ))
        .await
        .map(|_| ())
    }

    /// Scenario « up pose les deux tables et l'index » :
    /// `#[ignore]` faute de PostgreSQL (`MIRYAD_TEST_PG_URL`) ; rejouer avec
    /// `MIRYAD_TEST_PG_URL=postgres://… cargo test --no-default-features --features events -- --ignored events::migration`.
    #[tokio::test]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
    async fn up_pose_les_deux_tables_et_l_index() {
        let db = pg_schema_db().await;
        let manager = SchemaManager::new(&db);
        super::Migration
            .up(&manager)
            .await
            .expect("up réussit sur une base PostgreSQL vide");
        for table in [EVENTS_TABLE, DELIVERIES_TABLE] {
            assert!(
                manager
                    .has_table(table)
                    .await
                    .expect("la sonde has_table réussit"),
                "up doit poser {table}"
            );
        }
        for column in EVENT_COLUMNS {
            assert!(
                manager
                    .has_column(EVENTS_TABLE, column)
                    .await
                    .expect("la sonde has_column réussit"),
                "la colonne {column} de {EVENTS_TABLE} doit exister après up"
            );
        }
        for column in DELIVERY_COLUMNS {
            assert!(
                manager
                    .has_column(DELIVERIES_TABLE, column)
                    .await
                    .expect("la sonde has_column réussit"),
                "la colonne {column} de {DELIVERIES_TABLE} doit exister après up"
            );
        }
        let present = index_names(&db, EVENTS_TABLE, &EVENTS_INDEXES).await;
        let mut expected = EVENTS_INDEXES
            .iter()
            .map(|name| (*name).to_string())
            .collect::<Vec<_>>();
        expected.sort_unstable();
        assert_eq!(
            present, expected,
            "les deux index {EVENTS_INDEXES:?} doivent exister sur {EVENTS_TABLE} après up"
        );
        let present = index_names(&db, DELIVERIES_TABLE, &DELIVERIES_INDEXES).await;
        let mut expected = DELIVERIES_INDEXES
            .iter()
            .map(|name| (*name).to_string())
            .collect::<Vec<_>>();
        expected.sort_unstable();
        assert_eq!(
            present, expected,
            "l'index {DELIVERIES_INDEXES:?} doit exister sur {DELIVERIES_TABLE} après up"
        );
    }

    /// Scenario « la clé de remise est composite » :
    /// `#[ignore]` faute de PostgreSQL (`MIRYAD_TEST_PG_URL`).
    #[tokio::test]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
    async fn la_cle_de_remise_est_composite() {
        let db = pg_schema_db().await;
        super::Migration
            .up(&SchemaManager::new(&db))
            .await
            .expect("up réussit sur une base PostgreSQL vide");
        insert_delivery(&db, 1, "notifications")
            .await
            .expect("la première remise (1, notifications) s'insère");
        let second = insert_delivery(&db, 1, "notifications").await;
        assert!(
            second.is_err(),
            "la seconde remise du même couple (event_id, consumer) doit échouer sur la clé \
             primaire composite"
        );
        insert_delivery(&db, 1, "triggers")
            .await
            .expect("deux consommateurs différents pour un même événement sont acceptés");
    }

    /// Scenario « down défait dans l'ordre » :
    /// `#[ignore]` faute de PostgreSQL (`MIRYAD_TEST_PG_URL`).
    #[tokio::test]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
    async fn down_defait_dans_l_ordre() {
        let db = pg_schema_db().await;
        let manager = SchemaManager::new(&db);
        super::Migration
            .up(&manager)
            .await
            .expect("up réussit sur une base PostgreSQL vide");
        super::Migration
            .down(&manager)
            .await
            .expect("down réussit sur les tables posées");
        for table in [EVENTS_TABLE, DELIVERIES_TABLE] {
            assert!(
                !manager
                    .has_table(table)
                    .await
                    .expect("la sonde has_table réussit"),
                "down doit droppe {table}"
            );
        }
    }

    /// Scenario « up est rejouable » :
    /// `#[ignore]` faute de PostgreSQL (`MIRYAD_TEST_PG_URL`).
    #[tokio::test]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
    async fn up_est_rejouable() {
        let db = pg_schema_db().await;
        let manager = SchemaManager::new(&db);
        super::Migration
            .up(&manager)
            .await
            .expect("le premier up réussit sur une base PostgreSQL vide");
        super::Migration
            .up(&manager)
            .await
            .expect("le second up sur les tables posées réussit sans modification (if_not_exists)");
        for column in EVENT_COLUMNS {
            assert!(
                manager
                    .has_column(EVENTS_TABLE, column)
                    .await
                    .expect("la sonde has_column réussit"),
                "la colonne {column} doit subsister après le second up"
            );
        }
        for column in DELIVERY_COLUMNS {
            assert!(
                manager
                    .has_column(DELIVERIES_TABLE, column)
                    .await
                    .expect("la sonde has_column réussit"),
                "la colonne {column} doit subsister après le second up"
            );
        }
    }

    /// Scenario « la clé de déduplication est unique mais facultative » :
    /// `#[ignore]` faute de PostgreSQL (`MIRYAD_TEST_PG_URL`) ; rejouer avec
    /// `MIRYAD_TEST_PG_URL=postgres://… cargo test --no-default-features --features events -- --ignored events::migration`.
    #[tokio::test]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
    async fn la_cle_de_deduplication_est_unique_mais_facultative() {
        let db = pg_schema_db().await;
        super::Migration
            .up(&SchemaManager::new(&db))
            .await
            .expect("up réussit sur une base PostgreSQL vide");
        insert_event(&db, None)
            .await
            .expect("le premier événement sans `dedup_key` est accepté");
        insert_event(&db, None).await.expect(
            "le second événement sans `dedup_key` est accepté — les `NULL` ne \
                     créent jamais de conflit sur l'index unique",
        );
        insert_event(&db, Some("dup-1"))
            .await
            .expect("le premier événement porteur d'un `dedup_key` est accepté");
        let fourth = insert_event(&db, Some("dup-1")).await;
        assert!(
            fourth.is_err(),
            "le quatrième événement, de même `dedup_key`, doit échouer sur l'index unique \
             uq_miryad_events_dedup_key"
        );
    }

    /// Le `Must` du registre, verrou sans base — test normal. (`./migration.sdd` ne porte
    /// pas de `Scenario` pour ce point, contrairement à `../dashboards/migration.sdd` ;
    /// le test nomme le `Must` directement, cf. la consigne de cycle « la partie
    /// compilable/registre est testable en lib ».)
    #[test]
    fn migrations_rend_une_entree_nommee() {
        let entries = super::migrations();
        assert_eq!(
            entries.len(),
            1,
            "migrations() doit rendre exactement une entrée (`Must` de ./migration.sdd)"
        );
        let entry = entries.first().expect("une entrée au moins");
        assert_eq!(
            entry.name(),
            "m20261124_000002_create_events",
            "le nom de l'entrée est celui du contrat"
        );
    }
}
