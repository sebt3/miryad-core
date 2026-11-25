//! Migration `SeaORM` interne du module `events` (`src/events/migration.sdd`) :
//! pose les tables `miryad_events` et `miryad_event_deliveries` et l'index
//! `ix_miryad_events_created_at`.
//!
//! Phase test-first : les tests des `Scenario` sont écrits avant le comportement de production.

use sea_orm_migration::prelude::*;

/// Nom de migration `SeaORM` (`src/events/migration.sdd` `Must`), explicite : le
/// `DeriveMigrationName` donnerait le stem du fichier (`migration`).
const NAME: &str = "m20261124_000002_create_events";

/// Migrations du module à assembler par l'hôte (`/src/migration/mod.sdd`, en fin de liste
/// **après** les entrées `dashboards`) : une seule entrée.
///
/// `#[allow(dead_code)]` : la chaîne est morte jusqu'à la tâche `[ ]` d'assemblage de
/// `/src/migration/mod.sdd` (amendement 2026-11-24), hors du périmètre de `./migration.sdd`
/// — même forme que `../dashboards/migration.rs`.
#[allow(dead_code)]
#[must_use]
pub(crate) fn migrations() -> Vec<Box<dyn sea_orm_migration::MigrationTrait>> {
    vec![Box::new(Migration)]
}

/// Migration unique du module : pose `miryad_events` puis son index, puis
/// `miryad_event_deliveries` à clé primaire composite.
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
}

#[derive(DeriveIden)]
enum EventDelivery {
    #[sea_orm(iden = "miryad_event_deliveries")]
    Table,
    EventId,
    Consumer,
    DeliveredAt,
}

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        // Table du journal aux cinq colonnes du contrat, dans l'ordre de ./entity.sdd.
        // Aucun défaut serveur : le peuplement de `created_at` incombe à ./emit.sdd
        // (`Must` de la spec). `payload` est en `json` (`ColumnDef::json()`), jamais
        // `json_binary` (`Must not` de la spec).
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
        // Table de remise, dans l'ordre de ./delivery.sdd : **clé primaire composite**
        // (`event_id`, `consumer`) posée par un `Index::create()` rendu `primary` par
        // `TableCreateStatement::primary_key` (sea-query 1.0.2, `src/table/create.rs:250` ;
        // même idiomatisme que `src/lymaille/migration.rs`). Aucun défaut serveur :
        // `delivered_at` est posé par ./dispatch.sdd. Aucune clé étrangère (`Must not`).
        let mut statement = Table::create();
        statement
            .table(EventDelivery::Table)
            .if_not_exists()
            .col(ColumnDef::new(EventDelivery::EventId).big_integer().not_null())
            .col(ColumnDef::new(EventDelivery::Consumer).string_len(64).not_null())
            .col(
                ColumnDef::new(EventDelivery::DeliveredAt)
                    .timestamp_with_time_zone()
                    .not_null(),
            );
        let mut primary_key = Index::create();
        primary_key
            .col(EventDelivery::EventId)
            .col(EventDelivery::Consumer);
        statement.primary_key(&mut primary_key);
        manager.create_table(statement.take()).await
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

    /// Les cinq colonnes de `miryad_events` du `Must`, dans l'ordre d'`up`.
    const EVENT_COLUMNS: [&str; 5] = ["id", "kind", "scope", "payload", "created_at"];

    /// Les trois colonnes de `miryad_event_deliveries` du `Must`, dans l'ordre d'`up`.
    const DELIVERY_COLUMNS: [&str; 3] = ["event_id", "consumer", "delivered_at"];

    /// L'index unique du `Must`.
    const EVENTS_INDEX: &str = "ix_miryad_events_created_at";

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

    /// Index présents sur `miryad_events`, interrogés via `pg_indexes` (le `search_path`
    /// du pool cible le schéma de test).
    async fn index_names(db: &DatabaseConnection, table: &str) -> Vec<String> {
        let rows = db
            .query_all_raw(Statement::from_string(
                db.get_database_backend(),
                format!(
                    "SELECT indexname FROM pg_indexes WHERE tablename = '{table}' \
                     AND indexname = ANY(ARRAY['{EVENTS_INDEX}'])"
                ),
            ))
            .await
            .expect("sonde pg_indexes réussit");
        rows.iter()
            .map(|row| {
                row.try_get::<String>("", "indexname")
                    .expect("indexname est une chaîne")
            })
            .collect()
    }

    /// Ligne de remise complète (`Scenario` de la clé composite) : `delivered_at` est posé
    /// par le test — aucun défaut serveur dans la table (`Must` de ./migration.sdd).
    async fn insert_delivery(
        db: &DatabaseConnection,
        event_id: i64,
        consumer: &str,
    ) -> Result<(), sea_orm::DbErr> {
        db.execute_unprepared(&format!(
            "INSERT INTO {DELIVERIES_TABLE} (event_id, consumer, delivered_at) \
             VALUES ({event_id}, '{consumer}', '2026-11-24T00:00:00Z')"
        ))
        .await
        .map(|_| ())
    }

    /// Scenario « up pose les deux tables et l'index » :
    /// `#[ignore]` faute de PostgreSQL (`MIRYAD_TEST_PG_URL`) ; rejouer avec
    /// `MIRYAD_TEST_PG_URL=postgres://… cargo test --no-default-features --features events -- events::migration -- --ignored`.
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
        let present = index_names(&db, EVENTS_TABLE).await;
        assert_eq!(
            present,
            vec![EVENTS_INDEX.to_string()],
            "l'index {EVENTS_INDEX} doit exister sur {EVENTS_TABLE} après up"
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
