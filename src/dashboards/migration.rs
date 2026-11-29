//! Migration `SeaORM` interne du module `dashboards` (`src/dashboards/migration.sdd`) :
//! pose la table `miryad_dashboards` et ses deux index.
//!
//! Phase test-first : les tests des `Scenario` sont écrits avant le comportement de production.

use sea_orm_migration::prelude::*;

/// Nom de migration `SeaORM` (`src/dashboards/migration.sdd` `Must`), explicite : le
/// `DeriveMigrationName` donnerait le stem du fichier (`migration`).
const NAME: &str = "m20261124_000001_create_dashboards";

/// Migrations du module à assembler par l'hôte (`src/migration/mod.sdd`, amendement
/// `dashboards`, en fin de liste) : une seule entrée. Consommée hors `cfg(test)` par
/// `/src/migration/mod.rs` (assemblage clos, amendement 2026-11-24).
#[must_use]
pub(crate) fn migrations() -> Vec<Box<dyn sea_orm_migration::MigrationTrait>> {
    vec![Box::new(Migration)]
}

/// Migration unique du module : pose la table, puis les deux index.
struct Migration;

impl MigrationName for Migration {
    fn name(&self) -> &str {
        NAME
    }
}

#[derive(DeriveIden)]
enum Dashboard {
    #[sea_orm(iden = "miryad_dashboards")]
    Table,
    Id,
    OwnerId,
    Screen,
    Kind,
    Title,
    Body,
    CreatedAt,
    UpdatedAt,
}

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        // Table aux huit colonnes du contrat, dans l'ordre de ./entity.sdd. Aucun défaut
        // serveur : le peuplement de `created_at` et `updated_at` incombe au hook de
        // ./entity.sdd (`Must not` de la spec).
        manager
            .create_table(
                Table::create()
                    .table(Dashboard::Table)
                    .if_not_exists()
                    .col(
                        ColumnDef::new(Dashboard::Id)
                            .integer()
                            .not_null()
                            .auto_increment()
                            .primary_key(),
                    )
                    .col(ColumnDef::new(Dashboard::OwnerId).integer().not_null())
                    .col(ColumnDef::new(Dashboard::Screen).string_len(255).not_null())
                    .col(ColumnDef::new(Dashboard::Kind).string_len(32).not_null())
                    .col(ColumnDef::new(Dashboard::Title).string_len(200).not_null())
                    .col(ColumnDef::new(Dashboard::Body).json().not_null())
                    .col(
                        ColumnDef::new(Dashboard::CreatedAt)
                            .timestamp_with_time_zone()
                            .not_null(),
                    )
                    .col(
                        ColumnDef::new(Dashboard::UpdatedAt)
                            .timestamp_with_time_zone()
                            .not_null(),
                    )
                    .to_owned(),
            )
            .await?;
        // Index unique **partiel** (`Must`) : une seule personnalisation par écran et par
        // propriétaire, les tableaux `complementary` pouvant être plusieurs. La voie
        // `Index::create().unique().and_where(…)` est vérifiée au source de sea-query 1.0.2
        // (`impl ConditionalStatement for IndexCreateStatement`, `src/index/create.rs:380` ;
        // rendu `WHERE` par `prepare_filter` du constructeur Postgres,
        // `src/backend/postgres/index.rs:73`) — pas de repli `execute_unprepared`, même
        // pattern que `m20260923_000001_create_workflow_definitions`.
        manager
            .create_index(
                Index::create()
                    .unique()
                    .if_not_exists()
                    .name("uq_miryad_dashboards_owner_screen_custom")
                    .table(Dashboard::Table)
                    .col(Dashboard::OwnerId)
                    .col(Dashboard::Screen)
                    .and_where(Expr::col(Dashboard::Kind).eq("custom"))
                    .to_owned(),
            )
            .await?;
        // Index de service de la suppression par écran.
        manager
            .create_index(
                Index::create()
                    .if_not_exists()
                    .name("ix_miryad_dashboards_screen")
                    .table(Dashboard::Table)
                    .col(Dashboard::Screen)
                    .to_owned(),
            )
            .await
    }

    /// Un seul `DROP TABLE`, sans `IF EXISTS` (`Must`) : les deux index tombent avec la
    /// table.
    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .drop_table(Table::drop().table(Dashboard::Table).to_owned())
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::{Migration, migrations};
    use sea_orm::{ConnectOptions, ConnectionTrait, Database, DatabaseConnection, Statement};
    use sea_orm_migration::prelude::*;

    /// Nom de table complet (préfixe `miryad_` de `miryad-core#CON-6`), sous sa forme de
    /// sonde SQL.
    const TABLE: &str = "miryad_dashboards";

    /// Les huit colonnes du `Must`, dans l'ordre de `up`.
    const COLUMNS: [&str; 8] = [
        "id",
        "owner_id",
        "screen",
        "kind",
        "title",
        "body",
        "created_at",
        "updated_at",
    ];

    /// Les deux index du `Must`.
    const INDEXES: [&str; 2] = [
        "uq_miryad_dashboards_owner_screen_custom",
        "ix_miryad_dashboards_screen",
    ];

    // ── Scénarios contre PostgreSQL réel (`#[ignore]`, convention du banc Matrix :
    // variable `MIRYAD_TEST_PG_URL`) ──────────────────────────────────────────
    //
    // Hôte de test : PostgreSQL uniquement (DSD `miryad-core/embedding#DEC-2`, reprise par
    // `src/dashboards/migration.sdd` `Tasks`) — l'index partiel `WHERE kind = 'custom'` n'a
    // pas la même sémantique d'exécution ailleurs. Chaque test monte un schéma neuf
    // `t_<16 hex>` (pattern `src/matrix/store/test_support.rs`) pour repartir d'une base
    // vide sans gêner les autres. Le connecteur PostgreSQL vient de la dev-dependency
    // `sea-orm` (`sqlx-postgres`, `/Cargo.toml`), jamais du graphe public de la feature
    // `dashboards`.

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

    /// Ligne complète à insérer (`Scenario` d'unicité) : `body` est un JSON vide, les
    /// horodatages sont posés par le test — aucun défaut serveur dans la table.
    async fn insert_row(
        db: &DatabaseConnection,
        owner_id: i64,
        screen: &str,
        kind: &str,
    ) -> Result<(), sea_orm::DbErr> {
        db.execute_unprepared(&format!(
            "INSERT INTO {TABLE} (owner_id, screen, kind, title, body, created_at, updated_at) \
             VALUES ({owner_id}, '{screen}', '{kind}', 'titre', '{{}}', \
             '2026-11-24T00:00:00Z', '2026-11-24T00:00:00Z')"
        ))
        .await
        .map(|_| ())
    }

    /// Les index présents sur la table, interrogés via `pg_indexes`, restreinte au schéma
    /// courant (`schemaname = current_schema()` — lot 3 case C5 : sans ce filtre la sonde
    /// voit les index homonymes des schémas `t_*` résiduels d'autres tests).
    async fn index_names(db: &DatabaseConnection) -> Vec<String> {
        let rows = db
            .query_all_raw(Statement::from_string(
                db.get_database_backend(),
                format!(
                    "SELECT indexname FROM pg_indexes WHERE schemaname = current_schema() \
                     AND tablename = '{TABLE}' AND indexname = ANY(ARRAY[{}])",
                    INDEXES
                        .iter()
                        .map(|name| format!("'{name}'"))
                        .collect::<Vec<_>>()
                        .join(", ")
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

    /// Scenario « up pose la table, les colonnes et les index » :
    /// `#[ignore]` faute de PostgreSQL (`MIRYAD_TEST_PG_URL`) ; rejouer avec
    /// `MIRYAD_TEST_PG_URL=postgres://… cargo test --features dashboards -- --ignored`.
    #[tokio::test]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
    async fn up_pose_la_table_les_colonnes_et_les_index() {
        let db = pg_schema_db().await;
        let manager = SchemaManager::new(&db);
        Migration
            .up(&manager)
            .await
            .expect("up réussit sur une base PostgreSQL vide");
        assert!(
            manager
                .has_table(TABLE)
                .await
                .expect("la sonde has_table réussit"),
            "up doit poser {TABLE}"
        );
        for column in COLUMNS {
            assert!(
                manager
                    .has_column(TABLE, column)
                    .await
                    .expect("la sonde has_column réussit"),
                "la colonne {column} doit exister après up"
            );
        }
        let mut present = index_names(&db).await;
        present.sort_unstable();
        let mut expected = INDEXES.to_vec();
        expected.sort_unstable();
        assert_eq!(present, expected, "les deux index doivent exister après up");
    }

    /// Scenario « une seule personnalisation par écran et par propriétaire » :
    /// `#[ignore]` faute de PostgreSQL (`MIRYAD_TEST_PG_URL`).
    #[tokio::test]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
    async fn une_seule_personnalisation_par_ecran_et_proprietaire() {
        let db = pg_schema_db().await;
        Migration
            .up(&SchemaManager::new(&db))
            .await
            .expect("up réussit sur une base PostgreSQL vide");
        insert_row(&db, 1, "home", "custom")
            .await
            .expect("le premier custom (1, home) s'insère");
        let second = insert_row(&db, 1, "home", "custom").await;
        assert!(
            second.is_err(),
            "le second custom du même couple (owner_id, screen) doit échouer sur l'index \
             unique partiel WHERE kind = 'custom'"
        );
        insert_row(&db, 1, "home", "complementary")
            .await
            .expect("le premier complementary (1, home) s'insère");
        insert_row(&db, 1, "home", "complementary").await.expect(
            "deux complementary du même couple coexistent — l'index partiel ne \
                     contraint que les lignes custom",
        );
    }

    /// Scenario « down défait strictement » : `#[ignore]` faute de PostgreSQL
    /// (`MIRYAD_TEST_PG_URL`).
    #[tokio::test]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
    async fn down_defait_strictement() {
        let db = pg_schema_db().await;
        let manager = SchemaManager::new(&db);
        Migration
            .up(&manager)
            .await
            .expect("up réussit sur une base PostgreSQL vide");
        Migration
            .down(&manager)
            .await
            .expect("down réussit sur la table posée");
        assert!(
            !manager
                .has_table(TABLE)
                .await
                .expect("la sonde has_table réussit"),
            "down doit droppe {TABLE}"
        );
    }

    /// Scenario « up est rejouable » : `#[ignore]` faute de PostgreSQL
    /// (`MIRYAD_TEST_PG_URL`).
    #[tokio::test]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
    async fn up_est_rejouable() {
        let db = pg_schema_db().await;
        let manager = SchemaManager::new(&db);
        Migration
            .up(&manager)
            .await
            .expect("le premier up réussit sur une base PostgreSQL vide");
        Migration
            .up(&manager)
            .await
            .expect("le second up sur la table posée réussit sans modification (if_not_exists)");
        for column in COLUMNS {
            assert!(
                manager
                    .has_column(TABLE, column)
                    .await
                    .expect("la sonde has_column réussit"),
                "la colonne {column} doit subsister après le second up"
            );
        }
    }

    /// Scenario « migrations rend une entrée » : lecture du nom, sans base — test normal.
    #[test]
    fn migrations_rend_une_entree_nommee() {
        let entries = migrations();
        assert_eq!(entries.len(), 1, "migrations() doit rendre exactement une entrée");
        let entry = entries.first().expect("une entrée au moins");
        assert_eq!(
            entry.name(),
            "m20261124_000001_create_dashboards",
            "le nom de l'entrée est celui du contrat"
        );
    }
}
