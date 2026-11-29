//! Migrations `SeaORM` internes du module `triggers` (`src/triggers/migration.sdd`) :
//! la première pose la table `miryad_workflow_triggers` et ses deux index
//! (`uq_..._owner_name` unique, `ix_..._source` de service) ; la seconde (amendement
//! 2026-11-26, DSD `DEC-7`) pose la table des tirs `miryad_trigger_firings` à clé primaire
//! composite et son index de service. Aucun défaut serveur, aucune clé étrangère : le
//! peuplement des horodatages incombe aux hooks de `./entity.rs`.

use sea_orm_migration::prelude::*;

/// Nom de migration `SeaORM` (`src/triggers/migration.sdd` `Must`), explicite : le
/// `DeriveMigrationName` donnerait le stem du fichier (`migration`).
const NAME: &str = "m20261124_000003_create_triggers";

/// Nom de la seconde migration (`Must` amendé 2026-11-26, DSD `DEC-7`), explicite pour la
/// même raison que `NAME`.
const FIRINGS_NAME: &str = "m20261127_000001_create_trigger_firings";

/// Migrations du module à assembler par l'hôte (`/src/migration/mod.sdd`, en fin de liste
/// **après** les entrées `events`) : deux entrées dans l'ordre du contrat (amendement
/// 2026-11-26, DSD `DEC-7`).
#[must_use]
pub(crate) fn migrations() -> Vec<Box<dyn sea_orm_migration::MigrationTrait>> {
    vec![Box::new(Migration), Box::new(MigrationFirings)]
}

/// Première migration du module : pose `miryad_workflow_triggers` puis ses deux index.
struct Migration;

impl MigrationName for Migration {
    fn name(&self) -> &str {
        NAME
    }
}

#[derive(DeriveIden)]
enum WorkflowTrigger {
    #[sea_orm(iden = "miryad_workflow_triggers")]
    Table,
    Id,
    OwnerId,
    Name,
    Enabled,
    SourceKind,
    IntervalSecs,
    EventKind,
    ScopePrefix,
    WorkflowName,
    Vars,
    CreatedAt,
    UpdatedAt,
}

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        // Table des liaisons de données aux douze colonnes du contrat, dans l'ordre de
        // ./entity.sdd. Aucun défaut serveur : le peuplement de `created_at`/`updated_at`
        // incombe aux hooks de ./entity.sdd (`Must` de la spec). `vars` est en `json`
        // (`ColumnDef::json()`), jamais `jsonb` (`Must not` de la spec).
        manager
            .create_table(
                Table::create()
                    .table(WorkflowTrigger::Table)
                    .if_not_exists()
                    .col(
                        ColumnDef::new(WorkflowTrigger::Id)
                            .integer()
                            .not_null()
                            .auto_increment()
                            .primary_key(),
                    )
                    .col(ColumnDef::new(WorkflowTrigger::OwnerId).integer().not_null())
                    .col(ColumnDef::new(WorkflowTrigger::Name).string_len(128).not_null())
                    .col(ColumnDef::new(WorkflowTrigger::Enabled).boolean().not_null())
                    .col(
                        ColumnDef::new(WorkflowTrigger::SourceKind)
                            .string_len(16)
                            .not_null(),
                    )
                    .col(ColumnDef::new(WorkflowTrigger::IntervalSecs).big_integer())
                    .col(ColumnDef::new(WorkflowTrigger::EventKind).string_len(128))
                    .col(ColumnDef::new(WorkflowTrigger::ScopePrefix).string_len(255))
                    .col(
                        ColumnDef::new(WorkflowTrigger::WorkflowName)
                            .string_len(128)
                            .not_null(),
                    )
                    .col(ColumnDef::new(WorkflowTrigger::Vars).json().not_null())
                    .col(
                        ColumnDef::new(WorkflowTrigger::CreatedAt)
                            .timestamp_with_time_zone()
                            .not_null(),
                    )
                    .col(
                        ColumnDef::new(WorkflowTrigger::UpdatedAt)
                            .timestamp_with_time_zone()
                            .not_null(),
                    )
                    .to_owned(),
            )
            .await?;
        // Nom unique par propriétaire — la contrainte vit ici, jamais dans la colonne
        // (même convention que `miryad_workflow_definitions`).
        manager
            .create_index(
                Index::create()
                    .if_not_exists()
                    .unique()
                    .name("uq_miryad_workflow_triggers_owner_name")
                    .table(WorkflowTrigger::Table)
                    .col(WorkflowTrigger::OwnerId)
                    .col(WorkflowTrigger::Name)
                    .to_owned(),
            )
            .await?;
        // Index de service : recherche des liaisons d'un type d'événement donné (tir de
        // ./consumer.sdd) et balayage des liaisons horaires actives.
        manager
            .create_index(
                Index::create()
                    .if_not_exists()
                    .name("ix_miryad_workflow_triggers_source")
                    .table(WorkflowTrigger::Table)
                    .col(WorkflowTrigger::SourceKind)
                    .col(WorkflowTrigger::EventKind)
                    .to_owned(),
            )
            .await
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        // Un seul `DROP TABLE`, sans `IF EXISTS` : la remontée d'une table absente est une
        // erreur (`Must` de ./migration.sdd) ; les deux index tombent avec la table.
        manager
            .drop_table(Table::drop().table(WorkflowTrigger::Table).to_owned())
            .await
    }
}

/// Seconde migration du module (amendement 2026-11-26, DSD `DEC-7`) : pose la table des
/// tirs `miryad_trigger_firings` puis son index de service.
struct MigrationFirings;

impl MigrationName for MigrationFirings {
    fn name(&self) -> &str {
        FIRINGS_NAME
    }
}

#[derive(DeriveIden)]
enum TriggerFiring {
    #[sea_orm(iden = "miryad_trigger_firings")]
    Table,
    BindingId,
    EventId,
    FiredAt,
}

#[async_trait::async_trait]
impl MigrationTrait for MigrationFirings {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        // Table des tirs aux trois colonnes du contrat amendé, dans l'ordre de
        // ./firing.sdd : **clé primaire composite** (`binding_id`, `event_id`) posée par un
        // `Index::create()` rendu `primary` par `TableCreateStatement::primary_key` (sea-query
        // 1.0.2, `src/table/create.rs:250` ; même idiomatisme que
        // `../events/migration.rs`). Aucun défaut serveur : `fired_at` est porté par
        // ./consumer.sdd. Aucune clé étrangère, pas de `jsonb` (`Must not` de la spec).
        let mut statement = Table::create();
        statement
            .table(TriggerFiring::Table)
            .if_not_exists()
            .col(ColumnDef::new(TriggerFiring::BindingId).integer().not_null())
            .col(ColumnDef::new(TriggerFiring::EventId).big_integer().not_null())
            .col(
                ColumnDef::new(TriggerFiring::FiredAt)
                    .timestamp_with_time_zone()
                    .not_null(),
            );
        let mut primary_key = Index::create();
        primary_key
            .col(TriggerFiring::BindingId)
            .col(TriggerFiring::EventId);
        statement.primary_key(&mut primary_key);
        manager.create_table(statement.take()).await?;
        // Index de service : balayage des tirs d'une liaison donnés, la cadence de 10 s de
        // ./schedule.sdd.
        manager
            .create_index(
                Index::create()
                    .if_not_exists()
                    .name("ix_miryad_trigger_firings_binding")
                    .table(TriggerFiring::Table)
                    .col(TriggerFiring::BindingId)
                    .col(TriggerFiring::FiredAt)
                    .to_owned(),
            )
            .await
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        // Un seul `DROP TABLE`, sans `IF EXISTS` (`Must` amendé de ./migration.sdd) :
        // l'index tombe avec la table ; aucune autre table touchée (`Must not`).
        manager
            .drop_table(Table::drop().table(TriggerFiring::Table).to_owned())
            .await
    }
}

#[cfg(test)]
mod tests {
    use sea_orm::{ConnectOptions, ConnectionTrait, Database, DatabaseConnection, Statement};
    use sea_orm_migration::prelude::*;

    /// Scenario « up pose la table et les index » : la table du `Must` et ses deux index.
    const TRIGGERS_TABLE: &str = "miryad_workflow_triggers";

    /// Les douze colonnes de `miryad_workflow_triggers` du `Must`, dans l'ordre d'`up`.
    const TRIGGER_COLUMNS: [&str; 12] = [
        "id",
        "owner_id",
        "name",
        "enabled",
        "source_kind",
        "interval_secs",
        "event_kind",
        "scope_prefix",
        "workflow_name",
        "vars",
        "created_at",
        "updated_at",
    ];

    /// Les deux index du `Must`.
    const TRIGGER_INDEXES: [&str; 2] = [
        "uq_miryad_workflow_triggers_owner_name",
        "ix_miryad_workflow_triggers_source",
    ];

    /// Table des tirs de la seconde migration (amendement 2026-11-26, DSD `DEC-7`).
    const FIRINGS_TABLE: &str = "miryad_trigger_firings";

    /// Les trois colonnes de `miryad_trigger_firings` du `Must` amendé, dans l'ordre d'`up`.
    const FIRING_COLUMNS: [&str; 3] = ["binding_id", "event_id", "fired_at"];

    /// L'index de service de la table des tirs (amendement 2026-11-26).
    const FIRINGS_INDEXES: [&str; 1] = ["ix_miryad_trigger_firings_binding"];

    // ── Scénarios contre PostgreSQL réel (`#[ignore]`, convention du banc : variable
    // `MIRYAD_TEST_PG_URL`, pattern de `../events/migration.rs`) ─────────────────────
    //
    // Hôte de test : PostgreSQL uniquement (portée reprise de `../events/migration.sdd` et
    // `../dashboards/migration.sdd` — index unique et `DROP TABLE` sans `IF EXISTS` ne se
    // prouvent que là). Chaque test monte un schéma neuf `t_<16 hex>` pour repartir d'une
    // base vide sans gêner les autres. Le connecteur PostgreSQL vient de la dépendance
    // `sea-orm` du graphe `db` (`sqlx-postgres`, `/Cargo.toml`), jamais d'une dépendance de
    // la feature `triggers`.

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
    /// puis un pool dont le `search_path` est ce schéma.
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

    /// Index présents sur `miryad_workflow_triggers`, interrogés via `pg_indexes`, restreinte
    /// au schéma courant (`schemaname = current_schema()` — lot 3 case C5 : sans ce filtre la
    /// sonde voit les index homonymes des schémas `t_*` résiduels d'autres tests).
    async fn index_names(db: &DatabaseConnection) -> Vec<String> {
        let rows = db
            .query_all_raw(Statement::from_string(
                db.get_database_backend(),
                format!(
                    "SELECT indexname FROM pg_indexes WHERE schemaname = current_schema() \
                     AND tablename = '{TRIGGERS_TABLE}' \
                     AND indexname = ANY(ARRAY['{}','{}']) ORDER BY indexname",
                    TRIGGER_INDEXES[0], TRIGGER_INDEXES[1]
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

    /// Index présents sur `miryad_trigger_firings`, interrogés via `pg_indexes`, restreinte
    /// au schéma courant (`schemaname = current_schema()` — lot 3 case C5), (amendement
    /// 2026-11-26).
    async fn firings_index_names(db: &DatabaseConnection) -> Vec<String> {
        let rows = db
            .query_all_raw(Statement::from_string(
                db.get_database_backend(),
                format!(
                    "SELECT indexname FROM pg_indexes WHERE schemaname = current_schema() \
                     AND tablename = '{FIRINGS_TABLE}' \
                     AND indexname = ANY(ARRAY['{}']) ORDER BY indexname",
                    FIRINGS_INDEXES.join("','")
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

    /// Colonnes de la clé primaire de `miryad_trigger_firings`, dans l'ordre de la contrainte
    /// (`information_schema`, amendement 2026-11-26), restreinte au schéma courant
    /// (`tc.table_schema = current_schema()` — lot 3 case C5 : la jointure `kcu` est alignée
    /// sur `tc` par `table_schema`, donc le filtre sur `tc` borne aussi `kcu`).
    async fn firings_primary_key_columns(db: &DatabaseConnection) -> Vec<String> {
        let rows = db
            .query_all_raw(Statement::from_string(
                db.get_database_backend(),
                "SELECT kcu.column_name FROM information_schema.table_constraints tc \
                 JOIN information_schema.key_column_usage kcu \
                   ON tc.constraint_name = kcu.constraint_name \
                  AND tc.table_schema = kcu.table_schema \
                 WHERE tc.table_schema = current_schema() \
                   AND tc.table_name = 'miryad_trigger_firings' \
                   AND tc.constraint_type = 'PRIMARY KEY' \
                 ORDER BY kcu.ordinal_position"
                    .to_string(),
            ))
            .await
            .expect("sonde information_schema réussit");
        rows.iter()
            .map(|row| {
                row.try_get::<String>("", "column_name")
                    .expect("column_name est une chaîne")
            })
            .collect()
    }

    /// Ligne complète de la table, sans `id` (auto-incrémenté) ni défaut serveur : les
    /// horodatages sont portés par l'`INSERT` — le peuplement incombe aux hooks d'entity.
    fn insert_ligne(owner_id: i32, name: &str) -> String {
        format!(
            "INSERT INTO {TRIGGERS_TABLE} \
             (owner_id, name, enabled, source_kind, workflow_name, vars, created_at, updated_at) \
             VALUES ({owner_id}, '{name}', true, 'schedule', 'ma-def', '{{}}', \
             '2026-11-24T00:00:00Z', '2026-11-24T00:00:00Z')"
        )
    }

    /// Scenario « up pose la table et les index » :
    /// `#[ignore]` faute de PostgreSQL (`MIRYAD_TEST_PG_URL`) ; rejouer avec
    /// `MIRYAD_TEST_PG_URL=postgres://… cargo test --no-default-features --features triggers -- --ignored triggers::migration`.
    #[tokio::test]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
    async fn up_pose_la_table_et_les_index() {
        let db = pg_schema_db().await;
        let manager = SchemaManager::new(&db);
        super::Migration
            .up(&manager)
            .await
            .expect("up réussit sur une base PostgreSQL vide");
        assert!(
            manager
                .has_table(TRIGGERS_TABLE)
                .await
                .expect("la sonde has_table réussit"),
            "up doit poser {TRIGGERS_TABLE}"
        );
        for column in TRIGGER_COLUMNS {
            assert!(
                manager
                    .has_column(TRIGGERS_TABLE, column)
                    .await
                    .expect("la sonde has_column réussit"),
                "la colonne {column} de {TRIGGERS_TABLE} doit exister après up"
            );
        }
        let present = index_names(&db).await;
        // La sonde rend les noms triés (`ORDER BY indexname`, d'abord `ix_…` puis `uq_…`) :
        // comparer dans le même ordre, l'attendu suit l'ordre de déclaration du contrat.
        let mut expected = TRIGGER_INDEXES.into_iter().map(String::from).collect::<Vec<_>>();
        expected.sort_unstable();
        assert_eq!(
            present, expected,
            "les deux index doivent exister sur {TRIGGERS_TABLE} après up"
        );
    }

    /// Scenario « le nom est unique par propriétaire » :
    /// `#[ignore]` faute de PostgreSQL (`MIRYAD_TEST_PG_URL`).
    #[tokio::test]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
    async fn le_nom_est_unique_proprietaire_par_proprietaire() {
        let db = pg_schema_db().await;
        super::Migration
            .up(&SchemaManager::new(&db))
            .await
            .expect("up réussit sur une base PostgreSQL vide");
        db.execute_unprepared(&insert_ligne(1, "veil"))
            .await
            .expect("la première liaison (1, veil) s'insère");
        let seconde = db.execute_unprepared(&insert_ligne(1, "veil")).await;
        assert!(
            seconde.is_err(),
            "la seconde liaison du même (owner_id, name) doit échouer sur l'index unique"
        );
        db.execute_unprepared(&insert_ligne(2, "veil"))
            .await
            .expect("deux propriétaires peuvent porter le même nom");
    }

    /// Scenario « down défait strictement » :
    /// `#[ignore]` faute de PostgreSQL (`MIRYAD_TEST_PG_URL`).
    #[tokio::test]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
    async fn down_defait_strictement() {
        let db = pg_schema_db().await;
        let manager = SchemaManager::new(&db);
        super::Migration
            .up(&manager)
            .await
            .expect("up réussit sur une base PostgreSQL vide");
        super::Migration
            .down(&manager)
            .await
            .expect("down réussit sur la table posée");
        assert!(
            !manager
                .has_table(TRIGGERS_TABLE)
                .await
                .expect("la sonde has_table réussit"),
            "down doit droppe {TRIGGERS_TABLE}"
        );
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
            .expect("le second up sur la table posée réussit sans modification (if_not_exists)");
        for column in TRIGGER_COLUMNS {
            assert!(
                manager
                    .has_column(TRIGGERS_TABLE, column)
                    .await
                    .expect("la sonde has_column réussit"),
                "la colonne {column} doit subsister après le second up"
            );
        }
    }

    /// Scenario « la table des tirs est posée et défaite » (amendement 2026-11-26, DSD
    /// `DEC-7`) : la première migration appliquée, la seconde pose `miryad_trigger_firings`
    /// (trois colonnes, clé composite, index de service), puis son `down` la retire sans
    /// toucher `miryad_workflow_triggers`.
    /// `#[ignore]` faute de PostgreSQL (`MIRYAD_TEST_PG_URL`) ; rejouer avec
    /// `MIRYAD_TEST_PG_URL=postgres://… cargo test --no-default-features --features triggers -- --ignored triggers::migration`.
    #[tokio::test]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
    async fn la_table_des_tirs_est_posee_et_defaite() {
        let db = pg_schema_db().await;
        let manager = SchemaManager::new(&db);
        let entries = super::migrations();
        let first = entries
            .first()
            .expect("la première entrée de migrations() est présente");
        let second = entries
            .get(1)
            .expect("migrations() rend une seconde entrée (`Must` amendé de ./migration.sdd)");
        first
            .up(&manager)
            .await
            .expect("la première migration s'applique sur une base PostgreSQL vide");
        second
            .up(&manager)
            .await
            .expect("le up de la seconde pose miryad_trigger_firings");
        assert!(
            manager
                .has_table(FIRINGS_TABLE)
                .await
                .expect("la sonde has_table réussit"),
            "le up de la seconde migration doit poser {FIRINGS_TABLE}"
        );
        for column in FIRING_COLUMNS {
            assert!(
                manager
                    .has_column(FIRINGS_TABLE, column)
                    .await
                    .expect("la sonde has_column réussit"),
                "la colonne {column} de {FIRINGS_TABLE} doit exister après up"
            );
        }
        assert_eq!(
            firings_primary_key_columns(&db).await,
            vec!["binding_id".to_string(), "event_id".to_string()],
            "la clé primaire composite de {FIRINGS_TABLE} est (binding_id, event_id)"
        );
        assert_eq!(
            firings_index_names(&db).await,
            FIRINGS_INDEXES.into_iter().map(String::from).collect::<Vec<_>>(),
            "l'index ix_miryad_trigger_firings_binding doit exister sur {FIRINGS_TABLE} après up"
        );
        second
            .down(&manager)
            .await
            .expect("le down de la seconde migration réussit sur la table posée");
        assert!(
            !manager
                .has_table(FIRINGS_TABLE)
                .await
                .expect("la sonde has_table réussit"),
            "le down de la seconde migration doit dropper {FIRINGS_TABLE}"
        );
        assert!(
            manager
                .has_table(TRIGGERS_TABLE)
                .await
                .expect("la sonde has_table réussit"),
            "le down de la seconde migration ne touche pas {TRIGGERS_TABLE}"
        );
    }

    /// Le `Must` du registre amendé (2026-11-26, DSD `DEC-7`), verrou sans base — test
    /// normal. (`./migration.sdd` ne porte pas de `Scenario` pour ce point, la consigne de
    /// cycle demande le « test du registre nommé en lib » — même forme que
    /// `../events/migration.rs`.)
    #[test]
    fn migrations_rend_deux_entrees_nommees() {
        let entries = super::migrations();
        assert_eq!(
            entries.len(),
            2,
            "migrations() doit rendre exactement deux entrées (`Must` amendé de ./migration.sdd)"
        );
        let names: Vec<&str> = entries.iter().map(|entry| entry.name()).collect();
        assert_eq!(
            names,
            [
                "m20261124_000003_create_triggers",
                "m20261127_000001_create_trigger_firings",
            ],
            "les deux noms du contrat, dans l'ordre"
        );
    }
}
