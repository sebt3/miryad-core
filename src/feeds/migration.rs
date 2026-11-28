//! Migration `SeaORM` interne du module `feeds` (`src/feeds/migration.sdd`) : pose les quatre
//! tables `miryad_feeds`, `miryad_feeds_subscriptions`, `miryad_feeds_entries` et
//! `miryad_feeds_entry_states` (DSD `miryad-core/feeds`, `FR-2`, préfixe `miryad_feeds`).
//!
//! Phase test-first : les tests des `Scenario` sont écrits avant le comportement de production.

use sea_orm_migration::prelude::*;

/// Nom de migration `SeaORM` (`src/feeds/migration.sdd` `Must`), explicite : le
/// `DeriveMigrationName` donnerait le stem du fichier (`migration`).
const NAME: &str = "m20261129_000001_create_feeds";

/// Migrations du module à assembler par l'hôte (`/src/migration/mod.sdd`, case F3 du lot 2,
/// en fin de liste) : une seule entrée.
// allow autorisé par ./migration.sdd (Tasks) : appelant posé à la case F3 du lot 2
// (chaînage dans /src/migration/mod.rs)
#[allow(dead_code)]
#[must_use]
pub(crate) fn migrations() -> Vec<Box<dyn sea_orm_migration::MigrationTrait>> {
    vec![Box::new(Migration)]
}

/// Migration unique du module : pose les quatre tables et leurs index dans l'ordre du `Must`.
struct Migration;

impl MigrationName for Migration {
    fn name(&self) -> &str {
        NAME
    }
}

#[derive(DeriveIden)]
enum Feed {
    #[sea_orm(iden = "miryad_feeds")]
    Table,
    Id,
    UrlHash,
    Url,
    Title,
    Etag,
    LastModified,
    LastFetchedAt,
    LastSuccessAt,
    NextFetchAt,
    CreatedAt,
    FailureCount,
}

#[derive(DeriveIden)]
enum FeedSubscription {
    #[sea_orm(iden = "miryad_feeds_subscriptions")]
    Table,
    Id,
    UserId,
    FeedId,
    CreatedAt,
}

#[derive(DeriveIden)]
enum FeedEntry {
    #[sea_orm(iden = "miryad_feeds_entries")]
    Table,
    Id,
    FeedId,
    Identity,
    Title,
    Link,
    Summary,
    Content,
    Author,
    PublishedAt,
    UpdatedAt,
    FetchedAt,
}

#[derive(DeriveIden)]
enum FeedEntryState {
    #[sea_orm(iden = "miryad_feeds_entry_states")]
    Table,
    UserId,
    EntryId,
    ReadAt,
    LikedAt,
}

/// Pose `miryad_feeds` (onze colonnes du contrat, dans l'ordre du `Must`) puis ses deux index.
/// Aucun défaut serveur : les horodatages et le compteur sont portés par les specs sœurs.
/// Aucune clé étrangère (`Must not`, DSD `feeds`). Extraction hors de `up` pour la limite
/// `too_many_lines` du harnais (`tooling.sdd`), comportement strictement inchangé.
async fn create_feeds(manager: &SchemaManager<'_>) -> Result<(), DbErr> {
    manager
        .create_table(
            Table::create()
                .table(Feed::Table)
                .if_not_exists()
                .col(
                    ColumnDef::new(Feed::Id)
                        .integer()
                        .not_null()
                        .auto_increment()
                        .primary_key(),
                )
                .col(ColumnDef::new(Feed::UrlHash).string_len(64).not_null())
                .col(ColumnDef::new(Feed::Url).text().not_null())
                .col(ColumnDef::new(Feed::Title).string_len(1024).null())
                .col(ColumnDef::new(Feed::Etag).string_len(1024).null())
                .col(ColumnDef::new(Feed::LastModified).string_len(128).null())
                .col(
                    ColumnDef::new(Feed::LastFetchedAt)
                        .timestamp_with_time_zone()
                        .null(),
                )
                .col(
                    ColumnDef::new(Feed::LastSuccessAt)
                        .timestamp_with_time_zone()
                        .null(),
                )
                .col(
                    ColumnDef::new(Feed::NextFetchAt)
                        .timestamp_with_time_zone()
                        .not_null(),
                )
                .col(
                    ColumnDef::new(Feed::CreatedAt)
                        .timestamp_with_time_zone()
                        .not_null(),
                )
                .col(ColumnDef::new(Feed::FailureCount).integer().not_null())
                .to_owned(),
        )
        .await?;
    // Index **unique** de déduplication par URL normalisée (`Must`).
    manager
        .create_index(
            Index::create()
                .unique()
                .if_not_exists()
                .name("uq_miryad_feeds_url_hash")
                .table(Feed::Table)
                .col(Feed::UrlHash)
                .to_owned(),
        )
        .await?;
    // Index de service de la file de récupération (`next_fetch_at` gardé).
    manager
        .create_index(
            Index::create()
                .if_not_exists()
                .name("ix_miryad_feeds_next_fetch_at")
                .table(Feed::Table)
                .col(Feed::NextFetchAt)
                .to_owned(),
        )
        .await
}

/// Pose `miryad_feeds_subscriptions` (quatre colonnes du contrat, dans l'ordre du `Must`) puis
/// ses deux index. Aucun défaut serveur, aucune clé étrangère (`Must not`). Extraction hors de
/// `up` pour la limite `too_many_lines` du harnais, comportement strictement inchangé.
async fn create_feeds_subscriptions(manager: &SchemaManager<'_>) -> Result<(), DbErr> {
    manager
        .create_table(
            Table::create()
                .table(FeedSubscription::Table)
                .if_not_exists()
                .col(
                    ColumnDef::new(FeedSubscription::Id)
                        .integer()
                        .not_null()
                        .auto_increment()
                        .primary_key(),
                )
                .col(ColumnDef::new(FeedSubscription::UserId).integer().not_null())
                .col(ColumnDef::new(FeedSubscription::FeedId).integer().not_null())
                .col(
                    ColumnDef::new(FeedSubscription::CreatedAt)
                        .timestamp_with_time_zone()
                        .not_null(),
                )
                .to_owned(),
        )
        .await?;
    // Index **unique** : un abonnement par utilisateur et par flux (`Must`).
    manager
        .create_index(
            Index::create()
                .unique()
                .if_not_exists()
                .name("uq_miryad_feeds_subscriptions")
                .table(FeedSubscription::Table)
                .col(FeedSubscription::UserId)
                .col(FeedSubscription::FeedId)
                .to_owned(),
        )
        .await?;
    // Index de service : lecteurs d'une même page d'abonnés d'un flux.
    manager
        .create_index(
            Index::create()
                .if_not_exists()
                .name("ix_miryad_feeds_subscriptions_feed")
                .table(FeedSubscription::Table)
                .col(FeedSubscription::FeedId)
                .to_owned(),
        )
        .await
}

/// Pose `miryad_feeds_entries` (onze colonnes du contrat, dans l'ordre du `Must` : `id` en
/// `big_integer`, contrairement aux `id` entiers des deux premières tables) puis ses deux index.
/// Aucun défaut serveur, aucune clé étrangère (`Must not`). Extraction hors de `up` pour la
/// limite `too_many_lines` du harnais, comportement strictement inchangé.
async fn create_feeds_entries(manager: &SchemaManager<'_>) -> Result<(), DbErr> {
    manager
        .create_table(
            Table::create()
                .table(FeedEntry::Table)
                .if_not_exists()
                .col(
                    ColumnDef::new(FeedEntry::Id)
                        .big_integer()
                        .not_null()
                        .auto_increment()
                        .primary_key(),
                )
                .col(ColumnDef::new(FeedEntry::FeedId).integer().not_null())
                .col(ColumnDef::new(FeedEntry::Identity).string_len(64).not_null())
                .col(ColumnDef::new(FeedEntry::Title).text().null())
                .col(ColumnDef::new(FeedEntry::Link).text().null())
                .col(ColumnDef::new(FeedEntry::Summary).text().null())
                .col(ColumnDef::new(FeedEntry::Content).text().null())
                .col(ColumnDef::new(FeedEntry::Author).string_len(512).null())
                .col(
                    ColumnDef::new(FeedEntry::PublishedAt)
                        .timestamp_with_time_zone()
                        .null(),
                )
                .col(
                    ColumnDef::new(FeedEntry::UpdatedAt)
                        .timestamp_with_time_zone()
                        .null(),
                )
                .col(
                    ColumnDef::new(FeedEntry::FetchedAt)
                        .timestamp_with_time_zone()
                        .not_null(),
                )
                .to_owned(),
        )
        .await?;
    // Index **unique** de dédoublonnage : une entrée par flux et par identité (`Must`).
    manager
        .create_index(
            Index::create()
                .unique()
                .if_not_exists()
                .name("uq_miryad_feeds_entries_identity")
                .table(FeedEntry::Table)
                .col(FeedEntry::FeedId)
                .col(FeedEntry::Identity)
                .to_owned(),
        )
        .await?;
    // Index de service : parcours d'un flux par ordre d'entrée (`feed_id`, `id`).
    manager
        .create_index(
            Index::create()
                .if_not_exists()
                .name("ix_miryad_feeds_entries_feed")
                .table(FeedEntry::Table)
                .col(FeedEntry::FeedId)
                .col(FeedEntry::Id)
                .to_owned(),
        )
        .await
}

/// Pose `miryad_feeds_entry_states` (quatre colonnes du contrat, dans l'ordre du `Must`) puis
/// son index : **clé primaire composite** (`user_id`, `entry_id`) posée par un `Index::create()`
/// rendu `primary` par `TableCreateStatement::primary_key` (sea-query 1.0.2 ; même idiomatisme
/// que `../triggers/migration.rs`). Aucun défaut serveur, aucune clé étrangère (`Must not`).
/// Extraction hors de `up` pour la limite `too_many_lines` du harnais, comportement strictement
/// inchangé.
async fn create_feeds_entry_states(manager: &SchemaManager<'_>) -> Result<(), DbErr> {
    let mut statement = Table::create();
    statement
        .table(FeedEntryState::Table)
        .if_not_exists()
        .col(ColumnDef::new(FeedEntryState::UserId).integer().not_null())
        .col(ColumnDef::new(FeedEntryState::EntryId).big_integer().not_null())
        .col(
            ColumnDef::new(FeedEntryState::ReadAt)
                .timestamp_with_time_zone()
                .null(),
        )
        .col(
            ColumnDef::new(FeedEntryState::LikedAt)
                .timestamp_with_time_zone()
                .null(),
        );
    let mut primary_key = Index::create();
    primary_key
        .col(FeedEntryState::UserId)
        .col(FeedEntryState::EntryId);
    statement.primary_key(&mut primary_key);
    manager.create_table(statement.take()).await?;
    // Index de service : agrégation des états d'une entrée donnée.
    manager
        .create_index(
            Index::create()
                .if_not_exists()
                .name("ix_miryad_feeds_entry_states_entry")
                .table(FeedEntryState::Table)
                .col(FeedEntryState::EntryId)
                .to_owned(),
        )
        .await
}

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    /// Pose les quatre tables et leurs sept index dans l'ordre du `Must` : une fonction par
    /// table (limite `too_many_lines` du harnais).
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        create_feeds(manager).await?;
        create_feeds_subscriptions(manager).await?;
        create_feeds_entries(manager).await?;
        create_feeds_entry_states(manager).await
    }

    /// Quatre `DROP TABLE` dans l'ordre inverse de `up` — états, entrées, abonnements, flux —
    /// sans `IF EXISTS` (`Must`) : aucune clé étrangère entre les tables (`Must not`).
    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .drop_table(Table::drop().table(FeedEntryState::Table).to_owned())
            .await?;
        manager
            .drop_table(Table::drop().table(FeedEntry::Table).to_owned())
            .await?;
        manager
            .drop_table(Table::drop().table(FeedSubscription::Table).to_owned())
            .await?;
        manager
            .drop_table(Table::drop().table(Feed::Table).to_owned())
            .await
    }
}

#[cfg(test)]
mod tests {
    use sea_orm::{ConnectOptions, ConnectionTrait, Database, DatabaseConnection};
    use sea_orm_migration::prelude::*;

    /// Nom de la table des flux (préfixe `miryad_feeds` de DSD `feeds` `FR-2`), sous sa forme
    /// de sonde SQL.
    const FEEDS_TABLE: &str = "miryad_feeds";

    /// Nom de la table des abonnements, sous sa forme de sonde SQL.
    const SUBSCRIPTIONS_TABLE: &str = "miryad_feeds_subscriptions";

    /// Nom de la table des entrées, sous sa forme de sonde SQL.
    const ENTRIES_TABLE: &str = "miryad_feeds_entries";

    /// Nom de la table des états d'entrée par utilisateur, sous sa forme de sonde SQL.
    const ENTRY_STATES_TABLE: &str = "miryad_feeds_entry_states";

    /// Les onze colonnes de `miryad_feeds` du `Must`, dans l'ordre d'`up`.
    const FEED_COLUMNS: [&str; 11] = [
        "id",
        "url_hash",
        "url",
        "title",
        "etag",
        "last_modified",
        "last_fetched_at",
        "last_success_at",
        "next_fetch_at",
        "created_at",
        "failure_count",
    ];

    /// Les quatre colonnes de `miryad_feeds_subscriptions` du `Must`, dans l'ordre d'`up`.
    const SUBSCRIPTION_COLUMNS: [&str; 4] = ["id", "user_id", "feed_id", "created_at"];

    /// Les onze colonnes de `miryad_feeds_entries` du `Must`, dans l'ordre d'`up`.
    const ENTRY_COLUMNS: [&str; 11] = [
        "id",
        "feed_id",
        "identity",
        "title",
        "link",
        "summary",
        "content",
        "author",
        "published_at",
        "updated_at",
        "fetched_at",
    ];

    /// Les quatre colonnes de `miryad_feeds_entry_states` du `Must`, dans l'ordre d'`up`.
    const ENTRY_STATE_COLUMNS: [&str; 4] = ["user_id", "entry_id", "read_at", "liked_at"];

    // ── Scénarios sur SQLite en mémoire (consigne de la case F2 : migration seule, pas le
    // Migrator complet — la migration n'est pas encore chaînée dans /src/migration/mod.rs, case F3) ─
    //
    // Le `Scenario` « up pose les quatre tables et leurs unicités » est « Given une base SQLite
    // vide » : c'est l'hôte contractuel de cette spec, même patron que
    // `../notifications/migration.rs`. Une seule connexion (pattern `tests/matrix_live.rs`) :
    // sinon chaque connexion du pool verrait sa propre base mémoire.

    /// Base SQLite en mémoire vide, une seule connexion.
    async fn fresh_db() -> DatabaseConnection {
        let mut opts = ConnectOptions::new("sqlite::memory:");
        opts.max_connections(1).min_connections(1);
        Database::connect(opts)
            .await
            .expect("base SQLite mémoire ouverte")
    }

    /// Ligne de flux (`Scenario` de l'unicité) : l'horodatage et le compteur sont posés par le
    /// test — aucun défaut serveur dans la table (`Must` de ./migration.sdd). Deux lignes de
    /// même `url_hash` mais d'URL distincte ne sont refusées que par
    /// `uq_miryad_feeds_url_hash`.
    async fn insert_feed(db: &DatabaseConnection, url_hash: &str, url: &str) -> Result<(), sea_orm::DbErr> {
        db.execute_unprepared(&format!(
            "INSERT INTO {FEEDS_TABLE} (url_hash, url, next_fetch_at, created_at, failure_count) \
             VALUES ('{url_hash}', '{url}', '2026-11-29T00:00:00Z', '2026-11-29T00:00:00Z', 0)"
        ))
        .await
        .map(|_| ())
    }

    /// Ligne d'abonnement (`Scenario` de l'unicité) : `created_at` est posé par le test, aucun
    /// défaut serveur (`Must` de ./migration.sdd).
    async fn insert_subscription(
        db: &DatabaseConnection,
        user_id: i64,
        feed_id: i64,
    ) -> Result<(), sea_orm::DbErr> {
        db.execute_unprepared(&format!(
            "INSERT INTO {SUBSCRIPTIONS_TABLE} (user_id, feed_id, created_at) \
             VALUES ({user_id}, {feed_id}, '2026-11-29T00:00:00Z')"
        ))
        .await
        .map(|_| ())
    }

    /// Ligne d'entrée (`Scenario` de l'unicité) : `fetched_at` est posé par le test, aucun
    /// défaut serveur (`Must` de ./migration.sdd).
    async fn insert_entry(
        db: &DatabaseConnection,
        feed_id: i64,
        identity: &str,
    ) -> Result<(), sea_orm::DbErr> {
        db.execute_unprepared(&format!(
            "INSERT INTO {ENTRIES_TABLE} (feed_id, identity, fetched_at) \
             VALUES ({feed_id}, '{identity}', '2026-11-29T00:00:00Z')"
        ))
        .await
        .map(|_| ())
    }

    /// Ligne d'état d'entrée (`Scenario` de l'unicité) : les horodatages de lecture et d'aimé
    /// sont laissés `NULL` ; l'unicité est portée par la clé primaire composée
    /// (`user_id`, `entry_id`) (`Must` de ./migration.sdd). Aucune clé étrangère : `entry_id`
    /// est une valeur quelconque (`Must not`).
    async fn insert_entry_state(
        db: &DatabaseConnection,
        user_id: i64,
        entry_id: i64,
    ) -> Result<(), sea_orm::DbErr> {
        db.execute_unprepared(&format!(
            "INSERT INTO {ENTRY_STATES_TABLE} (user_id, entry_id) VALUES ({user_id}, {entry_id})"
        ))
        .await
        .map(|_| ())
    }

    /// Scenario « le registre rend une entrée nommée » : lecture du nom, sans base.
    #[test]
    fn le_registre_rend_une_entree_nommee() {
        let entries = super::migrations();
        assert_eq!(
            entries.len(),
            1,
            "migrations() doit rendre exactement une entrée (`Must` de ./migration.sdd)"
        );
        let entry = entries.first().expect("une entrée au moins");
        assert_eq!(
            entry.name(),
            "m20261129_000001_create_feeds",
            "le nom de l'entrée est celui du contrat"
        );
    }

    /// Scenario « up pose les quatre tables et leurs unicités » : `up` sur une base SQLite vide,
    /// sondes de tables et de colonnes, puis quatre doublons refusés.
    #[tokio::test]
    async fn up_pose_les_quatre_tables_et_leurs_unicites() {
        let db = fresh_db().await;
        let manager = SchemaManager::new(&db);
        super::Migration
            .up(&manager)
            .await
            .expect("up réussit sur une base SQLite vide");
        for table in [
            FEEDS_TABLE,
            SUBSCRIPTIONS_TABLE,
            ENTRIES_TABLE,
            ENTRY_STATES_TABLE,
        ] {
            assert!(
                manager
                    .has_table(table)
                    .await
                    .expect("la sonde has_table réussit"),
                "up doit poser {table}"
            );
        }
        for column in FEED_COLUMNS {
            assert!(
                manager
                    .has_column(FEEDS_TABLE, column)
                    .await
                    .expect("la sonde has_column réussit"),
                "la colonne {column} de {FEEDS_TABLE} doit exister après up"
            );
        }
        for column in SUBSCRIPTION_COLUMNS {
            assert!(
                manager
                    .has_column(SUBSCRIPTIONS_TABLE, column)
                    .await
                    .expect("la sonde has_column réussit"),
                "la colonne {column} de {SUBSCRIPTIONS_TABLE} doit exister après up"
            );
        }
        for column in ENTRY_COLUMNS {
            assert!(
                manager
                    .has_column(ENTRIES_TABLE, column)
                    .await
                    .expect("la sonde has_column réussit"),
                "la colonne {column} de {ENTRIES_TABLE} doit exister après up"
            );
        }
        for column in ENTRY_STATE_COLUMNS {
            assert!(
                manager
                    .has_column(ENTRY_STATES_TABLE, column)
                    .await
                    .expect("la sonde has_column réussit"),
                "la colonne {column} de {ENTRY_STATES_TABLE} doit exister après up"
            );
        }
        // Unicité d'URL : même empreinte, URL distincte — seul
        // `uq_miryad_feeds_url_hash` peut refuser la seconde ligne.
        insert_feed(&db, "hash-dedoublon", "https://example.org/a.xml")
            .await
            .expect("le premier flux (hash-dedoublon) s'insère");
        let second_feed = insert_feed(&db, "hash-dedoublon", "https://example.org/b.xml").await;
        assert!(
            second_feed.is_err(),
            "le second flux de même url_hash doit échouer sur l'index unique \
             uq_miryad_feeds_url_hash"
        );
        // Unicité d'abonnement : un abonnement par utilisateur et par flux.
        insert_subscription(&db, 1, 100)
            .await
            .expect("le premier abonnement (1, 100) s'insère");
        let second_subscription = insert_subscription(&db, 1, 100).await;
        assert!(
            second_subscription.is_err(),
            "le second abonnement du même couple (user_id, feed_id) doit échouer sur l'index \
             unique uq_miryad_feeds_subscriptions"
        );
        // Unicité d'identité d'entrée : une entrée par flux et par identité.
        insert_entry(&db, 100, "urn:uuid:dedoublon")
            .await
            .expect("la première entrée (100, urn:uuid:dedoublon) s'insère");
        let second_entry = insert_entry(&db, 100, "urn:uuid:dedoublon").await;
        assert!(
            second_entry.is_err(),
            "la seconde entrée du même couple (feed_id, identity) doit échouer sur l'index \
             unique uq_miryad_feeds_entries_identity"
        );
        // Unicité d'état : un état par utilisateur et par entrée, porté par la clé primaire
        // composée.
        insert_entry_state(&db, 1, 500)
            .await
            .expect("le premier état (1, 500) s'insère");
        let second_state = insert_entry_state(&db, 1, 500).await;
        assert!(
            second_state.is_err(),
            "le second état du même couple (user_id, entry_id) doit échouer sur la clé primaire \
             composée de {ENTRY_STATES_TABLE}"
        );
    }

    /// Scenario « down défait et up se rejoue » : les quatre tables disparaissent sous `down`,
    /// `up` les repose.
    #[tokio::test]
    async fn down_defait_et_up_se_rejoue() {
        let db = fresh_db().await;
        let manager = SchemaManager::new(&db);
        super::Migration
            .up(&manager)
            .await
            .expect("up réussit sur une base SQLite vide");
        super::Migration
            .down(&manager)
            .await
            .expect("down réussit sur les tables posées");
        for table in [
            FEEDS_TABLE,
            SUBSCRIPTIONS_TABLE,
            ENTRIES_TABLE,
            ENTRY_STATES_TABLE,
        ] {
            assert!(
                !manager
                    .has_table(table)
                    .await
                    .expect("la sonde has_table réussit"),
                "down ne doit laisser aucune trace de {table}"
            );
        }
        super::Migration
            .up(&manager)
            .await
            .expect("up se rejoue après down");
        for table in [
            FEEDS_TABLE,
            SUBSCRIPTIONS_TABLE,
            ENTRIES_TABLE,
            ENTRY_STATES_TABLE,
        ] {
            assert!(
                manager
                    .has_table(table)
                    .await
                    .expect("la sonde has_table réussit"),
                "le second up doit reposer {table}"
            );
        }
    }
}
