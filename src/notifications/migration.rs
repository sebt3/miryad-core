//! Migration `SeaORM` interne du module `notifications` (`src/notifications/migration.sdd`) :
//! pose les tables `miryad_notifications` (avec l'index unique `uq_miryad_notifications_user_event`,
//! l'index `ix_miryad_notifications_inbox` et l'index `ix_miryad_notifications_created_at`) et
//! `miryad_notification_mutes` (avec l'index unique `uq_miryad_notification_mutes`).
//!
//! Phase test-first : les tests des `Scenario` sont écrits avant le comportement de production.

use sea_orm_migration::prelude::*;

/// Nom de migration `SeaORM` (`src/notifications/migration.sdd` `Must`), explicite : le
/// `DeriveMigrationName` donnerait le stem du fichier (`migration`).
const NAME: &str = "m20261128_000001_create_notifications";

/// Migrations du module à assembler par l'hôte (`/src/migration/mod.sdd`, case N3 du lot 2,
/// en fin de liste **après** les entrées `triggers`) : une seule entrée.
// allow autorisé par ./migration.sdd (Tasks) : appelant posé à la case N3 du lot 2
#[allow(dead_code)]
#[must_use]
pub(crate) fn migrations() -> Vec<Box<dyn sea_orm_migration::MigrationTrait>> {
    vec![Box::new(Migration)]
}

/// Migration unique du module : pose `miryad_notifications` puis ses trois index, puis
/// `miryad_notification_mutes` puis son index unique.
struct Migration;

impl MigrationName for Migration {
    fn name(&self) -> &str {
        NAME
    }
}

#[derive(DeriveIden)]
enum Notification {
    #[sea_orm(iden = "miryad_notifications")]
    Table,
    Id,
    UserId,
    EventId,
    Kind,
    Scope,
    Payload,
    CreatedAt,
    ReadAt,
}

#[derive(DeriveIden)]
enum NotificationMute {
    #[sea_orm(iden = "miryad_notification_mutes")]
    Table,
    Id,
    UserId,
    Kind,
    Scope,
}

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        // Table des notifications aux huit colonnes du contrat, dans l'ordre de ./entity.sdd.
        // Aucun défaut serveur : le peuplement de `created_at` et de `read_at` incombe aux
        // specs sœurs (`Must` de la spec). `payload` est en `json` (`ColumnDef::json()`),
        // jamais `json_binary` (`Must` de la spec).
        manager
            .create_table(
                Table::create()
                    .table(Notification::Table)
                    .if_not_exists()
                    .col(
                        ColumnDef::new(Notification::Id)
                            .big_integer()
                            .not_null()
                            .auto_increment()
                            .primary_key(),
                    )
                    .col(ColumnDef::new(Notification::UserId).integer().not_null())
                    .col(ColumnDef::new(Notification::EventId).big_integer().not_null())
                    .col(ColumnDef::new(Notification::Kind).string_len(128).not_null())
                    .col(ColumnDef::new(Notification::Scope).string_len(255).not_null())
                    .col(ColumnDef::new(Notification::Payload).json().not_null())
                    .col(
                        ColumnDef::new(Notification::CreatedAt)
                            .timestamp_with_time_zone()
                            .not_null(),
                    )
                    .col(
                        ColumnDef::new(Notification::ReadAt)
                            .timestamp_with_time_zone()
                            .null(),
                    )
                    .to_owned(),
            )
            .await?;
        // Index **unique** d'idempotence d'inbox : une notification par utilisateur et par
        // ligne du journal (`Must`).
        manager
            .create_index(
                Index::create()
                    .unique()
                    .if_not_exists()
                    .name("uq_miryad_notifications_user_event")
                    .table(Notification::Table)
                    .col(Notification::UserId)
                    .col(Notification::EventId)
                    .to_owned(),
            )
            .await?;
        // Index de service de la lecture d'inbox (portée, non-lues, typage).
        manager
            .create_index(
                Index::create()
                    .if_not_exists()
                    .name("ix_miryad_notifications_inbox")
                    .table(Notification::Table)
                    .col(Notification::UserId)
                    .col(Notification::ReadAt)
                    .col(Notification::Kind)
                    .col(Notification::Scope)
                    .to_owned(),
            )
            .await?;
        // Index de service des lectures par fenêtre de temps.
        manager
            .create_index(
                Index::create()
                    .if_not_exists()
                    .name("ix_miryad_notifications_created_at")
                    .table(Notification::Table)
                    .col(Notification::CreatedAt)
                    .to_owned(),
            )
            .await?;
        // Table des coupures, dans l'ordre de ./mute.sdd : la chaîne vide de `scope` vaut
        // « toutes les portées » (`Must`). Aucun défaut serveur, aucune clé étrangère
        // (`Must not`, DSD `DEC-5`).
        manager
            .create_table(
                Table::create()
                    .table(NotificationMute::Table)
                    .if_not_exists()
                    .col(
                        ColumnDef::new(NotificationMute::Id)
                            .integer()
                            .not_null()
                            .auto_increment()
                            .primary_key(),
                    )
                    .col(ColumnDef::new(NotificationMute::UserId).integer().not_null())
                    .col(ColumnDef::new(NotificationMute::Kind).string_len(128).not_null())
                    .col(ColumnDef::new(NotificationMute::Scope).string_len(255).not_null())
                    .to_owned(),
            )
            .await?;
        // Index **unique** : une coupure par utilisateur, type et portée (`Must`).
        manager
            .create_index(
                Index::create()
                    .unique()
                    .if_not_exists()
                    .name("uq_miryad_notification_mutes")
                    .table(NotificationMute::Table)
                    .col(NotificationMute::UserId)
                    .col(NotificationMute::Kind)
                    .col(NotificationMute::Scope)
                    .to_owned(),
            )
            .await
    }

    /// Deux `DROP TABLE` dans l'ordre inverse de `up` — coupures puis notifications — sans
    /// `IF EXISTS` (`Must`) : aucune clé étrangère entre les deux tables (`Must not`).
    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .drop_table(Table::drop().table(NotificationMute::Table).to_owned())
            .await?;
        manager
            .drop_table(Table::drop().table(Notification::Table).to_owned())
            .await
    }
}

#[cfg(test)]
mod tests {
    use sea_orm::{ConnectOptions, ConnectionTrait, Database, DatabaseConnection};
    use sea_orm_migration::prelude::*;

    /// Nom de la table des notifications (préfixe `miryad_` de `miryad-core#CON-6`), sous sa
    /// forme de sonde SQL.
    const NOTIFICATIONS_TABLE: &str = "miryad_notifications";

    /// Nom de la table des coupures, sous sa forme de sonde SQL.
    const MUTES_TABLE: &str = "miryad_notification_mutes";

    /// Les huit colonnes de `miryad_notifications` du `Must`, dans l'ordre d'`up`.
    const NOTIFICATION_COLUMNS: [&str; 8] = [
        "id",
        "user_id",
        "event_id",
        "kind",
        "scope",
        "payload",
        "created_at",
        "read_at",
    ];

    /// Les quatre colonnes de `miryad_notification_mutes` du `Must`, dans l'ordre d'`up`.
    const MUTE_COLUMNS: [&str; 4] = ["id", "user_id", "kind", "scope"];

    // ── Scénarios sur SQLite en mémoire (consigne de la case N2 : migration seule, pas le
    // Migrator complet) ────────────────────────────────────────────────────────
    //
    // Le `Scenario` « up pose les deux tables et leurs unicités » est « Given une base SQLite
    // vide » : c'est l'hôte contractuel de cette spec, contrairement aux sœurs `events` et
    // `dashboards` dont les Scenario exigent PostgreSQL. Une seule connexion (pattern
    // `tests/matrix_live.rs`) : sinon chaque connexion du pool verrait sa propre base mémoire.

    /// Base SQLite en mémoire vide, une seule connexion.
    async fn fresh_db() -> DatabaseConnection {
        let mut opts = ConnectOptions::new("sqlite::memory:");
        opts.max_connections(1).min_connections(1);
        Database::connect(opts)
            .await
            .expect("base SQLite mémoire ouverte")
    }

    /// Ligne de notification (`Scenario` de l'unicité) : `read_at` est laissé `NULL` (non lue),
    /// `payload` est un JSON vide, l'horodatage est posé par le test — aucun défaut serveur
    /// dans la table (`Must` de ./migration.sdd).
    async fn insert_notification(
        db: &DatabaseConnection,
        user_id: i64,
        event_id: i64,
    ) -> Result<(), sea_orm::DbErr> {
        db.execute_unprepared(&format!(
            "INSERT INTO {NOTIFICATIONS_TABLE} (user_id, event_id, kind, scope, payload, created_at) \
             VALUES ({user_id}, {event_id}, 'test.kind', 'scope/1', '{{}}', '2026-11-28T00:00:00Z')"
        ))
        .await
        .map(|_| ())
    }

    /// Ligne de coupure (`Scenario` de l'unicité) : la chaîne vide de `scope` vaut « toutes les
    /// portées » (`Must` de ./migration.sdd), sans effet sur le test.
    async fn insert_mute(
        db: &DatabaseConnection,
        user_id: i64,
        kind: &str,
        scope: &str,
    ) -> Result<(), sea_orm::DbErr> {
        db.execute_unprepared(&format!(
            "INSERT INTO {MUTES_TABLE} (user_id, kind, scope) \
             VALUES ({user_id}, '{kind}', '{scope}')"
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
            "m20261128_000001_create_notifications",
            "le nom de l'entrée est celui du contrat"
        );
    }

    /// Scenario « up pose les deux tables et leurs unicités » : `up` sur une base SQLite vide,
    /// sondes de tables et de colonnes, puis deux doublons refusés.
    #[tokio::test]
    async fn up_pose_les_deux_tables_et_leurs_unicites() {
        let db = fresh_db().await;
        let manager = SchemaManager::new(&db);
        super::Migration
            .up(&manager)
            .await
            .expect("up réussit sur une base SQLite vide");
        for table in [NOTIFICATIONS_TABLE, MUTES_TABLE] {
            assert!(
                manager
                    .has_table(table)
                    .await
                    .expect("la sonde has_table réussit"),
                "up doit poser {table}"
            );
        }
        for column in NOTIFICATION_COLUMNS {
            assert!(
                manager
                    .has_column(NOTIFICATIONS_TABLE, column)
                    .await
                    .expect("la sonde has_column réussit"),
                "la colonne {column} de {NOTIFICATIONS_TABLE} doit exister après up"
            );
        }
        for column in MUTE_COLUMNS {
            assert!(
                manager
                    .has_column(MUTES_TABLE, column)
                    .await
                    .expect("la sonde has_column réussit"),
                "la colonne {column} de {MUTES_TABLE} doit exister après up"
            );
        }
        insert_notification(&db, 1, 100)
            .await
            .expect("la première notification (1, 100) s'insère");
        let second_notification = insert_notification(&db, 1, 100).await;
        assert!(
            second_notification.is_err(),
            "la seconde notification du même couple (user_id, event_id) doit échouer sur \
             l'index unique uq_miryad_notifications_user_event"
        );
        insert_mute(&db, 1, "test.kind", "scope/1")
            .await
            .expect("la première coupure (1, test.kind, scope/1) s'insère");
        let second_mute = insert_mute(&db, 1, "test.kind", "scope/1").await;
        assert!(
            second_mute.is_err(),
            "la seconde coupure du même triplet (user_id, kind, scope) doit échouer sur \
             l'index unique uq_miryad_notification_mutes"
        );
    }

    /// Scenario « down défait et up se rejoue » : les deux tables disparaissent sous `down`,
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
        for table in [NOTIFICATIONS_TABLE, MUTES_TABLE] {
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
        for table in [NOTIFICATIONS_TABLE, MUTES_TABLE] {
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
