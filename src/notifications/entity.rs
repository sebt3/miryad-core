//! Entité de la table `miryad_notifications` (feature `notifications`) — contrat porté par
//! `./entity.sdd`.
//!
//! La copie d'un événement pour un destinataire et son état de lecture (DSD
//! `miryad-core/notifications`, `DEC-1`, `DEC-5`). Ce n'est **pas** une `MiryadResource` :
//! aucune route REST ni outil MCP directs ; la surface de service est celle des specs sœurs
//! (`./inbox.sdd`, `./preferences.sdd`). Le schéma est celui de `./migration.rs`, mappé
//! un-à-un, sans logique ni relation.

use sea_orm::entity::prelude::*;

/// Ligne de notification persistée — la table `miryad_notifications` posée par
/// `m20261128_000001` (`./migration.sdd`), huit colonnes du contrat `Exposes` de
/// ./entity.sdd, dans l'ordre de la spec.
#[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
#[sea_orm(table_name = "miryad_notifications")]
pub struct Model {
    /// Clé primaire `big_integer` auto-incrémentée (convention `miryad_*` de la crate).
    #[sea_orm(primary_key)]
    pub id: i64,
    /// Destinataire : identifiant de `miryad_users` ; colonne `integer`.
    pub user_id: i32,
    /// Ligne du journal dont cette notification est la copie ; colonne `big_integer`.
    /// L'unicité `(user_id, event_id)` est tenue par l'index
    /// `uq_miryad_notifications_user_event` (`./migration.sdd`), sans clé étrangère
    /// (`Must not` de ./entity.sdd).
    pub event_id: i64,
    /// Type qualifié de l'événement, redondé pour le service de l'inbox ; colonne chaîne
    /// de 128.
    pub kind: String,
    /// Portée de l'objet notifié, redondée pour le service de l'inbox ; colonne chaîne
    /// de 255.
    pub scope: String,
    /// Charge utile copiée de l'événement ; colonne `json` (jamais `json_binary`, `Must` de
    /// ./migration.sdd). `Json` est l'alias de `serde_json::Value` dans le prelude `sea_orm` 2.
    pub payload: Json,
    /// Date de l'événement copié — pas une horloge de la table : aucun défaut serveur
    /// (`Must` de ./migration.sdd).
    pub created_at: DateTimeUtc,
    /// Horodatage de la lecture ; `None` tant que la notification n'est pas lue
    /// (`./inbox.sdd`).
    pub read_at: Option<DateTimeUtc>,
}

/// Aucune relation (`Must not` de ./entity.sdd) : pas de clé étrangère vers
/// `miryad_events` ni `miryad_users`.
#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}

#[cfg(test)]
mod tests {
    use super::ActiveModel;
    use super::Entity;
    use crate::migration::Migrator;
    use sea_orm::ActiveModelTrait as _;
    use sea_orm::ActiveValue::{NotSet, Set};
    use sea_orm::ConnectOptions;
    use sea_orm::Database;
    use sea_orm::DatabaseConnection;
    use sea_orm::EntityTrait as _;
    use sea_orm_migration::MigratorTrait as _;

    // ── Banc ─────────────────────────────────────────────────────────────────────────
    //
    // SQLite en mémoire monté par le `Migrator` de la crate (la migration du module
    // `notifications` y est chaînée en fin de liste depuis la case N3). Une seule connexion,
    // comme dans ./migration.rs : sinon chaque connexion du pool verrait sa propre base mémoire.

    /// Base SQLite en mémoire migrée, une seule connexion.
    async fn db_migree() -> DatabaseConnection {
        let mut opts = ConnectOptions::new("sqlite::memory:");
        opts.max_connections(1).min_connections(1);
        let db = Database::connect(opts)
            .await
            .expect("base SQLite mémoire ouverte");
        Migrator::up(&db, None)
            .await
            .expect("les migrations de la crate montent la base de test");
        db
    }

    /// Instant fixe de fixture : aucune horloge de test ne filtre dans les assertions.
    fn instant_fixe() -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::parse_from_rfc3339("2026-11-28T00:00:00Z")
            .expect("instant de fixture RFC 3339 valide")
            .with_timezone(&chrono::Utc)
    }

    /// Scenario « le modèle relit ce que la table porte » : base SQLite migrée, notification
    /// insérée par `ActiveModel` avec `read_at` absent, relue : tous les champs sont rendus à
    /// l'identique, la charge utile comprise.
    #[tokio::test]
    async fn le_modele_relit_ce_que_la_table_porte() {
        let db = db_migree().await;
        let inseree = ActiveModel {
            id: NotSet,
            user_id: Set(7),
            event_id: Set(101),
            kind: Set("feeds.entry.created".to_string()),
            scope: Set("feed/42".to_string()),
            payload: Set(serde_json::json!({"entry": 7, "titre": "Salut"})),
            created_at: Set(instant_fixe()),
            read_at: NotSet,
        }
        .insert(&db)
        .await
        .expect("l'insertion de la notification par ActiveModel réussit");
        let relue = Entity::find()
            .one(&db)
            .await
            .expect("la relecture de la notification réussit")
            .expect("la notification insérée est relue");
        assert_eq!(relue.id, inseree.id, "l'identifiant est rendu à l'identique");
        assert_eq!(relue.user_id, 7, "`user_id` est rendu à l'identique");
        assert_eq!(relue.event_id, 101, "`event_id` est rendu à l'identique");
        assert_eq!(
            relue.kind, "feeds.entry.created",
            "`kind` est rendu à l'identique"
        );
        assert_eq!(relue.scope, "feed/42", "`scope` est rendu à l'identique");
        assert_eq!(
            relue.payload,
            serde_json::json!({"entry": 7, "titre": "Salut"}),
            "la charge utile est rendue à l'identique"
        );
        assert_eq!(
            relue.created_at,
            instant_fixe(),
            "`created_at` est rendu à l'identique"
        );
        assert_eq!(relue.read_at, None, "`read_at` absent est relu absent");
        assert_eq!(
            relue, inseree,
            "tous les champs, la charge utile comprise, sont identiques"
        );
    }
}
