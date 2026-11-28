//! Notifications (feature `notifications`, désactivée par défaut, implique `events`, donc
//! `workflow` et `db`) — périmètre de la case N1 du lot 2 : les erreurs seules (`./error.sdd`) ;
//! le reste de la surface relève des specs sœurs. Voir `dsd/miryad-core/notifications.md`.

/// Entité de la table `miryad_notifications` (`./entity.sdd`).
pub mod entity;
/// Erreurs `MRD-NOTIFICATIONS-NNN` du module (`./error.sdd`).
pub mod error;
/// Migration interne du module (`./migration.sdd`), assemblée par `/src/migration/mod.rs`
/// à la case N3 du lot 2.
pub(crate) mod migration;
pub(crate) use migration::migrations;
