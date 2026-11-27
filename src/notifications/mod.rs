//! Notifications (feature `notifications`, désactivée par défaut, implique `events`, donc
//! `workflow` et `db`) — périmètre de la case N1 du lot 2 : les erreurs seules (`./error.sdd`) ;
//! le reste de la surface relève des specs sœurs. Voir `dsd/miryad-core/notifications.md`.

/// Erreurs `MRD-NOTIFICATIONS-NNN` du module (`./error.sdd`).
pub mod error;
/// Migration interne du module (`./migration.sdd`), assemblée par `/src/migration/mod.rs`
/// à la case N3 du lot 2.
pub(crate) mod migration;
// allow autorisé par ./migration.sdd (Tasks) : appelant posé à la case N3 du lot 2
#[allow(unused_imports)]
pub(crate) use migration::migrations;
