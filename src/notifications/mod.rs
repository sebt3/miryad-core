//! Notifications (feature `notifications`, désactivée par défaut, implique `events`, donc
//! `workflow` et `db`) — périmètre de la case N1 du lot 2 : les erreurs seules (`./error.sdd`) ;
//! le reste de la surface relève des specs sœurs. Voir `dsd/miryad-core/notifications.md`.

/// Consommateur `notifications` du journal d'événements (`./consumer.sdd`).
pub mod consumer;
/// Entité de la table `miryad_notifications` (`./entity.sdd`).
pub mod entity;
/// Erreurs `MRD-NOTIFICATIONS-NNN` du module (`./error.sdd`).
pub mod error;
/// Lecture groupée et compteurs de l'inbox (`./inbox.sdd`) ; le marquage est la case N8.
pub mod inbox;
/// Outils MCP des notifications (`./mcp.sdd`), compilés seulement sous la feature `mcp`.
#[cfg(feature = "mcp")]
pub mod mcp;
/// Migration interne du module (`./migration.sdd`), assemblée par `/src/migration/mod.rs`
/// à la case N3 du lot 2.
pub(crate) mod migration;
/// Entité de la table `miryad_notification_mutes` et règle de coupure (`./mute.sdd`).
pub mod mute;
/// Gestion des coupures et catalogue des types notifiables (`./preferences.sdd`).
pub mod preferences;
/// Purge de rétention et tâche périodique du module (`./purge.sdd`).
pub mod purge;
/// Routeur REST des notifications (`./rest.sdd`).
pub mod rest;
pub(crate) use migration::migrations;
