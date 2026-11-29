//! Notifications (feature `notifications`, désactivée par défaut, implique `events`, donc
//! `workflow` et `db`) — agrégation contractuelle portée par `./mod.sdd` : déclarations, gating
//! et ré-exports plats ; tout le comportement est chez les enfants (`./error.sdd`
//! `./migration.sdd` `./entity.sdd` `./mute.sdd` `./consumer.sdd` `./inbox.sdd`
//! `./preferences.sdd` `./purge.sdd` `./rest.sdd` `./mcp.sdd`).
//!
//! Le câblage est à l'hôte : enregistrer `NotificationsConsumer` dans l'`EventsConfig` passé au
//! dispatcher du journal, lier `NotificationsJob` à l'objet périodique de `workflow` et appeler
//! `start_notifications` au démarrage, fusionner `notifications_router` dans son `axum::Router`,
//! et appeler `register_notification_tools` sur son `McpToolRegistry` (feature `mcp`).

/// Consommateur `notifications` du journal d'événements (`./consumer.sdd`).
pub mod consumer;
/// Entité de la table `miryad_notifications` (`./entity.sdd`).
pub mod entity;
/// Erreurs `MRD-NOTIFICATIONS-NNN` du module (`./error.sdd`).
pub mod error;
/// Lecture groupée, compteurs et marquage des notifications (`./inbox.sdd`).
pub mod inbox;
/// Outils MCP des notifications (`./mcp.sdd`), compilés seulement sous la feature `mcp`.
#[cfg(feature = "mcp")]
pub mod mcp;
/// Migration interne du module (`./migration.sdd`), assemblée par `/src/migration/mod.rs`
/// (amendement 2026-11-27, en fin de liste). Jamais `pub` (`Must` de `./mod.sdd`).
pub(crate) mod migration;
/// Entité de la table `miryad_notification_mutes` et règle de coupure (`./mute.sdd`).
pub mod mute;
/// Gestion des coupures et catalogue des types notifiables (`./preferences.sdd`).
pub mod preferences;
/// Purge de rétention et tâche périodique du module (`./purge.sdd`).
pub mod purge;
/// Routeur REST des notifications (`./rest.sdd`).
pub mod rest;

// Ré-exports à plat, par sous-module (ordre alphabétique des sous-modules), exactement la liste
// de l'`Exposes` de ./mod.sdd. À l'intérieur des accolades, rustfmt impose son tri des noms —
// pure cosmetique.
pub use consumer::NotificationsConsumer;
pub use error::{NotificationsError, NotificationsFailure};
pub use inbox::{
    NotificationCounts, NotificationGroup, NotificationItem, counts, list_groups, list_items, mark_all_read,
    mark_group_read, mark_read,
};
#[cfg(feature = "mcp")]
pub use mcp::register_notification_tools;
pub use preferences::{KindView, MuteView, add_mute, list_kinds, list_mutes, remove_mute};
pub use purge::{NotificationsJob, NotificationsLimits, start_notifications};
pub use rest::notifications_router;
// ./mod.sdd `Exposes` : ré-export consommé par `/src/migration/mod.rs` depuis le clos de la
// case d'assemblage (`/src/migration/mod.sdd`, amendement 2026-11-27).
pub(crate) use migration::migrations;

#[cfg(test)]
mod tests {
    /// Scenario « la surface plate existe sous notifications » (`./mod.sdd`) : chaque ré-export
    /// plat de la spec est nommé, en position de type ou de valeur — compilation seule, rien
    /// n'est appelé ni instancié. Le module entier est gated par `/src/lib.rs` sous
    /// `#[cfg(feature = "notifications")]` ; le témoin n'existe donc que sous cette feature.
    #[test]
    fn surface_plate_resout_sans_structure_interne() {
        // Témoins en position de type : chaque type nommé en paramètre `Option`, jamais
        // instancié (les liaisons `_…` sont proscrites sous harnais pedantic —
        // `no_effect_underscore_binding`). Aucun chemin nommé ne cite `consumer`, `entity`,
        // `error`, `inbox`, `mute`, `preferences`, `purge` ni `rest`.
        fn witness_error(
            _: Option<crate::notifications::NotificationsError>,
            _: Option<crate::notifications::NotificationsFailure>,
        ) {
        }
        fn witness_consumer(_: Option<crate::notifications::NotificationsConsumer>) {}
        fn witness_inbox(
            _: Option<crate::notifications::NotificationGroup>,
            _: Option<crate::notifications::NotificationItem>,
            _: Option<crate::notifications::NotificationCounts>,
        ) {
        }
        fn witness_preferences(
            _: Option<crate::notifications::MuteView>,
            _: Option<crate::notifications::KindView>,
        ) {
        }
        fn witness_purge(
            _: Option<crate::notifications::NotificationsLimits>,
            _: Option<crate::notifications::NotificationsJob>,
        ) {
        }
        // `notifications_router` est générique sur l'état de l'hôte : résolu sous les bornes
        // `where` qu'il exige, jamais instancié (patron de `documented_paths_resolve`).
        fn _router_resolves<S>()
        where
            S: Clone + Send + Sync + 'static,
            crate::auth::MiryadAuthState: axum::extract::FromRef<S>,
        {
            std::hint::black_box(crate::notifications::notifications_router::<S>);
        }
        witness_error(None, None);
        witness_consumer(None);
        witness_inbox(None, None, None);
        witness_preferences(None, None);
        witness_purge(None, None);
        // Fonctions référencées en valeur sans être appelées — leur sémantique est prouvée
        // dans les tests inline de leurs fichiers.
        std::hint::black_box(crate::notifications::list_groups);
        std::hint::black_box(crate::notifications::list_items);
        std::hint::black_box(crate::notifications::counts);
        std::hint::black_box(crate::notifications::mark_read);
        std::hint::black_box(crate::notifications::mark_group_read);
        std::hint::black_box(crate::notifications::mark_all_read);
        std::hint::black_box(crate::notifications::list_kinds);
        std::hint::black_box(crate::notifications::list_mutes);
        std::hint::black_box(crate::notifications::add_mute);
        std::hint::black_box(crate::notifications::remove_mute);
        std::hint::black_box(crate::notifications::start_notifications);
    }

    /// Scenario « la surface plate existe sous notifications » (`./mod.sdd`), volet `mcp` :
    /// `register_notification_tools` est ré-exporté seulement sous la feature `mcp`
    /// (`Exposes` de ./mod.sdd) ; le témoin suit le même gating.
    #[cfg(feature = "mcp")]
    #[test]
    fn surface_mcp_resout_sans_structure_interne() {
        std::hint::black_box(crate::notifications::register_notification_tools);
    }
}
