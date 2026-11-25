//! Remise des événements aux consommateurs (`./dispatch.sdd`).
//!
//! Amorce de `./dispatch.sdd` : seul le trait [`EventConsumer`] est posé ici, requis par la
//! signature de `EventsConfig::with_consumer` (`./config.sdd`, `Depends on`). Le dispatcher
//! lui-même (`dispatch_once`, `DispatchReport`, `EventsDispatcher`, `start_dispatcher`) vient
//! avec la tâche de `./dispatch.sdd`.

use async_trait::async_trait;
use sea_orm::DatabaseConnection;

use super::entity::Model as Event;

/// Un consommateur d'événements enregistré par l'hôte (`./config.sdd`, DSD
/// `miryad-core/events`, `FR-3`) : `name()` est son identifiant stable dans les lignes de
/// remise (`./delivery.sdd`), `handle` traite un événement — au moins une fois, le
/// consommateur est idempotent. Le message d'erreur de `handle` est journalisé par le
/// dispatcher, jamais rendu ailleurs ; il ne contient jamais la charge utile.
#[async_trait]
pub trait EventConsumer: Send + Sync + 'static {
    /// Nom stable du consommateur : `[a-z0-9-]`, 1 à 64 octets (`./config.sdd`).
    fn name(&self) -> &'static str;

    /// Traite un événement. `Err(message)` : échec à retenter au cycle suivant ; le message
    /// est journalisé (`./dispatch.sdd`), jamais rendu.
    async fn handle(&self, db: &DatabaseConnection, event: &Event) -> Result<(), String>;
}
