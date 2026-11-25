//! Journal d'événements (feature `events`) — agrégation en construction.
//!
//! Les déclarations de modules suivront les tâches de `./mod.sdd` ; seule l'erreur
//! `MRD-EVENTS-*` est déclarée à ce stade.

pub mod config;
pub mod delivery;
pub mod dispatch;
pub mod emit;
pub mod entity;
pub mod error;
pub(crate) mod migration;
pub mod model;
