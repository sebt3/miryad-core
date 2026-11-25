//! Déclencheurs de workflow (feature `triggers`, implique `events`) — agrégation en
//! construction.
//!
//! Les déclarations de modules et les ré-exports plats suivront les tâches de `./mod.sdd` ;
//! seule l'erreur `MRD-TRIGGERS-*` est déclarée à ce stade.

pub mod config;
pub mod consumer;
pub mod entity;
pub mod error;
pub(crate) mod migration;
pub mod model;
pub mod schedule;
