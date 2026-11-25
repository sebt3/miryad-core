//! Backend de tableaux de bord (feature `dashboards`) — agrégation en construction.
//!
//! Les déclarations de modules suivent les tâches de `./mod.sdd`, en ordre alphabétique.

pub(crate) mod builtin;
pub mod config;
pub mod entity;
pub mod error;
pub mod export;
pub(crate) mod migration;
pub mod model;
pub mod output;
pub mod registry;
pub mod resolve;
#[cfg(feature = "lymaille")]
pub mod scripted;
pub mod validate;
