//! Journal d'événements (feature `events`) — agrégation en construction.
//!
//! Les déclarations de modules suivront les tâches de `./mod.sdd` ; seule l'erreur
//! `MRD-EVENTS-*` est déclarée à ce stade.

pub mod delivery;
pub mod entity;
pub mod error;
pub mod model;
