//! Flux Atom et RSS (feature `feeds`) : abonnements, récupération gardée, entrées
//! dédoublonnées (DSD `dsd/miryad-core/feeds.md`).
//!
//! Périmètre de la case F1 : [`error`] seul. L'agrégation de la surface du module
//! (ré-exports, service, surfaces REST/MCP, migration) relève de la case F20
//! (`./mod.sdd`) et n'est pas amorcée ici.

pub mod error;
