//! Flux Atom et RSS (feature `feeds`) : abonnements, récupération gardée, entrées
//! dédoublonnées (DSD `dsd/miryad-core/feeds.md`).
//!
//! Périmètre des cases F1 et F2 : [`error`] et [`migration`] seuls. L'agrégation de la surface
//! du module (ré-exports, service, surfaces REST/MCP) relève de la case F20 (`./mod.sdd`) et
//! n'est pas amorcée ici.

pub mod error;
/// Migration interne du module (`./migration.sdd`), à assembler par `/src/migration/mod.rs`
/// (case F3). Jamais `pub`.
pub(crate) mod migration;

// ./mod.sdd `Exposes` : ré-export consommé par `/src/migration/mod.rs` à la case d'assemblage F3
// (`/src/migration/mod.sdd`).
// allow autorisé par ./migration.sdd (Tasks) : appelant posé à la case F3 du lot 2
#[allow(unused_imports)]
pub(crate) use migration::migrations;
