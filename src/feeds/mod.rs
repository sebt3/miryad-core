//! Flux Atom et RSS (feature `feeds`) : abonnements, récupération gardée, entrées
//! dédoublonnées (DSD `dsd/miryad-core/feeds.md`).
//!
//! Périmètre des cases F1 et F2 : [`error`] et [`migration`] seuls. L'agrégation de la surface
//! du module (ré-exports, service, surfaces REST/MCP) relève de la case F20 (`./mod.sdd`) et
//! n'est pas amorcée ici.

/// Événement « nouvelle entrée » et sa règle d'audience (`./audience.sdd`, case F9) : type
/// `feeds.entry.created`, portée `feeds/{id}`, abonnés courants du flux.
pub mod audience;
/// Service du module flux (`./config.sdd`, case F8) : la valeur que l'hôte construit une fois
/// et passe à toutes les surfaces — base, récupérateur gardé après environnement, bornes.
/// Aucune cellule globale, aucune requête à la construction.
pub mod config;
pub mod entity;
pub mod error;
/// Récupération HTTP sous garde réseau (`./fetch.sdd`, case F6) : la seule sortie réseau du
/// module. Module privé ; ses items `pub(crate)` restent atteignables par les enfants de
/// `feeds` (`ingest`, case F10 ; step de poll, case F14).
// allow(dead_code) — appelants : ./ingest.rs (case F10) et le step de poll (case F14),
// casiers ultérieurs du lot ; ./fetch.rs n'a pas d'appelant avant eux (`./fetch.sdd`, Tasks).
#[allow(dead_code)]
mod fetch;
/// Écriture dédupliquée des entrées (`./ingest.sdd`, case F10) : la seule écriture de la table
/// des entrées, insertions en ordre inverse du document, `ON CONFLICT (feed_id, identity) DO
/// NOTHING`. Module privé ; ses appelants sont ./subscriptions.rs (case F11) et le step de
/// poll (case F14).
// allow(dead_code) — appelants : ./subscriptions.rs (case F11) et le step de poll (case F14),
// casiers ultérieurs du lot ; ./ingest.rs n'a pas d'appelant avant eux (`./ingest.sdd`, Tasks).
#[allow(dead_code)]
mod ingest;
/// Migration interne du module (`./migration.sdd`), à assembler par `/src/migration/mod.rs`
/// (case F3). Jamais `pub`.
pub(crate) mod migration;
/// Analyse des documents de flux (`./parse.sdd`, case F7) : octets bruts vers entrées bornées,
/// assainies, à identité stable. Module privé ; son appelant est `./ingest.rs` (case F10).
// allow(dead_code) — appelant : ./ingest.rs (case F10), casier ultérieur du lot ;
// ./parse.rs n'a pas d'appelant avant lui (`./parse.sdd`, Tasks).
#[allow(dead_code)]
mod parse;
/// Règles pures de la garde réseau (`./policy.sdd`, case F5) : URL, adresses, plafonds,
/// environnement. Appliquées par `./fetch.rs` (case F6).
pub mod policy;

// ./mod.sdd `Exposes` : ré-export consommé par `/src/migration/mod.rs` depuis le clos de la
// case d'assemblage (`/src/migration/mod.sdd`, amendement 2026-11-27).
pub(crate) use migration::migrations;
