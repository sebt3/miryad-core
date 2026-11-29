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
/// Lecture des entrées et de leur état personnel (`./entries.sdd`, case F12) : liste suivie
/// des abonnements et filtres en base, détail avec le contenu et l'état de l'appelant.
/// L'écriture de l'état (`set_entry_state`, `mark_all_read`) relève de la case F13.
pub mod entries;
pub mod error;
/// Récupération HTTP sous garde réseau (`./fetch.sdd`, case F6) : la seule sortie réseau du
/// module. Module privé ; ses items `pub(crate)` restent atteignables par les enfants de
/// `feeds`. Appelants : ./subscriptions.rs (case F11, `Fetcher::fetch` et `FetchOutcome`),
/// ./config.rs (le `Fetcher`, le `Resolver` et le `SystemResolver`) et ./poll.rs (cases F14 et
/// F15). L'`allow(dead_code)` que la case F20 (`./mod.sdd`, Tasks) devait retirer est levé dès
/// la case F16 : `./poll.rs` atteint le module, plus aucun item n'y est mort.
mod fetch;
/// Module d'hôte Rhai `feed_reader` (`./host.sdd`, case F19) : lecture des flux de l'appelant
/// pour les sessions et scripts, compilé seulement sous la feature `lymaille` en plus de `feeds`.
#[cfg(feature = "lymaille")]
pub mod host;
/// Écriture dédupliquée des entrées (`./ingest.sdd`, case F10) : la seule écriture de la table
/// des entrées, insertions en ordre inverse du document, `ON CONFLICT (feed_id, identity) DO
/// NOTHING`. Module privé ; ses appelants sont ./subscriptions.rs (case F11) et le step de
/// poll (case F14).
mod ingest;
/// Outils MCP des flux (`./mcp.sdd`), compilés seulement sous la feature `mcp`.
#[cfg(feature = "mcp")]
pub mod mcp;
/// Migration interne du module (`./migration.sdd`), à assembler par `/src/migration/mod.rs`
/// (case F3). Jamais `pub`.
pub(crate) mod migration;
/// Analyse des documents de flux (`./parse.sdd`, case F7) : octets bruts vers entrées bornées,
/// assainies, à identité stable. Module privé ; ses appelants sont `./subscriptions.rs`
/// (case F11, `parse_feed` et `ParsedFeed`), `./ingest.rs` (case F10, `ParsedEntry`) et
/// `./poll.rs` (cases F14 et F15). L'`allow(dead_code)` que la case F20 (`./mod.sdd`, Tasks)
/// devait retirer est levé dès la case F16 : plus aucun item n'y est mort.
mod parse;
/// Règles pures de la garde réseau (`./policy.sdd`, case F5) : URL, adresses, plafonds,
/// environnement. Appliquées par `./fetch.rs` (case F6).
pub mod policy;
/// Interrogation des flux dus (`./poll.sdd`, cases F14 et F15) : réservation par mise à jour
/// conditionnelle, récupération hors transaction avec les validateurs stockés, écriture des
/// entrées, replanification et recul borné en cas d'échec. Le step de workflow qui l'enveloppe
/// est la case F16 (`./step.sdd`).
pub mod poll;
/// Surface REST du module (`./rest.sdd`, case F17) : le routeur que l'hôte fusionne, sept
/// routes sous `/api/v1/feeds`, aucune logique — `resolve_user`, ./subscriptions.rs et
/// ./entries.rs, traduction de l'erreur.
pub mod rest;
/// Step de workflow `feeds_poll` et liaison interne `feeds-poll` (`./step.sdd`, case F16) :
/// l'interrogation des flux dus enveloppée dans un kind, réservée aux runs du sujet système.
pub mod step;
/// Vie des abonnements et des flux (`./subscriptions.sdd`, case F11) : s'abonner, se
/// désabonner, lister — plafond double-vérifié, verrous ordonnés, création hors transaction.
pub mod subscriptions;

// ./mod.sdd `Exposes` : ré-export consommé par `/src/migration/mod.rs` depuis le clos de la
// case d'assemblage (`/src/migration/mod.sdd`, amendement 2026-11-27).
pub(crate) use migration::migrations;
