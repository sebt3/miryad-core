//! Flux Atom et RSS (feature `feeds`, désactivée par défaut, implique `triggers`, donc
//! `events`, `workflow` et `db`) — agrégation contractuelle portée par `./mod.sdd` :
//! déclarations, gating et ré-exports plats ; tout le comportement est chez les enfants
//! (`./error.sdd` `./migration.sdd` `./entity.sdd` `./policy.sdd` `./fetch.sdd` `./parse.sdd`
//! `./config.sdd` `./audience.sdd` `./ingest.sdd` `./subscriptions.sdd` `./entries.sdd`
//! `./poll.sdd` `./step.sdd` `./rest.sdd` `./mcp.sdd` `./host.sdd`). DSD
//! `dsd/miryad-core/feeds.md`.
//!
//! Le câblage est à l'hôte : appeler [`register_feed_events`] sur son `EventKinds` pour y
//! déclarer le type `feeds.entry.created` et sa règle d'audience ; construire une fois le
//! [`FeedsService`] (base, bornes et politique lues des variables `MIRYAD_FEEDS_*`) et le passer
//! à toutes les surfaces ; enregistrer le [`FeedsPollStep`] dans son `StepRegistry` et lier
//! `feeds_poll_binding` dans son registre de liaisons internes ; fusionner `feeds_router` dans
//! son `axum::Router` ; appeler [`register_feed_tools`] sur son `McpToolRegistry` (feature
//! `mcp`) ; enregistrer le [`FeedsHostModule`] (feature `lymaille`). Sous la feature `embedding`,
//! le câblage de la recherche : appeler `register_feed_entries` sur le service d'embedding,
//! fusionner `feeds_search_router` à côté de `feeds_router` (case V7 de ./rest.sdd) et appeler
//! `register_feed_search_tool` sur le registre MCP (case V8 de ./mcp.sdd).
//!
//! Deux bornes de cette version : les entrées ne sont jamais purgées — la table ne connait
//! aucune rétention ; et `title` s'affiche comme texte, `summary` et `content` sont du HTML
//! assaini.

/// Événement « nouvelle entrée » et sa règle d'audience (`./audience.sdd`, case F9) : type
/// `feeds.entry.created`, portée `feeds/{id}`, abonnés courants du flux.
pub mod audience;
/// Service du module flux (`./config.sdd`, case F8) : la valeur que l'hôte construit une fois
/// et passe à toutes les surfaces — base, récupérateur gardé après environnement, bornes.
/// Aucune cellule globale, aucune requête à la construction.
pub mod config;
pub mod entity;
/// Lecture des entrées et de leur état personnel (`./entries.sdd`, cases F12 et F13) : liste
/// suivie des abonnements et filtres en base, détail avec le contenu et l'état de l'appelant,
/// écriture de l'état (`set_entry_state`, `mark_all_read`).
pub mod entries;
pub mod error;
/// Récupération HTTP sous garde réseau (`./fetch.sdd`, case F6) : la seule sortie réseau du
/// module. Module privé ; ses appelants sont ./subscriptions.rs (case F11), ./config.rs (case
/// F8) et ./poll.rs (cases F14 à F16).
mod fetch;
/// Module d'hôte Rhai `feed_reader` (`./host.sdd`, case F19) : lecture des flux de l'appelant
/// pour les sessions et scripts, compilé seulement sous la feature `lymaille` en plus de
/// `feeds`.
#[cfg(feature = "lymaille")]
pub mod host;
/// Écriture dédupliquée des entrées (`./ingest.sdd`, case F10) : la seule écriture de la table
/// des entrées, insertions en ordre inverse du document, `ON CONFLICT (feed_id, identity) DO
/// NOTHING`. Module privé ; ses appelants sont ./subscriptions.rs (case F11) et ./poll.rs
/// (cases F14 et F15).
mod ingest;
/// Outils MCP des flux (`./mcp.sdd`), compilés seulement sous la feature `mcp`.
#[cfg(feature = "mcp")]
pub mod mcp;
/// Migration interne du module (`./migration.sdd`), à assembler par `/src/migration/mod.rs`
/// (case F3). Jamais `pub`.
pub(crate) mod migration;
/// Analyse des documents de flux (`./parse.sdd`, case F7) : octets bruts vers entrées bornées,
/// assainies, à identité stable. Module privé ; ses appelants sont ./subscriptions.rs (case
/// F11), ./ingest.rs (case F10) et ./poll.rs (cases F14 et F15).
mod parse;
/// Règles pures de la garde réseau (`./policy.sdd`, case F5) : URL, adresses, plafonds,
/// environnement. Appliquées par ./fetch.rs (case F6).
pub mod policy;
/// Interrogation des flux dus (`./poll.sdd`, cases F14 et F15) : réservation par mise à jour
/// conditionnelle, récupération hors transaction avec les validateurs stockés, écriture des
/// entrées, replanification et recul borné en cas d'échec. Le step de workflow qui l'enveloppe
/// est ./step.rs (case F16).
pub mod poll;
/// Surface REST du module (`./rest.sdd`, case F17) : le routeur que l'hôte fusionne, sept
/// routes sous `/api/v1/feeds`, aucune logique — `resolve_user`, ./subscriptions.rs et
/// ./entries.rs, traduction de l'erreur.
pub mod rest;
/// Recherche sémantique des entrées suivies (`./search.sdd`, case V6), compilée seulement sous
/// la feature `embedding` en plus de `feeds` (`./mod.sdd`, amendement 2026-11-29) : le moteur
/// commun des surfaces, délégation à `../embedding` sous la condition d'abonnement.
#[cfg(feature = "embedding")]
pub mod search;
/// Step de workflow `feeds_poll` et liaison interne `feeds-poll` (`./step.sdd`, case F16) :
/// l'interrogation des flux dus enveloppée dans un kind, réservée aux runs du sujet système.
pub mod step;
/// Vie des abonnements et des flux (`./subscriptions.sdd`, case F11) : s'abonner, se
/// désabonner, lister — plafond double-vérifié, verrous ordonnés, création hors transaction.
pub mod subscriptions;
/// Entrées de flux comme table vectorisée (`./vector.sdd`, case V5), compilé seulement sous la
/// feature `embedding` en plus de `feeds` (`./mod.sdd`, amendement 2026-11-29) : la cible
/// `Target` de `miryad_feeds_entries` et son enregistrement sur le service d'embedding.
#[cfg(feature = "embedding")]
pub mod vector;
/// Migration d'embedding des entrées de flux (`./vector_migration.sdd`, case V2), compilée
/// seulement sous la feature `embedding` en plus de `feeds` (`./mod.sdd`, amendement 2026-11-29).
/// Son enregistrement dans la liste centrale de `/src/migration/mod.rs` est la case V3.
#[cfg(feature = "embedding")]
pub(crate) mod vector_migration;

// Ré-exports à plat, par sous-module (ordre alphabétique des sous-modules), exactement la liste
// de l'`Exposes` de ./mod.sdd. À l'intérieur des accolades, rustfmt impose son tri des noms —
// pure cosmetique.
pub use audience::{FEED_ENTRY_CREATED, FeedAudience, feed_scope, register_feed_events};
pub use config::{FeedsLimits, FeedsService};
pub use entries::{
    EntryDetail, EntryFilter, EntryItem, EntryStateChange, get_entry, list_entries, mark_all_read,
    set_entry_state,
};
pub use error::{FeedsError, FeedsFailure};
#[cfg(feature = "lymaille")]
pub use host::FeedsHostModule;
#[cfg(feature = "mcp")]
pub use mcp::register_feed_tools;
// ./mod.sdd amendement 2026-11-29 : ré-export plat de la face recherche de ./mcp.sdd
// (`register_feed_search_tool`, `Exposes`), sous `mcp` en plus d'`embedding` (case V8).
#[cfg(all(feature = "mcp", feature = "embedding"))]
pub use mcp::register_feed_search_tool;
pub use policy::{FeedsNetPolicy, IpNet};
pub use poll::{PollReport, poll_due};
pub use rest::feeds_router;
// ./mod.sdd amendement 2026-11-29 : ré-export plat de `feeds_search_router` de ./rest.sdd
// (`Exposes`, face REST de la recherche), sous `embedding`.
#[cfg(feature = "embedding")]
pub use rest::feeds_search_router;
// ./mod.sdd amendement 2026-11-29 : ré-export plat de ./search.sdd (`Exposes`), sous `embedding`.
#[cfg(feature = "embedding")]
pub use search::search_entries;
pub use step::{FeedsPollStep, feeds_poll_binding};
pub use subscriptions::{SubscriptionView, list_subscriptions, subscribe, unsubscribe};
// ./mod.sdd amendement 2026-11-29 : ré-export plat de ./vector.sdd (`Exposes`), sous `embedding`.
#[cfg(feature = "embedding")]
pub use vector::register_feed_entries;
// ./mod.sdd `Exposes` : ré-export consommé par `/src/migration/mod.rs` depuis le clos de la
// case d'assemblage (`/src/migration/mod.sdd`, amendement 2026-11-27).
pub(crate) use migration::migrations;
// ./mod.sdd amendement 2026-11-29 : ré-export de ./vector_migration.sdd (`Exposes`), consommé
// par `/src/migration/mod.rs` depuis le clos de la case V3 d'assemblage
// (`/src/migration/mod.sdd`, amendement 2026-11-29).
#[cfg(feature = "embedding")]
pub(crate) use vector_migration::migrations as vector_migrations;

// Le Scenario « la surface plate existe sous feeds » (`./mod.sdd`) est verrouillé par les témoins
// `feeds_gated_surface` et `feeds_search_gated_surface` (amendement 2026-11-29, case V10) de
// `/src/lib.rs`, sous le même gating que ce module (patron des cases `notifications` et
// `triggers` de la racine) — aucun témoin inline ne s'ajoute ici.
