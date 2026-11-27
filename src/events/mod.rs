//! Journal d'événements (feature `events`, implique `workflow` donc `db`) — agrégation
//! contractuelle portée par `./mod.sdd` : déclarations, gating et ré-exports plats ; tout le
//! comportement est chez les enfants (`./error.sdd` `./model.sdd` `./entity.sdd`
//! `./delivery.sdd` `./migration.sdd` `./config.sdd` `./emit.sdd` `./dispatch.sdd`
//! `./audience.sdd` `./run_finished.sdd`).
//!
//! Le module ne monte **aucune** surface applicative : `miryad_events` n'est pas une
//! `MiryadResource` (./entity.sdd) et ni `src/rest/` ni `src/mcp/` ne connaissent le journal
//! (Scenario « aucune surface applicative » ci-dessous). L'accès d'un utilisateur à ses
//! notifications est la Solution `notifications` (DSD `miryad-core/events`).
//!
//! Le démarrage du dispatcher (`start_dispatcher`, `EventsDispatcher` de ./dispatch.sdd) est
//! ré-exporté à plat depuis la livraison de `/src/workflow/periodic.sdd` (l' `[!]` de
//! ./dispatch.sdd s'est éteint là) ; la liste complète est à l'`Exposes` de ./mod.sdd.

pub mod audience;
pub mod config;
pub mod delivery;
pub mod dispatch;
pub mod emit;
pub mod entity;
pub mod error;
pub(crate) mod migration;
pub mod model;
pub mod run_finished;

// Ré-exports à plat, par sous-module (ordre alphabétique des sous-modules, comme les
// déclarations ci-dessus), exactement la liste de l'`Exposes` de ./mod.sdd. À l'intérieur des
// accolades, rustfmt impose son tri des noms — pure cosmetique.
pub use audience::Audience;
pub use config::{EventKinds, EventLimits, EventsConfig, configure};
pub use dispatch::{
    Delivery, DispatchReport, EventConsumer, EventsDispatcher, dispatch_once, start_dispatcher,
};
pub use emit::{emit, emit_once};
pub use entity::Model as Event;
pub use error::{EventsError, EventsFailure};
// ./mod.sdd `Exposes` : ré-export consommé par `/src/migration/mod.rs` depuis le clos de la
// case d'assemblage (`/src/migration/mod.sdd`, amendement 2026-11-24).
pub(crate) use migration::migrations;
pub use model::{NewEvent, validate_kind_name, validate_payload, validate_scope};
pub use run_finished::RUN_FINISHED_KIND;

#[cfg(test)]
mod tests {
    /// Scenario « la surface plate existe sous events » (`./mod.sdd`) : chaque ré-export plat
    /// de la spec est nommé, en position de type ou de valeur — compilation seule, rien n'est
    /// appelé ni instancié. Le module entier est gated par `/src/lib.rs` sous
    /// `#[cfg(feature = "events")]` ; le témoin n'existe donc que sous cette feature.
    /// `EventsDispatcher` et `start_dispatcher` sont nommés ici depuis la livraison de
    /// `/src/workflow/periodic.sdd` (l' `[!]` de ./dispatch.sdd s'est éteint là).
    #[test]
    fn surface_plate_resout_sans_structure_interne() {
        // Témoins en position de type : chaque type nommé en paramètre `Option`, jamais
        // instancié (les liaisons `_…` sont proscrites sous harnais pedantic —
        // `no_effect_underscore_binding`). Aucun chemin nommé ne cite `audience`, `config`,
        // `delivery`, `dispatch`, `emit`, `entity`, `error`, `migration`, `model` ni
        // `run_finished`.
        fn witness_error(_: Option<crate::events::EventsError>, _: Option<crate::events::EventsFailure>) {}
        fn witness_model(_: Option<crate::events::NewEvent>, _: Option<crate::events::Event>) {}
        fn witness_config(
            _: Option<crate::events::EventKinds>,
            _: Option<crate::events::EventLimits>,
            _: Option<crate::events::EventsConfig>,
        ) {
        }
        fn witness_dispatch(
            _: Option<Box<dyn crate::events::EventConsumer>>,
            _: Option<Box<dyn crate::events::Audience>>,
            _: Option<crate::events::DispatchReport>,
            _: Option<crate::events::Delivery>,
            _: Option<crate::events::EventsDispatcher>,
        ) {
        }
        witness_error(None, None);
        witness_model(None, None);
        witness_config(None, None, None);
        witness_dispatch(None, None, None, None, None);
        // Fonctions référencées en valeur sans être appelées — leur sémantique est prouvée
        // dans les tests inline de leurs fichiers.
        std::hint::black_box(crate::events::validate_kind_name);
        std::hint::black_box(crate::events::validate_scope);
        std::hint::black_box(crate::events::validate_payload);
        std::hint::black_box(crate::events::configure);
        std::hint::black_box(crate::events::emit::<sea_orm::DatabaseConnection>);
        std::hint::black_box(crate::events::emit_once::<sea_orm::DatabaseConnection>);
        std::hint::black_box(crate::events::dispatch_once);
        std::hint::black_box(crate::events::start_dispatcher);
        std::hint::black_box(crate::events::RUN_FINISHED_KIND);
    }

    /// Lit `root` récursivement et relève les lignes de code (hors commentaire) contenant
    /// `needle`, forme reprise de `src/lymaille/identity.rs` (précédent des tests lisant le
    /// source du crate, sans dépendance hors std).
    fn collect_code_lines(
        root: &std::path::Path,
        needle: &str,
        hits: &mut Vec<String>,
    ) -> std::io::Result<()> {
        for entry in std::fs::read_dir(root)? {
            let path = entry?.path();
            if path.is_dir() {
                collect_code_lines(&path, needle, hits)?;
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                let content = std::fs::read_to_string(&path)?;
                for (no, line) in content.lines().enumerate() {
                    let code = line.trim_start();
                    if code.starts_with("//") {
                        continue;
                    }
                    if code.contains(needle) {
                        hits.push(format!("{}:{}", path.display(), no + 1));
                    }
                }
            }
        }
        Ok(())
    }

    /// Scenario « aucune surface applicative » (`./mod.sdd`) : les surfaces REST et MCP de la
    /// crate sont énumérées structurellement — leurs sources (`src/rest/`, `src/mcp/`) ne
    /// nomment ni le module `events`, ni ses types, ni ses tables. Le journal n'est pas une
    /// `MiryadResource` (./entity.sdd) et ces répertoires sont l'intégralité du montage des
    /// surfaces ; un montage futur du journal devrait y écrire une ligne de code, que ce test
    /// rend visible. La sonde est gagée par un contrôle positif (une aiguille certaine frappe
    /// dans chaque répertoire) — sans quoi un scanner aveugle passerait.
    #[test]
    fn aucune_surface_applicative() {
        let manifest = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        for surface in ["src/rest", "src/mcp"] {
            let root = manifest.join(surface);
            // Garde de soundesse : l'aiguille de contrôle doit frapper — le scanner n'est pas
            // aveugle (les deux surfaces montent des @MiryadResource).
            let mut control = Vec::new();
            collect_code_lines(&root, "MiryadResource", &mut control)
                .unwrap_or_else(|err| panic!("{surface} doit être lisible par le test : {err}"));
            assert!(
                !control.is_empty(),
                "la sonde est aveugle : `MiryadResource` ne frappe aucune ligne de code de {surface}"
            );
            // Le contrat : aucune ligne de code ne concerne le journal. Aiguilles : le chemin
            // du module (`events`, minuscule — `crate::events::…`, `feature = "events"`), ses
            // types (`Events…`) et ses tables (`miryad_event` : le préfixe commun couvre
            // `miryad_events` comme `miryad_event_deliveries`). Le motif est reconstruit par
            // concat pour que ce fichier ne se relève pas lui-même s'il était scanné (il ne
            // l'est pas : seuls `src/rest` et `src/mcp` le sont).
            for (label, needle) in [
                ("module", "events"),
                ("types", concat!("Event", "s")),
                ("tables", concat!("miryad_", "event")),
            ] {
                let mut hits = Vec::new();
                collect_code_lines(&root, needle, &mut hits)
                    .unwrap_or_else(|err| panic!("{surface} doit être lisible : {err}"));
                assert!(
                    hits.is_empty(),
                    "aucune ligne de code de {surface} ne doit nommer le journal (aiguille \
                     « {label} »), trouvée : {hits:?}",
                );
            }
        }
    }
}
