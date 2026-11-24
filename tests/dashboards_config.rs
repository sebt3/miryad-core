//! Crate d'intégration rattachée à `src/dashboards/config.sdd` : le `Scenario`
//! « une configuration se pose une fois » pose la cellule `OnceLock` de `./src/dashboards/config.rs`
//! et ne peut donc s'exercer que dans un processus de test dédié (mécanisme de
//! `tests/workflow_policy.rs`, `Tasks` de la spec). Ce binaire est ce processus : un seul
//! `#[test]`, seul poseur de la cellule de ce processus. `current()` étant `pub(crate)`, la preuve
//! de la pose se limite ici aux accès publics : premier `configure` `Ok`, second
//! `AlreadyConfigured` sans effet — le reste du `Scenario` (« `current()` rend la config posée »)
//! est hors de portée de la surface publique d'une crate d'intégration.

// Famille panic/unwrap/indexation tolérée dans cette crate de test : en-tête d'exemption
// équivalent à celui de `src/lib.rs`, posé d'après le `Must` de `tooling.sdd` — une crate
// d'intégration n'hérite pas des attributs de la librairie. Groupes `pedantic` et `cargo`
// restent `deny` sous `cfg(test)`.
#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::unreachable,
        clippy::dbg_macro,
        clippy::todo,
        clippy::unimplemented,
        clippy::print_stdout,
        clippy::print_stderr,
        clippy::arithmetic_side_effects,
        clippy::indexing_slicing,
        clippy::unwrap_in_result,
        clippy::panic_in_result_fn
    )
)]
#![cfg(feature = "dashboards")]

use std::sync::Arc;

use miryad_core::dashboards::config::DashboardBounds;
use miryad_core::dashboards::config::DashboardDefaults;
use miryad_core::dashboards::config::DashboardsConfig;
use miryad_core::dashboards::config::configure;
use miryad_core::dashboards::error::DashboardsError;
use miryad_core::dashboards::model::DashboardDef;
use miryad_core::dashboards::registry::WidgetRegistry;

/// Source de défauts nulle : aucun écran n'a de tableau par défaut.
struct NoDefaults;

impl DashboardDefaults for NoDefaults {
    fn default_for(&self, _screen: &str) -> Option<DashboardDef> {
        None
    }
}

/// Une configuration distincte pour la seconde tentative : bornes différentes.
fn other_config() -> DashboardsConfig {
    DashboardsConfig::new(WidgetRegistry::default(), Arc::new(NoDefaults)).with_bounds(DashboardBounds {
        max_widgets: 3,
        max_bytes: 1024,
    })
}

/// Scenario « une configuration se pose une fois » : le premier `configure` du processus rend
/// `Ok` ; un second appel avec une autre configuration rend `AlreadyConfigured`
/// (`MRD-DASHBOARDS-013`) et ne change rien — la première pose reste la seule effective
/// (`current()`, `pub(crate)`, n'est pas nommable depuis cette crate : voir l'en-tête).
#[test]
fn une_configuration_se_pose_une_fois() {
    let first = DashboardsConfig::new(WidgetRegistry::default(), Arc::new(NoDefaults));
    configure(first).expect("première pose du processus : ne peut pas échouer");
    let err =
        configure(other_config()).expect_err("une seconde pose dans le même processus doit être refusée");
    assert_eq!(
        err,
        DashboardsError::AlreadyConfigured,
        "le second appel rend AlreadyConfigured, la première config reste posée"
    );
    assert_eq!(err.code(), "MRD-DASHBOARDS-013");
}
