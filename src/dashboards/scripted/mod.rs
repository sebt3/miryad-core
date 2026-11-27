//! Widgets scriptés du backend de tableaux de bord — agrégation.
//!
//! Le module n'existe que sous la feature `lymaille` (déclaration posée par `../mod.rs`).
//! Aucune logique ici : déclarations de sous-modules et ré-exports plats seulement.

pub mod cache;
pub mod executor;
pub mod service;

pub use cache::{CacheKey, Clock, ComputeFn, Entry, Fetched, MemoryWidgetCache, WidgetCache};
pub use executor::{CrateExecutor, ScriptExecutor};
pub use service::{ScreenContext, WidgetRun, WidgetService, WidgetServiceOptions, WidgetViewer};

#[cfg(all(test, feature = "dashboards", feature = "lymaille"))]
mod tests {
    /// Scénario verrouillé : « les ré-exports existent sous leur croisement » (`./mod.sdd`).
    /// Compilation seule — aucun comportement au-delà de la résolution des quatorze noms.
    ///
    /// Forme comme dans `/src/workflow/mod.rs` : le nom propre de la crate ne résout pas dans
    /// la cible unitaire d'une lib ; la convention `crate::` vérifie les mêmes chemins plats.
    /// Les trois traits sont nommés en `dyn`, les onze autres en position de type ; rien n'est
    /// instancié ni appelé (liaisons `_…` proscrites sous harnais pedantic).
    #[test]
    fn reexports_plats_resolvent_sous_dashboards_lymaille() {
        fn witness_cache(
            _: Option<crate::dashboards::scripted::CacheKey>,
            _: Option<crate::dashboards::scripted::Clock>,
            _: Option<crate::dashboards::scripted::ComputeFn>,
            _: Option<crate::dashboards::scripted::Entry>,
            _: Option<crate::dashboards::scripted::Fetched>,
        ) {
        }
        fn witness_cache_objects(
            _: Option<crate::dashboards::scripted::MemoryWidgetCache>,
            _: Option<Box<dyn crate::dashboards::scripted::WidgetCache>>,
            _: Option<Box<dyn crate::dashboards::scripted::ScriptExecutor>>,
            _: Option<crate::dashboards::scripted::CrateExecutor>,
        ) {
        }
        fn witness_service(
            _: Option<Box<dyn crate::dashboards::scripted::ScreenContext>>,
            _: Option<crate::dashboards::scripted::WidgetRun>,
            _: Option<crate::dashboards::scripted::WidgetService>,
            _: Option<crate::dashboards::scripted::WidgetServiceOptions>,
            _: Option<crate::dashboards::scripted::WidgetViewer>,
        ) {
        }
        witness_cache(None, None, None, None, None);
        witness_cache_objects(None, None, None, None);
        witness_service(None, None, None, None, None);
    }
}
