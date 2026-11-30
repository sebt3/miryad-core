//! Plongaisons sémantiques (feature `embedding`, désactivée par défaut, implique `triggers`,
//! donc `events`, `workflow` et `db`, et `sea-orm/sqlx-postgres`) — agrégation contractuelle
//! portée par `./mod.sdd` : déclarations, gating et ré-exports plats ; tout le comportement est
//! chez les enfants (`./error.sdd` `./provider.sdd` `./lymaille_provider.sdd` `./source.sdd`
//! `./migration.sdd` `./target.sdd` `./config.sdd` `./reconcile.sdd` `./step.sdd` `./search.sdd`
//! `./rest.sdd` `./mcp.sdd` `./test_support.sdd`). DSD `dsd/miryad-core/embedding.md`.
//!
//! Le câblage est à l'hôte : écrire la migration qui appelle [`add_embedding_columns`] (et
//! [`drop_embedding_columns`]) pour chaque table vectorisée ; implémenter
//! [`EmbeddableResource`] sur les entités à vectoriser ; construire une fois
//! l'[`EmbeddingService`] avec son fournisseur ([`EmbeddingProvider`]) et appeler `register`
//! pour chaque ressource ; enregistrer l'[`EmbeddingReconcileStep`] dans son `StepRegistry`
//! et lier [`embedding_reconcile_binding`] dans son registre de liaisons internes ; fusionner
//! [`search_router`] dans son `axum::Router` ; appeler `register_search_tool` sur son
//! `McpToolRegistry` (feature `mcp`) ; enregistrer `register_search` du module d'agents
//! (feature `lymaille`).
//!
//! Deux exigences d'exécution : PostgreSQL, avec l'extension `vector` créée par un
//! super-utilisateur et dont le schéma doit figurer dans le `search_path` ; et la recherche
//! est exacte, sans index, au coût linéaire en la taille de la table.

pub mod config;
pub mod error;
#[cfg(feature = "lymaille")]
pub mod lymaille_provider;
#[cfg(feature = "mcp")]
pub mod mcp;
pub mod migration;
pub mod provider;
pub mod reconcile;
pub mod rest;
pub mod search;
pub mod source;
pub mod step;
// Jamais `pub` (`Must` de ./mod.sdd) : le port [`target::Target`] est un détail du module.
pub(crate) mod target;
#[cfg(test)]
pub(crate) mod test_support;

// Ré-exports à plat, par sous-module (ordre alphabétique des sous-modules), exactement la liste
// de l'`Exposes` de ./mod.sdd. À l'intérieur des accolades, rustfmt impose son tri des noms —
// pure cosmetique.
pub use config::{EmbeddingLimits, EmbeddingService};
pub use error::{EmbeddingError, EmbeddingFailure};
#[cfg(feature = "lymaille")]
pub use lymaille_provider::LymailleProvider;
#[cfg(feature = "mcp")]
pub use mcp::register_search_tool;
pub use migration::{add_embedding_columns, drop_embedding_columns};
pub use provider::{Embedding, EmbeddingProvider, ProviderError};
pub use reconcile::{ReconcileReport, reconcile};
pub use rest::search_router;
pub use search::{
    DEFAULT_SEARCH_LIMIT, MAX_QUERY_BYTES, MAX_SEARCH_LIMIT, SearchHit, SearchParams, SearchResults, search,
};
pub use source::{EmbeddableResource, default_text};
pub use step::{EmbeddingReconcileStep, embedding_reconcile_binding};

// Le Scenario « la surface plate existe sous embedding » (`./mod.sdd`, case E17) est verrouillé
// par le témoin inline `surface_platee_existe` ci-dessous, sous le même gating que ce module.

#[cfg(test)]
mod tests {
    //! Témoin du Scenario « la surface plate existe sous `embedding` » (`./mod.sdd`, case E17) :
    //! nomme chaque ré-export plat de l'`Exposes`, sous le gating du module — types en position
    //! `Option`, items de fonction et constantes référencés en valeur sans appel, items
    //! génériques sous leurs bornes, jamais instanciés (patron des témoins de `/src/lib.rs`).
    //! Profils couverts par la compilation : `embedding` seul, `embedding` + `mcp`,
    //! `embedding` + `lymaille` et `--all-features` (`Done when` de `./mod.sdd`).

    #[test]
    fn surface_platee_existe() {
        fn witness_error_provider(
            _: Option<crate::embedding::EmbeddingError>,
            _: Option<crate::embedding::EmbeddingFailure>,
            _: Option<crate::embedding::Embedding>,
            _: Option<&dyn crate::embedding::EmbeddingProvider>,
            _: Option<crate::embedding::ProviderError>,
        ) {
        }
        fn witness_service(
            _: Option<crate::embedding::EmbeddingLimits>,
            _: Option<crate::embedding::EmbeddingService>,
            _: Option<crate::embedding::ReconcileReport>,
            _: Option<crate::embedding::EmbeddingReconcileStep>,
        ) {
        }
        fn witness_search(
            _: Option<crate::embedding::SearchParams>,
            _: Option<crate::embedding::SearchHit<()>>,
            _: Option<crate::embedding::SearchResults<()>>,
        ) {
        }
        // `LymailleProvider` n'existe que sous `lymaille` en plus d'`embedding` (`Exposes` de
        // `./mod.sdd`) ; en position de type, jamais instancié.
        #[cfg(feature = "lymaille")]
        fn _witness_lymaille(_: Option<crate::embedding::LymailleProvider<()>>) {}
        // Items génériques sous leurs bornes, jamais instanciés (patron de `db_gates_modules`).
        fn _generic_surface<E, S>()
        where
            E: crate::embedding::EmbeddableResource,
            S: Clone + Send + Sync + 'static,
            crate::auth::MiryadAuthState: axum::extract::FromRef<S>,
        {
            std::hint::black_box(crate::embedding::default_text::<E>);
            std::hint::black_box(crate::embedding::search::<E>);
            std::hint::black_box(crate::embedding::search_router::<E, S>);
            // `register_search_tool` n'existe que sous `mcp` en plus d'`embedding`.
            #[cfg(feature = "mcp")]
            std::hint::black_box(crate::embedding::register_search_tool::<E>);
        }
        witness_error_provider(None, None, None, None, None);
        witness_service(None, None, None, None);
        witness_search(None, None, None);
        // Fonctions et constantes référencées en valeur sans être appelées — leur sémantique est
        // prouvée dans les tests inline de leurs fichiers.
        std::hint::black_box(crate::embedding::add_embedding_columns::<sea_orm::DatabaseConnection>);
        std::hint::black_box(crate::embedding::drop_embedding_columns::<sea_orm::DatabaseConnection>);
        std::hint::black_box(crate::embedding::reconcile);
        std::hint::black_box(crate::embedding::embedding_reconcile_binding);
        std::hint::black_box(crate::embedding::DEFAULT_SEARCH_LIMIT);
        std::hint::black_box(crate::embedding::MAX_SEARCH_LIMIT);
        std::hint::black_box(crate::embedding::MAX_QUERY_BYTES);
    }
}
