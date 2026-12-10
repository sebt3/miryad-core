//! API REST générique — routeur CRUD axum construit depuis `crate::resource::MiryadResource`.
//!
//! `resource_router::<E, S>()` monte `GET/POST /api/v1/{resource}` et
//! `GET/PUT/DELETE /api/v1/{resource}/{id}` avec RBAC et pagination automatiques.
//!
//! Le routeur CRUD (`resource_router`, trait `RestEntity`) et les sous-modules qui en dépendent
//! (`admin`, `core`, `error`, `me`, `tokens`) ne sont compilés que sous la feature `db`
//! (amendement 2026-10-19). Sans elle, ce module n'expose que `openapi`.

#[cfg(feature = "db")]
pub mod admin;
#[cfg(feature = "db")]
pub(crate) mod core;
#[cfg(feature = "db")]
pub mod error;
#[cfg(feature = "db")]
pub mod me;
pub mod openapi;
#[cfg(feature = "db")]
pub mod tokens;

#[cfg(feature = "db")]
use axum::extract::{FromRef, Path, Query, State};
#[cfg(feature = "db")]
use axum::http::StatusCode;
#[cfg(feature = "db")]
use axum::routing::get;
#[cfg(feature = "db")]
use axum::{Json, Router};
#[cfg(feature = "db")]
use sea_orm::sea_query::ColumnType;
#[cfg(feature = "db")]
use sea_orm::{
    ActiveModelTrait, ColumnTrait, EntityTrait, IdenStatic, IntoActiveModel, PrimaryKeyToColumn,
    PrimaryKeyTrait,
};
#[cfg(feature = "db")]
use serde::Serialize;
#[cfg(feature = "db")]
use serde::de::DeserializeOwned;
#[cfg(feature = "db")]
use std::collections::HashMap;

#[cfg(feature = "db")]
use crate::auth::{AuthPrincipal, MiryadAuthState};
#[cfg(feature = "db")]
use crate::query::PagedResult;
#[cfg(feature = "db")]
use crate::resource::{AccessPolicy, MiryadResource};
#[cfg(feature = "db")]
use error::RestError;

/// Entités éligibles au routeur CRUD générique — en plus de `MiryadResource`, il faut pouvoir
/// (dé)sérialiser `Model` et convertir un `Model` reçu en `ActiveModel` sans code par entité
/// (`DeriveEntityModel` fournit `IntoActiveModel` automatiquement). Contrainte assumée : une
/// seule colonne de clé primaire, de type `i32` — vrai pour toutes les entités du crate à ce
/// jour, documentée comme limite dans `dsd/miryad-core/rest-api.md`.
///
/// Une entité à clé primaire composée (ou, à défaut, un `Model` ne dérivant pas `Deserialize`)
/// qui implémente pourtant `MiryadResource` reste exclue du routeur à la compilation :
/// `sea-orm 2` donne aux clés composées un `PrimaryKeyTrait::ValueType` tuple, jamais `i32`.
/// La vérification vit dans le doctest `compile_fail` ci-dessous — le doctest réussit quand
/// la compilation échoue.
///
/// ```compile_fail
/// use miryad_core::auth::MiryadAuthState;
/// use miryad_core::resource::{AccessPolicy, MiryadResource};
/// use miryad_core::rest::resource_router;
/// use sea_orm::entity::prelude::*;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
/// #[sea_orm(table_name = "composite_keys")]
/// pub struct Model {
///     #[sea_orm(primary_key, auto_increment = false)]
///     pub first: i32,
///     #[sea_orm(primary_key, auto_increment = false)]
///     pub second: i32,
/// }
///
/// #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
/// pub enum Relation {}
///
/// impl ActiveModelBehavior for ActiveModel {}
///
/// impl MiryadResource for Entity {
///     fn resource_name() -> &'static str {
///         "composites"
///     }
///     fn read_policy() -> AccessPolicy {
///         AccessPolicy::Public
///     }
///     fn write_policy() -> AccessPolicy {
///         AccessPolicy::Public
///     }
///     fn owner_column() -> Option<Column> {
///         None
///     }
/// }
///
/// let _router = resource_router::<Entity, MiryadAuthState>();
/// ```
#[cfg(feature = "db")]
pub trait RestEntity:
    MiryadResource<
        Model: Serialize + DeserializeOwned + IntoActiveModel<<Self as EntityTrait>::ActiveModel> + Sync,
        ActiveModel: ActiveModelTrait<Entity = Self> + Send,
        PrimaryKey: PrimaryKeyTrait<ValueType = i32>
                        + PrimaryKeyToColumn<Column = <Self as EntityTrait>::Column>,
    >
{
}

#[cfg(feature = "db")]
impl<E> RestEntity for E where
    E: MiryadResource<
            Model: Serialize + DeserializeOwned + IntoActiveModel<<E as EntityTrait>::ActiveModel> + Sync,
            ActiveModel: ActiveModelTrait<Entity = E> + Send,
            PrimaryKey: PrimaryKeyTrait<ValueType = i32>
                            + PrimaryKeyToColumn<Column = <E as EntityTrait>::Column>,
        >
{
}

/// Noms réservés par la query string de la liste (`./mod.sdd` `Accepts` « Surface collection »,
/// amendement du 2026-11-13, issue #78) : jamais des critères d'égalité par colonne, et aucune
/// colonne filtrable ou triable ne peut en porter un — garde de montage dans
/// `resource_router`.
#[cfg(feature = "db")]
const RESERVED_QUERY_NAMES: [&str; 5] = ["page", "per_page", "filter", "sort", "order"];

/// Monte `GET/POST /api/v1/{resource_name}` et `GET/PUT/DELETE /api/v1/{resource_name}/{id}`.
/// Réutilise `MiryadAuthState` (feature 2b) — même état que l'auth, rien de nouveau à composer
/// côté app. Préfixe `/api/v1` figé dans le crate (feature 6) — élimine par construction la
/// collision avec une route SPA du frontend dont le nom correspondrait à un `resource_name`.
///
/// # Panics
///
/// Refuse au montage cinq déclarations invalides détectables sans requête (arbitré 2026-09-27
/// pour les deux premières, 2026-09-29 pour la troisième, amendement du 2026-11-13 — issue #78 —
/// pour les deux dernières) : `AccessPolicy::OwnerOnly` (lecture ou écriture) avec
/// `owner_column` à `None`, `filter_column` désignant une colonne non textuelle, `owner_column`
/// désignant une colonne de type autre que `ColumnType::Integer`, une colonne de
/// `filterable_columns` d'un type non pris en charge (entiers, booléen, texte seulement), ou une
/// colonne filtrable ou triable portant un nom réservé de la query string (`page`, `per_page`,
/// `filter`, `sort`, `order`). Le message cite l'entité et la règle violée ; une entité mal
/// déclarée ne monte jamais et ne répond jamais à une requête.
#[cfg(feature = "db")]
pub fn resource_router<E, S>() -> Router<S>
where
    E: RestEntity,
    S: Clone + Send + Sync + 'static,
    MiryadAuthState: FromRef<S>,
{
    // mod.sdd « Refuser au montage, par panic » (arbitré 2026-09-27) : garde exécutée avant
    // toute construction de chemin, OwnerOnly sans owner_column. `assert!` : message explicite
    // identique, sans le macro `panic!` (purge de l'exemption de lint, tâche « Revue
    // 2026-09-29 »).
    assert!(
        !(matches!(E::read_policy(), AccessPolicy::OwnerOnly)
            || matches!(E::write_policy(), AccessPolicy::OwnerOnly))
            || E::owner_column().is_some(),
        "`{}` declares `AccessPolicy::OwnerOnly` with `owner_column` None — invalid MiryadResource declaration, refusing to mount its router",
        E::resource_name()
    );

    if let Some(filter_column) = E::filter_column() {
        let def = filter_column.def();
        // Colonne textuelle au sens sea-query : `String` ou `Text` — `filter` y reste réservé
        // (./core.sdd). `assert!` : même panic explicite que le garde ci-dessus, sans le macro
        // `panic!` (mod.sdd « Refuser au montage, par panic » — arbitrage 2026-09-27).
        assert!(
            matches!(def.get_column_type(), ColumnType::String(_) | ColumnType::Text),
            "`{}` declares `filter_column` on a non-textual column — `filter` is reserved for text columns, refusing to mount its router",
            E::resource_name()
        );
    }

    if let Some(owner_column) = E::owner_column() {
        let def = owner_column.def();
        // Colonne `i32` au sens sea-query : `ColumnType::Integer`, nullable accepté — la
        // valeur `None` relève de ../rbac.sdd, pas du montage. `rbac::evaluate` compare des
        // `sea_orm::Value` strictement : hors `Integer`, il ne matcherait jamais et refuserait
        // éternellement hors admin (mod.sdd « Refuser au montage, par panic » — arbitrage
        // 2026-09-29).
        assert!(
            matches!(def.get_column_type(), ColumnType::Integer),
            "`{}` declares `owner_column` on a non-`i32` column — `owner_column` must be `i32`, refusing to mount its router",
            E::resource_name()
        );
    }

    // ./mod.sdd « Montage de la liste » (amendement du 2026-11-13, issue #78) : une colonne
    // déclarée filtrable d'un type non pris en charge — hors `{entiers, booléen, texte}`,
    // l'ensemble où `rest::core` lie une valeur d'égalité typée (`typed_filter_value`) — refuse
    // le montage, comme `filter_column` non textuelle. Aucune contrainte de type sur
    // `sortable_columns`.
    for column in E::filterable_columns() {
        assert!(
            matches!(
                column.def().get_column_type(),
                ColumnType::TinyInteger
                    | ColumnType::SmallInteger
                    | ColumnType::Integer
                    | ColumnType::BigInteger
                    | ColumnType::Boolean
                    | ColumnType::Char(_)
                    | ColumnType::String(_)
                    | ColumnType::Text
            ),
            "`{}` declares filterable column `{}` of an unsupported type — filters support integer, boolean and text columns only, refusing to mount its router",
            E::resource_name(),
            column.as_str()
        );
    }

    // Même place, même mécanisme : une colonne filtrable ou triable portant un nom réservé de la
    // query string ne pourrait jamais être nommée comme critère ou comme tri (le nom réservé est
    // lu comme paramètre, jamais comme clé libre) — refusée au montage (issue #78).
    for column in E::filterable_columns().into_iter().chain(E::sortable_columns()) {
        assert!(
            !RESERVED_QUERY_NAMES.contains(&column.as_str()),
            "`{}` declares a filterable or sortable column named `{}` — `page`, `per_page`, `filter`, `sort` and `order` are reserved by the list query string, refusing to mount its router",
            E::resource_name(),
            column.as_str()
        );
    }

    let collection_path = format!("/{}", E::resource_name());
    let item_path = format!("/{}/{{id}}", E::resource_name());

    Router::new().nest(
        "/api/v1",
        Router::new()
            .route(&collection_path, get(list_handler::<E>).post(create_handler::<E>))
            .route(
                &item_path,
                get(get_handler::<E>)
                    .put(update_handler::<E>)
                    .delete(delete_handler::<E>),
            ),
    )
}

/// Rend la query string de la liste (amendement du 2026-11-13, issue #78) : les cinq noms
/// réservés sont lus comme tels, toute autre paire `nom=valeur` est un critère d'égalité par
/// colonne transmis brut à ./core.rs via `query::ListQuery` — une colonne de l'entité non
/// déclarée filtrable y tombe sous `InvalidQuery` (`400`, jamais ignorée), un nom inconnu de
/// l'entité y reste ignoré (tolérance d'entrée conservée, parité avec MCP). Les noms ne sont
/// jamais interpolés : seules les colonnes déclarées atteignent la requête. ./mod.rs ne valide
/// aucune colonne — la validation vit là où est leur connaissance, côté ./core.rs.
#[cfg(feature = "db")]
async fn list_handler<E: RestEntity>(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    Query(params): Query<HashMap<String, String>>,
) -> Result<Json<PagedResult<E::Model>>, RestError> {
    let page = parse_page_param(&params, "page")?;
    let per_page = parse_page_param(&params, "per_page")?;
    let filter = params.get("filter").cloned();
    let order_param = params.get("order").cloned();
    let (sort, suffix_order) = split_sort_direction(params.get("sort").map(String::as_str));
    // L'`order` explicite l'emporte sur la direction portée par le suffixe de `sort` (choix
    // documenté en `Tasks` de ./mod.sdd, boîte #78).
    let order = order_param.or_else(|| suffix_order.map(str::to_string));
    let mut filters: Vec<(String, String)> = params
        .into_iter()
        .filter(|(name, _)| !RESERVED_QUERY_NAMES.contains(&name.as_str()))
        .collect();
    // Ordre stable par nom pour une transmission déterministe (le plafond et les doublons se
    // vérifient côté ./core.rs).
    filters.sort_by_key(|entry| entry.0.clone());
    let query = crate::query::ListQuery { filters, sort, order };
    let page = core::list::<E>(&auth.db, &principal, page, per_page, filter.as_deref(), query).await?;
    Ok(Json(page))
}

/// Validation fonctionnelle de `page`/`per_page` (arbitrage du 2026-11-14, issue #78) : le
/// `deny` de type serde est retiré, la valeur brute non numérique est refusée `400` par
/// `RestError::InvalidQuery` (`./error.rs` la rend `400` ; `InvalidInput` rendrait `422`, hors
/// contrat ici). La normalisation en `[1, MAX]` reste l'objet de `Pagination::from_raw`, côté
/// ./core.rs — ./mod.rs ne passe que l'`Option` brute.
#[cfg(feature = "db")]
fn parse_page_param(params: &HashMap<String, String>, name: &str) -> Result<Option<u64>, RestError> {
    params
        .get(name)
        .map(|value| {
            value.parse::<u64>().map_err(|_| {
                RestError::InvalidQuery(format!(
                    "invalid `{name}` parameter: non-negative integer expected"
                ))
            })
        })
        .transpose()
}

/// Scinde `sort` de son suffixe de direction `:` — convention alignée le 2026-11-14 sur la note
/// `[?]` de `./core.sdd` : la partie avant le dernier `:` est le nom de colonne, le suffixe rend
/// ascendant s'il porte `asc` où qu'il soit, descendant sinon (`:` dans un nom de colonne n'est
/// pas échappable). Sans `:`, la direction reste l'affaire du seul paramètre `order`.
#[cfg(feature = "db")]
fn split_sort_direction(sort: Option<&str>) -> (Option<String>, Option<&'static str>) {
    let Some(sort) = sort else {
        return (None, None);
    };
    match sort.rsplit_once(':') {
        Some((name, direction)) => (
            Some(name.to_string()),
            Some(if direction.to_ascii_lowercase().contains("asc") {
                "asc"
            } else {
                "desc"
            }),
        ),
        None => (Some(sort.to_string()), None),
    }
}

#[cfg(feature = "db")]
async fn get_handler<E: RestEntity>(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    Path(id): Path<i32>,
) -> Result<Json<E::Model>, RestError> {
    Ok(Json(core::get::<E>(&auth.db, &principal, id).await?))
}

#[cfg(feature = "db")]
async fn create_handler<E: RestEntity>(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    Json(body): Json<E::Model>,
) -> Result<(StatusCode, Json<E::Model>), RestError> {
    Ok((
        StatusCode::CREATED,
        Json(core::create::<E>(&auth.db, &principal, body).await?),
    ))
}

#[cfg(feature = "db")]
async fn update_handler<E: RestEntity>(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    Path(id): Path<i32>,
    Json(body): Json<E::Model>,
) -> Result<Json<E::Model>, RestError> {
    Ok(Json(core::update::<E>(&auth.db, &principal, id, body).await?))
}

#[cfg(feature = "db")]
async fn delete_handler<E: RestEntity>(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    Path(id): Path<i32>,
) -> Result<StatusCode, RestError> {
    core::delete::<E>(&auth.db, &principal, id).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(feature = "db")]
#[cfg(test)]
mod tests;
