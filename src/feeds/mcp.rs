//! Surface MCP du module flux (features `feeds` et `mcp`) — contrat porté par `./mcp.sdd`
//! (lot 2, case F18).
//!
//! La surface jumelle de `./rest.rs` : aucune logique propre — résoudre l'utilisateur par
//! `resolve_user`, appeler `./subscriptions.rs` et `./entries.rs`, traduire l'erreur. Les sept
//! outils sont des outils applicatifs (`AccessPolicy::Public`, hors parité CRUD de
//! `/src/mcp/registry.sdd`) : la parité avec REST est ici la donnée rendue, la même valeur JSON
//! que la route jumelle ; les opérations sans corps rendent `{"ok": true}`. Aucun argument
//! d'utilisateur : l'identité vient du principal, jamais des arguments (`Must not`).

use sea_orm::DatabaseConnection;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::auth::AuthPrincipal;
use crate::feeds::config::FeedsService;
use crate::feeds::error::{FeedsError, FeedsFailure};
use crate::feeds::{entries, subscriptions};
use crate::mcp::{McpError, McpToolRegistry};
use crate::query::Pagination;
use crate::resource::AccessPolicy;
use crate::users::resolve_user;

/// Traduction explicite des `FeedsFailure` du module en `McpError` — `Must` de ./mcp.sdd :
/// `001`, `002` et `006` → `InvalidParams`, `003` → `NotFound`, `004` et `005` → `Internal`,
/// un `DbErr` nu → `Database`. Le message porté est celui, fixe et borné, de ./error.rs — jamais
/// une valeur venue des arguments.
fn to_mcp_error(failure: FeedsFailure) -> McpError {
    match failure {
        FeedsFailure::Db(db_err) => McpError::Database(db_err),
        FeedsFailure::Invalid(err) => error_to_mcp_error(err),
    }
}

/// Même table pour les `FeedsError` nues. L'arme non exhaustive `InvalidConfig` (`004`) et
/// `NotConfigured` (`005`) tombent dans le bras `Internal`, comme les futures variantes.
fn error_to_mcp_error(err: FeedsError) -> McpError {
    match err {
        FeedsError::InvalidUrl | FeedsError::FeedUnavailable | FeedsError::SubscriptionLimit => {
            McpError::InvalidParams(err.message())
        }
        FeedsError::NotFound => McpError::NotFound,
        other => McpError::Internal(other.message()),
    }
}

/// Schéma d'entrée d'un outil — `Must` de ./mcp.sdd : objet fermé (`additionalProperties:
/// false`) déclarant ses propriétés et ses requis.
fn schema_fermes(proprietes: &Value, requis: &[&str]) -> Value {
    json!({
        "type": "object",
        "properties": proprietes,
        "required": requis,
        "additionalProperties": false,
    })
}

/// Lecture des arguments après validation du schéma (défensive : le schéma fermé rejette déjà
/// tout écart avant l'appel du gestionnaire, `/src/mcp/app_tool.rs`) ; un échec de désérialisation
/// est un `InvalidParams` sans base touchée.
fn lire_arguments<T: DeserializeOwned>(arguments: Value) -> Result<T, McpError> {
    serde_json::from_value(arguments).map_err(|err| McpError::InvalidParams(err.to_string()))
}

/// L'identifiant de l'utilisateur du principal (`Must` de ./mcp.sdd : agir sur l'utilisateur de
/// `resolve_user(db, subject, email)`, jamais d'argument utilisateur).
async fn proprietaire(db: &DatabaseConnection, principal: &AuthPrincipal) -> Result<i32, McpError> {
    let utilisateur = resolve_user(db, &principal.subject, principal.email.as_deref()).await?;
    Ok(utilisateur.id)
}

/// Rendu de la donnée : la même sérialisation que le `Json` de la route jumelle (`serde_json`).
fn donnee<T: Serialize>(valeur: T) -> Result<Value, McpError> {
    serde_json::to_value(valeur).map_err(|err| McpError::Render(err.to_string()))
}

/// Enregistre, en `AccessPolicy::Public`, les sept outils flux du contrat `Exposes` de ./mcp.sdd
/// et rend le registre pour l'enchaînement. Aucune logique propre : chaque gestionnaire lit ses
/// arguments validés par son schéma fermé, résout l'utilisateur du principal, appelle
/// ./subscriptions.rs ou ./entries.rs et traduit l'erreur ; la donnée rendue est celle de la
/// route REST jumelle, les opérations sans corps rendant `{"ok": true}`.
#[must_use]
pub fn register_feed_tools(registry: &mut McpToolRegistry, service: FeedsService) -> &mut McpToolRegistry {
    outils_abonnements(registry, &service);
    outils_lecture_des_entrees(registry, &service);
    outils_etat_des_entrees(registry, service);
    registry
}

/// Les lectures et écritures d'abonnements : liste paginée, souscription (vue rendue, comme la
/// route `POST` qui rend la même vue quel que soit le statut), désabonnement sans corps.
fn outils_abonnements(registry: &mut McpToolRegistry, service: &FeedsService) {
    let svc = service.clone();
    registry.register_tool(
        "feeds_subscriptions_list",
        "List the calling user's feed subscriptions, by feed id, paginated.",
        schema_fermes(
            &json!({
                "page": {"type": "integer"},
                "per_page": {"type": "integer"},
            }),
            &[],
        ),
        AccessPolicy::Public,
        move |db, principal, arguments| {
            let service = svc.clone();
            async move {
                #[derive(serde::Deserialize)]
                struct Params {
                    page: Option<u64>,
                    per_page: Option<u64>,
                }
                let params: Params = lire_arguments(arguments)?;
                let id = proprietaire(&db, &principal).await?;
                let page = subscriptions::list_subscriptions(
                    &service,
                    id,
                    Pagination::from_raw(params.page, params.per_page),
                )
                .await
                .map_err(to_mcp_error)?;
                donnee(page)
            }
        },
    );
    let svc = service.clone();
    registry.register_tool(
        "feeds_subscribe",
        "Subscribe the calling user to a feed URL, fetching it if unknown.",
        schema_fermes(&json!({"url": {"type": "string"}}), &["url"]),
        AccessPolicy::Public,
        move |db, principal, arguments| {
            let service = svc.clone();
            async move {
                #[derive(serde::Deserialize)]
                struct Params {
                    url: String,
                }
                let params: Params = lire_arguments(arguments)?;
                let id = proprietaire(&db, &principal).await?;
                let (vue, _cree) = subscriptions::subscribe(&service, id, &params.url)
                    .await
                    .map_err(to_mcp_error)?;
                donnee(vue)
            }
        },
    );
    let svc = service.clone();
    registry.register_tool(
        "feeds_unsubscribe",
        "Remove one of the calling user's feed subscriptions by feed id.",
        schema_fermes(&json!({"feed_id": {"type": "integer"}}), &["feed_id"]),
        AccessPolicy::Public,
        move |db, principal, arguments| {
            let service = svc.clone();
            async move {
                #[derive(serde::Deserialize)]
                struct Params {
                    feed_id: i32,
                }
                let params: Params = lire_arguments(arguments)?;
                let id = proprietaire(&db, &principal).await?;
                subscriptions::unsubscribe(&service, id, params.feed_id)
                    .await
                    .map_err(to_mcp_error)?;
                Ok(json!({"ok": true}))
            }
        },
    );
}

/// Les lectures d'entrées : liste filtrée paginée, détail avec le contenu complet.
fn outils_lecture_des_entrees(registry: &mut McpToolRegistry, service: &FeedsService) {
    let svc = service.clone();
    registry.register_tool(
        "feeds_entries_list",
        "List the calling user's feed entries, newest id first, paginated and filtered.",
        schema_fermes(
            &json!({
                "feed_id": {"type": "integer"},
                "unread": {"type": "boolean"},
                "liked": {"type": "boolean"},
                "page": {"type": "integer"},
                "per_page": {"type": "integer"},
            }),
            &[],
        ),
        AccessPolicy::Public,
        move |db, principal, arguments| {
            let service = svc.clone();
            async move {
                #[derive(serde::Deserialize)]
                struct Params {
                    feed_id: Option<i32>,
                    unread: Option<bool>,
                    liked: Option<bool>,
                    page: Option<u64>,
                    per_page: Option<u64>,
                }
                let params: Params = lire_arguments(arguments)?;
                let id = proprietaire(&db, &principal).await?;
                let filtre = entries::EntryFilter {
                    feed_id: params.feed_id,
                    unread_only: params.unread.unwrap_or(false),
                    liked_only: params.liked.unwrap_or(false),
                };
                let page = entries::list_entries(
                    &service,
                    id,
                    &filtre,
                    Pagination::from_raw(params.page, params.per_page),
                )
                .await
                .map_err(to_mcp_error)?;
                donnee(page)
            }
        },
    );
    let svc = service.clone();
    registry.register_tool(
        "feeds_entry_get",
        "Read one of the calling user's feed entries, with its full content.",
        schema_fermes(&json!({"id": {"type": "integer"}}), &["id"]),
        AccessPolicy::Public,
        move |db, principal, arguments| {
            let service = svc.clone();
            async move {
                #[derive(serde::Deserialize)]
                struct Params {
                    id: i64,
                }
                let params: Params = lire_arguments(arguments)?;
                let id = proprietaire(&db, &principal).await?;
                let detail = entries::get_entry(&service, id, params.id)
                    .await
                    .map_err(to_mcp_error)?;
                donnee(detail)
            }
        },
    );
}

/// Les écritures d'état des entrées : drapeaux `read`/`liked` d'une entrée sans corps rendu,
/// marquage en lot jusqu'à une borne (le compteur `marked` de la route jumelle).
fn outils_etat_des_entrees(registry: &mut McpToolRegistry, service: FeedsService) {
    let svc = service.clone();
    registry.register_tool(
        "feeds_entry_set_state",
        "Set one of the calling user's read or liked flags on a feed entry.",
        schema_fermes(
            &json!({
                "id": {"type": "integer"},
                "read": {"type": "boolean"},
                "liked": {"type": "boolean"},
            }),
            &["id"],
        ),
        AccessPolicy::Public,
        move |db, principal, arguments| {
            let service = svc.clone();
            async move {
                #[derive(serde::Deserialize)]
                struct Params {
                    id: i64,
                    read: Option<bool>,
                    liked: Option<bool>,
                }
                let params: Params = lire_arguments(arguments)?;
                let id = proprietaire(&db, &principal).await?;
                let changement = entries::EntryStateChange {
                    read: params.read,
                    liked: params.liked,
                };
                entries::set_entry_state(&service, id, params.id, changement)
                    .await
                    .map_err(to_mcp_error)?;
                Ok(json!({"ok": true}))
            }
        },
    );
    registry.register_tool(
        "feeds_entries_mark_all_read",
        "Mark the calling user's unread feed entries read, up to an id, one feed or all.",
        schema_fermes(
            &json!({
                "up_to": {"type": "integer"},
                "feed_id": {"type": "integer"},
            }),
            &["up_to"],
        ),
        AccessPolicy::Public,
        move |db, principal, arguments| {
            let service = service.clone();
            async move {
                #[derive(serde::Deserialize)]
                struct Params {
                    up_to: i64,
                    feed_id: Option<i32>,
                }
                let params: Params = lire_arguments(arguments)?;
                let id = proprietaire(&db, &principal).await?;
                let marque = entries::mark_all_read(&service, id, params.feed_id, params.up_to)
                    .await
                    .map_err(to_mcp_error)?;
                Ok(json!({"marked": marque}))
            }
        },
    );
}
