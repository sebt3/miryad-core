//! Surface MCP du module notifications (features `notifications` et `mcp`) — contrat porté par
//! `./mcp.sdd` (lot 2, case N12).
//!
//! La surface jumelle de `./rest.rs` : aucune logique propre — résoudre l'utilisateur par
//! `resolve_user`, appeler `./inbox.rs` et `./preferences.rs`, traduire l'erreur. Les dix outils
//! sont des outils applicatifs (`AccessPolicy::Public`, hors parité CRUD de
//! `/src/mcp/registry.sdd`) : la parité avec REST est ici la donnée rendue, la même valeur JSON
//! que la route jumelle ; les opérations sans corps rendent `{"ok": true}`. Aucun argument
//! d'utilisateur : l'identité vient du principal, jamais des arguments (`Must not`).

use sea_orm::DatabaseConnection;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::auth::AuthPrincipal;
use crate::mcp::{McpError, McpToolRegistry};
use crate::notifications::error::{NotificationsError, NotificationsFailure};
use crate::notifications::{inbox, preferences};
use crate::query::Pagination;
use crate::resource::AccessPolicy;
use crate::users::resolve_user;

/// Traduction explicite des `NotificationsFailure` du module en `McpError` — `Must` de
/// ./mcp.sdd : `001` et `002` → `InvalidParams`, `003` → `NotFound`, `004` et `005` → `Internal`,
/// un `DbErr` nu → `Database`. Le message porté est celui, fixe et borné, de ./error.rs — jamais
/// une valeur venue des arguments.
fn to_mcp_error(failure: NotificationsFailure) -> McpError {
    match failure {
        NotificationsFailure::Db(db_err) => McpError::Database(db_err),
        NotificationsFailure::Invalid(err) => error_to_mcp_error(err),
    }
}

/// Même table pour les `NotificationsError` nues (`list_kinds`, sans passage par la base).
/// L'arme non exhaustive `InvalidRegistration` (`004`) et `NotConfigured` (`005`) tombent dans
/// le bras `Internal`, comme les futures variantes.
fn error_to_mcp_error(err: NotificationsError) -> McpError {
    match err {
        NotificationsError::UnknownKind | NotificationsError::InvalidScope => {
            McpError::InvalidParams(err.message())
        }
        NotificationsError::NotFound => McpError::NotFound,
        other => McpError::Internal(other.message()),
    }
}

/// Schéma d'entrée d'un outil — `Must` de ./mcp.sdd : objet fermé (`additionalProperties:
/// false`) déclarant ses propriétés et ses requis (tableau vide assumé quand l'outil n'a aucun
/// paramètre).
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
async fn destinataire(db: &DatabaseConnection, principal: &AuthPrincipal) -> Result<i32, McpError> {
    let utilisateur = resolve_user(db, &principal.subject, principal.email.as_deref()).await?;
    Ok(utilisateur.id)
}

/// Rendu de la donnée : la même sérialisation que le `Json` de la route jumelle (`serde_json`).
fn donnee<T: Serialize>(valeur: T) -> Result<Value, McpError> {
    serde_json::to_value(valeur).map_err(|err| McpError::Render(err.to_string()))
}

/// Enregistre, en `AccessPolicy::Public`, les dix outils notifications du contrat `Exposes` de
/// ./mcp.sdd et rend le registre pour l'enchaînement. Aucune logique propre : chaque gestionnaire
/// lit ses arguments validés par son schéma fermé, résout l'utilisateur du principal, appelle
/// ./inbox.rs ou ./preferences.rs et traduit l'erreur ; la donnée rendue est celle de la route
/// REST jumelle, les opérations sans corps rendant `{"ok": true}`.
#[must_use]
pub fn register_notification_tools(registry: &mut McpToolRegistry) -> &mut McpToolRegistry {
    outils_inbox(registry);
    outils_marquage(registry);
    outils_preferences(registry);
    registry
}

/// Les trois lectures de l'inbox : groupes, éléments d'un groupe, compteurs.
fn outils_inbox(registry: &mut McpToolRegistry) {
    registry.register_tool(
        "notifications_list",
        "List the calling user's notification groups, newest first, paginated.",
        schema_fermes(
            &json!({
                "include_read": {"type": "boolean"},
                "page": {"type": "integer"},
                "per_page": {"type": "integer"},
            }),
            &[],
        ),
        AccessPolicy::Public,
        |db, principal, arguments| async move {
            #[derive(serde::Deserialize)]
            struct Params {
                include_read: Option<bool>,
                page: Option<u64>,
                per_page: Option<u64>,
            }
            let params: Params = lire_arguments(arguments)?;
            let id = destinataire(&db, &principal).await?;
            let groupes = inbox::list_groups(
                &db,
                id,
                params.include_read.unwrap_or(false),
                Pagination::from_raw(params.page, params.per_page),
            )
            .await
            .map_err(to_mcp_error)?;
            donnee(groupes)
        },
    );
    registry.register_tool(
        "notifications_items",
        "List the calling user's notifications of one (kind, scope) group, paginated.",
        schema_fermes(
            &json!({
                "kind": {"type": "string"},
                "scope": {"type": "string"},
                "include_read": {"type": "boolean"},
                "page": {"type": "integer"},
                "per_page": {"type": "integer"},
            }),
            &["kind", "scope"],
        ),
        AccessPolicy::Public,
        |db, principal, arguments| async move {
            #[derive(serde::Deserialize)]
            struct Params {
                kind: String,
                scope: String,
                include_read: Option<bool>,
                page: Option<u64>,
                per_page: Option<u64>,
            }
            let params: Params = lire_arguments(arguments)?;
            let id = destinataire(&db, &principal).await?;
            let elements = inbox::list_items(
                &db,
                id,
                &params.kind,
                &params.scope,
                params.include_read.unwrap_or(false),
                Pagination::from_raw(params.page, params.per_page),
            )
            .await
            .map_err(to_mcp_error)?;
            donnee(elements)
        },
    );
    registry.register_tool(
        "notifications_count",
        "Count the calling user's unread notifications and unread groups.",
        schema_fermes(&json!({}), &[]),
        AccessPolicy::Public,
        |db, principal, _arguments| async move {
            let id = destinataire(&db, &principal).await?;
            let compteurs = inbox::counts(&db, id).await.map_err(to_mcp_error)?;
            donnee(compteurs)
        },
    );
}

/// Les trois marquages : une notification, un groupe jusqu'à sa borne, tout jusqu'à la borne.
fn outils_marquage(registry: &mut McpToolRegistry) {
    registry.register_tool(
        "notifications_mark_read",
        "Mark one of the calling user's notifications read.",
        schema_fermes(&json!({"id": {"type": "integer"}}), &["id"]),
        AccessPolicy::Public,
        |db, principal, arguments| async move {
            #[derive(serde::Deserialize)]
            struct Params {
                id: i64,
            }
            let params: Params = lire_arguments(arguments)?;
            let id = destinataire(&db, &principal).await?;
            inbox::mark_read(&db, id, params.id).await.map_err(to_mcp_error)?;
            Ok(json!({"ok": true}))
        },
    );
    registry.register_tool(
        "notifications_mark_group_read",
        "Mark the calling user's notifications of one (kind, scope) group read, up to an id.",
        schema_fermes(
            &json!({
                "kind": {"type": "string"},
                "scope": {"type": "string"},
                "up_to": {"type": "integer"},
            }),
            &["kind", "scope", "up_to"],
        ),
        AccessPolicy::Public,
        |db, principal, arguments| async move {
            #[derive(serde::Deserialize)]
            struct Params {
                kind: String,
                scope: String,
                up_to: i64,
            }
            let params: Params = lire_arguments(arguments)?;
            let id = destinataire(&db, &principal).await?;
            let marque = inbox::mark_group_read(&db, id, &params.kind, &params.scope, params.up_to)
                .await
                .map_err(to_mcp_error)?;
            Ok(json!({"marked": marque}))
        },
    );
    registry.register_tool(
        "notifications_mark_all_read",
        "Mark all the calling user's notifications read, up to an id.",
        schema_fermes(&json!({"up_to": {"type": "integer"}}), &["up_to"]),
        AccessPolicy::Public,
        |db, principal, arguments| async move {
            #[derive(serde::Deserialize)]
            struct Params {
                up_to: i64,
            }
            let params: Params = lire_arguments(arguments)?;
            let id = destinataire(&db, &principal).await?;
            let marque = inbox::mark_all_read(&db, id, params.up_to)
                .await
                .map_err(to_mcp_error)?;
            Ok(json!({"marked": marque}))
        },
    );
}

/// Les préférences : catalogue des types notifiables, liste, ajout et retrait de coupure.
fn outils_preferences(registry: &mut McpToolRegistry) {
    registry.register_tool(
        "notifications_kinds",
        "List the notifiable event kinds the notifications can arrive from.",
        schema_fermes(&json!({}), &[]),
        AccessPolicy::Public,
        |_db, _principal, _arguments| async move {
            let catalogue = preferences::list_kinds().map_err(error_to_mcp_error)?;
            donnee(catalogue)
        },
    );
    registry.register_tool(
        "notifications_mutes_list",
        "List the calling user's notification mutes.",
        schema_fermes(&json!({}), &[]),
        AccessPolicy::Public,
        |db, principal, _arguments| async move {
            let id = destinataire(&db, &principal).await?;
            let coupures = preferences::list_mutes(&db, id).await.map_err(to_mcp_error)?;
            donnee(coupures)
        },
    );
    registry.register_tool(
        "notifications_mute_add",
        "Mute a notifiable kind for the calling user, all scopes or one given scope.",
        schema_fermes(
            &json!({
                "kind": {"type": "string"},
                "scope": {"type": "string"},
            }),
            &["kind"],
        ),
        AccessPolicy::Public,
        |db, principal, arguments| async move {
            #[derive(serde::Deserialize)]
            struct Params {
                kind: String,
                scope: Option<String>,
            }
            let params: Params = lire_arguments(arguments)?;
            let id = destinataire(&db, &principal).await?;
            let coupure = preferences::add_mute(&db, id, &params.kind, params.scope.as_deref())
                .await
                .map_err(to_mcp_error)?;
            donnee(coupure)
        },
    );
    registry.register_tool(
        "notifications_mute_remove",
        "Remove one of the calling user's notification mutes by id.",
        schema_fermes(&json!({"id": {"type": "integer"}}), &["id"]),
        AccessPolicy::Public,
        |db, principal, arguments| async move {
            #[derive(serde::Deserialize)]
            struct Params {
                id: i32,
            }
            let params: Params = lire_arguments(arguments)?;
            let id = destinataire(&db, &principal).await?;
            preferences::remove_mute(&db, id, params.id)
                .await
                .map_err(to_mcp_error)?;
            Ok(json!({"ok": true}))
        },
    );
}
