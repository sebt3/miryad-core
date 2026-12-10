use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::rejection::{JsonRejection, MissingJsonContentType};
use axum::extract::{FromRef, FromRequest, Request, State};
use axum::http::HeaderMap;
use axum::http::StatusCode;
use axum::http::header::CONTENT_TYPE;
use axum::response::IntoResponse;
use axum::{Extension, Json, Router};
use serde_json::{Value, json};
use vynil_core::hbs::HandleBars;

use crate::auth::{AuthPrincipal, MiryadAuthState};
use crate::mcp::error::McpError;
use crate::mcp::format::{RenderShape, render};
use crate::mcp::protocol::{
    InitializeResult, JsonRpcResponse, PROTOCOL_VERSION, ParsedRequest, ProtocolRejection, ToolDeclaration,
    parse_request,
};
use crate::mcp::registry::{DeclaredColumns, FilterType, McpOp, McpToolRegistry};

pub(super) const OPERATIONS: &[(&str, McpOp)] = &[
    ("_list", McpOp::List),
    ("_get", McpOp::Get),
    ("_create", McpOp::Create),
    ("_update", McpOp::Update),
    ("_delete", McpOp::Delete),
];

/// Monte `POST /mcp` — dispatch JSON-RPC 2.0 (`initialize`, `tools/list`, `tools/call`).
/// Réutilise `MiryadAuthState` (dual-auth, db) comme REST.
pub fn mcp_router<S>(registry: McpToolRegistry) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
    MiryadAuthState: FromRef<S>,
{
    Router::new()
        .route("/mcp", axum::routing::post(mcp_handler))
        .layer(Extension(Arc::new(registry)))
}

/// Corps de la requête sous la porte de contenu de `axum::Json` : les octets bruts sont
/// livrés à `parse_request` sans désérialisation préalable (`handler.sdd` — « corps en octets
/// sous Content-Type application/json »). Les rejets restent ceux d'axum, corps inchangés :
/// `Content-Type` absent ou hors `application/json` (suffixe `+json` accepté) → `415`
/// `MissingJsonContentType`, corps au-delà de la `DefaultBodyLimit` (`2MB`) → `413`
/// `BytesRejection`.
struct JsonBytes(Bytes);

impl<S: Send + Sync> FromRequest<S> for JsonBytes {
    type Rejection = JsonRejection;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        if !json_content_type(req.headers()) {
            // Le type de rejet est `#[non_exhaustive]` hors de sa crate : seul `Default` le pose.
            return Err(MissingJsonContentType::default().into());
        }
        let bytes = Bytes::from_request(req, state).await?;
        Ok(Self(bytes))
    }
}

/// Porte de contenu reprise de la règle `handler.sdd` : `application/json` (paramètres
/// acceptés) ou tout type `application/*+json` ; absent ou illisible → non JSON.
fn json_content_type(headers: &HeaderMap) -> bool {
    let Some(raw) = headers.get(CONTENT_TYPE).and_then(|value| value.to_str().ok()) else {
        return false;
    };
    let primary = raw
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    primary == "application/json"
        || primary
            .strip_prefix("application/")
            .is_some_and(|subtype| subtype.ends_with("+json"))
}

async fn mcp_handler(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    Extension(registry): Extension<Arc<McpToolRegistry>>,
    JsonBytes(body): JsonBytes,
) -> impl IntoResponse {
    let parsed = match parse_request(&body) {
        Ok(parsed) => parsed,
        Err(rejection) => return Json(rejection_response(&rejection)).into_response(),
    };

    // Notifications (pas d'id) : pas de réponse, HTTP 202 — un `id` nul explicite n'en
    // est plus une, `parse_request` la rend `-32600` (arbitré 2026-09-29).
    let request = match parsed {
        ParsedRequest::Notification => return StatusCode::ACCEPTED.into_response(),
        ParsedRequest::Call(request) => request,
    };

    let response = match request.method.as_str() {
        "initialize" => handle_initialize(request.id),
        "tools/list" => handle_tools_list(request.id, &registry),
        "tools/call" => handle_tools_call(request.id, request.params, &registry, &auth, &principal).await,
        other => error_response(request.id, &McpError::MethodNotFound(other.to_owned())),
    };

    Json(response).into_response()
}

/// Rejet d'enveloppe traduit par `./error.rs` seul : `-32700` (`ParseError`) et `-32600`
/// (`InvalidRequest`), réponse `200` à `id` `null` (règle « deux niveaux », arbitré
/// 2026-09-29) — les rejets de transport (`401`/`405`/`413`/`415`) restent HTTP.
fn rejection_response(rejection: &ProtocolRejection) -> JsonRpcResponse {
    let err = match rejection {
        ProtocolRejection::Parse => McpError::ParseError,
        ProtocolRejection::InvalidRequest => McpError::InvalidRequest,
    };
    error_response(Value::Null, &err)
}

/// Assemblage de toute réponse d'erreur par `./error.rs` seul : `rpc_code`, `wire_message`
/// (générique pour les `-32603`, le détail ne sort jamais sur le fil) et `data` — aucun
/// message, aucun code réécrit ici. Traces (arbitré 2026-09-29) : `error!` portant la
/// `Display` complète de tout `-32603` (base, rendu, interne), `warn!` sur `-32001`
/// (interdiction), aucune trace pour les autres codes — jamais les `arguments`, un corps
/// ou un secret.
fn error_response(id: Value, err: &McpError) -> JsonRpcResponse {
    match err.rpc_code() {
        // Codes de `McpError::rpc_code` — `-32603` base/rendu/interne et `-32001`
        // interdiction (`handler.sdd`, règle de trace).
        -32603 => tracing::error!("{err}"),
        -32001 => tracing::warn!("{err}"),
        _ => {}
    }
    match err.data() {
        Some(data) => JsonRpcResponse::err_with_data(id, err.rpc_code(), err.wire_message(), Some(data)),
        None => JsonRpcResponse::err(id, err.rpc_code(), err.wire_message()),
    }
}

/// `initialize` sans lire les `params` du client : le serveur annonce `PROTOCOL_VERSION`,
/// le client décide (arbitré 2026-09-29). La sérialisation de `InitializeResult` est la
/// seule source des clés wire (`protocolVersion`, `capabilities`, `serverInfo`).
fn handle_initialize(id: Value) -> JsonRpcResponse {
    let result = InitializeResult {
        protocol_version: PROTOCOL_VERSION,
        capabilities: json!({ "tools": {} }),
        server_info: json!({
            "name": env!("CARGO_PKG_NAME"),
            "version": env!("CARGO_PKG_VERSION"),
        }),
    };
    match serde_json::to_value(result) {
        Ok(value) => JsonRpcResponse::ok(id, value),
        Err(err) => error_response(id, &McpError::Render(err.to_string())),
    }
}

/// Cinq déclarations par entité, ordre déterministe (ressources par nom croissant puis
/// l'ordre fixe de `OPERATIONS`, arbitré 2026-09-29) ; `format` n'entre dans aucune
/// déclaration et les descriptions restent les littéraux de la spec.
fn handle_tools_list(id: Value, registry: &McpToolRegistry) -> JsonRpcResponse {
    let id_schema = json!({
        "type": "object",
        "properties": { "id": { "type": "integer" } },
        "required": ["id"],
    });

    let mut entities: Vec<(&'static str, DeclaredColumns)> = registry
        .entities
        .values()
        .map(|entity| (entity.resource_name(), entity.declared_columns()))
        .collect();
    entities.sort_unstable_by_key(|(name, _)| *name);
    let mut tools = Vec::with_capacity(entities.len().saturating_mul(OPERATIONS.len()));
    for (name, declared) in entities {
        tools.push(ToolDeclaration {
            name: format!("{name}_list"),
            description: format!("List {name}, paginated"),
            input_schema: list_input_schema(&declared),
        });
        tools.push(ToolDeclaration {
            name: format!("{name}_get"),
            description: format!("Get a single {name} by id"),
            input_schema: id_schema.clone(),
        });
        tools.push(ToolDeclaration {
            name: format!("{name}_create"),
            description: format!("Create a new {name}"),
            input_schema: json!({ "type": "object" }),
        });
        tools.push(ToolDeclaration {
            name: format!("{name}_update"),
            description: format!("Update an existing {name} by id"),
            // Copie littérale identique du schéma de `_get`/`_delete` (arbitré 2026-09-29).
            input_schema: json!({
                "type": "object",
                "properties": { "id": { "type": "integer" } },
                "required": ["id"],
            }),
        });
        tools.push(ToolDeclaration {
            name: format!("{name}_delete"),
            description: format!("Delete a {name} by id"),
            input_schema: id_schema.clone(),
        });
    }
    // Outils applicatifs (amendrement 2026-11-16, issue #86, FR-8) : après les entités, dans
    // l'ordre croissant de leur nom — un `BTreeMap` —, `name`, `description` et `inputSchema`
    // verbatim de l'enregistrement (aucune réécriture, aucun `additionalProperties` ajouté).
    for tool in registry.tools.values() {
        tools.push(ToolDeclaration {
            name: tool.name().to_string(),
            description: tool.description().to_string(),
            input_schema: tool.input_schema().clone(),
        });
    }

    match serde_json::to_value(tools) {
        Ok(tools) => JsonRpcResponse::ok(id, json!({ "tools": tools })),
        Err(err) => error_response(id, &McpError::Render(err.to_string())),
    }
}

/// `inputSchema` de `{name}_list` (issue #78, amendement du 2026-11-13 et 2026-11-16) : `page` et
/// `per_page` entiers, `filter` string (inconditionnel, schéma d'avant préservé) ; une propriété
/// par colonne filtrable, typée par son `FilterType` ; `sort` (enum des colonnes triables) et
/// `order` (`asc`|`desc`) seulement s'il y a des colonnes triables. Aucun `additionalProperties`,
/// aucun `required`.
fn list_input_schema(declared: &DeclaredColumns) -> Value {
    let mut properties = serde_json::Map::new();
    properties.insert("page".to_string(), json!({ "type": "integer" }));
    properties.insert("per_page".to_string(), json!({ "type": "integer" }));
    properties.insert("filter".to_string(), json!({ "type": "string" }));
    for (column, filter_type) in &declared.filterable {
        let json_type = match filter_type {
            FilterType::Integer => "integer",
            FilterType::Boolean => "boolean",
            FilterType::String => "string",
        };
        properties.insert(column.clone(), json!({ "type": json_type }));
    }
    if !declared.sortable.is_empty() {
        properties.insert(
            "sort".to_string(),
            json!({ "type": "string", "enum": declared.sortable }),
        );
        properties.insert(
            "order".to_string(),
            json!({ "type": "string", "enum": ["asc", "desc"] }),
        );
    }
    json!({ "type": "object", "properties": properties })
}

/// Absent ou `null`, `arguments` vaut l'objet vide `{}` (arbitré 2026-09-29) : les outils
/// sans clé requise (`_list`) fonctionnent sans arguments, les autres échouent
/// normalement en `-32602` (`MRD-MCP-005`) faute de la clé requise.
fn empty_arguments() -> Value {
    json!({})
}

#[derive(serde::Deserialize)]
struct ToolCallParams {
    name: String,
    #[serde(default = "empty_arguments")]
    arguments: Value,
}

fn parse_tool_name(name: &str) -> Option<(&str, McpOp)> {
    OPERATIONS
        .iter()
        .find_map(|(suffix, op)| name.strip_suffix(suffix).map(|resource| (resource, *op)))
}

async fn handle_tools_call(
    id: Value,
    params: Value,
    registry: &McpToolRegistry,
    auth: &MiryadAuthState,
    principal: &AuthPrincipal,
) -> JsonRpcResponse {
    let call: ToolCallParams = match serde_json::from_value(params) {
        Ok(call) => call,
        Err(err) => return error_response(id, &McpError::InvalidParams(err.to_string())),
    };

    // Absent ou `null`, `arguments` vaut `{}` (arbitré 2026-09-29) — les deux chemins, outil
    // applicatif comme entité, reçoivent cette forme.
    let arguments = match call.arguments {
        Value::Null => empty_arguments(),
        arguments => arguments,
    };

    // Outils applicatifs (amendrement 2026-11-16, issue #86) : consultation par nom **exact**
    // avant le découpage par suffixe ; trouvé → `AppTool::call`, sans `parse_tool_name`. La
    // collision entre les deux tables étant impossible par construction (./registry.sdd), cet
    // ordre n'est pas un contrat observable. Le résultat est rendu en `RenderShape::Record` par
    // le même mécanisme que `get` (arbitré 2026-11-16) ; toute erreur est traduite par
    // ./error.rs seul (`-32001`, `-32602`, `-32603`, `-32000` applicatif — aucun code nouveau),
    // traces comprises (`error_response`).
    if let Some(tool) = registry.tools.get(&call.name) {
        return match tool.call(&auth.db, principal, arguments).await {
            Ok(data) => {
                let mut engine = HandleBars::new();
                match render(&mut engine, &registry.format, RenderShape::Record, &data) {
                    Ok(text) => {
                        JsonRpcResponse::ok(id, json!({ "content": [{ "type": "text", "text": text }] }))
                    }
                    Err(err) => error_response(id, &err),
                }
            }
            Err(err) => error_response(id, &err),
        };
    }

    let Some((resource_name, op)) = parse_tool_name(&call.name) else {
        return error_response(id, &McpError::UnknownTool(call.name));
    };
    let Some(entity) = registry.entities.get(resource_name) else {
        return error_response(id, &McpError::UnknownTool(call.name.clone()));
    };

    match entity.call(op, &auth.db, principal, arguments).await {
        Ok(data) => {
            // Suppression commise : confirmation fixe `deleted`, sans gabarit — le rendu
            // d'un `Value::Null` ne doit pas pouvoir échouer après coup (arbitré 2026-09-29).
            if op == McpOp::Delete {
                return JsonRpcResponse::ok(
                    id,
                    json!({ "content": [{ "type": "text", "text": "deleted" }] }),
                );
            }
            let shape = if op == McpOp::List {
                RenderShape::List
            } else {
                RenderShape::Record
            };
            let mut engine = HandleBars::new();
            match render(&mut engine, &registry.format, shape, &data) {
                Ok(text) => JsonRpcResponse::ok(id, json!({ "content": [{ "type": "text", "text": text }] })),
                Err(err) => error_response(id, &err),
            }
        }
        Err(err) => error_response(id, &err),
    }
}

#[cfg(test)]
mod tests;
