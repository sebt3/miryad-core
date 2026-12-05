//! Surface MCP du module flux (features `feeds` et `mcp`) — contrat porté par `./mcp.sdd`
//! (lot 2, case F18).
//!
//! La surface jumelle de `./rest.rs` : aucune logique propre — résoudre l'utilisateur par
//! `resolve_user`, appeler `./subscriptions.rs` et `./entries.rs`, traduire l'erreur. Les sept
//! outils sont des outils applicatifs (`AccessPolicy::Public`, hors parité CRUD de
//! `/src/mcp/registry.sdd`) : la parité avec REST est ici la donnée rendue, la même valeur JSON
//! que la route jumelle ; les opérations sans corps rendent `{"ok": true}`. Aucun argument
//! d'utilisateur : l'identité vient du principal, jamais des arguments (`Must not`).
//!
//! Sous la feature `embedding` (amendement 2026-11-29 de ./mcp.sdd, case V8) s'ajoute la face
//! recherche : `register_feed_search_tool` enregistre `feeds_entries_search`, même donnée que la
//! route jumelle `feeds_search_router` de ./rest.rs — schéma et traduction d'erreur empruntés à
//! `/src/embedding/mcp.rs`, base du service, aucune logique propre.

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

/// Table vectorisée des entrées, cible de `register_feed_entries` (`./vector.sdd`,
/// `TABLE_ENTREES` de ./search.rs) : son absence dans le service est une erreur de montage.
#[cfg(feature = "embedding")]
const TABLE_ENTREES: &str = "miryad_feeds_entries";

/// Enregistre `feeds_entries_search` en `AccessPolicy::Public` à côté des sept outils
/// (amendement 2026-11-29 de ./mcp.sdd — DSD `embedding` `FR-8`) et rend le registre pour
/// l'enchaînement. Aucune logique propre : le gestionnaire lit ses arguments validés par le
/// schéma `search_input_schema` de `/src/embedding/mcp.rs`, résout l'utilisateur de `resolve_user`
/// sur la base du **service** — jamais la base d'état que le dispatch passe au gestionnaire —,
/// appelle `search_entries` de ./search.rs et traduit l'erreur par `mcp_error` du même module
/// embedding. La donnée rendue est la même valeur JSON que le `Json` de la route jumelle
/// (`feeds_search_router` de ./rest.rs, case V7). Aucun argument d'utilisateur : l'identité vient
/// du principal (`Must not`).
///
/// # Panics
///
/// Refuse à l'enregistrement, comme `feeds_search_router` de ./rest.rs (erreur de programmation) :
/// la table des entrées de flux doit être enregistrée dans le `service` (`register_feed_entries`
/// de ./vector.sdd). Le message cite la table.
#[cfg(feature = "embedding")]
#[must_use]
pub fn register_feed_search_tool(
    registry: &mut McpToolRegistry,
    service: crate::embedding::config::EmbeddingService,
) -> &mut McpToolRegistry {
    // Erreur de programmation, jamais une requête : la cible doit être enregistrée au montage.
    assert!(
        service.target(TABLE_ENTREES).is_some(),
        "`feeds` has no embedding target registered for table `{TABLE_ENTREES}` — refusing to register its search tool",
    );
    registry.register_tool(
        "feeds_entries_search",
        "Semantically search the calling user's subscribed feed entries, nearest first.",
        crate::embedding::mcp::search_input_schema(),
        AccessPolicy::Public,
        move |_db, principal, arguments| {
            let service = service.clone();
            async move {
                #[derive(serde::Deserialize)]
                struct Params {
                    q: String,
                    limit: Option<u64>,
                    max_distance: Option<f64>,
                }
                let params: Params = lire_arguments(arguments)?;
                let id = proprietaire(service.db(), &principal).await?;
                let rendu = crate::feeds::search::search_entries(
                    &service,
                    id,
                    crate::embedding::search::SearchParams {
                        query: params.q,
                        limit: params.limit,
                        max_distance: params.max_distance,
                    },
                )
                .await
                .map_err(crate::embedding::mcp::mcp_error)?;
                donnee(rendu)
            }
        },
    );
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

#[cfg(all(test, feature = "embedding"))]
mod tests {
    //! Les tests de la face recherche (./mcp.sdd, amendement 2026-11-29, case V8) : la parité
    //! outil/route est mordue sur le banc PostgreSQL (`mod banc_pg`, la voie vectorielle exige
    //! `vector_dims`/`<=>`), patron de `/src/embedding/mcp.rs`. Trois verrous de surface
    //! accompagnent le `Scenario` — ce que `search_entries` de ./search.rs ne peut pas prouver :
    //! le schéma publié est celui de la recherche (`search_input_schema`), `register_feed_tools`
    //! reste à sept outils avec la recherche enregistrée à côté, et l'enregistrement refuse un
    //! service sans la cible des entrées (panique, comme `feeds_search_router` de ./rest.rs).
    //! La base d'état est SQLite migrée (authentification seule), la base du service est le banc
    //! ou un `MockDatabase` PostgreSQL ; aucune n'est interchangeable.

    use super::register_feed_search_tool;
    use super::register_feed_tools;
    use crate::auth::oidc::MockOidcClient;
    use crate::auth::{MiryadAuthState, issue_token};
    use crate::embedding::config::EmbeddingService;
    use crate::embedding::mcp::search_input_schema;
    use crate::embedding::provider::EmbeddingProvider;
    use crate::embedding::test_support::ScriptedProvider;
    use crate::feeds::config::{FeedsLimits, FeedsService};
    use crate::feeds::policy::FeedsNetPolicy;
    use crate::feeds::vector::register_feed_entries;
    use crate::mcp::{McpToolRegistry, OutputFormat, mcp_router};
    use crate::migration::Migrator;
    use crate::users::resolve_user;
    use axum::Router;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use sea_orm::ConnectOptions;
    use sea_orm::Database;
    use sea_orm::DatabaseConnection;
    use sea_orm::DbBackend;
    use sea_orm::MockDatabase;
    use sea_orm_migration::MigratorTrait as _;
    use serde_json::{Value as Json, json};
    use std::sync::Arc;
    use tower::ServiceExt;

    /// Le nom de l'outil du contrat `Exposes` (amendement 2026-11-29 de ./mcp.sdd).
    const OUTIL: &str = "feeds_entries_search";

    /// Les huit noms attendus quand les deux enregistrements sont joués : les sept de
    /// `register_feed_tools` plus `feeds_entries_search`, triés (le `Must` « `register_feed_tools`
    /// reste à sept outils » vu de la face recherche).
    const NOMS_HUIT_OUTILS: [&str; 8] = [
        "feeds_entries_list",
        "feeds_entries_mark_all_read",
        "feeds_entries_search",
        "feeds_entry_get",
        "feeds_entry_set_state",
        "feeds_subscribe",
        "feeds_subscriptions_list",
        "feeds_unsubscribe",
    ];

    // ── Bancs et état d'authentification ───────────────────────────────────────────────

    /// Base SQLite en mémoire migrée, une seule connexion (base d'état pour l'authentification,
    /// jamais base du service : la recherche est sur la base du service).
    async fn base() -> DatabaseConnection {
        let mut opts = ConnectOptions::new("sqlite::memory:");
        opts.max_connections(1).min_connections(1);
        let db = Database::connect(opts)
            .await
            .expect("base SQLite mémoire ouverte");
        Migrator::up(&db, None)
            .await
            .expect("les migrations de la crate montent la base de test");
        db
    }

    /// Base PostgreSQL factice : `MockDatabase` à zéro attente, aucune requête possible (patron
    /// de `../vector.rs`).
    fn mock_pg() -> DatabaseConnection {
        MockDatabase::new(DbBackend::Postgres).into_connection()
    }

    /// Service d'embedding portant la cible des entrées, monté sur `db` ; le `fournisseur` est
    /// celui du banc (voie vectorielle), le script vide vaut service sans fournisseur utile.
    fn service(service_base: DatabaseConnection, fournisseur: Arc<ScriptedProvider>) -> EmbeddingService {
        let fournisseur_dyn: Arc<dyn EmbeddingProvider> = fournisseur;
        let service = EmbeddingService::new(service_base)
            .expect("la base PostgreSQL se monte")
            .with_provider(fournisseur_dyn)
            .expect("le fournisseur se monte");
        register_feed_entries(service).expect("les entrées s'enregistrent")
    }

    /// État d'authentification minimal (patron de /src/rest/tokens.rs).
    fn test_state(db: DatabaseConnection) -> MiryadAuthState {
        MiryadAuthState {
            oidc_client: Arc::new(MockOidcClient::default()),
            cookie_key: ::cookie::Key::from(&[0u8; 64]),
            post_login_redirect: "/".to_string(),
            post_logout_redirect: "/".to_string(),
            db,
            secure_cookies: false,
            token_pepper: "test-pepper".to_string(),
        }
    }

    /// ana : base SQLite migrée, ligne résolue, Bearer émis. Rend (base, token).
    async fn compte_ana() -> (DatabaseConnection, String) {
        let db = base().await;
        resolve_user(&db, "ana", None).await.expect("ana existe");
        let token = issue_token(&db, "ana", "test", None, "test-pepper")
            .await
            .expect("issuing succeeds")
            .token;
        (db, token)
    }

    // ── Requêtes MCP et REST ───────────────────────────────────────────────────────────

    fn request(method: &str, uri: &str, token: &str, body: Option<Json>) -> Request<Body> {
        let builder = Request::builder()
            .method(method)
            .uri(uri)
            .header("Authorization", format!("Bearer {token}"))
            .header("Content-Type", "application/json");
        match body {
            Some(value) => builder
                .body(Body::from(value.to_string()))
                .expect("valid request"),
            None => builder.body(Body::empty()).expect("valid request"),
        }
    }

    async fn json_body(resp: axum::response::Response) -> Json {
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .expect("readable body");
        serde_json::from_slice(&bytes).expect("valid JSON body")
    }

    /// Requête REST authentifiée rendant statut + corps JSON (voie de la parité).
    async fn rest(app: &Router, method: &str, uri: &str, token: &str) -> (StatusCode, Json) {
        let resp = app
            .clone()
            .oneshot(request(method, uri, token, None))
            .await
            .expect("router does not fail");
        let status = resp.status();
        (status, json_body(resp).await)
    }

    /// Enveloppe JSON-RPC envoyée nue sur `POST /mcp`.
    async fn rpc(app: &Router, token: &str, enveloppe: Json) -> Json {
        let resp = app
            .clone()
            .oneshot(request("POST", "/mcp", token, Some(enveloppe)))
            .await
            .expect("router does not fail");
        assert_eq!(resp.status(), StatusCode::OK, "le fil MCP répond en HTTP 200");
        json_body(resp).await
    }

    /// Appel `tools/call` : l'enveloppe de réponse complète — succès comme erreur s'y lisent.
    async fn appel_outil(app: &Router, token: &str, nom: &str, arguments: Json) -> Json {
        rpc(
            app,
            token,
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": nom, "arguments": arguments},
            }),
        )
        .await
    }

    /// Success d'un outil : la donnée JSON du `content[0].text` (`OutputFormat::Json`) — c'est
    /// la donnée par laquelle la parité avec REST se compare.
    async fn outil(app: &Router, token: &str, nom: &str, arguments: Json) -> Json {
        let reponse = appel_outil(app, token, nom, arguments).await;
        assert!(
            reponse.get("error").is_none(),
            "outil `{nom}` : erreur MCP inattendue : {reponse}"
        );
        let texte = reponse["result"]["content"][0]["text"]
            .as_str()
            .unwrap_or_else(|| panic!("rendu texte attendu pour l'outil `{nom}` : {reponse}"))
            .to_string();
        serde_json::from_str(&texte).expect("le rendu Json est du JSON valide")
    }

    /// Échec d'un outil : le couple (code JSON-RPC, message) de l'enveloppe `error`.
    fn erreur_outil(reponse: &Json) -> (i64, String) {
        let code = reponse["error"]["code"]
            .as_i64()
            .expect("code numérique dans l'enveloppe error");
        let message = reponse["error"]["message"]
            .as_str()
            .expect("message dans l'enveloppe error")
            .to_string();
        (code, message)
    }

    /// Les noms de `tools/list`, triés.
    fn noms_des_outils(reponse: &Json) -> Vec<String> {
        let mut noms: Vec<String> = reponse["result"]["tools"]
            .as_array()
            .expect("tools/list rend un tableau tools")
            .iter()
            .map(|outil| outil["name"].as_str().expect("nom de l'outil").to_string())
            .collect();
        noms.sort();
        noms
    }

    /// Le `inputSchema` publié d'un outil, par nom.
    fn schema_publie(reponse: &Json, nom: &str) -> Json {
        reponse["result"]["tools"]
            .as_array()
            .expect("tools/list rend un tableau tools")
            .iter()
            .find(|outil| outil["name"] == nom)
            .unwrap_or_else(|| panic!("l'outil `{nom}` est publié"))["inputSchema"]
            .clone()
    }

    // ── Garde de surface : schéma publié et liste des outils ───────────────────────────

    /// Verrou du `Must` « schéma de `search_input_schema` » et du `Must` « `register_feed_tools`
    /// reste à sept outils » : les deux enregistrements joués publient huit noms — les sept
    /// flux plus `feeds_entries_search` — et l'`inputSchema` de cet outil est exactement le
    /// schéma de la recherche (objet fermé, `q` requis, `limit` d'au moins 0, `max_distance`
    /// nombre). Aucune requête : service sur mock à zéro attente, base d'état SQLite seule.
    #[tokio::test]
    async fn l_outil_publie_le_schema_de_la_recherche_a_cote_des_sept_outils() {
        let service = service(mock_pg(), Arc::new(ScriptedProvider::nouveau("m1", 3)));
        let (db, token) = compte_ana().await;
        let feeds_service = FeedsService::new(db.clone(), FeedsNetPolicy::default(), FeedsLimits::default())
            .expect("le service flux se monte");
        let mut registry = McpToolRegistry::new(OutputFormat::Json);
        let _ = register_feed_tools(&mut registry, feeds_service);
        let _ = register_feed_search_tool(&mut registry, service);
        let app = mcp_router::<MiryadAuthState>(registry).with_state(test_state(db));

        let reponse = rpc(
            &app,
            &token,
            json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}),
        )
        .await;
        assert_eq!(
            noms_des_outils(&reponse),
            NOMS_HUIT_OUTILS,
            "les sept outils flux, feeds_entries_search à côté"
        );
        assert_eq!(
            schema_publie(&reponse, OUTIL),
            search_input_schema(),
            "le schéma publié est exactement celui de la recherche"
        );
    }

    // ── Must : l'enregistrement exige la cible des entrées ─────────────────────────────

    /// Refus d'enregistrement : le service ne porte pas `register_feed_entries` (erreur de
    /// programmation, comme `feeds_search_router` de ./rest.rs) — panique citant la table,
    /// aucune requête possible sur ce mock.
    #[test]
    #[should_panic(expected = "miryad_feeds_entries")]
    fn des_entrees_non_enregistrees_refusent_l_enregistrement() {
        let service = EmbeddingService::new(mock_pg()).expect("la base PostgreSQL fictive se monte");
        let mut registry = McpToolRegistry::new(OutputFormat::Json);
        let _ = register_feed_search_tool(&mut registry, service);
    }

    // ── Banc PostgreSQL ────────────────────────────────────────────────────────────────

    /// Banc PostgreSQL + pgvector : convention de `/src/embedding/test_support.sdd`, banc
    /// `MIRYAD_TEST_PG_URL=… cargo test --all-features -- --ignored banc_pg` (patron du
    /// `banc_pg_recherche` de ./rest.rs, case V7).
    mod banc_pg {
        use super::OUTIL;
        use super::appel_outil;
        use super::erreur_outil;
        use super::noms_des_outils;
        use super::outil;
        use super::register_feed_search_tool;
        use super::rest;
        use super::rpc;
        use super::service;
        use super::test_state;
        use crate::auth::MiryadAuthState;
        use crate::auth::issue_token;
        use crate::embedding::reconcile::reconcile;
        use crate::embedding::test_support::ScriptedProvider;
        use crate::embedding::test_support::pg_db;
        use crate::feeds::entity::{entry, feed, subscription};
        use crate::feeds::feeds_search_router;
        use crate::mcp::{McpToolRegistry, OutputFormat, mcp_router};
        use crate::migration::Migrator;
        use crate::users::resolve_user;
        use axum::http::StatusCode;
        use sea_orm::ActiveModelTrait as _;
        use sea_orm::ActiveValue::{NotSet, Set};
        use sea_orm::DatabaseConnection;
        use sea_orm_migration::MigratorTrait as _;
        use serde_json::{Value as Json, json};
        use std::sync::Arc;

        /// Flux inséré par l'entité (patron de ./search.rs), rend son `id`.
        async fn flux(db: &DatabaseConnection, url: &str) -> i32 {
            feed::ActiveModel {
                id: NotSet,
                url_hash: Set(format!("hash-{url}")),
                url: Set(url.to_string()),
                title: Set(Some("Flux".to_string())),
                etag: Set(None),
                last_modified: Set(None),
                last_fetched_at: Set(Some(chrono::Utc::now())),
                last_success_at: Set(Some(chrono::Utc::now())),
                next_fetch_at: Set(chrono::Utc::now()),
                created_at: Set(chrono::Utc::now()),
                failure_count: Set(0),
            }
            .insert(db)
            .await
            .expect("le flux de fixture s'insère")
            .id
        }

        /// Abonnement inséré par l'entité (patron de ./search.rs).
        async fn abonner(db: &DatabaseConnection, user_id: i32, feed_id: i32) {
            subscription::ActiveModel {
                id: NotSet,
                user_id: Set(user_id),
                feed_id: Set(feed_id),
                created_at: Set(chrono::Utc::now()),
            }
            .insert(db)
            .await
            .expect("l'abonnement de fixture s'insère");
        }

        /// Entrée d'un flux, par l'entité, rend son `id`.
        async fn entree(db: &DatabaseConnection, feed_id: i32, identite: &str, titre: &str) -> i64 {
            entry::ActiveModel {
                id: NotSet,
                feed_id: Set(feed_id),
                identity: Set(identite.to_string()),
                title: Set(Some(titre.to_string())),
                link: Set(None),
                summary: Set(None),
                content: Set(None),
                author: Set(None),
                published_at: Set(None),
                updated_at: Set(None),
                fetched_at: Set(chrono::Utc::now()),
            }
            .insert(db)
            .await
            .expect("l'entrée de fixture s'insère")
            .id
        }

        /// Les identifiants des hits d'un rendu JSON, dans l'ordre.
        fn identifiants(rendu: &Json) -> Vec<i64> {
            rendu["items"]
                .as_array()
                .expect("items array")
                .iter()
                .map(|hit| hit["item"]["id"].as_i64().expect("id d'entrée"))
                .collect()
        }

        /// Scenario « l'outil de recherche rend ce que rend la route » : sur le banc, des entrées
        /// vectorisées et deux comptes aux abonnements disjoints, l'entrée la plus proche de la
        /// requête est chez `ben`. `feeds_entries_search` et `GET /api/v1/feeds/entries/search`
        /// reçoivent les mêmes paramètres — le même JSON, limité aux flux de l'appelante (`ana`
        /// ne voit jamais `b1`) ; puis un argument `user_id` est un `InvalidParams` (`-32602`,
        /// `MRD-MCP-005`) — jamais un identifiant accepté (`Must not`).
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn l_outil_de_recherche_rend_ce_que_rend_la_route_banc_pg() {
            let db = pg_db().await;
            Migrator::up(&db, None)
                .await
                .expect("les tables de la crate se posent sur le banc");
            let ana = resolve_user(&db, "ana", None).await.expect("ana existe").id;
            let ben = resolve_user(&db, "ben", None).await.expect("ben existe").id;
            let flux_ana = flux(&db, "https://exemple.ana/suivis").await;
            let flux_ben = flux(&db, "https://exemple.ben/suivis").await;
            abonner(&db, ana, flux_ana).await;
            abonner(&db, ben, flux_ben).await;
            let a1 = entree(&db, flux_ana, "v8-a1", "Alpha loin").await;
            let a2 = entree(&db, flux_ana, "v8-a2", "Alpha tres loin").await;
            let b1 = entree(&db, flux_ben, "v8-b1", "Beta tres proche").await;

            let script = ScriptedProvider::nouveau("m1", 3)
                .avec_vecteur("recherche", vec![1.0, 0.0, 0.0])
                .avec_vecteur("Alpha loin", vec![1.0, 0.5, 0.0])
                .avec_vecteur("Alpha tres loin", vec![0.0, 1.0, 0.0])
                .avec_vecteur("Beta tres proche", vec![1.0, 0.05, 0.0]);
            let service = service(db.clone(), Arc::new(script));
            let rapport = reconcile(&service)
                .await
                .expect("la vectorisation des trois entrées réussit");
            assert_eq!(rapport.embedded, 3, "les trois entrées sont vectorisées");

            let token = issue_token(&db, "ana", "test", None, "test-pepper")
                .await
                .expect("issuing succeeds")
                .token;

            // Les deux surfaces, la même base, le même service : l'outil à côté de la route.
            let mut registry = McpToolRegistry::new(OutputFormat::Json);
            let _ = register_feed_search_tool(&mut registry, service.clone());
            let app = mcp_router::<MiryadAuthState>(registry)
                .merge(feeds_search_router::<MiryadAuthState>(service))
                .with_state(test_state(db));

            // Sanity : l'outil est publié sous son nom, seul dans ce registre.
            let reponse = rpc(
                &app,
                &token,
                json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}),
            )
            .await;
            assert_eq!(
                noms_des_outils(&reponse),
                vec![OUTIL.to_string()],
                "le seul outil de ce registre est feeds_entries_search"
            );

            let mcp_json = outil(&app, &token, OUTIL, json!({"q": "recherche"})).await;
            let (status, rest_json) =
                rest(&app, "GET", "/api/v1/feeds/entries/search?q=recherche", &token).await;
            assert_eq!(status, StatusCode::OK, "la route de recherche répond");
            assert_eq!(
                rest_json, mcp_json,
                "parité de donnée : l'outil et la route répondent pareil"
            );
            // Le rendu comparé est bien une recherche bornée aux flux de l'appelante : la voie
            // vectorielle se dit, ses entrées seules, la plus proche d'autrui ({b1}) jamais.
            assert_eq!(mcp_json["degraded"], false, "voie vectorielle des deux côtés");
            assert_eq!(
                identifiants(&mcp_json),
                vec![a1, a2],
                "limité aux flux de l'appelante, par distance croissante ; la plus proche \
                 d'autrui ({b1}) jamais"
            );

            // « puis un argument `user_id` » : jamais accepté, refusé par le schéma fermé.
            let reponse = appel_outil(&app, &token, OUTIL, json!({"q": "recherche", "user_id": ana})).await;
            let (code, message) = erreur_outil(&reponse);
            assert_eq!(code, -32602, "un argument user_id est un -32602 : {reponse}");
            assert!(
                message.starts_with("MRD-MCP-005"),
                "le refus porte le code MCP 005 : {message}"
            );
        }
    }
}
