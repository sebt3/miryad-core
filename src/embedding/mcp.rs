//! Surface MCP de la recherche sémantique (`./mcp.sdd`, DSD `miryad-core/embedding`, `FR-7`) :
//! la surface jumelle de `./rest.rs`, à parité de donnée rendue. Aucune logique propre — lire
//! les arguments validés par le schéma fermé, appeler `./search.rs` sur la base du service sous
//! la politique de lecture de la ressource, traduire l'erreur. L'outil `{resource_name}_search`
//! est un outil applicatif (`AccessPolicy::Public`, hors parité CRUD de `/src/mcp/registry.rs`) :
//! la politique est appliquée **dans** la recherche, jamais par l'outil. Aucun argument
//! d'utilisateur : l'identité vient du principal (`Must not`).

use serde_json::Value;
use serde_json::json;

use crate::embedding::config::EmbeddingService;
use crate::embedding::error::{EmbeddingError, EmbeddingFailure};
use crate::embedding::search::{SearchParams, search};
use crate::embedding::source::EmbeddableResource;
use crate::mcp::{McpError, McpToolRegistry};
use crate::resource::AccessPolicy;

/// Traduction explicite des `EmbeddingFailure` du module en `McpError` — `Must` de ./mcp.sdd :
/// `002` → `InvalidParams`, `003` → `Forbidden`, `001`, `004` et `005` → `Internal`, un `DbErr`
/// nu → `Database`. Le message porté est celui, fixe et borné, de ./error.rs — jamais une valeur
/// venue des arguments. Second appelant annoncé : `../feeds/mcp.rs` (case V8).
pub(crate) fn mcp_error(failure: EmbeddingFailure) -> McpError {
    match failure {
        EmbeddingFailure::Db(db_err) => McpError::Database(db_err),
        EmbeddingFailure::Invalid(err) => match &err {
            EmbeddingError::InvalidQuery(_) => McpError::InvalidParams(err.message()),
            EmbeddingError::Forbidden => McpError::Forbidden,
            other => McpError::Internal(other.message()),
        },
    }
}

/// Schéma d'entrée de l'outil — `Must` de ./mcp.sdd : objet fermé (`additionalProperties:
/// false`) à `q` chaîne requise, `limit` entier d'au moins 0 et `max_distance` nombre optionnels.
/// Consommé aussi par `../feeds/mcp.rs` (case V8).
#[must_use]
pub(crate) fn search_input_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "q": {"type": "string"},
            "limit": {"type": "integer", "minimum": 0},
            "max_distance": {"type": "number"},
        },
        "required": ["q"],
        "additionalProperties": false,
    })
}

/// Lecture des arguments après validation du schéma (défensive : le schéma fermé rejette déjà
/// tout écart avant l'appel du gestionnaire, `/src/mcp/app_tool.rs`) ; un échec de désérialisation
/// est un `InvalidParams` sans base touchée. Les bornes des valeurs relèvent de `validate`
/// (./search.rs), pas d'ici — parité avec `parse_search_query` de ./rest.rs.
fn lire_arguments(arguments: Value) -> Result<SearchParams, McpError> {
    #[derive(serde::Deserialize)]
    struct Params {
        q: String,
        limit: Option<u64>,
        max_distance: Option<f64>,
    }
    let params: Params =
        serde_json::from_value(arguments).map_err(|err| McpError::InvalidParams(err.to_string()))?;
    Ok(SearchParams {
        query: params.q,
        limit: params.limit,
        max_distance: params.max_distance,
    })
}

/// Enregistre `{resource_name}_search` en `AccessPolicy::Public` (la politique est appliquée
/// **dans** la recherche) et rend le registre pour l'enchaînement. Aucune logique propre : le
/// gestionnaire lit ses arguments validés par le schéma fermé, appelle `search` de ./search.rs
/// sur la base du service sous la politique de lecture de `E`, et traduit l'erreur ; la donnée
/// rendue est la même valeur JSON que le `Json` de la route REST jumelle (./rest.rs). La base de
/// la recherche est celle du **service**, jamais la base d'état que le dispatch passe au
/// gestionnaire.
///
/// # Panics
///
/// Refuse l'enregistrement, comme `search_router` de ./rest.rs (erreur de programmation) : la
/// table de `E` doit être enregistrée dans le `service` (`EmbeddingService::register` avec la
/// même ressource). Le message cite la ressource et la table.
#[must_use]
pub fn register_search_tool<E: EmbeddableResource>(
    registry: &mut McpToolRegistry,
    service: EmbeddingService,
) -> &mut McpToolRegistry {
    let entity = E::default();
    let table = entity.table_name();
    // Erreur de programmation, jamais une requête : la cible doit être enregistrée au montage.
    assert!(
        service.target(table).is_some(),
        "`{}` has no embedding target registered for table `{}` — refusing to register its search tool",
        E::resource_name(),
        table,
    );
    let name = format!("{}_search", E::resource_name());
    registry.register_tool(
        name,
        "Semantic search over the rows of a vectorised resource the caller may read, nearest first.",
        search_input_schema(),
        AccessPolicy::Public,
        move |_db, principal, arguments| {
            let service = service.clone();
            async move {
                let params = lire_arguments(arguments)?;
                let rendu = search::<E>(&service, &principal, params)
                    .await
                    .map_err(mcp_error)?;
                serde_json::to_value(rendu).map_err(|err| McpError::Render(err.to_string()))
            }
        },
    );
    registry
}

#[cfg(test)]
mod tests {
    //! Les `Scenario` de ./mcp.sdd : la parité « l'outil rend ce que rend la route » est mordue
    //! sur le banc (`mod banc_pg`, la voie vectorielle exige `vector_dims`/`<=>`), le reste sur
    //! `MockDatabase` PostgreSQL pour le service et base SQLite migrée pour l'authentification
    //! (patron de ./rest.rs et de `/tests/feeds_mcp.rs` : `mcp_router` sur le registre d'outils,
    //! Bearer émis par `issue_token`, base d'état jamais base du service). Les deux gardes de
    //! surface (`mcp_liste_sans_le_composant_de_recherche`,
    //! `mcp_recherche_parametres_hors_liste_des_params`) verrouillent l'outil hors des cinq
    //! outils générés et le contrat des paramètres hors liste : **refusés** ici — schéma fermé —
    //! là où la route jumelle les ignore.

    use super::register_search_tool;
    use super::search_input_schema;
    use crate::auth::oidc::MockOidcClient;
    use crate::auth::{MiryadAuthState, issue_token};
    use crate::embedding::config::EmbeddingService;
    use crate::embedding::source::EmbeddableResource;
    use crate::mcp::{McpToolRegistry, OutputFormat, mcp_router};
    use crate::migration::Migrator;
    use crate::users::{resolve_user, sync_group_memberships};
    use axum::Router;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use sea_orm::ConnectOptions;
    use sea_orm::Database;
    use sea_orm::DatabaseConnection;
    use sea_orm::DbBackend;
    use sea_orm::MockDatabase;
    use sea_orm::Value;
    use sea_orm_migration::MigratorTrait as _;
    use serde_json::{Value as Json, json};
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use tower::ServiceExt;

    // ── Ressources de test ─────────────────────────────────────────────────────────────

    /// Ressource `Public` vectorisée : table `mcp_public_notes(id, title)`.
    mod public {
        use crate::embedding::source::EmbeddableResource;
        use crate::resource::{AccessPolicy, MiryadResource};
        use sea_orm::entity::prelude::*;
        use serde::{Deserialize, Serialize};

        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
        #[sea_orm(table_name = "mcp_public_notes")]
        pub struct Model {
            #[sea_orm(primary_key)]
            pub id: i32,
            pub title: String,
        }

        #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
        pub enum Relation {}

        impl ActiveModelBehavior for ActiveModel {}

        impl MiryadResource for Entity {
            fn resource_name() -> &'static str {
                "mcp_public_notes"
            }
            fn read_policy() -> AccessPolicy {
                AccessPolicy::Public
            }
            fn write_policy() -> AccessPolicy {
                AccessPolicy::Public
            }
            fn owner_column() -> Option<Column> {
                None
            }
        }

        impl EmbeddableResource for Entity {
            fn embedding_columns() -> Vec<Column> {
                vec![Column::Title]
            }
        }
    }

    /// Ressource `AdminOnly` : table `mcp_admin_notes(id, title)` (Scenario « les refus sont
    /// typés »).
    mod adminres {
        use crate::embedding::source::EmbeddableResource;
        use crate::resource::{AccessPolicy, MiryadResource};
        use sea_orm::entity::prelude::*;
        use serde::{Deserialize, Serialize};

        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
        #[sea_orm(table_name = "mcp_admin_notes")]
        pub struct Model {
            #[sea_orm(primary_key)]
            pub id: i32,
            pub title: String,
        }

        #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
        pub enum Relation {}

        impl ActiveModelBehavior for ActiveModel {}

        impl MiryadResource for Entity {
            fn resource_name() -> &'static str {
                "mcp_admin_notes"
            }
            fn read_policy() -> AccessPolicy {
                AccessPolicy::AdminOnly
            }
            fn write_policy() -> AccessPolicy {
                AccessPolicy::AdminOnly
            }
            fn owner_column() -> Option<Column> {
                None
            }
        }

        impl EmbeddableResource for Entity {
            fn embedding_columns() -> Vec<Column> {
                vec![Column::Title]
            }
        }
    }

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

    /// Base PostgreSQL fictive sans aucune attente : toute requête qui l'atteint est une erreur,
    /// le témoin clonée prouve qu'aucune n'est partie.
    fn mock_nu() -> (DatabaseConnection, DatabaseConnection) {
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let temoin = db.clone();
        (db, temoin)
    }

    /// Base PostgreSQL fictive où `alice` existe (clé 7) et n'est d'aucun groupe : la politique
    /// `AdminOnly` du service la refuse avant toute recherche (patron de ./rest.rs).
    fn mock_sans_admin() -> DatabaseConnection {
        MockDatabase::new(DbBackend::Postgres)
            .append_query_results([vec![ligne_utilisateur(7, "alice")], vec![]])
            .into_connection()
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

    /// La ligne `alice` (clé `cle`) rendue au `SELECT` de `resolve_user` (`miryad_users`).
    fn ligne_utilisateur(cle: i32, sujet: &str) -> BTreeMap<String, Value> {
        let mut ligne = BTreeMap::new();
        ligne.insert("id".to_string(), Value::Int(Some(cle)));
        ligne.insert("subject".to_string(), Value::String(Some(sujet.to_string())));
        ligne.insert("email".to_string(), Value::String(None));
        ligne.insert("display_name".to_string(), Value::String(None));
        ligne.insert(
            "created_at".to_string(),
            Value::ChronoDateTimeUtc(Some(
                chrono::DateTime::parse_from_rfc3339("2026-01-01T00:00:00+00:00")
                    .expect("date de test")
                    .with_timezone(&chrono::Utc),
            )),
        );
        ligne
    }

    /// alice : base SQLite migrée, ligne résolue, Bearer émis. Rend (base, token).
    async fn compte_alice() -> (DatabaseConnection, String) {
        let db = base().await;
        resolve_user(&db, "alice", None).await.expect("alice existe");
        let token = issue_token(&db, "alice", "test", None, "test-pepper")
            .await
            .expect("issuing succeeds")
            .token;
        (db, token)
    }

    // ── Requêtes MCP ───────────────────────────────────────────────────────────────────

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

    /// Requête REST authentifiée rendant statut + corps JSON (utilisée par le banc de parité).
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

    /// L'appareillage d'un service : `mcp_router` portant le seul outil de recherche de `E`
    /// (registre neuf, `OutputFormat::Json`), état d'authentification sur `db`.
    fn app_mcp<E: EmbeddableResource>(db: DatabaseConnection, service: EmbeddingService) -> Router {
        let mut registry = McpToolRegistry::new(OutputFormat::Json);
        let _ = register_search_tool::<E>(&mut registry, service);
        mcp_router::<MiryadAuthState>(registry).with_state(test_state(db))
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

    /// Propriétés d'un schéma JSON, noms triés.
    fn property_names(schema: &Json) -> Vec<String> {
        let mut cles: Vec<String> = schema["properties"]
            .as_object()
            .expect("schéma à objet properties")
            .keys()
            .cloned()
            .collect();
        cles.sort();
        cles
    }

    /// Requis d'un schéma JSON, noms triés (schéma sans `required` : tableau vide).
    fn requis_tries(schema: &Json) -> Vec<String> {
        let mut requis: Vec<String> = schema["required"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|r| r.as_str().expect("requis chaîne").to_string())
            .collect();
        requis.sort();
        requis
    }

    // ── Scenario « le schéma refuse l'inconnu » ────────────────────────────────────────

    /// L'outil enregistré refuse un argument `user_id` (jamais acceptés, `Must not` de la spec)
    /// et l'omission de `q` par `InvalidParams` (`-32602`, `MRD-MCP-005`) **sans requête** : la
    /// base du service — mock sans attente, témoin cloné — n'a rien reçu.
    #[tokio::test]
    async fn scenario_le_schema_refuse_l_inconnu() {
        let (mock, temoin) = mock_nu();
        let service = EmbeddingService::new(mock)
            .expect("la base PostgreSQL fictive se monte")
            .register::<public::Entity>()
            .expect("la table s'enregistre");
        let (db, token) = compte_alice().await;
        let app = app_mcp::<public::Entity>(db, service);

        let reponse = appel_outil(
            &app,
            &token,
            "mcp_public_notes_search",
            json!({"q": "canard", "user_id": 42}),
        )
        .await;
        let (code, message) = erreur_outil(&reponse);
        assert_eq!(code, -32602, "un argument hors liste est un -32602 : {reponse}");
        assert!(
            message.starts_with("MRD-MCP-005"),
            "le refus porte le code MCP 005 : {message}"
        );

        let reponse = appel_outil(&app, &token, "mcp_public_notes_search", json!({"limit": 2})).await;
        let (code, message) = erreur_outil(&reponse);
        assert_eq!(code, -32602, "`q` omis est un -32602 : {reponse}");
        assert!(
            message.starts_with("MRD-MCP-005"),
            "le refus porte le code MCP 005 : {message}"
        );

        assert!(
            temoin.into_transaction_log().is_empty(),
            "aucune requete n'atteint la base du service"
        );
    }

    // ── Scenario « les refus sont typés » ──────────────────────────────────────────────

    /// Ressource `AdminOnly` : le non-admin (aucun groupe sur la base du service) reçoit
    /// `Forbidden` (`-32001`, `MRD-MCP-001` — le `MRD-EMBEDDING-003` du module traduit par
    /// `mcp_error`) ; la requête blanche, même d'un admin, rend `InvalidParams` (`-32602`) : le
    /// contrôle des paramètres de ./search.rs précède toute décision d'accès, l'appartenance
    /// `admin` (posée sur la base d'état) ne change rien à ce refus-là.
    #[tokio::test]
    async fn scenario_les_refus_sont_types() {
        let service = EmbeddingService::new(mock_sans_admin())
            .expect("la base PostgreSQL fictive se monte")
            .register::<adminres::Entity>()
            .expect("la table AdminOnly s'enregistre");
        let (db, token) = compte_alice().await;
        let alice = resolve_user(&db, "alice", None).await.expect("alice existe");
        // « puis une requête blanche d'un admin » : alice rejoint le groupe `admin` de la base
        // d'état avant la seconde requête.
        sync_group_memberships(&db, alice.id, &["admin".to_string()])
            .await
            .expect("alice devient admin du groupe admin");
        let app = app_mcp::<adminres::Entity>(db, service);

        let reponse = appel_outil(&app, &token, "mcp_admin_notes_search", json!({"q": "canard"})).await;
        let (code, message) = erreur_outil(&reponse);
        assert_eq!(
            code, -32001,
            "le non-admin est refusé par la politique : {reponse}"
        );
        assert_eq!(
            message, "MRD-MCP-001: forbidden",
            "le refus d'accès est celui de McpError::Forbidden"
        );

        let reponse = appel_outil(&app, &token, "mcp_admin_notes_search", json!({"q": "   "})).await;
        let (code, message) = erreur_outil(&reponse);
        assert_eq!(code, -32602, "la requête blanche est un -32602 : {reponse}");
        assert!(
            message.starts_with("MRD-MCP-005") && message.contains("query"),
            "le refus nomme la borne fautive sans la valeur : {message}"
        );
    }

    // ── Garde de surface : l'outil de recherche est hors des outils générés ────────────

    /// Garde de surface (miroir de `rest_resource_liste_sans_le_composant_de_recherche` de
    /// ./rest.rs) : `register::<E>` seul ne publie que les cinq outils générés, jamais un outil
    /// de recherche ; `register_search_tool` ajoute `{resource}_search` **à côté**, et le
    /// schéma de `_list` ne change pas.
    #[tokio::test]
    async fn mcp_liste_sans_le_composant_de_recherche() {
        let (db, token) = compte_alice().await;

        // Registre seul : les cinq outils générés, aucun outil de recherche.
        let mut registry = McpToolRegistry::new(OutputFormat::Json);
        registry.register::<public::Entity>();
        let app = mcp_router::<MiryadAuthState>(registry).with_state(test_state(db.clone()));
        let reponse = rpc(
            &app,
            &token,
            json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}),
        )
        .await;
        assert_eq!(
            noms_des_outils(&reponse),
            vec![
                "mcp_public_notes_create",
                "mcp_public_notes_delete",
                "mcp_public_notes_get",
                "mcp_public_notes_list",
                "mcp_public_notes_update",
            ],
            "les cinq outils générés, l'outil de recherche est hors de leur liste"
        );
        let schema_list_seul = reponse["result"]["tools"]
            .as_array()
            .expect("tools/list rend un tableau tools")
            .iter()
            .find(|outil| outil["name"] == "mcp_public_notes_list")
            .expect("l'outil _list est publié")["inputSchema"]
            .clone();

        // À côté : l'outil de recherche s'ajoute, la liste des outils générés ne change pas.
        let (mock, _temoin) = mock_nu();
        let service = EmbeddingService::new(mock)
            .expect("la base PostgreSQL fictive se monte")
            .register::<public::Entity>()
            .expect("la table s'enregistre");
        let mut registry = McpToolRegistry::new(OutputFormat::Json);
        registry.register::<public::Entity>();
        let _ = register_search_tool::<public::Entity>(&mut registry, service);
        let app = mcp_router::<MiryadAuthState>(registry).with_state(test_state(db));
        let reponse = rpc(
            &app,
            &token,
            json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}),
        )
        .await;
        assert_eq!(
            noms_des_outils(&reponse),
            vec![
                "mcp_public_notes_create",
                "mcp_public_notes_delete",
                "mcp_public_notes_get",
                "mcp_public_notes_list",
                "mcp_public_notes_search",
                "mcp_public_notes_update",
            ],
            "l'outil de recherche s'ajoute hors des cinq outils générés"
        );
        let schema_list_a_cote = reponse["result"]["tools"]
            .as_array()
            .expect("tools/list rend un tableau tools")
            .iter()
            .find(|outil| outil["name"] == "mcp_public_notes_list")
            .expect("l'outil _list est publié")["inputSchema"]
            .clone();
        assert_eq!(
            schema_list_seul, schema_list_a_cote,
            "le schéma de _list ne change pas avec l'outil de recherche à côté"
        );
    }

    // ── Garde de surface : les paramètres hors liste des params ────────────────────────

    /// Garde de surface (miroir de `rest_recherche_parametres_hors_liste_des_params` de
    /// ./rest.rs) : le contrat de cette surface est le **refus** — le schéma fermé
    /// (`additionalProperties: false`) rejette tout paramètre hors liste (`zinzin`, `id`),
    /// jamais ignoré comme la route jumelle, et aucune requête n'atteint le service.
    #[tokio::test]
    async fn mcp_recherche_parametres_hors_liste_des_params() {
        let (mock, temoin) = mock_nu();
        let service = EmbeddingService::new(mock)
            .expect("la base PostgreSQL fictive se monte")
            .register::<public::Entity>()
            .expect("la table s'enregistre");
        let (db, token) = compte_alice().await;
        let app = app_mcp::<public::Entity>(db, service);

        let reponse = appel_outil(
            &app,
            &token,
            "mcp_public_notes_search",
            json!({"q": "canard", "zinzin": "valeur", "id": 42}),
        )
        .await;
        let (code, message) = erreur_outil(&reponse);
        assert_eq!(
            code, -32602,
            "un paramètre hors liste est refusé, pas ignoré : {reponse}"
        );
        assert!(
            message.starts_with("MRD-MCP-005"),
            "le refus porte le code MCP 005 : {message}"
        );
        assert!(
            temoin.into_transaction_log().is_empty(),
            "aucune requete n'atteint la base du service"
        );
    }

    // ── Must : l'enregistrement exige la table enregistrée ─────────────────────────────

    /// Refus d'enregistrement : la table de `E` n'est pas enregistrée dans le service (erreur de
    /// programmation, comme `search_router` de ./rest.rs) — panique citant la ressource.
    #[test]
    #[should_panic(expected = "mcp_public_notes")]
    fn une_ressource_non_enregistree_ne_s_enregistre_pas() {
        let (mock, _temoin) = mock_nu();
        let service = EmbeddingService::new(mock).expect("la base PostgreSQL fictive se monte");
        let mut registry = McpToolRegistry::new(OutputFormat::Json);
        let _ = register_search_tool::<public::Entity>(&mut registry, service);
    }

    /// `Must` de ./mcp.sdd : le schéma publié est exactement objet fermé, `q` chaîne requise,
    /// `limit` entier d'au moins 0, `max_distance` nombre.
    #[test]
    fn le_schema_de_l_outil_est_ferme() {
        let schema = search_input_schema();
        assert_eq!(schema["type"], "object", "schéma objet");
        assert_eq!(schema["additionalProperties"], false, "schéma fermé");
        assert_eq!(property_names(&schema), vec!["limit", "max_distance", "q"]);
        assert_eq!(requis_tries(&schema), vec!["q"]);
        assert_eq!(schema["properties"]["q"]["type"], "string");
        assert_eq!(schema["properties"]["limit"]["type"], "integer");
        assert_eq!(schema["properties"]["limit"]["minimum"], 0);
        assert_eq!(schema["properties"]["max_distance"]["type"], "number");
    }

    // ── Banc PostgreSQL ────────────────────────────────────────────────────────────────

    /// Banc PostgreSQL + pgvector : convention de `./test_support.sdd`, banc
    /// `MIRYAD_TEST_PG_URL=… cargo test --all-features -- --ignored banc_pg`.
    mod banc_pg {
        use super::noms_des_outils;
        use super::outil;
        use super::register_search_tool;
        use super::rest;
        use super::rpc;
        use super::test_state;
        use crate::auth::MiryadAuthState;
        use crate::auth::issue_token;
        use crate::embedding::config::EmbeddingService;
        use crate::embedding::migration::add_embedding_columns;
        use crate::embedding::reconcile::reconcile;
        use crate::embedding::rest::search_router;
        use crate::embedding::test_support::ScriptedProvider;
        use crate::embedding::test_support::pg_db;
        use crate::mcp::{McpToolRegistry, OutputFormat, mcp_router};
        use crate::migration::Migrator;
        use crate::users::resolve_user;
        use axum::http::StatusCode;
        use sea_orm::ConnectionTrait;
        use sea_orm_migration::MigratorTrait as _;
        use serde_json::json;
        use std::sync::Arc;

        /// Ressource `OwnerOnly` du banc : table `mcp_parity_notes(id, title, owner_id)`.
        mod parity {
            use crate::embedding::source::EmbeddableResource;
            use crate::resource::{AccessPolicy, MiryadResource};
            use sea_orm::entity::prelude::*;
            use serde::{Deserialize, Serialize};

            #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
            #[sea_orm(table_name = "mcp_parity_notes")]
            pub struct Model {
                #[sea_orm(primary_key)]
                pub id: i32,
                pub title: String,
                pub owner_id: i32,
            }

            #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
            pub enum Relation {}

            impl ActiveModelBehavior for ActiveModel {}

            impl MiryadResource for Entity {
                fn resource_name() -> &'static str {
                    "mcp_parity_notes"
                }
                fn read_policy() -> AccessPolicy {
                    AccessPolicy::OwnerOnly
                }
                fn write_policy() -> AccessPolicy {
                    AccessPolicy::OwnerOnly
                }
                fn owner_column() -> Option<Column> {
                    Some(Column::OwnerId)
                }
            }

            impl EmbeddableResource for Entity {
                fn embedding_columns() -> Vec<Column> {
                    vec![Column::Title]
                }
            }
        }

        /// La variable du banc est vérifiée **avant toute autre opération** (point C4/E12) : un
        /// test MCP qui l'exige le dit d'abord, message fixe nommant la variable — jamais son
        /// contenu.
        fn exiger_le_banc() {
            assert!(
                std::env::var("MIRYAD_TEST_PG_URL").is_ok_and(|url| !url.is_empty()),
                "MIRYAD_TEST_PG_URL absente ou vide : ce test MCP exige le banc PostgreSQL \
                 (il est joué par `--ignored banc_pg`, jamais par le run ordinaire)"
            );
        }

        /// Scenario « l'outil rend ce que rend la route » : sur le banc, une ressource
        /// vectorisée et un compte (une ligne d'autrui, plus proche, pour mordre la politique) ;
        /// `mcp_parity_notes_search` et `GET /api/v1/mcp_parity_notes/search` reçoivent les
        /// mêmes paramètres (`q`, `limit`) — le même JSON, la voie vectorielle se disant des
        /// deux côtés.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn l_outil_rend_ce_que_rend_la_route_banc_pg() {
            exiger_le_banc();
            let db = pg_db().await;
            Migrator::up(&db, None)
                .await
                .expect("les tables de la crate se posent sur le banc");
            db.execute_unprepared(
                "CREATE TABLE mcp_parity_notes (id integer PRIMARY KEY, title text NOT NULL, owner_id integer NOT NULL)",
            )
            .await
            .expect("la table OwnerOnly se pose");
            add_embedding_columns(&db, "mcp_parity_notes", &["title"])
                .await
                .expect("les colonnes d'embedding se posent sur le banc");

            let script = ScriptedProvider::nouveau("m1", 3)
                .avec_vecteur("recherche", vec![1.0, 0.0, 0.0])
                .avec_vecteur("a moi", vec![1.0, 0.5, 0.0])
                // La ligne d'autrui est la plus proche : seule la condition d'accès l'écarte.
                .avec_vecteur("a autrui", vec![1.0, 0.05, 0.0]);
            let fournisseur = Arc::new(script);
            let alice = resolve_user(&db, "alice", None).await.expect("alice existe");
            let bob = resolve_user(&db, "bob", None).await.expect("bob existe");
            let (alice_id, bob_id) = (alice.id, bob.id);
            db.execute_unprepared(&format!(
                "INSERT INTO mcp_parity_notes (id, title, owner_id) VALUES (1, 'a moi', {alice_id}), (2, 'a autrui', {bob_id})"
            ))
            .await
            .expect("les lignes des deux comptes se posent");
            let service = EmbeddingService::new(db.clone())
                .expect("la base PostgreSQL se monte")
                .with_provider(fournisseur)
                .expect("le fournisseur se monte")
                .register::<parity::Entity>()
                .expect("la table OwnerOnly s'enregistre");
            let rapport = reconcile(&service)
                .await
                .expect("la vectorisation des deux lignes reussit");
            assert_eq!(rapport.embedded, 2, "les deux lignes sont vectorisees");
            let token = issue_token(&db, "alice", "test", None, "test-pepper")
                .await
                .expect("issuing succeeds")
                .token;

            // Les deux surfaces, la même base, le même service.
            let mut registry = McpToolRegistry::new(OutputFormat::Json);
            let _ = register_search_tool::<parity::Entity>(&mut registry, service.clone());
            let app = mcp_router::<MiryadAuthState>(registry)
                .merge(search_router::<parity::Entity, MiryadAuthState>(service))
                .with_state(test_state(db));

            // Sanity : l'outil est bien publié sous son nom.
            let reponse = rpc(
                &app,
                &token,
                json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}),
            )
            .await;
            assert!(
                noms_des_outils(&reponse).contains(&"mcp_parity_notes_search".to_string()),
                "l'outil est enregistré : {}",
                noms_des_outils(&reponse).join(", ")
            );

            let mcp_json = outil(
                &app,
                &token,
                "mcp_parity_notes_search",
                json!({"q": "recherche", "limit": 1}),
            )
            .await;
            let (status, rest_json) = rest(
                &app,
                "GET",
                "/api/v1/mcp_parity_notes/search?q=recherche&limit=1",
                &token,
            )
            .await;
            assert_eq!(status, StatusCode::OK, "la route de recherche répond");
            assert_eq!(
                rest_json, mcp_json,
                "parité de donnée : l'outil et la route répondent pareil"
            );
            // Le rendu comparé est bien une recherche vectorielle sous la politique : la ligne
            // de l'appelante, jamais la plus proche d'autrui.
            assert_eq!(mcp_json["degraded"], false, "voie vectorielle des deux côtés");
            assert_eq!(mcp_json["items"][0]["item"]["id"], 1, "la ligne de l'appelante");
        }
    }
}
