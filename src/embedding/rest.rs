//! Surface REST de recherche d'une ressource (`./rest.sdd`, DSD `miryad-core/embedding`,
//! `FR-7`, `DEC-9`) — la surface de ./search.rs, montée à part : la liste existante de
//! `/src/rest/mod.rs` ne change pas. Aucune logique : exiger le principal, lire les paramètres,
//! appeler `search`, traduire l'erreur. La route ne contribue ni au document `OpenAPI` ni à l'IR
//! (choix de cette version, `Must not` de ./rest.sdd) et ne trace jamais la requête.

use axum::Json;
use axum::Router;
use axum::extract::Extension;
use axum::extract::FromRef;
use axum::extract::Query;
use axum::routing::get;
use std::collections::HashMap;

use crate::auth::AuthPrincipal;
use crate::auth::MiryadAuthState;
use crate::embedding::config::EmbeddingService;
use crate::embedding::error::{EmbeddingError, EmbeddingFailure};
use crate::embedding::search::{SearchParams, SearchResults, search};
use crate::embedding::source::EmbeddableResource;
use crate::rest::error::RestError;

/// Monte `GET /api/v1/{resource_name}/search` pour la ressource vectorisée `E`, **à fusionner
/// à côté** du `resource_router` de la même entité (montage de l'hôte) : la liste ne change
/// pas, et le segment `search` ne masque aucun identifiant, les identifiants étant entiers. Le
/// `service` est une `Extension` propre au routeur, jamais un état global.
///
/// # Panics
///
/// Refuse au montage, comme `resource_router` (erreur de programmation) : la table de `E` doit
/// être enregistrée dans le `service` (`EmbeddingService::register` avec la même ressource).
/// Le message cite la ressource.
pub fn search_router<E, S>(service: EmbeddingService) -> Router<S>
where
    E: EmbeddableResource,
    S: Clone + Send + Sync + 'static,
    MiryadAuthState: FromRef<S>,
{
    let entity = E::default();
    let table = entity.table_name();
    // Erreur de programmation, jamais une requête : la cible doit être enregistrée au montage.
    assert!(
        service.target(table).is_some(),
        "`{}` has no embedding target registered for table `{}` — refusing to mount its search router",
        E::resource_name(),
        table,
    );
    let path = format!("/{}/search", E::resource_name());
    Router::new().nest(
        "/api/v1",
        Router::new()
            .route(&path, get(search_handler::<E>))
            .layer(Extension(service)),
    )
}

/// La route : exige un principal (contrat dual-auth de /src/auth/dual.rs), cherche sur la base
/// du service sous la politique de lecture de `E` (./search.rs), rend `200` le
/// `SearchResults<E::Model>` sérialisé. Aucune trace de la requête.
async fn search_handler<E>(
    principal: AuthPrincipal,
    Extension(service): Extension<EmbeddingService>,
    Query(params): Query<HashMap<String, String>>,
) -> Result<Json<SearchResults<E::Model>>, RestError>
where
    E: EmbeddableResource,
{
    let params = parse_search_query(&params)?;
    let rendu = search::<E>(&service, &principal, params)
        .await
        .map_err(rest_error)?;
    Ok(Json(rendu))
}

/// Lecture de la query string de la recherche (./rest.sdd `Must`) : `q` requis, `limit` entier
/// positif ou nul, `max_distance` nombre — absent ou illisible : `RestError::InvalidQuery`
/// (`400`) nommant le paramètre ; les autres paramètres sont ignorés. Les bornes des valeurs
/// lues relèvent de `validate` (./search.rs), pas d'ici.
pub(crate) fn parse_search_query(params: &HashMap<String, String>) -> Result<SearchParams, RestError> {
    let Some(query) = params.get("q") else {
        return Err(RestError::InvalidQuery(
            "invalid `q` parameter: required".to_string(),
        ));
    };
    let limit = match params.get("limit") {
        None => None,
        Some(valeur) => Some(valeur.parse::<u64>().map_err(|_| {
            RestError::InvalidQuery("invalid `limit` parameter: non-negative integer expected".to_string())
        })?),
    };
    let max_distance = match params.get("max_distance") {
        None => None,
        Some(valeur) => Some(valeur.parse::<f64>().map_err(|_| {
            RestError::InvalidQuery("invalid `max_distance` parameter: number expected".to_string())
        })?),
    };
    Ok(SearchParams {
        query: query.clone(),
        limit,
        max_distance,
    })
}

/// Traduction explicite des `EmbeddingFailure` du module en `RestError` — `Must` de ./rest.sdd :
/// `002` → `InvalidQuery` (`400`, le message fixe de ./error.rs nomme la borne fautive), `003` →
/// `Forbidden` (`403`), `001`, `004` et `005` → `Internal` (`500`, détail en trace par
/// /src/rest/error.rs), un `DbErr` nu → `Database` (`500`). Jamais une valeur venue de la
/// requête sur le fil.
pub(crate) fn rest_error(failure: EmbeddingFailure) -> RestError {
    match failure {
        EmbeddingFailure::Db(db_err) => RestError::Database(db_err),
        EmbeddingFailure::Invalid(err) => match &err {
            EmbeddingError::InvalidQuery(_) => RestError::InvalidQuery(err.message()),
            EmbeddingError::Forbidden => RestError::Forbidden,
            other => RestError::Internal(other.message()),
        },
    }
}

#[cfg(test)]
mod tests {
    //! Les quatre `Scenario` de ./rest.sdd, sur `MockDatabase` PostgreSQL sans fournisseur
    //! (patron des tests de ./search.rs) et base SQLite migrée pour l'authentification au
    //! patron de ../feeds/rest.rs (Bearer émis par `issue_token`). Le `Scenario` « la route
    //! cherche sous le principal » est le banc de `mod banc_pg`. Les deux gardes de surface
    //! (`rest_resource_liste_sans_le_composant_de_recherche`,
    //! `rest_recherche_parametres_hors_liste_des_params`) verrouillent le montage à part de la
    //! route : `resource_router` ne change pas, les paramètres hors liste sont ignorés.

    use super::search_router;
    use crate::auth::oidc::MockOidcClient;
    use crate::auth::{MiryadAuthState, issue_token};
    use crate::embedding::config::EmbeddingService;
    use crate::migration::Migrator;
    use crate::rest::resource_router;
    use crate::users::resolve_user;
    use axum::Router;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use sea_orm::ConnectOptions;
    use sea_orm::ConnectionTrait as _;
    use sea_orm::Database;
    use sea_orm::DatabaseConnection;
    use sea_orm::DbBackend;
    use sea_orm::MockDatabase;
    use sea_orm::Value;
    use sea_orm_migration::MigratorTrait as _;
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use tower::ServiceExt;

    // ── Ressources de test ─────────────────────────────────────────────────────────────

    /// Ressource `Public` vectorisée : table `rest_public_notes(id, title)`.
    mod public {
        use crate::embedding::source::EmbeddableResource;
        use crate::resource::{AccessPolicy, MiryadResource};
        use sea_orm::entity::prelude::*;
        use serde::{Deserialize, Serialize};

        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
        #[sea_orm(table_name = "rest_public_notes")]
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
                "rest_public_notes"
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

    /// Ressource `OwnerOnly` du banc : table `rest_owned_notes(id, title, owner_id)`.
    mod owned {
        use crate::embedding::source::EmbeddableResource;
        use crate::resource::{AccessPolicy, MiryadResource};
        use sea_orm::entity::prelude::*;
        use serde::{Deserialize, Serialize};

        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
        #[sea_orm(table_name = "rest_owned_notes")]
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
                "rest_owned_notes"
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

    /// Ressource `AdminOnly` : table `rest_admin_notes(id, title)`.
    mod adminres {
        use crate::embedding::source::EmbeddableResource;
        use crate::resource::{AccessPolicy, MiryadResource};
        use sea_orm::entity::prelude::*;
        use serde::{Deserialize, Serialize};

        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
        #[sea_orm(table_name = "rest_admin_notes")]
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
                "rest_admin_notes"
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

    /// Base SQLite en mémoire migrée, une seule connexion (base d'état pour l'auth et les
    /// routes `resource_router` ; la base du service d'embedding est ailleurs).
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

    /// Base PostgreSQL fictive sans aucune attente : toute requête qui l'atteint est une
    /// erreur, le témoin clonée prouve qu'aucune n'est partie.
    fn mock_nu() -> (DatabaseConnection, DatabaseConnection) {
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let temoin = db.clone();
        (db, temoin)
    }

    /// Base PostgreSQL fictive aux trois jeux de résultats posés : la lecture de
    /// `resolve_user`, la disjonction du repli par mot-clé, le compte « à traiter ».
    fn mock_repli(utilisateur: BTreeMap<String, Value>) -> DatabaseConnection {
        MockDatabase::new(DbBackend::Postgres)
            .append_query_results([vec![utilisateur], vec![], vec![ligne_compte(0)]])
            .into_connection()
    }

    /// Base PostgreSQL fictive où `alice` existe (clé 7) et n'est d'aucun groupe : la
    /// politique `AdminOnly` la refuse avant toute recherche.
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

    /// Le `nombre` rendu par la requête de compte du repli.
    fn ligne_compte(nombre: i64) -> BTreeMap<String, Value> {
        let mut ligne = BTreeMap::new();
        ligne.insert("nombre".to_string(), Value::BigInt(Some(nombre)));
        ligne
    }

    // ── Requêtes et relectures ──────────────────────────────────────────────────────────

    fn request(method: &str, uri: &str, token: &str) -> Request<Body> {
        Request::builder()
            .method(method)
            .uri(uri)
            .header("Authorization", format!("Bearer {token}"))
            .body(Body::empty())
            .expect("valid request")
    }

    /// Requête sans aucune credential (le `401`).
    fn anon_request(method: &str, uri: &str) -> Request<Body> {
        Request::builder()
            .method(method)
            .uri(uri)
            .body(Body::empty())
            .expect("valid request")
    }

    async fn body_text(resp: axum::response::Response) -> String {
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .expect("readable body");
        String::from_utf8_lossy(&bytes).into_owned()
    }

    /// Requête authentifiée rendant statut + corps JSON.
    async fn json_request(
        app: &Router,
        method: &str,
        uri: &str,
        token: &str,
    ) -> (StatusCode, serde_json::Value) {
        let resp = app
            .clone()
            .oneshot(request(method, uri, token))
            .await
            .expect("router does not fail");
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .expect("readable body");
        (status, serde_json::from_slice(&bytes).expect("valid JSON body"))
    }

    /// Requête authentifiée rendant statut + corps brut (les rejets REST sont du texte).
    async fn texte_request(app: &Router, method: &str, uri: &str, token: &str) -> (StatusCode, String) {
        let resp = app
            .clone()
            .oneshot(request(method, uri, token))
            .await
            .expect("router does not fail");
        let status = resp.status();
        (status, body_text(resp).await)
    }

    /// Requête sans credential rendant statut + corps brut.
    async fn texte_anon(app: &Router, method: &str, uri: &str) -> (StatusCode, String) {
        let resp = app
            .clone()
            .oneshot(anon_request(method, uri))
            .await
            .expect("router does not fail");
        let status = resp.status();
        (status, body_text(resp).await)
    }

    /// Clés d'un objet JSON triées — assertions « exactement ces clés ».
    fn sorted_keys(value: &serde_json::Value) -> Vec<String> {
        let mut keys: Vec<String> = value
            .as_object()
            .expect("JSON object body")
            .keys()
            .cloned()
            .collect();
        keys.sort();
        keys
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

    /// Les cinq clés de la page listée (`PagedResult`, /src/query.sdd).
    fn cles_page() -> Vec<String> {
        vec![
            "items".to_string(),
            "page".to_string(),
            "per_page".to_string(),
            "total_items".to_string(),
            "total_pages".to_string(),
        ]
    }

    // ── Scenario « la route cherche sous le principal » ─────────────────────────────────
    // Banc PostgreSQL : ./banc_pg (le service exige le backend Postgres et la voie
    // vectorielle `vector_dims`/`<=>`).

    // ── Scenario « les paramètres illisibles sont des 400 » ─────────────────────────────

    /// `q` absent, `limit=abc`, `max_distance=x`, `q=` vide : quatre `400` nommant le
    /// paramètre fautif (`MRD-REST-008`), sans qu'aucune requête n'atteigne la base du
    /// service.
    #[tokio::test]
    async fn scenario_les_parametres_illisibles_sont_des_400() {
        let (mock, temoin) = mock_nu();
        let service = EmbeddingService::new(mock)
            .expect("la base PostgreSQL fictive se monte")
            .register::<public::Entity>()
            .expect("la table s'enregistre");
        let (db, token) = compte_alice().await;
        let app = search_router::<public::Entity, MiryadAuthState>(service).with_state(test_state(db));

        let cas: [(&str, &str); 4] = [
            ("/api/v1/rest_public_notes/search", "q"),
            ("/api/v1/rest_public_notes/search?q=canard&limit=abc", "limit"),
            (
                "/api/v1/rest_public_notes/search?q=canard&max_distance=x",
                "max_distance",
            ),
            ("/api/v1/rest_public_notes/search?q=", "q"),
        ];
        for (uri, parametre) in cas {
            let (status, texte) = texte_request(&app, "GET", uri, &token).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{uri} : {texte}");
            assert!(texte.contains("MRD-REST-008"), "{uri} : {texte}");
            assert!(
                texte.contains(parametre),
                "{uri} : le refus doit nommer `{parametre}` : {texte}"
            );
        }
        assert!(
            temoin.into_transaction_log().is_empty(),
            "aucune requete n'atteint la base du service"
        );
    }

    // ── Scenario « un refus d'accès est un 403 » ────────────────────────────────────────

    /// Ressource `AdminOnly`, appelante non-admin (aucun groupe) : `403` (`MRD-REST-002`),
    /// la recherche n'ayant pas à lire la table.
    #[tokio::test]
    async fn scenario_un_refus_d_acces_est_un_403() {
        let service = EmbeddingService::new(mock_sans_admin())
            .expect("la base PostgreSQL fictive se monte")
            .register::<adminres::Entity>()
            .expect("la table AdminOnly s'enregistre");
        let (db, token) = compte_alice().await;
        let app = search_router::<adminres::Entity, MiryadAuthState>(service).with_state(test_state(db));

        let (status, texte) =
            texte_request(&app, "GET", "/api/v1/rest_admin_notes/search?q=canard", &token).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{texte}");
        assert!(
            texte.contains("MRD-REST-002"),
            "le refus d'accès est celui de RestError::Forbidden : {texte}"
        );
    }

    // ── Scenario « une ressource non enregistrée ne se monte pas » ──────────────────────

    /// Le service n'a pas la table de l'entité : `search_router` panique au montage, message
    /// citant la ressource (erreur de programmation, comme `resource_router`).
    #[test]
    #[should_panic(expected = "rest_public_notes")]
    fn scenario_une_ressource_non_enregistree_ne_se_monte_pas() {
        let (mock, _temoin) = mock_nu();
        let service = EmbeddingService::new(mock).expect("la base PostgreSQL fictive se monte");
        let _route = search_router::<public::Entity, MiryadAuthState>(service);
    }

    // ── Garde de surface : le composant de recherche est hors des routes de la ressource ─

    /// `resource_router` seul ne sert pas `/search` : le composant de recherche est hors de
    /// sa liste des routes. Fusionné à côté (montage de l'hôte, case E17), la liste rend
    /// toujours la page et rien d'autre.
    #[tokio::test]
    async fn rest_resource_liste_sans_le_composant_de_recherche() {
        let db = base().await;
        db.execute_unprepared("CREATE TABLE rest_public_notes (id INTEGER PRIMARY KEY, title TEXT NOT NULL)")
            .await
            .expect("la table se pose");
        db.execute_unprepared("INSERT INTO rest_public_notes (id, title) VALUES (1, 'canard')")
            .await
            .expect("la ligne se pose");
        resolve_user(&db, "alice", None).await.expect("alice existe");
        let token = issue_token(&db, "alice", "test", None, "test-pepper")
            .await
            .expect("issuing succeeds")
            .token;

        let seul = resource_router::<public::Entity, MiryadAuthState>().with_state(test_state(db.clone()));
        let (status, page) = json_request(&seul, "GET", "/api/v1/rest_public_notes", &token).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(page["total_items"], 1);
        assert_eq!(page["items"][0]["id"], 1);
        assert_eq!(
            sorted_keys(&page),
            cles_page(),
            "la liste rend une page, jamais des résultats de recherche"
        );

        let (status, texte) =
            texte_request(&seul, "GET", "/api/v1/rest_public_notes/search?q=canard", &token).await;
        assert_ne!(
            status,
            StatusCode::OK,
            "resource_router seul ne sert pas la recherche : {texte}"
        );

        let (mock, _temoin) = mock_nu();
        let service = EmbeddingService::new(mock)
            .expect("la base PostgreSQL fictive se monte")
            .register::<public::Entity>()
            .expect("la table s'enregistre");
        let fusionne = resource_router::<public::Entity, MiryadAuthState>()
            .merge(search_router::<public::Entity, MiryadAuthState>(service))
            .with_state(test_state(db));
        let (status, page) = json_request(&fusionne, "GET", "/api/v1/rest_public_notes", &token).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "la liste ne change pas avec le composant de recherche à côté"
        );
        assert_eq!(page["total_items"], 1);
        assert_eq!(sorted_keys(&page), cles_page());
    }

    // ── Garde de surface : les paramètres hors liste des params ─────────────────────────

    /// `q` porté, `limit` et `max_distance` lus, deux paramètres inconnus de plus : la
    /// recherche aboutit (`200`) — les paramètres hors liste sont ignorés, jamais refusés.
    /// Service sans fournisseur : le repli se dit, les lignes attendues du mock sont vides.
    #[tokio::test]
    async fn rest_recherche_parametres_hors_liste_des_params() {
        let service = EmbeddingService::new(mock_repli(ligne_utilisateur(7, "alice")))
            .expect("la base PostgreSQL fictive se monte")
            .register::<public::Entity>()
            .expect("la table s'enregistre");
        let (db, token) = compte_alice().await;
        let app = search_router::<public::Entity, MiryadAuthState>(service).with_state(test_state(db));

        let (status, rendu) = json_request(
            &app,
            "GET",
            "/api/v1/rest_public_notes/search?q=canard&limit=2&max_distance=0.5&zinzin=valeur&id=42",
            &token,
        )
        .await;
        assert_eq!(
            status,
            StatusCode::OK,
            "les paramètres hors liste sont ignorés, pas refusés : {rendu}"
        );
        assert_eq!(
            rendu["degraded"], true,
            "service sans fournisseur : le repli se dit"
        );
        assert_eq!(
            rendu["items"].as_array().expect("items array").len(),
            0,
            "aucune ligne n'était attendue du mock"
        );
    }

    // ── Banc PostgreSQL ─────────────────────────────────────────────────────────────────

    /// Tests exigeant PostgreSQL + pgvector : convention de `./test_support.sdd`, banc
    /// `MIRYAD_TEST_PG_URL=… cargo test --all-features -- --ignored banc_pg`.
    mod banc_pg {
        use super::json_request;
        use super::owned;
        use super::search_router;
        use super::test_state;
        use super::texte_anon;
        use crate::auth::MiryadAuthState;
        use crate::auth::issue_token;
        use crate::embedding::config::EmbeddingService;
        use crate::embedding::migration::add_embedding_columns;
        use crate::embedding::reconcile::reconcile;
        use crate::embedding::test_support::ScriptedProvider;
        use crate::embedding::test_support::pg_db;
        use crate::migration::Migrator;
        use crate::rest::resource_router;
        use crate::users::resolve_user;
        use axum::http::StatusCode;
        use sea_orm::ConnectionTrait;
        use sea_orm_migration::MigratorTrait as _;
        use std::sync::Arc;

        /// Scenario « la route cherche sous le principal » : sur le banc, une ressource
        /// `OwnerOnly` vectorisée et deux comptes, `resource_router` fusionné avec
        /// `search_router`. `alice` cherche `?q=…&limit=1` → `200` avec SA ligne et sa
        /// distance (jamais celle d'autrui, même plus proche), relit sa ligne par `/{id}` →
        /// `200` (le segment `search` ne masque aucun identifiant, entier), puis sans
        /// authentification → `401`.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn la_route_cherche_sous_le_principal_banc_pg() {
            let db = pg_db().await;
            Migrator::up(&db, None)
                .await
                .expect("les tables de la crate se posent sur le banc");
            db.execute_unprepared(
                "CREATE TABLE rest_owned_notes (id integer PRIMARY KEY, title text NOT NULL, owner_id integer NOT NULL)",
            )
            .await
            .expect("la table OwnerOnly se pose");
            add_embedding_columns(&db, "rest_owned_notes", &["title"])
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
                "INSERT INTO rest_owned_notes (id, title, owner_id) VALUES (1, 'a moi', {alice_id}), (2, 'a autrui', {bob_id})"
            ))
            .await
            .expect("les lignes des deux comptes se posent");
            let service = EmbeddingService::new(db.clone())
                .expect("la base PostgreSQL se monte")
                .with_provider(fournisseur.clone())
                .expect("le fournisseur se monte")
                .register::<owned::Entity>()
                .expect("la table OwnerOnly s'enregistre");
            let rapport = reconcile(&service)
                .await
                .expect("la vectorisation des deux lignes reussit");
            assert_eq!(rapport.embedded, 2, "les deux lignes sont vectorisees");
            let token = issue_token(&db, "alice", "test", None, "test-pepper")
                .await
                .expect("issuing succeeds")
                .token;
            let app = resource_router::<owned::Entity, MiryadAuthState>()
                .merge(search_router::<owned::Entity, MiryadAuthState>(service))
                .with_state(test_state(db));

            let (status, rendu) = json_request(
                &app,
                "GET",
                "/api/v1/rest_owned_notes/search?q=recherche&limit=1",
                &token,
            )
            .await;
            assert_eq!(
                status,
                StatusCode::OK,
                "la recherche sous le principal reussit : {rendu}"
            );
            assert_eq!(rendu["degraded"], false, "voie vectorielle : pas de repli");
            let items = rendu["items"].as_array().expect("items array");
            assert_eq!(items.len(), 1, "limit=1 : une seule ligne rendue");
            let sienne = items.first().expect("une ligne");
            assert_eq!(
                sienne["item"]["id"], 1,
                "la ligne de l'appelante, jamais la plus proche d'autrui : {rendu}"
            );
            assert!(
                sienne["distance"].is_number(),
                "la voie vectorielle rend la distance : {rendu}"
            );

            let (status, ligne) = json_request(&app, "GET", "/api/v1/rest_owned_notes/1", &token).await;
            assert_eq!(
                status,
                StatusCode::OK,
                "le segment search ne masque aucun identifiant : {ligne}"
            );
            assert_eq!(ligne["id"], 1);

            let (status, texte) =
                texte_anon(&app, "GET", "/api/v1/rest_owned_notes/search?q=recherche").await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{texte}");
            assert!(texte.contains("MRD-AUTH-001"), "{texte}");
        }
    }
}
