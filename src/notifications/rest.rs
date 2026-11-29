//! Surface REST du module notifications (feature `notifications`) — contrat porté par
//! `./rest.sdd` (lot 2, case N11).
//!
//! Routeur que l'application fusionne : aucune logique — résoudre l'utilisateur par
//! `resolve_user`, appeler `./inbox.rs` et `./preferences.rs`, traduire l'erreur. Les routes
//! n'ont aucun fragment OpenAPI ni IR dans cette version (`Must not` de ./rest.sdd).

use axum::Json;
use axum::Router;
use axum::extract::{FromRef, Path, Query, State};
use axum::http::StatusCode;
use axum::routing::{delete, get, post};
use serde::{Deserialize, Serialize};

use crate::auth::{AuthPrincipal, MiryadAuthState};
use crate::notifications::error::{NotificationsError, NotificationsFailure};
use crate::notifications::{inbox, preferences};
use crate::query::{PagedResult, Pagination};
use crate::rest::error::RestError;
use crate::users::resolve_user;

/// Traduction explicite des `NotificationsFailure` du module en `RestError` — `Must` de
/// ./rest.sdd : `001` et `002` → `InvalidInput` (`422`), `003` → `NotFound` (`404`), `004` et
/// `005` → `Internal` (`500`, détail en trace par /src/rest/error.rs), un `DbErr` nu →
/// `Database` (`500`). Le message porté est celui, fixe et borné, de ./error.rs — jamais une
/// valeur venue de la requête.
fn to_rest_error(err: NotificationsFailure) -> RestError {
    match err {
        NotificationsFailure::Db(db_err) => RestError::Database(db_err),
        NotificationsFailure::Invalid(err) => error_to_rest_error(err),
    }
}

/// Même table pour les `NotificationsError` nues (`list_kinds`, sans passage par la base).
/// L'arme non exhaustive `InvalidRegistration` (`004`) et `NotConfigured` (`005`) tombent dans
/// le bras `Internal`, comme les futures variantes : aucune n'a de rendu REST propre.
fn error_to_rest_error(err: NotificationsError) -> RestError {
    match err {
        NotificationsError::UnknownKind | NotificationsError::InvalidScope => {
            RestError::InvalidInput(err.message())
        }
        NotificationsError::NotFound => RestError::NotFound,
        other => RestError::Internal(other.message()),
    }
}

/// Query de `GET /` : `include_read` absent vaut `false` (`Must` de ./rest.sdd).
#[derive(Deserialize)]
struct GroupParams {
    include_read: Option<bool>,
    page: Option<u64>,
    per_page: Option<u64>,
}

/// Query de `GET /items` : `kind` et `scope` REQUIS (`Exposes` de ./rest.sdd) — un paramètre
/// manquant est rejeté `400` par l'extracteur `Query` d'axum avant tout handler, distinct du
/// payload de corps invalide (`422`), exactement comme le `Scenario` « les erreurs prennent
/// leur statut » le distingue.
#[derive(Deserialize)]
struct ItemsParams {
    kind: String,
    scope: String,
    include_read: Option<bool>,
    page: Option<u64>,
    per_page: Option<u64>,
}

/// Corps de `POST /read-group`.
#[derive(Deserialize)]
struct ReadGroupBody {
    kind: String,
    scope: String,
    up_to: i64,
}

/// Corps de `POST /read-all`.
#[derive(Deserialize)]
struct ReadAllBody {
    up_to: i64,
}

/// Corps de `POST /mutes` : `scope` optionnel (absent = toutes les portées).
#[derive(Deserialize)]
struct AddMuteBody {
    kind: String,
    scope: Option<String>,
}

/// Réponse des marquages en lot — exactement la clé `marked` (./rest.sdd `Exposes`).
#[derive(Serialize)]
struct Marked {
    marked: u64,
}

/// Monte les dix routes de service sous `/api/v1/notifications` — lecture (`/`, `/items`,
/// `/count`), marquage (`/{id}/read`, `/read-group`, `/read-all`) et préférences (`/kinds`,
/// `/mutes`, `/mutes/{id}`). Chaque route exige un principal (contrat dual-auth de
/// `/src/auth/dual.rs`) et agit sur l'utilisateur de `resolve_user`. Aucune logique : les
/// handlers résolvent l'utilisateur, appellent ./inbox.rs ou ./preferences.rs et traduisent
/// l'erreur. Aucun fragment `OpenAPI` ni IR dans cette version.
pub fn notifications_router<S>() -> Router<S>
where
    S: Clone + Send + Sync + 'static,
    MiryadAuthState: FromRef<S>,
{
    Router::new().nest(
        "/api/v1/notifications",
        Router::new()
            .route("/", get(list_groups_handler))
            .route("/items", get(list_items_handler))
            .route("/count", get(counts_handler))
            .route("/read-group", post(read_group_handler))
            .route("/read-all", post(read_all_handler))
            .route("/kinds", get(kinds_handler))
            .route("/mutes", get(list_mutes_handler).post(add_mute_handler))
            .route("/mutes/{id}", delete(remove_mute_handler))
            .route("/{id}/read", post(mark_read_handler)),
    )
}

async fn list_groups_handler(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    Query(params): Query<GroupParams>,
) -> Result<Json<PagedResult<inbox::NotificationGroup>>, RestError> {
    let user = resolve_user(&auth.db, &principal.subject, principal.email.as_deref()).await?;
    let pagination = Pagination::from_raw(params.page, params.per_page);
    let groupes = inbox::list_groups(
        &auth.db,
        user.id,
        params.include_read.unwrap_or(false),
        pagination,
    )
    .await
    .map_err(to_rest_error)?;
    Ok(Json(groupes))
}

async fn list_items_handler(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    Query(params): Query<ItemsParams>,
) -> Result<Json<PagedResult<inbox::NotificationItem>>, RestError> {
    let user = resolve_user(&auth.db, &principal.subject, principal.email.as_deref()).await?;
    let pagination = Pagination::from_raw(params.page, params.per_page);
    let elements = inbox::list_items(
        &auth.db,
        user.id,
        &params.kind,
        &params.scope,
        params.include_read.unwrap_or(false),
        pagination,
    )
    .await
    .map_err(to_rest_error)?;
    Ok(Json(elements))
}

async fn counts_handler(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
) -> Result<Json<inbox::NotificationCounts>, RestError> {
    let user = resolve_user(&auth.db, &principal.subject, principal.email.as_deref()).await?;
    let compteurs = inbox::counts(&auth.db, user.id).await.map_err(to_rest_error)?;
    Ok(Json(compteurs))
}

async fn mark_read_handler(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    Path(id): Path<i64>,
) -> Result<StatusCode, RestError> {
    let user = resolve_user(&auth.db, &principal.subject, principal.email.as_deref()).await?;
    inbox::mark_read(&auth.db, user.id, id)
        .await
        .map_err(to_rest_error)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn read_group_handler(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    Json(body): Json<ReadGroupBody>,
) -> Result<Json<Marked>, RestError> {
    let user = resolve_user(&auth.db, &principal.subject, principal.email.as_deref()).await?;
    let marked = inbox::mark_group_read(&auth.db, user.id, &body.kind, &body.scope, body.up_to)
        .await
        .map_err(to_rest_error)?;
    Ok(Json(Marked { marked }))
}

async fn read_all_handler(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    Json(body): Json<ReadAllBody>,
) -> Result<Json<Marked>, RestError> {
    let user = resolve_user(&auth.db, &principal.subject, principal.email.as_deref()).await?;
    let marked = inbox::mark_all_read(&auth.db, user.id, body.up_to)
        .await
        .map_err(to_rest_error)?;
    Ok(Json(Marked { marked }))
}

async fn kinds_handler(
    // `AuthPrincipal` en extracteur : l'authentification est jugée avant le handler, aucun
    // identifiant d'utilisateur ne vient de la requête et aucune base n'est lue — le catalogue
    // est celui de la configuration d'`events` posée par l'hôte.
    _principal: AuthPrincipal,
) -> Result<Json<Vec<preferences::KindView>>, RestError> {
    let catalogue = preferences::list_kinds().map_err(error_to_rest_error)?;
    Ok(Json(catalogue))
}

async fn list_mutes_handler(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
) -> Result<Json<Vec<preferences::MuteView>>, RestError> {
    let user = resolve_user(&auth.db, &principal.subject, principal.email.as_deref()).await?;
    let coupures = preferences::list_mutes(&auth.db, user.id)
        .await
        .map_err(to_rest_error)?;
    Ok(Json(coupures))
}

async fn add_mute_handler(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    Json(body): Json<AddMuteBody>,
) -> Result<(StatusCode, Json<preferences::MuteView>), RestError> {
    let user = resolve_user(&auth.db, &principal.subject, principal.email.as_deref()).await?;
    let coupure = preferences::add_mute(&auth.db, user.id, &body.kind, body.scope.as_deref())
        .await
        .map_err(to_rest_error)?;
    Ok((StatusCode::CREATED, Json(coupure)))
}

async fn remove_mute_handler(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    Path(id): Path<i32>,
) -> Result<StatusCode, RestError> {
    let user = resolve_user(&auth.db, &principal.subject, principal.email.as_deref()).await?;
    preferences::remove_mute(&auth.db, user.id, id)
        .await
        .map_err(to_rest_error)?;
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use super::notifications_router;
    use crate::auth::oidc::MockOidcClient;
    use crate::auth::{MiryadAuthState, issue_token};
    use crate::migration::Migrator;
    use crate::notifications::{entity, mute};
    use crate::users::resolve_user;
    use axum::Router;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use chrono::Utc;
    use sea_orm::ActiveModelTrait as _;
    use sea_orm::ActiveValue::{NotSet, Set};
    use sea_orm::{ConnectOptions, Database, DatabaseConnection, EntityTrait as _};
    use sea_orm_migration::MigratorTrait as _;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicI64, Ordering};
    use tower::ServiceExt;

    /// Base SQLite en mémoire migrée, une seule connexion (patron de ./entity.rs : sinon
    /// chaque connexion du pool verrait sa propre base mémoire).
    async fn test_db() -> DatabaseConnection {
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

    /// État d'authentification minimal (patron de /src/rest/tokens.rs) : client OIDC simulé,
    /// clé de cookie fixe, poivre de token connu.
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

    fn app(state: MiryadAuthState) -> Router {
        Router::new()
            .merge(notifications_router::<MiryadAuthState>())
            .with_state(state)
    }

    async fn json_body(resp: axum::response::Response) -> serde_json::Value {
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .expect("readable body");
        serde_json::from_slice(&bytes).expect("valid JSON body")
    }

    async fn body_text(resp: axum::response::Response) -> String {
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .expect("readable body");
        String::from_utf8_lossy(&bytes).into_owned()
    }

    fn request(method: &str, uri: &str, token: &str, body: Option<serde_json::Value>) -> Request<Body> {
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

    /// Requête à en-têtes et corps entièrement contrôlés — aucune credential pour le `401`.
    fn raw_request(method: &str, uri: &str, headers: &[(&str, &str)], body: &[u8]) -> Request<Body> {
        let mut builder = Request::builder().method(method).uri(uri);
        for (name, value) in headers {
            builder = builder.header(*name, *value);
        }
        builder.body(Body::from(body.to_vec())).expect("valid request")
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

    /// Compteur d'`event_id` distincts — l'index unique `(user_id, event_id)` de ./entity.rs
    /// impose des valeurs deux à deux distinctes par utilisateur.
    static PROCHAIN_EVENT_ID: AtomicI64 = AtomicI64::new(1);

    /// Insère une notification non lue directement en base (le consumer n'est pas requis
    /// ici : la surface REST lit la table, pas le journal).
    async fn inserer(db: &DatabaseConnection, user_id: i32, kind: &str, scope: &str) -> i64 {
        let modele = entity::ActiveModel {
            id: NotSet,
            user_id: Set(user_id),
            event_id: Set(PROCHAIN_EVENT_ID.fetch_add(1, Ordering::SeqCst)),
            kind: Set(kind.to_string()),
            scope: Set(scope.to_string()),
            payload: Set(serde_json::json!({"n": 1})),
            created_at: Set(Utc::now()),
            read_at: Set(None),
        }
        .insert(db)
        .await
        .expect("la notification de test s'insère");
        modele.id
    }

    /// Les dix routes du contrat `Exposes` de ./rest.sdd, corps POST inclus.
    fn les_dix_routes() -> Vec<(&'static str, &'static str, Option<&'static [u8]>)> {
        vec![
            ("GET", "/api/v1/notifications", None),
            ("GET", "/api/v1/notifications/items?kind=a.exp&scope=obj/1", None),
            ("GET", "/api/v1/notifications/count", None),
            ("POST", "/api/v1/notifications/1/read", None),
            (
                "POST",
                "/api/v1/notifications/read-group",
                Some(br#"{"kind":"a.exp","scope":"obj/1","up_to":1}"#.as_slice()),
            ),
            (
                "POST",
                "/api/v1/notifications/read-all",
                Some(br#"{"up_to":1}"#.as_slice()),
            ),
            ("GET", "/api/v1/notifications/kinds", None),
            ("GET", "/api/v1/notifications/mutes", None),
            (
                "POST",
                "/api/v1/notifications/mutes",
                Some(br#"{"kind":"a.exp"}"#.as_slice()),
            ),
            ("DELETE", "/api/v1/notifications/mutes/1", None),
        ]
    }

    /// `Scenario` : « sans principal, aucune route ne répond » — les dix routes rendent `401`
    /// et aucune écriture n'a lieu.
    #[tokio::test]
    async fn sans_principal_aucune_route_ne_repond() {
        let db = test_db().await;
        let db_check = db.clone();
        let app = app(test_state(db));

        for (method, uri, body) in les_dix_routes() {
            let headers: &[(&str, &str)] = if body.is_some() {
                &[("Content-Type", "application/json")]
            } else {
                &[]
            };
            let resp = app
                .clone()
                .oneshot(raw_request(method, uri, headers, body.unwrap_or_default()))
                .await
                .expect("router does not fail");
            assert_eq!(resp.status(), StatusCode::UNAUTHORIZED, "{method} {uri}");
            assert_eq!(
                body_text(resp).await,
                "MRD-AUTH-001: not authenticated (no session cookie)",
                "{method} {uri}"
            );
        }

        let notifications = entity::Entity::find().all(&db_check).await;
        let notifications = notifications.expect("query succeeds");
        assert!(
            notifications.is_empty(),
            "aucune notification n'a été écrite par les dix rejets"
        );
        let mutes = mute::Entity::find().all(&db_check).await;
        let mutes = mutes.expect("query succeeds");
        assert!(
            mutes.is_empty(),
            "aucune coupure n'a été écrite par les dix rejets"
        );
    }

    /// Requête avec réponse JSON — patron de requête unique du scénario (le statut d'abord,
    /// lu avant le corps).
    async fn json_request(
        app: &Router,
        method: &str,
        uri: &str,
        token: &str,
        body: Option<serde_json::Value>,
    ) -> (StatusCode, serde_json::Value) {
        let resp = app
            .clone()
            .oneshot(request(method, uri, token, body))
            .await
            .expect("router does not fail");
        let status = resp.status();
        (status, json_body(resp).await)
    }

    /// Relecture des deux compteurs de `/count` — l'épine dorsale du `Scenario` (« les
    /// compteurs décroissent jusqu'à zéro »), quatre fois sur le chemin.
    async fn lire_compteurs(app: &Router, token: &str) -> (u64, u64) {
        let (status, corps) = json_request(app, "GET", "/api/v1/notifications/count", token, None).await;
        assert_eq!(status, StatusCode::OK);
        (
            corps["unread"].as_u64().expect("unread numérique"),
            corps["unread_groups"].as_u64().expect("unread_groups numérique"),
        )
    }

    /// Phase de lecture du `Scenario` : `/count`, `/` et `/items` avec les champs de
    /// ./inbox.sdd (extraction pour la longueur, harnais `too_many_lines` — comportement
    /// strictement inchangé). Rend l'`id` de la notification la plus récente du groupe A.
    async fn phase_lecture(app: &Router, token: &str, derniere_b: i64) -> i64 {
        // /count : quatre lignes non lues, deux groupes — exactement les deux clés ./inbox.sdd.
        let (status, compteurs) = json_request(app, "GET", "/api/v1/notifications/count", token, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            sorted_keys(&compteurs),
            vec!["unread".to_string(), "unread_groups".to_string()]
        );
        assert_eq!(
            (compteurs["unread"].as_u64(), compteurs["unread_groups"].as_u64()),
            (Some(4), Some(2))
        );

        // / : deux groupes, le plus récent d'abord, avec les champs de ./inbox.sdd.
        let (status, corps) = json_request(app, "GET", "/api/v1/notifications", token, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(corps["total_items"], 2);
        let groupes = corps["items"].as_array().expect("items array");
        assert_eq!(groupes.len(), 2);
        assert_eq!(
            sorted_keys(&groupes[0]),
            vec![
                "count".to_string(),
                "kind".to_string(),
                "latest_at".to_string(),
                "latest_id".to_string(),
                "latest_payload".to_string(),
                "scope".to_string(),
                "unread".to_string(),
            ]
        );
        assert_eq!(groupes[0]["kind"], "b.exp");
        assert_eq!(groupes[0]["scope"], "obj/2");
        assert_eq!(groupes[0]["count"], 1);
        assert_eq!(groupes[0]["unread"], 1);
        assert_eq!(groupes[0]["latest_id"], derniere_b);
        assert_eq!(groupes[1]["kind"], "a.exp");
        assert_eq!(groupes[1]["scope"], "obj/1");
        assert_eq!(groupes[1]["count"], 3);
        assert_eq!(groupes[1]["unread"], 3);

        // /items du groupe A : trois éléments par id décroissant, read_at null.
        let (status, corps) = json_request(
            app,
            "GET",
            "/api/v1/notifications/items?kind=a.exp&scope=obj/1",
            token,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(corps["total_items"], 3);
        let elements = corps["items"].as_array().expect("items array");
        assert_eq!(
            sorted_keys(&elements[0]),
            vec![
                "created_at".to_string(),
                "id".to_string(),
                "kind".to_string(),
                "payload".to_string(),
                "read_at".to_string(),
                "scope".to_string(),
            ]
        );
        let ids: Vec<i64> = elements
            .iter()
            .map(|item| item["id"].as_i64().expect("item id"))
            .collect();
        assert!(
            ids.windows(2).all(|p| p[0] > p[1]),
            "ordre id décroissant : {ids:?}"
        );
        for item in elements {
            assert_eq!(item["read_at"], serde_json::Value::Null);
            assert_eq!(item["kind"], "a.exp");
            assert_eq!(item["scope"], "obj/1");
        }
        ids[0]
    }

    /// Phase de marquage du `Scenario` : une notification, le groupe puis tout, chaque
    /// relecture de `/count` montrant la décroissance jusqu'à zéro (extraction pour la
    /// longueur, harnais `too_many_lines` — comportement strictement inchangé).
    async fn phase_marquage(app: &Router, token: &str, une_id: i64, derniere_b: i64) {
        // Marquer une notification : 204, les compteurs diminuent.
        let resp = app
            .clone()
            .oneshot(request(
                "POST",
                &format!("/api/v1/notifications/{une_id}/read"),
                token,
                None,
            ))
            .await
            .expect("router does not fail");
        assert_eq!(resp.status(), StatusCode::NO_CONTENT);
        assert_eq!(lire_compteurs(app, token).await, (3, 2));

        // Marquer le premier groupe (groupe A) jusqu'à sa borne : les deux restantes.
        let (status, marque) = json_request(
            app,
            "POST",
            "/api/v1/notifications/read-group",
            token,
            Some(serde_json::json!({"kind": "a.exp", "scope": "obj/1", "up_to": une_id})),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(sorted_keys(&marque), vec!["marked".to_string()]);
        assert_eq!(marque["marked"], 2);
        assert_eq!(lire_compteurs(app, token).await, (1, 1));

        // Marquer tout jusqu'à la borne : la dernière du groupe B ; zéro ensuite.
        let (status, marque) = json_request(
            app,
            "POST",
            "/api/v1/notifications/read-all",
            token,
            Some(serde_json::json!({"up_to": derniere_b})),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(marque["marked"], 1);
        assert_eq!(
            lire_compteurs(app, token).await,
            (0, 0),
            "les compteurs décroissent jusqu'à zéro"
        );
    }

    /// `Scenario` : « lire, compter et marquer de bout en bout » — trois non lues d'`ana` dans
    /// un groupe, une dans un autre ; `/`, `/items`, `/count`, marquage individuel, de groupe
    /// puis global, les compteurs décroissent jusqu'à zéro.
    #[tokio::test]
    async fn lire_compter_et_marquer_de_bout_en_bout() {
        let db = test_db().await;
        let ana = resolve_user(&db, "ana", None).await.expect("resolve succeeds");
        let token = issue_token(&db, "ana", "bootstrap", None, "test-pepper")
            .await
            .expect("issuing succeeds")
            .token;
        // Groupe A : trois lignes (ids les plus anciens) ; groupe B : une ligne plus récente.
        for _ in 0..3 {
            inserer(&db, ana.id, "a.exp", "obj/1").await;
        }
        let derniere_b = inserer(&db, ana.id, "b.exp", "obj/2").await;
        let app = app(test_state(db));

        let une_id = phase_lecture(&app, &token, derniere_b).await;
        phase_marquage(&app, &token, une_id, derniere_b).await;

        // include_read absent vaut false : plus aucun groupe par défaut, deux avec les lues.
        let (status, par_defaut) = json_request(&app, "GET", "/api/v1/notifications", &token, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(par_defaut["total_items"], 0);
        let (_, avec_lues) = json_request(
            &app,
            "GET",
            "/api/v1/notifications?include_read=true",
            &token,
            None,
        )
        .await;
        assert_eq!(avec_lues["total_items"], 2);
    }
}
