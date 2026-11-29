//! Surface REST du module flux (feature `feeds`) — contrat porté par `./rest.sdd`
//! (lot 2, case F17).
//!
//! Routeur que l'application fusionne : aucune logique — résoudre l'utilisateur par
//! `resolve_user`, appeler `./subscriptions.rs` et `./entries.rs`, traduire l'erreur. Les
//! routes n'ont aucun fragment OpenAPI ni IR dans cette version (`Must not` de ./rest.sdd).

use axum::Json;
use axum::Router;
use axum::extract::Extension;
use axum::extract::FromRef;
use axum::extract::Path;
use axum::extract::Query;
use axum::extract::State;
use axum::extract::rejection::JsonRejection;
use axum::http::StatusCode;
use axum::routing::{delete, get, post, put};
use serde::{Deserialize, Serialize};

use crate::auth::{AuthPrincipal, MiryadAuthState};
use crate::feeds::config::FeedsService;
use crate::feeds::error::{FeedsError, FeedsFailure};
use crate::feeds::{entries, subscriptions};
use crate::query::{PagedResult, Pagination};
use crate::rest::error::RestError;
use crate::users::resolve_user;

/// Traduction explicite des `FeedsFailure` du module en `RestError` — `Must` de ./rest.sdd :
/// `001`, `002` et `006` → `InvalidInput` (`422`), `003` → `NotFound` (`404`), `004` et `005`
/// → `Internal` (`500`, détail en trace par /src/rest/error.rs), un `DbErr` nu → `Database`
/// (`500`). Le message porté est celui, fixe et borné, de ./error.rs — jamais une valeur venue
/// de la requête.
fn to_rest_error(err: FeedsFailure) -> RestError {
    match err {
        FeedsFailure::Db(db_err) => RestError::Database(db_err),
        FeedsFailure::Invalid(err) => error_to_rest_error(err),
    }
}

/// Même table pour les `FeedsError` nues : `InvalidConfig` (`004`) et `NotConfigured` (`005`)
/// tombent dans le bras `Internal` par l'arme résiduelle, comme les futures variantes : aucune
/// n'a de rendu REST propre.
fn error_to_rest_error(err: FeedsError) -> RestError {
    match err {
        FeedsError::InvalidUrl | FeedsError::FeedUnavailable | FeedsError::SubscriptionLimit => {
            RestError::InvalidInput(err.message())
        }
        FeedsError::NotFound => RestError::NotFound,
        other => RestError::Internal(other.message()),
    }
}

/// Corps JSON accepté : toute syntaxe ou forme invalide — champ inconnu compris, les corps
/// étant `deny_unknown_fields` — est le même `422` à texte fixe (patron de
/// /src/lymaille/http/routes.rs : la rejection de l'extracteur `Json` ne sort jamais telle
/// quelle, elle deviendrait un `400` hors contrat).
fn json_body<T>(body: Result<Json<T>, JsonRejection>) -> Result<T, RestError> {
    match body {
        Ok(Json(value)) => Ok(value),
        Err(_rejection) => Err(RestError::InvalidInput("invalid JSON body".to_owned())),
    }
}

/// Query de `GET /subscriptions` : pagination seule (`Exposes` de ./rest.sdd).
#[derive(Deserialize)]
struct SubscriptionsParams {
    page: Option<u64>,
    per_page: Option<u64>,
}

/// Query de `GET /entries` : `unread` et `liked` absents valent `false` (`Must` de
/// ./rest.sdd) ; les filtres sont ceux d'`EntryFilter` (./entries.sdd).
#[derive(Deserialize)]
struct EntriesParams {
    feed_id: Option<i32>,
    unread: Option<bool>,
    liked: Option<bool>,
    page: Option<u64>,
    per_page: Option<u64>,
}

/// Corps de `POST /subscriptions` : l'URL du flux, tout champ inconnu refusé.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SubscribeBody {
    url: String,
}

/// Corps de `PUT /entries/{id}/state` : les deux drapeaux optionnels, `None` ne touche pas la
/// colonne (`EntryStateChange`, ./entries.sdd).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StateBody {
    read: Option<bool>,
    liked: Option<bool>,
}

/// Corps de `POST /entries/read-all` : borne `up_to`, flux optionnel (tous les suivis sinon).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadAllBody {
    up_to: i64,
    feed_id: Option<i32>,
}

/// Réponse des marquages en lot — exactement la clé `marked` (./rest.sdd `Exposes`).
#[derive(Serialize)]
struct Marked {
    marked: u64,
}

/// Monte les sept routes du contrat sous `/api/v1/feeds` : `GET`/`POST /subscriptions`,
/// `DELETE /subscriptions/{feed_id}`, `GET /entries`, `GET /entries/{id}`,
/// `PUT /entries/{id}/state`, `POST /entries/read-all`. Chaque route exige un principal
/// (contrat dual-auth de /src/auth/dual.rs) et agit sur l'utilisateur de `resolve_user`,
/// jamais sur un identifiant venu de la requête. Aucune logique : les handlers résolvent
/// l'utilisateur, appellent ./subscriptions.rs ou ./entries.rs et traduisent l'erreur. Le
/// `service` est une `Extension` propre au routeur, jamais un état global. Aucun fragment
/// `OpenAPI` ni IR dans cette version.
pub fn feeds_router<S>(service: FeedsService) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
    MiryadAuthState: FromRef<S>,
{
    Router::new().nest(
        "/api/v1/feeds",
        Router::new()
            .route(
                "/subscriptions",
                get(list_subscriptions_handler).post(subscribe_handler),
            )
            .route("/subscriptions/{feed_id}", delete(unsubscribe_handler))
            .route("/entries", get(list_entries_handler))
            .route("/entries/{id}", get(get_entry_handler))
            .route("/entries/{id}/state", put(set_entry_state_handler))
            .route("/entries/read-all", post(read_all_handler))
            .layer(Extension(service)),
    )
}

async fn list_subscriptions_handler(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    Extension(service): Extension<FeedsService>,
    Query(params): Query<SubscriptionsParams>,
) -> Result<Json<PagedResult<subscriptions::SubscriptionView>>, RestError> {
    let user = resolve_user(&auth.db, &principal.subject, principal.email.as_deref()).await?;
    let pagination = Pagination::from_raw(params.page, params.per_page);
    let page = subscriptions::list_subscriptions(&service, user.id, pagination)
        .await
        .map_err(to_rest_error)?;
    Ok(Json(page))
}

async fn subscribe_handler(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    Extension(service): Extension<FeedsService>,
    body: Result<Json<SubscribeBody>, JsonRejection>,
) -> Result<(StatusCode, Json<subscriptions::SubscriptionView>), RestError> {
    let user = resolve_user(&auth.db, &principal.subject, principal.email.as_deref()).await?;
    let body = json_body(body)?;
    let (vue, cree) = subscriptions::subscribe(&service, user.id, &body.url)
        .await
        .map_err(to_rest_error)?;
    let statut = if cree { StatusCode::CREATED } else { StatusCode::OK };
    Ok((statut, Json(vue)))
}

async fn unsubscribe_handler(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    Extension(service): Extension<FeedsService>,
    Path(feed_id): Path<i32>,
) -> Result<StatusCode, RestError> {
    let user = resolve_user(&auth.db, &principal.subject, principal.email.as_deref()).await?;
    subscriptions::unsubscribe(&service, user.id, feed_id)
        .await
        .map_err(to_rest_error)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_entries_handler(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    Extension(service): Extension<FeedsService>,
    Query(params): Query<EntriesParams>,
) -> Result<Json<PagedResult<entries::EntryItem>>, RestError> {
    let user = resolve_user(&auth.db, &principal.subject, principal.email.as_deref()).await?;
    let filtre = entries::EntryFilter {
        feed_id: params.feed_id,
        unread_only: params.unread.unwrap_or(false),
        liked_only: params.liked.unwrap_or(false),
    };
    let pagination = Pagination::from_raw(params.page, params.per_page);
    let page = entries::list_entries(&service, user.id, &filtre, pagination)
        .await
        .map_err(to_rest_error)?;
    Ok(Json(page))
}

async fn get_entry_handler(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    Extension(service): Extension<FeedsService>,
    Path(id): Path<i64>,
) -> Result<Json<entries::EntryDetail>, RestError> {
    let user = resolve_user(&auth.db, &principal.subject, principal.email.as_deref()).await?;
    let detail = entries::get_entry(&service, user.id, id)
        .await
        .map_err(to_rest_error)?;
    Ok(Json(detail))
}

async fn set_entry_state_handler(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    Extension(service): Extension<FeedsService>,
    Path(id): Path<i64>,
    body: Result<Json<StateBody>, JsonRejection>,
) -> Result<StatusCode, RestError> {
    let user = resolve_user(&auth.db, &principal.subject, principal.email.as_deref()).await?;
    let body = json_body(body)?;
    let changement = entries::EntryStateChange {
        read: body.read,
        liked: body.liked,
    };
    entries::set_entry_state(&service, user.id, id, changement)
        .await
        .map_err(to_rest_error)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn read_all_handler(
    State(auth): State<MiryadAuthState>,
    principal: AuthPrincipal,
    Extension(service): Extension<FeedsService>,
    body: Result<Json<ReadAllBody>, JsonRejection>,
) -> Result<Json<Marked>, RestError> {
    let user = resolve_user(&auth.db, &principal.subject, principal.email.as_deref()).await?;
    let body = json_body(body)?;
    let marked = entries::mark_all_read(&service, user.id, body.feed_id, body.up_to)
        .await
        .map_err(to_rest_error)?;
    Ok(Json(Marked { marked }))
}

#[cfg(test)]
mod tests {
    //! Les trois `Scenario` de ./rest.sdd : routeur monté sur SQLite migré, serveur de flux
    //! factice (patron des tests de ../subscriptions.rs), authentification au patron des tests
    //! de ../notifications/rest.rs (Bearer émis par `issue_token`).

    use super::feeds_router;
    use crate::auth::oidc::MockOidcClient;
    use crate::auth::{MiryadAuthState, issue_token};
    use crate::feeds::config::{FeedsLimits, FeedsService};
    use crate::feeds::entity::{entry, feed, state, subscription};
    use crate::feeds::fetch::Resolver;
    use crate::feeds::policy::{FeedsNetPolicy, IpNet};
    use crate::feeds::subscriptions::subscribe;
    use crate::migration::Migrator;
    use crate::users::resolve_user;
    use async_trait::async_trait;
    use axum::Router;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use sea_orm::ConnectOptions;
    use sea_orm::Database;
    use sea_orm::DatabaseConnection;
    use sea_orm::EntityTrait as _;
    use sea_orm::PaginatorTrait as _;
    use sea_orm_migration::MigratorTrait as _;
    use serde_json::json;
    use std::fmt::Write as _;
    use std::net::{IpAddr, Ipv4Addr};
    use std::sync::Arc;
    use std::sync::Mutex;
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio::net::TcpStream;
    use tower::ServiceExt;

    // ── Banc (patron de ../notifications/rest.rs et ../subscriptions.rs) ─────────────

    /// Base SQLite en mémoire migrée, une seule connexion.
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

    /// Le routeur monté sur l'état d'auth.
    fn app(service: FeedsService, db: DatabaseConnection) -> Router {
        feeds_router::<MiryadAuthState>(service).with_state(test_state(db))
    }

    /// Service de test : politique n'autorisant que `127.0.0.1/32`, environnement vide,
    /// résolveur factice sur la boucle locale.
    fn service(db: DatabaseConnection) -> FeedsService {
        let politique = FeedsNetPolicy {
            allowed_cidrs: vec!["127.0.0.1/32".parse::<IpNet>().expect("cidr de test")],
            ..Default::default()
        };
        FeedsService::with_lookup(
            db,
            politique,
            FeedsLimits::default(),
            |_| None,
            Arc::new(BoucleLocal),
        )
        .expect("le service de test se construit")
    }

    /// Résolveur de test : rend toujours la boucle locale, ne touche jamais le DNS.
    struct BoucleLocal;

    #[async_trait]
    impl Resolver for BoucleLocal {
        async fn resolve(&self, _host: &str, _port: u16) -> std::io::Result<Vec<IpAddr>> {
            Ok(vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        }
    }

    /// Fabrique de réponses du serveur factice (patron de ../subscriptions.rs).
    type FacteurReponse = Arc<dyn Fn(&str) -> Option<Vec<u8>> + Send + Sync>;

    /// Serveur HTTP factice : écouteur TCP manuel sur `127.0.0.1:0`, réponse scriptée par
    /// chemin, chaque URI reçue enregistrée — le compteur des `Scenario`.
    async fn servir(ecouteur: TcpListener, requetes: Arc<Mutex<Vec<String>>>, repond: FacteurReponse) {
        loop {
            let Ok((flux, _)) = ecouteur.accept().await else {
                return;
            };
            let requetes = Arc::clone(&requetes);
            let repond = Arc::clone(&repond);
            tokio::spawn(async move {
                let Some((mut flux, uri)) = lire(flux).await else {
                    return;
                };
                requetes.lock().expect("verrou de test").push(uri.clone());
                let chemin = uri.split_once('?').map_or(uri.as_str(), |(chemin, _)| chemin);
                let corps = repond(chemin).unwrap_or_else(|| {
                    b"HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n".to_vec()
                });
                let _ = flux.write_all(&corps).await;
                let _ = flux.flush().await;
            });
        }
    }

    /// Ecouteur factice : un Atom de deux entrées par chemin, URIs enregistrées.
    async fn ecouteur_factice() -> (u16, Arc<Mutex<Vec<String>>>) {
        let ecouteur = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("écouteur TCP libre sur 127.0.0.1");
        let port = ecouteur.local_addr().expect("port de l'écouteur").port();
        let requetes = Arc::new(Mutex::new(Vec::new()));
        let partage = Arc::clone(&requetes);
        let script: FacteurReponse = Arc::new(|chemin| {
            let suffixe = chemin.trim_start_matches('/').trim_end_matches(".xml");
            Some(reponse_atomique(
                atome(&format!("Flux {suffixe}"), suffixe, 2).as_bytes(),
            ))
        });
        tokio::spawn(servir(ecouteur, partage, script));
        (port, requetes)
    }

    /// Ecouteur factice rendant une page HTML — pas un flux.
    async fn ecouteur_html() -> u16 {
        let ecouteur = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("écouteur TCP libre sur 127.0.0.1");
        let port = ecouteur.local_addr().expect("port de l'écouteur").port();
        tokio::spawn(servir(
            ecouteur,
            Arc::new(Mutex::new(Vec::new())),
            Arc::new(|_chemin| Some(reponse_html())),
        ));
        port
    }

    /// Lit l'en-tête d'une requête GET jusqu'à `\r\n\r\n`, rend le flux et l'URI demandée.
    async fn lire(mut flux: TcpStream) -> Option<(TcpStream, String)> {
        let mut tampon: Vec<u8> = Vec::new();
        let mut morceau = [0u8; 512];
        loop {
            if tampon.windows(4).any(|fenetre| fenetre == b"\r\n\r\n") {
                break;
            }
            let Ok(lu) = flux.read(&mut morceau).await else {
                return None;
            };
            if lu == 0 {
                return None;
            }
            tampon.extend_from_slice(morceau.get(..lu)?);
        }
        let tete = tampon.windows(4).position(|fenetre| fenetre == b"\r\n\r\n")?;
        let tete = std::str::from_utf8(tampon.get(..tete)?).ok()?;
        let uri = tete.lines().next()?.split(' ').nth(1)?.to_string();
        Some((flux, uri))
    }

    /// Réponse `200` avec corps Atom.
    fn reponse_atomique(corps: &[u8]) -> Vec<u8> {
        let mut reponse = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/atom+xml\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            corps.len()
        )
        .into_bytes();
        reponse.extend_from_slice(corps);
        reponse
    }

    /// Réponse `200` rendant une page HTML.
    fn reponse_html() -> Vec<u8> {
        let corps = b"<!DOCTYPE html><html><body>page</body></html>";
        let mut reponse = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: text/html\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            corps.len()
        )
        .into_bytes();
        reponse.extend_from_slice(corps);
        reponse
    }

    /// Document Atom de `nombre` entrées, identifiées par `{suffixe}-{index}`.
    fn atome(titre: &str, suffixe: &str, nombre: usize) -> String {
        let mut entrees = String::new();
        for index in 1..=nombre {
            let _ = write!(
                entrees,
                "<entry><title>Entrée {index}</title><id>{suffixe}-{index}</id><link href=\"https://exemple.org/{suffixe}-{index}\"/><updated>2026-11-01T1{}:00:00Z</updated></entry>",
                index % 10,
            );
        }
        format!(
            "<?xml version=\"1.0\" encoding=\"utf-8\"?><feed xmlns=\"http://www.w3.org/2005/Atom\"><title>{titre}</title><updated>2026-11-01T10:00:00Z</updated>{entrees}</feed>"
        )
    }

    // ── Requêtes et relectures ────────────────────────────────────────────────────────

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

    async fn body_text(resp: axum::response::Response) -> String {
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .expect("readable body");
        String::from_utf8_lossy(&bytes).into_owned()
    }

    async fn json_body(resp: axum::response::Response) -> serde_json::Value {
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .expect("readable body");
        serde_json::from_slice(&bytes).expect("valid JSON body")
    }

    /// Requête authentifiée rendant statut + corps JSON.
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

    /// Requête authentifiée rendant statut + corps brut (les rejets REST sont du texte).
    async fn texte_request(
        app: &Router,
        method: &str,
        uri: &str,
        token: &str,
        body: Option<serde_json::Value>,
    ) -> (StatusCode, String) {
        let resp = app
            .clone()
            .oneshot(request(method, uri, token, body))
            .await
            .expect("router does not fail");
        let status = resp.status();
        (status, body_text(resp).await)
    }

    /// Requête authentifiée sans corps attendu (les `204`).
    async fn vide_request(
        app: &Router,
        method: &str,
        uri: &str,
        token: &str,
        body: Option<serde_json::Value>,
    ) -> StatusCode {
        let resp = app
            .clone()
            .oneshot(request(method, uri, token, body))
            .await
            .expect("router does not fail");
        resp.status()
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

    /// Les sept clés de la vue d'abonnement (./subscriptions.sdd `Exposes`).
    fn cles_vue() -> Vec<String> {
        vec![
            "failure_count".to_string(),
            "feed_id".to_string(),
            "last_success_at".to_string(),
            "subscribed_at".to_string(),
            "title".to_string(),
            "unread".to_string(),
            "url".to_string(),
        ]
    }

    async fn compter_flux(db: &DatabaseConnection) -> u64 {
        feed::Entity::find().count(db).await.expect("comptage flux")
    }
    async fn compter_abonnements(db: &DatabaseConnection) -> u64 {
        subscription::Entity::find()
            .count(db)
            .await
            .expect("comptage abonnements")
    }
    async fn compter_entrees(db: &DatabaseConnection) -> u64 {
        entry::Entity::find().count(db).await.expect("comptage entrées")
    }
    async fn compter_etats(db: &DatabaseConnection) -> u64 {
        state::Entity::find().count(db).await.expect("comptage états")
    }

    /// Identifiants des deux entrées du flux, premier = `id` le plus élevé (liste en `id`
    /// décroissant, ./entries.sdd).
    async fn identifiants_des_entrees(db: &DatabaseConnection) -> (i64, i64) {
        let lignes = entry::Entity::find()
            .all(db)
            .await
            .expect("les entrées se lisent");
        assert_eq!(lignes.len(), 2, "deux entrées attendues");
        let premier = lignes.first().expect("deux entrées").id;
        let second = lignes.get(1).expect("deux entrées").id;
        (premier.max(second), premier.min(second))
    }

    // ── Scenario « sans principal, aucune route ne répond » ───────────────────────────

    /// Les sept routes rendent `401` ; aucune écriture dans les quatre tables du module et
    /// aucune requête au serveur factice.
    #[tokio::test]
    async fn sans_principal_aucune_route_ne_repond() {
        let (port, requetes) = ecouteur_factice().await;
        let db = base().await;
        let app = app(service(db.clone()), db.clone());
        let url = format!("http://localhost:{port}/sonde.xml");

        let les_sept_routes: [(&str, &str, Option<serde_json::Value>); 7] = [
            ("GET", "/api/v1/feeds/subscriptions", None),
            ("POST", "/api/v1/feeds/subscriptions", Some(json!({"url": url}))),
            ("DELETE", "/api/v1/feeds/subscriptions/1", None),
            ("GET", "/api/v1/feeds/entries", None),
            ("GET", "/api/v1/feeds/entries/1", None),
            (
                "PUT",
                "/api/v1/feeds/entries/1/state",
                Some(json!({"read": true})),
            ),
            (
                "POST",
                "/api/v1/feeds/entries/read-all",
                Some(json!({"up_to": 1})),
            ),
        ];
        for (method, uri, body) in les_sept_routes {
            let headers: &[(&str, &str)] = if body.is_some() {
                &[("Content-Type", "application/json")]
            } else {
                &[]
            };
            let resp = app
                .clone()
                .oneshot(raw_request(
                    method,
                    uri,
                    headers,
                    &body.map_or_else(Vec::new, |v| v.to_string().into_bytes()),
                ))
                .await
                .expect("router does not fail");
            assert_eq!(resp.status(), StatusCode::UNAUTHORIZED, "{method} {uri}");
            assert_eq!(
                body_text(resp).await,
                "MRD-AUTH-001: not authenticated (no session cookie)",
                "{method} {uri}"
            );
        }

        assert!(
            requetes.lock().expect("verrou de test").is_empty(),
            "aucune requête sortante au serveur factice"
        );
        assert_eq!(compter_flux(&db).await, 0);
        assert_eq!(compter_abonnements(&db).await, 0);
        assert_eq!(compter_entrees(&db).await, 0);
        assert_eq!(compter_etats(&db).await, 0);
    }

    // ── Scenario « de l'abonnement au désabonnement » ─────────────────────────────────

    /// S'abonner (`201`), re-s'abonner (`200` même vue), lister — la page des services.
    async fn phase_abonnement(app: &Router, token: &str, url: &str) -> (i64, serde_json::Value) {
        let (status, vue) = json_request(
            app,
            "POST",
            "/api/v1/feeds/subscriptions",
            token,
            Some(json!({"url": url})),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::CREATED,
            "le premier abonnement est une création"
        );
        assert_eq!(sorted_keys(&vue), cles_vue());
        let feed_id = vue["feed_id"].as_i64().expect("feed_id numérique");
        assert_eq!(vue["url"], url, "la vue rend la forme normalisée");
        assert_eq!(vue["title"], "Flux flux");
        assert_eq!(vue["unread"], 2, "deux entrées non lues");

        let (status, second) = json_request(
            app,
            "POST",
            "/api/v1/feeds/subscriptions",
            token,
            Some(json!({"url": url})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "le second abonnement est retrouvé");
        assert_eq!(second, vue, "la seconde vue est la même");

        let (status, page) = json_request(app, "GET", "/api/v1/feeds/subscriptions", token, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(page["total_items"], 1);
        assert_eq!(page["items"][0]["feed_id"], feed_id);
        assert_eq!(
            sorted_keys(&page["items"][0]),
            cles_vue(),
            "les champs de ./subscriptions.sdd"
        );
        (feed_id, vue)
    }

    /// Liste sans `content`, détail avec `content` — les deux corps de ./entries.sdd.
    async fn phase_lecture(app: &Router, token: &str) -> (i64, i64) {
        let (status, page) = json_request(app, "GET", "/api/v1/feeds/entries", token, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(page["total_items"], 2);
        let items = page["items"].as_array().expect("items array");
        assert_eq!(items.len(), 2);
        for item in items {
            assert!(item.get("content").is_none(), "jamais de content dans une liste");
        }
        let id_haut = items.first().expect("deux entrées")["id"].as_i64().expect("id");
        let id_bas = items.get(1).expect("deux entrées")["id"].as_i64().expect("id");

        let (status, detail) = json_request(
            app,
            "GET",
            &format!("/api/v1/feeds/entries/{id_haut}"),
            token,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(detail.get("content").is_some(), "le détail porte la clé content");
        assert_eq!(detail["id"], id_haut);
        (id_haut, id_bas)
    }

    /// Marquages et filtres : lu+aimé, unread, liked, read-all, unlike.
    async fn phase_marquage(app: &Router, token: &str, id_haut: i64, id_bas: i64) {
        let status = vide_request(
            app,
            "PUT",
            &format!("/api/v1/feeds/entries/{id_haut}/state"),
            token,
            Some(json!({"read": true, "liked": true})),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);

        let (status, page) = json_request(app, "GET", "/api/v1/feeds/entries?unread=true", token, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(page["total_items"], 1, "l'autre entrée reste non lue");
        assert_eq!(page["items"][0]["id"], id_bas);

        let (_, page) = json_request(app, "GET", "/api/v1/feeds/entries?liked=true", token, None).await;
        assert_eq!(page["total_items"], 1, "une seule aimée");
        assert_eq!(page["items"][0]["id"], id_haut);

        let (status, marque) = json_request(
            app,
            "POST",
            "/api/v1/feeds/entries/read-all",
            token,
            Some(json!({"up_to": id_haut})),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(sorted_keys(&marque), vec!["marked".to_string()]);
        assert_eq!(marque["marked"], 1, "seule l'autre entrée restait non lue");

        let status = vide_request(
            app,
            "PUT",
            &format!("/api/v1/feeds/entries/{id_haut}/state"),
            token,
            Some(json!({"liked": false})),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let (status, page) = json_request(app, "GET", "/api/v1/feeds/entries?liked=true", token, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(page["total_items"], 0, "plus aucune aimée");
    }

    /// De bout en bout : `201` puis `200`, les champs des services, les filtres suivent chaque
    /// marquage, le dernier désabonnement emporte le flux (`204`).
    #[tokio::test]
    async fn de_l_abonnement_au_desabonnement() {
        let (port, requetes) = ecouteur_factice().await;
        let db = base().await;
        resolve_user(&db, "ana", None).await.expect("resolve succeeds");
        let token = issue_token(&db, "ana", "bootstrap", None, "test-pepper")
            .await
            .expect("issuing succeeds")
            .token;
        let app = app(service(db.clone()), db.clone());
        let url = format!("http://localhost:{port}/flux.xml");

        let (feed_id, _vue) = phase_abonnement(&app, &token, &url).await;
        assert_eq!(
            requetes.lock().expect("verrou de test").len(),
            1,
            "le re-abonnement ne re-demande rien au serveur"
        );
        let (id_haut, id_bas) = phase_lecture(&app, &token).await;
        phase_marquage(&app, &token, id_haut, id_bas).await;

        let status = vide_request(
            &app,
            "DELETE",
            &format!("/api/v1/feeds/subscriptions/{feed_id}"),
            &token,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        assert_eq!(compter_flux(&db).await, 0, "le flux a disparu");
        assert_eq!(compter_abonnements(&db).await, 0);
        assert_eq!(compter_entrees(&db).await, 0);
        assert_eq!(compter_etats(&db).await, 0);
    }

    // ── Scenario « les erreurs prennent leur statut » ─────────────────────────────────

    /// `ana` : `ftp://a/` → `422` (`001`), page HTML → `422` (`002`), champ inconnu refusé à
    /// `422` sans requête, entrée de `ben` seul → `404`, désabonnement du flux de `ben` →
    /// `404`. L'abonnement de `ben` reste intact.
    #[tokio::test]
    async fn les_erreurs_prennent_leur_statut() {
        let (port, requetes) = ecouteur_factice().await;
        let port_html = ecouteur_html().await;
        let db = base().await;
        resolve_user(&db, "ana", None).await.expect("resolve succeeds");
        let ben = resolve_user(&db, "ben", None).await.expect("resolve succeeds");
        let token = issue_token(&db, "ana", "bootstrap", None, "test-pepper")
            .await
            .expect("issuing succeeds")
            .token;
        let service = service(db.clone());
        let (vue_ben, _) = subscribe(&service, ben.id, &format!("http://localhost:{port}/ben.xml"))
            .await
            .expect("ben s'abonne");
        let (entree_ben, _) = identifiants_des_entrees(&db).await;
        let avant = requetes.lock().expect("verrou de test").len();
        let app = app(service, db.clone());

        let (status, texte) = texte_request(
            &app,
            "POST",
            "/api/v1/feeds/subscriptions",
            &token,
            Some(json!({"url": "ftp://a/"})),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{texte}");
        assert_eq!(
            texte, "MRD-REST-005: invalid input: invalid feed URL",
            "le message porté est le fixe de ./error.rs, sans URL ni code MRD-FEEDS sur le fil"
        );

        let (status, texte) = texte_request(
            &app,
            "POST",
            "/api/v1/feeds/subscriptions",
            &token,
            Some(json!({"url": format!("http://localhost:{port_html}/page.html")})),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{texte}");
        assert_eq!(
            texte, "MRD-REST-005: invalid input: feed unavailable",
            "le message porté est le fixe de ./error.rs, sans adresse ni code MRD-FEEDS sur le fil"
        );

        let (status, texte) = texte_request(
            &app,
            "POST",
            "/api/v1/feeds/subscriptions",
            &token,
            Some(json!({"url": format!("http://localhost:{port}/inconnu.xml"), "evil": 1})),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "le champ inconnu est refusé par RestError::InvalidInput (422) : {texte}"
        );
        assert!(texte.contains("MRD-REST-005"), "{texte}");
        assert_eq!(
            requetes.lock().expect("verrou de test").len(),
            avant,
            "le refus du champ inconnu n'a rien demandé au serveur"
        );

        let (status, texte) = texte_request(
            &app,
            "GET",
            &format!("/api/v1/feeds/entries/{entree_ben}"),
            &token,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{texte}");
        assert!(texte.contains("MRD-REST-001"), "{texte}");

        let (status, texte) = texte_request(
            &app,
            "DELETE",
            &format!("/api/v1/feeds/subscriptions/{}", vue_ben.feed_id),
            &token,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{texte}");
        assert!(texte.contains("MRD-REST-001"), "{texte}");

        assert_eq!(compter_flux(&db).await, 1, "le flux de ben est intact");
        assert_eq!(
            compter_abonnements(&db).await,
            1,
            "l'abonnement de ben est intact"
        );
    }
}
