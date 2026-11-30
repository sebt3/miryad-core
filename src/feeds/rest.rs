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

/// Table vectorisée des entrées, cible de `register_feed_entries` (`./vector.sdd`,
/// `TABLE_ENTREES` de ./search.rs) : son absence dans le service est une erreur de montage.
#[cfg(feature = "embedding")]
const TABLE_ENTREES: &str = "miryad_feeds_entries";

/// Monte `GET /api/v1/feeds/entries/search` (`./rest.sdd`, amendement 2026-11-29 — DSD
/// `embedding` `FR-8`), **à fusionner à côté** de [`feeds_router`] (montage de l'hôte) : le
/// routeur des flux ne change pas et le segment `search` ne masque aucun identifiant d'entrée,
/// entier. Aucune logique : exiger le principal, lire les paramètres par `parse_search_query`,
/// résoudre l'utilisateur sur la base du service, appeler `search_entries` de ./search.rs,
/// traduire l'erreur par `rest_error` de /src/embedding/rest.rs. La route ne contribue ni au
/// document `OpenAPI` ni à l'IR (`Must not` de ./rest.sdd) et ne trace jamais la requête. Le
/// `service` est une `Extension` propre au routeur, jamais un état global.
///
/// # Panics
///
/// Refuse au montage, comme `search_router` de /src/embedding/rest.rs (erreur de programmation) :
/// la table des entrées de flux doit être enregistrée dans le `service`
/// (`register_feed_entries` de ./vector.sdd). Le message cite la table.
#[cfg(feature = "embedding")]
pub fn feeds_search_router<S>(service: crate::embedding::config::EmbeddingService) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
    MiryadAuthState: FromRef<S>,
{
    // Erreur de programmation, jamais une requête : la cible doit être enregistrée au montage.
    assert!(
        service.target(TABLE_ENTREES).is_some(),
        "`feeds` has no embedding target registered for table `{TABLE_ENTREES}` — refusing to mount its search router",
    );
    Router::new().nest(
        "/api/v1/feeds",
        Router::new()
            .route("/entries/search", get(search_entries_handler))
            .layer(Extension(service)),
    )
}

/// La route de recherche : exige un principal (contrat dual-auth de /src/auth/dual.rs), lit les
/// paramètres par `parse_search_query`, résout l'utilisateur de `resolve_user` sur la base du
/// service — jamais un identifiant venu de la requête — puis rend `200` le
/// `SearchResults<EntryItem>` de ./search.rs. Erreurs par `rest_error` de /src/embedding/rest.rs.
/// Aucune trace de la requête.
#[cfg(feature = "embedding")]
async fn search_entries_handler(
    principal: AuthPrincipal,
    Extension(service): Extension<crate::embedding::config::EmbeddingService>,
    Query(params): Query<std::collections::HashMap<String, String>>,
) -> Result<Json<crate::embedding::search::SearchResults<entries::EntryItem>>, RestError> {
    let params = crate::embedding::rest::parse_search_query(&params)?;
    let user = resolve_user(service.db(), &principal.subject, principal.email.as_deref()).await?;
    let rendu = crate::feeds::search::search_entries(&service, user.id, params)
        .await
        .map_err(crate::embedding::rest::rest_error)?;
    Ok(Json(rendu))
}

#[cfg(test)]
mod tests {
    //! Les trois `Scenario` de ./rest.sdd : routeur monté sur SQLite migré, serveur de flux
    //! factice (patron des tests de ../subscriptions.rs), authentification au patron des tests
    //! de ../notifications/rest.rs (Bearer émis par `issue_token`).

    use super::feeds_router;
    #[cfg(feature = "embedding")]
    use super::feeds_search_router;
    use crate::auth::oidc::MockOidcClient;
    use crate::auth::{MiryadAuthState, issue_token};
    #[cfg(feature = "embedding")]
    use crate::embedding::config::EmbeddingService;
    use crate::feeds::config::{FeedsLimits, FeedsService};
    use crate::feeds::entity::{entry, feed, state, subscription};
    use crate::feeds::fetch::Resolver;
    use crate::feeds::policy::{FeedsNetPolicy, IpNet};
    use crate::feeds::subscriptions::subscribe;
    #[cfg(feature = "embedding")]
    use crate::feeds::vector::register_feed_entries;
    use crate::migration::Migrator;
    use crate::users::resolve_user;
    use async_trait::async_trait;
    use axum::Router;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use sea_orm::ConnectOptions;
    use sea_orm::Database;
    use sea_orm::DatabaseConnection;
    #[cfg(feature = "embedding")]
    use sea_orm::DbBackend;
    use sea_orm::EntityTrait as _;
    #[cfg(feature = "embedding")]
    use sea_orm::MockDatabase;
    use sea_orm::PaginatorTrait as _;
    #[cfg(feature = "embedding")]
    use sea_orm::Value;
    use sea_orm_migration::MigratorTrait as _;
    use serde_json::json;
    #[cfg(feature = "embedding")]
    use std::collections::BTreeMap;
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

    // ── Case V7 — surface REST de la recherche (./rest.sdd, amendement 2026-11-29) ─────
    // Trame : ../embedding/rest.rs (case E14) — composant monté à part, paramètres par
    // `parse_search_query`, erreurs par `rest_error`, principal exigé, zéro OpenAPI ni IR.
    // Le `Scenario` « la route cherche dans les seuls flux suivis » est le banc de
    // `mod banc_pg_recherche`.

    /// Base PostgreSQL fictive sans aucune attente : toute requête qui l'atteint est une
    /// erreur, le témoin clonée prouve qu'aucune n'est partie (patron de ../embedding/rest.rs).
    #[cfg(feature = "embedding")]
    fn mock_nu_recherche() -> (DatabaseConnection, DatabaseConnection) {
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let temoin = db.clone();
        (db, temoin)
    }

    /// La ligne `ana` (clé `cle`) rendue au `SELECT` de `resolve_user` sur la base du service.
    #[cfg(feature = "embedding")]
    fn ligne_utilisateur_recherche(cle: i32, sujet: &str) -> BTreeMap<String, Value> {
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

    /// Le `nombre` rendu par la requête de compte « à traiter » du repli.
    #[cfg(feature = "embedding")]
    fn ligne_compte_recherche(nombre: i64) -> BTreeMap<String, Value> {
        let mut ligne = BTreeMap::new();
        ligne.insert("nombre".to_string(), Value::BigInt(Some(nombre)));
        ligne
    }

    /// Service d'embedding portant la cible des entrées, sans fournisseur : la voie vectorielle
    /// est refusée, le repli par mot-clé se dit. `attendus` est la suite des jeux de résultats.
    #[cfg(feature = "embedding")]
    fn service_recherche(attendus: Vec<Vec<BTreeMap<String, Value>>>) -> EmbeddingService {
        register_feed_entries(
            EmbeddingService::new(
                MockDatabase::new(DbBackend::Postgres)
                    .append_query_results(attendus)
                    .into_connection(),
            )
            .expect("la base PostgreSQL fictive se monte"),
        )
        .expect("la cible des entrées de flux s'enregistre")
    }

    /// Routeur de recherche seul monté sur l'état d'auth (la base du service est ailleurs).
    #[cfg(feature = "embedding")]
    fn app_recherche(service: EmbeddingService, db: DatabaseConnection) -> Router {
        feeds_search_router::<MiryadAuthState>(service).with_state(test_state(db))
    }

    /// Requête GET anonyme rendant statut + corps brut.
    #[cfg(feature = "embedding")]
    async fn texte_anon(app: &Router, uri: &str) -> (StatusCode, String) {
        let resp = app
            .clone()
            .oneshot(raw_request("GET", uri, &[], b""))
            .await
            .expect("router does not fail");
        let status = resp.status();
        (status, body_text(resp).await)
    }

    /// Scenario (garde de trame E14) « une cible non enregistrée ne se monte pas » : le
    /// service n'a pas la table des entrées de flux — panic au montage citant la table.
    #[cfg(feature = "embedding")]
    #[test]
    #[should_panic(expected = "miryad_feeds_entries")]
    fn une_cible_non_enregistree_ne_se_monte_pas() {
        let (mock, _temoin) = mock_nu_recherche();
        let service = EmbeddingService::new(mock).expect("la base PostgreSQL fictive se monte");
        let _route = feeds_search_router::<MiryadAuthState>(service);
    }

    /// Scenario (garde de trame, face du `Scenario` « sans principal » sur la huitième
    /// route) : la recherche sans credential rend `401` (`MRD-AUTH-001`) et aucune requête
    /// n'atteint la base du service.
    #[cfg(feature = "embedding")]
    #[tokio::test]
    async fn sans_principal_la_recherche_ne_repond_pas() {
        let (mock, temoin) = mock_nu_recherche();
        let service =
            register_feed_entries(EmbeddingService::new(mock).expect("la base PostgreSQL fictive se monte"))
                .expect("la cible des entrées s'enregistre");
        let db = base().await;
        let app = app_recherche(service, db);
        let (status, texte) = texte_anon(&app, "/api/v1/feeds/entries/search?q=canard").await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{texte}");
        assert!(texte.contains("MRD-AUTH-001"), "{texte}");
        assert!(
            temoin.into_transaction_log().is_empty(),
            "le refus d'authentification precede toute requete vers la base du service"
        );
    }

    /// Scenario (garde de trame E14) « les paramètres illisibles sont des 400 » : `q` absent,
    /// `limit=abc`, `max_distance=x` sont refusés par `parse_search_query` avant toute
    /// requête vers la base du service ; `q=` vide est refusé par `validate` de `search_entries`
    /// (`MRD-EMBEDDING-002` derrière le `400`), la ligne d'utilisateur relue sur la base du
    /// service étant la seule requête que ce dernier cas puisse déclencher.
    #[cfg(feature = "embedding")]
    #[tokio::test]
    async fn les_parametres_illisibles_sont_des_400() {
        let (mock, temoin) = mock_nu_recherche();
        let service =
            register_feed_entries(EmbeddingService::new(mock).expect("la base PostgreSQL fictive se monte"))
                .expect("la cible des entrées s'enregistre");
        let db = base().await;
        resolve_user(&db, "ana", None).await.expect("ana existe");
        let token = issue_token(&db, "ana", "test", None, "test-pepper")
            .await
            .expect("issuing succeeds")
            .token;
        let app = app_recherche(service, db);

        let cas: [(&str, &str); 3] = [
            ("/api/v1/feeds/entries/search", "q"),
            ("/api/v1/feeds/entries/search?q=canard&limit=abc", "limit"),
            (
                "/api/v1/feeds/entries/search?q=canard&max_distance=x",
                "max_distance",
            ),
        ];
        for (uri, parametre) in cas {
            let (status, texte) = texte_request(&app, "GET", uri, &token, None).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{uri} : {texte}");
            assert!(texte.contains("MRD-REST-008"), "{uri} : {texte}");
            assert!(
                texte.contains(parametre),
                "{uri} : le refus doit nommer `{parametre}` : {texte}"
            );
        }
        assert!(
            temoin.into_transaction_log().is_empty(),
            "aucune requete n'atteint la base du service sur un refus de parse_search_query"
        );

        // `q=` vide : passe `parse_search_query`, refused par `validate` avant toute requete
        // de recherche — seule la relecture de l'utilisateur sur la base du service a de quoi
        // partir.
        let service = service_recherche(vec![vec![ligne_utilisateur_recherche(7, "ana")]]);
        let db = base().await;
        let token = issue_token(&db, "ana", "test", None, "test-pepper")
            .await
            .expect("issuing succeeds")
            .token;
        let app = app_recherche(service, db);
        let (status, texte) =
            texte_request(&app, "GET", "/api/v1/feeds/entries/search?q=", &token, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{texte}");
        assert!(texte.contains("MRD-REST-008"), "{texte}");
        assert!(
            texte.contains("query"),
            "le refus nomme la règle fautive de validate : {texte}"
        );
    }

    /// Garde de surface (trame E14) « les paramètres hors liste sont ignorés » : `q` porté,
    /// `limit` et `max_distance` lus, deux paramètres inconnus de plus — la recherche aboutit
    /// (`200`), jamais refusée. Service sans fournisseur : le repli se dit (`degraded` vrai),
    /// les jeux attendus du mock sont vides.
    #[cfg(feature = "embedding")]
    #[tokio::test]
    async fn les_parametres_hors_liste_sont_ignores() {
        let service = service_recherche(vec![
            vec![ligne_utilisateur_recherche(7, "ana")],
            vec![],
            vec![ligne_compte_recherche(0)],
        ]);
        let db = base().await;
        resolve_user(&db, "ana", None).await.expect("ana existe");
        let token = issue_token(&db, "ana", "test", None, "test-pepper")
            .await
            .expect("issuing succeeds")
            .token;
        let app = app_recherche(service, db);

        let (status, rendu) = json_request(
            &app,
            "GET",
            "/api/v1/feeds/entries/search?q=canard&limit=2&max_distance=0.5&zinzin=valeur&id=42",
            &token,
            None,
        )
        .await;
        assert_eq!(
            status,
            StatusCode::OK,
            "les paramètres hors liste sont ignorés, pas refusés : {rendu}"
        );
        assert_eq!(
            sorted_keys(&rendu),
            vec![
                "degraded".to_string(),
                "items".to_string(),
                "not_up_to_date".to_string()
            ],
            "le SearchResults<EntryItem> de ./search.sdd, rien de plus"
        );
        assert_eq!(
            rendu["degraded"], true,
            "service sans fournisseur : le repli se dit"
        );
        assert_eq!(rendu["not_up_to_date"], 0);
        assert_eq!(rendu["items"].as_array().expect("items array").len(), 0);
    }

    /// Garde de surface (trame E14) « le composant de recherche est hors de la liste des
    /// routes » : `feeds_router` seul ne sert pas `GET /entries/search` — le chemin retombe
    /// sur `GET /entries/{id}` dont l'extraction d'identifiant entier refuse « search ».
    /// Fusionné à côté, `feeds_router` ne change pas : `/entries/{id}` d'un entier est toujours
    /// servi par la route d'entrée (`404` sur entrée inexistante, preuve que le segment
    /// `search` ne masque aucun identifiant).
    #[cfg(feature = "embedding")]
    #[tokio::test]
    async fn le_composant_de_recherche_est_hors_de_la_liste_des_routes() {
        let db = base().await;
        resolve_user(&db, "ana", None).await.expect("ana existe");
        let token = issue_token(&db, "ana", "test", None, "test-pepper")
            .await
            .expect("issuing succeeds")
            .token;

        let seul = app(service(db.clone()), db.clone());
        let (status, texte) = texte_request(
            &seul,
            "GET",
            "/api/v1/feeds/entries/search?q=canard",
            &token,
            None,
        )
        .await;
        assert_ne!(
            status,
            StatusCode::OK,
            "feeds_router seul ne sert pas la recherche : {texte}"
        );

        let feeds_service = service(db.clone());
        let service = service_recherche(vec![vec![ligne_utilisateur_recherche(7, "ana")]]);
        let fusionne = feeds_router::<MiryadAuthState>(feeds_service)
            .merge(feeds_search_router::<MiryadAuthState>(service))
            .with_state(test_state(db));
        let (status, texte) =
            texte_request(&fusionne, "GET", "/api/v1/feeds/entries/999999", &token, None).await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "le segment search ne masque aucun identifiant entier : {texte}"
        );
        assert!(texte.contains("MRD-REST-001"), "{texte}");
    }

    /// Banc PostgreSQL + pgvector — Scenario « la route cherche dans les seuls flux suivis » :
    /// deux comptes aux abonnements disjoints, des entrées vectorisées, `feeds_router` et
    /// `feeds_search_router` fusionnés.
    #[cfg(feature = "embedding")]
    mod banc_pg_recherche {
        use super::feeds_router;
        use super::feeds_search_router;
        use super::issue_token;
        use super::json_request;
        use super::resolve_user;
        use super::test_state;
        use super::texte_anon;
        use super::texte_request;
        use crate::auth::MiryadAuthState;
        use crate::embedding::config::EmbeddingService;
        use crate::embedding::reconcile::reconcile;
        use crate::embedding::test_support::ScriptedProvider;
        use crate::embedding::test_support::pg_db;
        use crate::feeds::config::{FeedsLimits, FeedsService};
        use crate::feeds::entity::{entry, feed, subscription};
        use crate::feeds::policy::FeedsNetPolicy;
        use crate::feeds::vector::register_feed_entries;
        use crate::migration::Migrator;
        use axum::http::StatusCode;
        use sea_orm::ActiveModelTrait as _;
        use sea_orm::ActiveValue::NotSet;
        use sea_orm::ActiveValue::Set;
        use sea_orm::DatabaseConnection;
        use sea_orm_migration::MigratorTrait as _;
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
            .expect("le flux de fixture s'insere")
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
            .expect("l'abonnement de fixture s'insere");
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
            .expect("l'entree de fixture s'insere")
            .id
        }

        /// Scenario « la route cherche dans les seuls flux suivis » : `ana` et `ben` aux
        /// abonnements disjoints, l'entrée la plus proche de la requête est chez `ben`. Le
        /// premier compte appelle `/entries/search?q=…` et ne voit que ses entrées, avec leurs
        /// distances ; relit l'une d'elles par `/entries/{id}` (`200`, le segment `search` ne
        /// masque aucun identifiant entier) ; sans `q` → `400` ; sans authentification → `401`.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn la_route_cherche_dans_les_seuls_flux_suivis_banc_pg() {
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
            let a1 = entree(&db, flux_ana, "v7-a1", "Alpha loin").await;
            let a2 = entree(&db, flux_ana, "v7-a2", "Alpha tres loin").await;
            let b1 = entree(&db, flux_ben, "v7-b1", "Beta tres proche").await;

            let script = ScriptedProvider::nouveau("m1", 3)
                .avec_vecteur("recherche", vec![1.0, 0.0, 0.0])
                .avec_vecteur("Alpha loin", vec![1.0, 0.5, 0.0])
                .avec_vecteur("Alpha tres loin", vec![0.0, 1.0, 0.0])
                .avec_vecteur("Beta tres proche", vec![1.0, 0.05, 0.0]);
            let fournisseur = Arc::new(script);
            let service = register_feed_entries(
                EmbeddingService::new(db.clone())
                    .expect("le service d'embedding se monte")
                    .with_provider(fournisseur)
                    .expect("le fournisseur se monte"),
            )
            .expect("les entrees s'enregistrent");
            let rapport = reconcile(&service).await.expect("la vectorisation reussit");
            assert_eq!(rapport.embedded, 3, "les trois entrees vectorisees le sont");

            let feeds_service =
                FeedsService::new(db.clone(), FeedsNetPolicy::default(), FeedsLimits::default())
                    .expect("le service flux se monte sur le banc");
            let token = issue_token(&db, "ana", "test", None, "test-pepper")
                .await
                .expect("issuing succeeds")
                .token;
            let app = feeds_router::<MiryadAuthState>(feeds_service)
                .merge(feeds_search_router::<MiryadAuthState>(service))
                .with_state(test_state(db.clone()));

            let (status, rendu) = json_request(
                &app,
                "GET",
                "/api/v1/feeds/entries/search?q=recherche",
                &token,
                None,
            )
            .await;
            assert_eq!(status, StatusCode::OK, "la recherche aboutit : {rendu}");
            assert_eq!(rendu["degraded"], false, "voie vectorielle : pas de repli");
            let items = rendu["items"].as_array().expect("items array");
            let identifiants: Vec<i64> = items
                .iter()
                .map(|hit| hit["item"]["id"].as_i64().expect("id d'entrée"))
                .collect();
            assert_eq!(
                identifiants,
                vec![a1, a2],
                "ses seules entrées par distance croissante ; la plus proche d'autrui ({b1}) jamais"
            );
            for hit in items {
                assert!(
                    hit["distance"].is_number(),
                    "la voie vectorielle rend la distance : {rendu}"
                );
            }

            let (status, ligne) =
                json_request(&app, "GET", &format!("/api/v1/feeds/entries/{a1}"), &token, None).await;
            assert_eq!(
                status,
                StatusCode::OK,
                "le segment search ne masque aucun identifiant : {ligne}"
            );
            assert_eq!(ligne["id"], a1);

            let (status, texte) =
                texte_request(&app, "GET", "/api/v1/feeds/entries/search", &token, None).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{texte}");
            assert!(texte.contains("MRD-REST-008"), "{texte}");

            let (status, texte) = texte_anon(&app, "/api/v1/feeds/entries/search?q=recherche").await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{texte}");
            assert!(texte.contains("MRD-AUTH-001"), "{texte}");
        }
    }
}
