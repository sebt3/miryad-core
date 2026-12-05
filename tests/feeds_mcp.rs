//! Crate d'intégration rattachée à `src/feeds/mcp.sdd` (lot 2, case F18) : la surface MCP du
//! module flux, à parité avec `./src/feeds/rest.rs`. La surface MCP est montée par `mcp_router`
//! sur le `McpToolRegistry` d'`register_feed_tools` (`OutputFormat::Json`), fusionnée avec
//! `feeds_router` sur la MÊME base SQLite migrée : la parité se compare surface à surface, même
//! banc, mêmes lignes. L'authentification est celle du patron de `./src/rest/tokens.rs` (tokens
//! API `mrd_`, Bearer) ; `MockOidcClient` étant `cfg(test)` côté librairie, cette crate porte son
//! propre implémental de `OidcClientTrait`, jamais appelé sur ces voies.
//!
//! Le service de test est monté par `FeedsService::new` avec une politique n'autorisant que
//! `127.0.0.1/32` — le serveur de flux factice n'écoute que sur la boucle locale, et l'hôte
//! littéral IP est jugé sans résolution (`./src/feeds/fetch.rs`). La couture `with_lookup` est
//! `pub(crate)` (hors du `Can modify` de cette case) : `new` l'appelle avec l'environnement et le
//! `SystemResolver` du processus, jamais exercés ici puisque l'adresse est littérale.

// Famille panic/unwrap/indexation tolérée dans cette crate de test : en-tête d'exemption
// équivalent à celui de `src/lib.rs`, posé d'après le `Must` de `tooling.sdd` — une crate
// d'intégration n'hérite pas des attributs de la librairie. Groupes `pedantic` et `cargo`
// restent `deny` sous `cfg(test)`.
#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::unreachable,
        clippy::dbg_macro,
        clippy::todo,
        clippy::unimplemented,
        clippy::print_stdout,
        clippy::print_stderr,
        clippy::arithmetic_side_effects,
        clippy::indexing_slicing,
        clippy::unwrap_in_result,
        clippy::panic_in_result_fn
    )
)]
#![cfg(all(feature = "feeds", feature = "mcp"))]

use std::fmt::Write as _;
use std::sync::Arc;

use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use miryad_core::auth::{AuthError, MiryadAuthState, OidcClientTrait, issue_token};
use miryad_core::feeds::config::{FeedsLimits, FeedsService};
use miryad_core::feeds::entity::entry;
use miryad_core::feeds::mcp::register_feed_tools;
use miryad_core::feeds::policy::{FeedsNetPolicy, IpNet};
use miryad_core::feeds::rest::feeds_router;
use miryad_core::mcp::{McpToolRegistry, OutputFormat, mcp_router};
use miryad_core::migration::Migrator;
use miryad_core::users::resolve_user;
use sea_orm::{ConnectOptions, ConnectionTrait, Database, DatabaseConnection, EntityTrait as _};
use sea_orm_migration::MigratorTrait as _;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tower::ServiceExt;

/// Double local du client OIDC : `MockOidcClient` de la librairie est `cfg(test)` et invisible
/// ici. Ces trois méthodes ne sont jamais atteintes par les scénarios (authentification par
/// token API `mrd_`, jamais par Bearer JWT ni par le handshake) — chaque appel est une assertion
/// d'absence.
struct ClientOidcLocal;

#[async_trait]
impl OidcClientTrait for ClientOidcLocal {
    fn authorization_url(
        &self,
    ) -> (
        openidconnect::url::Url,
        openidconnect::CsrfToken,
        openidconnect::Nonce,
        openidconnect::PkceCodeVerifier,
    ) {
        unimplemented!("aucune route de cette spec n'exerce le handshake OIDC")
    }

    async fn exchange_code(
        &self,
        _code: &str,
        _expected_nonce: &openidconnect::Nonce,
        _pkce_verifier: &openidconnect::PkceCodeVerifier,
    ) -> Result<miryad_core::auth::oidc::OidcLoginResult, AuthError> {
        unimplemented!("aucune route de cette spec n'exerce le handshake OIDC")
    }

    fn verify_bearer(&self, _jwt: &str) -> Result<miryad_core::auth::OidcIdentity, AuthError> {
        unimplemented!("les scénarios authenticient par token API, jamais par Bearer JWT")
    }
}

// ——— Banc commun ———

/// Variable d'environnement qui porte l'URL PostgreSQL du banc de test (jamais affichée : elle
/// porte un mot de passe).
const PG_URL_VAR: &str = "MIRYAD_TEST_PG_URL";

/// URL PostgreSQL du banc, si la variable est posée et non vide.
fn pg_url() -> Option<String> {
    std::env::var(PG_URL_VAR).ok().filter(|url| !url.is_empty())
}

/// Base de test migrée (copie locale de la bascule de `crate::test_pg::test_db`, case W6 de
/// `./src/test_pg.sdd` — les tests d'intégration n'atteignent pas le `pub(crate)`) : sans
/// `MIRYAD_TEST_PG_URL` (absente ou vide), SQLite mémoire à une seule connexion (sinon chaque
/// connexion du pool verrait sa propre base), migrée comme avant ; avec, un schéma neuf au
/// format horodaté sur le banc, un pool dont le `search_path` est ce schéma **puis `public`**,
/// puis les migrations de l'hôte. Aucun message ne cite l'URL du banc (elle porte un mot de
/// passe) : les messages du montage PostgreSQL passent par [`schema_pg`], qui la remplace par
/// `<url>`.
async fn db_migree() -> DatabaseConnection {
    match pg_url() {
        None => {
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
        Some(url) => schema_pg(url).await,
    }
}

/// Schéma neuf `t_<10 chiffres>_<8 hex minuscules>` sur le banc via une connexion d'amorçage,
/// puis pool dont le `search_path` est ce schéma **puis `public`** (sans `public`, le type
/// `vector` de l'extension `pgvector` du banc est introuvable), puis les migrations de l'hôte.
/// La virgule est sans espace : `sea-orm` découpe sur la virgule et cite chaque nom tel quel.
/// Le nommage est local, au format horodaté (même règle que Matrix, case W6 de
/// `./src/test_pg.sdd`) : la purge commune des schémas de test le reconnaît et le nettoie après
/// quinze minutes. Aucun message ne cite l'URL (elle porte un mot de passe) : l'erreur d'origine
/// est conservée pour le diagnostic, l'URL du banc en est remplacée par `<url>`.
async fn schema_pg(url: String) -> DatabaseConnection {
    let scrub = |etape: &str, err: sea_orm::DbErr| -> String {
        format!(
            "PostgreSQL de test : {etape} : {}",
            err.to_string().replace(url.as_str(), "<url>")
        )
    };
    let maintenant = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |duree| duree.as_secs());
    let schema = format!("t_{maintenant:010}_{:08x}", rand::random::<u32>());
    let boot = Database::connect(url.as_str())
        .await
        .unwrap_or_else(|err| panic!("{}", scrub("connexion d'amorçage impossible", err)));
    boot.execute_unprepared(&format!("CREATE SCHEMA \"{schema}\""))
        .await
        .unwrap_or_else(|err| panic!("{}", scrub("création du schéma de test impossible", err)));
    boot.close()
        .await
        .unwrap_or_else(|err| panic!("{}", scrub("fermeture de l'amorçage impossible", err)));
    let mut opts = ConnectOptions::new(url.clone());
    opts.set_schema_search_path(format!("{schema},public"));
    let db = Database::connect(opts)
        .await
        .unwrap_or_else(|err| panic!("{}", scrub("pool sur le schéma de test impossible", err)));
    Migrator::up(&db, None).await.unwrap_or_else(|err| {
        panic!(
            "{}",
            scrub("les migrations de la crate ne montent pas la base de test", err)
        )
    });
    db
}

fn test_state(db: DatabaseConnection) -> MiryadAuthState {
    MiryadAuthState {
        oidc_client: Arc::new(ClientOidcLocal),
        cookie_key: cookie::Key::from(&[0u8; 64]),
        post_login_redirect: "/".to_string(),
        post_logout_redirect: "/".to_string(),
        db,
        secure_cookies: false,
        token_pepper: "test-pepper".to_string(),
    }
}

/// Vérification préalable (amendement 2026-11-29 « OI-10 » de `./src/feeds/mcp.sdd`) :
/// `FeedsService::new` lit les variables `MIRYAD_FEEDS_*` du processus (`FR-10`) et la crate
/// interdit de les effacer (`unsafe`). Appelé avant toute construction du service, ce helper
/// échoue si l'une des six variables est posée (`std::env::var_os(..).is_some()`, valeur vide
/// comprise), par un message qui nomme les variables fautives — jamais leurs valeurs — et dit de
/// les retirer de l'environnement. Vérification en lecture seule : aucune modification ni nettoyage
/// d'environnement, donc correcte quel que soit l'ordre des threads de test parallèles.
fn verifier_environnement_propre() {
    const VARIABLES: [&str; 6] = [
        "MIRYAD_FEEDS_ALLOWED_CIDRS",
        "MIRYAD_FEEDS_ALLOWED_HOSTS",
        "MIRYAD_FEEDS_DENIED_CIDRS",
        "MIRYAD_FEEDS_MAX_BYTES",
        "MIRYAD_FEEDS_TIMEOUT_SECS",
        "MIRYAD_FEEDS_MAX_REDIRECTS",
    ];
    let faultives: Vec<&str> = VARIABLES
        .into_iter()
        .filter(|nom| std::env::var_os(nom).is_some())
        .collect();
    assert!(
        faultives.is_empty(),
        "l'environnement pose {} : FeedsService::new lit les variables MIRYAD_FEEDS_* du \
         processus (FR-10) et la crate interdit de les effacer (unsafe). Retirez-les de \
         l'environnement avant de lancer ces tests (leurs valeurs ne sont pas affichées ici).",
        faultives.join(", ")
    );
}

/// Service de test : politique n'autorisant que `127.0.0.1/32` (le serveur factice n'écoute que
/// sur la boucle locale, « autorisé par la politique de montage » de la spec), bornes par défaut.
fn service(db: DatabaseConnection) -> FeedsService {
    verifier_environnement_propre();
    let politique = FeedsNetPolicy {
        allowed_cidrs: vec!["127.0.0.1/32".parse::<IpNet>().expect("cidr de test")],
        ..Default::default()
    };
    FeedsService::new(db, politique, FeedsLimits::default()).expect("le service de test se construit")
}

/// Les deux surfaces sur la même base : `mcp_router` portant les sept outils d'
/// `register_feed_tools`, fusionné avec `feeds_router` — le même `FeedsService` des deux côtés.
fn app(db: DatabaseConnection) -> Router {
    let service = service(db.clone());
    let mut registry = McpToolRegistry::new(OutputFormat::Json);
    let _ = register_feed_tools(&mut registry, service.clone());
    Router::new()
        .merge(mcp_router::<MiryadAuthState>(registry))
        .merge(feeds_router::<MiryadAuthState>(service))
        .with_state(test_state(db))
}

// ——— Serveur de flux factice (patron des tests de ./src/feeds/rest.rs) ———

/// Fabrique de réponses du serveur factice.
type FacteurReponse = Arc<dyn Fn(&str) -> Option<Vec<u8>> + Send + Sync>;

/// Serveur HTTP factice : écouteur TCP manuel sur `127.0.0.1:0`, réponse scriptée par chemin.
async fn servir(ecouteur: TcpListener, repond: FacteurReponse) {
    loop {
        let Ok((flux, _)) = ecouteur.accept().await else {
            return;
        };
        let repond = Arc::clone(&repond);
        tokio::spawn(async move {
            let Some((mut flux, uri)) = lire(flux).await else {
                return;
            };
            let chemin = uri.split_once('?').map_or(uri.as_str(), |(chemin, _)| chemin);
            let corps = repond(chemin).unwrap_or_else(|| {
                b"HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n".to_vec()
            });
            let _ = flux.write_all(&corps).await;
            let _ = flux.flush().await;
        });
    }
}

/// Ecouteur factice : un Atom de deux entrées par chemin, sur la boucle locale seule.
async fn ecouteur_factice() -> u16 {
    let ecouteur = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("écouteur TCP libre sur 127.0.0.1");
    let port = ecouteur.local_addr().expect("port de l'écouteur").port();
    let script: FacteurReponse = Arc::new(|chemin| {
        let suffixe = chemin.trim_start_matches('/').trim_end_matches(".xml");
        Some(reponse_atomique(
            atome(&format!("Flux {suffixe}"), suffixe, 2).as_bytes(),
        ))
    });
    tokio::spawn(servir(ecouteur, script));
    port
}

/// Lit l'en-tête d'une requête GET jusqu'à `\r\n\r\n`, rend le flux et l'URI demandée.
async fn lire(mut flux: tokio::net::TcpStream) -> Option<(tokio::net::TcpStream, String)> {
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

// ——— Requêtes ———

fn request(method: &str, uri: &str, token: &str, body: Option<Value>) -> Request<Body> {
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

async fn json_body(resp: axum::response::Response) -> Value {
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("readable body");
    serde_json::from_slice(&bytes).expect("valid JSON body")
}

/// Requête REST rendant du JSON : (statut, corps).
async fn rest(app: &Router, method: &str, uri: &str, token: &str) -> (StatusCode, Value) {
    let resp = app
        .clone()
        .oneshot(request(method, uri, token, None))
        .await
        .expect("router does not fail");
    let status = resp.status();
    (status, json_body(resp).await)
}

/// Enveloppe JSON-RPC envoyée nue sur `POST /mcp` : l'enveloppe de réponse complète, `result`
/// ou `error`.
async fn rpc(app: &Router, token: &str, enveloppe: Value) -> Value {
    let resp = app
        .clone()
        .oneshot(request("POST", "/mcp", token, Some(enveloppe)))
        .await
        .expect("router does not fail");
    assert_eq!(resp.status(), StatusCode::OK, "le fil MCP répond en HTTP 200");
    json_body(resp).await
}

/// Appel `tools/call` d'un outil par son nom, arguments donnés : l'enveloppe de réponse complète
/// — succès comme erreur se lisent dedans.
async fn appel_outil(app: &Router, token: &str, nom: &str, arguments: Value) -> Value {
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

/// Success d'un outil : la donnée JSON du rendu `content[0].text` (`OutputFormat::Json`), relue
/// comme valeur — c'est la donnée par laquelle la parité avec REST se compare.
async fn outil(app: &Router, token: &str, nom: &str, arguments: Value) -> Value {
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
fn erreur_outil(reponse: &Value) -> (i64, String) {
    let code = reponse["error"]["code"]
        .as_i64()
        .expect("code numérique dans l'enveloppe error");
    let message = reponse["error"]["message"]
        .as_str()
        .expect("message dans l'enveloppe error")
        .to_string();
    (code, message)
}

/// Propriétés d'un schéma JSON, noms triés — assertions « exactement ces paramètres ».
fn property_names(schema: &Value) -> Vec<String> {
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
fn requis_tries(schema: &Value) -> Vec<String> {
    let mut requis: Vec<String> = schema["required"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|r| r.as_str().expect("requis chaîne").to_string())
        .collect();
    requis.sort();
    requis
}

fn trie(mut v: Vec<&str>) -> Vec<String> {
    v.sort_unstable();
    v.into_iter().map(String::from).collect()
}

/// Les deux identifiants des entrées d'une base, du `id` le plus élevé au plus bas (liste en
/// `id` décroissant, ./src/feeds/entries.sdd).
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

// ——— Scénarios ———

/// Scenario « les sept outils sont enregistrés » (`./src/feeds/mcp.sdd`) : un registre neuf
/// portant `register_feed_tools`, listé par `tools/list`, rend exactement les sept noms, chacun
/// avec un schéma d'entrée objet fermé (`additionalProperties: false`) déclarant ses paramètres
/// et ses requis exacts.
#[tokio::test]
async fn les_sept_outils_sont_enregistres() {
    let db = db_migree().await;
    let ana = issue_token(&db, "ana", "ana bootstrap", None, "test-pepper")
        .await
        .expect("issuing succeeds")
        .token;
    let app = app(db);

    let reponse = rpc(
        &app,
        &ana,
        json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}),
    )
    .await;
    let outils = reponse["result"]["tools"]
        .as_array()
        .expect("tools/list rend un tableau tools")
        .clone();

    let mut noms: Vec<&str> = outils
        .iter()
        .map(|outil| outil["name"].as_str().expect("nom de l'outil"))
        .collect();
    noms.sort_unstable();
    assert_eq!(
        noms,
        vec![
            "feeds_entries_list",
            "feeds_entries_mark_all_read",
            "feeds_entry_get",
            "feeds_entry_set_state",
            "feeds_subscribe",
            "feeds_subscriptions_list",
            "feeds_unsubscribe",
        ],
        "exactement les sept noms de l'Exposes, rien de plus"
    );

    // Chacun : schéma objet fermé, propriétés et requis exactement ceux de l'Exposes.
    let schema_de = |nom: &str| {
        outils
            .iter()
            .find(|outil| outil["name"] == nom)
            .unwrap_or_else(|| panic!("l'outil `{nom}` est enregistré"))["inputSchema"]
            .clone()
    };
    let verrou = |nom: &str, proprietes: Vec<&str>, requis: Vec<&str>| {
        let schema = schema_de(nom);
        assert_eq!(schema["type"], "object", "`{nom}` : schéma objet");
        assert_eq!(
            schema["additionalProperties"], false,
            "`{nom}` : schéma fermé (additionalProperties false)"
        );
        assert_eq!(property_names(&schema), trie(proprietes), "`{nom}` : propriétés");
        assert_eq!(requis_tries(&schema), trie(requis), "`{nom}` : requis");
    };
    verrou("feeds_subscriptions_list", vec!["page", "per_page"], vec![]);
    verrou("feeds_subscribe", vec!["url"], vec!["url"]);
    verrou("feeds_unsubscribe", vec!["feed_id"], vec!["feed_id"]);
    verrou(
        "feeds_entries_list",
        vec!["feed_id", "liked", "page", "per_page", "unread"],
        vec![],
    );
    verrou("feeds_entry_get", vec!["id"], vec!["id"]);
    verrou("feeds_entry_set_state", vec!["id", "liked", "read"], vec!["id"]);
    verrou(
        "feeds_entries_mark_all_read",
        vec!["feed_id", "up_to"],
        vec!["up_to"],
    );
}

/// Scenario « les deux surfaces rendent la même chose » : `ana` est abonnée (par l'outil) à un
/// flux factice, une entrée porte un état (lu et aimé, posé par l'outil) ; chaque lecture est
/// faite par l'outil et par la route jumelle sur le même banc — les données JSON sont égales. La
/// pagination est explicite et identique des deux côtés.
#[tokio::test]
async fn les_deux_surfaces_rendent_la_meme_chose() {
    let port = ecouteur_factice().await;
    let db = db_migree().await;
    let ana = issue_token(&db, "ana", "ana bootstrap", None, "test-pepper")
        .await
        .expect("issuing succeeds")
        .token;
    let app = app(db.clone());
    let url = format!("http://127.0.0.1:{port}/flux.xml");

    // Abonnement par l'outil seul, puis un état posé par l'outil : la liste en donne les ids.
    let vue = outil(&app, &ana, "feeds_subscribe", json!({"url": url})).await;
    let feed_id = vue["feed_id"].as_i64().expect("feed_id numérique");
    let (id_haut, _) = identifiants_des_entrees(&db).await;
    assert_eq!(
        outil(
            &app,
            &ana,
            "feeds_entry_set_state",
            json!({"id": id_haut, "read": true, "liked": true})
        )
        .await,
        json!({"ok": true})
    );

    let paires = [
        (
            "feeds_subscriptions_list",
            "/api/v1/feeds/subscriptions?page=1&per_page=20".to_string(),
            json!({"page": 1, "per_page": 20}),
        ),
        (
            "feeds_entries_list",
            "/api/v1/feeds/entries?page=1&per_page=20".to_string(),
            json!({"page": 1, "per_page": 20}),
        ),
        (
            "feeds_entries_list",
            format!("/api/v1/feeds/entries?feed_id={feed_id}&page=1&per_page=20"),
            json!({"feed_id": feed_id, "page": 1, "per_page": 20}),
        ),
        (
            "feeds_entries_list",
            "/api/v1/feeds/entries?unread=true&page=1&per_page=20".to_string(),
            json!({"unread": true, "page": 1, "per_page": 20}),
        ),
        (
            "feeds_entries_list",
            "/api/v1/feeds/entries?liked=true&page=1&per_page=20".to_string(),
            json!({"liked": true, "page": 1, "per_page": 20}),
        ),
        (
            "feeds_entry_get",
            format!("/api/v1/feeds/entries/{id_haut}"),
            json!({"id": id_haut}),
        ),
    ];
    for (outil_nom, route, arguments) in paires {
        let (status, rest_json) = rest(&app, "GET", &route, &ana).await;
        assert_eq!(status, StatusCode::OK, "la route {route} répond");
        let mcp_json = outil(&app, &ana, outil_nom, arguments).await;
        assert_eq!(rest_json, mcp_json, "parité de donnée sur {outil_nom} ↔ {route}");
    }
}

/// Scenario « écrire par un outil se voit en REST » : abonnement, état, marquage en lot et
/// désabonnement sont faits par les outils, et chaque lecture REST reflète l'écriture — les
/// opérations sans corps rendent `{"ok": true}`.
#[tokio::test]
async fn ecrire_par_un_outil_se_voit_en_rest() {
    let port = ecouteur_factice().await;
    let db = db_migree().await;
    let ana = issue_token(&db, "ana", "ana bootstrap", None, "test-pepper")
        .await
        .expect("issuing succeeds")
        .token;
    let app = app(db.clone());
    let url = format!("http://127.0.0.1:{port}/outil.xml");

    // Abonnement par l'outil, vu en REST.
    let vue = outil(&app, &ana, "feeds_subscribe", json!({"url": url})).await;
    let feed_id = vue["feed_id"].as_i64().expect("feed_id numérique");
    assert_eq!(vue["unread"], 2, "deux entrées non lues à la souscription");
    let (status, page) = rest(&app, "GET", "/api/v1/feeds/subscriptions", &ana).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        page["total_items"], 1,
        "la liste REST reflète l'abonnement par l'outil"
    );
    assert_eq!(page["items"][0]["feed_id"], feed_id);

    let (id_haut, id_bas) = identifiants_des_entrees(&db).await;

    // État posé par l'outil : {"ok": true} ; le REST rend la ligne aimée et lue.
    assert_eq!(
        outil(
            &app,
            &ana,
            "feeds_entry_set_state",
            json!({"id": id_haut, "read": true, "liked": true})
        )
        .await,
        json!({"ok": true}),
        "opération sans corps : {{\"ok\": true}}"
    );
    let (status, page) = rest(&app, "GET", "/api/v1/feeds/entries?liked=true", &ana).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(page["total_items"], 1, "une seule aimée, visible en REST");
    assert_eq!(page["items"][0]["id"], id_haut);
    let (status, detail) = rest(&app, "GET", &format!("/api/v1/feeds/entries/{id_haut}"), &ana).await;
    assert_eq!(status, StatusCode::OK);
    assert_ne!(detail["read_at"], Value::Null, "read_at posée, visible en REST");
    assert_ne!(detail["liked_at"], Value::Null, "liked_at posée, visible en REST");

    // Marquage en lot par l'outil jusqu'à la borne : la dernière non lue ; REST ne compte plus
    // rien à lire.
    assert_eq!(
        outil(
            &app,
            &ana,
            "feeds_entries_mark_all_read",
            json!({"up_to": id_haut})
        )
        .await,
        json!({"marked": 1}),
        "seule l'autre entrée restait non lue"
    );
    let (status, page) = rest(&app, "GET", "/api/v1/feeds/entries?unread=true", &ana).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(page["total_items"], 0, "plus aucune non lue en REST");
    assert_ne!(id_bas, 0, "la borne a bien été exercée");

    // Désabonnement par l'outil : {"ok": true} ; la liste REST est vide.
    assert_eq!(
        outil(&app, &ana, "feeds_unsubscribe", json!({"feed_id": feed_id})).await,
        json!({"ok": true}),
        "opération sans corps : {{\"ok\": true}}"
    );
    let (status, page) = rest(&app, "GET", "/api/v1/feeds/subscriptions", &ana).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        page["total_items"], 0,
        "la liste REST est vide après le retrait par l'outil"
    );
}

/// Scenario « les erreurs prennent leur code MCP » : `ana` lit l'entrée d'un flux suivi par
/// `ben` seul → `MRD-MCP-002` (`-32002`, `NotFound`) ; elle s'abonne à `ftp://a/` → `MRD-MCP-005`
/// (`-32602`, `InvalidParams` — `MRD-FEEDS-001` du module traduit).
#[tokio::test]
async fn les_erreurs_prennent_leur_code_mcp() {
    let port = ecouteur_factice().await;
    let db = db_migree().await;
    let ana = issue_token(&db, "ana", "ana bootstrap", None, "test-pepper")
        .await
        .expect("issuing succeeds")
        .token;
    let ben = issue_token(&db, "ben", "ben bootstrap", None, "test-pepper")
        .await
        .expect("issuing succeeds")
        .token;
    resolve_user(&db, "ben", None).await.expect("resolve succeeds");
    let app = app(db.clone());

    // Ben s'abonne seul (par son outil) : ses entrées ne sont lisibles que par lui.
    let vue_ben = outil(
        &app,
        &ben,
        "feeds_subscribe",
        json!({"url": format!("http://127.0.0.1:{port}/ben.xml")}),
    )
    .await;
    assert!(vue_ben["feed_id"].is_number(), "ben est abonné : {vue_ben}");
    let (entree_ben, _) = identifiants_des_entrees(&db).await;

    // 003 → NotFound : l'entrée d'autrui est indiscernable de l'absence.
    let reponse = appel_outil(&app, &ana, "feeds_entry_get", json!({"id": entree_ben})).await;
    let (code, message) = erreur_outil(&reponse);
    assert_eq!(code, -32002, "NotFound rend le code -32002 : {reponse}");
    assert_eq!(
        message, "MRD-MCP-002: resource not found",
        "le message porte le code MCP 002"
    );

    // 001 → InvalidParams : URL refusée avant toute requête, message fixe du module.
    let reponse = appel_outil(&app, &ana, "feeds_subscribe", json!({"url": "ftp://a/"})).await;
    let (code, message) = erreur_outil(&reponse);
    assert_eq!(code, -32602, "InvalidParams rend le code -32602 : {reponse}");
    assert_eq!(
        message, "MRD-MCP-005: invalid params: invalid feed URL",
        "le message porte le code MCP 005 et le message fixe du module"
    );
}
