//! Crate d'intégration rattachée à `src/notifications/mcp.sdd` (lot 2, case N12) : la surface
//! MCP du module, à parité avec `./src/notifications/rest.rs`. Comme `tests/notifications_rest.rs`,
//! ce binaire est un processus dédié : la cellule `OnceLock` de `./src/events/config.rs` n'admet
//! qu'un seul poseur, et les `Scenario` « les deux surfaces rendent la même chose » et « écrire
//! par un outil se voit en REST » exigent la configuration posée (le catalogue des types
//! notifiables est lu par `notifications_kinds` et `notifications_mute_add`). Un seul
//! `#[test]`, seul poseur, déroule en séquence une fonction nommée d'après chaque `Scenario`.
//!
//! La surface MCP est montée par `mcp_router` sur le `McpToolRegistry` d'`register_notification_tools`
//! (`OutputFormat::Json`), fusionné avec `notifications_router` sur la même base SQLite migrée :
//! la parité se compare surface à surface, même banc, mêmes lignes. L'authentification est celle
//! du patron de `./src/rest/tokens.rs` (tokens API `mrd_`, Bearer) ; `MockOidcClient` étant
//! `cfg(test)` côté librairie, cette crate porte son propre implémental de `OidcClientTrait`,
//! jamais appelé sur ces voies.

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
#![cfg(all(feature = "notifications", feature = "mcp"))]

use std::sync::Arc;

use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use miryad_core::auth::{AuthError, MiryadAuthState, OidcClientTrait, issue_token};
use miryad_core::events::audience::Audience;
use miryad_core::events::config::{EventKinds, EventLimits, EventsConfig, configure};
use miryad_core::events::entity::Model as Event;
use miryad_core::mcp::{McpToolRegistry, OutputFormat, mcp_router};
use miryad_core::migration::Migrator;
use miryad_core::notifications::entity;
use miryad_core::notifications::mcp::register_notification_tools;
use miryad_core::notifications::mute;
use miryad_core::notifications::rest::notifications_router;
use miryad_core::users::resolve_user;
use sea_orm::ActiveModelTrait as _;
use sea_orm::ActiveValue::{NotSet, Set};
use sea_orm::{ConnectOptions, ConnectionTrait, Database, DatabaseConnection, EntityTrait as _};
use sea_orm_migration::MigratorTrait as _;
use serde_json::{Value, json};
use tower::ServiceExt;

/// Règle d'audience factice : le catalogue (`list_kinds` de `./src/notifications/preferences.rs`)
/// ne retient que les types QUI ONT une règle — seul l'arc compte ici, `members` n'est jamais
/// consulté par les surfaces de ces scénarios.
struct AudienceFactice;

#[async_trait]
impl Audience for AudienceFactice {
    async fn members(&self, _db: &DatabaseConnection, _event: &Event) -> Result<Vec<i32>, sea_orm::DbErr> {
        Ok(Vec::new())
    }
}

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

/// La configuration posée par l'unique poseur du processus : le type `test.notifiable` déclaré
/// AVEC règle d'audience (donc notifiable au catalogue).
fn config_notifiable() -> EventsConfig {
    let mut kinds = EventKinds::default();
    kinds
        .register_with_audience(
            "test.notifiable",
            "Type notifiable de test.",
            Arc::new(AudienceFactice) as Arc<dyn Audience>,
        )
        .expect("le type de test est dans la grammaire de ./src/events/model.sdd");
    EventsConfig::new(kinds).with_limits(EventLimits {
        max_payload_bytes: 4_096,
        batch_size: 10,
        retention_secs: 60,
        tick_secs: 1,
        max_attempts: 48,
        retry_base_secs: 5,
        retry_max_secs: 3_600,
    })
}

/// L'unique `#[test]` du processus : pose la cellule d'`events` (seul poseur), puis déroule en
/// séquence les quatre `Scenario` de `./src/notifications/mcp.sdd`.
#[tokio::test]
async fn scenarios_avec_configuration_posee() {
    configure(config_notifiable()).expect("première pose du processus : ne peut pas échouer");
    les_dix_outils_sont_enregistres().await;
    les_deux_surfaces_rendent_la_meme_chose().await;
    ecrire_par_un_outil_se_voit_en_rest().await;
    les_erreurs_prennent_leur_code_mcp().await;
}

// ——— Banc commun (patron ./src/rest/tokens.rs, comme tests/notifications_rest.rs) ———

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

/// Les deux surfaces sur la même base : `mcp_router` portant les dix outils d'
/// `register_notification_tools`, fusionné avec `notifications_router`.
fn app(state: MiryadAuthState) -> Router {
    let mut registry = McpToolRegistry::new(OutputFormat::Json);
    let _ = register_notification_tools(&mut registry);
    Router::new()
        .merge(mcp_router::<MiryadAuthState>(registry))
        .merge(notifications_router::<MiryadAuthState>())
        .with_state(state)
}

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

/// Requête REST avec corps JSON (POST) : (statut, corps).
async fn rest_avec_corps(
    app: &Router,
    method: &str,
    uri: &str,
    token: &str,
    body: Value,
) -> (StatusCode, Value) {
    let resp = app
        .clone()
        .oneshot(request(method, uri, token, Some(body)))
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

/// Insère une notification non lue directement en base pour le destinataire donné (le consumer
/// n'est pas requis ici : les surfaces lisent la table, pas le journal).
async fn inserer(db: &DatabaseConnection, user_id: i32, event_id: i64, kind: &str, scope: &str) -> i64 {
    let modele = entity::ActiveModel {
        id: NotSet,
        user_id: Set(user_id),
        event_id: Set(event_id),
        kind: Set(kind.to_string()),
        scope: Set(scope.to_string()),
        payload: Set(json!({"n": 1})),
        created_at: Set(chrono::Utc::now()),
        read_at: Set(None),
    }
    .insert(db)
    .await
    .expect("la notification de test s'insère");
    modele.id
}

/// Les coupures effectivement stockées en base — sonde « rien n'est écrit » des rejets.
async fn mutes_en_base(db: &DatabaseConnection) -> usize {
    mute::Entity::find().all(db).await.expect("query succeeds").len()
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

/// Compteurs de `GET /count` — relecture REST des écritures par outils.
async fn compteurs_rest(app: &Router, token: &str) -> (u64, u64) {
    let (status, compteurs) = rest(app, "GET", "/api/v1/notifications/count", token).await;
    assert_eq!(status, StatusCode::OK);
    (
        compteurs["unread"].as_u64().expect("unread numérique"),
        compteurs["unread_groups"]
            .as_u64()
            .expect("unread_groups numérique"),
    )
}

// ——— Scénarios ———

/// Scenario « les dix outils sont enregistrés » (`./src/notifications/mcp.sdd`) : un registre
/// neuf portant `register_notification_tools`, listé par `tools/list`, rend exactement les dix
/// noms, chacun avec un schéma d'entrée objet fermé (`additionalProperties: false`) déclarant
/// ses paramètres et ses requis exacts.
async fn les_dix_outils_sont_enregistres() {
    let db = db_migree().await;
    let ana = issue_token(&db, "ana", "ana bootstrap", None, "test-pepper")
        .await
        .expect("issuing succeeds")
        .token;
    let app = app(test_state(db));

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
            "notifications_count",
            "notifications_items",
            "notifications_kinds",
            "notifications_list",
            "notifications_mark_all_read",
            "notifications_mark_group_read",
            "notifications_mark_read",
            "notifications_mute_add",
            "notifications_mute_remove",
            "notifications_mutes_list",
        ],
        "exactement les dix noms de l'Exposes, rien de plus"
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
    verrou(
        "notifications_list",
        vec!["include_read", "page", "per_page"],
        vec![],
    );
    verrou(
        "notifications_items",
        vec!["include_read", "kind", "page", "per_page", "scope"],
        vec!["kind", "scope"],
    );
    verrou("notifications_count", vec![], vec![]);
    verrou("notifications_mark_read", vec!["id"], vec!["id"]);
    verrou(
        "notifications_mark_group_read",
        vec!["kind", "scope", "up_to"],
        vec!["kind", "scope", "up_to"],
    );
    verrou("notifications_mark_all_read", vec!["up_to"], vec!["up_to"]);
    verrou("notifications_kinds", vec![], vec![]);
    verrou("notifications_mutes_list", vec![], vec![]);
    verrou("notifications_mute_add", vec!["kind", "scope"], vec!["kind"]);
    verrou("notifications_mute_remove", vec!["id"], vec!["id"]);
}

fn trie(mut v: Vec<&str>) -> Vec<String> {
    v.sort_unstable();
    v.into_iter().map(String::from).collect()
}

/// Scenario « les deux surfaces rendent la même chose » : sous la configuration posée, les mêmes
/// notifications et coupures d'`ana` et un type notifiable ; chaque lecture est faite par l'outil
/// et par la route jumelle sur le même banc — les données JSON sont égales.
async fn les_deux_surfaces_rendent_la_meme_chose() {
    let db = db_migree().await;
    let ana = issue_token(&db, "ana", "ana bootstrap", None, "test-pepper")
        .await
        .expect("issuing succeeds")
        .token;
    let ana_id = resolve_user(&db, "ana", None).await.expect("resolve succeeds").id;
    for event_id in 1..=3 {
        inserer(&db, ana_id, event_id, "a.exp", "obj/1").await;
    }
    inserer(&db, ana_id, 4, "b.exp", "obj/2").await;
    let app = app(test_state(db));

    // Une coupure posée par REST pour que la lecture des coupures ne soit pas le cas vide.
    let (status, coupure) = rest_avec_corps(
        &app,
        "POST",
        "/api/v1/notifications/mutes",
        &ana,
        json!({"kind": "test.notifiable", "scope": "obj/7"}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(coupure["kind"], "test.notifiable");

    let paires = [
        ("notifications_list", "/api/v1/notifications", json!({})),
        (
            "notifications_list",
            "/api/v1/notifications?include_read=true",
            json!({"include_read": true}),
        ),
        (
            "notifications_items",
            "/api/v1/notifications/items?kind=a.exp&scope=obj/1",
            json!({"kind": "a.exp", "scope": "obj/1"}),
        ),
        ("notifications_count", "/api/v1/notifications/count", json!({})),
        ("notifications_kinds", "/api/v1/notifications/kinds", json!({})),
        (
            "notifications_mutes_list",
            "/api/v1/notifications/mutes",
            json!({}),
        ),
    ];
    for (outil_nom, route, arguments) in paires {
        let (status, rest_json) = rest(&app, "GET", route, &ana).await;
        assert_eq!(status, StatusCode::OK, "la route {route} répond");
        let mcp_json = outil(&app, &ana, outil_nom, arguments).await;
        assert_eq!(rest_json, mcp_json, "parité de donnée sur {outil_nom} ↔ {route}");
    }

    // Le catalogue rendu porte bien le type notifiable de la configuration posée.
    let catalogue = outil(&app, &ana, "notifications_kinds", json!({})).await;
    assert!(
        catalogue
            .as_array()
            .expect("tableau de types")
            .iter()
            .any(|t| t["name"] == "test.notifiable"),
        "le type notifiable figure au catalogue rendu par l'outil : {catalogue}"
    );
}

/// Scenario « écrire par un outil se voit en REST » : des notifications non lues ; les outils de
/// marquage, d'ajout et de retrait de coupure sont appelés, et chaque lecture REST reflète
/// l'écriture — les opérations sans corps rendent `{"ok": true}`.
async fn ecrire_par_un_outil_se_voit_en_rest() {
    let db = db_migree().await;
    let ana = issue_token(&db, "ana", "ana bootstrap", None, "test-pepper")
        .await
        .expect("issuing succeeds")
        .token;
    let ana_id = resolve_user(&db, "ana", None).await.expect("resolve succeeds").id;
    let premiere = inserer(&db, ana_id, 11, "a.exp", "obj/1").await;
    let deuxieme = inserer(&db, ana_id, 12, "a.exp", "obj/1").await;
    let troisieme = inserer(&db, ana_id, 13, "a.exp", "obj/1").await;
    let derniere = inserer(&db, ana_id, 14, "b.exp", "obj/2").await;
    let app = app(test_state(db));

    // Marquage individuel par l'outil : {"ok": true} ; REST ne compte plus que trois non lues.
    assert_eq!(
        outil(&app, &ana, "notifications_mark_read", json!({"id": premiere})).await,
        json!({"ok": true}),
        "opération sans corps : {{\"ok\": true}}"
    );
    assert_eq!(compteurs_rest(&app, &ana).await, (3, 2));

    // La ligne marquée porte un read_at en REST, les autres du groupe restent non lues.
    let (status, elements) = rest(
        &app,
        "GET",
        "/api/v1/notifications/items?kind=a.exp&scope=obj/1&include_read=true",
        &ana,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let elements_lus = elements["items"].as_array().expect("items array").clone();
    let marquee = elements_lus
        .iter()
        .find(|item| item["id"] == premiere)
        .expect("la ligne marquée est lue avec include_read");
    assert_ne!(
        marquee["read_at"],
        Value::Null,
        "la marque par l'outil est visible en REST (read_at posée)"
    );
    for autre in &elements_lus {
        if autre["id"] != premiere {
            assert_eq!(autre["read_at"], Value::Null, "une seule ligne a été marquée");
        }
    }

    // Marquage de groupe par l'outil jusqu'à sa borne : deux de plus ; REST ne compte plus que
    // la dernière du groupe b.exp.
    assert_eq!(
        outil(
            &app,
            &ana,
            "notifications_mark_group_read",
            json!({"kind": "a.exp", "scope": "obj/1", "up_to": troisieme})
        )
        .await,
        json!({"marked": 2}),
        "le rendu porte le nombre marqué, comme la route jumelle"
    );
    assert_eq!(compteurs_rest(&app, &ana).await, (1, 1));

    // Marquage global par l'outil jusqu'à la borne : la dernière ; REST est à zéro.
    assert_eq!(
        outil(
            &app,
            &ana,
            "notifications_mark_all_read",
            json!({"up_to": derniere})
        )
        .await,
        json!({"marked": 1})
    );
    assert_eq!(compteurs_rest(&app, &ana).await, (0, 0));
    assert_ne!(deuxieme, 0, "les bornes ont bien été exercées");

    // Ajout de coupure par l'outil, vu en REST.
    let ajout = outil(
        &app,
        &ana,
        "notifications_mute_add",
        json!({"kind": "test.notifiable"}),
    )
    .await;
    assert_eq!(ajout["kind"], "test.notifiable");
    assert_eq!(ajout["scope"], Value::Null);
    let id_coupure = ajout["id"].as_i64().expect("id de la coupure");
    let (status, listes) = rest(&app, "GET", "/api/v1/notifications/mutes", &ana).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        listes
            .as_array()
            .expect("tableau de coupures")
            .iter()
            .any(|m| m["id"] == id_coupure),
        "la liste REST contient la coupure ajoutée par l'outil : {listes}"
    );

    // Retrait par l'outil : {"ok": true} ; la liste REST est vide.
    assert_eq!(
        outil(&app, &ana, "notifications_mute_remove", json!({"id": id_coupure})).await,
        json!({"ok": true}),
        "opération sans corps : {{\"ok\": true}}"
    );
    let (status, listes) = rest(&app, "GET", "/api/v1/notifications/mutes", &ana).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        listes.as_array().expect("tableau de coupures").as_slice(),
        [] as [Value; 0],
        "la liste REST est vide après le retrait par l'outil"
    );
}

/// Scenario « les erreurs prennent leur code MCP » : `ana` marque la notification de `ben` →
/// `MRD-MCP-002` (`-32002`), puis coupe un type inconnu → `MRD-MCP-005` (`-32602`) ; la ligne de
/// `ben` reste non lue et rien n'est écrit en coupures.
async fn les_erreurs_prennent_leur_code_mcp() {
    let db = db_migree().await;
    let ana = issue_token(&db, "ana", "ana bootstrap", None, "test-pepper")
        .await
        .expect("issuing succeeds")
        .token;
    let ben = issue_token(&db, "ben", "ben bootstrap", None, "test-pepper")
        .await
        .expect("issuing succeeds")
        .token;
    let ben_id = resolve_user(&db, "ben", None).await.expect("resolve succeeds").id;
    let notification_de_ben = inserer(&db, ben_id, 4001, "test.notifiable", "obj/1").await;
    let app = app(test_state(db.clone()));

    // 003 → NotFound : la notification d'autrui est indiscernable de l'absence.
    let reponse = appel_outil(
        &app,
        &ana,
        "notifications_mark_read",
        json!({"id": notification_de_ben}),
    )
    .await;
    let (code, message) = erreur_outil(&reponse);
    assert_eq!(code, -32002, "NotFound rend le code -32002 : {reponse}");
    assert_eq!(
        message, "MRD-MCP-002: resource not found",
        "le message porte le code MCP 002"
    );
    let ligne = entity::Entity::find_by_id(notification_de_ben)
        .one(&db)
        .await
        .expect("query succeeds")
        .expect("la ligne de ben existe");
    assert_eq!(ligne.read_at, None, "la ligne de ben reste non lue");

    // 001 → InvalidParams : type inconnu au catalogue.
    let reponse = appel_outil(
        &app,
        &ben,
        "notifications_mute_add",
        json!({"kind": "type.inconnu"}),
    )
    .await;
    let (code, message) = erreur_outil(&reponse);
    assert_eq!(code, -32602, "InvalidParams rend le code -32602 : {reponse}");
    assert_eq!(
        message, "MRD-MCP-005: invalid params: unknown notification kind",
        "le message porte le code MCP 005 et le message fixe du module"
    );
    assert_eq!(
        mutes_en_base(&db).await,
        0,
        "rien n'est écrit par ces deux rejets"
    );
}
