//! Crate d'intégration rattachée à `src/notifications/rest.sdd` : les `Scenario` qui exigent la
//! configuration d'`events` posée — « gérer ses coupures » et « les erreurs prennent leur
//! statut » — ne peuvent s'exercer que dans un processus dédié, la cellule `OnceLock` de
//! `./src/events/config.rs` n'admettant qu'un seul poseur (mécanisme de `tests/events_config.rs`,
//! `Tasks` de la spec). Ce binaire est ce processus : un seul `#[test]`, seul poseur de la
//! cellule de ce processus, qui appelle ensuite en séquence une fonction nommée d'après chaque
//! `Scenario` (protocole consigné de `tests/events_config.rs`). La configuration posée déclare
//! un type notifiable `test.notifiable` (règle d'audience factice : le catalogue des types est
//! le seul observé ici, la remise effective est l'affaire de `./consumer.sdd`).
//!
//! L'authentification est celle du patron de `./src/rest/tokens.rs` : tokens API émis par le
//! moteur `issue_token` (Bearer), et double local du client OIDC — `MockOidcClient` étant
//! `cfg(test)` côté librairie, cette crate porte son propre implémental de `OidcClientTrait`,
//! jamais appelé sur ces voies (aucune route n'exerce le handshake ni le Bearer JWT).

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
#![cfg(feature = "notifications")]

use std::sync::Arc;

use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use miryad_core::auth::{AuthError, MiryadAuthState, OidcClientTrait, issue_token};
use miryad_core::events::audience::Audience;
use miryad_core::events::config::{EventKinds, EventLimits, EventsConfig, configure};
use miryad_core::events::entity::Model as Event;
use miryad_core::migration::Migrator;
use miryad_core::notifications::entity;
use miryad_core::notifications::mute;
use miryad_core::notifications::rest::notifications_router;
use miryad_core::users::resolve_user;
use sea_orm::ActiveModelTrait as _;
use sea_orm::ActiveValue::{NotSet, Set};
use sea_orm::{ConnectOptions, ConnectionTrait, Database, DatabaseConnection, EntityTrait as _};
use sea_orm_migration::MigratorTrait as _;
use tower::ServiceExt;

/// Règle d'audience factice : le catalogue (`list_kinds` de `./src/notifications/preferences.rs`)
/// ne retient que les types QUI ONT une règle — seul l'arc compte ici, `members` n'est jamais
/// consulté par la surface REST de ces scénarios.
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
/// séquence les deux `Scenario` de `./src/notifications/rest.sdd` qui l'exigent posée.
#[tokio::test]
async fn scenarios_avec_configuration_posee() {
    configure(config_notifiable()).expect("première pose du processus : ne peut pas échouer");
    gerer_ses_coupures().await;
    les_erreurs_prennent_leur_statut().await;
}

// ——— Banc commun (patron ./src/rest/tokens.rs) ———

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

fn app(state: MiryadAuthState) -> Router {
    Router::new()
        .merge(notifications_router::<MiryadAuthState>())
        .with_state(state)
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

/// Insère une notification non lue directement en base pour le destinataire donné.
async fn inserer(db: &DatabaseConnection, user_id: i32, event_id: i64, kind: &str, scope: &str) -> i64 {
    let modele = entity::ActiveModel {
        id: NotSet,
        user_id: Set(user_id),
        event_id: Set(event_id),
        kind: Set(kind.to_string()),
        scope: Set(scope.to_string()),
        payload: Set(serde_json::json!({"n": 1})),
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

// ——— Scénarios ———

/// Scenario « gérer ses coupures » (`./src/notifications/rest.sdd`) : sous la configuration
/// posée, le type figure au catalogue ; couper rend `201` et la coupure ; la liste la contient ;
/// la retirer rend `204` ; la liste est vide.
async fn gerer_ses_coupures() {
    let db = db_migree().await;
    let ana = issue_token(&db, "ana", "ana bootstrap", None, "test-pepper")
        .await
        .expect("issuing succeeds")
        .token;
    let app = app(test_state(db.clone()));

    let catalogue = json_body(
        app.clone()
            .oneshot(request("GET", "/api/v1/notifications/kinds", &ana, None))
            .await
            .expect("router does not fail"),
    )
    .await;
    let types = catalogue.as_array().expect("tableau de types");
    let entre = types
        .iter()
        .find(|t| t["name"] == "test.notifiable")
        .expect("le type notifiable figure au catalogue");
    assert_eq!(entre["description"], "Type notifiable de test.");

    let cree = app
        .clone()
        .oneshot(request(
            "POST",
            "/api/v1/notifications/mutes",
            &ana,
            Some(serde_json::json!({"kind": "test.notifiable"})),
        ))
        .await
        .expect("router does not fail");
    assert_eq!(cree.status(), StatusCode::CREATED);
    let corps = json_body(cree).await;
    assert_eq!(corps["kind"], "test.notifiable");
    assert_eq!(
        corps["scope"],
        serde_json::Value::Null,
        "portée absente rendue None"
    );
    let id = corps["id"].as_i64().expect("id de la coupure");

    let listes = json_body(
        app.clone()
            .oneshot(request("GET", "/api/v1/notifications/mutes", &ana, None))
            .await
            .expect("router does not fail"),
    )
    .await;
    let coupures = listes.as_array().expect("tableau de coupures");
    assert!(
        coupures.iter().any(|m| m["id"] == id),
        "la liste contient la coupure ajoutée : {coupures:?}"
    );

    let retiree = app
        .clone()
        .oneshot(request(
            "DELETE",
            &format!("/api/v1/notifications/mutes/{id}"),
            &ana,
            None,
        ))
        .await
        .expect("router does not fail");
    assert_eq!(retiree.status(), StatusCode::NO_CONTENT);

    let listes = json_body(
        app.oneshot(request("GET", "/api/v1/notifications/mutes", &ana, None))
            .await
            .expect("router does not fail"),
    )
    .await;
    assert_eq!(
        listes.as_array().expect("tableau de coupures").as_slice(),
        [] as [serde_json::Value; 0],
        "la liste est vide après retrait"
    );
    assert_eq!(mutes_en_base(&db).await, 0);
}

/// Scenario « les erreurs prennent leur statut » (`./src/notifications/rest.sdd`) : marquer la
/// notification de `ben` rend `404` (`003` → `NotFound`) ; couper un type inconnu rend `422`
/// (`001` → `InvalidInput`) ; couper avec la portée `a/` rend `422` (`002` → `InvalidInput`) ;
/// `/items` sans `scope` rend `400` — paramètre manquant, rejet de l'extracteur `Query`,
/// distinct du corps invalide.
async fn les_erreurs_prennent_leur_statut() {
    let db = db_migree().await;
    let ana = issue_token(&db, "ana", "ana bootstrap", None, "test-pepper")
        .await
        .expect("issuing succeeds")
        .token;
    let ben = issue_token(&db, "ben", "ben bootstrap", None, "test-pepper")
        .await
        .expect("issuing succeeds")
        .token;
    let ben_user = resolve_user(&db, "ben", None).await.expect("resolve succeeds");
    let notification_de_ben = inserer(&db, ben_user.id, 4001, "test.notifiable", "obj/1").await;
    let app = app(test_state(db.clone()));

    // 404 : la notification d'autrui est indiscernable de l'absence (003 → NotFound).
    let resp = app
        .clone()
        .oneshot(request(
            "POST",
            &format!("/api/v1/notifications/{notification_de_ben}/read"),
            &ana,
            None,
        ))
        .await
        .expect("router does not fail");
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    assert_eq!(body_text(resp).await, "MRD-REST-001: resource not found");
    let ligne = entity::Entity::find_by_id(notification_de_ben)
        .one(&db)
        .await
        .expect("query succeeds")
        .expect("la ligne de ben existe");
    assert_eq!(ligne.read_at, None, "la ligne de ben reste non lue");

    // 422 : type inconnu (001 → InvalidInput), corps texte porteur du code.
    let resp = app
        .clone()
        .oneshot(request(
            "POST",
            "/api/v1/notifications/mutes",
            &ana,
            Some(serde_json::json!({"kind": "type.inconnu"})),
        ))
        .await
        .expect("router does not fail");
    assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(
        body_text(resp).await,
        "MRD-REST-005: invalid input: unknown notification kind"
    );

    // 422 : portée `a/` sur un type notifiable (002 → InvalidInput).
    let resp = app
        .clone()
        .oneshot(request(
            "POST",
            "/api/v1/notifications/mutes",
            &ana,
            Some(serde_json::json!({"kind": "test.notifiable", "scope": "a/"})),
        ))
        .await
        .expect("router does not fail");
    assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(
        body_text(resp).await,
        "MRD-REST-005: invalid input: invalid notification scope"
    );
    assert_eq!(
        mutes_en_base(&db).await,
        0,
        "rien n'est écrit par ces deux rejets"
    );

    // 400 : `/items` sans `scope` — le paramètre manquant est une requête mal formée (rejet
    // Query d'axum), pas un payload invalide (422 InvalidInput du corps).
    let resp = app
        .oneshot(request(
            "GET",
            "/api/v1/notifications/items?kind=test.notifiable",
            &ben,
            None,
        ))
        .await
        .expect("router does not fail");
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
}
