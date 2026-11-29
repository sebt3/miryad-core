//! Module d'hôte Rhai de lecture des entrées stockées (`./host.sdd`, DSD `miryad-core/feeds`
//! `FR-11`, `DEC-7` ; `miryad-core/scripts-hote` `FR-1`, `FR-2`). Compile sous `feeds` **et**
//! `lymaille` (gating porté par `./mod.rs`).
//!
//! Le module `feed_reader` publie trois fonctions de lecture — `subscriptions(options)`,
//! `entries(options)` et `entry(id)` — toujours pour l'utilisateur de `caller_of(db, subject)` :
//! jamais d'identifiant d'utilisateur en argument, jamais d'URL libre, jamais d'écriture.
//! L'enrobage d'autorité de `/src/lymaille/host_module.rs` (`Guarded`) est seul juge de l'accès
//! (`Must not` de ./host.sdd) ; la conversion des valeurs sortantes est celle de
//! `/src/lymaille/resource_module.rs` (`json_to_dynamic`), les tables d'options entrantes étant
//! lues par `dynamic_to_json`. Entrée absente ou étrangère : `not found` ; autre échec :
//! `internal error`, détail en `tracing::warn!` sans contenu.

use std::sync::Arc;

use rhai::Dynamic;
use serde_json::Map as JsonMap;
use serde_json::Value as JsonValue;

use super::config::FeedsService;
use super::entries::{self, EntryFilter};
use super::error::{FeedsError, FeedsFailure};
use super::subscriptions;
use crate::lymaille::host_module::{HostAccess, HostCallError, HostFunction, HostModule};
use crate::lymaille::identity::caller_of;
use crate::lymaille::resource_module::{dynamic_to_json, json_to_dynamic};
use crate::query::Pagination;
use vynil_core::rt::block_on;

/// Module d'hôte Rhai des flux (`./host.sdd`, `Exposes`) : la valeur que l'application enregistre
/// elle-même dans [`HostModules`](crate::lymaille::host_module::HostModules) — rien n'est monté
/// d'office. Champ privé : seule la construction par [`FeedsHostModule::new`] compte.
pub struct FeedsHostModule {
    service: FeedsService,
}

impl FeedsHostModule {
    /// Attache le module au service flux construit par l'hôte (base, bornes, récupérateur — ce
    /// dernier n'est **jamais** appelé ici : `Must not` de ./host.sdd).
    #[must_use]
    pub fn new(service: FeedsService) -> Self {
        Self { service }
    }
}

impl HostModule for FeedsHostModule {
    fn name(&self) -> &'static str {
        "feed_reader"
    }

    fn access(&self) -> HostAccess {
        HostAccess::Authenticated
    }

    fn functions(&self, subject: &str) -> Vec<HostFunction> {
        let subject = subject.to_owned();
        let subscriptions_handle = (self.service.clone(), subject.clone());
        let entries_handle = (self.service.clone(), subject.clone());
        let entry_handle = (self.service.clone(), subject);
        vec![
            HostFunction {
                name: "subscriptions",
                params: 1,
                call: Arc::new(move |args: &mut [Dynamic]| subscriptions_pour(&subscriptions_handle, args)),
            },
            HostFunction {
                name: "entries",
                params: 1,
                call: Arc::new(move |args: &mut [Dynamic]| entries_pour(&entries_handle, args)),
            },
            HostFunction {
                name: "entry",
                params: 1,
                call: Arc::new(move |args: &mut [Dynamic]| entree_pour(&entry_handle, args)),
            },
        ]
    }
}

/// L'erreur à message fixe de ./host.sdd : table d'options inconnue ou de type faux.
fn invalid_arguments() -> HostCallError {
    HostCallError::new("invalid arguments")
}

/// Panne d'infrastructure (pont refusé, `DbErr`, erreur de conversion) : détail en
/// `tracing::warn!`, message fixe rendu au script, jamais de contenu de ligne (forme de
/// `internal_error` dans `/src/lymaille/host_module.rs`).
fn internal_error(detail: impl std::fmt::Display) -> HostCallError {
    tracing::warn!("feeds feed_reader: {detail}");
    HostCallError::new("internal error")
}

/// Le `user_id` de l'appelant, reconstruit par `caller_of` à CET instant (jamais en cache,
/// même contrat que l'enrobage central). Un échec de résolution est un échec fermé.
///
/// # Errors
///
/// [`HostCallError`] « internal error » si le pont est refusé ou si la résolution échoue (le
/// `subject` sans compte est déjà refusé par l'enrobage avant d'atteindre le module).
fn appelant(service: &FeedsService, subject: &str) -> Result<i32, HostCallError> {
    match block_on(caller_of(service.db(), subject)) {
        Ok(Ok(principal)) => Ok(principal.user_id),
        Ok(Err(autre)) => Err(internal_error(autre)),
        Err(pont) => Err(internal_error(pont)),
    }
}

/// Rendu d'une issue de service : donnée convertie comme dans `resource_module`
/// (`json_to_dynamic`) ; `NotFound` → `not found` sans distinction (absente ou étrangère) ;
/// autre échec → `internal error`.
///
/// # Errors
///
/// [`HostCallError`] portant `not found` ou `internal error` ; « internal error » aussi si la
/// valeur ne se sérialise pas.
fn rendre<T>(issue: Result<T, FeedsFailure>) -> Result<Dynamic, HostCallError>
where
    T: serde::Serialize,
{
    match issue {
        Ok(valeur) => serde_json::to_value(valeur)
            .map(json_to_dynamic)
            .map_err(internal_error),
        Err(FeedsFailure::Invalid(FeedsError::NotFound)) => Err(HostCallError::new("not found")),
        Err(autre) => Err(internal_error(autre)),
    }
}

/// La table d'options d'un appel (les deux premiers arguments de ./host.sdd `Must`) : objet JSON
/// converti par `dynamic_to_json`, dont chaque clé doit être de `connues` — sinon, ou pour toute
/// autre forme d'argument, `invalid arguments`.
///
/// # Errors
///
/// [`HostCallError`] « invalid arguments » si l'argument n'est pas une table ou porte une clé
/// inconnue.
fn table_options(arg: &Dynamic, connues: &[&str]) -> Result<JsonMap<String, JsonValue>, HostCallError> {
    match dynamic_to_json(arg) {
        Some(JsonValue::Object(options)) => {
            if options.keys().any(|cle| !connues.contains(&cle.as_str())) {
                return Err(invalid_arguments());
            }
            Ok(options)
        }
        _ => Err(invalid_arguments()),
    }
}

/// Un champ entier optionnel d'une table d'options : absent ou `()` vaut `None` ; un nombre hors
/// portée ou un autre type est un type faux — `invalid arguments`.
///
/// # Errors
///
/// [`HostCallError`] « invalid arguments » pour un type faux ou un entier négatif.
fn champ_u64(options: &JsonMap<String, JsonValue>, cle: &str) -> Result<Option<u64>, HostCallError> {
    match options.get(cle) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(JsonValue::Number(nombre)) => match nombre.as_i64() {
            Some(valeur) => u64::try_from(valeur).map(Some).map_err(|_| invalid_arguments()),
            None => Err(invalid_arguments()),
        },
        Some(_) => Err(invalid_arguments()),
    }
}

/// Un champ booléen optionnel : absent ou `()` vaut `false` ; tout autre type est `invalid
/// arguments`.
///
/// # Errors
///
/// [`HostCallError`] « invalid arguments » pour un type faux.
fn champ_bool(options: &JsonMap<String, JsonValue>, cle: &str) -> Result<bool, HostCallError> {
    match options.get(cle) {
        None | Some(JsonValue::Null) => Ok(false),
        Some(JsonValue::Bool(valeur)) => Ok(*valeur),
        Some(_) => Err(invalid_arguments()),
    }
}

/// Un champ entier `i32` optionnel (les identifiants de flux) : absent ou `()` vaut `None` ;
/// hors portée ou type faux : `invalid arguments`.
///
/// # Errors
///
/// [`HostCallError`] « invalid arguments » pour un type faux ou un entier hors de la portée
/// `i32`.
fn champ_i32(options: &JsonMap<String, JsonValue>, cle: &str) -> Result<Option<i32>, HostCallError> {
    match options.get(cle) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(JsonValue::Number(nombre)) => match nombre.as_i64() {
            Some(valeur) => i32::try_from(valeur).map(Some).map_err(|_| invalid_arguments()),
            None => Err(invalid_arguments()),
        },
        Some(_) => Err(invalid_arguments()),
    }
}

/// La pagination normalisée d'une table d'options (`{page?, per_page?}`), aux bornes de
/// `/src/query.sdd`.
///
/// # Errors
///
/// [`HostCallError`] « invalid arguments » si `page` ou `per_page` est de type faux.
fn pagination_de(options: &JsonMap<String, JsonValue>) -> Result<Pagination, HostCallError> {
    Ok(Pagination::from_raw(
        champ_u64(options, "page")?,
        champ_u64(options, "per_page")?,
    ))
}

/// `feed_reader::subscriptions(#{page?, per_page?})` : les abonnements de l'appelant, tels que
/// `subscriptions::list_subscriptions` les rend.
///
/// # Errors
///
/// [`HostCallError`] : « invalid arguments », ou « internal error » (pont, base).
fn subscriptions_pour(
    handle: &(FeedsService, String),
    args: &mut [Dynamic],
) -> Result<Dynamic, HostCallError> {
    let Some(premier) = args.first() else {
        return Err(invalid_arguments());
    };
    let options = table_options(premier, &["page", "per_page"])?;
    let pagination = pagination_de(&options)?;
    let (service, subject) = handle;
    let user_id = appelant(service, subject)?;
    match block_on(subscriptions::list_subscriptions(service, user_id, pagination)) {
        Ok(issue) => rendre(issue),
        Err(pont) => Err(internal_error(pont)),
    }
}

/// `feed_reader::entries(#{feed_id?, unread?, liked?, page?, per_page?})` : les entrées des flux
/// suivis par l'appelant, filtres cumulatifs en base, sans contenu (`entries::list_entries`).
///
/// # Errors
///
/// [`HostCallError`] : « invalid arguments », ou « internal error » (pont, base).
fn entries_pour(handle: &(FeedsService, String), args: &mut [Dynamic]) -> Result<Dynamic, HostCallError> {
    let Some(premier) = args.first() else {
        return Err(invalid_arguments());
    };
    let options = table_options(premier, &["feed_id", "unread", "liked", "page", "per_page"])?;
    let filtre = EntryFilter {
        feed_id: champ_i32(&options, "feed_id")?,
        unread_only: champ_bool(&options, "unread")?,
        liked_only: champ_bool(&options, "liked")?,
    };
    let pagination = pagination_de(&options)?;
    let (service, subject) = handle;
    let user_id = appelant(service, subject)?;
    match block_on(entries::list_entries(service, user_id, &filtre, pagination)) {
        Ok(issue) => rendre(issue),
        Err(pont) => Err(internal_error(pont)),
    }
}

/// `feed_reader::entry(id)` : le détail d'une entrée de l'appelant, contenu compris
/// (`entries::get_entry`). Absente ou étrangère : « not found » sans distinction.
///
/// # Errors
///
/// [`HostCallError`] : « invalid arguments » (argument non entier), « not found », ou « internal
/// error » (pont, base).
fn entree_pour(handle: &(FeedsService, String), args: &mut [Dynamic]) -> Result<Dynamic, HostCallError> {
    let Some(premier) = args.first() else {
        return Err(invalid_arguments());
    };
    let Some(identifiant) = premier.clone().try_cast::<i64>() else {
        return Err(invalid_arguments());
    };
    let (service, subject) = handle;
    let user_id = appelant(service, subject)?;
    match block_on(entries::get_entry(service, user_id, identifiant)) {
        Ok(issue) => rendre(issue),
        Err(pont) => Err(internal_error(pont)),
    }
}

#[cfg(test)]
mod tests {
    use super::FeedsHostModule;
    use crate::feeds::config::{FeedsLimits, FeedsService};
    use crate::feeds::entity::{entry, feed, subscription};
    use crate::feeds::fetch::SystemResolver;
    use crate::feeds::policy::{FeedsNetPolicy, IpNet};
    use crate::lymaille::host_module::{HostAccess, HostModule, HostModules, HostSelect, mount_host_modules};
    use crate::lymaille::resource_module::dynamic_to_json;
    use crate::migration::Migrator;
    use crate::users::resolve_user;
    use rhai::{Dynamic, EvalAltResult};
    use sea_orm::ActiveValue::{NotSet, Set};
    use sea_orm::{ActiveModelTrait, ConnectOptions, Database, DatabaseConnection};
    use sea_orm_migration::MigratorTrait;
    use serde_json::{Value as JsonValue, json};
    use std::sync::Arc;

    /// Banc : base SQLite migrée, comptes `ana` et `ben` créés par `resolve_user`, deux flux
    /// distincts (un par abonné), deux entrées pour `ana`, une pour `ben`, service construit par
    /// `with_lookup` (environnement vide, politique n'autorisant que `127.0.0.1/32`, résolveur
    /// jamais appelé — aucun fetch dans ces Scenario).
    struct Banc {
        db: DatabaseConnection,
        service: FeedsService,
        ana_feed: i32,
        /// Identifiants des entrées d'`ana`, dans l'ordre de la liste (id décroissant).
        ana_entries: Vec<i64>,
        ben_entry: i64,
    }

    /// Base SQLite en mémoire migrée, une seule connexion (patron de `./entity.rs` : sinon
    /// chaque connexion du pool verrait sa propre base mémoire).
    async fn db_migree() -> DatabaseConnection {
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

    /// Ligne de flux posée directement par l'entité.
    async fn flux(db: &DatabaseConnection, hash: &str, url: &str, titre: &str) -> feed::Model {
        feed::ActiveModel {
            id: NotSet,
            url_hash: Set(hash.to_string()),
            url: Set(url.to_string()),
            title: Set(Some(titre.to_string())),
            etag: NotSet,
            last_modified: NotSet,
            last_fetched_at: NotSet,
            last_success_at: NotSet,
            next_fetch_at: Set(chrono::Utc::now()),
            created_at: Set(chrono::Utc::now()),
            failure_count: Set(0),
        }
        .insert(db)
        .await
        .expect("le flux de test s'insère")
    }

    /// Abonnement posé directement par l'entité.
    async fn abonnement(db: &DatabaseConnection, user_id: i32, feed_id: i32) {
        subscription::ActiveModel {
            id: NotSet,
            user_id: Set(user_id),
            feed_id: Set(feed_id),
            created_at: Set(chrono::Utc::now()),
        }
        .insert(db)
        .await
        .expect("l'abonnement de test s'insère");
    }

    /// Entrée posée directement par l'entité, avec son contenu.
    async fn entree(db: &DatabaseConnection, feed_id: i32, identity: &str, content: &str) -> entry::Model {
        entry::ActiveModel {
            id: NotSet,
            feed_id: Set(feed_id),
            identity: Set(identity.to_string()),
            title: Set(Some(format!("Entrée {identity}"))),
            link: NotSet,
            summary: NotSet,
            content: Set(Some(content.to_string())),
            author: NotSet,
            published_at: NotSet,
            updated_at: NotSet,
            fetched_at: Set(chrono::Utc::now()),
        }
        .insert(db)
        .await
        .expect("l'entrée de test s'insère")
    }

    /// Service de test : politique n'autorisant que `127.0.0.1/32`, environnement vide,
    /// résolveur `SystemResolver` jamais appelé (patron de `./subscriptions.rs`).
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
            Arc::new(SystemResolver),
        )
        .expect("le service de test se construit")
    }

    async fn banc() -> Banc {
        let db = db_migree().await;
        let ana = resolve_user(&db, "ana", None)
            .await
            .expect("le compte local d'ana");
        let ben = resolve_user(&db, "ben", None)
            .await
            .expect("le compte local de ben");
        let flux_ana = flux(
            &db,
            "hash-hote-ana",
            "https://ana.exemple.org/atom.xml",
            "Flux d'ana",
        )
        .await;
        let flux_ben = flux(
            &db,
            "hash-hote-ben",
            "https://ben.exemple.org/atom.xml",
            "Flux de ben",
        )
        .await;
        abonnement(&db, ana.id, flux_ana.id).await;
        abonnement(&db, ben.id, flux_ben.id).await;
        let entree_ana_1 = entree(&db, flux_ana.id, "urn:entree:ana-1", "corps d'ana 1").await;
        let entree_ana_2 = entree(&db, flux_ana.id, "urn:entree:ana-2", "corps d'ana 2").await;
        let entree_ben = entree(&db, flux_ben.id, "urn:entree:ben-1", "contenu secret de ben").await;
        let service = service(db.clone());
        Banc {
            db,
            service,
            ana_feed: flux_ana.id,
            ana_entries: vec![entree_ana_2.id, entree_ana_1.id],
            ben_entry: entree_ben.id,
        }
    }

    /// Moteur Rhai avec `feed_reader` monté par `mount_host_modules` pour `subject` (patron de
    /// `crate::lymaille::host_module` tests : scripts réels, jamais d'appel Rust contournant
    /// l'enrobage central).
    fn engine_for(db: DatabaseConnection, service: FeedsService, subject: &str) -> rhai::Engine {
        let mut registry = HostModules::new();
        registry
            .register(Arc::new(FeedsHostModule::new(service)))
            .expect("`feed_reader` s'enregistre");
        let mut engine = rhai::Engine::new();
        for (name, module) in mount_host_modules(&registry, db, subject, HostSelect::All) {
            let _registered = engine.register_static_module(name, Arc::new(module));
        }
        engine
    }

    /// Texte de l'erreur d'un script qui doit échouer (forme de `crate::lymaille::host_module`
    /// tests) : le message porté par `ErrorRuntime`, ou le `Display` de l'erreur de Rhai.
    fn error_text<T: std::fmt::Debug>(result: Result<T, Box<EvalAltResult>>) -> String {
        match result {
            Ok(value) => panic!("le script doit échouer, il a rendu {value:?}"),
            Err(error) => match *error {
                EvalAltResult::ErrorRuntime(value, _) => {
                    value.into_string().unwrap_or_else(ToString::to_string)
                }
                other => other.to_string(),
            },
        }
    }

    /// Rendu JSON d'un `Dynamic` rendu par un script, pour des assertions lisibles.
    fn rendu(value: &Dynamic) -> JsonValue {
        dynamic_to_json(value).expect("le script rend une valeur convertible")
    }

    // ——— Scenario : « un script lit les flux de son appelant » ———
    #[tokio::test(flavor = "multi_thread")]
    async fn script_reads_the_feeds_of_its_caller() {
        let b = banc().await;
        let engine = engine_for(b.db.clone(), b.service.clone(), "ana");
        let script = format!(
            r"
            let subs = feed_reader::subscriptions(#{{}});
            let subs_pages = feed_reader::subscriptions(#{{page: 2, per_page: 1}});
            let entries = feed_reader::entries(#{{}});
            let detail = feed_reader::entry({entree_ana});
            #{{
                feed_ids: subs.items.map(|s| s.feed_id),
                total: subs.total_items,
                page2_items: subs_pages.items.map(|s| s.feed_id),
                page2: subs_pages.page,
                per_page: subs_pages.per_page,
                entry_ids: entries.items.map(|e| e.id),
                total_entrees: entries.total_items,
                contenu: detail.content,
                identifiant: detail.id,
            }}
        ",
            entree_ana = b.ana_entries[1],
        );
        let value = engine
            .eval::<Dynamic>(&script)
            .expect("le script d'ana lit ses propres flux");
        let rendu = rendu(&value);
        assert_eq!(
            rendu["feed_ids"],
            json!([b.ana_feed]),
            "seul l'abonnement d'ana est rendu"
        );
        assert_eq!(rendu["total"], json!(1), "ana a un abonnement");
        assert_eq!(
            rendu["page2_items"],
            json!([]),
            "la page 2 d'un seul item est vide"
        );
        assert_eq!(
            rendu["page2"],
            json!(2),
            "la page demandée est rendue telle quelle"
        );
        assert_eq!(rendu["per_page"], json!(1), "per_page est respecté");
        assert_eq!(
            rendu["entry_ids"],
            json!(b.ana_entries),
            "seules les entrées d'ana, par id décroissant"
        );
        assert_eq!(rendu["total_entrees"], json!(2), "ana a deux entrées");
        assert_eq!(
            rendu["identifiant"],
            json!(b.ana_entries[1]),
            "entry rend l'entrée demandée"
        );
        assert_eq!(
            rendu["contenu"],
            json!("corps d'ana 1"),
            "`entry` rend le contenu complet"
        );
        assert!(
            !rendu.to_string().contains("secret") && !rendu.to_string().contains("ben"),
            "aucune donnée de ben ne transparaît : {rendu}"
        );
    }

    // ——— Scenario : « une entrée étrangère et des arguments faux sont refusés » ———
    #[tokio::test(flavor = "multi_thread")]
    async fn foreign_entry_and_bad_arguments_are_refused() {
        let b = banc().await;
        let engine = engine_for(b.db.clone(), b.service.clone(), "ana");

        let etrangere = format!("feed_reader::entry({})", b.ben_entry);
        assert_eq!(
            error_text(engine.eval::<Dynamic>(&etrangere)),
            "not found",
            "l'entrée de ben est invisible pour ana"
        );
        assert_eq!(
            error_text(engine.eval::<Dynamic>(r"feed_reader::entries(#{user_id: 2})")),
            "invalid arguments",
            "une clé inconnue est refusée"
        );
        assert_eq!(
            error_text(engine.eval::<Dynamic>(r#"feed_reader::entries(#{page: "a"})"#)),
            "invalid arguments",
            "un type faux est refusé"
        );
    }

    // ——— Scenario : « le module ne porte aucune écriture » ———
    #[tokio::test(flavor = "multi_thread")]
    async fn module_is_read_only_feed_reader() {
        let b = banc().await;
        let module = FeedsHostModule::new(b.service.clone());
        assert_eq!(module.name(), "feed_reader", "le module est `feed_reader`");
        assert_eq!(
            module.access(),
            HostAccess::Authenticated,
            "la politique est Authenticated"
        );
        let mut names: Vec<&str> = module.functions("ana").into_iter().map(|f| f.name).collect();
        names.sort_unstable();
        assert_eq!(
            names,
            ["entries", "entry", "subscriptions"],
            "exactement les trois fonctions de lecture"
        );
        for ecriture in [
            "subscribe",
            "unsubscribe",
            "mark_all_read",
            "set_entry_state",
            "fetch",
        ] {
            assert!(
                !names.contains(&ecriture),
                "`{ecriture}` n'a rien à faire dans le module : {names:?}"
            );
        }
        let mut registry = HostModules::new();
        registry
            .register(Arc::new(module))
            .expect("`feed_reader` s'enregistre");
        let mounted = mount_host_modules(&registry, b.db.clone(), "ana", HostSelect::All);
        let montes: Vec<&str> = mounted.iter().map(|(name, _)| *name).collect();
        assert_eq!(montes, ["feed_reader"], "monté sous le nom `feed_reader`");
    }
}
