//! Module d'hôte Rhai de lecture des entrées stockées (`./host.sdd`, DSD `miryad-core/feeds`
//! `FR-11`, `DEC-7` ; `miryad-core/scripts-hote` `FR-1`, `FR-2`). Compile sous `feeds` **et**
//! `lymaille` (gating porté par `./mod.rs`).
//!
//! Le module `feed_reader` publie trois fonctions de lecture — `subscriptions(options)`,
//! `entries(options)` et `entry(id)` — toujours pour l'utilisateur de `caller_of(db, subject)` :
//! jamais d'identifiant d'utilisateur en argument, jamais d'URL libre, jamais d'écriture.
//! Sous la feature `embedding`, `FeedsHostModule::with_search` y ajoute
//! `search(query)` et `search(query, options)` — la recherche des entrées suivies, déléguée à
//! `search_entries` de ./search.rs (amendement 2026-11-29 de ./host.sdd).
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
#[cfg(feature = "embedding")]
use crate::embedding::config::EmbeddingService;
#[cfg(feature = "embedding")]
use crate::embedding::error::{EmbeddingError, EmbeddingFailure};
#[cfg(feature = "embedding")]
use crate::embedding::search::SearchParams;
use crate::lymaille::host_module::{HostAccess, HostCall, HostCallError, HostFunction, HostModule};
use crate::lymaille::identity::caller_of;
use crate::lymaille::resource_module::{dynamic_to_json, json_to_dynamic};
use crate::query::Pagination;
use vynil_core::rt::block_on;

/// Table vectorisée des entrées (`./vector.sdd`, reprise de `./search.rs`) : `with_search` la
/// exige enregistrée dans le service d'embedding avant d'ajouter la fonction `search`.
#[cfg(feature = "embedding")]
const TABLE_ENTREES: &str = "miryad_feeds_entries";

/// Module d'hôte Rhai des flux (`./host.sdd`, `Exposes`) : la valeur que l'application enregistre
/// elle-même dans [`HostModules`](crate::lymaille::host_module::HostModules) — rien n'est monté
/// d'office. Champ privé : seule la construction par [`FeedsHostModule::new`] compte, et par
/// [`FeedsHostModule::with_search`] sous la feature `embedding`.
pub struct FeedsHostModule {
    service: FeedsService,
    /// Service d'embedding portant la cible des entrées : absent (module construit par `new`),
    /// aucune fonction `search` n'est exposée (amendement 2026-11-29 de ./host.sdd).
    #[cfg(feature = "embedding")]
    embedding: Option<EmbeddingService>,
}

impl FeedsHostModule {
    /// Attache le module au service flux construit par l'hôte (base, bornes, récupérateur — ce
    /// dernier n'est **jamais** appelé ici : `Must not` de ./host.sdd).
    #[must_use]
    pub fn new(service: FeedsService) -> Self {
        Self {
            service,
            #[cfg(feature = "embedding")]
            embedding: None,
        }
    }

    /// Ajoute la recherche sémantique au module (amendement 2026-11-29 de ./host.sdd, DSD
    /// `embedding` `FR-8`) : `feed_reader::search(query)` et `feed_reader::search(query, options)`
    /// lisent sur la base du `service` d'embedding, bornées aux flux suivis par `search_entries`
    /// de ./search.rs — la règle d'abonnement n'est jamais redécidée ici.
    ///
    /// # Panics
    ///
    /// Erreur de programmation, jamais une requête : la table des entrées de flux doit être
    /// enregistrée dans le `service` (`register_feed_entries` de ./vector.sdd). Le message cite
    /// la table.
    #[cfg(feature = "embedding")]
    #[must_use]
    pub fn with_search(mut self, service: EmbeddingService) -> Self {
        assert!(
            service.target(TABLE_ENTREES).is_some(),
            "`feeds` has no embedding target registered for table `{TABLE_ENTREES}` — refusing to mount its search function",
        );
        self.embedding = Some(service);
        self
    }
}

impl HostModule for FeedsHostModule {
    fn name(&self) -> &'static str {
        "feed_reader"
    }

    fn access(&self) -> HostAccess {
        HostAccess::Authenticated
    }

    fn functions(&self, call: &HostCall) -> Vec<HostFunction> {
        let subject = call.subject().to_owned();
        let subscriptions_handle = (self.service.clone(), subject.clone());
        let entries_handle = (self.service.clone(), subject.clone());
        let entry_handle = (self.service.clone(), subject.clone());
        let mut functions = vec![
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
        ];
        #[cfg(feature = "embedding")]
        if let Some(embedding) = self.embedding.clone() {
            let recherche_handle = (self.service.clone(), embedding.clone(), subject.clone());
            functions.push(HostFunction {
                name: "search",
                params: 1,
                call: Arc::new(move |args: &mut [Dynamic]| recherche_pour(&recherche_handle, args)),
            });
            let options_handle = (self.service.clone(), embedding, subject.clone());
            functions.push(HostFunction {
                name: "search",
                params: 2,
                call: Arc::new(move |args: &mut [Dynamic]| recherche_pour(&options_handle, args)),
            });
        }
        functions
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

/// Un champ flottant optionnel d'une table d'options (`max_distance`) : absent ou `()` vaut
/// `None` ; un nombre non convertible en flottant ou un autre type est un type faux — `invalid
/// arguments`. Les bornes du seuil relèvent de `validate` de `../embedding/search.rs`, pas d'ici
/// (précédent `search_options` de `/src/lymaille/resource_module.rs`).
#[cfg(feature = "embedding")]
fn champ_f64(options: &JsonMap<String, JsonValue>, cle: &str) -> Result<Option<f64>, HostCallError> {
    match options.get(cle) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(JsonValue::Number(nombre)) => nombre.as_f64().map(Some).ok_or_else(invalid_arguments),
        Some(_) => Err(invalid_arguments()),
    }
}

/// Rendu d'une issue de `search_entries` de ./search.rs : donnée convertie comme les autres
/// fonctions (`json_to_dynamic` — `distance` rendu `()` en mode dégradé) ; refus de `validate`
/// (`InvalidQuery` : requête ou seuil) → `invalid arguments` sans nommer la borne ; tout autre
/// échec → `internal error` (traduction aux messages fixes de ./host.sdd, précédent
/// `From<EmbeddingFailure>` de `/src/lymaille/resource_module.rs`).
///
/// # Errors
///
/// [`HostCallError`] portant `invalid arguments` ou `internal error` ; « internal error » aussi
/// si la valeur ne se sérialise pas.
#[cfg(feature = "embedding")]
fn rendu_recherche(
    issue: Result<crate::embedding::search::SearchResults<entries::EntryItem>, EmbeddingFailure>,
) -> Result<Dynamic, HostCallError> {
    match issue {
        Ok(resultats) => serde_json::to_value(resultats)
            .map(json_to_dynamic)
            .map_err(internal_error),
        Err(EmbeddingFailure::Invalid(EmbeddingError::InvalidQuery(_))) => Err(invalid_arguments()),
        Err(autre) => Err(internal_error(autre)),
    }
}

/// `feed_reader::search(query)` et `feed_reader::search(query, #{limit?, max_distance?})`
/// (amendement 2026-11-29 de ./host.sdd) : la recherche des entrées des flux suivis par
/// l'appelant, déléguée à `search_entries` de ./search.rs sur la base du service d'embedding.
/// L'identité vient de `caller_of`, jamais d'un argument ; le contrôle d'abonnement est celui de
/// la recherche, jamais redécidé ici.
///
/// # Errors
///
/// [`HostCallError`] : « invalid arguments » (requête non textuelle, clé inconnue, type faux,
/// requête ou seuil refusés par ./search.rs), ou « internal error » (pont, base).
#[cfg(feature = "embedding")]
fn recherche_pour(
    handle: &(FeedsService, EmbeddingService, String),
    args: &mut [Dynamic],
) -> Result<Dynamic, HostCallError> {
    let Some(premier) = args.first() else {
        return Err(invalid_arguments());
    };
    let Some(query) = premier.clone().try_cast::<String>() else {
        return Err(invalid_arguments());
    };
    let options = match args.get(1) {
        None => JsonMap::new(),
        Some(second) => table_options(second, &["limit", "max_distance"])?,
    };
    let limit = champ_u64(&options, "limit")?;
    let max_distance = champ_f64(&options, "max_distance")?;
    let (service, embedding, subject) = handle;
    let user_id = appelant(service, subject)?;
    match block_on(super::search::search_entries(
        embedding,
        user_id,
        SearchParams {
            query,
            limit,
            max_distance,
        },
    )) {
        Ok(issue) => rendu_recherche(issue),
        Err(pont) => Err(internal_error(pont)),
    }
}

#[cfg(test)]
mod tests {
    use super::FeedsHostModule;
    #[cfg(feature = "embedding")]
    use crate::embedding::config::EmbeddingService;
    use crate::feeds::config::{FeedsLimits, FeedsService};
    use crate::feeds::entity::{entry, feed, subscription};
    use crate::feeds::fetch::SystemResolver;
    use crate::feeds::policy::{FeedsNetPolicy, IpNet};
    #[cfg(feature = "embedding")]
    use crate::feeds::vector::register_feed_entries;
    use crate::lymaille::host_module::{
        HostAccess, HostCall, HostModule, HostModules, HostSelect, mount_host_modules,
    };
    use crate::lymaille::resource_module::dynamic_to_json;
    use crate::migration::Migrator;
    use crate::users::resolve_user;
    use rhai::{Dynamic, EvalAltResult};
    use sea_orm::ActiveValue::{NotSet, Set};
    #[cfg(feature = "embedding")]
    use sea_orm::DbBackend;
    #[cfg(feature = "embedding")]
    use sea_orm::MockDatabase;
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
        for (name, module) in mount_host_modules(&registry, db, &HostCall::new(subject), HostSelect::All) {
            let _registered = engine.register_static_module(name, Arc::new(module));
        }
        engine
    }

    /// Moteur Rhai avec le module `feed_reader` construit par l'appelant, monté par
    /// `mount_host_modules` pour `subject` (forme des Scenario avec `with_search`, case V9).
    #[cfg(feature = "embedding")]
    fn engine_avec_module(db: DatabaseConnection, module: FeedsHostModule, subject: &str) -> rhai::Engine {
        let mut registry = HostModules::new();
        registry
            .register(Arc::new(module))
            .expect("`feed_reader` s'enregistre");
        let mut engine = rhai::Engine::new();
        for (name, module) in mount_host_modules(&registry, db, &HostCall::new(subject), HostSelect::All) {
            let _registered = engine.register_static_module(name, Arc::new(module));
        }
        engine
    }

    /// Service d'embedding portant la cible des entrées sur une base PostgreSQL fictive à
    /// zéro attente (patron du témoin de `./search.rs`, `DatabaseConnection` cloné avant
    /// consommation) : toute requête qui y arriverait panique, et le journal vide prouve que
    /// le refus la précède.
    #[cfg(feature = "embedding")]
    fn service_recherche_sans_attente() -> (EmbeddingService, DatabaseConnection) {
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let temoin = db.clone();
        let service =
            register_feed_entries(EmbeddingService::new(db).expect("la base PostgreSQL fictive se monte"))
                .expect("la cible des entrées de flux s'enregistre");
        (service, temoin)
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
        let mut names: Vec<&str> = module
            .functions(&HostCall::new("ana"))
            .into_iter()
            .map(|f| f.name)
            .collect();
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
        let mounted = mount_host_modules(&registry, b.db.clone(), &HostCall::new("ana"), HostSelect::All);
        let montes: Vec<&str> = mounted.iter().map(|(name, _)| *name).collect();
        assert_eq!(montes, ["feed_reader"], "monté sous le nom `feed_reader`");
    }

    // ——— Case V9 (amendement 2026-11-29, DSD `embedding` `FR-8`) : la face recherche ———

    // Must : « Sans `with_search`, aucune fonction `search` n'est exposée. »
    #[cfg(feature = "embedding")]
    #[tokio::test(flavor = "multi_thread")]
    async fn sans_with_search_aucune_fonction_search_n_est_exposee() {
        let b = banc().await;
        let module = FeedsHostModule::new(b.service.clone());
        let mut names: Vec<&str> = module
            .functions(&HostCall::new("ana"))
            .into_iter()
            .map(|f| f.name)
            .collect();
        names.sort_unstable();
        assert_eq!(
            names,
            ["entries", "entry", "subscriptions"],
            "le module construit par `new` n'expose aucune recherche"
        );
        // Et sur le moteur monté : l'appel `search` est une fonction inconnue, rien n'est exécuté.
        let engine = engine_for(b.db.clone(), b.service.clone(), "ana");
        let message = error_text(engine.eval::<Dynamic>(r#"feed_reader::search("recherche")"#));
        assert!(
            message.contains("Function not found"),
            "`search` est une fonction inconnue du module sans recherche : {message}"
        );
    }

    // Must : « `with_search` panique si les entrées ne sont pas enregistrées dans le service. »
    #[cfg(feature = "embedding")]
    #[test]
    #[should_panic(expected = "miryad_feeds_entries")]
    fn with_search_exige_des_entrees_enregistrees() {
        let service = FeedsService::with_lookup(
            MockDatabase::new(DbBackend::Postgres).into_connection(),
            FeedsNetPolicy::default(),
            FeedsLimits::default(),
            |_| None,
            Arc::new(SystemResolver),
        )
        .expect("le service de test se construit");
        let sans_cible = EmbeddingService::new(MockDatabase::new(DbBackend::Postgres).into_connection())
            .expect("la base PostgreSQL fictive se monte");
        let _module = FeedsHostModule::new(service).with_search(sans_cible);
    }

    // Must : « `options` : table `{limit?, max_distance?}`, clé inconnue ou type faux :
    // `invalid arguments` ; une requête refusée par ./search.sdd : `invalid arguments` » — les
    // refus précèdent toute requête d'embedding (mock à zéro attente, patron de ./search.rs).
    #[cfg(feature = "embedding")]
    #[tokio::test(flavor = "multi_thread")]
    async fn les_refus_fixes_de_search_precedent_toute_requete() {
        let b = banc().await;
        let (embedding, temoin) = service_recherche_sans_attente();
        let engine = engine_avec_module(
            b.db.clone(),
            FeedsHostModule::new(b.service.clone()).with_search(embedding),
            "ana",
        );
        for script in [
            r#"feed_reader::search("recherche", #{user_id: 2})"#,
            r#"feed_reader::search("recherche", #{limit: "deux"})"#,
            r#"feed_reader::search("recherche", #{max_distance: "proche"})"#,
            r"feed_reader::search(42)",
            r#"feed_reader::search("")"#,
            r#"feed_reader::search("   ")"#,
            r#"feed_reader::search("recherche", #{max_distance: 3.0})"#,
        ] {
            assert_eq!(
                error_text(engine.eval::<Dynamic>(script)),
                "invalid arguments",
                "refus fixe attendu pour `{script}`"
            );
        }
        assert!(
            temoin.into_transaction_log().is_empty(),
            "le refus precede toute requete d'embedding"
        );
    }

    // Exposes (amendement) : « `with_search` ajoute `search(query)` et `search(query, options)` »
    // — deux arités, rien d'autre.
    #[cfg(feature = "embedding")]
    #[tokio::test(flavor = "multi_thread")]
    async fn avec_with_search_le_module_ajoute_les_deux_arites_de_search() {
        let b = banc().await;
        let (embedding, _temoin) = service_recherche_sans_attente();
        let module = FeedsHostModule::new(b.service.clone()).with_search(embedding);
        assert_eq!(module.name(), "feed_reader", "le module reste `feed_reader`");
        assert_eq!(
            module.access(),
            HostAccess::Authenticated,
            "la politique reste Authenticated"
        );
        let mut foncs: Vec<(&str, usize)> = module
            .functions(&HostCall::new("ana"))
            .into_iter()
            .map(|f| (f.name, f.params))
            .collect();
        foncs.sort_unstable();
        assert_eq!(
            foncs,
            [
                ("entries", 1),
                ("entry", 1),
                ("search", 1),
                ("search", 2),
                ("subscriptions", 1),
            ],
            "les trois fonctions de lecture et `search` sous ses deux arités, rien d'autre"
        );
    }

    /// Tests exigeant PostgreSQL + pgvector : convention de `../embedding/test_support.sdd`,
    /// banc `MIRYAD_TEST_PG_URL=… cargo test --all-features -- --ignored banc_pg`.
    #[cfg(feature = "embedding")]
    mod banc_pg {
        use super::FeedsHostModule;
        use super::error_text;
        use super::rendu;
        use super::service;
        use crate::embedding::config::EmbeddingService;
        use crate::embedding::reconcile::reconcile;
        use crate::embedding::test_support::ScriptedProvider;
        use crate::embedding::test_support::pg_db;
        use crate::feeds::entity::{entry, feed, subscription};
        use crate::feeds::vector::register_feed_entries;
        use crate::lymaille::host_module::{HostCall, HostModules, HostSelect, mount_host_modules};
        use crate::migration::Migrator;
        use crate::users::resolve_user;
        use rhai::Dynamic;
        use sea_orm::ActiveModelTrait as _;
        use sea_orm::ActiveValue::{NotSet, Set};
        use sea_orm::DatabaseConnection;
        use sea_orm_migration::MigratorTrait as _;
        use serde_json::json;
        use std::sync::Arc;

        /// Base PostgreSQL du banc ouverte par `pg_db`, migrations de la crate posées (patron du
        /// `banc_pg` de ./search.rs) : sous `feeds` et `embedding`, `Migrator::up` porte aussi la
        /// vectorisation de `miryad_feeds_entries`.
        async fn base() -> DatabaseConnection {
            let db = pg_db().await;
            Migrator::up(&db, None)
                .await
                .expect("les tables de la crate se posent sur le banc");
            db
        }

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

        /// Entrée d'un flux, par l'entité (titre seul, patron de ./search.rs : le texte
        /// vectorisé est le titre), rend son `id`.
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

        /// Moteur Rhai pour `subject` avec le module donné, monté par `mount_host_modules`.
        fn moteur(db: DatabaseConnection, module: FeedsHostModule, subject: &str) -> rhai::Engine {
            let mut registry = HostModules::new();
            registry
                .register(Arc::new(module))
                .expect("`feed_reader` s'enregistre");
            let mut engine = rhai::Engine::new();
            for (name, module) in mount_host_modules(&registry, db, &HostCall::new(subject), HostSelect::All)
            {
                let _registered = engine.register_static_module(name, Arc::new(module));
            }
            engine
        }

        // ——— Scenario : « un script cherche dans ses flux » ———
        // `flavor = "multi_thread"` obligatoire : le script passe par l'enrobage `Guarded` et le
        // pont `block_on` (trame de `./host.rs` tests, patron F19) — sur un runtime
        // `current_thread`, le pont refuse sans sonder le future (troisième stratégie de
        // `vynil_core::rt::block_on`) et toute fonction du module rendrait `internal error`,
        // banc PostgreSQL ou non.
        #[tokio::test(flavor = "multi_thread")]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_un_script_cherche_dans_ses_flux() {
            let db = base().await;
            let ana = resolve_user(&db, "ana", None)
                .await
                .expect("le compte local d'ana")
                .id;
            let ben = resolve_user(&db, "ben", None)
                .await
                .expect("le compte local de ben")
                .id;
            let flux_ana = flux(&db, "https://exemple.ana/hote").await;
            let flux_ben = flux(&db, "https://exemple.ben/hote").await;
            abonner(&db, ana, flux_ana).await;
            abonner(&db, ben, flux_ben).await;
            let a1 = entree(&db, flux_ana, "h1", "Alpha premier").await;
            let a2 = entree(&db, flux_ana, "h2", "Alpha second").await;
            let _a3 = entree(&db, flux_ana, "h3", "Alpha lointain").await;
            let _b1 = entree(&db, flux_ben, "h4", "Beta partage").await;

            // Vectorisation scriptée (patron de ./search.rs) : la requête est proche de `Beta
            // partage` — chez ben — puis des deux premières entrées d'ana ; la troisième est
            // orthogonale.
            let script = ScriptedProvider::nouveau("m1", 3)
                .avec_vecteur("recherche", vec![1.0, 0.0, 0.0])
                .avec_vecteur("Alpha premier", vec![1.0, 0.1, 0.0])
                .avec_vecteur("Alpha second", vec![1.0, 0.2, 0.0])
                .avec_vecteur("Alpha lointain", vec![0.0, 1.0, 0.0])
                .avec_vecteur("Beta partage", vec![1.0, 0.01, 0.0]);
            let embedding = register_feed_entries(
                EmbeddingService::new(db.clone())
                    .expect("le service d'embedding se monte")
                    .with_provider(Arc::new(script))
                    .expect("le fournisseur se monte"),
            )
            .expect("les entrees s'enregistrent");
            let rapport = reconcile(&embedding).await.expect("la vectorisation reussit");
            assert_eq!(rapport.embedded, 4, "les quatre entrees sont vectorisees");

            // Le module avec `with_search` : le script d'ana cherche, limite a deux.
            let module = FeedsHostModule::new(service(db.clone())).with_search(embedding);
            let engine = moteur(db.clone(), module, "ana");
            let value = engine
                .eval::<Dynamic>(
                    r#"
                    let trouvees = feed_reader::search("recherche", #{limit: 2});
                    #{
                        ids: trouvees.items.map(|h| h.item.id),
                        degraded: trouvees.degraded,
                    }
                    "#,
                )
                .expect("le script d'ana cherche dans ses flux");
            let rendu = rendu(&value);
            assert_eq!(rendu["degraded"], json!(false), "voie vectorielle : pas de repli");
            assert_eq!(
                rendu["ids"],
                json!([a1, a2]),
                "deux entrees de ses flux au plus, par distance croissante, jamais celle de ben"
            );
            assert_ne!(rendu["ids"], json!([]), "la recherche rend des entrees");

            // La cle inconnue `user_id` est refusee.
            assert_eq!(
                error_text(engine.eval::<Dynamic>(r#"feed_reader::search("recherche", #{user_id: 2})"#)),
                "invalid arguments",
                "une cle inconnue est refusee"
            );

            // Le module monte sans `with_search` : la fonction est introuvable, aux deux arites.
            let sans_recherche = FeedsHostModule::new(service(db.clone()));
            let engine_sans = moteur(db.clone(), sans_recherche, "ana");
            for script in [
                r#"feed_reader::search("recherche")"#,
                r#"feed_reader::search("recherche", #{limit: 2})"#,
            ] {
                let message = error_text(engine_sans.eval::<Dynamic>(script));
                assert!(
                    message.contains("Function not found"),
                    "`search` est une fonction inconnue du module sans recherche ({script}) : {message}"
                );
            }
        }
    }
}
