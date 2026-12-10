//! Modules Rhai de l'hôte, registre `HostModules` et enrobage d'autorité (`src/lymaille/
//! host_module.sdd`, DSD `scripts-hote#FR-1` à `FR-3`, `DEC-4`). L'application déclare un
//! [`HostModule`] : nom, politique d'accès fermée ([`HostAccess`]) et fonctions ([`HostFunction`]).
//! `mount_host_modules` monte le module et **enrobe chaque fonction** d'un contrôle central,
//! exécuté avant chaque appel sur un principal relu en base (`lymaille#FR-4`, précédent :
//! `resource_module`) : un module n'a pas à réimplémenter l'autorité. Le registre [`HostModules`]
//! est une valeur du montage (précédent : `ResourceRegistry`), distincte de `LymailleHost` : une
//! collision de nom échoue au démarrage ([`HostModules::register`]). Aucun principal n'est gardé
//! entre deux appels, la connexion n'est jamais passée au module. Compile sous la feature
//! `lymaille` (gating porté par `../mod.rs`, lui-même gated dans `src/lib.rs`).

use std::any::TypeId;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rhai::plugin::{PluginFunc, RhaiFunc};
use rhai::{Dynamic, EvalAltResult, FuncRegistration, Module, NativeCallContext, Position};
use sea_orm::DatabaseConnection;
use vynil_core::rt::block_on;

use super::error::LymailleError;
use super::interactive::EventHub;
use super::interactive::hub::HOST_INVALID;
use crate::lymaille::identity::caller_of;
use ::lymaille::SessionId;

/// Noms de modules Rhai réservés par la crate : les modules déjà montés par l'assemblage
/// (`resources` de `resource_module`, les modules natifs de `lymaille` et de l'inspection des
/// sessions, et les modules de Memory des sessions d'agents, `natives::MEMORY_MODULE_NAMES`). Un
/// [`HostModule`] d'hôte ne peut pas les usurper ([`HostModules::register`], DSD `scripts-hote#FR-1`,
/// `memoire-semantique#FR-1`). Amendement du 2026-12-09 (lot 9, run W2) : la liste couvre **tous**
/// les noms natifs de `lymaille` 0.7.0 rendus par `native_modules` — aucun nom natif ne peut être
/// usurpé par un module d'hôte.
pub const RESERVED_MODULE_NAMES: &[&str] = &[
    "resources",
    "result",
    "contexts",
    "inspect",
    "sessions",
    "memory_session",
    "memory_user",
    "memory_shared",
    "todo",
    "delegate",
    "watch",
    "session",
    "toolset_builder",
];

/// Politique d'accès d'un [`HostModule`] — énumération fermée (DSD `scripts-hote#OI-1`) : pas de
/// décision de l'hôte par appel, la politique est relue par l'enrobage central avant chaque appel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostAccess {
    /// Tout compte local résolu par `subject` accède ; un `subject` sans compte est refusé.
    Authenticated,
    /// Seul un membre du groupe `admin` (relu à l'appel) accède.
    AdminOnly,
}

/// Échec applicatif d'une fonction d'hôte : texte rendu tel quel au script, sans contenu secret
/// (responsabilité de l'hôte — la crate n'y ajoute ni code `MRD-*` ni détail technique).
#[derive(Debug, Clone)]
pub struct HostCallError(String);

impl HostCallError {
    /// Un échec portant le texte applicatif rendu au script.
    #[must_use]
    pub fn new(text: impl Into<String>) -> Self {
        Self(text.into())
    }

    /// Le texte porté, rendu tel quel par l'enrobage.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.0
    }
}

/// Le corps d'une [`HostFunction`] : les arguments Rhai déjà déballés en [`Dynamic`] en entrée,
/// la valeur rendue ou un [`HostCallError`] en sortie.
type HostFn = Arc<dyn Fn(&mut [Dynamic]) -> Result<Dynamic, HostCallError> + Send + Sync>;

/// Émetteur lié à **une** session interactive (DSD `scripts-hote#FR-8`, `DEC-7`) : construit par
/// [`EventHub::host_session`] seulement, il ne publie que dans sa session, jamais dans une autre,
/// même du même `subject`.
#[derive(Clone)]
pub struct HostSession {
    id: SessionId,
    hub: EventHub,
}

impl HostSession {
    /// Construit par [`EventHub::host_session`] seulement.
    pub(crate) fn new(id: SessionId, hub: EventHub) -> Self {
        Self { id, hub }
    }

    /// L'identifiant de la session liée.
    #[must_use]
    pub fn id(&self) -> &str {
        self.id.as_str()
    }

    /// Publie `SessionEventKind::Host { kind, payload }` dans la session liée, au travers du hub
    /// (mêmes bornes que [`EventHub::publish_host`]).
    ///
    /// # Errors
    ///
    /// [`HostCallError`] au texte fixe `host event invalid` : `kind` vide, ou `payload` au-delà de
    /// `HOST_PAYLOAD_MAX` octets. Le payload n'apparaît jamais dans l'erreur.
    pub fn emit(&self, kind: &str, payload: serde_json::Value) -> Result<(), HostCallError> {
        self.hub
            .publish_host(&self.id, kind, payload)
            .map_err(|_| HostCallError::new(HOST_INVALID))
    }
}

impl std::fmt::Debug for HostSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HostSession").field("id", &self.id()).finish()
    }
}

/// Contexte d'appel d'un [`HostModule`] (DSD `scripts-hote#FR-8`, `DEC-7`) : le `subject` de
/// l'appelant et, seulement en session interactive, la [`HostSession`] qui l'appelle. Absente
/// pour un script (`ScriptRunner`) et un sous-agent de workflow.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct HostCall {
    subject: String,
    session: Option<HostSession>,
}

impl HostCall {
    /// Contexte sans session (script, step batch, sous-agent).
    #[must_use]
    pub fn new(subject: impl Into<String>) -> Self {
        Self {
            subject: subject.into(),
            session: None,
        }
    }

    /// Le même contexte, lié à la session interactive `session`.
    #[must_use]
    pub fn with_session(mut self, session: HostSession) -> Self {
        self.session = Some(session);
        self
    }

    /// Le `subject` de l'appelant.
    #[must_use]
    pub fn subject(&self) -> &str {
        &self.subject
    }

    /// La session interactive qui appelle, ou `None` hors session.
    #[must_use]
    pub fn session(&self) -> Option<&HostSession> {
        self.session.as_ref()
    }
}

/// Une fonction publiée par un [`HostModule`] : `call` reçoit les arguments Rhai déjà déballés
/// en [`Dynamic`] (taille `params`) et rend une valeur Rhai ou un [`HostCallError`].
pub struct HostFunction {
    /// Nom de la fonction — identifiant ASCII (`[A-Za-z_][A-Za-z0-9_]*`, contrat de
    /// [`is_module_name`]), appelée par `module::nom(...)`.
    pub name: &'static str,
    /// Arité contractuelle : un appel d'une arité différente est une fonction inconnue pour Rhai.
    pub params: usize,
    /// Le corps, appelé par l'enrobage seulement la politique satisfaite.
    pub call: HostFn,
}

/// Un module d'hôte : nom, politique d'accès et fabrique de ses fonctions pour un `subject`
/// (DSD `scripts-hote#FR-1`). La politique n'est jamais redécidée par le module : l'enrobage
/// central la vérifie avant chaque appel (`FR-2`).
pub trait HostModule: Send + Sync {
    /// Nom du module — un nom de module valide ([`is_module_name`], grammaire ASCII : le nom doit
    /// aussi pouvoir servir de nom de module pour l'enregistrement), ni réservé ni déjà pris
    /// (contrôlé à l'enregistrement, [`HostModules::register`]).
    fn name(&self) -> &'static str;

    /// Politique d'accès fermée du module.
    fn access(&self) -> HostAccess;

    /// Les fonctions publiées pour ce `subject`, appelées au montage uniquement.
    fn functions(&self, call: &HostCall) -> Vec<HostFunction>;
}

/// Choix des modules à monter : [`HostSelect::All`] pour une session interactive ou un step
/// batch (`FR-3`, `subject` = celui du déclencheur en batch, `lymaille#FR-10`) ;
/// [`HostSelect::Named`] pour un script, restreint à `script_grants.modules` (DSD `DEC-2`).
#[derive(Debug, Clone, Copy)]
pub enum HostSelect<'a> {
    /// Tous les modules enregistrés.
    All,
    /// Seulement ceux nommés dans l'ensemble ; un nom inconnu du registre est ignoré.
    Named(&'a BTreeSet<String>),
}

/// Valeur du montage : les modules d'hôte enregistrés par l'application, triés par nom
/// (précédent : `ResourceRegistry`, DSD `scripts-hote#DEC-4`). `Default` est un registre vide.
#[derive(Default)]
pub struct HostModules {
    modules: BTreeMap<&'static str, Arc<dyn HostModule>>,
}

impl HostModules {
    /// Registre vide.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Enregistre un module, rend `&mut Self` pour l'enchaînement.
    ///
    /// # Errors
    ///
    /// [`LymailleError::Config`] nommant le module si son nom est réservé
    /// ([`RESERVED_MODULE_NAMES`]), déjà enregistré, ou n'est pas un nom de module valide
    /// ([`is_module_name`], grammaire ASCII) — une collision échoue au démarrage (DSD
    /// `scripts-hote#FR-1`).
    pub fn register(&mut self, module: Arc<dyn HostModule>) -> Result<&mut Self, LymailleError> {
        let name = module.name();
        if RESERVED_MODULE_NAMES.contains(&name) || self.modules.contains_key(name) || !is_module_name(name) {
            return Err(LymailleError::Config(format!(
                "host module name reserved or taken: {name}"
            )));
        }
        self.modules.insert(name, module);
        Ok(self)
    }

    /// Le module enregistré sous `name`, ou `None`.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&Arc<dyn HostModule>> {
        self.modules.get(name)
    }

    /// Les noms enregistrés, triés (`BTreeMap`).
    #[must_use]
    pub fn names(&self) -> Vec<&'static str> {
        self.modules.keys().copied().collect()
    }

    /// Les noms des modules `AdminOnly` — lus par le contrôle d'accord de modules
    /// (`identity::check_grants`, DSD `lymaille#FR-9`, `scripts-hote#FR-2`).
    #[must_use]
    pub fn admin_only_names(&self) -> Vec<&'static str> {
        self.modules
            .iter()
            .filter(|(_, module)| module.access() == HostAccess::AdminOnly)
            .map(|(name, _)| *name)
            .collect()
    }
}

/// Vrai si `name` est un nom de module valide : grammaire ASCII `[A-Za-z_][A-Za-z0-9_]*`, non
/// vide (`host_module.sdd`). Volontairement plus stricte que celle de Rhai, unicode-aware
/// (`rhai::is_valid_identifier` n'est public que sous la feature `internals`, absente du graphe)
/// : le nom doit aussi pouvoir servir de nom de module pour l'enregistrement. Seule copie de la
/// crate — `definitions::context_type` l'appellera au cycle suivant.
#[must_use]
pub fn is_module_name(name: &str) -> bool {
    let mut chars = name.chars();
    matches!(chars.next(), Some(c) if matches!(c, 'a'..='z' | 'A'..='Z' | '_'))
        && chars.all(|c| matches!(c, 'a'..='z' | 'A'..='Z' | '0'..='9' | '_'))
}

/// Message Rhai fixe porté par `ErrorRuntime` (forme de `resource_module`).
fn runtime_error(message: &str) -> EvalAltResult {
    EvalAltResult::ErrorRuntime(Dynamic::from(message.to_string()), Position::NONE)
}

/// Panne d'infrastructure (pont refusé, `DbErr`) : détail en `tracing::warn!`, jamais de contenu
/// de ligne ou de session dans la trace ni dans le message rendu — `internal error`.
fn internal_error(detail: impl std::fmt::Display) -> EvalAltResult {
    tracing::warn!("lymaille host modules: {detail}");
    runtime_error("internal error")
}

/// L'enrobage d'une fonction d'hôte (DSD `scripts-hote#FR-2`) : avant chaque appel, le principal
/// du `subject` est relu en base via le pont `block_on` de `resource_module`, puis la politique
/// est appliquée. Aucun principal n'est gardé entre deux appels.
struct Guarded {
    db: DatabaseConnection,
    subject: String,
    access: HostAccess,
    call: HostFn,
}

impl PluginFunc for Guarded {
    fn call(
        &self,
        _context: Option<NativeCallContext>,
        args: &mut [&mut Dynamic],
    ) -> Result<Dynamic, Box<EvalAltResult>> {
        let principal = match block_on(caller_of(&self.db, &self.subject)) {
            // Refus du pont lui-même : panne d'infrastructure, trace et échec fermé.
            Err(bridge) => return Err(Box::new(internal_error(bridge))),
            Ok(Err(LymailleError::UnknownSubject)) => {
                return Err(Box::new(runtime_error("no account for this session")));
            }
            // `Store` (DbErr de la lecture du compte ou du groupe) et toute autre cause : détail
            // en trace expurgée, message fixe.
            Ok(Err(other)) => return Err(Box::new(internal_error(other))),
            Ok(Ok(principal)) => principal,
        };
        if self.access == HostAccess::AdminOnly && !principal.is_admin {
            return Err(Box::new(runtime_error("forbidden")));
        }
        // Clone, jamais `take` : un appel ne vide aucune variable du script (`host_module.sdd`, amendement arité 0).
        let mut owned: Vec<Dynamic> = args.iter().map(|arg| (**arg).clone()).collect();
        (self.call)(&mut owned).map_err(|err| Box::new(runtime_error(err.message())))
    }

    fn is_method_call(&self) -> bool {
        false
    }

    fn has_context(&self) -> bool {
        false
    }

    /// Vrai : l'enrobage ne modifie jamais ses arguments. Sans ce drapeau, Rhai 1.27 lit le premier
    /// argument de toute fonction non pure (`func_call.rs:1043`) et fait paniquer un appel d'arité 0.
    fn is_pure(&self) -> bool {
        true
    }

    /// Vrai, et c'est lui qui compte : l'enrobage lit la base et ses effets ne sont pas constants.
    /// Seules les fonctions non volatiles sont repliées à la compilation (`non_volatile_only`, rhai
    /// `func_call.rs:563`) : `is_pure` seul ne suffirait pas à empêcher ce repliement.
    fn is_volatile(&self) -> bool {
        true
    }
}

/// Monte les modules du registre pour `subject` : `All` pour une session interactive ou un step
/// batch (`FR-3`), `Named` pour un script (`script_grants.modules`, DSD `DEC-2`) — un nom inconnu
/// est ignoré. Chaque fonction est enregistrée en brut (enrobage `Guarded`, `FR-2`) sous son
/// arité `params` : un appel d'une arité différente est une fonction inconnue pour Rhai. Le
/// montage ne lit pas la base ; la politique est relue à chaque appel, aucun principal en cache.
// signature contractuelle de ./host_module.sdd : `db` est passé par valeur, à la manière de
// `resources_module`, et cloné dans chaque enrobage — pas une référence.
#[allow(clippy::needless_pass_by_value)]
#[must_use]
pub fn mount_host_modules(
    registry: &HostModules,
    db: DatabaseConnection,
    call: &HostCall,
    select: HostSelect<'_>,
) -> Vec<(&'static str, Module)> {
    registry
        .modules
        .iter()
        .filter(|(name, _)| match select {
            HostSelect::All => true,
            HostSelect::Named(noms) => noms.iter().any(|nom| nom.as_str() == **name),
        })
        .map(|(name, module)| {
            let mut rhai_module = Module::new();
            for function in module.functions(call) {
                let guarded = Guarded {
                    db: db.clone(),
                    subject: call.subject().to_string(),
                    access: module.access(),
                    call: function.call,
                };
                // Enregistrement brut à `params` emplacements de `Dynamic` (précédent
                // `resource_module` pour le pont, `FuncRegistration::set_into_module_raw` sous son nom de
                // l'API `FuncRegistration` en rhai 1.27) : l'arité porte la clé de résolution,
                // un appel d'une autre arité est `Function not found`.
                let _metadata = FuncRegistration::new(function.name).set_into_module_raw(
                    &mut rhai_module,
                    vec![TypeId::of::<Dynamic>(); function.params],
                    RhaiFunc::from(guarded),
                );
            }
            (*name, rhai_module)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lymaille::interactive::SessionEventKind;
    use crate::lymaille::interactive::hub::HOST_PAYLOAD_MAX;
    use crate::lymaille::resource_module::dynamic_to_json;
    use crate::test_pg::test_db;
    use crate::test_pg::test_db_bare;
    use crate::users::membership::{self, sync_group_memberships};
    use crate::users::resolve_user;
    use rhai::{Dynamic, EvalAltResult};
    use sea_orm::{ColumnTrait, ConnectionTrait, DatabaseConnection, EntityTrait, QueryFilter};
    use serde_json::{Value as JsonValue, json};
    use std::collections::BTreeSet;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    /// Module factice `dashboard` (et ses variantes `a`/`b`) : une fonction `show(x)` d'arité 1
    /// qui rend `x` et compte ses exécutions — les Scenario prouvent que l'enrobage décide avant
    /// ou après, jamais la fonction elle-même.
    struct Fixture {
        name: &'static str,
        access: HostAccess,
        calls: Arc<AtomicUsize>,
    }

    impl HostModule for Fixture {
        fn name(&self) -> &'static str {
            self.name
        }
        fn access(&self) -> HostAccess {
            self.access
        }
        fn functions(&self, _call: &HostCall) -> Vec<HostFunction> {
            let calls = self.calls.clone();
            vec![HostFunction {
                name: "show",
                params: 1,
                call: Arc::new(move |args: &mut [Dynamic]| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(args.first().cloned().unwrap_or(Dynamic::UNIT))
                }),
            }]
        }
    }

    fn fixture(name: &'static str, access: HostAccess) -> (Arc<dyn HostModule>, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        (
            Arc::new(Fixture {
                name,
                access,
                calls: calls.clone(),
            }),
            calls,
        )
    }

    /// Base migrée (`./test_pg.sdd`, case W5 : SQLite mémoire ou schéma neuf du banc selon
    /// `MIRYAD_TEST_PG_URL`).
    async fn migrated_db() -> DatabaseConnection {
        test_db().await
    }

    /// Moteur Rhai avec tous les modules du registre montés pour `subject` — exécution de
    /// scripts réels, jamais d'appel Rust contournant l'enrobage.
    fn engine_with(registry: &HostModules, db: DatabaseConnection, subject: &str) -> rhai::Engine {
        engine_with_call(registry, db, &HostCall::new(subject))
    }

    /// Moteur Rhai avec tous les modules du registre montés pour le contexte `call`.
    fn engine_with_call(registry: &HostModules, db: DatabaseConnection, call: &HostCall) -> rhai::Engine {
        let mut engine = rhai::Engine::new();
        for (name, module) in mount_host_modules(registry, db, call, HostSelect::All) {
            let _registered = engine.register_static_module(name, Arc::new(module));
        }
        engine
    }

    /// Texte de l'erreur d'un script qui doit échouer (forme de `resource_module`) : le message
    /// porté par `ErrorRuntime`, ou le `Display` de l'erreur de Rhai elle-même.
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

    // ——— Scenario : « un nom réservé ou en double échoue à l'enregistrement » ———
    #[test]
    fn register_refuses_reserved_duplicate_and_invalid_names() {
        let mut registry = HostModules::default();
        assert!(
            registry.names().is_empty() && registry.admin_only_names().is_empty(),
            "`Default` est un registre vide"
        );

        let module = fixture("resources", HostAccess::Authenticated).0;
        assert!(
            matches!(&registry.register(module), Err(LymailleError::Config(message))
                if message == "host module name reserved or taken: resources"),
            "`resources` est réservé et n'entre pas dans le registre"
        );

        let module = fixture("dashboard", HostAccess::Authenticated).0;
        registry.register(module).expect("`dashboard` est accepté");

        let module = fixture("dashboard", HostAccess::AdminOnly).0;
        assert!(
            matches!(&registry.register(module), Err(LymailleError::Config(message))
                if message == "host module name reserved or taken: dashboard"),
            "le second `dashboard` est un doublon"
        );

        let module = fixture("bad name", HostAccess::Authenticated).0;
        assert!(
            matches!(&registry.register(module), Err(LymailleError::Config(message))
                if message == "host module name reserved or taken: bad name"),
            "`bad name` n'est pas un nom de module valide (`is_module_name`)"
        );

        for name in RESERVED_MODULE_NAMES {
            let module = fixture(name, HostAccess::Authenticated).0;
            assert!(
                matches!(&registry.register(module), Err(LymailleError::Config(message))
                    if message == &format!("host module name reserved or taken: {name}")),
                "`{name}` est réservé"
            );
        }

        assert!(
            registry.get("dashboard").is_some(),
            "le module accepté est récupérable"
        );
        assert!(
            registry.get("resources").is_none(),
            "un refusé n'est jamais entré"
        );
        assert_eq!(registry.names(), vec!["dashboard"], "`names()` est trié");
    }

    // ——— Amendement 2026-11-11 : `register` sous grammaire ASCII stricte ———
    #[test]
    fn register_refuses_a_non_ascii_module_name() {
        let mut registry = HostModules::default();
        let module = fixture("café", HostAccess::Authenticated).0;
        assert!(
            matches!(&registry.register(module), Err(LymailleError::Config(message))
                if message == "host module name reserved or taken: café"),
            "`café` n'est pas un nom de module ASCII : `register` doit rendre `Config` nommant le module"
        );
        assert!(
            registry.get("café").is_none(),
            "un nom refusé n'entre jamais dans le registre"
        );
    }

    // ——— Amendement 2026-11-11 : grammaire ASCII `[A-Za-z_][A-Za-z0-9_]*` ———
    #[test]
    fn is_module_name_accepts_ascii_and_refuses_the_rest() {
        for name in ["a", "_a", "a1"] {
            assert!(is_module_name(name), "`{name}` est un nom de module valide");
        }
        for name in ["1a", "a b", "a-b", "", "é"] {
            assert!(
                !is_module_name(name),
                "`{name}` n'est pas un nom de module valide"
            );
        }
    }

    // ——— Scenario : « les noms de mémoire sont réservés » ———
    #[test]
    fn memory_names_are_reserved() {
        let mut registry = HostModules::default();
        for name in ["memory_session", "memory_user"] {
            let module = fixture(name, HostAccess::Authenticated).0;
            assert!(
                matches!(&registry.register(module), Err(LymailleError::Config(message))
                    if message == &format!("host module name reserved or taken: {name}")),
                "`{name}` est réservé aux modules de Memory"
            );
        }
        assert!(
            registry.names().is_empty(),
            "un nom de mémoire refusé n'entre jamais dans le registre"
        );
        assert!(
            crate::lymaille::natives::MEMORY_MODULE_NAMES
                .iter()
                .all(|name| RESERVED_MODULE_NAMES.contains(name)),
            "les noms de mémoire réservés ici sont ceux que monte `natives`"
        );
    }

    // ——— Scenario : « tous les noms natifs de lymaille sont réservés » (2026-12-09) ———
    #[test]
    fn all_lymaille_native_names_are_reserved() {
        use ::lymaille::{AgentKind, native_modules};
        let mut registry = HostModules::default();
        let mut vus: BTreeSet<&'static str> = BTreeSet::new();
        for kind in [AgentKind::Work, AgentKind::Sub, AgentKind::Config] {
            for has_parent in [false, true] {
                for has_shared_memory in [false, true] {
                    for module in native_modules(kind, has_parent, has_shared_memory) {
                        let name = module.name();
                        vus.insert(name);
                        let module = fixture(name, HostAccess::Authenticated).0;
                        assert!(
                            matches!(&registry.register(module), Err(LymailleError::Config(message))
                                if message == &format!("host module name reserved or taken: {name}")),
                            "`{name}` est un nom natif de lymaille : réservé"
                        );
                        assert!(
                            RESERVED_MODULE_NAMES.contains(&name),
                            "`{name}` figure dans `RESERVED_MODULE_NAMES`"
                        );
                    }
                }
            }
        }
        // Les huit combinaisons couvrent les douze noms natifs de `lymaille` 0.7.0.
        assert_eq!(
            vus.into_iter().collect::<Vec<_>>(),
            [
                "contexts",
                "delegate",
                "inspect",
                "memory_session",
                "memory_shared",
                "memory_user",
                "result",
                "session",
                "sessions",
                "todo",
                "toolset_builder",
                "watch",
            ],
            "les noms natifs rendus par `native_modules` sont tous couverts"
        );
        assert!(
            registry.names().is_empty(),
            "aucun nom natif refusé n'entre dans le registre"
        );
    }

    // ——— Scenario : « un module réservé à l'admin est refusé après le retrait du groupe » ———
    #[tokio::test(flavor = "multi_thread")]
    async fn admin_only_module_is_refused_after_the_group_is_withdrawn() {
        let db = migrated_db().await;
        let alice = resolve_user(&db, "alice", None)
            .await
            .expect("le compte local d'alice");

        for mode in ["session interactive", "step batch (subject du déclencheur)"] {
            sync_group_memberships(&db, alice.id, &["admin".to_string()])
                .await
                .expect("alice membre du groupe admin");
            let (module, calls) = fixture("dashboard", HostAccess::AdminOnly);
            let mut registry = HostModules::new();
            registry.register(module).expect("`dashboard` s'enregistre");
            let engine = engine_with(&registry, db.clone(), "alice");

            // Arité différente de `params` : erreur Rhai de fonction inconnue, fonction non exécutée.
            let wrong_arity = engine.eval::<Dynamic>(r"dashboard::show()");
            let message = error_text(wrong_arity);
            assert!(
                message.contains("Function not found"),
                "une arité de 0 pour `params = 1` est une fonction inconnue ({mode}) : {message}"
            );
            assert_eq!(
                calls.load(Ordering::SeqCst),
                0,
                "la fonction de l'hôte n'est pas appelée"
            );

            // Premier appel : admin, il réussit.
            let first = engine
                .eval::<Dynamic>(r#"dashboard::show("ok")"#)
                .expect("un admin accède au module");
            assert_eq!(
                first
                    .clone()
                    .into_string()
                    .unwrap_or_else(|v| panic!("le témoin est rendu, obtenu : {v:?}")),
                "ok"
            );
            assert_eq!(
                calls.load(Ordering::SeqCst),
                1,
                "la fonction de l'hôte est appelée une fois"
            );

            // Retrait du groupe admin, puis rappel : la politique est relue, le principal n'est
            // jamais en cache.
            membership::Entity::delete_many()
                .filter(membership::Column::UserId.eq(alice.id))
                .exec(&db)
                .await
                .expect("retrait des appartenances d'alice");
            let second = engine.eval::<Dynamic>(r#"dashboard::show("ok")"#);
            assert_eq!(
                error_text(second),
                "forbidden",
                "le second appel, après retrait du groupe, échoue en `forbidden` ({mode})"
            );
            assert_eq!(
                calls.load(Ordering::SeqCst),
                1,
                "la fonction refusée n'est pas exécutée"
            );

            // Le montage d'un step batch (nouveau `mount_host_modules`, subject du déclencheur)
            // relit la même politique : pas de cache entre montages.
            let batch_engine = engine_with(&registry, db.clone(), "alice");
            let batch = batch_engine.eval::<Dynamic>(r#"dashboard::show("ok")"#);
            assert_eq!(
                error_text(batch),
                "forbidden",
                "le montage batch refuse aussi après le retrait ({mode})"
            );
        }
    }

    // ——— Scenario : « un subject sans compte est refusé » ———
    #[tokio::test(flavor = "multi_thread")]
    async fn subject_without_account_is_refused() {
        let db = migrated_db().await;
        let (module, calls) = fixture("dashboard", HostAccess::Authenticated);
        let mut registry = HostModules::new();
        registry.register(module).expect("`dashboard` s'enregistre");
        let engine = engine_with(&registry, db, "ghost");

        let outcome = engine.eval::<Dynamic>(r"dashboard::show(1)");
        assert_eq!(
            error_text(outcome),
            "no account for this session",
            "un `subject` sans compte est refusé par le message fixe"
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "la fonction de l'hôte n'est pas exécutée"
        );
    }

    // ——— Scenario : « Named ne monte que les modules demandés et connus » ———
    #[tokio::test(flavor = "multi_thread")]
    async fn named_mounts_only_the_requested_known_modules() {
        let db = test_db_bare().await;
        let mut registry = HostModules::new();
        let (a, _calls_a) = fixture("a", HostAccess::Authenticated);
        registry.register(a).expect("`a` s'enregistre");
        let (b, _calls_b) = fixture("b", HostAccess::AdminOnly);
        registry.register(b).expect("`b` s'enregistre");

        let demandes: BTreeSet<String> = ["a".to_string(), "inconnu".to_string()].into_iter().collect();
        let mounted = mount_host_modules(
            &registry,
            db.clone(),
            &HostCall::new("alice"),
            HostSelect::Named(&demandes),
        );
        let names: Vec<&str> = mounted.iter().map(|(name, _)| *name).collect();
        assert_eq!(names, ["a"], "`Named` ne monte que le module demandé et connu");

        let mounted = mount_host_modules(&registry, db, &HostCall::new("alice"), HostSelect::All);
        let names: Vec<&str> = mounted.iter().map(|(name, _)| *name).collect();
        assert_eq!(
            names,
            ["a", "b"],
            "`All` monte tous les modules enregistrés, triés"
        );
        assert_eq!(
            registry.admin_only_names(),
            ["b"],
            "seul `b` est réservé à l'admin"
        );
    }

    // ——— Scenario : « une panne de lecture est un échec fermé sans détail » ———
    #[tokio::test(flavor = "multi_thread")]
    async fn read_failure_is_a_closed_internal_error_without_detail() {
        let db = migrated_db().await;
        let alice = resolve_user(&db, "alice", None)
            .await
            .expect("le compte local d'alice");
        sync_group_memberships(&db, alice.id, &["admin".to_string()])
            .await
            .expect("alice membre du groupe admin");
        // La lecture du groupe échoue : la table des appartenances est retirée sous la base.
        db.execute_unprepared("DROP TABLE miryad_group_memberships")
            .await
            .expect("la table des appartenances est retirée");

        let (module, calls) = fixture("dashboard", HostAccess::Authenticated);
        let mut registry = HostModules::new();
        registry.register(module).expect("`dashboard` s'enregistre");
        let engine = engine_with(&registry, db, "alice");

        let outcome = engine.eval::<Dynamic>(r"dashboard::show(1)");
        let message = error_text(outcome);
        assert_eq!(
            message, "internal error",
            "la panne de lecture est un échec fermé"
        );
        assert!(
            !message.contains("no such table") && !message.to_lowercase().contains("dberr"),
            "le message ne porte aucun détail de la `DbErr` : {message}"
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "la fonction de l'hôte n'est pas exécutée"
        );
    }

    /// Module d'hôte `navigation` des Scenario de `DEC-7` : `show(x)` publie `ui.navigate` avec `x`,
    /// `publish(kind, x)` publie `kind`, `where()` rend l'identifiant de la session ou refuse sans
    /// session (« no session », choix de l'hôte).
    struct Navigation;

    impl HostModule for Navigation {
        fn name(&self) -> &'static str {
            "navigation"
        }
        fn access(&self) -> HostAccess {
            HostAccess::Authenticated
        }
        fn functions(&self, call: &HostCall) -> Vec<HostFunction> {
            let session = call.session().cloned();
            let show_session = session.clone();
            let publish_session = session.clone();
            vec![
                HostFunction {
                    name: "show",
                    params: 1,
                    call: Arc::new(move |args: &mut [Dynamic]| {
                        let Some(session) = &show_session else {
                            return Err(HostCallError::new("no session"));
                        };
                        let payload = args.first().and_then(dynamic_to_json).unwrap_or(JsonValue::Null);
                        session.emit("ui.navigate", payload)?;
                        Ok(Dynamic::UNIT)
                    }),
                },
                HostFunction {
                    name: "publish",
                    params: 2,
                    call: Arc::new(move |args: &mut [Dynamic]| {
                        let Some(session) = &publish_session else {
                            return Err(HostCallError::new("no session"));
                        };
                        let kind = args
                            .first()
                            .and_then(|kind| kind.clone().into_string().ok())
                            .unwrap_or_default();
                        let payload = args.get(1).and_then(dynamic_to_json).unwrap_or(JsonValue::Null);
                        session.emit(&kind, payload)?;
                        Ok(Dynamic::UNIT)
                    }),
                },
                HostFunction {
                    name: "where",
                    params: 0,
                    call: Arc::new(move |_args: &mut [Dynamic]| match &session {
                        Some(session) => Ok(Dynamic::from(session.id().to_string())),
                        None => Err(HostCallError::new("no session")),
                    }),
                },
            ]
        }
    }

    fn session_id(id: &str) -> SessionId {
        SessionId::new(id).expect("un texte non vide fait un identifiant de session")
    }

    // ——— Scenario : « une fonction d'hôte publie dans sa session seule » ———
    #[tokio::test(flavor = "multi_thread")]
    async fn host_function_publishes_in_its_own_session_only() {
        let db = migrated_db().await;
        resolve_user(&db, "alice", None)
            .await
            .expect("le compte local d'alice");
        let hub = EventHub::new(None, 16);
        hub.register(&session_id("s1"), "alice");
        hub.register(&session_id("s2"), "alice");
        let mut on_s1 = hub.subscribe("alice", &session_id("s1"));
        let mut on_s2 = hub.subscribe("alice", &session_id("s2"));
        let call = HostCall::new("alice").with_session(hub.host_session(&session_id("s1")));
        let mut registry = HostModules::new();
        registry
            .register(Arc::new(Navigation))
            .expect("`navigation` s'enregistre");
        let engine = engine_with_call(&registry, db, &call);

        let _published = engine
            .eval::<Dynamic>(r#"navigation::show(#{to: "/projets"})"#)
            .expect("la fonction publie dans sa session");
        let received = tokio::time::timeout(Duration::from_millis(500), on_s1.recv())
            .await
            .expect("un événement dans le délai")
            .expect("l'abonné de s1 reçoit");
        assert_eq!(
            received.kind,
            SessionEventKind::Host {
                kind: "ui.navigate".to_owned(),
                payload: json!({"to": "/projets"}),
            },
            "l'abonné de s1 reçoit l'événement `host` du module"
        );
        let quiet = tokio::time::timeout(Duration::from_millis(50), on_s2.recv()).await;
        assert!(quiet.is_err(), "l'abonné de s2 ne reçoit rien");
    }

    // ——— Scenario : « un payload invalide est refusé sans fuite » ———
    #[tokio::test(flavor = "multi_thread")]
    async fn host_function_refuses_invalid_payload_without_leak() {
        let db = migrated_db().await;
        resolve_user(&db, "alice", None)
            .await
            .expect("le compte local d'alice");
        let hub = EventHub::new(None, 16);
        hub.register(&session_id("s1"), "alice");
        let mut on_s1 = hub.subscribe("alice", &session_id("s1"));
        let call = HostCall::new("alice").with_session(hub.host_session(&session_id("s1")));
        let mut registry = HostModules::new();
        registry
            .register(Arc::new(Navigation))
            .expect("`navigation` s'enregistre");
        let engine = engine_with_call(&registry, db, &call);

        let empty_kind = engine.eval::<Dynamic>(r#"navigation::publish("", #{to: "/projets"})"#);
        assert_eq!(
            error_text(empty_kind),
            "host event invalid",
            "un `kind` vide est refusé par le texte fixe"
        );

        let big = "x".repeat(HOST_PAYLOAD_MAX);
        let mut scope = rhai::Scope::new();
        scope.push("big", big);
        let oversized = engine.eval_with_scope::<Dynamic>(&mut scope, "navigation::show(big)");
        assert_eq!(
            error_text(oversized),
            "host event invalid",
            "un payload au-delà de `HOST_PAYLOAD_MAX` est refusé par le texte fixe, sans le payload"
        );

        let quiet = tokio::time::timeout(Duration::from_millis(50), on_s1.recv()).await;
        assert!(quiet.is_err(), "rien n'est diffusé");
    }

    // ——— Scenario : « hors session, la fonction le sait » ———
    #[tokio::test(flavor = "multi_thread")]
    async fn host_function_without_session_knows_it_and_refuses() {
        let db = migrated_db().await;
        resolve_user(&db, "alice", None)
            .await
            .expect("le compte local d'alice");
        let call = HostCall::new("alice");
        assert!(call.session().is_none(), "sans `with_session`, aucune session");
        let mut registry = HostModules::new();
        registry
            .register(Arc::new(Navigation))
            .expect("`navigation` s'enregistre");
        let engine = engine_with_call(&registry, db, &call);

        let outcome = engine.eval::<Dynamic>("navigation::where()");
        assert_eq!(
            error_text(outcome),
            "no session",
            "la fonction voit l'absence de session et refuse par son `HostCallError`"
        );
    }

    /// Module d'hôte `gadget` du Scenario « une fonction sans argument est appelable » : `ping()`
    /// (arité 0) rend `"pong"` ; `echo(v)` (arité 1) rend `v` sans le modifier.
    struct Gadget;

    impl HostModule for Gadget {
        fn name(&self) -> &'static str {
            "gadget"
        }
        fn access(&self) -> HostAccess {
            HostAccess::Authenticated
        }
        fn functions(&self, _call: &HostCall) -> Vec<HostFunction> {
            vec![
                HostFunction {
                    name: "ping",
                    params: 0,
                    call: Arc::new(|_args: &mut [Dynamic]| Ok(Dynamic::from("pong".to_string()))),
                },
                HostFunction {
                    name: "echo",
                    params: 1,
                    call: Arc::new(|args: &mut [Dynamic]| Ok(args.first().cloned().unwrap_or(Dynamic::UNIT))),
                },
            ]
        }
    }

    // ——— Scenario : « une fonction sans argument est appelable » ———
    #[tokio::test(flavor = "multi_thread")]
    async fn zero_arity_function_is_callable_and_leaves_arguments_intact() {
        let db = migrated_db().await;
        resolve_user(&db, "alice", None)
            .await
            .expect("le compte local d'alice");
        let mut registry = HostModules::new();
        registry
            .register(Arc::new(Gadget))
            .expect("`gadget` s'enregistre");
        let engine = engine_with(&registry, db, "alice");

        let outcome = engine
            .eval::<String>(
                r"
                let x = [1, 2];
                let p = gadget::ping();
                gadget::echo(x);
                p + x.to_string()
                ",
            )
            .expect("`ping()` est appelable et l'appel d'arité 1 ne touche pas `x`");
        assert_eq!(
            outcome, "pong[1, 2]",
            "`ping()` rend `pong` et `x` vaut toujours `[1, 2]` après l'appel"
        );
    }

    /// Module d'hôte `compteur` : `tick(x)` (arité 1) compte ses appels et rend `x`. Sert au
    /// verrou de `is_volatile` : un appel replié à la compilation ne compterait pas à l'exécution.
    struct Compteur {
        calls: Arc<AtomicUsize>,
    }

    impl HostModule for Compteur {
        fn name(&self) -> &'static str {
            "compteur"
        }
        fn access(&self) -> HostAccess {
            HostAccess::Authenticated
        }
        fn functions(&self, _call: &HostCall) -> Vec<HostFunction> {
            let calls = self.calls.clone();
            vec![HostFunction {
                name: "tick",
                params: 1,
                call: Arc::new(move |args: &mut [Dynamic]| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(args.first().cloned().unwrap_or(Dynamic::UNIT))
                }),
            }]
        }
    }

    // ——— Verrou de `is_volatile` : un appel d'hôte n'est jamais replié à la compilation ———
    #[tokio::test(flavor = "multi_thread")]
    async fn volatile_host_call_is_never_folded_at_compile_time() {
        let db = migrated_db().await;
        resolve_user(&db, "alice", None)
            .await
            .expect("le compte local d'alice");
        let calls = Arc::new(AtomicUsize::new(0));
        let mut registry = HostModules::new();
        registry
            .register(Arc::new(Compteur { calls: calls.clone() }))
            .expect("`compteur` s'enregistre");
        // Module monté en global : l'appel est non qualifié, donc candidat au repliement.
        let mounted = mount_host_modules(&registry, db, &HostCall::new("alice"), HostSelect::All);
        let mut engine = rhai::Engine::new();
        engine.set_optimization_level(rhai::OptimizationLevel::Full);
        for (_, module) in mounted {
            engine.register_global_module(Arc::new(module));
        }

        let ast = engine.compile("tick(1)").expect("le script compile");
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "la compilation n'appelle jamais la fonction d'hôte"
        );
        engine.run_ast(&ast).expect("première exécution");
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "un appel à la première exécution"
        );
        engine.run_ast(&ast).expect("seconde exécution");
        assert_eq!(calls.load(Ordering::SeqCst), 2, "un appel à chaque exécution");
    }

    // ——— `Debug` de `HostSession` : l'identifiant seul, rien du hub ———
    #[test]
    fn host_session_debug_shows_only_the_identifier() {
        let hub = EventHub::new(None, 16);
        hub.register(&session_id("s-debug"), "alice");
        let session = hub.host_session(&session_id("s-debug"));
        assert_eq!(
            format!("{session:?}"),
            "HostSession { id: \"s-debug\" }",
            "`Debug` ne montre que l'identifiant de la session"
        );
    }
}
