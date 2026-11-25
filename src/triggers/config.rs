//! Configuration des déclencheurs par cellule de processus (`./config.sdd`).
//!
//! L'hôte configure les déclencheurs **une fois** au démarrage (DSD `miryad-core/triggers`,
//! `FR-2`, `DEC-1`, `DEC-3`) : l'accès à Restate ([`WorkflowConfig`], client HTTP) pour lancer
//! des runs, et les **liaisons internes** que la crate (ou l'hôte) déclare sans ligne en base —
//! interrogation des flux, réconciliation d'embedding. Une liaison interne est un horaire fixe
//! qui lance un DAG fourni, sous le `subject` réservé `users::user::SYSTEM_SUBJECT`, posés dans
//! une cellule `OnceLock` de processus, comme `../events/config.rs` et `../dashboards/config.rs`.
//! Le consommateur (`./consumer.sdd`) et la tâche périodique (`./schedule.sdd`) lisent cette
//! cellule par [`current`] ; la configuration elle-même ne lance rien.

use std::fmt;
use std::sync::OnceLock;

use serde_json::Map;
use serde_json::Value;

use super::error::TriggersError;
use super::model::MAX_INTERVAL_SECS;
use super::model::MIN_INTERVAL_SECS;
use crate::workflow::client::WorkflowConfig;
use crate::workflow::definition::DagSteps;

/// Taille maximale d'un nom de liaison interne, en octets (`./config.sdd`) — bornée bien en
/// dessous des 128 octets d'une clé de run (`./model.sdd`) pour que `internal_run_key` reste
/// dans la grammaire de clé quelle que soit la tranche de créneau.
const INTERNAL_NAME_MAX_BYTES: usize = 48;

/// Période de synchronisation des chaînes par défaut, en secondes (DSD `miryad-core/triggers`,
/// `DEC-6` : « intervalle 30 s par défaut »).
const DEFAULT_SYNC_INTERVAL_SECS: u64 = 30;

/// Une liaison interne déclarée au montage (DSD `FR-2`, `./config.sdd`) : horaire fixe, DAG
/// fourni, variables optionnelles — jamais une ligne de `miryad_workflow_triggers`.
#[derive(Clone)]
pub struct InternalBinding {
    /// Nom de la liaison : `[a-z0-9-]`, 1 à 48 octets.
    name: String,
    /// Intervalle du réveil, en secondes — dans les bornes de `./model.sdd`.
    interval_secs: i64,
    /// Le DAG lancé à chaque tir — jamais affiché par un `Debug` ni un journal.
    dag: DagSteps,
    /// Variables transmises au run — jamais affichées.
    vars: Map<String, Value>,
}

impl InternalBinding {
    /// Déclare la liaison interne `name` réveillée tous les `interval_secs` secondes sur le DAG
    /// `dag`, sans variables (ajoutables par [`with_vars`](Self::with_vars)).
    ///
    /// # Errors
    ///
    /// [`TriggersError::InvalidRegistration`] (`MRD-TRIGGERS-006`) si `name` sort de la grammaire
    /// `[a-z0-9-]` sur 1 à 48 octets — la grammaire qui garantit qu'`internal_run_key(name, …)`
    /// reste une clé de run valide (`./model.sdd`) — ou si `interval_secs` sort de
    /// [`MIN_INTERVAL_SECS`]..=[`MAX_INTERVAL_SECS`].
    pub fn new(name: &str, interval_secs: i64, dag: DagSteps) -> Result<Self, TriggersError> {
        if !est_nom_de_liaison_interne(name)
            || !(MIN_INTERVAL_SECS..=MAX_INTERVAL_SECS).contains(&interval_secs)
        {
            return Err(TriggersError::InvalidRegistration);
        }
        Ok(Self {
            name: name.to_string(),
            interval_secs,
            dag,
            vars: Map::new(),
        })
    }

    /// Attache les variables statiques transmises au run de cette liaison.
    #[must_use]
    pub fn with_vars(mut self, vars: Map<String, Value>) -> Self {
        self.vars = vars;
        self
    }

    /// Le nom de la liaison.
    #[allow(dead_code)] // ./config.sdd Exposes : accesseur déclaré avec le fichier, appelants à venir (./schedule.sdd).
    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    /// L'intervalle du réveil, en secondes.
    #[allow(dead_code)] // ./config.sdd Exposes : accesseur déclaré avec le fichier, appelants à venir (./schedule.sdd).
    pub(crate) fn interval_secs(&self) -> i64 {
        self.interval_secs
    }

    /// Le DAG lancé à chaque tir.
    #[allow(dead_code)] // ./config.sdd Exposes : accesseur déclaré avec le fichier, appelants à venir (./schedule.sdd).
    pub(crate) fn dag(&self) -> &DagSteps {
        &self.dag
    }

    /// Les variables statiques de la liaison.
    #[allow(dead_code)] // ./config.sdd Exposes : accesseur déclaré avec le fichier, appelants à venir (./schedule.sdd).
    pub(crate) fn vars(&self) -> &Map<String, Value> {
        &self.vars
    }
}

#[allow(clippy::missing_fields_in_debug)] // ./config.sdd Exposes : Debug manuel — nom et intervalle seulement, jamais le DAG ni les variables.
impl fmt::Debug for InternalBinding {
    /// Nom et intervalle seulement : ni le DAG, ni les variables.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InternalBinding")
            .field("name", &self.name)
            .field("interval_secs", &self.interval_secs)
            .finish()
    }
}

/// Le nom d'une liaison interne est-il `[a-z0-9-]` sur 1 à 48 octets (`./config.sdd`) ?
fn est_nom_de_liaison_interne(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= INTERNAL_NAME_MAX_BYTES
        && name
            .bytes()
            .all(|octet| octet.is_ascii_lowercase() || octet.is_ascii_digit() || octet == b'-')
}

/// La configuration posée une fois par processus (`./config.sdd`) : accès Restate, liaisons
/// internes, période de synchronisation.
pub struct TriggersConfig {
    /// L'accès à l'ingress Restate pour lancer des runs.
    workflow: WorkflowConfig,
    /// Le client HTTP partagé pour ces lancements.
    http: reqwest::Client,
    /// Les liaisons internes déclarées au montage, dans l'ordre de déclaration.
    internal: Vec<InternalBinding>,
    /// Période de la chaîne de synchronisation `triggers:sync`, en secondes (`./schedule.sdd`).
    sync_interval_secs: u64,
}

impl TriggersConfig {
    /// Construit la configuration de l'accès Restate donné, sans liaison interne, à la période
    /// de synchronisation par défaut (30 s, DSD `DEC-6`).
    #[must_use]
    pub fn new(workflow: WorkflowConfig, http: reqwest::Client) -> Self {
        Self {
            workflow,
            http,
            internal: Vec::new(),
            sync_interval_secs: DEFAULT_SYNC_INTERVAL_SECS,
        }
    }

    /// Ajoute une liaison interne à cette configuration.
    ///
    /// # Errors
    ///
    /// [`TriggersError::InvalidRegistration`] (`MRD-TRIGGERS-006`) si le nom de la liaison est
    /// déjà pris dans cette configuration.
    pub fn with_internal(self, binding: InternalBinding) -> Result<Self, TriggersError> {
        if self.internal.iter().any(|b| b.name == binding.name) {
            return Err(TriggersError::InvalidRegistration);
        }
        let mut updated = self;
        updated.internal.push(binding);
        Ok(updated)
    }

    /// Remplace la période de la chaîne de synchronisation. Zéro n'est pas refusé ici mais par
    /// [`configure`] (`./config.sdd`, `Scenario` « une période de synchronisation nulle est
    /// refusée »).
    #[must_use]
    pub fn with_sync_interval_secs(mut self, secs: u64) -> Self {
        self.sync_interval_secs = secs;
        self
    }

    /// L'accès à l'ingress Restate.
    #[allow(dead_code)] // ./config.sdd Exposes : accesseur déclaré avec le fichier, appelants à venir (./consumer.sdd, ./schedule.sdd).
    pub(crate) fn workflow(&self) -> &WorkflowConfig {
        &self.workflow
    }

    /// Le client HTTP des lancements.
    #[allow(dead_code)] // ./config.sdd Exposes : accesseur déclaré avec le fichier, appelants à venir (./consumer.sdd, ./schedule.sdd).
    pub(crate) fn http(&self) -> &reqwest::Client {
        &self.http
    }

    /// Les liaisons internes déclarées, dans l'ordre de déclaration.
    #[allow(dead_code)] // ./config.sdd Exposes : accesseur déclaré avec le fichier, appelants à venir (./schedule.sdd).
    pub(crate) fn internal(&self) -> &[InternalBinding] {
        &self.internal
    }

    /// La liaison interne nommée `name`, si elle est déclarée.
    #[allow(dead_code)] // ./config.sdd Exposes : accesseur déclaré avec le fichier, appelants à venir (./schedule.sdd).
    pub(crate) fn internal_named(&self, name: &str) -> Option<&InternalBinding> {
        self.internal.iter().find(|b| b.name == name)
    }

    /// La période effective de la chaîne de synchronisation, en secondes.
    #[allow(dead_code)] // ./config.sdd Exposes : accesseur déclaré avec le fichier, appelants à venir (./schedule.sdd).
    pub(crate) fn sync_interval_secs(&self) -> u64 {
        self.sync_interval_secs
    }
}

impl Clone for TriggersConfig {
    /// `WorkflowConfig` (./workflow/client.sdd) ne dérive pas `Clone` : reconstruction champ à
    /// champ de ses trois URL, clone direct du reste.
    fn clone(&self) -> Self {
        Self {
            workflow: WorkflowConfig {
                admin_url: self.workflow.admin_url.clone(),
                ingress_url: self.workflow.ingress_url.clone(),
                deployment_url: self.workflow.deployment_url.clone(),
            },
            http: self.http.clone(),
            internal: self.internal.clone(),
            sync_interval_secs: self.sync_interval_secs,
        }
    }
}

#[allow(clippy::missing_fields_in_debug)] // ./config.sdd Exposes : Debug manuel — types, noms des liaisons internes et période, jamais une URL d'ingress ni un DAG.
impl fmt::Debug for TriggersConfig {
    /// Types et paramètres nommés seulement : aucune URL, aucun DAG, aucune variable.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TriggersConfig")
            .field("workflow", &"WorkflowConfig")
            .field("http", &"reqwest::Client")
            .field("internal", &self.internal)
            .field("sync_interval_secs", &self.sync_interval_secs)
            .finish()
    }
}

/// Cellule de configuration du processus — posée uniquement par [`configure`], lue par
/// `./consumer.sdd` et `./schedule.sdd`. Jamais posée, [`current`] est une erreur typée : aucun
/// défaut implicite ne remplace `configure`.
static CONFIG: OnceLock<TriggersConfig> = OnceLock::new();

/// Fixe la configuration des déclencheurs — à appeler au plus une fois par processus.
///
/// # Errors
///
/// [`TriggersError::InvalidRegistration`] (`MRD-TRIGGERS-006`) si `sync_interval_secs` vaut `0`
/// — la cellule n'est alors pas posée ; [`TriggersError::AlreadyConfigured`] (`MRD-TRIGGERS-005`)
/// si une configuration a déjà été posée : un second appel ne change rien, la première pose reste
/// effective.
pub fn configure(config: TriggersConfig) -> Result<(), TriggersError> {
    if config.sync_interval_secs == 0 {
        return Err(TriggersError::InvalidRegistration);
    }
    CONFIG.set(config).map_err(|_| TriggersError::AlreadyConfigured)
}

/// La configuration posée ; [`TriggersError::NotConfigured`] (`MRD-TRIGGERS-004`) avant
/// `configure`, jamais un défaut implicite. Sans allocation ni verrou autre que `OnceLock`.
#[allow(dead_code)] // ./config.sdd Exposes : current déclaré avec le fichier, appelants à venir (./consumer.sdd, ./schedule.sdd).
pub(crate) fn current() -> Result<&'static TriggersConfig, TriggersError> {
    CONFIG.get().ok_or(TriggersError::NotConfigured)
}

#[cfg(test)]
mod tests {
    use super::DEFAULT_SYNC_INTERVAL_SECS;
    use super::InternalBinding;
    use super::TriggersConfig;
    use super::configure;
    use super::current;
    use crate::triggers::error::TriggersError;
    use crate::workflow::client::WorkflowConfig;
    use crate::workflow::definition::DagSteps;
    use crate::workflow::definition::StepDefinition;

    /// DAG d'un step : le plus petit DAG nommable — la configuration ne le valide pas
    /// (`./workflow/definition.sdd` le fait à l'écriture), elle le porte seulement.
    fn dag_un_step(script: &str) -> DagSteps {
        DagSteps(vec![StepDefinition {
            id: "wake".to_string(),
            depends_on: vec![],
            kind: "rhai".to_string(),
            config: serde_json::json!({ "script": script }),
            when: None,
            run_if_skipped: false,
            exports: std::collections::BTreeMap::new(),
        }])
    }

    /// Accès Restate de fixture : des URL valides jamais contactées ici — la configuration ne
    /// fait rien d'autre que porter des données (`Must not` de ./config.sdd).
    fn acces_restate() -> WorkflowConfig {
        WorkflowConfig {
            admin_url: "http://restate-admin.restatedb.svc.cluster.local:9070".to_string(),
            ingress_url: "http://restate-ingress.restatedb.svc.cluster.local:8080".to_string(),
            deployment_url: "http://miryad-app.restate-callback.svc.cluster.local:9080".to_string(),
        }
    }

    fn config_de_base() -> TriggersConfig {
        TriggersConfig::new(acces_restate(), reqwest::Client::new())
    }

    /// Scenario « une liaison interne se construit et se valide » : `feeds-poll` à 300 s passe ;
    /// `"Feeds Poll"` (hors grammaire), un intervalle de 5 s (sous la borne) et un nom de 49
    /// octets rendent chacun `InvalidRegistration` (`006`).
    #[test]
    fn scenario_une_liaison_interne_se_construit_et_se_valide() {
        assert!(
            InternalBinding::new("feeds-poll", 300, dag_un_step("1")).is_ok(),
            "« feeds-poll » à 300 s est une liaison interne valide"
        );
        for quoi in [
            InternalBinding::new("Feeds Poll", 300, dag_un_step("1")),
            InternalBinding::new("feeds-poll", 5, dag_un_step("1")),
            InternalBinding::new(&"a".repeat(49), 300, dag_un_step("1")),
        ] {
            let err = quoi.expect_err("cette liaison interne devait être refusée au démarrage");
            assert_eq!(err, TriggersError::InvalidRegistration, "{err}");
            assert_eq!(err.code(), "MRD-TRIGGERS-006");
        }
        // Bornes de la grammaire (Exposes) : 1 octet et 48 octets passent, 49 est vu ci-dessus.
        assert!(
            InternalBinding::new("f", 300, dag_un_step("1")).is_ok(),
            "un nom d'un octet est dans la grammaire"
        );
        assert!(
            InternalBinding::new(&"a".repeat(48), 300, dag_un_step("1")).is_ok(),
            "un nom de 48 octets est dans la grammaire"
        );
    }

    /// Scenario « un nom de liaison interne dupliqué est refusé » : `with_internal` du même nom
    /// deux fois rend `InvalidRegistration` (`006`).
    #[test]
    fn scenario_un_nom_de_liaison_interne_duplique_est_refuse() {
        let base = config_de_base();
        let pose = base
            .clone()
            .with_internal(InternalBinding::new("feeds-poll", 300, dag_un_step("1")).expect("valide"))
            .expect("le premier « feeds-poll » s'enregistre");
        let err = pose
            .with_internal(InternalBinding::new("feeds-poll", 600, dag_un_step("2")).expect("valide"))
            .expect_err("un nom de liaison déjà pris ne peut pas être ajouté deux fois");
        assert_eq!(err, TriggersError::InvalidRegistration, "{err}");
        assert_eq!(err.code(), "MRD-TRIGGERS-006");
    }

    /// Scenario « le Debug ne montre ni DAG ni variables » : le rendu porte le nom et
    /// l'intervalle, jamais `secret` (variable) ni `script-secret` (marque du DAG) — sur la
    /// liaison seule et dans une configuration complète, où l'URL d'ingress ne transparaît pas
    /// non plus (`Must`).
    #[test]
    fn scenario_le_debug_ne_mountre_ni_dag_ni_variables() {
        let mut vars = serde_json::Map::new();
        vars.insert("k".to_string(), serde_json::json!("secret"));
        let binding = InternalBinding::new("feeds-poll", 300, dag_un_step("script-secret"))
            .expect("la liaison de test est valide")
            .with_vars(vars);
        let rendu = format!("{binding:?}");
        assert!(rendu.contains("feeds-poll") && rendu.contains("300"), "{rendu}");
        assert!(
            !rendu.contains("secret") && !rendu.contains("script-secret"),
            "ni variable ni DAG dans le Debug de la liaison : {rendu}"
        );
        let config = config_de_base()
            .with_internal(binding)
            .expect("la liaison de test s'enregistre");
        let rendu = format!("{config:?}");
        assert!(rendu.contains("TriggersConfig"), "{rendu}");
        assert!(
            !rendu.contains("secret") && !rendu.contains("script-secret") && !rendu.contains("restatedb"),
            "ni variable, ni DAG, ni URL d'ingress dans le Debug de la configuration : {rendu}"
        );
        assert_eq!(
            config.clone().sync_interval_secs(),
            config.sync_interval_secs(),
            "`Clone` préserve la période de synchronisation"
        );
    }

    /// Scenario « une période de synchronisation nulle est refusée » : `configure` d'une
    /// configuration portée à `with_sync_interval_secs(0)` rend `InvalidRegistration` et la
    /// cellule reste vide — dans ce processus de test de la librairie aucune pose valide n'a
    /// jamais eu lieu, `current()` rend `NotConfigured` (`004`).
    #[test]
    fn scenario_une_periode_de_synchronisation_nulle_est_refusee() {
        let err = configure(config_de_base().with_sync_interval_secs(0))
            .expect_err("sync_interval_secs = 0 doit être refusé à la pose");
        assert_eq!(err, TriggersError::InvalidRegistration, "{err}");
        assert_eq!(err.code(), "MRD-TRIGGERS-006");
        let rendu = current();
        assert!(
            matches!(rendu, Err(TriggersError::NotConfigured)),
            "`current` sans pose valide doit rendre `NotConfigured`, jamais un défaut implicite"
        );
        let Err(err) = rendu else {
            panic!("la cellule ne doit pas être posée dans ce processus");
        };
        assert_eq!(err.code(), "MRD-TRIGGERS-004");
    }

    /// Le « avant tout appel, `current()` rendait `NotConfigured` » du Scenario « une
    /// configuration se pose une fois (processus dédié) », verrouillé ici comme pour
    /// `../events/config.rs` : aucun test inline de ce processus ne pose la cellule valide (le
    /// seul `configure` « plausible » ci-dessus est fautif et ne pose rien).
    #[test]
    fn current_rend_not_configured_avant_toute_pose() {
        assert!(
            matches!(current(), Err(TriggersError::NotConfigured)),
            "la cellule doit rester vierge dans ce processus de test"
        );
    }

    /// Le `Must` d'`Exposes` — « 1 à 48 octets de `[a-z0-9-]` » — verrouillé **par la grammaire
    /// de la clé de run** (consigne du validateur, `./model.sdd` : `internal_run_key` doit rester
    /// dans `[A-Za-z0-9_-]` sur 128 octets au plus) : tout nom accepté par `InternalBinding::new`
    /// produit une clé valide, y compris aux bornes (48 octets, créneau extrême), et tout nom qui
    /// casserait la clé (`_`, majuscule, `:`, espace, vide, 49 octets) est refusé à la
    /// construction.
    #[test]
    fn la_grammaire_de_liaison_interne_verrouille_la_cle_de_run() {
        use crate::triggers::model::internal_run_key;
        for nom in ["f", "feeds-poll", "z9", &"a".repeat(48)] {
            let binding = InternalBinding::new(nom, 300, dag_un_step("1"))
                .unwrap_or_else(|err| panic!("« {nom} » est dans la grammaire : {err}"));
            for creneau in [0_i64, 1_844_674_407_i64, i64::MIN] {
                let cle = internal_run_key(binding.name(), creneau);
                assert!(
                    !cle.is_empty()
                        && cle.len() <= 128
                        && cle
                            .bytes()
                            .all(|o| o.is_ascii_alphanumeric() || o == b'_' || o == b'-'),
                    "la clé « {cle} » du nom « {nom} » doit respecter [A-Za-z0-9_-] sur 128 octets au plus"
                );
            }
        }
        for nom in ["", "a_b", "Feeds", "a:b", "a b", &"a".repeat(49)] {
            assert!(
                InternalBinding::new(nom, 300, dag_un_step("1")).is_err(),
                "un nom qui casserait la grammaire de la clé doit être refusé à la construction : {nom:?}"
            );
        }
    }

    /// Témoin de l'`Exposes` : la période par défaut est 30 s (DSD `DEC-6`), et `internal` /
    /// `internal_named` rendent l'ordre de déclaration et la recherche par nom.
    #[test]
    fn la_periode_par_defaut_et_la_recherche_interne_sont_celles_de_la_spec() {
        assert_eq!(
            DEFAULT_SYNC_INTERVAL_SECS, 30,
            "période de synchronisation : DSD DEC-6"
        );
        let config = config_de_base();
        assert_eq!(
            config.sync_interval_secs(),
            30,
            "`new` pose le défaut, rien d'autre"
        );
        assert!(config.internal().is_empty(), "`new` déclare zéro liaison interne");
        assert!(
            config.internal_named("absente").is_none(),
            "aucune liaison nommée « absente »"
        );
        let config = config
            .with_internal(
                InternalBinding::new("embedding-reconcile", 3_600, dag_un_step("1")).expect("valide"),
            )
            .expect("la première liaison s'enregistre")
            .with_internal(InternalBinding::new("feeds-poll", 300, dag_un_step("2")).expect("valide"))
            .expect("la seconde s'enregistre");
        let noms: Vec<&str> = config.internal().iter().map(InternalBinding::name).collect();
        assert_eq!(
            noms,
            vec!["embedding-reconcile", "feeds-poll"],
            "l'ordre de déclaration est préservé"
        );
        assert_eq!(
            config
                .internal_named("feeds-poll")
                .map(InternalBinding::interval_secs),
            Some(300),
            "internal_named recherche par nom"
        );
    }
}
