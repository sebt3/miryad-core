//! Entité `WorkflowDefinition` (feature `workflow`) — contrat porté par `./definition.sdd`.
//!
//! Table `miryad_workflow_definitions` : le seul endroit où un DAG de workflow est stocké et
//! administré — CRUD gratuit sur REST/MCP par le mécanisme générique de la crate. Porte la
//! forme stockée d'un step ([`StepDefinition`], enveloppe de colonne [`DagSteps`]) et
//! `validate_dag`, la seule validation structurelle de DAG de toute la crate (`MRD-WORKFLOW-004`
//! via [`WorkflowError::InvalidDag`]). La validation est déclenchée par les hooks
//! [`MiryadResource`] de création et de mise à jour (rendu `422`, erreur applicative de l'admin
//! qui écrit le DAG) et jamais par `ActiveModelBehavior::before_save` (rendu `500`, panne
//! serveur). La politique d'accès effective se pose une seule fois au démarrage par
//! [`configure_policy`] ; sans appel, elle vaut `AdminOnly` en lecture comme en écriture.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::sync::OnceLock;

use sea_orm::ActiveValue;
use sea_orm::entity::prelude::*;
use serde::Deserialize;
use serde::Serialize;

use crate::auth::AuthPrincipal;
use crate::resource::AccessPolicy;
use crate::resource::HookError;
use crate::resource::MiryadResource;
use crate::workflow::error::WorkflowError;
use crate::workflow::predicate::Predicate;

/// La forme d'un step de workflow tel qu'il est stocké dans [`DagSteps`] : identité, dépendances
/// amont, et le couple `kind`/`config` que seul un `impl MiryadWorkflowStep` du registre de
/// l'application interprète. Aucune validation portée par le type lui-même : tout
/// [`StepDefinition`] isolé est constructible, seule la liste complète d'un DAG est validable
/// (`validate_dag`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StepDefinition {
    /// Identifiant du step, unique dans son DAG — cible des arêtes `depends_on`.
    pub id: String,
    /// Identifiants des steps amont dont les sorties alimentent ce step.
    pub depends_on: Vec<String>,
    /// Clé du kind de step, en face du `kind()` enregistré par l'application — opaque ici.
    pub kind: String,
    /// Configuration opaque du step, transmise telle quelle au kind — jamais interprétée ici.
    pub config: serde_json::Value,
    /// Condition d'exécution structurée du step (amendement 2026-11-18, issue #84,
    /// `./predicate.rs`) : le step n'est exécuté que si le prédicat est vrai ; l'absence de clé
    /// dans le JSON lu garde `None`, un `None` n'est pas réécrit — un DAG écrit sans ce champ
    /// reste lisible et se réécrit à l'identique.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub when: Option<Predicate>,
    /// Le step s'exécute même si l'une de ses dépendances a été ignorée (amendement 2026-11-18,
    /// issue #84, ./interpreter.sdd : sans ce drapeau, l'ignorance se propage par défaut) ;
    /// `false` par défaut, jamais réécrit à `false` explicite.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub run_if_skipped: bool,
    /// Exports nommés déclarés par ce step (amendement 2026-11-18, issue #85, DSD `workflow`
    /// `FR-21`) : nom d'export → pointeur JSON RFC 6901 dans la sortie du step, `""` pour la
    /// sortie entière ; `BTreeMap` pour un ordre déterministe. Lu par la source `export` des
    /// `when` en aval (./predicate.rs, `validate_dag` étapes 6 et 7) ; absent du JSON écrit, la
    /// table reste vide et n'est jamais réécrite.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub exports: BTreeMap<String, String>,
    /// Politique d'échec du step (amendement 2026-11-23, issue #26, DSD `workflow` `FR-22`,
    /// `DEC-16`) : [`OnFailure::Fail`] par défaut, jamais réécrit ; [`OnFailure::Continue`]
    /// absorbe un échec terminal du step en sortie d'erreur (./interpreter.sdd, étape d').
    /// `#[serde(default, skip_serializing_if = "OnFailure::is_fail")]` : un DAG écrit sans ce
    /// champ reste lisible à l'identique et se réécrit sans lui ; toute autre valeur de texte
    /// est une erreur de désérialisation.
    #[serde(default, skip_serializing_if = "OnFailure::is_fail")]
    pub on_failure: OnFailure,
}

/// Politique d'échec d'un step (amendement 2026-11-23, issue #26, DSD `workflow` `FR-22`,
/// `DEC-16`) : ce que devient l'échec **terminal** du step — jamais un échec transitoire
/// (rejoué par Restate), jamais un step ignoré par `when` (il n'a pas échoué).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OnFailure {
    /// L'échec terminal interrompt le run (défaut, jamais réécrit dans le JSON).
    #[default]
    Fail,
    /// L'échec terminal est absorbé : le step compte terminé avec la sortie
    /// `{"error": {"message": …}}`, ses dépendants s'exécutent sans propagation
    /// (./interpreter.sdd, `settle`, étape d').
    Continue,
}

impl OnFailure {
    /// `true` pour [`OnFailure::Fail`] — consommé par le `skip_serializing_if` du champ
    /// `on_failure` de [`StepDefinition`] (./definition.sdd `Must`) : le défaut n'est jamais
    /// réécrit dans le JSON.
    #[must_use]
    #[allow(clippy::trivially_copy_pass_by_ref)] // ./definition.sdd (2026-11-23, #26) : `&self` imposé — serde appelle `skip_serializing_if` avec `&champ`.
    pub(crate) const fn is_fail(&self) -> bool {
        matches!(self, Self::Fail)
    }
}

/// Enveloppe fine d'une liste de steps : le type de la colonne `steps` (JSON) de [`Model`].
/// Nouvelle-type sans logique — `FromJsonQueryResult` (`sea-orm` 2.0.2, vérifié source) s'applique
/// à un struct, pas directement à un `Vec<StepDefinition>` nu ; la sérialisation reste le tableau
/// JSON des steps, sans objet enveloppe.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, FromJsonQueryResult)]
pub struct DagSteps(
    /// Les steps du DAG, dans l'ordre d'origine — l'ordre de la liste est celui des messages
    /// d'erreur de `validate_dag`.
    pub Vec<StepDefinition>,
);

/// Seule validation structurelle de DAG de toute la crate, dans cet ordre exact, interrompue au
/// premier échec (aucun cumul) — chaque étape suppose les précédentes passées :
///
/// 1. liste vide → « le DAG ne contient aucun step » ;
/// 2. premier `id` déjà rencontré → « step id dupliqué: » ;
/// 3. première dépendance pointant hors du DAG → « le step {step} dépend de {dep}, absent de ce
///    DAG » ;
/// 4. cycle, par tri topologique de Kahn (degré entrant = taille de `depends_on`, file initiale =
///    steps de degré `0` dans l'ordre de la liste d'origine) ; le premier step de la liste
///    d'origine resté non traité identifie le message « cycle détecté impliquant le step {id} ».
///    L'auto-dépendance en est le cas particulier de cycle de longueur un, sans branche séparée.
/// 5. conditions `when`, dans l'ordre de la liste (amendement 2026-11-18, issue #84) : d'abord la
///    forme du prédicat (validation structurelle de `Predicate`, ./predicate.rs), puis la portée
///    de ses lectures — un `when` qui lit un step absent du `depends_on` de son porteur est
///    rejeté ; un `when` qui ne lit que des `var` est toujours valide, et `run_if_skipped`
///    n'est jamais une erreur.
/// 6. exports déclarés, dans l'ordre de la liste puis de `exports` (ordre des noms ; amendement
///    2026-11-18, issue #85) : nom invalide (vide, plus de 64 caractères, ou caractère hors
///    `[A-Za-z0-9_-]`) ou pointeur invalide (non vide et ne commençant pas par `/`) → « le step
///    {id} déclare un export invalide : » ; premier nom déjà déclaré par un step précédent →
///    « export dupliqué: » (producteur unique, comme l'unicité des `id`).
/// 7. lectures d'exports des `when`, dans l'ordre de la liste (même amendement) : chaque nom lu
///    doit être déclaré par un step (« le step {id} lit l'export {nom}, qu'aucun step ne
///    déclare ») et son producteur doit être un ancêtre du lecteur, direct ou non, par
///    `depends_on`, jamais le step lui-même (« le step {id} lit l'export {nom} dont le producteur
///    {p} n'est pas un de ses ancêtres ») — la visibilité transitive que la lecture `step` de
///    l'étape 5 n'offre pas.
///
/// Une chaîne vide est un `id` comme un autre, sans traitement spécial. `Ok(())` au-delà : la
/// forme du `kind` et du `config` de chaque step reste hors du périmètre de cette fonction.
pub(crate) fn validate_dag(steps: &[StepDefinition]) -> Result<(), WorkflowError> {
    if steps.is_empty() {
        return Err(WorkflowError::InvalidDag(
            "le DAG ne contient aucun step".to_string(),
        ));
    }

    // Étape 2 — parcours dans l'ordre de la liste, un `id` par ligne.
    let mut ids_vus: HashSet<&str> = HashSet::with_capacity(steps.len());
    for etape in steps {
        if !ids_vus.insert(etape.id.as_str()) {
            return Err(WorkflowError::InvalidDag(format!(
                "step id dupliqué: {}",
                etape.id
            )));
        }
    }

    // Étape 3 — première dépendance absente de l'ensemble des id, dans l'ordre de la liste puis
    // de `depends_on` (cet ensemble est sans doublon depuis l'étape 2).
    for etape in steps {
        for dep in &etape.depends_on {
            if !ids_vus.contains(dep.as_str()) {
                return Err(WorkflowError::InvalidDag(format!(
                    "le step {} dépend de {dep}, absent de ce DAG",
                    etape.id
                )));
            }
        }
    }

    // Étape 4 — tri topologique de Kahn. Une dépendance citée deux fois dans un même
    // `depends_on` compte deux arêtes entrantes et deux décrémenteurs : le degré ne revient
    // jamais sous zéro, `saturating_sub` porte seulement la garantie d'arithmétique du harnais.
    let mut degres: HashMap<&str, usize> = HashMap::with_capacity(steps.len());
    let mut aval: HashMap<&str, Vec<&str>> = HashMap::with_capacity(steps.len());
    for etape in steps {
        degres.insert(etape.id.as_str(), etape.depends_on.len());
    }
    for etape in steps {
        for dep in &etape.depends_on {
            aval.entry(dep.as_str()).or_default().push(etape.id.as_str());
        }
    }

    let mut file: VecDeque<&str> = VecDeque::new();
    for etape in steps {
        if degres.get(etape.id.as_str()) == Some(&0) {
            file.push_back(etape.id.as_str());
        }
    }

    // Un pas ne sort de la file qu'une fois (son degré n'atteint `0` qu'une seule fois) :
    // `traites` compte exactement les steps traités par l'algorithme.
    let mut traites: HashSet<&str> = HashSet::with_capacity(steps.len());
    while let Some(id) = file.pop_front() {
        traites.insert(id);
        if let Some(successeurs) = aval.get(id) {
            for successeur in successeurs {
                if let Some(degre) = degres.get_mut(successeur) {
                    *degre = degre.saturating_sub(1);
                    if *degre == 0 {
                        file.push_back(*successeur);
                    }
                }
            }
        }
    }

    // Steps restés non traités après épuisement de la file : le premier d'entre eux dans
    // l'ordre de la liste d'origine identifie le cycle.
    if traites.len() < steps.len()
        && let Some(etape) = steps.iter().find(|etape| !traites.contains(etape.id.as_str()))
    {
        return Err(WorkflowError::InvalidDag(format!(
            "cycle détecté impliquant le step {}",
            etape.id
        )));
    }

    // Carte des dépendances directes par id, posée après le contrôle de cycle : sa seule
    // utilisatrice (l'étape 7, amendement 2026-11-18 issue #85) ferme la transitivité sur un
    // graphe désormais garanti acyclique — la descente en `ancetres` termine toujours.
    let dependances: HashMap<&str, &[String]> = steps
        .iter()
        .map(|etape| (etape.id.as_str(), etape.depends_on.as_slice()))
        .collect();

    // Étape 5 (amendement 2026-11-18, issue #84) — conditions `when`, dans l'ordre de la liste :
    // d'abord la forme du prédicat (`Predicate::validate`, ./predicate.rs), puis la portée de ses
    // lectures : un `when` ne lit que des `var` (toujours valides) et les sorties des dépendances
    // directes du step — la visibilité transitive relève de l'issue #85. `run_if_skipped` n'est
    // jamais une erreur.
    for etape in steps {
        let Some(when) = &etape.when else {
            continue;
        };
        if let Err(raison) = when.validate() {
            return Err(WorkflowError::InvalidDag(format!(
                "le step {} porte un `when` invalide : {raison}",
                etape.id
            )));
        }
        for reference in when.referenced_steps() {
            if !etape.depends_on.iter().any(|dep| dep == reference) {
                return Err(WorkflowError::InvalidDag(format!(
                    "le step {} lit {reference} dans son `when` sans en dépendre directement",
                    etape.id
                )));
            }
        }
    }

    // Étape 6 (amendement 2026-11-18, issue #85) — déclarations d'exports, dans l'ordre de la
    // liste puis de `exports` (ordre des noms du `BTreeMap`) : forme du nom et du pointeur
    // ([`forme_export_valide`]), puis unicité du nom (producteur unique, comme l'unicité des
    // `id`). Le texte décrit le défaut sans citer le nom ni le pointeur fautifs.
    let mut producteurs: HashMap<&str, &str> = HashMap::with_capacity(steps.len());
    for etape in steps {
        for (nom, pointeur) in &etape.exports {
            forme_export_valide(etape.id.as_str(), nom, pointeur)?;
            if producteurs.insert(nom.as_str(), etape.id.as_str()).is_some() {
                return Err(WorkflowError::InvalidDag(format!("export dupliqué: {nom}")));
            }
        }
    }

    // Étape 7 (amendement 2026-11-18, issue #85) — lectures d'exports des `when`.
    valider_lectures_exports(steps, &producteurs, &dependances)?;

    Ok(())
}

/// Forme d'une déclaration d'export (étape 6 de [`validate_dag`], amendement 2026-11-18,
/// issue #85) : nom non vide, de 64 caractères au plus, limité à `[A-Za-z0-9_-]` ; pointeur vide
/// (sortie entière) ou commençant par `/` (RFC 6901). Le texte d'erreur décrit le défaut, jamais
/// la valeur fautive.
fn forme_export_valide(etape_id: &str, nom: &str, pointeur: &str) -> Result<(), WorkflowError> {
    let raison = if nom.is_empty() {
        Some("le nom est vide")
    } else if nom.chars().count() > 64 {
        Some("le nom dépasse 64 caractères")
    } else if !nom
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        Some("le nom contient un caractère hors `[A-Za-z0-9_-]`")
    } else if !pointeur.is_empty() && !pointeur.starts_with('/') {
        Some("le pointeur est non vide et ne commence pas par `/`")
    } else {
        None
    };
    match raison {
        Some(raison) => Err(WorkflowError::InvalidDag(format!(
            "le step {etape_id} déclare un export invalide : {raison}"
        ))),
        None => Ok(()),
    }
}

/// Étape 7 de [`validate_dag`] (amendement 2026-11-18, issue #85) — lectures d'exports des
/// `when`, dans l'ordre de la liste : le nom doit être déclaré, et son producteur être un ancêtre
/// (transitif, par `depends_on`) du lecteur — jamais le lecteur lui-même, qu'une transitivité
/// sur un graphe acyclique rend de toute façon absent de ses ancêtres.
fn valider_lectures_exports(
    steps: &[StepDefinition],
    producteurs: &HashMap<&str, &str>,
    dependances: &HashMap<&str, &[String]>,
) -> Result<(), WorkflowError> {
    for etape in steps {
        let Some(when) = &etape.when else {
            continue;
        };
        let noms = when.referenced_exports();
        if noms.is_empty() {
            continue;
        }
        let ancetres = ancetres(etape.id.as_str(), dependances);
        for nom in noms {
            let Some(&producteur) = producteurs.get(nom) else {
                return Err(WorkflowError::InvalidDag(format!(
                    "le step {} lit l'export {nom}, qu'aucun step ne déclare",
                    etape.id
                )));
            };
            if !ancetres.contains(producteur) {
                return Err(WorkflowError::InvalidDag(format!(
                    "le step {} lit l'export {nom} dont le producteur {producteur} n'est pas un de ses ancêtres",
                    etape.id
                )));
            }
        }
    }
    Ok(())
}

/// Ancêtres transitifs d'un step — clôture de `dependances` par `depends_on`, le step lui-même
/// jamais inclus (le graphe est garanti acyclique à l'appel : `validate_dag` appelle cette
/// descente après son contrôle de cycle, amendement 2026-11-18 issue #85). Itératif, un `id`
/// visité au plus une fois.
fn ancetres<'a>(id: &str, dependances: &HashMap<&'a str, &'a [String]>) -> HashSet<&'a str> {
    let mut ancetres: HashSet<&'a str> = HashSet::new();
    let mut file: Vec<&'a str> = dependances
        .get(id)
        .map_or_else(Vec::new, |deps| deps.iter().map(String::as_str).collect());
    while let Some(candidat) = file.pop() {
        if ancetres.insert(candidat)
            && let Some(deps) = dependances.get(candidat)
        {
            file.extend(deps.iter().map(String::as_str));
        }
    }
    ancetres
}

/// Définition de workflow persistée — la table `miryad_workflow_definitions` posée par la
/// migration `m20260923_000001`, cinq colonnes du contrat `Must` de ./definition.sdd.
#[derive(Clone, Debug, PartialEq, DeriveEntityModel, Serialize, Deserialize)]
#[sea_orm(table_name = "miryad_workflow_definitions")]
pub struct Model {
    /// Clé primaire entière auto-incrémentée (convention `miryad_*` de la crate).
    #[sea_orm(primary_key)]
    pub id: i32,
    /// Nom de la définition, unique **par propriétaire** (#28, 2026-10-04) — la contrainte vit
    /// dans les deux index de la migration `m20260923_000001`, jamais dans la colonne. Colonne de
    /// filtre et de libellé de la ressource.
    pub name: String,
    /// Le DAG lui-même, colonne JSON.
    pub steps: DagSteps,
    /// Propriétaire nullable, sans contrainte `FOREIGN KEY` — couplage lâche, même choix que
    /// `ApiToken::subject` (roadmap 2b).
    pub owner_id: Option<i32>,
    /// Horodatage de création (aucune entité de la crate ne porte d'`updated_at`).
    pub created_at: DateTimeUtc,
}

/// Aucune relation : `owner_id` n'est pas une clé étrangère, et un DAG ne référence que ses
/// propres steps, stockés dans la même ligne.
#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}

/// Politique d'accès effective de la ressource `workflows`. Le défaut — `AdminOnly` en lecture
/// comme en écriture — n'est qu'un défaut : une application fille le resserre ou l'assouplit
/// (ex. `OwnerOnly` : chaque utilisateur possède ses propres workflows) par [`configure_policy`]
/// au démarrage, jamais par une seconde implémentation de [`MiryadResource`] que les règles
/// orphelines de Rust lui refusent.
#[derive(Debug, Clone, Copy)]
pub struct WorkflowPolicy {
    /// Politique appliquée aux lectures de la ressource.
    pub read: AccessPolicy,
    /// Politique appliquée aux écritures de la ressource.
    pub write: AccessPolicy,
}

impl Default for WorkflowPolicy {
    /// Le défaut documentaire de ./definition.sdd : `AdminOnly` en lecture comme en écriture.
    fn default() -> Self {
        Self {
            read: AccessPolicy::AdminOnly,
            write: AccessPolicy::AdminOnly,
        }
    }
}

/// Cellule de configuration au démarrage — lue uniquement par les politiques de la ressource et
/// posée uniquement par [`configure_policy`] (les trois points d'accès de ./definition.sdd
/// `Must not`). Jamais posée, `read_policy`/`write_policy` retombent sur
/// `WorkflowPolicy::default()` ; `configure_policy` non appelée est un usage valide.
static POLICY: OnceLock<WorkflowPolicy> = OnceLock::new();

/// Fixe la politique d'accès effective de la ressource `workflows` — la seule façon de changer
/// le défaut `AdminOnly`/`AdminOnly`, à appeler au plus une fois avant que l'application ne serve
/// des requêtes (même idiome de configuration au démarrage que
/// [`crate::workflow::client::register_deployment`]).
///
/// # Errors
///
/// [`WorkflowError::PolicyAlreadySet`] (`MRD-WORKFLOW-005`) si une politique a déjà été posée : un
/// second appel est une erreur de configuration du démarrage de l'application (deux composants
/// qui tentent de fixer la politique), jamais un remplacement silencieux — la première politique
/// reste effective. Même traitement que la collision d'enregistrement de
/// `StepRegistry::register`.
pub fn configure_policy(policy: WorkflowPolicy) -> Result<(), WorkflowError> {
    POLICY.set(policy).map_err(|_| WorkflowError::PolicyAlreadySet)
}

/// Porte commune des hooks `before_create` et `before_update` : lit `steps` à la position
/// contractuelle du `Must` de ./definition.sdd — toujours `Set` ou `Unchanged` après
/// `rest::core::mark_all_set`, avant toute écriture — et traduit `WorkflowError::InvalidDag` en
/// [`HookError`] **sans code**, la partie libre du message seule : le préfixe
/// `MRD-WORKFLOW-004:` de la `Display` de [`WorkflowError`] ne traverse jamais un `HookError`
/// (contrat transverse). La branche `NotSet` est hors contrat à ce point de la séquence : no-op,
/// jamais un panic.
fn rejeter_si_dag_invalide(steps: &ActiveValue<DagSteps>) -> Result<(), HookError> {
    let etapes = match steps {
        ActiveValue::Set(dag) | ActiveValue::Unchanged(dag) => &dag.0,
        ActiveValue::NotSet => return Ok(()),
    };
    validate_dag(etapes).map_err(|erreur| {
        HookError::new(match erreur {
            WorkflowError::InvalidDag(message) => message,
            // Atteignable en pratique jamais : `validate_dag` ne construit que `InvalidDag`
            // (`Returns` de ./definition.sdd). L'alternative — ignorer l'erreur ou panic — serait
            // une faute ; ce repli garde le `HookError` sans code, contrat transverse.
            autre => autre.to_string(),
        })
    })
}

/// Métadonnées et hooks de la ressource `workflows`, lue à l'identique par REST et MCP.
/// Les hooks `before_create` et `before_update` se déclenchent sur REST et MCP.
impl MiryadResource for Entity {
    fn resource_name() -> &'static str {
        "workflows"
    }

    fn read_policy() -> AccessPolicy {
        POLICY.get().copied().unwrap_or_default().read
    }

    fn write_policy() -> AccessPolicy {
        POLICY.get().copied().unwrap_or_default().write
    }

    /// Toujours `Some`, y compris sous le défaut `AdminOnly` : `rest::core` n'injecte ou ne filtre
    /// par cette colonne que sous une politique effective `OwnerOnly` — la déclarer sans l'agir
    /// est un no-op vérifié par la spec amont, pas un comportement non défini.
    fn owner_column() -> Option<<Self as EntityTrait>::Column> {
        Some(Column::OwnerId)
    }

    fn filter_column() -> Option<<Self as EntityTrait>::Column> {
        Some(Column::Name)
    }

    fn label_column() -> Option<<Self as EntityTrait>::Column> {
        Some(Column::Name)
    }

    /// Valide le DAG avant insertion, sans mutation de l'`ActiveModel` (contrairement à un hook
    /// applicatif typique qui dériverait un champ) ; see `rejeter_si_dag_invalide` pour la
    /// traduction de l'erreur.
    fn before_create<C>(
        db: &C,
        active: Self::ActiveModel,
        _principal: &AuthPrincipal,
    ) -> impl std::future::Future<Output = Result<Self::ActiveModel, HookError>> + Send
    where
        C: sea_orm::ConnectionTrait,
    {
        let _ = db;
        async move {
            rejeter_si_dag_invalide(&active.steps)?;
            Ok(active)
        }
    }

    /// Même traitement que [`Self::before_create`], appliqué au nouveau DAG dans l'absolu :
    /// `existing` n'est jamais lu, la validation ne compare pas l'ancien et le nouveau graphe —
    /// une correction d'un DAG invalide hérité passe exactement comme une première écriture.
    fn before_update<C>(
        db: &C,
        active: Self::ActiveModel,
        _existing: &Self::Model,
        _principal: &AuthPrincipal,
    ) -> impl std::future::Future<Output = Result<Self::ActiveModel, HookError>> + Send
    where
        C: sea_orm::ConnectionTrait,
    {
        let _ = db;
        async move {
            rejeter_si_dag_invalide(&active.steps)?;
            Ok(active)
        }
    }

    // `before_delete` volontairement non surdéclaré : aucune règle métier ne s'oppose à la
    // suppression d'une définition de workflow dans cette itération — le défaut identité du trait
    // (`Ok(())`) s'applique tel quel (./definition.sdd `Must`, `before_delete` `[ ]`).
}

#[cfg(test)]
mod tests {
    use super::ActiveModel;

    /// Connexion simulée pour appeler les hooks depuis les tests : la validation de ce module
    /// est pure et n'émet aucune requête ; une connexion à file vide suffit.
    fn hook_db() -> sea_orm::DatabaseConnection {
        sea_orm::MockDatabase::new(sea_orm::DbBackend::Sqlite).into_connection()
    }
    use super::Column;
    use super::DagSteps;
    use super::Entity;
    use super::Model;
    use super::OnFailure;
    use super::StepDefinition;
    use super::validate_dag;
    use crate::auth::AuthPrincipal;
    use crate::auth::PrincipalSource;
    use crate::resource::AccessPolicy;
    use crate::resource::MiryadResource;
    use crate::workflow::error::WorkflowError;
    use chrono::Utc;
    use sea_orm::ActiveValue;
    use sea_orm::ActiveValue::NotSet;
    use sea_orm::ActiveValue::Set;

    // ── Fixtures — purement mémoire : `validate_dag` est une fonction pure et les hooks ne
    // touchent jamais la base (position contractuelle après `mark_all_set`, avant toute
    // écriture). La sobriété demandée par la tâche « Convertir les `Scenario` » s'applique :
    // aucune fixture sqlite n'est nécessaire aux `Then` de ces scenarios.

    /// Step de fixture : `kind` et `config` restent opaques — ./definition.rs ne les interprète
    /// jamais (le kind de `./rhai_step.sdd` n'est pas référencé ici, `Must not`).
    fn etape(id: &str, depends_on: &[&str]) -> StepDefinition {
        StepDefinition {
            id: id.to_string(),
            depends_on: depends_on.iter().copied().map(String::from).collect(),
            kind: "noop".to_string(),
            config: serde_json::Value::Null,
            when: None,
            run_if_skipped: false,
            exports: std::collections::BTreeMap::new(),
            on_failure: OnFailure::default(),
        }
    }

    /// Cycle minimal `"A" -> "B" -> "A"` — pré-condition de tout scenario de cycle.
    fn dag_cycle() -> Vec<StepDefinition> {
        vec![etape("A", &["B"]), etape("B", &["A"])]
    }

    /// DAG valide : `"A"` sans dépendance, `"B"` qui en dépend.
    fn dag_valide() -> Vec<StepDefinition> {
        vec![etape("A", &[]), etape("B", &["A"])]
    }

    fn principal() -> AuthPrincipal {
        AuthPrincipal {
            subject: "sujet-de-test".to_string(),
            email: None,
            preferred_username: None,
            source: PrincipalSource::ApiToken { token_id: 1 },
        }
    }

    /// `ActiveModel` dans la forme que produit `rest::core::mark_all_set` juste avant un hook :
    /// `steps` en `ActiveValue::Set`, clé et propriétaire non posés.
    fn active_avec(steps: Vec<StepDefinition>) -> ActiveModel {
        ActiveModel {
            id: NotSet,
            name: Set("définition-de-test".to_string()),
            steps: Set(DagSteps(steps)),
            owner_id: NotSet,
            created_at: Set(Utc::now()),
        }
    }

    /// Ligne lue (`existing` des hooks `before_update`/`before_delete`) avec les `steps` voulus.
    fn modele_avec(steps: Vec<StepDefinition>) -> Model {
        Model {
            id: 1,
            name: "définition-de-test".to_string(),
            steps: DagSteps(steps),
            owner_id: None,
            created_at: Utc::now(),
        }
    }

    /// Base migrée complète (tables internes de `crate::migration`, dont
    /// `miryad_workflow_definitions` dans sa forme #28 avec les deux index uniques) — fixture du
    /// seul test de `mod tests` qui écrit réellement en base.
    async fn base_migreee() -> sea_orm::DatabaseConnection {
        use sea_orm_migration::MigratorTrait as _;
        let db = sea_orm::Database::connect("sqlite::memory:")
            .await
            .expect("in-memory sqlite connects");
        crate::migration::Migrator::up(&db, None)
            .await
            .expect("migrations apply cleanly");
        db
    }

    /// `when` de fixture : prédicat construit par sa forme JSON réelle (celle que la colonne
    /// `steps` de la définition porte) — ./predicate.rs.
    fn quand(forme: serde_json::Value) -> crate::workflow::predicate::Predicate {
        serde_json::from_value(forme).expect("la fixture `when` est un prédicat désérialisable")
    }

    /// Scenario « `when` lisant une dépendance directe et une variable est valide » (#84) :
    /// `B` dépend de `"A"` et son `when` lit la sortie de `"A"` et une `var` — `Ok(())`.
    #[test]
    fn validate_dag_accepte_un_when_lisant_dependance_directe_et_variable() {
        let mut b = etape("B", &["A"]);
        b.when = Some(quand(serde_json::json!({ "all": [
            { "step": "A", "path": "/x", "op": "exists" },
            { "var": "mode", "op": "exists" }
        ] })));
        let resultat = validate_dag(&[etape("A", &[]), b]);
        assert!(
            resultat.is_ok(),
            "un `when` borné aux dépendances directes et aux `var` est valide : {resultat:?}"
        );
    }

    /// Scenario « `when` lisant un step qui n'est pas une dépendance directe est rejeté » (#84) :
    /// `C` dépend de `"B"` seulement mais lit `"A"` (grand-parent) — `Err(InvalidDag)` dont le
    /// texte nomme `C` et `A`.
    #[test]
    fn validate_dag_rejete_un_when_lisant_un_step_qui_n_est_pas_dependance_directe() {
        let mut c = etape("C", &["B"]);
        c.when = Some(quand(
            serde_json::json!({ "step": "A", "path": "/statut", "op": "eq", "value": "ok" }),
        ));
        let message = message_invalid_dag(validate_dag(&[etape("A", &[]), etape("B", &["A"]), c]));
        assert!(
            message.contains('C') && message.contains('A'),
            "le texte doit nommer le step liseur (`C`) et le step lu (`A`) : {message}"
        );
        assert_eq!(
            message,
            "le step C lit A dans son `when` sans en dépendre directement"
        );
    }

    /// Scenario « `when` structurellement invalide est rejeté » (#84) : `all[]` vide —
    /// `Err(InvalidDag)` nommant le step, sans aucune valeur utilisateur.
    #[test]
    fn validate_dag_rejete_un_when_structurellement_invalide() {
        let mut b = etape("B", &["A"]);
        b.when = Some(quand(serde_json::json!({ "all": [] })));
        let message = message_invalid_dag(validate_dag(&[etape("A", &[]), b]));
        assert!(
            message.contains("le step B") && message.contains("invalide"),
            "le texte doit nommer le step porteur et qualifier le défaut : {message}"
        );
    }

    /// Scenario « un DAG sans `when` ni `run_if_skipped` garde son JSON » (#84) : un DAG écrit
    /// comme avant l'amendement (quatre champs par step) se désérialise avec `when = None` et
    /// `run_if_skipped = false`, et se resérialise à l'identique — aucune clé nouvelle inventée.
    #[test]
    fn un_dag_sans_when_ni_run_if_skipped_garde_son_json() {
        let json_avant = serde_json::json!([
            { "id": "A", "depends_on": [], "kind": "entree", "config": { "s": 1 } },
            { "id": "B", "depends_on": ["A"], "kind": "transform", "config": {} },
            { "id": "C", "depends_on": ["A", "B"], "kind": "rapport", "config": [true, null] },
            { "id": "D", "depends_on": ["C"], "kind": "noop", "config": "fin" }
        ]);
        let dag: DagSteps =
            serde_json::from_value(json_avant.clone()).expect("le JSON d'avant l'amendement se lit");
        assert!(
            dag.0
                .iter()
                .all(|etape| etape.when.is_none() && !etape.run_if_skipped),
            "`when` vaut None et `run_if_skipped` false partout : {dag:?}"
        );
        let rendu = serde_json::to_value(&dag).expect("un `DagSteps` se sérialise");
        assert_eq!(
            rendu, json_avant,
            "le round-trip ne doit ni inventer ni perdre de clé"
        );
    }

    // ---------------------------------------------------------------------------
    // Exports nommés (issue #85, DSD `workflow` `FR-21`/`DEC-15`) — `validate_dag` étapes 6 et 7 :
    // déclarations (forme, unicité) puis lectures (déclaration existante, producteur ancêtre).
    // Fonctions pures, fixtures purement mémoire comme le reste du module.
    // ---------------------------------------------------------------------------

    /// Step portant des exports de fixture : la forme JSON réelle est exercée ailleurs, ici la
    /// construction directe suffit (`validate_dag` est une fonction pure).
    fn etape_export(id: &str, depends_on: &[&str], exports: &[(&str, &str)]) -> StepDefinition {
        let mut s = etape(id, depends_on);
        s.exports = exports
            .iter()
            .map(|(nom, pointeur)| ((*nom).to_string(), (*pointeur).to_string()))
            .collect();
        s
    }

    /// Scenario « un export se lit au-delà des dépendances directes » (#85) : `A` déclare
    /// `verdict`, `C` ne dépend que de `B` (petit-fils de `A`) et lit l'export dans son `when` —
    /// `Ok(())`, la visibilité transitive est le contrat de l'étape 7.
    #[test]
    fn validate_dag_accepte_un_export_lu_par_un_petit_fils() {
        let a = etape_export("A", &[], &[("verdict", "/v")]);
        let b = etape("B", &["A"]);
        let mut c = etape("C", &["B"]);
        c.when = Some(quand(
            serde_json::json!({ "export": "verdict", "op": "eq", "value": "ok" }),
        ));
        let resultat = validate_dag(&[a, b, c]);
        assert!(
            resultat.is_ok(),
            "`A` est un ancêtre (non direct) de `C` : {resultat:?}"
        );
    }

    /// Scenario « un export dont le producteur n'est pas un ancêtre est refusé » (#85) : `B`,
    /// sans lien avec `A`, lit l'export que `A` déclare — `Err(InvalidDag)` nommant `B`,
    /// `verdict` et `A`.
    #[test]
    fn validate_dag_refuse_un_export_dont_le_producteur_n_est_pas_ancetre() {
        let a = etape_export("A", &[], &[("verdict", "/v")]);
        let mut b = etape("B", &[]);
        b.when = Some(quand(
            serde_json::json!({ "export": "verdict", "op": "eq", "value": "ok" }),
        ));
        let message = message_invalid_dag(validate_dag(&[a, b]));
        assert!(
            message.contains('B') && message.contains("verdict") && message.contains('A'),
            "le texte doit nommer le lecteur (`B`), l'export (`verdict`) et le producteur (`A`) : {message}"
        );
        assert_eq!(
            message,
            "le step B lit l'export verdict dont le producteur A n'est pas un de ses ancêtres"
        );
    }

    /// Scenario « un export inconnu est refusé » (#85) : le `when` lit `inconnu`, qu'aucun step
    /// ne déclare — `Err(InvalidDag)` nommant le step et `inconnu`.
    #[test]
    fn validate_dag_refuse_un_export_inconnu() {
        let mut b = etape("B", &["A"]);
        b.when = Some(quand(serde_json::json!({ "export": "inconnu", "op": "exists" })));
        let message = message_invalid_dag(validate_dag(&[etape("A", &[]), b]));
        assert!(
            message.contains('B') && message.contains("inconnu"),
            "le texte doit nommer le step lecteur et l'export inconnu : {message}"
        );
        assert_eq!(
            message,
            "le step B lit l'export inconnu, qu'aucun step ne déclare"
        );
    }

    /// Scenario « deux steps ne peuvent pas déclarer le même export » (#85) : producteur unique,
    /// comme l'unicité des `id` — `Err(InvalidDag("export dupliqué: verdict"))`.
    #[test]
    fn validate_dag_refuse_deux_producteurs_du_meme_export() {
        let a = etape_export("A", &[], &[("verdict", "/v")]);
        let b = etape_export("B", &["A"], &[("verdict", "/v")]);
        let message = message_invalid_dag(validate_dag(&[a, b]));
        assert_eq!(message, "export dupliqué: verdict");
    }

    /// Scenario « nom ou pointeur d'export invalide est refusé » (#85) : nom vide, nom avec un
    /// espace, pointeur sans `/` initial — `Err` pour les trois, sans citer de valeur utilisateur
    /// au-delà du nom de step.
    #[test]
    fn validate_dag_refuse_un_nom_ou_un_pointeur_d_export_invalide() {
        // Un jeton jamais admis dans le texte d'erreur : les raisons décrivent le défaut, pas la
        // valeur fautive (même règle que ./predicate.rs).
        let invalides: Vec<(Vec<(&str, &str)>, &str)> = vec![
            (vec![("", "/v")], "nom vide"),
            (vec![("alpha s3cr3t", "/v")], "nom avec un espace"),
            (vec![("verdict", "alpha-s3cr3t")], "pointeur sans `/` initial"),
        ];
        for (exports, motif) in invalides {
            let etape = etape_export("A", &[], &exports);
            let message = message_invalid_dag(validate_dag(&[etape]));
            assert!(
                message.contains('A') && message.contains("export invalide"),
                "le texte de « {motif} » doit nommer le step et qualifier le défaut : {message}"
            );
            assert!(
                !message.contains("s3cr3t"),
                "le texte de « {motif} » ne doit citer aucune valeur de l'utilisateur : {message}"
            );
        }
    }

    /// Scenario « un DAG sans exports garde son JSON » (#85) : un DAG écrit sans le champ
    /// `exports` se désérialise avec `exports` vide et se resérialise à l'identique — aucune clé
    /// nouvelle inventée.
    #[test]
    fn un_dag_sans_exports_garde_son_json() {
        let json_avant = serde_json::json!([
            { "id": "A", "depends_on": [], "kind": "entree", "config": {} },
            { "id": "B", "depends_on": ["A"], "kind": "transform", "config": {} }
        ]);
        let dag: DagSteps =
            serde_json::from_value(json_avant.clone()).expect("le JSON sans `exports` se lit");
        assert!(
            dag.0.iter().all(|etape| etape.exports.is_empty()),
            "`exports` est vide partout : {dag:?}"
        );
        let rendu = serde_json::to_value(&dag).expect("un `DagSteps` se sérialise");
        assert_eq!(
            rendu, json_avant,
            "le round-trip ne doit ni inventer ni perdre de clé"
        );
    }

    // ---------------------------------------------------------------------------
    // Politique d'échec `on_failure` (issue #26, DSD `workflow` `FR-22`/`DEC-16`) —
    // forme du champ : round-trip JSON (le défaut `fail` jamais réécrit, `continue` lu
    // et réécrit, toute autre valeur refusée) et neutralité structurelle (`validate_dag`
    // ne change pas : `on_failure` n'est jamais une erreur structurelle).
    // ---------------------------------------------------------------------------

    /// Scenario « un DAG sans `on_failure` garde son JSON » (#26) : un DAG écrit comme
    /// avant l'amendement (aucune clé `on_failure`) se désérialise avec `OnFailure::Fail`
    /// partout et se resérialise à l'identique — le défaut n'est jamais réécrit.
    #[test]
    fn un_dag_sans_on_failure_garde_son_json() {
        let json_avant = serde_json::json!([
            { "id": "A", "depends_on": [], "kind": "entree", "config": { "s": 1 } },
            { "id": "B", "depends_on": ["A"], "kind": "transform", "config": {} }
        ]);
        let dag: DagSteps =
            serde_json::from_value(json_avant.clone()).expect("le JSON d'avant l'amendement se lit");
        assert!(
            dag.0.iter().all(|etape| etape.on_failure == OnFailure::Fail),
            "`on_failure` vaut `Fail` partout : {dag:?}"
        );
        let rendu = serde_json::to_value(&dag).expect("un `DagSteps` se sérialise");
        assert_eq!(
            rendu, json_avant,
            "le round-trip ne doit ni inventer ni perdre de clé"
        );
    }

    /// Scenario « `on_failure continue` se lit et se réécrit » (#26) : un step portant
    /// `"on_failure": "continue"` se désérialise en `OnFailure::Continue` et le JSON
    /// réécrit contient `"on_failure":"continue"`.
    #[test]
    fn on_failure_continue_se_lit_et_se_reecrit() {
        let json_avec = serde_json::json!([
            { "id": "A", "depends_on": [], "kind": "noop", "config": {}, "on_failure": "continue" }
        ]);
        let dag: DagSteps =
            serde_json::from_value(json_avec.clone()).expect("un `on_failure: continue` se lit");
        assert_eq!(
            dag.0.first().expect("la fixture porte un step").on_failure,
            OnFailure::Continue
        );
        let rendu = serde_json::to_value(&dag).expect("un `DagSteps` se sérialise");
        assert_eq!(rendu, json_avec, "le `continue` relu se réécrit à l'identique");
        assert_eq!(
            rendu.get(0).and_then(|etape| etape.get("on_failure")),
            Some(&serde_json::json!("continue")),
            "la clé `on_failure` est bien réécrite dans le JSON"
        );
    }

    /// Scenario « une valeur d'`on_failure` inconnue est refusée » (#26) : `"retry"` et
    /// `"Continue"` (majuscule) sont des erreurs de désérialisation — aucune tolérance,
    /// aucune valeur par défaut substituée (`#[serde(rename_all = "lowercase")]`, pas de
    /// `#[serde(other)]`).
    #[test]
    fn une_valeur_d_on_failure_inconnue_est_refusee() {
        for valeur in ["retry", "Continue"] {
            let json_invalide = serde_json::json!([
                { "id": "A", "depends_on": [], "kind": "noop", "config": {}, "on_failure": valeur }
            ]);
            assert!(
                serde_json::from_value::<DagSteps>(json_invalide).is_err(),
                "la valeur {valeur:?} doit être refusée, sans substitution par défaut"
            );
        }
    }

    /// Scenario « `on_failure` n'est jamais une erreur structurelle » (#26) : un DAG
    /// valide dont un step porte `on_failure: continue` et dont un dépendant lit
    /// `/error` par `when` passe `validate_dag` — la lecture de `/error` est un `when`
    /// ordinaire sur une dépendance directe, `validate_dag` ne gagne aucune étape.
    #[test]
    fn on_failure_n_est_jamais_une_erreur_structurelle() {
        let mut a = etape("A", &[]);
        a.on_failure = OnFailure::Continue;
        let mut b = etape("B", &["A"]);
        b.when = Some(quand(
            serde_json::json!({ "step": "A", "path": "/error", "op": "exists" }),
        ));
        let resultat = validate_dag(&[a, b]);
        assert!(
            resultat.is_ok(),
            "`on_failure` n'ajoute aucune erreur structurelle : {resultat:?}"
        );
    }

    /// Principal dont l'utilisateur (provisionné par `resolve_user`) est membre du groupe admin —
    /// sous le défaut `AdminOnly` (jamais de `configure_policy` dans ce binaire), c'est la seule
    /// identité que `rbac::can_create` admet à la création.
    async fn principal_admin(db: &sea_orm::DatabaseConnection, subject: &str) -> AuthPrincipal {
        use crate::users::{ADMIN_GROUP_NAME, resolve_user, sync_group_memberships};
        let user = resolve_user(db, subject, None).await.expect("user provisioned");
        sync_group_memberships(db, user.id, &[ADMIN_GROUP_NAME.to_string()])
            .await
            .expect("admin membership synced");
        AuthPrincipal {
            subject: subject.to_string(),
            email: None,
            preferred_username: None,
            source: PrincipalSource::ApiToken { token_id: 1 },
        }
    }

    /// Extrait le texte libre de `WorkflowError::InvalidDag` ; toute autre issue est une faute
    /// distincte, marquée rouge explicitement.
    fn message_invalid_dag(resultat: Result<(), WorkflowError>) -> String {
        match resultat {
            Err(WorkflowError::InvalidDag(message)) => message,
            Ok(()) => panic!("attendu `Err(WorkflowError::InvalidDag(..))`, reçu `Ok(())`"),
            Err(autre) => panic!("attendu `WorkflowError::InvalidDag`, reçu {autre:?}"),
        }
    }

    /// Scenario « DAG vide est invalide » : la cause vide sort en premier, aucune autre
    /// vérification n'est atteinte.
    #[test]
    fn validate_dag_rejete_le_dag_vide() {
        let message = message_invalid_dag(validate_dag(&[]));
        assert_eq!(message, "le DAG ne contient aucun step");
    }

    /// Scenario « id dupliqué est détecté avant toute autre vérification » : le second `"A"`
    /// porte aussi une dépendance pendante, qui ne doit jamais être vue.
    #[test]
    fn validate_dag_rejete_id_duplique_avant_dependance_pendante() {
        let message = message_invalid_dag(validate_dag(&[etape("A", &[]), etape("A", &["fantôme"])]));
        assert_eq!(message, "step id dupliqué: A");
    }

    /// Scenario « dépendance pendante est détectée avant le tri topologique » : le premier `dep`
    /// absent de l'ensemble des id, dans l'ordre de la liste puis de `depends_on`, identifie le
    /// message avec l'id du step dépendant substitué.
    #[test]
    fn validate_dag_rejete_dependance_pendante_avant_le_tri_topologique() {
        let message = message_invalid_dag(validate_dag(&[etape("A", &[]), etape("B", &["absent"])]));
        assert_eq!(message, "le step B dépend de absent, absent de ce DAG");
    }

    /// Scenario « cycle direct entre deux steps » : jamais `Ok`, jamais de boucle infinie, et le
    /// message mentionne `"A"`, premier step de la liste d'origine resté non traité.
    #[test]
    fn validate_dag_rejete_cycle_direct_entre_deux_steps() {
        let message = message_invalid_dag(validate_dag(&dag_cycle()));
        assert_eq!(message, "cycle détecté impliquant le step A");
    }

    /// Scenario « auto-dépendance est un cycle de longueur un » : `"A"` qui dépend de `"A"` est
    /// bien une dépendance résolue (pas pendante), et le message ne porte qu'un seul id.
    #[test]
    fn validate_dag_rejete_auto_dependance_comme_cycle_de_longueur_un() {
        let message = message_invalid_dag(validate_dag(&[etape("A", &["A"])]));
        assert_eq!(message, "cycle détecté impliquant le step A");
        assert!(
            !message.contains("absent de ce DAG"),
            "l'auto-dépendance n'est jamais une dépendance pendante : \"{message}\""
        );
    }

    /// Scenario « DAG valide à plusieurs couches passe sans erreur » : losange `"A"` → `"B"`,
    /// `"C"` → `"D"`.
    #[test]
    fn validate_dag_accepte_dag_valide_a_quatre_niveaux() {
        let dag = vec![
            etape("A", &[]),
            etape("B", &["A"]),
            etape("C", &["A"]),
            etape("D", &["B", "C"]),
        ];
        let resultat = validate_dag(&dag);
        assert!(
            resultat.is_ok(),
            "un DAG acyclique sans doublon doit passer : {resultat:?}"
        );
    }

    /// Scenario « `before_create` traduit `InvalidDag` en `HookError` sans code » : seule la partie
    /// libre du message traverse, jamais le préfixe `MRD-WORKFLOW-004:` de la `Display`.
    #[tokio::test]
    async fn before_create_traduit_invalid_dag_en_hookerror_sans_code() {
        let resultat = Entity::before_create(&hook_db(), active_avec(dag_cycle()), &principal()).await;
        match resultat {
            Err(erreur) => {
                assert!(
                    erreur.code.is_none(),
                    "un `HookError` ne porte jamais de code, a fortiori un code `MRD-*`"
                );
                assert_eq!(erreur.message, "cycle détecté impliquant le step A");
                assert!(
                    !erreur.message.contains("MRD-WORKFLOW-004"),
                    "le préfixe `MRD-WORKFLOW-004:` ne traverse jamais : {erreur:?}"
                );
            }
            Ok(_) => panic!("le DAG cyclique devait être rejeté par `before_create`"),
        }
    }

    /// Scenario « `before_create` laisse passer un DAG valide sans le muter » : `Ok(active)`
    /// strictement identique à l'entrée, même valeur et même variante `ActiveValue`.
    #[tokio::test]
    async fn before_create_laisse_passer_un_dag_valide_sans_le_muter() {
        let active = active_avec(dag_valide());
        let entre = active.clone();
        match Entity::before_create(&hook_db(), active, &principal()).await {
            Ok(rendu) => {
                assert_eq!(
                    rendu, entre,
                    "aucune mutation : le rendu est l'entrée champ à champ"
                );
                assert!(
                    matches!(rendu.steps, ActiveValue::Set(_)),
                    "la variante `ActiveValue::Set` d'origine est préservée"
                );
            }
            Err(erreur) => panic!("un DAG structurellement valide ne doit pas être rejeté : {erreur:?}"),
        }
    }

    /// Scenario « `before_update` rejette une mise à jour vers un DAG invalide, `existing` ignoré » :
    /// `existing` contient justement l'id `"absent"` ; une validation qui comparerait avant/après
    /// aurait laissé passer la mise à jour. Le rejet prouve que seul le nouveau DAG est jugé,
    /// dans l'absolu, comme à la création.
    #[tokio::test]
    async fn before_update_rejette_dag_invalide_en_ignorant_existing() {
        let existing = modele_avec(vec![etape("A", &[]), etape("absent", &[])]);
        let resultat = Entity::before_update(
            &hook_db(),
            active_avec(vec![etape("A", &[]), etape("X", &["absent"])]),
            &existing,
            &principal(),
        )
        .await;
        match resultat {
            Err(erreur) => {
                assert!(erreur.code.is_none(), "hook de la crate : `HookError` sans code");
                assert_eq!(erreur.message, "le step X dépend de absent, absent de ce DAG");
            }
            Ok(_) => panic!("la mise à jour vers un DAG à dépendance pendante devait être rejetée"),
        }
    }

    /// Scenario « `before_update` laisse passer une mise à jour vers un DAG valide » : un
    /// `existing` lui-même cyclique (écrit avant l'existence de la validation) ne bloque pas la
    /// mise à jour qui le corrige ; l'`ActiveModel` est rendu inchangé.
    #[tokio::test]
    async fn before_update_accepte_dag_valide_malgre_existing_invalide() {
        let existing = modele_avec(dag_cycle());
        let active = active_avec(dag_valide());
        let entre = active.clone();
        match Entity::before_update(&hook_db(), active, &existing, &principal()).await {
            Ok(rendu) => assert_eq!(rendu, entre, "aucune mutation, `existing` jamais lu"),
            Err(erreur) => {
                panic!("un `existing` invalide ne doit pas bloquer une mise à jour valide : {erreur:?}")
            }
        }
    }

    /// Scenario « `before_delete` n'est pas surdéclaré, le défaut du trait s'applique » : aucune
    /// surdéclaration n'existe dans ./definition.rs, le défaut identité atteint donc même une
    /// ligne au DAG structurellement invalide — la suppression d'une définition n'est gardée par
    /// aucune règle dans cette itération.
    #[tokio::test]
    async fn before_delete_defaut_du_trait_autorise_meme_un_dag_invalide() {
        let existing = modele_avec(dag_cycle());
        let resultat = Entity::before_delete(&hook_db(), &existing, &principal()).await;
        assert!(
            matches!(resultat, Ok(())),
            "le défaut `Ok(())` s'applique : {resultat:?}"
        );
    }

    /// Scenario « conformité `MiryadResource` sous le défaut, sans `configure_policy` » : les
    /// six métadonnées sont exactement celles du `Must`. Ce binaire de tests n'appelle jamais
    /// `configure_policy` (isolation `OnceLock` décidée en `Tasks` de ./definition.sdd : les
    /// scenarios qui la posent vivent dans `tests/workflow_policy.rs` et
    /// `tests/workflow_policy_twice.rs`, processus dédiés) — la cellule `POLICY` n'est donc
    /// jamais posée ici et le défaut est déterministe.
    #[test]
    fn conformite_miryad_resource_sous_la_politique_defaut() {
        assert_eq!(Entity::resource_name(), "workflows");
        assert_eq!(Entity::read_policy(), AccessPolicy::AdminOnly);
        assert_eq!(Entity::write_policy(), AccessPolicy::AdminOnly);
        assert!(
            matches!(Entity::owner_column(), Some(Column::OwnerId)),
            "`owner_column` est toujours `Some`, y compris sous le défaut `AdminOnly`"
        );
        assert!(matches!(Entity::filter_column(), Some(Column::Name)));
        assert!(matches!(Entity::label_column(), Some(Column::Name)));
    }

    /// Scenario « le Model ne déclare plus d'unicité globale sur `name` (#28) » : l'attribut
    /// `#[sea_orm(unique)]` est retiré de la colonne — l'unicité par propriétaire n'existe que
    /// dans le schéma de la migration (deux index de
    /// `../migration/m20260923_000001_create_workflow_definitions.sdd`).
    #[test]
    fn le_model_ne_declare_plus_unicite_globale_sur_name() {
        use sea_orm::ColumnTrait as _;
        assert!(
            !Column::Name.def().is_unique(),
            "`name` ne doit plus être marqué unique dans le `Model` : la contrainte vit dans les \
             index de la migration (#28)"
        );
    }

    /// Consignation de la tâche #28 amendée par #77 — ce que rend le CRUD générique pour un
    /// doublon **dans le périmètre d'un même propriétaire**, vérifié à l'implémentation sur base
    /// migrée (les deux index #28 sont donc ceux qui jouent) : premier `create` `Ok` ; doublon
    /// même (`owner_id`, `name`) → `SqlErr::UniqueConstraintViolation` traduit en
    /// `RestError::UniqueViolation` → rendu `409` à corps texte exactement
    /// `MRD-REST-007: unique constraint violated`, sans nom de contrainte, de colonne ni valeur
    /// sur le fil (`../rest/error.sdd`, #77) ; et le même `name` chez un autre propriétaire passe
    /// par le même chemin générique (#28).
    // Rendu amendé par ./definition.sdd (Tasks, cohérence #77 (2) du 2026-11-14) : la violation
    // de l'index composite rend `UniqueViolation` (`409`), plus `Database` (`500`).
    #[tokio::test]
    async fn crud_doublon_meme_proprietaire_rend_conflict_sans_fuite_de_contrainte() {
        use crate::rest::core::create;
        use crate::rest::error::RestError;
        use axum::response::IntoResponse as _;

        let db = base_migreee().await;
        let admin = principal_admin(&db, "sujet-admin-un").await;

        let corps = Model {
            id: 0,
            name: "deploy".to_string(),
            steps: DagSteps(dag_valide()),
            owner_id: None,
            created_at: Utc::now(),
        };
        create::<Entity>(&db, &admin, corps.clone())
            .await
            .expect("première création `deploy` par le CRUD générique réussit");

        let doublon = create::<Entity>(&db, &admin, corps.clone())
            .await
            .expect_err("le doublon (`owner_id`, `name`) doit être refusé par l'index composite #28");
        assert!(
            matches!(doublon, RestError::UniqueViolation),
            "la contrainte violée devient `RestError::UniqueViolation` (`MRD-REST-007`, variante \
             de `../rest/error.sdd` #77), jamais une variante fabriquée ici : {doublon:?}"
        );

        // Rendu fil (`../rest/error.sdd`, #77) : `409` à corps générique, aucune fuite de
        // contrainte brute.
        let reponse = doublon.into_response();
        assert_eq!(
            reponse.status(),
            axum::http::StatusCode::CONFLICT,
            "le doublon même-propriétaire rend `409`"
        );
        let octets = axum::body::to_bytes(reponse.into_body(), usize::MAX)
            .await
            .expect("le corps se relit");
        let texte = String::from_utf8(octets.to_vec()).expect("le corps est en utf-8");
        assert_eq!(texte, "MRD-REST-007: unique constraint violated");
        // Le corps `409` porte le texte générique imposé par `../rest/error.sdd` ; les jetons
        // traqués sont les signatures de la contrainte brute (formulation SQLite, nom
        // d'index, table), que ce corps ne cite pas.
        for trace_interdite in [
            "UNIQUE",
            "constraint failed",
            "uq_miryad",
            "miryad_workflow_definitions",
        ] {
            assert!(
                !texte.contains(trace_interdite),
                "le détail de la contrainte ne traverse jamais le fil : {texte:?}"
            );
        }

        // Raison d'être de #28 : un autre propriétaire crée le même `name` par le même chemin.
        let second_admin = principal_admin(&db, "sujet-admin-deux").await;
        create::<Entity>(&db, &second_admin, corps)
            .await
            .expect("le même `name` chez un autre propriétaire est accepté par le CRUD (#28)");
    }

    /// Scenario « aller-retour d'un DAG par la colonne `steps` » (arbitré le
    /// 2026-09-29, batch de clôture du moteur) : un `DagSteps` valide de trois steps dont deux
    /// dépendances, inséré par `SeaORM` sur le schéma migré (`base_migreee`, vraie migration), est
    /// relu par `Entity::find_by_id` **égal** à ce qui a été écrit — `ids`, `depends_on`, `kind`
    /// et `config` compris. L'égalité porte sur l'objet complet reconstruit par
    /// `FromJsonQueryResult`, pas sur le JSON brut : c'est la lecture que seule l'écriture était
    /// prouvée jusque-là.
    ///
    /// Test de scellement (pas de rouge) : l'écriture de la colonne était déjà éprouvée par
    /// `crud_doublon_…` et la migration (`steps_accepts_arbitrary_json`) ; la lecture est
    /// supposée fonctionner. La non-trivialité de l'assertion est prouvée par mutation en
    /// dernière partie : une seconde ligne inscrite avec un `config` modifié d'un seul champ
    /// imbriqué ressort inégale à la première à la relecture — l'`assert_eq!` central dépend
    /// donc bien de chaque champ traversant la colonne JSON dans les deux sens.
    #[tokio::test]
    async fn aller_retour_d_un_dag_par_la_colonne_steps() {
        use sea_orm::ActiveModelTrait as _;
        use sea_orm::EntityTrait as _;

        let db = base_migreee().await;

        // DAG de fixture : `"A"` sans dépendance, `"B"` dépendant de `"A"`, `"C"` dépendant de
        // `"A"` et `"B"` — trois steps, deux porteurs de dépendances. `kind` distincts et
        // `config` hétérogènes (chaîne+entier, tableau+flottant+booléen, objet imbriqué avec
        // tableau) : toute sortie plausible de step, jamais interprétée ici (`Must not`).
        let dag_inser = DagSteps(vec![
            StepDefinition {
                id: "A".to_string(),
                depends_on: vec![],
                kind: "entree".to_string(),
                config: serde_json::json!({ "sortie": "brut", "lignes": 12 }),
                when: None,
                run_if_skipped: false,
                exports: std::collections::BTreeMap::new(),
                on_failure: OnFailure::default(),
            },
            StepDefinition {
                id: "B".to_string(),
                depends_on: vec!["A".to_string()],
                kind: "transform".to_string(),
                config: serde_json::json!({ "sorties": ["net", "reduit"], "seuil": 0.5, "strict": true }),
                when: None,
                run_if_skipped: false,
                exports: std::collections::BTreeMap::new(),
                on_failure: OnFailure::default(),
            },
            StepDefinition {
                id: "C".to_string(),
                depends_on: vec!["A".to_string(), "B".to_string()],
                kind: "rapport".to_string(),
                config: serde_json::json!({
                    "sortie": { "destinataire": "admin", "formats": ["pdf", "csv"] }
                }),
                when: None,
                run_if_skipped: false,
                exports: std::collections::BTreeMap::new(),
                on_failure: OnFailure::default(),
            },
        ]);

        let insere = ActiveModel {
            id: NotSet,
            name: Set("aller-retour".to_string()),
            steps: Set(dag_inser.clone()),
            owner_id: Set(None),
            created_at: Set(Utc::now()),
        }
        .insert(&db)
        .await
        .expect("l'insertion d'un `DagSteps` par SeaORM sur le schéma migré réussit");

        let relu = Entity::find_by_id(insere.id)
            .one(&db)
            .await
            .expect("la relecture par `Entity::find_by_id` réussit")
            .expect("la ligne insérée se relit");

        // Then du Scenario : le `steps` du `Model` relu EST le `DagSteps` inséré, égalité
        // structurelle sur l'objet reconstruit (ids, depends_on, kind, config), ordre compris —
        // `PartialEq` dérivé de `StepDefinition`/`DagSteps`, pas comparaison de JSON brut.
        assert_eq!(
            relu.steps, dag_inser,
            "l'aller-retour écriture→lecture par `FromJsonQueryResult` doit restituer le DAG \
             step à step, champ à champ"
        );
        assert_eq!(
            relu.steps.0.len(),
            3,
            "les trois steps sont relus, dans l'ordre d'origine"
        );

        // ── Preuve de discrimination : la colonne JSON n'est pas un canal opaque qui rendrait
        // l'égalité ci-dessus trivialement vraie. Seconde ligne inscrite avec le `config` du
        // troisième step modifié d'un seul champ imbriqué (`destinataire` « admin » → « ops ») :
        // elle se relit égale à sa propre écriture (la mutation traverse la colonne) mais
        // inégale au `dag_inser` du `Then` — l'assertion centrale dépend donc bien de chaque
        // valeur profonde de chaque `config`, lue comme elle est écrite.
        let dag_modifie = DagSteps({
            let mut etapes = dag_inser.0.clone();
            let troisieme = etapes
                .get_mut(2)
                .expect("la fixture porte bien un troisième step");
            troisieme.config = serde_json::json!({
                "sortie": { "destinataire": "ops", "formats": ["pdf", "csv"] }
            });
            etapes
        });
        let insere_modifie = ActiveModel {
            id: NotSet,
            name: Set("aller-retour-modifie".to_string()),
            steps: Set(dag_modifie.clone()),
            owner_id: Set(None),
            created_at: Set(Utc::now()),
        }
        .insert(&db)
        .await
        .expect("la ligne mutée s'insère par le même chemin");
        let relu_modifie = Entity::find_by_id(insere_modifie.id)
            .one(&db)
            .await
            .expect("la relecture de la ligne mutée réussit")
            .expect("la ligne mutée se relit");

        assert_eq!(
            relu_modifie.steps, dag_modifie,
            "la mutation du `config` traverse la colonne JSON à l'écriture puis à la lecture"
        );
        assert_ne!(
            relu_modifie.steps, dag_inser,
            "un seul champ imbriqué modifié en écriture doit rendre la relecture inégale à \
             l'original : l'égalité du `Then` n'est pas triviale"
        );
    }
}
