//! Registre des types de widget enregistrés par l'hôte (`./registry.sdd`).
//!
//! Le registre des types de widget (DSD `miryad-core/dashboards`, `FR-2`, `DEC-3`) : l'hôte
//! déclare ses propres types — nom, schéma JSON de la `config`, indicateur `scriptable`,
//! contrôle Rust optionnel, validateur de contexte optionnel — sans modifier la crate. Les six
//! types génériques de `./builtin.rs` portent des noms **réservés**. Chaque schéma est compilé
//! **une fois** par `jsonschema` à l'enregistrement ; `validate_config` ne recompile rien et ne
//! rend que des messages fixes — jamais la valeur ni le chemin d'erreur de `jsonschema`, qui
//! peut citer la valeur. Le registre ne rend rien : le rendu est hors crate.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use serde_json::Value;

use super::builtin;
use super::error::DashboardsError;

/// Les six noms de type **réservés** par la crate, dans l'ordre alphabétique. Un type d'hôte ne
/// peut pas les usurper, même sur un registre construit sans `with_generic_types`.
pub const GENERIC_TYPES: [&str; 6] = ["bar", "markdown", "mermaid", "pie", "scripted", "timeseries"];

/// Longueur maximale d'un nom de type, en octets.
const MAX_NAME_BYTES: usize = 64;

/// Un contrôle Rust : les règles qu'un schéma n'exprime pas ; le texte rendu est fixe.
pub type TypeCheck = Arc<dyn Fn(&Value) -> Result<(), &'static str> + Send + Sync>;

/// Le validateur de contexte d'un type : le « besoin » vérifié pour un `screen` donné.
pub type ContextCheck = Arc<dyn Fn(&str, &Value) -> Result<(), &'static str> + Send + Sync>;

/// Message fixe de rejet par le schéma — jamais la valeur ni le chemin d'erreur de `jsonschema`.
const SCHEMA_REJECTED: &str = "config rejected by schema";

/// La déclaration d'un type de widget par l'hôte.
#[derive(Clone)]
pub struct WidgetTypeDef {
    name: String,
    config_schema: Value,
    scriptable: bool,
    check: Option<TypeCheck>,
    context_check: Option<ContextCheck>,
}

impl WidgetTypeDef {
    /// Déclare un type `name` dont la `config` se valide contre `config_schema`.
    #[must_use]
    pub fn new(name: impl Into<String>, config_schema: Value) -> Self {
        Self {
            name: name.into(),
            config_schema,
            scriptable: false,
            check: None,
            context_check: None,
        }
    }

    /// Déclare que le type peut être produit par la sortie d'un script.
    #[must_use]
    pub fn scriptable(mut self, scriptable: bool) -> Self {
        self.scriptable = scriptable;
        self
    }

    /// Ajoute le contrôle Rust des règles que le schéma n'exprime pas.
    #[must_use]
    pub fn with_check(mut self, check: TypeCheck) -> Self {
        self.check = Some(check);
        self
    }

    /// Ajoute le validateur de contexte du type.
    #[must_use]
    pub fn with_context_check(mut self, context_check: ContextCheck) -> Self {
        self.context_check = Some(context_check);
        self
    }
}

#[allow(clippy::missing_fields_in_debug)] // registry.sdd `Exposes` : Debug manuel « nom et indicateur seulement »
impl fmt::Debug for WidgetTypeDef {
    /// Nom et indicateur `scriptable` seulement : ni le schéma, ni les closures.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WidgetTypeDef")
            .field("name", &self.name)
            .field("scriptable", &self.scriptable)
            .finish()
    }
}

/// Un type enregistré : nom, indicateur `scriptable`, validateur de schéma compilé et
/// contrôles Rust éventuels.
pub struct RegisteredType {
    name: String,
    scriptable: bool,
    validator: jsonschema::Validator,
    check: Option<TypeCheck>,
    context_check: Option<ContextCheck>,
}

impl RegisteredType {
    /// Le nom exact du type.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Le type peut-il être produit par la sortie d'un script ?
    #[must_use]
    pub fn is_scriptable(&self) -> bool {
        self.scriptable
    }

    /// Valide une `config` contre le schéma compilé à l'enregistrement, puis contre le
    /// `TypeCheck` éventuel — sans rien recompiler.
    ///
    /// # Errors
    ///
    /// Un message **fixe** : le refus du schéma (`"config rejected by schema"`) ou le texte
    /// fixe du `TypeCheck`. Jamais la valeur ni le chemin d'erreur de `jsonschema`.
    pub fn validate_config(&self, config: &Value) -> Result<(), &'static str> {
        if !self.validator.is_valid(config) {
            return Err(SCHEMA_REJECTED);
        }
        match &self.check {
            Some(check) => check(config),
            None => Ok(()),
        }
    }

    /// Valide le `screen` donné contre le `ContextCheck` du type ; `Ok` sans `ContextCheck`.
    ///
    /// # Errors
    ///
    /// Le texte fixe du `ContextCheck`, le cas échéant. Jamais la valeur.
    pub fn validate_in_context(&self, screen: &str, config: &Value) -> Result<(), &'static str> {
        match &self.context_check {
            Some(context_check) => context_check(screen, config),
            None => Ok(()),
        }
    }
}

/// Les bornes du type `timeseries`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimeseriesLimits {
    /// Nombre maximal de séries.
    pub max_series: usize,
    /// Nombre maximal de points par série.
    pub max_points: usize,
    /// Nombre maximal de repères (`markers` + `thresholds` réunis).
    pub max_markers: usize,
}

impl Default for TimeseriesLimits {
    fn default() -> Self {
        Self {
            max_series: 20,
            max_points: 2_000,
            max_markers: 50,
        }
    }
}

/// Le registre des types de widget.
#[derive(Clone, Default)]
pub struct WidgetRegistry {
    types: BTreeMap<String, Arc<RegisteredType>>,
}

impl WidgetRegistry {
    /// Le registre portant les six types génériques de `./builtin.rs`, bornes de `timeseries`
    /// données. Ces noms étant réservés, ils entrent par ce chemin, jamais par `register`.
    #[must_use]
    pub fn with_generic_types(limits: TimeseriesLimits) -> Self {
        let mut registry = Self::default();
        for def in builtin::generic_types(limits) {
            if let Err(err) = registry.insert_compiled(def) {
                // Nom et schéma génériques sont valides par construction : seul un défaut de
                // programmation des schémas livrés atteint cette branche.
                tracing::error!(code = err.code(), "generic widget type failed to register");
            }
        }
        registry
    }

    /// Enregistre un type d'hôte : le nom est validé (non vide, au plus 64 octets, dans
    /// `[a-z0-9_-]`, **non réservé**, libre), le schéma est compilé par `jsonschema` **une fois
    /// ici**, par un résolveur `offline` qui refuse toute référence externe (`$ref` distant,
    /// `$id` distant, accès réseau ou fichier), quelles que soient les features amont. Un refus
    /// ne modifie pas le registre.
    ///
    /// # Errors
    ///
    /// [`DashboardsError::InvalidRegistration`] (`MRD-DASHBOARDS-011`) : nom vide, trop long,
    /// hors `[a-z0-9_-]`, réservé ou déjà pris, ou schéma que `jsonschema` ne compile pas —
    /// notamment un schéma portant une référence externe.
    pub fn register(&mut self, def: WidgetTypeDef) -> Result<(), DashboardsError> {
        if GENERIC_TYPES.contains(&def.name.as_str()) {
            return Err(DashboardsError::InvalidRegistration);
        }
        self.insert_compiled(def)
    }

    /// Le type enregistré sous `name` — nom exact, sensible à la casse.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&RegisteredType> {
        self.types.get(name).map(|registered| &**registered)
    }

    /// Les noms enregistrés, dans l'ordre alphabétique.
    #[must_use]
    pub fn names(&self) -> Vec<&str> {
        self.types.keys().map(String::as_str).collect()
    }

    /// Le corps de l'enregistrement, commun à `register` et `with_generic_types` : contrôles de
    /// nom et de disponibilité, compilation du schéma, puis insertion — toute erreur rend avant
    /// toute mutation.
    fn insert_compiled(&mut self, def: WidgetTypeDef) -> Result<(), DashboardsError> {
        if !name_is_valid(&def.name) || self.types.contains_key(&def.name) {
            return Err(DashboardsError::InvalidRegistration);
        }
        let validator = jsonschema::options()
            .offline()
            .build(&def.config_schema)
            .map_err(|_| DashboardsError::InvalidRegistration)?;
        let name = def.name.clone();
        let registered = RegisteredType {
            name: def.name,
            scriptable: def.scriptable,
            validator,
            check: def.check,
            context_check: def.context_check,
        };
        self.types.insert(name, Arc::new(registered));
        Ok(())
    }
}

/// Le nom est-il une clé de registre légale : non vide, au plus 64 octets, uniquement
/// `[a-z0-9_-]` ?
fn name_is_valid(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_NAME_BYTES
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_' || byte == b'-')
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::Value;
    use serde_json::json;

    use super::ContextCheck;
    use super::DashboardsError;
    use super::GENERIC_TYPES;
    use super::TimeseriesLimits;
    use super::WidgetRegistry;
    use super::WidgetTypeDef;

    /// Scenario « un type d'hôte s'enregistre et se valide » : `register` d'un type `kpi` au
    /// schéma `{value: number}` fermé réussit, `get("kpi")` rend `Some`, la config
    /// `{"value":3}` passe et `{"value":"x"}` échoue sans jamais citer `"x"`.
    #[test]
    fn scenario_un_type_d_hote_s_enregistre_et_se_valide() {
        let mut registry = WidgetRegistry::default();
        let def = WidgetTypeDef::new(
            "kpi",
            json!({
                "type": "object",
                "properties": { "value": { "type": "number" } },
                "required": ["value"],
                "additionalProperties": false
            }),
        );
        registry
            .register(def)
            .expect("l'enregistrement d'un type d'hôte valide réussit");
        let registered = registry
            .get("kpi")
            .expect("le type enregistré est retrouvé par son nom");
        assert_eq!(registered.name(), "kpi");
        assert!(
            !registered.is_scriptable(),
            "un type non déclaré scriptable ne l'est pas"
        );
        registered
            .validate_config(&json!({"value": 3}))
            .expect("une config conforme au schéma passe");
        let err = registered
            .validate_config(&json!({"value": "x"}))
            .expect_err("une config hors schéma est refusée");
        assert!(!err.contains('x'), "le message ne cite jamais la valeur : {err}");
        assert_eq!(registry.names(), vec!["kpi"]);
    }

    /// Scenario « les noms génériques sont réservés » : sur un registre vide, `register` de
    /// chacun des six noms de `GENERIC_TYPES` rend `InvalidRegistration`, même sans
    /// `with_generic_types`, et ne modifie pas le registre.
    #[test]
    fn scenario_les_noms_generiques_sont_reserves() {
        assert_eq!(
            GENERIC_TYPES,
            ["bar", "markdown", "mermaid", "pie", "scripted", "timeseries"]
        );
        for name in GENERIC_TYPES {
            let mut registry = WidgetRegistry::default();
            let def = WidgetTypeDef::new(name, json!({"type": "object"}));
            let result = registry.register(def);
            assert!(
                matches!(result, Err(DashboardsError::InvalidRegistration)),
                "le nom réservé {name} doit être refusé par InvalidRegistration"
            );
            assert!(registry.names().is_empty(), "un refus ne modifie pas le registre");
        }
    }

    /// Scenario « les refus d'enregistrement laissent le registre intact » : un registre
    /// portant `kpi` refuse `kpi` de nouveau, `"Kpi"`, le nom vide, un nom de 65 octets (la
    /// borne est de 64) et un schéma que `jsonschema` ne compile pas (`{"type": 5}`) ; `names()`
    /// vaut toujours `["kpi"]`.
    #[test]
    fn scenario_les_refus_enregistrement_laissent_le_registre_intact() {
        let mut registry = WidgetRegistry::default();
        let schema = json!({"type": "object", "additionalProperties": false});
        registry
            .register(WidgetTypeDef::new("kpi", schema.clone()))
            .expect("kpi s'enregistre");
        let refusals = [
            ("nom déjà pris", WidgetTypeDef::new("kpi", schema.clone())),
            ("nom hors [a-z0-9_-]", WidgetTypeDef::new("Kpi", schema.clone())),
            ("nom vide", WidgetTypeDef::new("", schema.clone())),
            (
                "nom de 65 octets",
                WidgetTypeDef::new("a".repeat(65), schema.clone()),
            ),
            (
                "schéma non compilable",
                WidgetTypeDef::new("bad", json!({"type": 5})),
            ),
        ];
        for (case, def) in refusals {
            let result = registry.register(def);
            assert!(
                matches!(result, Err(DashboardsError::InvalidRegistration)),
                "le refus ({case}) doit rendre InvalidRegistration"
            );
        }
        assert_eq!(registry.names(), vec!["kpi"], "le registre est resté intact");
    }

    /// Scenario « le contrôle Rust s'ajoute au schéma » : un type dont le schéma accepte
    /// `{"n": integer}` et dont le `TypeCheck` refuse `n < 0` ; `validate_config({"n": -1})`
    /// échoue avec le texte fixe du `TypeCheck`.
    #[test]
    fn scenario_le_controle_rust_s_ajoute_au_schema() {
        let mut registry = WidgetRegistry::default();
        let def = WidgetTypeDef::new(
            "count",
            json!({
                "type": "object",
                "properties": { "n": { "type": "integer" } },
                "required": ["n"],
                "additionalProperties": false
            }),
        )
        .with_check(Arc::new(|config: &Value| {
            match config.get("n").and_then(Value::as_i64) {
                Some(n) if n < 0 => Err("n must not be negative"),
                _ => Ok(()),
            }
        }));
        registry
            .register(def)
            .expect("le type portant un TypeCheck s'enregistre");
        let registered = registry.get("count").expect("le type est présent");
        let err = registered
            .validate_config(&json!({"n": -1}))
            .expect_err("le TypeCheck refuse n < 0 après un schéma passé");
        assert_eq!(
            err, "n must not be negative",
            "le texte fixe du TypeCheck est rendu"
        );
        registered
            .validate_config(&json!({"n": 2}))
            .expect("une config conforme au schéma et au TypeCheck passe");
        let schema_err = registered
            .validate_config(&json!({"n": "x"}))
            .expect_err("le schéma refuse avant le TypeCheck");
        assert_ne!(
            schema_err, "n must not be negative",
            "le refus du schéma n'est pas le message du TypeCheck"
        );
    }

    /// Scenario « le validateur de contexte est donné par l'hôte » : un `ContextCheck` refusant
    /// tout `screen` qui ne commence pas par `"project/"` fait échouer
    /// `validate_in_context("home", {})` et passer `validate_in_context("project/p", {})` ;
    /// sans `ContextCheck`, `validate_in_context` rend `Ok`.
    #[test]
    fn scenario_le_validateur_de_contexte_est_donne_par_l_hote() {
        let mut registry = WidgetRegistry::default();
        let check: ContextCheck = Arc::new(|screen: &str, _config: &Value| {
            if screen.starts_with("project/") {
                Ok(())
            } else {
                Err("screen must start with project/")
            }
        });
        let def = WidgetTypeDef::new("ctx", json!({"type": "object"})).with_context_check(check);
        registry
            .register(def)
            .expect("le type portant un ContextCheck s'enregistre");
        let registered = registry.get("ctx").expect("le type est présent");
        let err = registered
            .validate_in_context("home", &json!({}))
            .expect_err("un écran hors contrat est refusé");
        assert_eq!(err, "screen must start with project/", "le texte fixe est rendu");
        registered
            .validate_in_context("project/p", &json!({}))
            .expect("un écran project/ passe");
        let mut plain = WidgetRegistry::default();
        plain
            .register(WidgetTypeDef::new("plain", json!({"type": "object"})))
            .expect("un type sans ContextCheck s'enregistre");
        plain
            .get("plain")
            .expect("le type est présent")
            .validate_in_context("home", &json!({}))
            .expect("validate_in_context rend Ok sans ContextCheck");
    }

    /// Scenario « les six types génériques sont présents et scriptables pour trois d'entre
    /// eux » : `with_generic_types(TimeseriesLimits::default())` porte les six noms dans
    /// l'ordre alphabétique et seuls `bar`, `pie`, `timeseries` sont scriptables.
    #[test]
    fn scenario_les_six_types_generiques_sont_presents_et_scriptables_pour_trois_d_entre_eux() {
        let registry = WidgetRegistry::with_generic_types(TimeseriesLimits::default());
        assert_eq!(
            registry.names(),
            GENERIC_TYPES.to_vec(),
            "les six noms génériques, dans l'ordre alphabétique"
        );
        let scriptability = [
            ("bar", true),
            ("markdown", false),
            ("mermaid", false),
            ("pie", true),
            ("scripted", false),
            ("timeseries", true),
        ];
        for (name, scriptable) in scriptability {
            let registered = registry
                .get(name)
                .unwrap_or_else(|| panic!("le type générique {name} est présent"));
            assert_eq!(
                registered.is_scriptable(),
                scriptable,
                "indicateur scriptable de {name}"
            );
        }
    }

    /// Scenario « un `$ref` externe est refusé » : un schéma d'hôte dont un `$ref` vise
    /// `https://example.invalid/s.json`, puis un autre `file:///tmp/s.json`, rendent tous deux
    /// `InvalidRegistration`, sans accès réseau ni fichier, et le registre reste inchangé ; un
    /// `$ref` interne (`#/$defs/x`) reste accepté.
    #[test]
    fn scenario_un_ref_externe_est_refuse() {
        let mut registry = WidgetRegistry::default();
        let external = [
            (
                "$ref https",
                json!({
                    "type": "object",
                    "properties": { "x": { "$ref": "https://example.invalid/s.json" } },
                    "additionalProperties": false
                }),
            ),
            (
                "$ref file",
                json!({
                    "type": "object",
                    "properties": { "x": { "$ref": "file:///tmp/s.json" } },
                    "additionalProperties": false
                }),
            ),
        ];
        for (case, schema) in external {
            let result = registry.register(WidgetTypeDef::new("remote", schema));
            assert!(
                matches!(result, Err(DashboardsError::InvalidRegistration)),
                "le {case} doit être refusé par InvalidRegistration, sans accès réseau ni fichier"
            );
        }
        assert!(registry.names().is_empty(), "un refus ne modifie pas le registre");
        registry
            .register(WidgetTypeDef::new(
                "internal",
                json!({
                    "type": "object",
                    "properties": {
                        "n": { "$ref": "#/$defs/positive" }
                    },
                    "$defs": { "positive": { "type": "integer", "minimum": 1 } },
                    "additionalProperties": false
                }),
            ))
            .expect("un $ref interne (#/$defs/x) reste accepté");
        let registered = registry.get("internal").expect("le type est présent");
        registered
            .validate_config(&json!({"n": 2}))
            .expect("la config conforme au $ref interne passe");
        registered
            .validate_config(&json!({"n": 0}))
            .expect_err("le $ref interne s'applique à la validation");
    }

    /// Bornes du nom : 64 octets passent (cas extrême légal), 65 octets rejoignent les refus —
    /// la borne `MAX_NAME_BYTES` du `Must` « de plus de 64 octets ».
    #[test]
    fn scenario_nom_de_64_octets_passe_et_65_est_refuse() {
        let mut registry = WidgetRegistry::default();
        let schema = json!({"type": "object", "additionalProperties": false});
        let name_64 = "a".repeat(64);
        registry
            .register(WidgetTypeDef::new(name_64.clone(), schema.clone()))
            .expect("un nom de 64 octets passe");
        let result = registry.register(WidgetTypeDef::new("a".repeat(65), schema));
        assert!(
            matches!(result, Err(DashboardsError::InvalidRegistration)),
            "un nom de 65 octets doit être refusé par InvalidRegistration"
        );
        assert_eq!(registry.names(), vec![name_64.as_str()]);
    }
}
