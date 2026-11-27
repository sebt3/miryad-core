//! Garde-fou d'écriture d'une définition de tableau de bord (`./validate.sdd`).
//!
//! Fonction **unique** de la crate qui borne et valide une définition (DSD
//! `miryad-core/dashboards`, `FR-1`, `FR-2`, `FR-3`) : appelée par le hook d'écriture de
//! `./entity.sdd`, par la lecture défensive de `./resolve.sdd` et par l'hôte qui reçoit un
//! tableau éphémère. Elle lit la cellule de `./config.sdd` (registre, bornes) par `current` :
//! elle n'est pas pure — sans pose, `MRD-DASHBOARDS-012`, jamais de défaut implicite. Les
//! règles sont évaluées dans un ordre **fixe** 0..9 et la première règle manquée est la seule
//! rendue : la granularité des codes sert au diagnostic, l'ordre sert au test. Elle ne lit ni
//! la base ni l'environnement, ne mute rien et ne corrige jamais une définition en silence.
//! Portage de `validate_definition` et `validate_ephemeral` de `vanyline`
//! (`app/src/dashboards/mod.rs`), ses marqueurs `VNL-APP-DSH-*` devenant `MRD-DASHBOARDS-*`.

use std::collections::HashSet;

use serde::Serialize;

use super::config::DashboardsConfig;
use super::config::current;
use super::error::DashboardsError;
use super::model::DASHBOARD_GRID_COLUMNS;
use super::model::DashboardDef;
use super::model::Layout;
use super::model::Widget;
use super::registry::RegisteredType;

/// Taille maximale d'un écran, en octets (`Exposes` de `validate_screen`).
const MAX_SCREEN_BYTES: usize = 255;
/// Hauteur maximale (en lignes) d'un widget : garde-fou de rendu, pas règle du DSD.
const MAX_WIDGET_HEIGHT: u16 = 64;
/// Borne exclusive de la ligne de départ d'un widget : garde-fou de rendu, pas règle du DSD.
const MAX_WIDGET_Y: u16 = 4_096;
/// Nom du seul type de widget refusé dans un tableau éphémère (`Exposes` de `validate_ephemeral`) :
/// un script agit sous tous les droits de son spectateur.
const SCRIPTED_TYPE: &str = "scripted";

/// Valide la forme de l'écran `screen` : non vide, au plus 255 octets, sans caractère de
/// contrôle. Ne lit pas la configuration.
///
/// # Errors
///
/// [`DashboardsError::InvalidScreen`] (`MRD-DASHBOARDS-014`) si `screen` est vide, dépasse
/// 255 octets ou contient un caractère de contrôle.
pub fn validate_screen(screen: &str) -> Result<(), DashboardsError> {
    if screen.is_empty() || screen.len() > MAX_SCREEN_BYTES || screen.chars().any(char::is_control) {
        return Err(DashboardsError::InvalidScreen);
    }
    Ok(())
}

/// Valide la définition `def` dans le contexte de l'écran `screen`, selon l'ordre **fixe** de
/// la spec : la règle 0 est la présence de la cellule de `./config.sdd`, puis les règles 1..9
/// de [`validate_with`]. La première règle manquée est la seule rendue.
///
/// # Errors
///
/// [`DashboardsError::NotConfigured`] (`MRD-DASHBOARDS-012`) si la cellule n'est pas posée —
/// jamais un défaut implicite —, sinon le code de la première règle 1..9 manquée : `001`..`008`
/// et `014`.
pub fn validate_definition(def: &DashboardDef, screen: &str) -> Result<(), DashboardsError> {
    validate_with(current()?, def, screen)
}

/// Valide comme [`validate_definition`], puis refuse tout widget de type `scripted` : un script
/// agit sous tous les droits de son spectateur et ne peut pas venir d'un contenu produit par un
/// LLM sans une définition écrite par l'utilisateur (DSD `FR-3`).
///
/// # Errors
///
/// Les codes de [`validate_definition`] (`001`..`009`, `012`, `014`), puis
/// [`DashboardsError::EphemeralScripted`] (`MRD-DASHBOARDS-009`) au premier widget `scripted`.
pub fn validate_ephemeral(def: &DashboardDef, screen: &str) -> Result<(), DashboardsError> {
    validate_definition(def, screen)?;
    for widget in &def.widgets {
        if widget.widget_type == SCRIPTED_TYPE {
            return Err(DashboardsError::EphemeralScripted {
                widget: widget.id.clone(),
            });
        }
    }
    Ok(())
}

/// Cœur interne des règles 1..9, registre et bornes lus sur une `config` donnée plutôt que sur
/// la cellule du processus : [`validate_definition`] n'est que `current()` suivi de cet appel.
/// La scission rend les bornes testables sans seconde pose — la cellule de `./config.sdd`
/// n'est posable qu'une fois par processus.
pub(crate) fn validate_with(
    config: &DashboardsConfig,
    def: &DashboardDef,
    screen: &str,
) -> Result<(), DashboardsError> {
    let bounds = config.bounds();
    validate_screen(screen)?;
    if serialized_body_len(&def.layout, &def.widgets)? > bounds.max_bytes {
        return Err(DashboardsError::DefinitionTooLarge);
    }
    if def.widgets.len() > bounds.max_widgets {
        return Err(DashboardsError::TooManyWidgets);
    }
    let mut seen_ids: HashSet<&str> = HashSet::with_capacity(def.widgets.len());
    for widget in &def.widgets {
        if widget.id.is_empty() || !seen_ids.insert(widget.id.as_str()) {
            return Err(DashboardsError::DuplicateWidgetId {
                widget: widget.id.clone(),
            });
        }
    }
    // Les types enregistrés sont retenus ici : le registre n'est pas muté pendant la validation,
    // les règles 8 et 9 n'ont donc pas à le relire.
    let mut registered: Vec<&RegisteredType> = Vec::with_capacity(def.widgets.len());
    for widget in &def.widgets {
        let Some(registered_type) = config.registry().get(&widget.widget_type) else {
            return Err(DashboardsError::UnknownWidgetType {
                widget: widget.id.clone(),
            });
        };
        registered.push(registered_type);
    }
    for widget in &def.widgets {
        if !widget.config.is_object() {
            return Err(DashboardsError::ConfigNotObject {
                widget: widget.id.clone(),
            });
        }
    }
    validate_grid(&def.layout, &def.widgets)?;
    // Le message du registre (fixe, `./registry.sdd`) est délibérément écarté : seul le code
    // `MRD-DASHBOARDS-*` est rendu, il ne cite jamais la valeur ni un texte d'hôte.
    for (widget, registered_type) in def.widgets.iter().zip(&registered) {
        if registered_type.validate_config(&widget.config).is_err() {
            return Err(DashboardsError::ConfigInvalid {
                widget: widget.id.clone(),
            });
        }
    }
    for (widget, registered_type) in def.widgets.iter().zip(&registered) {
        if registered_type
            .validate_in_context(screen, &widget.config)
            .is_err()
        {
            return Err(DashboardsError::ContextRejected {
                widget: widget.id.clone(),
            });
        }
    }
    Ok(())
}

/// Règle 7 : `columns` vaut [`DASHBOARD_GRID_COLUMNS`] ; chaque widget a `w ≥ 1`, `x + w ≤ 12`
/// calculé en `checked_add` (un dépassement d'entier est `InvalidGrid`), `h ∈ [1, 64]` et
/// `y < 4096`. Aucun contrôle de chevauchement n'est contractuel ici.
fn validate_grid(layout: &Layout, widgets: &[Widget]) -> Result<(), DashboardsError> {
    if layout.columns != DASHBOARD_GRID_COLUMNS {
        return Err(DashboardsError::InvalidGrid { widget: None });
    }
    for widget in widgets {
        let within_width = widget
            .x
            .checked_add(widget.w)
            .is_some_and(|right_edge| right_edge <= DASHBOARD_GRID_COLUMNS);
        if widget.w == 0
            || widget.h == 0
            || widget.h > MAX_WIDGET_HEIGHT
            || widget.y >= MAX_WIDGET_Y
            || !within_width
        {
            return Err(DashboardsError::InvalidGrid {
                widget: Some(widget.id.clone()),
            });
        }
    }
    Ok(())
}

/// Taille en octets de `{layout, widgets}` sérialisé en JSON — la mesure de la borne
/// `max_bytes` : le titre de la définition n'y entre pas. L'emprunt évite de cloner un contenu
/// précisément non encore borné ; une échec de sérialisation de ces types datés est une anomalie
/// de programmation, rendue `Internal`, jamais une panic.
fn serialized_body_len(layout: &Layout, widgets: &[Widget]) -> Result<usize, DashboardsError> {
    #[derive(Serialize)]
    struct BodyRef<'a> {
        layout: &'a Layout,
        widgets: &'a [Widget],
    }
    let bytes = serde_json::to_vec(&BodyRef { layout, widgets }).map_err(|_| DashboardsError::Internal)?;
    Ok(bytes.len())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::json;

    use super::validate_definition;
    use super::validate_ephemeral;
    use super::validate_screen;
    use super::validate_with;
    use crate::dashboards::config::DashboardBounds;
    use crate::dashboards::config::DashboardDefaults;
    use crate::dashboards::config::DashboardsConfig;
    use crate::dashboards::error::DashboardsError;
    use crate::dashboards::model::DashboardDef;
    use crate::dashboards::model::Layout;
    use crate::dashboards::model::Widget;
    use crate::dashboards::registry::TimeseriesLimits;
    use crate::dashboards::registry::WidgetRegistry;
    use crate::dashboards::registry::WidgetTypeDef;

    /// Source de défauts nulle : aucune pose de cellule, la source de défauts est sans usage ici.
    struct NoDefaults;

    impl DashboardDefaults for NoDefaults {
        fn default_for(&self, _screen: &str) -> Option<DashboardDef> {
            None
        }
    }

    /// Le registre des tests unitaires : les six types génériques (dont `scripted`) et le type
    /// d'hôte `kpi` de schéma `{value: number}` fermé.
    fn test_registry() -> WidgetRegistry {
        let mut registry = WidgetRegistry::with_generic_types(TimeseriesLimits::default());
        registry
            .register(WidgetTypeDef::new(
                "kpi",
                json!({
                    "type": "object",
                    "properties": { "value": { "type": "number" } },
                    "required": ["value"],
                    "additionalProperties": false
                }),
            ))
            .expect("le type d'hôte kpi s'enregistre sur un registre de test");
        registry
    }

    /// Une configuration hors cellule, aux bornes `max_widgets` données et `max_bytes` du DSD.
    fn sized_config(max_widgets: usize) -> DashboardsConfig {
        DashboardsConfig::new(test_registry(), Arc::new(NoDefaults)).with_bounds(DashboardBounds {
            max_widgets,
            max_bytes: 65_536,
        })
    }

    /// Un widget `kpi` conforme hors son identifiant : grille `x=0 w=4 h=4`, `config` `{value: 1}`.
    fn kpi_widget(id: &str) -> Widget {
        Widget {
            id: id.to_string(),
            widget_type: "kpi".to_string(),
            config: json!({"value": 1}),
            x: 0,
            y: 0,
            w: 4,
            h: 4,
        }
    }

    /// Une définition de titre `t`, grille par défaut, portant `widgets`.
    fn def_with(widgets: Vec<Widget>) -> DashboardDef {
        DashboardDef {
            title: "t".to_string(),
            layout: Layout::default(),
            widgets,
        }
    }

    /// Scenario « avant configuration l'erreur est typée » : dans ce processus de test de la
    /// librairie la cellule n'est jamais posée (les poses vivent dans le binaire
    /// `tests/dashboards_config.rs`) ; `validate_definition` et `validate_ephemeral` rendent
    /// `NotConfigured` (`MRD-DASHBOARDS-012`) sur une définition par ailleurs valide, sans
    /// défaut implicite — ni registre implicite, ni bornes implicites.
    #[test]
    fn scenario_avant_configuration_l_erreur_est_typed() {
        let def = def_with(vec![kpi_widget("w1")]);
        let err = validate_definition(&def, "home").expect_err(
            "sans pose de la cellule, aucune définition n'est acceptée : pas de défaut implicite",
        );
        assert!(
            matches!(err, DashboardsError::NotConfigured),
            "la règle 0 rend NotConfigured, pas un autre code : {err:?}"
        );
        assert_eq!(err.code(), "MRD-DASHBOARDS-012");
        let err = validate_ephemeral(&def, "home")
            .expect_err("la voie éphémère lisant la même cellule, la règle 0 s'applique aussi");
        assert_eq!(err.code(), "MRD-DASHBOARDS-012");
    }

    /// Scenario « une définition standard passe, bornes réglées par l'hôte » : trois widgets
    /// valides, `max_widgets = 3` puis `max_widgets = 2`. La cellule de `config.sdd` n'est
    /// posable qu'une fois par processus et ce processus de test de la librairie ne la pose
    /// jamais ; le scénario exerce donc la voie interne `validate_with`, que
    /// `validate_definition` appelle sur `current()` — le branchement sur la cellule est prouvé
    /// par les scénarios du binaire `tests/dashboards_config.rs`.
    #[test]
    fn scenario_une_definition_standard_passe_bornes_reglees_par_l_hote() {
        let def = def_with(vec![kpi_widget("w1"), kpi_widget("w2"), kpi_widget("w3")]);
        validate_with(&sized_config(3), &def, "home").expect("3 widgets sous la borne max_widgets = 3 : Ok");
        let err = validate_with(&sized_config(2), &def, "home")
            .expect_err("la même définition sous max_widgets = 2 doit être refusée");
        assert!(
            matches!(err, DashboardsError::TooManyWidgets),
            "le refus est TooManyWidgets, pas un autre code : {err:?}"
        );
        assert_eq!(err.code(), "MRD-DASHBOARDS-001");
    }

    /// `Exposes` « `validate_screen` » : vide, plus de 255 octets ou caractère de contrôle sont
    /// `InvalidScreen` (`MRD-DASHBOARDS-014`) ; un écran usuel et un écran de exactement 255
    /// octets passent. La cellule n'intervient pas dans ce contrôle.
    #[test]
    fn validate_screen_refuse_vide_trop_long_et_caractere_de_controle() {
        for bad in ["", &"a".repeat(256), "accueil\n", "accueil\u{7}"] {
            let err =
                validate_screen(bad).expect_err("un écran vide, trop long ou de contrôle doit être refusé");
            assert_eq!(err.code(), "MRD-DASHBOARDS-014", "écran {bad:?}");
        }
        for good in ["home", "project/p", &"a".repeat(255)] {
            validate_screen(good).unwrap_or_else(|err| panic!("l'écran {good:?} est valide : {err}"));
        }
    }
}
