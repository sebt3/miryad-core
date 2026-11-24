//! Crate d'intégration rattachée à `src/dashboards/config.sdd` : le `Scenario`
//! « une configuration se pose une fois » pose la cellule `OnceLock` de `./src/dashboards/config.rs`
//! et ne peut donc s'exercer que dans un processus de test dédié (mécanisme de
//! `tests/workflow_policy.rs`, `Tasks` de la spec). Ce binaire est ce processus : un seul
//! `#[test]`, seul poseur de la cellule de ce processus. `current()` étant `pub(crate)`, la preuve
//! de la pose se limite ici aux accès publics : premier `configure` `Ok`, second
//! `AlreadyConfigured` sans effet — le reste du `Scenario` (« `current()` rend la config posée »)
//! est hors de portée de la surface publique d'une crate d'intégration.
//!
//! Protocole des scénarios à pose de cellule (consigné) : les `Scenario` de `./validate.sdd` et
//! de `./output.sdd` qui
//! exigent la cellule posée s'ajoutent ici en **fonctions nommées d'après leur Scenario**,
//! appelées en séquence depuis l'unique `#[test]`, après la pose et le contrôle
//! `AlreadyConfigured` existants — pas de second `#[test]`, pas de `#[serial]`. La config posée
//! porte un registre unique couvrant tous les types que ces scénarios exigent : les six types
//! génériques (dont `scripted`) plus les types d'hôte `kpi` (déclaré `scriptable` pour les
//! scénarios de `./output.sdd`, aucun scénario de `./validate.sdd` ne lisant l'indicateur),
//! `ctx` et `gauge` (non scriptable).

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
#![cfg(feature = "dashboards")]

use std::sync::Arc;

use miryad_core::dashboards::config::DashboardBounds;
use miryad_core::dashboards::config::DashboardDefaults;
use miryad_core::dashboards::config::DashboardsConfig;
use miryad_core::dashboards::config::configure;
use miryad_core::dashboards::error::DashboardsError;
use miryad_core::dashboards::model::DashboardDef;
use miryad_core::dashboards::model::Layout;
use miryad_core::dashboards::model::Widget;
use miryad_core::dashboards::output::validate_output;
use miryad_core::dashboards::registry::ContextCheck;
use miryad_core::dashboards::registry::TimeseriesLimits;
use miryad_core::dashboards::registry::WidgetRegistry;
use miryad_core::dashboards::registry::WidgetTypeDef;
use miryad_core::dashboards::validate::validate_definition;
use miryad_core::dashboards::validate::validate_ephemeral;
use serde_json::Value;
use serde_json::json;

/// Source de défauts nulle : aucun écran n'a de tableau par défaut.
struct NoDefaults;

impl DashboardDefaults for NoDefaults {
    fn default_for(&self, _screen: &str) -> Option<DashboardDef> {
        None
    }
}

/// Le registre posé par la config unique du processus : les six types génériques (dont
/// `scripted`, pour le scénario éphémère), le type d'hôte `kpi` de schéma `{value: number}`
/// fermé, **déclaré scriptable** pour les scénarios de `./output.sdd` (l'indicateur n'est lu
/// par aucune règle de `./validate.sdd`), le type d'hôte `gauge` non scriptable, et le type
/// d'hôte `ctx` dont le `ContextCheck` refuse tout écran hors `project/`.
fn host_registry() -> WidgetRegistry {
    let mut registry = WidgetRegistry::with_generic_types(TimeseriesLimits::default());
    registry
        .register(
            WidgetTypeDef::new(
                "kpi",
                json!({
                    "type": "object",
                    "properties": { "value": { "type": "number" } },
                    "required": ["value"],
                    "additionalProperties": false
                }),
            )
            .scriptable(true),
        )
        .expect("le type d'hôte kpi s'enregistre");
    registry
        .register(WidgetTypeDef::new(
            "gauge",
            json!({"type": "object", "additionalProperties": false}),
        ))
        .expect("le type d'hôte gauge s'enregistre");
    let context_check: ContextCheck = Arc::new(|screen: &str, _config: &Value| {
        if screen.starts_with("project/") {
            Ok(())
        } else {
            Err("screen must start with project/")
        }
    });
    registry
        .register(WidgetTypeDef::new("ctx", json!({"type": "object"})).with_context_check(context_check))
        .expect("le type d'hôte ctx s'enregistre");
    registry
}

/// Une configuration distincte pour la seconde tentative : bornes différentes.
fn other_config() -> DashboardsConfig {
    DashboardsConfig::new(WidgetRegistry::default(), Arc::new(NoDefaults)).with_bounds(DashboardBounds {
        max_widgets: 3,
        max_bytes: 1024,
    })
}

/// Un widget `kpi` de grille `x=0 w=4 h=4`, à la `config` donnée.
fn kpi_widget(id: &str, config: Value) -> Widget {
    Widget {
        id: id.to_string(),
        widget_type: "kpi".to_string(),
        config,
        x: 0,
        y: 0,
        w: 4,
        h: 4,
    }
}

/// Une définition de titre « tableau », grille par défaut, portant `widgets`.
fn def_with(widgets: Vec<Widget>) -> DashboardDef {
    DashboardDef {
        title: "tableau".to_string(),
        layout: Layout::default(),
        widgets,
    }
}

/// Scenario « la première règle manquée est celle rendue » (`./validate.sdd`) : quatre
/// définitions fautives rendent chacune un code unique — 25 widgets de type connu → `001` ;
/// 25 widgets dont un de type inconnu → `001` (la borne de nombre prime sur le type) ; un
/// widget `x=11 w=4` → `004` ; un widget à config scalaire `3` → `006`.
fn la_premiere_regle_manquee_est_celle_rendue() {
    let bornes_depassees: Vec<Widget> = (1..=25)
        .map(|index| kpi_widget(&format!("w{index}"), json!({"value": 1})))
        .collect();
    let err = validate_definition(&def_with(bornes_depassees.clone()), "home")
        .expect_err("25 widgets dépassent la borne par défaut de 24");
    assert_eq!(err.code(), "MRD-DASHBOARDS-001", "{err}");
    let mut type_inconnu = bornes_depassees;
    if let Some(first) = type_inconnu.first_mut() {
        first.widget_type = "inconnu".to_string();
    }
    let err = validate_definition(&def_with(type_inconnu), "home")
        .expect_err("un type inconnu parmi 25 widgets ne doit rien changer au code rendu");
    assert_eq!(
        err.code(),
        "MRD-DASHBOARDS-001",
        "la borne de nombre prime : {err}"
    );
    let mut hors_grille = kpi_widget("w1", json!({"value": 1}));
    hors_grille.x = 11;
    hors_grille.w = 4;
    let err = validate_definition(&def_with(vec![hors_grille]), "home")
        .expect_err("x + w = 15 > 12 est une grille invalide");
    assert_eq!(err.code(), "MRD-DASHBOARDS-004", "{err}");
    let err = validate_definition(&def_with(vec![kpi_widget("w1", json!(3))]), "home")
        .expect_err("une config scalaire n'est pas un objet");
    assert_eq!(err.code(), "MRD-DASHBOARDS-006", "{err}");
}

/// Scenario « la config est contrôlée par le type d'hôte » (`./validate.sdd`) : sous le type
/// `kpi` de schéma `{value: number}` fermé, `{value: "x"}` rend `ConfigInvalid` (`007`) — sans
/// citer la valeur ni le message du registre — et `{value: 3}` rend `Ok`.
fn la_config_est_controlee_par_le_type_d_hote() {
    let err = validate_definition(&def_with(vec![kpi_widget("w1", json!({"value": "x"}))]), "home")
        .expect_err("une config hors schéma du type d'hôte doit être refusée");
    assert_eq!(err.code(), "MRD-DASHBOARDS-007", "{err}");
    let rendered = err.to_string();
    assert!(
        !rendered.contains("schema") && !rendered.contains('x'),
        "le message du registre n'est jamais cité : {rendered}"
    );
    validate_definition(&def_with(vec![kpi_widget("w1", json!({"value": 3}))]), "home")
        .expect("une config conforme au schéma du type d'hôte passe");
}

/// Scenario « le validateur de contexte de l'hôte refuse » (`./validate.sdd`) : le type `ctx`
/// refuse l'écran `"home"` par `ContextRejected` (`008`) et accepte `"project/p"`.
fn le_validateur_de_contexte_de_l_hote_refuse() {
    let def = def_with(vec![Widget {
        id: "w1".to_string(),
        widget_type: "ctx".to_string(),
        config: json!({}),
        x: 0,
        y: 0,
        w: 4,
        h: 4,
    }]);
    let err = validate_definition(&def, "home").expect_err("le ContextCheck de l'hôte doit refuser home");
    assert_eq!(err.code(), "MRD-DASHBOARDS-008", "{err}");
    validate_definition(&def, "project/p").expect("le même widget passe sur un écran project/");
}

/// Scenario « un écran invalide est refusé avant le reste » (`./validate.sdd`) : écran vide,
/// écran de 256 octets et écran contenant un saut de ligne rendent `InvalidScreen` (`014`) sur
/// une définition valide ; sur une définition dépassant aussi le nombre de widgets, `014`
/// prime sur `001` — la règle 1 est avant la règle 3.
fn un_ecran_invalide_est_refuse_avant_le_reste() {
    let def = def_with(vec![kpi_widget("w1", json!({"value": 1}))]);
    for screen in ["", &"a".repeat(256), "accueil\n"] {
        let err = validate_definition(&def, screen)
            .expect_err("un écran vide, trop long ou de contrôle est refusé");
        assert_eq!(err.code(), "MRD-DASHBOARDS-014", "écran {screen:?}");
    }
    let beaucoup: Vec<Widget> = (1..=25)
        .map(|index| kpi_widget(&format!("w{index}"), json!({"value": 1})))
        .collect();
    let err = validate_definition(&def_with(beaucoup), "").expect_err("la règle 1 prime sur la règle 3");
    assert_eq!(err.code(), "MRD-DASHBOARDS-014", "{err}");
}

/// Scenario « la taille sérialisée est bornée » (`./validate.sdd`) : un corps
/// `{layout, widgets}` sérialisé dépassant `max_bytes` (65 536 par défaut) rend
/// `DefinitionTooLarge` (`002`) avant toute règle de contenu — ici avant la grille, fautive
/// aussi ; le titre de la définition n'entre pas dans la mesure.
fn la_taille_serialisee_est_bornee() {
    let mut gros = kpi_widget("w1", json!({"text": "x".repeat(70_000)}));
    gros.widget_type = "markdown".to_string();
    gros.x = 11;
    gros.w = 4;
    let err = validate_definition(&def_with(vec![gros]), "home")
        .expect_err("un corps au-delà de max_bytes doit être refusé");
    assert_eq!(
        err.code(),
        "MRD-DASHBOARDS-002",
        "la taille prime sur la grille : {err}"
    );
    let mut titre_gros = def_with(vec![kpi_widget("w1", json!({"value": 1}))]);
    titre_gros.title = "t".repeat(70_000);
    validate_definition(&titre_gros, "home").expect(
        "le titre n'entre pas dans la mesure de la taille : seul le corps {layout, widgets} est borné",
    );
}

/// Scenario « un tableau éphémère refuse un widget scripté » (`./validate.sdd`) : une définition
/// valide portant un widget `scripted` à config valide rend `EphemeralScripted` (`009`) par
/// `validate_ephemeral` et `Ok` par `validate_definition` ; sans widget `scripted`, la voie
/// éphémère passe.
fn un_tableau_ephemere_refuse_un_widget_scripte() {
    let def = def_with(vec![Widget {
        id: "w1".to_string(),
        widget_type: "scripted".to_string(),
        config: json!({"script": "1 + 1", "ttl_secs": 60}),
        x: 0,
        y: 0,
        w: 4,
        h: 4,
    }]);
    let err = validate_ephemeral(&def, "home")
        .expect_err("un widget scripted ne peut pas venir d'un contenu éphémère");
    assert_eq!(err.code(), "MRD-DASHBOARDS-009", "{err}");
    validate_definition(&def, "home")
        .expect("validate_definition accepte le widget scripted d'un tableau non éphémère");
    validate_ephemeral(&def_with(vec![kpi_widget("w1", json!({"value": 1}))]), "home")
        .expect("un éphémère sans widget scripted passe");
}

/// Asserte le refus `OutputInvalid` (`MRD-DASHBOARDS-021`) d'une sortie (`./output.sdd`) :
/// variante attendue, message fixe — celui de la variante, jamais la valeur ni un texte d'hôte —
/// et aucun des fragments `forbidden`, propres à la valeur soumise, dans le rendu.
fn assert_output_invalid(value: Value, forbidden: &[&str]) {
    let err = validate_output(value).expect_err("hors contrat : la sortie doit être refusée");
    assert_eq!(err, DashboardsError::OutputInvalid, "{err}");
    assert_eq!(err.code(), "MRD-DASHBOARDS-021");
    let rendered = err.to_string();
    assert_eq!(
        rendered,
        format!("MRD-DASHBOARDS-021: {}", DashboardsError::OutputInvalid.message()),
        "le message est fixe, jamais la valeur"
    );
    for fragment in forbidden {
        assert!(
            !rendered.contains(fragment),
            "le message ne cite jamais la valeur : {rendered}"
        );
    }
}

/// La série temporelle conforme du Scenario de `./builtin.sdd` : trois points dont un `null`
/// (trou conservé), `name` et `labels` donnés.
fn serie(name: &str) -> Value {
    json!({
        "name": name,
        "labels": {"pod": "a"},
        "points": [[1000, 0.4], [2000, null], [3000, 0.6]]
    })
}

/// Scenario « un diagramme en barres conforme passe inchangé » (`./output.sdd`) :
/// `{type: "bar", config: {title, data: [{label, value}]}}` rend `Ok` et la sortie est
/// identique à l'entrée — `WidgetOutput` mappé sans normalisation.
fn un_diagramme_en_barres_conforme_passe_inchange() {
    let input = json!({"type": "bar", "config": {"title": "t", "data": [{"label": "ok", "value": 0.93}]}});
    let output = validate_output(input.clone()).expect("une sortie bar conforme doit passer");
    assert_eq!(output.widget_type, "bar");
    assert_eq!(
        serde_json::to_value(&output).expect("WidgetOutput est sérialisable"),
        input,
        "la sortie rendue est identique à l'entrée, sans normalisation"
    );
}

/// Scenario « les sorties hors contrat sont refusées sans fuite » (`./output.sdd`) : les sept
/// Givens — une chaîne, un type non scriptable, deux configs hors schéma, un type inconnu, une
/// clé de trop, un `type` non chaîne — rendent chacune `OutputInvalid` au message fixe, sans
/// citer la valeur.
fn les_sorties_hors_contrat_sont_refusees_sans_fuite() {
    let refusals: Vec<(Value, &[&str])> = vec![
        (json!("sortie scalaire"), &["scalaire"]),
        (
            json!({"type": "markdown", "config": {"text": "du markdown"}}),
            &["markdown"],
        ),
        (json!({"type": "bar", "config": {"data": 3}}), &[]),
        (
            json!({"type": "pie", "config": {"data": [{"label": "a", "value": "b"}]}}),
            &[],
        ),
        (json!({"type": "inconnu", "config": {}}), &["inconnu"]),
        (
            json!({"type": "bar", "config": {"data": []}, "extra": 1}),
            &["extra"],
        ),
        (json!({"type": 5, "config": {}}), &["5"]),
    ];
    for (value, forbidden) in refusals {
        assert_output_invalid(value, forbidden);
    }
}

/// Scenario « une série temporelle conforme passe, une non conforme est refusée »
/// (`./output.sdd`) : la série conforme de `./builtin.sdd` passe inchangée — le `null` du second
/// point est un trou conservé — et la même config portée à 21 séries (`max_series` par défaut)
/// est refusée, sans troncature ni fuite.
fn une_serie_temporelle_conforme_passe_une_non_conforme_est_refusee() {
    let conforme = json!({
        "type": "timeseries",
        "config": {
            "unit": "%",
            "series": [serie("cpu")],
            "markers": [{"at": 2000, "label": "incident"}],
            "thresholds": [{"value": 0.9, "label": "seuil"}]
        }
    });
    let output = validate_output(conforme.clone()).expect("la série temporelle conforme doit passer");
    let rendered = serde_json::to_value(&output).expect("WidgetOutput est sérialisable");
    assert_eq!(rendered, conforme, "la sortie est rendue inchangée");
    assert!(
        rendered
            .pointer("/config/series/0/points/1/1")
            .is_some_and(Value::is_null),
        "le null est un trou conservé, jamais interpolé"
    );
    let trop_de_series = json!({
        "type": "timeseries",
        "config": {
            "unit": "%",
            "series": (0..21).map(|index| serie(&format!("s{index}"))).collect::<Vec<Value>>(),
            "markers": [{"at": 2000, "label": "incident"}],
            "thresholds": [{"value": 0.9, "label": "seuil"}]
        }
    });
    assert_output_invalid(trop_de_series, &["cpu"]);
}

/// Scenario « un type d'hôte scriptable est accepté sans modifier la crate » (`./output.sdd`) :
/// `kpi`, déclaré scriptable au registre posé, passe avec sa config conforme et rend la sortie
/// inchangée ; `gauge`, non scriptable, est refusé.
fn un_type_d_hote_scriptable_est_accepte_sans_modifier_la_crate() {
    let input = json!({"type": "kpi", "config": {"value": 3}});
    let output = validate_output(input.clone()).expect("un type d'hôte scriptable doit passer");
    assert_eq!(output.widget_type, "kpi");
    assert_eq!(
        serde_json::to_value(&output).expect("WidgetOutput est sérialisable"),
        input,
        "la sortie du type d'hôte est rendue inchangée"
    );
    assert_output_invalid(json!({"type": "gauge", "config": {}}), &["gauge"]);
}

/// Scenario « une configuration se pose une fois » : le premier `configure` du processus rend
/// `Ok` ; un second appel avec une autre configuration rend `AlreadyConfigured`
/// (`MRD-DASHBOARDS-013`) et ne change rien — la première pose reste la seule effective
/// (`current()`, `pub(crate)`, n'est pas nommable depuis cette crate : voir l'en-tête).
///
/// Les fonctions des scénarios à pose de cellule de `./validate.sdd`, puis de `./output.sdd`,
/// s'exécutent ensuite, en séquence, dans ce même processus (protocole consigné dans l'en-tête).
#[test]
fn une_configuration_se_pose_une_fois() {
    let first = DashboardsConfig::new(host_registry(), Arc::new(NoDefaults));
    configure(first).expect("première pose du processus : ne peut pas échouer");
    let err =
        configure(other_config()).expect_err("une seconde pose dans le même processus doit être refusée");
    assert_eq!(
        err,
        DashboardsError::AlreadyConfigured,
        "le second appel rend AlreadyConfigured, la première config reste posée"
    );
    assert_eq!(err.code(), "MRD-DASHBOARDS-013");
    la_premiere_regle_manquee_est_celle_rendue();
    la_config_est_controlee_par_le_type_d_hote();
    le_validateur_de_contexte_de_l_hote_refuse();
    un_ecran_invalide_est_refuse_avant_le_reste();
    la_taille_serialisee_est_bornee();
    un_tableau_ephemere_refuse_un_widget_scripte();
    un_diagramme_en_barres_conforme_passe_inchange();
    les_sorties_hors_contrat_sont_refusees_sans_fuite();
    une_serie_temporelle_conforme_passe_une_non_conforme_est_refusee();
    un_type_d_hote_scriptable_est_accepte_sans_modifier_la_crate();
}
