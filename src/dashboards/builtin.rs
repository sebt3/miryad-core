//! Les six types de widget génériques livrés par la crate (`./builtin.sdd`).
//!
//! Types génériques **sans aucune dépendance de domaine** (DSD `miryad-core/dashboards`,
//! `FR-2`, `FR-9`) : `bar`, `pie`, `timeseries`, `markdown`, `mermaid`, `scripted`. Chacun
//! porte le schéma JSON **fermé** (`additionalProperties: false` à chaque niveau d'objet) de
//! sa `config` ; `timeseries` ajoute un contrôle Rust pour les règles qu'un schéma n'exprime
//! pas — temps strictement croissants et bornes de comptage réglables. `bar`, `pie` et
//! `timeseries` sont scriptables ; `markdown`, `mermaid` et `scripted` prennent leur contenu
//! directement dans leur `config`, sans script. Aucune validation de rendu ici : le rendu est
//! hors crate, et ce fichier ne corrige, ne tronque ni ne complète jamais une `config`.

use std::sync::Arc;

use serde_json::Value;
use serde_json::json;

use super::registry::TimeseriesLimits;
use super::registry::WidgetTypeDef;

/// Refus (branche défensive du `TypeCheck` de `timeseries`) : la forme attendue par le contrôle
/// n'est pas là alors que le schéma passe — message fixe, jamais la valeur.
const SHAPE_REJECTED: &str = "timeseries config rejected by schema";
/// Refus : plus de séries que `max_series`.
const SERIES_LIMIT: &str = "timeseries config exceeds its series limit";
/// Refus : plus de points que `max_points` dans une série.
const POINTS_LIMIT: &str = "timeseries series exceeds its point limit";
/// Refus : le premier élément d'un point n'est pas un entier.
const TIME_NOT_INTEGER: &str = "timeseries point timestamp is not an integer";
/// Refus : un temps ne suit pas strictement le précédent dans sa série.
const TIME_NOT_INCREASING: &str = "timeseries timestamps must strictly increase";
/// Refus : `markers` et `thresholds` réunis dépassent `max_markers`.
const MARKERS_LIMIT: &str = "timeseries config exceeds its marker limit";

/// Les six définitions livrées, dans l'ordre alphabétique des noms, appelées par
/// `WidgetRegistry::with_generic_types` (`./builtin.sdd`, `Exposes`).
pub(crate) fn generic_types(limits: TimeseriesLimits) -> Vec<WidgetTypeDef> {
    vec![
        categorical("bar"),
        markdown(),
        mermaid(),
        categorical("pie"),
        scripted(),
        timeseries(limits),
    ]
}

/// `bar` et `pie` partagent la même grammaire : `{title?, data: [{label, value}]}`, `data`
/// requis, scriptable.
fn categorical(name: &str) -> WidgetTypeDef {
    WidgetTypeDef::new(name, categorical_schema()).scriptable(true)
}

/// `markdown` : `{text}` seul, `text` requis ; non scriptable.
fn markdown() -> WidgetTypeDef {
    WidgetTypeDef::new("markdown", markdown_schema())
}

/// `mermaid` : `{title?, source}`, `source` requis ; non scriptable.
fn mermaid() -> WidgetTypeDef {
    WidgetTypeDef::new("mermaid", mermaid_schema())
}

/// `scripted` : `{script (non vide), ttl_secs? (entier ≥ 0)}`, `script` requis ; le type n'est
/// pas scriptable — son script est dans sa `config`, il ne peut pas être produit par un script.
fn scripted() -> WidgetTypeDef {
    WidgetTypeDef::new("scripted", scripted_schema())
}

/// `timeseries` : la grammaire de la série temporelle plus le contrôle Rust des temps et des
/// bornes, scriptable.
fn timeseries(limits: TimeseriesLimits) -> WidgetTypeDef {
    WidgetTypeDef::new("timeseries", timeseries_schema())
        .scriptable(true)
        .with_check(Arc::new(move |config: &Value| check_timeseries(config, limits)))
}

/// Schéma de `bar` et `pie` : un objet fermé, `data` requis, chaque entrée réduite à
/// `label`/`value`.
fn categorical_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "title": { "type": "string" },
            "data": {
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {
                        "label": { "type": "string" },
                        "value": { "type": "number" }
                    },
                    "required": ["label", "value"],
                    "additionalProperties": false
                }
            }
        },
        "required": ["data"],
        "additionalProperties": false
    })
}

/// Schéma de `markdown` : le seul champ `text`.
fn markdown_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "text": { "type": "string" }
        },
        "required": ["text"],
        "additionalProperties": false
    })
}

/// Schéma de `mermaid` : un `title` optionnel et la source du diagramme.
fn mermaid_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "title": { "type": "string" },
            "source": { "type": "string" }
        },
        "required": ["source"],
        "additionalProperties": false
    })
}

/// Schéma de `scripted` : un script non vide et un ancienneté optionnelle en secondes.
fn scripted_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "script": { "type": "string", "minLength": 1 },
            "ttl_secs": { "type": "integer", "minimum": 0 }
        },
        "required": ["script"],
        "additionalProperties": false
    })
}

/// Schéma de `timeseries` : series (points paires `[t, v]` où `t` est un entier et `v` un nombre
/// ou `null` — trou conservé), markers, thresholds et source, chaque niveau d'objet fermé.
fn timeseries_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "title": { "type": "string" },
            "unit": { "type": "string" },
            "series": {
                "type": "array",
                "minItems": 1,
                "items": {
                    "type": "object",
                    "properties": {
                        "name": { "type": "string" },
                        "labels": {
                            "type": "object",
                            "additionalProperties": { "type": "string" }
                        },
                        "points": {
                            "type": "array",
                            "items": {
                                "type": "array",
                                "prefixItems": [
                                    { "type": "integer" },
                                    { "type": ["number", "null"] }
                                ],
                                "minItems": 2,
                                "maxItems": 2
                            }
                        }
                    },
                    "required": ["name", "points"],
                    "additionalProperties": false
                }
            },
            "markers": {
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {
                        "at": { "type": "integer" },
                        "label": { "type": "string" }
                    },
                    "required": ["at", "label"],
                    "additionalProperties": false
                }
            },
            "thresholds": {
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {
                        "value": { "type": "number" },
                        "label": { "type": "string" }
                    },
                    "required": ["value", "label"],
                    "additionalProperties": false
                }
            },
            "source": {
                "type": "object",
                "properties": {
                    "kind": { "type": "string" },
                    "query": { "type": "string" },
                    "from": { "type": "integer" },
                    "to": { "type": "integer" }
                },
                "required": ["kind", "query", "from", "to"],
                "additionalProperties": false
            }
        },
        "required": ["series"],
        "additionalProperties": false
    })
}

/// Le contrôle Rust de `timeseries` : le schéma a passé, restent les règles qu'il n'exprime
/// pas — `t` strictement croissant par série, bornes de la structure. Refus sans troncature.
fn check_timeseries(config: &Value, limits: TimeseriesLimits) -> Result<(), &'static str> {
    let Some(series) = config.get("series").and_then(Value::as_array) else {
        return Err(SHAPE_REJECTED);
    };
    if series.len() > limits.max_series {
        return Err(SERIES_LIMIT);
    }
    for entry in series {
        let Some(points) = entry.get("points").and_then(Value::as_array) else {
            return Err(SHAPE_REJECTED);
        };
        if points.len() > limits.max_points {
            return Err(POINTS_LIMIT);
        }
        let mut previous: Option<i128> = None;
        for point in points {
            let pair = point.as_array();
            let time = pair.and_then(|items| items.first()).and_then(point_time);
            let Some(time) = time else {
                return Err(TIME_NOT_INTEGER);
            };
            if previous.is_some_and(|before| time <= before) {
                return Err(TIME_NOT_INCREASING);
            }
            previous = Some(time);
        }
    }
    let markers = array_len(config, "markers");
    let thresholds = array_len(config, "thresholds");
    let Some(total) = markers.checked_add(thresholds) else {
        return Err(MARKERS_LIMIT);
    };
    if total > limits.max_markers {
        return Err(MARKERS_LIMIT);
    }
    Ok(())
}

/// Le premier élément d'un point en millisecondes UTC : un entier signé, ou un entier non signé
/// trop grand pour `i64` ramené dans `i128` ; `None` pour tout autre genre (dont un nombre
/// flottant, que le schéma a déjà refusé).
fn point_time(value: &Value) -> Option<i128> {
    if let Some(t) = value.as_i64() {
        return Some(i128::from(t));
    }
    value.as_u64().map(i128::from)
}

/// Le nombre d'éléments du tableau `key`, `0` si la clé est absente ou n'est pas un tableau
/// (le schéma a passé, ces deux cas sont défensifs).
fn array_len(config: &Value, key: &str) -> usize {
    match config.get(key).and_then(Value::as_array) {
        Some(items) => items.len(),
        None => 0,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::Value;
    use serde_json::json;

    use super::super::registry::RegisteredType;
    use super::super::registry::TimeseriesLimits;
    use super::super::registry::WidgetRegistry;

    /// Le type générique `name` du registre, panique explicite s'il manque.
    fn generic<'r>(registry: &'r WidgetRegistry, name: &str) -> &'r RegisteredType {
        registry
            .get(name)
            .unwrap_or_else(|| panic!("le type générique {name} est présent"))
    }

    /// Scenario « un diagramme en barres conforme passe » : la config
    /// `{title: "t", data: [{label: "ok", value: 0.93}]}` est validée comme `bar` puis comme
    /// `pie`, et les deux passent.
    #[test]
    fn scenario_un_diagramme_en_barres_conforme_passe() {
        let registry = WidgetRegistry::with_generic_types(TimeseriesLimits::default());
        let config = json!({"title": "t", "data": [{"label": "ok", "value": 0.93}]});
        for name in ["bar", "pie"] {
            generic(&registry, name)
                .validate_config(&config)
                .unwrap_or_else(|err| panic!("la config conforme doit passer comme {name} : {err}"));
        }
    }

    /// Scenario « les configs hors grammaire sont refusées » : `bar` refuse `{data: 3}`,
    /// `{data: [{label: "a", value: "b"}]}`, `{data: [], extra: 1}` et `{}` ; `markdown` refuse
    /// `{text: 1}` ; `scripted` refuse `{script: ""}` et `{script: "1", ttl_secs: -1}` — chaque
    /// refus est rendu sans citer la valeur.
    #[test]
    fn scenario_les_configs_hors_grammaire_sont_refusees() {
        let registry = WidgetRegistry::with_generic_types(TimeseriesLimits::default());
        let refusals: &[(&str, Value, &str)] = &[
            ("bar", json!({"data": 3}), "3"),
            ("bar", json!({"data": [{"label": "a", "value": "b"}]}), "\"b\""),
            ("bar", json!({"data": [], "extra": 1}), "extra"),
            ("bar", json!({}), "data"),
            ("markdown", json!({"text": 1}), "1"),
            ("scripted", json!({"script": ""}), "script"),
            ("scripted", json!({"script": "1", "ttl_secs": -1}), "-1"),
        ];
        for (name, config, forbidden) in refusals {
            let err = generic(&registry, name)
                .validate_config(config)
                .expect_err("une config hors grammaire est refusée");
            assert!(
                !err.contains(forbidden),
                "le refus de {name} pour {config} ne doit pas citer {forbidden} : {err}"
            );
        }
    }

    /// Scenario « une série temporelle conforme passe » : la config de la spec passe comme
    /// `timeseries` et le `null` de `[2000, null]` est un trou conservé — la validation ne
    /// corrige, ne tronque ni ne complète rien : la config d'entrée ressort inchangée.
    #[test]
    fn scenario_une_serie_temporelle_conforme_passe() {
        let registry = WidgetRegistry::with_generic_types(TimeseriesLimits::default());
        let config = json!({
            "unit": "%",
            "series": [{
                "name": "cpu",
                "labels": {"pod": "a"},
                "points": [[1000, 0.4], [2000, null], [3000, 0.6]]
            }],
            "markers": [{"at": 2000, "label": "incident"}],
            "thresholds": [{"value": 0.9, "label": "seuil"}]
        });
        let before = config.clone();
        generic(&registry, "timeseries")
            .validate_config(&config)
            .unwrap_or_else(|err| panic!("la config timeseries conforme doit passer : {err}"));
        assert_eq!(
            config, before,
            "la validation ne corrige ni ne complète la config"
        );
        let hole = config
            .get("series")
            .and_then(Value::as_array)
            .and_then(|series| series.first())
            .and_then(|first| first.get("points"))
            .and_then(Value::as_array)
            .and_then(|points| points.get(1))
            .and_then(|point| point.get(1));
        assert_eq!(
            hole,
            Some(&Value::Null),
            "le null de [2000, null] survit au round-trip de validation : trou conservé, jamais interpolé"
        );
    }

    /// Message fixe de refus par le schéma (constante privée de `./registry.rs`, rappelé ici).
    const SCHEMA_REJECTED: &str = "config rejected by schema";

    /// La config timeseries dont la première série porte `points`, le reste conforme.
    fn timeseries_with_points(points: &Value) -> Value {
        json!({"series": [{"name": "s", "points": points}]})
    }

    /// Scenario « les séries temporelles hors contrat sont refusées sans troncature » : une
    /// `series` vide, des `t` non croissants, des `t` égaux, un `t` non entier, un `v` chaîne,
    /// 21 séries, une série de 2 001 points, 51 repères (26 `markers` + 25 `thresholds`), un
    /// `source` dont `from` est une chaîne, une clé inconnue dans la config ou dans une série —
    /// chacune refusée aux bornes par défaut, par la couche que la spec lui assigne (schéma ou
    /// `TypeCheck`), sans que la config soit modifiée.
    #[test]
    fn scenario_les_series_temporelles_hors_contrat_sont_refusees_sans_troncature() {
        let registry = WidgetRegistry::with_generic_types(TimeseriesLimits::default());
        let series_21: Vec<Value> = (0..21i64)
            .map(|i| json!({"name": format!("s{i}"), "points": [[1, 0.5]]}))
            .collect();
        let points_2001: Vec<Value> = (0..2001i64).map(|i| json!([i, 1.0])).collect();
        let markers_26: Vec<Value> = (0..26i64).map(|i| json!({"at": i, "label": "m"})).collect();
        let thresholds_25: Vec<Value> = (0..25i64).map(|i| json!({"value": i, "label": "t"})).collect();
        let refusals: &[(&str, Value, &str)] = &[
            ("series vide", json!({"series": []}), SCHEMA_REJECTED),
            (
                "t non croissants",
                timeseries_with_points(&json!([[2000, 1.0], [1000, 2.0]])),
                super::TIME_NOT_INCREASING,
            ),
            (
                "t égaux",
                timeseries_with_points(&json!([[1000, 1.0], [1000, 2.0]])),
                super::TIME_NOT_INCREASING,
            ),
            (
                "t non entier",
                timeseries_with_points(&json!([[1.5, 1.0]])),
                SCHEMA_REJECTED,
            ),
            (
                "v chaîne",
                timeseries_with_points(&json!([[1000, "x"]])),
                SCHEMA_REJECTED,
            ),
            ("21 séries", json!({"series": series_21}), super::SERIES_LIMIT),
            (
                "2 001 points",
                timeseries_with_points(&json!(points_2001)),
                super::POINTS_LIMIT,
            ),
            (
                "51 repères",
                json!({
                    "series": [{"name": "s", "points": [[1, 0.5]]}],
                    "markers": markers_26,
                    "thresholds": thresholds_25
                }),
                super::MARKERS_LIMIT,
            ),
            (
                "source.from chaîne",
                json!({
                    "series": [{"name": "s", "points": [[1, 0.5]]}],
                    "source": {"kind": "prom", "query": "q", "from": "hier", "to": 2}
                }),
                SCHEMA_REJECTED,
            ),
            (
                "clé inconnue dans la config",
                json!({"series": [{"name": "s", "points": [[1, 0.5]]}], "extra": 1}),
                SCHEMA_REJECTED,
            ),
            (
                "clé inconnue dans une série",
                json!({"series": [{"name": "s", "points": [[1, 0.5]], "couleur": "bleu"}]}),
                SCHEMA_REJECTED,
            ),
        ];
        for (case, config, expected) in refusals {
            let before = config.clone();
            let err = generic(&registry, "timeseries")
                .validate_config(config)
                .expect_err("{case} doit être refusée");
            assert_eq!(err, *expected, "{case} : refus par la couche attendue");
            assert_eq!(config, &before, "{case} : refus sans troncature ni correction");
        }
    }

    /// La config timeseries à `series_count` séries de `points_per_series` points et
    /// `marker_count` repères (`markers` + `thresholds` réunis).
    fn timeseries_sized(series_count: i64, points_per_series: i64, marker_count: i64) -> Value {
        let series: Vec<Value> = (0..series_count)
            .map(|s| {
                let points: Vec<Value> = (0..points_per_series).map(|p| json!([p * 1000, 1.0])).collect();
                json!({"name": format!("s{s}"), "points": points})
            })
            .collect();
        let markers: Vec<Value> = (0..(marker_count.div_euclid(2)))
            .map(|i| json!({"at": i, "label": "m"}))
            .collect();
        let thresholds: Vec<Value> = (0..(marker_count - marker_count.div_euclid(2)))
            .map(|i| json!({"value": i, "label": "t"}))
            .collect();
        json!({"series": series, "markers": markers, "thresholds": thresholds})
    }

    /// Scenario « les bornes de timeseries sont réglables » : avec
    /// `TimeseriesLimits { max_series: 2, max_points: 3, max_markers: 1 }`, une config à 3 séries,
    /// une série de 4 points et 2 repères sont refusées, et une config à 2 séries de 3 points et
    /// 1 repère passe.
    #[test]
    fn scenario_les_bornes_de_timeseries_sont_reglables() {
        let registry = WidgetRegistry::with_generic_types(TimeseriesLimits {
            max_series: 2,
            max_points: 3,
            max_markers: 1,
        });
        let registered = generic(&registry, "timeseries");
        for (case, config, expected) in [
            ("3 séries", timeseries_sized(3, 1, 0), super::SERIES_LIMIT),
            ("4 points", timeseries_sized(1, 4, 0), super::POINTS_LIMIT),
            ("2 repères", timeseries_sized(1, 1, 2), super::MARKERS_LIMIT),
        ] {
            let err = registered
                .validate_config(&config)
                .expect_err("doit être refusée aux bornes réglées");
            assert_eq!(
                err, expected,
                "{case} : refus par le TypeCheck aux bornes réglées"
            );
        }
        registered
            .validate_config(&timeseries_sized(2, 3, 1))
            .expect("2 séries de 3 points et 1 repère passent aux bornes {2, 3, 1}");
    }

    /// Scenario « seuls trois types sont scriptables » : sur
    /// `WidgetRegistry::with_generic_types(TimeseriesLimits::default())`, `is_scriptable()` est
    /// vrai pour `bar`, `pie`, `timeseries` et faux pour `markdown`, `mermaid`, `scripted`.
    #[test]
    fn scenario_seuls_trois_types_sont_scriptables() {
        let registry = WidgetRegistry::with_generic_types(TimeseriesLimits::default());
        let scriptability = [
            ("bar", true),
            ("markdown", false),
            ("mermaid", false),
            ("pie", true),
            ("scripted", false),
            ("timeseries", true),
        ];
        for (name, scriptable) in scriptability {
            assert_eq!(
                generic(&registry, name).is_scriptable(),
                scriptable,
                "indicateur scriptable de {name}"
            );
        }
    }
}
