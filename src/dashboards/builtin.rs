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
                            "prefixItems": [
                                { "type": "integer" },
                                { "type": ["number", "null"] }
                            ],
                            "minItems": 2,
                            "maxItems": 2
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
mod tests {}
