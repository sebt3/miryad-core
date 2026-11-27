//! Validation de la sortie d'un script de widget (`./output.sdd`).
//!
//! Contrôle ce que rend un script **avant** qu'il soit affiché ou mis en cache (DSD
//! `miryad-core/dashboards`, `FR-7`, `FR-9`) : une map `{type, config}` dont le type est
//! enregistré **et** `scriptable`, et dont la `config` respecte le schéma (et le contrôle Rust)
//! de ce type. Toute autre sortie est refusée, jamais corrigée, tronquée ni complétée.
//! Générique : un type d'hôte déclaré `scriptable` est accepté sans modifier la crate (DSD
//! `AC-2`) — le caractère `scriptable` se lit dans le registre, jamais dans ce fichier.
//! Compilé sans `lymaille` : la validation ne dépend pas du service d'exécution. Portage de
//! `validate_output` de `vanyline` `app/src/widgets/output.rs`.

use serde_json::Value;

use super::config::current;
use super::error::DashboardsError;
use super::model::WidgetOutput;

/// Valide la sortie `value` d'un script de widget : un objet à **exactement** les clés `type`
/// (chaîne) et `config`, un `type` enregistré et `scriptable`, une `config` que le schéma et le
/// contrôle Rust du type acceptent. La valeur conforme est rendue **inchangée** — `WidgetOutput`
/// mappé, aucune normalisation.
///
/// `validate_output` n'est pas pure : elle lit la cellule de `./config.sdd` par `current`.
///
/// # Errors
///
/// [`DashboardsError::NotConfigured`] (`MRD-DASHBOARDS-012`) si la cellule n'est pas posée —
/// jamais `OutputInvalid` avant configuration. Sinon [`DashboardsError::OutputInvalid`]
/// (`MRD-DASHBOARDS-021`) : valeur qui n'est pas un objet à exactement `type` et `config` (une
/// clé de plus est refusée, pas ignorée), `type` non chaîne, `type` inconnu du registre, type
/// connu mais non `scriptable`, ou `config` refusée par `validate_config` du type. Message
/// fixe : jamais la valeur ni un chemin d'erreur de schéma.
pub fn validate_output(value: Value) -> Result<WidgetOutput, DashboardsError> {
    let config = current()?;
    let Value::Object(mut entries) = value else {
        return Err(DashboardsError::OutputInvalid);
    };
    // Exactement deux clés ; les deux retraits qui suivent prouvent qu'elles sont `type` et
    // `config` — une clé de trop (au plus) ou de travers est refusée, pas ignorée.
    if entries.len() != 2 {
        return Err(DashboardsError::OutputInvalid);
    }
    let Some(type_value) = entries.remove("type") else {
        return Err(DashboardsError::OutputInvalid);
    };
    let Some(config_value) = entries.remove("config") else {
        return Err(DashboardsError::OutputInvalid);
    };
    let Value::String(widget_type) = type_value else {
        return Err(DashboardsError::OutputInvalid);
    };
    let Some(registered) = config.registry().get(&widget_type) else {
        return Err(DashboardsError::OutputInvalid);
    };
    if !registered.is_scriptable() {
        return Err(DashboardsError::OutputInvalid);
    }
    // Le message du registre (fixe, `./registry.sdd`) est délibérément écarté : seul le code
    // `MRD-DASHBOARDS-021` est rendu, il ne cite jamais la valeur ni un texte d'hôte.
    if registered.validate_config(&config_value).is_err() {
        return Err(DashboardsError::OutputInvalid);
    }
    Ok(WidgetOutput {
        widget_type,
        config: config_value,
    })
}

#[cfg(test)]
mod tests {
    use serde_json::Value;
    use serde_json::json;

    use super::validate_output;
    use crate::dashboards::error::DashboardsError;

    /// Must « `NotConfigured` avant configuration, jamais `OutputInvalid` » : dans ce processus
    /// de test de la librairie, aucune pose n'est faite (les poses vivent dans le binaire
    /// d'intégration `tests/dashboards_config.rs`) ; `validate_output` rend `NotConfigured`
    /// (`012`) sur une valeur conforme comme sur chacune des sept valeurs hors contrat —
    /// jamais `021`. Aucun chemin `Pure` n'existe : tout passe par `current()`.
    #[test]
    fn validate_output_sans_configuration_rend_not_configured() {
        let values: Vec<Value> = vec![
            json!({"type": "bar", "config": {"title": "t", "data": [{"label": "ok", "value": 0.93}]}}),
            json!("sortie scalaire"),
            json!({"type": "markdown", "config": {"text": "x"}}),
            json!({"type": "bar", "config": {"data": 3}}),
            json!({"type": "pie", "config": {"data": [{"label": "a", "value": "b"}]}}),
            json!({"type": "inconnu", "config": {}}),
            json!({"type": "bar", "config": {"data": []}, "extra": 1}),
            json!({"type": 5, "config": {}}),
        ];
        for value in values {
            let err = validate_output(value).expect_err("sans pose, toute valeur est refusée");
            assert!(
                matches!(err, DashboardsError::NotConfigured),
                "avant configuration c'est NotConfigured, jamais OutputInvalid : {err}"
            );
            assert_eq!(err.code(), "MRD-DASHBOARDS-012");
        }
    }
}
