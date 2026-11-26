//! Grammaires d'une liaison, clés de run déterministes, variables transmises (`./model.sdd`).
//!
//! Fonctions **pures** (DSD `miryad-core/triggers`, `FR-1`, `FR-3`, `DEC-4`) : validation d'une
//! source, clés de run déterministes portant la garantie « exactement un run par (liaison,
//! événement) », variables de run. Aucun accès à la base, à Restate ni à la configuration ;
//! aucune lecture d'horloge — `now_ms` est un paramètre.

use serde_json::Map;
use serde_json::Value;

use super::error::TriggersError;
use crate::events::Event;
use crate::events::validate_kind_name;

/// Borne inférieure d'un intervalle horaire, en secondes (`./model.sdd`, ASSUMPTION à ajuster
/// à l'usage).
pub const MIN_INTERVAL_SECS: i64 = 10;

/// Borne supérieure d'un intervalle horaire, en secondes — 30 jours (`./model.sdd`).
pub const MAX_INTERVAL_SECS: i64 = 2_592_000;

/// Taille maximale d'un nom de liaison, en octets (`./model.sdd`).
const NAME_MAX_BYTES: usize = 128;

/// Taille maximale d'un préfixe de portée, en octets — la colonne `scope_prefix` de
/// `./migration.sdd`.
const SCOPE_PREFIX_MAX_BYTES: usize = 255;

/// Nombre de millisecondes par seconde, pour le calcul d'un créneau.
const MILLIS_PER_SEC: i64 = 1_000;

/// Valide le nom d'une liaison (`./model.sdd`) : non vide, 128 octets au plus, sans caractère
/// de contrôle.
///
/// # Errors
///
/// Rend [`TriggersError::InvalidName`] (`MRD-TRIGGERS-008`) quand le nom sort de ces bornes.
pub fn validate_name(name: &str) -> Result<(), TriggersError> {
    if name.is_empty() || name.len() > NAME_MAX_BYTES || name.chars().any(char::is_control) {
        return Err(TriggersError::InvalidName);
    }
    Ok(())
}

/// Valide la forme d'une source (`./model.sdd`) : `"schedule"` exige un `interval_secs` dans
/// [`MIN_INTERVAL_SECS`]..=[`MAX_INTERVAL_SECS`] et aucun champ d'événement ; `"event"` exige un
/// `event_kind` valide au sens de `../events/model.sdd`, accepte un `scope_prefix` optionnel
/// (255 octets au plus, sans caractère de contrôle) et aucun `interval_secs`. Le mélange de
/// champs d'une source sur l'autre est vérifié **avant** les bornes d'intervalle (choix
/// d'ordre, voir les `Tasks` de ./model.sdd).
///
/// # Errors
///
/// Rend [`TriggersError::InvalidSource`] (`MRD-TRIGGERS-001`) pour une source inconnue, un
/// mélange de champs, un type d'événement absent ou hors grammaire, ou un préfixe de portée
/// hors bornes ; [`TriggersError::InvalidInterval`] (`MRD-TRIGGERS-002`) pour un intervalle
/// absent ou hors bornes sur une source horaire.
pub fn validate_source(
    source_kind: &str,
    interval_secs: Option<i64>,
    event_kind: Option<&str>,
    scope_prefix: Option<&str>,
) -> Result<(), TriggersError> {
    match source_kind {
        "schedule" => {
            if event_kind.is_some() || scope_prefix.is_some() {
                return Err(TriggersError::InvalidSource);
            }
            match interval_secs {
                Some(interval) if (MIN_INTERVAL_SECS..=MAX_INTERVAL_SECS).contains(&interval) => Ok(()),
                _ => Err(TriggersError::InvalidInterval),
            }
        }
        "event" => {
            if interval_secs.is_some() {
                return Err(TriggersError::InvalidSource);
            }
            let Some(kind) = event_kind else {
                return Err(TriggersError::InvalidSource);
            };
            validate_kind_name(kind).map_err(|_| TriggersError::InvalidSource)?;
            if scope_prefix.is_some_and(|prefix| {
                prefix.len() > SCOPE_PREFIX_MAX_BYTES || prefix.chars().any(char::is_control)
            }) {
                return Err(TriggersError::InvalidSource);
            }
            Ok(())
        }
        _ => Err(TriggersError::InvalidSource),
    }
}

/// Créneau d'horodatage `now_ms / (interval_secs × 1000)` en arithmétique gardée
/// (`./model.sdd`) : une entrée invalide — intervalle nul ou négatif, débordement — rend `0`,
/// jamais une panic.
#[must_use]
pub fn slot_of(now_ms: i64, interval_secs: i64) -> i64 {
    if interval_secs <= 0 {
        return 0;
    }
    interval_secs
        .checked_mul(MILLIS_PER_SEC)
        .and_then(|interval_ms| now_ms.checked_div(interval_ms))
        .unwrap_or(0)
}

/// Rend un entier sans son signe : un négatif porte un `n` à la place du `-`, jamais de `-`
/// dans une clé de run (`./model.sdd`).
fn entier_sans_signe(valeur: i64) -> String {
    if valeur < 0 {
        format!("n{}", valeur.unsigned_abs())
    } else {
        valeur.to_string()
    }
}

/// Clé de run déterministe d'une liaison horaire : `trg-s{binding_id}-{slot}` (`./model.sdd`).
#[must_use]
pub fn schedule_run_key(binding_id: i32, slot: i64) -> String {
    format!(
        "trg-s{}-{}",
        entier_sans_signe(i64::from(binding_id)),
        entier_sans_signe(slot)
    )
}

/// Clé de run déterministe d'une liaison d'événement : `trg-e{binding_id}-{event_id}` — la
/// garantie « exactement un run par (liaison, événement) » (`./model.sdd`, DSD `DEC-4`).
#[must_use]
pub fn event_run_key(binding_id: i32, event_id: i64) -> String {
    format!(
        "trg-e{}-{}",
        entier_sans_signe(i64::from(binding_id)),
        entier_sans_signe(event_id)
    )
}

/// Clé de run déterministe d'une liaison interne : `trg-i-{name}-{slot}` (`./model.sdd`).
#[must_use]
pub fn internal_run_key(name: &str, slot: i64) -> String {
    format!("trg-i-{}-{}", name, entier_sans_signe(slot))
}

/// Les variables statiques en objet JSON, sinon vides (`./model.sdd`) : une valeur qui n'est
/// pas un objet est ignorée, jamais interprétée.
fn statiques_en_objet(static_vars: &Value) -> Map<String, Value> {
    match static_vars {
        Value::Object(map) => map.clone(),
        _ => Map::new(),
    }
}

/// Variables de run d'un tir d'événement (`./model.sdd`) : les statiques puis la clé `event`
/// `{id, kind, scope, payload}` — la charge utile est copiée telle quelle et la clé écrase une
/// homonyme statique.
#[must_use]
pub fn event_vars(static_vars: &Value, event: &Event) -> Map<String, Value> {
    let mut vars = statiques_en_objet(static_vars);
    vars.insert(
        "event".to_string(),
        serde_json::json!({
            "id": event.id,
            "kind": event.kind,
            "scope": event.scope,
            "payload": event.payload,
        }),
    );
    vars
}

/// Variables de run d'un tir horaire (`./model.sdd`) : les statiques puis la clé `schedule`
/// `{binding, slot}`.
#[must_use]
pub fn schedule_vars(static_vars: &Value, binding_id: i32, slot: i64) -> Map<String, Value> {
    let mut vars = statiques_en_objet(static_vars);
    vars.insert(
        "schedule".to_string(),
        serde_json::json!({ "binding": binding_id, "slot": slot }),
    );
    vars
}

#[cfg(test)]
mod tests {
    use super::MAX_INTERVAL_SECS;
    use super::MIN_INTERVAL_SECS;
    use super::event_run_key;
    use super::event_vars;
    use super::internal_run_key;
    use super::schedule_run_key;
    use super::schedule_vars;
    use super::slot_of;
    use super::validate_name;
    use super::validate_source;
    use crate::triggers::error::TriggersError;
    use serde_json::json;

    /// Scenario « une source valide et les sources invalides » : les deux formes valides
    /// passent ; source inconnue `001`, intervalle hors bornes `002`, mélange de champs `001`,
    /// type d'événement invalide `001`.
    #[test]
    fn scenario_une_source_valide_et_les_sources_invalides() {
        assert_eq!(MIN_INTERVAL_SECS, 10, "borne inférieure contractuelle");
        assert_eq!(MAX_INTERVAL_SECS, 2_592_000, "borne supérieure contractuelle");
        assert!(
            validate_source("schedule", Some(60), None, None).is_ok(),
            "une liaison horaire de 60 s est valide"
        );
        assert!(
            validate_source("event", None, Some("feeds.entry.created"), Some("feed/")).is_ok(),
            "une liaison d'événement avec préfixe de portée est valide"
        );
        assert_eq!(
            validate_source("cron", Some(60), None, None),
            Err(TriggersError::InvalidSource),
            "une source inconnue est InvalidSource (001)"
        );
        assert_eq!(
            validate_source("schedule", Some(5), None, None),
            Err(TriggersError::InvalidInterval),
            "un intervalle sous la borne est InvalidInterval (002)"
        );
        assert_eq!(
            validate_source("schedule", None, None, None),
            Err(TriggersError::InvalidInterval),
            "un intervalle absent est InvalidInterval (002)"
        );
        assert_eq!(
            validate_source("schedule", Some(60), Some("a.b"), None),
            Err(TriggersError::InvalidSource),
            "un champ d'événement sur une source horaire est InvalidSource (001)"
        );
        assert_eq!(
            validate_source("event", Some(60), Some("a.b"), None),
            Err(TriggersError::InvalidSource),
            "un intervalle sur une source d'événement est InvalidSource (001)"
        );
        assert_eq!(
            validate_source("event", None, None, None),
            Err(TriggersError::InvalidSource),
            "un type d'événement absent est InvalidSource (001)"
        );
        assert_eq!(
            validate_source("event", None, Some("Bad"), None),
            Err(TriggersError::InvalidSource),
            "un type d'événement hors grammaire events est InvalidSource (001)"
        );
    }

    /// Témoin du `Must`/`Exposes` de `validate_name` (pas un `Scenario` de la spec) : vide,
    /// trop long ou porteur d'un caractère de contrôle rendent `InvalidName` (`008`).
    #[test]
    fn validate_name_rejette_vide_trop_long_et_caracteres_de_controle() {
        assert!(validate_name("rapport-hebdo").is_ok(), "un nom simple est valide");
        assert_eq!(
            validate_name(""),
            Err(TriggersError::InvalidName),
            "un nom vide est InvalidName (008)"
        );
        assert_eq!(
            validate_name(&"a".repeat(129)),
            Err(TriggersError::InvalidName),
            "un nom de 129 octets est InvalidName (008)"
        );
        assert_eq!(
            validate_name("ma\nlison"),
            Err(TriggersError::InvalidName),
            "un caractère de contrôle est InvalidName (008)"
        );
    }

    /// Scenario « les clés de run sont déterministes et valides » : deux appels rendent la même
    /// chaîne, toutes respectent `[A-Za-z0-9_-]` sur 128 octets au plus, et un identifiant ou un
    /// slot négatif rend un `n` — jamais de `--`.
    #[test]
    fn scenario_les_cles_de_run_sont_deterministes_et_valides() {
        for cle in [
            schedule_run_key(7, 12_345),
            schedule_run_key(7, 12_345),
            event_run_key(7, 42),
            event_run_key(7, 42),
            internal_run_key("feeds-poll", 9),
            internal_run_key("feeds-poll", 9),
            schedule_run_key(-7, -12_345),
            event_run_key(-7, -42),
            internal_run_key("reconciliation-embedding", -1),
        ] {
            assert!(
                !cle.is_empty()
                    && cle.len() <= 128
                    && cle
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-'),
                "la clé doit respecter [A-Za-z0-9_-] sur 128 octets au plus : {cle}"
            );
            assert!(
                !cle.contains("--"),
                "un négatif est rendu par un `n`, jamais une double tiret : {cle}"
            );
        }
        assert_eq!(
            schedule_run_key(7, 12_345),
            schedule_run_key(7, 12_345),
            "mêmes entrées, même clé (déterminisme)"
        );
        assert_eq!(schedule_run_key(7, 12_345), "trg-s7-12345", "forme contractuelle");
        assert_eq!(event_run_key(7, 42), "trg-e7-42", "forme contractuelle");
        assert_eq!(
            internal_run_key("feeds-poll", 9),
            "trg-i-feeds-poll-9",
            "forme contractuelle"
        );
        assert_eq!(
            schedule_run_key(-7, -12_345),
            "trg-sn7-n12345",
            "un identifiant et un slot négatifs portent un `n`"
        );
    }

    /// Scenario « `slot_of` tombe sur le même créneau dans l'intervalle » : `60_000` et
    /// `119_999` partagent un slot, `120_000` ouvre le suivant ; une entrée invalide rend `0`.
    #[test]
    fn scenario_slot_of_tombe_sur_le_meme_creneau_dans_l_intervalle() {
        let premier = slot_of(60_000, 60);
        assert_eq!(premier, slot_of(119_999, 60), "même intervalle, même créneau");
        assert_eq!(
            slot_of(120_000, 60),
            premier + 1,
            "120 000 ouvre le créneau suivant"
        );
        assert_eq!(premier, 1, "le calcul est now_ms / (interval_secs * 1000)");
        assert_eq!(
            slot_of(60_000, 0),
            0,
            "un intervalle nul est une entrée invalide : 0"
        );
        assert_eq!(
            slot_of(60_000, -60),
            0,
            "un intervalle négatif est une entrée invalide : 0"
        );
        assert_eq!(
            slot_of(i64::MAX, 9_000_000_000_000_000_000),
            0,
            "un débordement interne est une entrée invalide : 0, jamais une panic"
        );
    }

    /// Scenario « les variables d'événement portent l'événement sous la clé event » : les
    /// variables statiques sont reprises et la clé `event` écrase l'homonyme statique.
    #[test]
    fn scenario_les_variables_d_evenement_portent_l_evenement_sous_la_cle_event() {
        let statiques = json!({"x": 1, "event": "perdu"});
        let event = evenement(3, "feeds.entry.created", "feed/1", json!({"title": "n"}));
        let vars = event_vars(&statiques, &event);
        assert_eq!(vars.get("x"), Some(&json!(1)), "les statiques sont reprises");
        assert_eq!(
            vars.get("event"),
            Some(&json!({
                "id": 3,
                "kind": "feeds.entry.created",
                "scope": "feed/1",
                "payload": {"title": "n"}
            })),
            "la clé event porte l'objet de l'événement et écrase la valeur statique"
        );
    }

    /// Scenario « les variables horaires portent le créneau » : statiques puis
    /// `schedule = {binding, slot}`.
    #[test]
    fn scenario_les_variables_horaires_portent_le_creneau() {
        let statiques = json!({"x": 1});
        let vars = schedule_vars(&statiques, 7, 12);
        assert_eq!(vars.get("x"), Some(&json!(1)), "les statiques sont reprises");
        assert_eq!(
            vars.get("schedule"),
            Some(&json!({"binding": 7, "slot": 12})),
            "la clé schedule porte la liaison et le créneau"
        );
    }

    /// Scenario « des variables statiques qui ne sont pas un objet sont ignorées » : seul
    /// `event` est présent.
    #[test]
    fn scenario_des_variables_statiques_non_objet_sont_ignorees() {
        let statiques = json!([1, 2]);
        let event = evenement(9, "a.b", "s", json!({}));
        let vars = event_vars(&statiques, &event);
        assert_eq!(vars.len(), 1, "seule la clé event survit");
        assert!(vars.contains_key("event"), "la clé event est présente");
    }

    /// Événement de test — `created_at` est posé à l'instant zéro, aucune variable de temps
    /// n'entre dans les assertions.
    fn evenement(id: i64, kind: &str, scope: &str, payload: serde_json::Value) -> crate::events::Event {
        crate::events::Event {
            id,
            kind: kind.to_string(),
            scope: scope.to_string(),
            payload,
            created_at: chrono::DateTime::from_timestamp(0, 0).unwrap_or_default(),
            dedup_key: None,
        }
    }
}
