//! L'événement à émettre et les grammaires des noms (`./model.sdd`).
//!
//! Types **purement datés** de l'émission (DSD `miryad-core/events`, `FR-1`, `FR-4`) :
//! [`NewEvent`] (ce qu'un émetteur fournit) et les validations de la grammaire d'un nom de
//! type et d'une portée. L'événement stocké est `entity::Model` (`./entity.sdd`), ré-exporté
//! sous le nom `Event` : ce fichier ne le redéclare pas. Aucun accès à la base, aucune
//! dépendance à `sea_orm` : les bornes sont des paramètres.

use serde_json::Value;

use super::error::EventsError;

/// Taille maximale d'un nom de type d'événement, en octets (`./model.sdd`).
const KIND_NAME_MAX_BYTES: usize = 128;

/// Taille maximale d'une portée, en octets (`./model.sdd`).
const SCOPE_MAX_BYTES: usize = 255;

/// Ce qu'un émetteur fournit : un type déclaré, la clé de la chose concernée, une charge
/// utile en forme d'objet JSON (`./model.sdd`, DSD `FR-1`).
#[derive(Clone, Debug, PartialEq)]
pub struct NewEvent {
    /// Le type de l'événement, nom qualifié déclaré par son émetteur (`./config.sdd`), par
    /// exemple `feeds.entry.created`.
    pub kind: String,
    /// La clé de la chose concernée, par exemple `feeds/42`.
    pub scope: String,
    /// La charge utile : un objet JSON de références et de résumés minimaux (DSD `FR-4`).
    pub payload: Value,
}

/// Vérifie la grammaire d'un nom de type d'événement (`./model.sdd`) : 2 à 4 segments
/// séparés par `.`, chacun `[a-z0-9_]+`, 128 octets au plus.
///
/// # Errors
///
/// Rend [`EventsError::InvalidKindName`] (`MRD-EVENTS-002`) quand le nom sort de la grammaire.
pub fn validate_kind_name(name: &str) -> Result<(), EventsError> {
    if name.len() > KIND_NAME_MAX_BYTES {
        return Err(EventsError::InvalidKindName);
    }
    let mut segments = 0usize;
    for segment in name.split('.') {
        if segment.is_empty()
            || !segment
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        {
            return Err(EventsError::InvalidKindName);
        }
        segments = segments.saturating_add(1);
    }
    if (2..=4).contains(&segments) {
        Ok(())
    } else {
        Err(EventsError::InvalidKindName)
    }
}

/// Vérifie une portée d'événement (`./model.sdd`) : non vide, 255 octets au plus, sans
/// caractère de contrôle.
///
/// # Errors
///
/// Rend [`EventsError::InvalidScope`] (`MRD-EVENTS-004`) quand la portée sort de ces bornes.
pub fn validate_scope(scope: &str) -> Result<(), EventsError> {
    if scope.is_empty() || scope.len() > SCOPE_MAX_BYTES || scope.chars().any(char::is_control) {
        return Err(EventsError::InvalidScope);
    }
    Ok(())
}

/// Vérifie une charge utile d'événement (`./model.sdd`) : un objet JSON dont la forme
/// sérialisée dépasse `max_bytes` octets au plus.
///
/// # Errors
///
/// Rend [`EventsError::PayloadInvalid`] (`MRD-EVENTS-003`) si la valeur n'est pas un objet
/// JSON ou si sa forme sérialisée dépasse `max_bytes`.
pub fn validate_payload(payload: &Value, max_bytes: usize) -> Result<(), EventsError> {
    if !payload.is_object() {
        return Err(EventsError::PayloadInvalid);
    }
    let size = match serde_json::to_vec(payload) {
        Ok(serialized) => serialized.len(),
        Err(_) => return Err(EventsError::PayloadInvalid),
    };
    if size > max_bytes {
        return Err(EventsError::PayloadInvalid);
    }
    Ok(())
}

/// La **seule** règle de filtre de portée de la crate (`./model.sdd`, arbitré 2026-11-27,
/// DSD `triggers#DEC-8`) : vrai si `filter` est vide, égal à `scope`, ou si `scope` commence
/// par `filter` suivi de `/` — comparaison littérale, sans normalisation : `feeds/` ne couvre
/// pas `feeds/1`.
// Case S1 (2026-11-27, ./model.sdd) : sans appelant sous `triggers` (../triggers/consumer.rs)
// ni sous `notifications` (../notifications/mute.rs, case N5 du 2026-11-28), cette fonction
// n'a pas d'usage en production sous les autres graphes.
#[cfg_attr(not(any(feature = "triggers", feature = "notifications")), allow(dead_code))]
pub(crate) fn scope_covers(filter: &str, scope: &str) -> bool {
    filter.is_empty()
        || filter == scope
        || scope
            .strip_prefix(filter)
            .is_some_and(|reste| reste.starts_with('/'))
}

#[cfg(test)]
mod tests {
    use super::NewEvent;
    use super::scope_covers;
    use super::validate_kind_name;
    use super::validate_payload;
    use super::validate_scope;
    use crate::events::error::EventsError;
    use serde_json::json;

    /// Témoin de la forme de `NewEvent` (`Exposes`) : trois champs `pub`, `Clone` et
    /// `PartialEq` — pas un `Scenario`, la structure n'a aucun comportement.
    #[test]
    fn new_event_porte_kind_scope_payload() {
        let event = NewEvent {
            kind: "feeds.entry.created".to_string(),
            scope: "feeds/42".to_string(),
            payload: json!({"id": 42}),
        };
        assert_eq!(event, event.clone());
        assert_eq!(event.kind, "feeds.entry.created");
        assert_eq!(event.scope, "feeds/42");
        assert_eq!(event.payload, json!({"id": 42}));
    }

    /// Scenario « les noms de type valides et invalides » : `feeds.entry.created`,
    /// `workflow.run.finished`, `a.b` passent ; `feeds`, `Feeds.entry`, `a..b`, `a.b.c.d.e`,
    /// un nom de 129 octets et `feeds.entry-created` rendent `InvalidKindName`.
    #[test]
    fn scenario_les_noms_de_type_valides_et_invalides() {
        for ok in ["feeds.entry.created", "workflow.run.finished", "a.b"] {
            assert!(validate_kind_name(ok).is_ok(), "{ok} doit passer");
        }
        let long = format!("{}.{}", "a".repeat(64), "a".repeat(64));
        assert_eq!(long.len(), 129, "un nom de 129 octets, aux segments valides");
        for ko in [
            "feeds",
            "Feeds.entry",
            "a..b",
            "a.b.c.d.e",
            long.as_str(),
            "feeds.entry-created",
        ] {
            assert_eq!(
                validate_kind_name(ko),
                Err(EventsError::InvalidKindName),
                "{ko} doit rendre InvalidKindName"
            );
        }
    }

    /// Scenario « la portée est bornée » : vide, 256 octets, avec un saut de ligne rendent
    /// `InvalidScope` ; `feed/42` passe.
    #[test]
    fn scenario_la_portee_est_bornee() {
        assert_eq!(validate_scope(""), Err(EventsError::InvalidScope));
        let long = "a".repeat(256);
        assert_eq!(validate_scope(&long), Err(EventsError::InvalidScope));
        assert_eq!(
            validate_scope("feed\n42"),
            Err(EventsError::InvalidScope),
            "un saut de ligne est un caractère de contrôle"
        );
        assert!(validate_scope("feed/42").is_ok(), "feed/42 doit passer");
    }

    /// Scenario « la charge utile est un objet borné » : avec `max_bytes = 1024`, seul `{}`
    /// passe ; `[1]`, `"x"`, `null` et un objet de plus de 1024 octets sérialisés rendent
    /// `PayloadInvalid`.
    #[test]
    fn scenario_la_charge_utile_est_un_objet_borne() {
        let big = json!({"k": "a".repeat(1_100)});
        let big_size = serde_json::to_vec(&big).map_or(usize::MAX, |v| v.len());
        assert!(big_size > 1024, "un objet de plus de 1024 octets sérialisé");
        assert!(validate_payload(&json!({}), 1024).is_ok(), "{{}} doit passer");
        for ko in [json!([1]), json!("x"), json!(null), big] {
            assert_eq!(
                validate_payload(&ko, 1024),
                Err(EventsError::PayloadInvalid),
                "{ko} doit rendre PayloadInvalid"
            );
        }
    }

    /// Scenario « un filtre de portée compare par segments » (case S1, arbitré 2026-11-27) :
    /// le filtre `feeds/1` couvre `feeds/1` et `feeds/1/entry/9` (égal ou segment aligné), pas
    /// `feeds/12` (nom voisin) ni `feeds` (plus court) ; un filtre vide couvre tout ; `feeds/`
    /// ne couvre rien de ces quatre portées — comparaison littérale, sans normalisation.
    #[test]
    fn scenario_un_filtre_de_portee_compare_par_segments() {
        for (scope, attendu) in [
            ("feeds/1", true),
            ("feeds/1/entry/9", true),
            ("feeds/12", false),
            ("feeds", false),
        ] {
            assert_eq!(
                scope_covers("feeds/1", scope),
                attendu,
                "le filtre feeds/1 sur {scope}"
            );
        }
        for scope in ["feeds/1", "feeds/1/entry/9", "feeds/12", "feeds"] {
            assert!(scope_covers("", scope), "un filtre vide couvre {scope}");
        }
        for scope in ["feeds/1", "feeds/1/entry/9", "feeds/12", "feeds"] {
            assert!(!scope_covers("feeds/", scope), "feeds/ ne couvre pas {scope}");
        }
    }
}
