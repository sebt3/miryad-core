//! Bornes de la délégation dans les sessions interactives (`./limits.sdd`) : les valeurs que
//! l'hôte règle pour le pilotage de la délégation (DSD `miryad-core/delegation-sessions`,
//! `DEC-2`, `DEC-5`, `OI-1`, `OI-2`). Aucune lecture d'environnement : l'hôte construit la
//! valeur ; désactiver la délégation, c'est ne pas la monter, pas la rendre infinie.

use std::time::Duration;

use crate::lymaille::error::LymailleError;

/// Les bornes de la délégation : intervalle minimal et plafond horaire des tours lancés par un
/// watcher, plafond de sessions épinglées et durée d'un épinglage, cadence de l'avance périodique.
#[allow(dead_code)] // ./limits.sdd : consommateur ./delegation.sdd (pilote) ; l'allow disparaît avec lui.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DelegationLimits {
    /// Intervalle minimal entre deux tours automatiques d'une session (`DEC-5` (b)).
    pub auto_turn_min_interval: Duration,
    /// Plafond horaire de tours automatiques par session ; une fois atteint, les watchers
    /// demandeurs sont désarmés au lieu d'être retentés (`DEC-5` (b), (d)).
    pub auto_turns_per_hour: u32,
    /// Plafond de sessions épinglées par processus (`DEC-2`).
    pub max_pinned_sessions: usize,
    /// Durée maximale d'un épinglage (`DEC-2`).
    pub max_pin_duration: Duration,
    /// Cadence de l'avance périodique qui tire minuteurs et pompe MCP.
    pub tick_interval: Duration,
}

#[allow(dead_code)] // ./limits.sdd : consommateur ./delegation.sdd (pilote) ; l'allow disparaît avec lui.
impl Default for DelegationLimits {
    fn default() -> Self {
        Self {
            auto_turn_min_interval: Duration::from_secs(10),
            auto_turns_per_hour: 60,
            max_pinned_sessions: 20,
            // 4 h (OI-2) : la durée d'un épinglage est bornée.
            max_pin_duration: Duration::from_secs(14_400),
            tick_interval: Duration::from_secs(5),
        }
    }
}

#[allow(dead_code)] // ./limits.sdd : consommateur ./delegation.sdd (pilote) ; l'allow disparaît avec lui.
impl DelegationLimits {
    /// Valide les bornes : chaque borne strictement positive et `tick_interval` qui ne dépasse
    /// pas `auto_turn_min_interval`. Les bornes sont examinées dans l'ordre de la déclaration
    /// des champs ; la première fautive est rendue.
    ///
    /// # Errors
    ///
    /// [`LymailleError::InvalidDefinition`] (`MRD-LYMAILLE-004`) à message fixe nommant la
    /// borne fautive.
    pub fn validate(&self) -> Result<(), LymailleError> {
        if self.auto_turn_min_interval.is_zero() {
            return Err(LymailleError::InvalidDefinition(
                "delegation limit invalid: auto_turn_min_interval".to_owned(),
            ));
        }
        if self.auto_turns_per_hour == 0 {
            return Err(LymailleError::InvalidDefinition(
                "delegation limit invalid: auto_turns_per_hour".to_owned(),
            ));
        }
        if self.max_pinned_sessions == 0 {
            return Err(LymailleError::InvalidDefinition(
                "delegation limit invalid: max_pinned_sessions".to_owned(),
            ));
        }
        if self.max_pin_duration.is_zero() {
            return Err(LymailleError::InvalidDefinition(
                "delegation limit invalid: max_pin_duration".to_owned(),
            ));
        }
        if self.tick_interval.is_zero() || self.tick_interval > self.auto_turn_min_interval {
            return Err(LymailleError::InvalidDefinition(
                "delegation limit invalid: tick_interval".to_owned(),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::lymaille::error::LymailleError;

    use super::DelegationLimits;

    // Scenario: les défauts sont ceux de l'arbitrage du 2026-12-06
    #[test]
    fn defaults_are_the_2026_12_06_arbitration() {
        let limits = DelegationLimits::default();
        assert_eq!(
            limits.auto_turn_min_interval,
            Duration::from_secs(10),
            "l'intervalle minimal est de 10 s (OI-1)"
        );
        assert_eq!(
            limits.auto_turns_per_hour, 60,
            "le plafond horaire est de 60 tours (OI-1)"
        );
        assert_eq!(
            limits.max_pinned_sessions, 20,
            "le plafond de sessions épinglées est de 20 (OI-2)"
        );
        assert_eq!(
            limits.max_pin_duration,
            Duration::from_secs(14_400),
            "la durée d'un épinglage est bornée à 4 h (OI-2)"
        );
        assert_eq!(
            limits.tick_interval,
            Duration::from_secs(5),
            "la cadence de l'avance périodique est de 5 s"
        );
        limits.validate().expect("les défauts arbitrés doivent valider");
    }

    // Scenario: une borne nulle est refusée en nommant le champ
    #[test]
    fn a_zero_bound_is_refused_naming_the_field() {
        let limits = DelegationLimits {
            auto_turns_per_hour: 0,
            ..DelegationLimits::default()
        };
        let error = limits
            .validate()
            .expect_err("un plafond horaire nul doit être refusé");
        assert!(
            matches!(error, LymailleError::InvalidDefinition(_)),
            "le refus est une définition invalide, obtenu `{error}`"
        );
        let message = error.to_string();
        assert!(
            message.starts_with("MRD-LYMAILLE-004"),
            "le refus porte le code MRD-LYMAILLE-004 : {message}"
        );
        assert!(
            message.contains("delegation limit invalid: auto_turns_per_hour"),
            "le refus nomme la borne fautive à message fixe : {message}"
        );
    }

    // Scenario: la première borne fautive est rendue
    #[test]
    fn the_first_faulty_bound_is_returned() {
        let limits = DelegationLimits {
            auto_turn_min_interval: Duration::ZERO,
            max_pinned_sessions: 0,
            ..DelegationLimits::default()
        };
        let error = limits
            .validate()
            .expect_err("deux bornes nulles doivent être refusées");
        let message = error.to_string();
        assert!(
            message.contains("auto_turn_min_interval"),
            "la première borne fautive (ordre de la déclaration) est nommée : {message}"
        );
        assert!(
            !message.contains("max_pinned_sessions"),
            "seule la première borne fautive est nommée : {message}"
        );
    }

    // Scenario: une cadence nulle est refusée (ajouté à la validation du run A : « chaque borne
    // strictement positive », `Returns` et `Raises` de ./limits.sdd)
    #[test]
    fn a_zero_tick_interval_is_refused() {
        let limits = DelegationLimits {
            tick_interval: Duration::ZERO,
            ..DelegationLimits::default()
        };
        let error = limits
            .validate()
            .expect_err("une cadence nulle doit être refusée");
        assert!(
            matches!(error, LymailleError::InvalidDefinition(_)),
            "le refus est une définition invalide, obtenu `{error}`"
        );
        assert!(
            error
                .to_string()
                .contains("delegation limit invalid: tick_interval"),
            "le refus nomme `tick_interval` : {error}"
        );
    }

    // Scenario: une avance plus lente que l'intervalle minimal est refusée
    #[test]
    fn a_slower_tick_than_the_min_interval_is_refused() {
        let limits = DelegationLimits {
            tick_interval: Duration::from_secs(30),
            ..DelegationLimits::default()
        };
        let error = limits
            .validate()
            .expect_err("une avance plus lente que l'intervalle minimal doit être refusée");
        assert!(
            matches!(error, LymailleError::InvalidDefinition(_)),
            "le refus est une définition invalide, obtenu `{error}`"
        );
        let message = error.to_string();
        assert!(
            message.contains("delegation limit invalid: tick_interval"),
            "le refus nomme `tick_interval` à message fixe : {message}"
        );
    }
}
