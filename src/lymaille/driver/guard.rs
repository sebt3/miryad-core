//! Garde des tours lancés par un watcher (`./guard.sdd`) : décision pure, sans horloge ni E/S.

use ::lymaille::Timestamp;

use super::limits::DelegationLimits;

/// Fenêtre (en millisecondes) pendant laquelle un démarrage compte pour le plafond horaire :
/// seuls les démarrages de moins de 3 600 s sont comptés (`./guard.sdd`, `DEC-5` (b)).
const HOUR_MS: u64 = 3_600_000;

/// Un tour automatique fusionné : les textes fixes des demandes fusionnées, joints par un saut
/// de ligne dans l'ordre d'arrivée, et les identifiants des watchers demandeurs, dans le même
/// ordre, sans doublon.
// ./guard.sdd : rendu par l'avance du pilote (`tick`), dont le consommateur est la boucle
// d'avance de ./../interactive/manager.sdd (run H-a) ; sous `lymaille` seule, aucun appelant de
// production.
#[allow(dead_code)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AutoTurn {
    /// Les textes fixes des demandes fusionnées, joints par un saut de ligne, dans l'ordre d'arrivée.
    pub(crate) text: String,
    /// Les identifiants des watchers demandeurs, dans le même ordre, sans doublon.
    pub(crate) watchers: Vec<String>,
}

/// La décision de la garde pour une avance : le tour à démarrer maintenant, s'il y en a un, et
/// les watchers à retirer parce que le plafond horaire est atteint. Les deux ne sont jamais
/// renseignés en même temps.
// ./guard.sdd : rendu par la garde pendant l'avance du pilote (`tick`), dont le consommateur
// est la boucle d'avance de ./../interactive/manager.sdd (run H-a).
#[allow(dead_code)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct GuardOutcome {
    /// Le tour automatique à démarrer maintenant, s'il y en a un.
    pub(crate) start: Option<AutoTurn>,
    /// Les identifiants de watchers à retirer parce que le plafond horaire est atteint.
    pub(crate) disarm: Vec<String>,
}

/// La garde des tours lancés par un watcher d'une session : fonction pure de l'état de la garde
/// et de l'instant donné — aucune horloge, aucune E/S, aucune tâche.
// ./guard.sdd : tenue par le pilote, exercée seulement par son avance (`tick`), dont le
// consommateur est la boucle d'avance de ./../interactive/manager.sdd (run H-a) ; construite
// par le pilote, que l'assemblage interactive construit sous `workflow`.
#[allow(dead_code)]
#[derive(Debug)]
pub(crate) struct AutoTurnGuard {
    limits: DelegationLimits,
    pending: Vec<(String, String)>,
    starts: Vec<Timestamp>,
}

#[allow(dead_code)] // ./guard.sdd : `new` consommé par la construction du pilote (que l'assemblage interactif construit sous `workflow`) ; `offer` par son avance (`tick`), dont le consommateur est la boucle d'avance de ./../interactive/manager.sdd (run H-a) ; sous `lymaille` seule, aucun appelant de production.
impl AutoTurnGuard {
    /// Construit une garde neuve aux bornes `limits`.
    #[must_use]
    pub(crate) fn new(limits: DelegationLimits) -> Self {
        Self {
            limits,
            pending: Vec::new(),
            starts: Vec::new(),
        }
    }

    /// Offre les demandes `launches` (identifiant du watcher, texte fixe) à la garde, à l'instant
    /// `now`, sachant si un tour de la session est actif. Appelée à chaque avance, même sans
    /// nouvelle demande : c'est ainsi qu'une attente différée finit par démarrer.
    pub(crate) fn offer(
        &mut self,
        launches: &[(String, String)],
        now: Timestamp,
        turn_active: bool,
    ) -> GuardOutcome {
        // Les demandes sont d'abord ajoutées à l'attente : un watcher déjà en attente garde sa
        // première demande (pas de doublon), l'ordre d'arrivée est conservé.
        for (id, text) in launches {
            let already_waiting = self.pending.iter().any(|(waiting_id, _)| waiting_id == id);
            if !already_waiting {
                self.pending.push((id.clone(), text.clone()));
            }
        }
        // Attente vide : rien à décider. Tour actif : rien ne démarre, l'attente reste.
        if self.pending.is_empty() || turn_active {
            return GuardOutcome {
                start: None,
                disarm: Vec::new(),
            };
        }
        // Plafond horaire : seuls les démarrages de moins de 3 600 s sont comptés ; s'ils sont
        // déjà au plafond, toute l'attente est désarmée au lieu d'être retentée.
        let now_ms = now.as_millis();
        let recent = self
            .starts
            .iter()
            .filter(|start| now_ms.saturating_sub(start.as_millis()) < HOUR_MS)
            .count();
        let ceiling = u64::from(self.limits.auto_turns_per_hour);
        if u64::try_from(recent).is_ok_and(|count| count >= ceiling) {
            let disarm = self.pending.iter().map(|(id, _)| id.clone()).collect();
            self.pending.clear();
            return GuardOutcome { start: None, disarm };
        }
        // Intervalle minimal : le dernier démarrage date de moins de `auto_turn_min_interval` →
        // rien ne démarre, l'attente reste. Un `now` antérieur au dernier démarrage (horloge qui
        // recule) est traité comme égal : l'intervalle n'est pas franchi.
        let interval_crossed = match self.starts.iter().max() {
            None => true,
            Some(last) => {
                u128::from(now_ms).saturating_sub(u128::from(last.as_millis()))
                    >= self.limits.auto_turn_min_interval.as_millis()
            }
        };
        if !interval_crossed {
            return GuardOutcome {
                start: None,
                disarm: Vec::new(),
            };
        }
        // L'attente fusionne en un seul tour, le démarrage est enregistré à `now`, l'attente est
        // vidée.
        let text = self
            .pending
            .iter()
            .map(|(_, text)| text.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        let watchers = self.pending.iter().map(|(id, _)| id.clone()).collect();
        self.starts.push(now);
        self.pending.clear();
        GuardOutcome {
            start: Some(AutoTurn { text, watchers }),
            disarm: Vec::new(),
        }
    }

    /// Le nombre de watchers dont la demande attend.
    #[must_use]
    pub(crate) fn pending(&self) -> usize {
        self.pending.len()
    }
}

#[cfg(test)]
mod tests {
    use ::lymaille::Timestamp;

    use super::{AutoTurn, AutoTurnGuard, DelegationLimits};

    /// Instant de référence des scénarios (millisecondes depuis l'époque).
    const T0: u64 = 1_000_000;
    /// L'intervalle minimal des défauts : 10 s.
    const MIN_INTERVAL_MS: u64 = 10_000;

    fn guard() -> AutoTurnGuard {
        AutoTurnGuard::new(DelegationLimits::default())
    }

    fn at(millis: u64) -> Timestamp {
        Timestamp::from_millis(millis)
    }

    fn request(id: &str, text: &str) -> (String, String) {
        (id.to_owned(), text.to_owned())
    }

    // Scenario: une demande isolée démarre un tour
    #[test]
    fn an_isolated_request_starts_a_turn() {
        let mut guard = guard();
        let outcome = guard.offer(&[request("w1", "relance")], at(T0), false);
        assert_eq!(
            outcome.start,
            Some(AutoTurn {
                text: "relance".to_owned(),
                watchers: vec!["w1".to_owned()],
            }),
            "une demande isolée démarre un tour immédiatement"
        );
        assert!(
            outcome.disarm.is_empty(),
            "une demande isolée ne désarme personne"
        );
        assert_eq!(guard.pending(), 0, "l'attente est vidée après le démarrage");
    }

    // Scenario: un tour actif diffère sans rien perdre
    #[test]
    fn an_active_turn_defers_without_losing_anything() {
        let mut guard = guard();
        let outcome = guard.offer(&[request("w1", "relance")], at(T0), true);
        assert!(
            outcome.start.is_none(),
            "un tour actif n'est ni interrompu ni doublé"
        );
        assert_eq!(guard.pending(), 1, "la demande attend sans être perdue");

        let outcome = guard.offer(&[], at(T0 + MIN_INTERVAL_MS), false);
        assert_eq!(
            outcome.start,
            Some(AutoTurn {
                text: "relance".to_owned(),
                watchers: vec!["w1".to_owned()],
            }),
            "la demande différée démarre à l'avance suivante, même sans nouvelle demande"
        );
        assert_eq!(guard.pending(), 0, "l'attente est vidée après le démarrage");
    }

    // Scenario: les demandes en attente fusionnent en un seul tour
    #[test]
    fn pending_requests_merge_into_a_single_turn() {
        let mut guard = guard();
        guard.offer(&[request("w1", "a")], at(T0), true);
        guard.offer(&[request("w2", "b")], at(T0 + 1_000), true);
        let outcome = guard.offer(&[request("w1", "autre texte")], at(T0 + 2_000), false);
        assert_eq!(
            outcome.start,
            Some(AutoTurn {
                text: "a\nb".to_owned(),
                watchers: vec!["w1".to_owned(), "w2".to_owned()],
            }),
            "un watcher déjà en attente garde sa première demande, l'ordre d'arrivée est conservé"
        );
    }

    // Scenario: l'intervalle minimal sépare deux tours
    #[test]
    fn the_min_interval_separates_two_turns() {
        let mut guard = guard();
        guard.offer(&[request("w1", "premier")], at(T0), false);

        let outcome = guard.offer(&[request("w2", "second")], at(T0 + 4_000), false);
        assert!(
            outcome.start.is_none(),
            "4 s après le démarrage, l'intervalle minimal de 10 s n'est pas franchi"
        );
        assert_eq!(guard.pending(), 1, "la demande attend");

        let outcome = guard.offer(&[], at(T0 + MIN_INTERVAL_MS), false);
        assert!(
            outcome.start.is_some(),
            "à t0 + 10 s l'intervalle est franchi, le tour démarre"
        );
        assert_eq!(guard.pending(), 0, "l'attente est vidée après le démarrage");
    }

    // Scenario: le plafond horaire désarme au lieu de retenter
    #[test]
    fn the_hourly_cap_disarms_instead_of_retrying() {
        let mut guard = guard();
        for index in 0..60 {
            let outcome = guard.offer(
                &[request(&format!("w{index}"), &format!("tour {index}"))],
                at(T0 + index * MIN_INTERVAL_MS),
                false,
            );
            assert!(
                outcome.start.is_some(),
                "le démarrage {index} de la mise en situation doit démarrer"
            );
        }
        let outcome = guard.offer(&[request("w9", "relance")], at(T0 + 600_000), false);
        assert!(outcome.start.is_none(), "le plafond atteint ne démarre rien");
        assert_eq!(
            outcome.disarm,
            vec!["w9".to_owned()],
            "le watcher demandeur est désarmé au lieu d'être retenté"
        );
        assert_eq!(guard.pending(), 0, "l'attente est vidée après le désarmement");
    }

    // Scenario: les démarrages de plus d'une heure ne comptent plus
    #[test]
    fn starts_older_than_an_hour_no_longer_count() {
        let mut guard = guard();
        for index in 0..60 {
            let outcome = guard.offer(
                &[request(&format!("w{index}"), &format!("tour {index}"))],
                at(T0 + index * MIN_INTERVAL_MS),
                false,
            );
            assert!(
                outcome.start.is_some(),
                "le démarrage {index} de la mise en situation doit démarrer"
            );
        }
        // Les soixante démarrages (dernier à T0 + 590 s) sont tous vieux de plus de 3 600 s à
        // T0 + 4 191 s : la fenêtre horaire est vide.
        let outcome = guard.offer(&[request("w60", "relance")], at(T0 + 4_191_000), false);
        assert!(
            outcome.start.is_some(),
            "les soixante démarrages hors fenêtre ne comptent plus, un tour démarre"
        );
        assert!(outcome.disarm.is_empty(), "personne n'est désarmé");
    }

    // Scenario: une horloge qui recule ne franchit pas l'intervalle
    #[test]
    fn a_clock_that_goes_backward_does_not_cross_the_interval() {
        let mut guard = guard();
        guard.offer(&[request("w1", "premier")], at(T0), false);
        let outcome = guard.offer(&[request("w2", "second")], at(T0 - 1_000), false);
        assert!(
            outcome.start.is_none(),
            "un instant antérieur au dernier démarrage est traité comme égal : l'intervalle n'est pas franchi"
        );
        assert_eq!(guard.pending(), 1, "l'attente reste");
    }
}
