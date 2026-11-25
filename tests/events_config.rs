//! Crate d'intégration rattachée à `src/events/config.sdd` : le `Scenario` « une configuration
//! se pose une fois (processus dédié) » pose la cellule `OnceLock` de `./src/events/config.rs`
//! et ne peut donc s'exercer que dans un processus de test dédié (mécanisme de
//! `tests/workflow_policy.rs`, `Tasks` de la spec). Ce binaire est ce processus : un seul
//! `#[test]`, seul poseur de la cellule de ce processus. `current()` étant `pub(crate)`, la
//! preuve de la pose se limite ici aux accès publics : premier `configure` `Ok`, second
//! `AlreadyConfigured` sans effet — le « avant tout appel, `current()` rendait `NotConfigured` »
//! du même `Scenario` est verrouillé inline dans `./src/events/config.rs`, où aucune pose n'a
//! lieu (les `configure` de ces tests-là sont tous fautifs et ne posent rien).
//!
//! Protocole des scénarios à pose de cellule (consigné, comme dans `tests/dashboards_config.rs`) :
//! les `Scenario` de `./dispatch.sdd` et de `./emit.sdd` qui exigeront la cellule posée
//! s'ajouteront ici en **fonctions nommées d'après leur Scenario**, appelées en séquence depuis
//! l'unique `#[test]`, après le contrôle `AlreadyConfigured` — pas de second `#[test]`, pas de
//! `#[serial]`.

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
#![cfg(feature = "events")]

use std::sync::Arc;

use async_trait::async_trait;
use miryad_core::events::config::EventKinds;
use miryad_core::events::config::EventLimits;
use miryad_core::events::config::EventsConfig;
use miryad_core::events::config::configure;
use miryad_core::events::dispatch::EventConsumer;
use miryad_core::events::entity::Model;
use miryad_core::events::error::EventsError;
use sea_orm::DatabaseConnection;

/// Consommateur factice portant un nom statique donné : seul `name()` compte pour la
/// configuration ; `handle` n'est jamais appelé par les scénarios de cette spec.
struct ConsommateurNomme {
    nom: &'static str,
}

#[async_trait]
impl EventConsumer for ConsommateurNomme {
    fn name(&self) -> &'static str {
        self.nom
    }

    async fn handle(&self, _db: &DatabaseConnection, _event: &Model) -> Result<(), String> {
        Ok(())
    }
}

/// Une configuration complète du journal : un type d'événement enregistré, un consommateur
/// au nom donné, les bornes données.
fn config_avec(nom_consommateur: &'static str, limits: EventLimits) -> EventsConfig {
    let mut kinds = EventKinds::default();
    kinds
        .register("feeds.entry.created", "Une entrée de flux a été créée.")
        .expect("le type de test est dans la grammaire de ./model.sdd");
    EventsConfig::new(kinds)
        .with_consumer(Arc::new(ConsommateurNomme {
            nom: nom_consommateur,
        }))
        .expect("le consommateur de test est bien nommé")
        .with_limits(limits)
}

/// Scenario « une configuration se pose une fois (processus dédié) » : dans ce processus, le
/// premier `configure` rend `Ok` ; un second appel, avec une configuration distincte (autre
/// consommateur, autres bornes), rend `AlreadyConfigured` (`MRD-EVENTS-006`) et ne change
/// rien — la première pose reste la seule effective (`current()`, `pub(crate)`, n'est pas
/// nommable depuis cette crate : voir l'en-tête).
#[test]
fn une_configuration_se_pose_une_fois() {
    configure(config_avec(
        "premier",
        EventLimits {
            max_payload_bytes: 1_024,
            batch_size: 10,
            retention_secs: 60,
            tick_secs: 1,
        },
    ))
    .expect("première pose du processus : ne peut pas échouer");
    let err = configure(config_avec(
        "second",
        EventLimits {
            max_payload_bytes: 4_096,
            batch_size: 5,
            retention_secs: 3_600,
            tick_secs: 30,
        },
    ))
    .expect_err("une seconde pose dans le même processus doit être refusée");
    assert_eq!(
        err,
        EventsError::AlreadyConfigured,
        "le second appel rend AlreadyConfigured, la première config reste posée"
    );
    assert_eq!(err.code(), "MRD-EVENTS-006");
}
