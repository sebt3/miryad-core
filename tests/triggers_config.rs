//! Crate d'intégration rattachée à `src/triggers/config.sdd` : le `Scenario` « une configuration
//! se pose une fois (processus dédié) » pose la cellule `OnceLock` de `./src/triggers/config.rs`
//! et ne peut donc s'exercer que dans un processus de test dédié (mécanisme de
//! `tests/events_config.rs`, `Tasks` de la spec). Ce binaire est ce processus : un seul
//! `#[test]`, seul poseur de la cellule de ce processus. `current()` étant `pub(crate)`, la
//! preuve de la pose se limite ici aux accès publics : premier `configure` `Ok`, second
//! `AlreadyConfigured` sans effet — le « avant tout appel, `current()` rendait `NotConfigured` »
//! du même `Scenario` est verrouillé inline dans `./src/triggers/config.rs`, où aucune pose
//! valide n'a lieu (les `configure` de ces tests-là sont tous fautifs et ne posent rien).
//!
//! Protocole des scénarios à pose de cellule (consigné, comme dans `tests/events_config.rs`) :
//! les `Scenario` de `./consumer.sdd` et de `./schedule.sdd` qui exigeraient la cellule posée
//! s'exercent **inline dans leur fichier**, via la couture interne qui prend la configuration en
//! paramètre (patron des coutumes `tick_a_l_abri` de `/src/workflow/periodic.rs` et
//! `run_invocation` de `/src/workflow/dispatcher.rs`) : l'`ingress_url` d'une configuration posée
//! est figée à la pose et ne peut pas porter les ingresses factices distincts qu'exigent ces
//! scénarios. La couture n'ajoute aucun comportement : `handle`/`interval`/`tick` publics sont la
//! lecture de `current()` suivie de l'appel de la couture, et le cas « configuration absente »
//! est prouvé inline sur la cellule vierge de ce même processus. La configuration posée ici
//! porte la liaison interne `feeds-poll` (300 s, DAG d'un step) et `sync_interval_secs = 30` par
//! défaut (DSD `triggers#DEC-6`), URL Restate factices jamais contactées par ce scénario.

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
#![cfg(feature = "triggers")]

use miryad_core::triggers::config::InternalBinding;
use miryad_core::triggers::config::TriggersConfig;
use miryad_core::triggers::config::configure;
use miryad_core::workflow::client::WorkflowConfig;
use miryad_core::workflow::definition::DagSteps;
use miryad_core::workflow::definition::OnFailure;
use miryad_core::workflow::definition::StepDefinition;

/// DAG d'un step : la configuration le porte sans le valider.
fn dag_un_step(script: &str) -> DagSteps {
    DagSteps(vec![StepDefinition {
        id: "wake".to_string(),
        depends_on: vec![],
        kind: "rhai".to_string(),
        config: serde_json::json!({ "script": script }),
        when: None,
        run_if_skipped: false,
        exports: std::collections::BTreeMap::new(),
        on_failure: OnFailure::default(),
    }])
}

/// Une configuration complète des déclencheurs : accès Restate factice, liaison interne nommée,
/// période donnée.
fn config_avec(nom_liaison: &str, intervalle: i64, sync: u64) -> TriggersConfig {
    let acces = WorkflowConfig {
        admin_url: "http://restate-admin.restatedb.svc.cluster.local:9070".to_string(),
        ingress_url: "http://restate-ingress.restatedb.svc.cluster.local:8080".to_string(),
        deployment_url: "http://miryad-app.restate-callback.svc.cluster.local:9080".to_string(),
    };
    TriggersConfig::new(acces, reqwest::Client::new())
        .with_internal(
            InternalBinding::new(nom_liaison, intervalle, dag_un_step("1"))
                .expect("la liaison de test est dans la grammaire de ./config.sdd"),
        )
        .expect("la liaison de test est bien nommée")
        .with_sync_interval_secs(sync)
}

/// Scenario « une configuration se pose une fois (processus dédié) » : dans ce processus, le
/// premier `configure` rend `Ok` ; un second appel, avec une configuration distincte (autre
/// liaison, autre période), rend `AlreadyConfigured` (`MRD-TRIGGERS-005`) et ne change rien — la
/// première pose (`feeds-poll`, 30 s) reste la seule effective (`current()`, `pub(crate)`,
/// n'est pas nommable depuis cette crate : voir l'en-tête).
#[test]
fn une_configuration_se_pose_une_fois() {
    configure(config_avec("feeds-poll", 300, 30)).expect("première pose du processus : ne peut pas échouer");
    let err = configure(config_avec("reconciliation-embedding", 3_600, 60))
        .expect_err("une seconde pose dans le même processus doit être refusée");
    assert_eq!(
        err,
        miryad_core::triggers::error::TriggersError::AlreadyConfigured,
        "le second appel rend AlreadyConfigured, la première config reste posée"
    );
    assert_eq!(err.code(), "MRD-TRIGGERS-005");
}
