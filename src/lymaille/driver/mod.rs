//! Pilotage de la délégation des sessions interactives (`./mod.sdd`, DSD
//! `miryad-core/delegation-sessions`, `DEC-7`) : bornes de la délégation (`limits`), garde des
//! tours lancés par un watcher (`guard`), pompe des notifications MCP (`pump`), pilote qui tient
//! les objets de la session entre les tours (`delegation`), décorateur du store de session
//! (`store`) et lanceur des sous-agents de la session (`launcher`, sous `workflow` et `lymaille`).
//! La façade `SessionHost` de `lymaille` n'est pas utilisée : miryad assemble à chaque tour
//! (renvoi à `DEC-7`) ; `replicas = 1`, le limiteur est local au processus (`DEC-3`).

mod delegation;
mod guard;
#[cfg(all(feature = "workflow", feature = "lymaille"))]
mod launcher;
mod limits;
mod pump;
mod store;

/// Les bornes de la délégation, ré-exportées à plat (`./mod.sdd`) : l'hôte règle les bornes.
pub use limits::DelegationLimits;

// Allow provisoire : consommateur ./../interactive/assemble.sdd (lot d'intégration) ; l'allow
// disparaît avec lui. ./mod.sdd.
#[allow(unused_imports)]
pub(crate) use delegation::{DelegationDriver, DriverDeps, DriverReport, DriverValues};
// Allow provisoire : consommateur ./../interactive/assemble.sdd (lot d'intégration) ; l'allow
// disparaît avec lui. ./mod.sdd.
#[allow(unused_imports)]
pub(crate) use guard::{AutoTurn, AutoTurnGuard};
// Allow provisoire : consommateur ./../interactive/assemble.sdd (lot d'intégration) ; l'allow
// disparaît avec lui. ./mod.sdd.
#[cfg(all(feature = "workflow", feature = "lymaille"))]
#[allow(unused_imports)]
pub(crate) use launcher::{LauncherScope, SessionSubagentLauncher, TurnScope};
// Allow provisoire : consommateur ./../interactive/assemble.sdd (lot d'intégration) ; l'allow
// disparaît avec lui. ./mod.sdd.
#[allow(unused_imports)]
pub(crate) use pump::{McpPump, NotificationSource};
// Allow provisoire : consommateur ./../interactive/assemble.sdd (lot d'intégration) ; l'allow
// disparaît avec lui. ./mod.sdd.
#[allow(unused_imports)]
pub(crate) use store::{ExtrasSessionStore, StateExtras};

#[cfg(test)]
mod tests {
    // Témoins de compilation seule : les chemins plats résolvent (`./mod.sdd`, « les chemins plats
    // résolvent »). Rien n'est instancié ni appelé — témoins de type en position de paramètre
    // (forme des témoins `Option<>` de `../workflow/mod.rs`, qui évitent `no_effect_underscore_binding`
    // et `type_complexity` sous harnais pedantic).

    /// Lanceur témoin des types génériques (`DelegationDriver`, `DriverDeps`) : refuse tout, jamais
    /// appelé — le témoin ne prouve que le nom du chemin, pas un comportement.
    struct RefusTemoin;

    impl ::lymaille::SubagentLauncher for RefusTemoin {
        fn launch(
            &self,
            _request: ::lymaille::LaunchRequest,
        ) -> impl std::future::Future<Output = ::lymaille::DelegationResult<::lymaille::SubagentOutcome>> + Send
        {
            std::future::ready(Err(::lymaille::DelegationError::Launch))
        }
    }

    // Amendement ../mod.sdd (DSD `miryad-core/delegation-sessions` `DEC-7`) : `DelegationLimits`
    // résout à plat depuis `crate::lymaille`, ré-export plat par la racine `lymaille`.
    #[test]
    fn les_chemins_plats_resolvent() {
        fn witness_plat(_: Option<crate::lymaille::DelegationLimits>) {}
        // Les types `pub(crate)` se nomment par `crate::lymaille::driver::<Type>` : bornes, garde,
        // pompe, pilote, décorateur de store. Les traits se nomment en `dyn`.
        fn witness_bornes_garde_pompe(
            _: Option<crate::lymaille::driver::AutoTurn>,
            _: Option<crate::lymaille::driver::AutoTurnGuard>,
            _: Option<crate::lymaille::driver::McpPump>,
            _: Option<&dyn crate::lymaille::driver::NotificationSource>,
        ) {
        }
        fn witness_pilotage_store(
            _: Option<crate::lymaille::driver::DelegationDriver<RefusTemoin>>,
            _: Option<crate::lymaille::driver::DriverDeps<RefusTemoin>>,
            _: Option<crate::lymaille::driver::DriverReport>,
            _: Option<crate::lymaille::driver::DriverValues>,
            _: Option<&dyn crate::lymaille::driver::StateExtras>,
            _: Option<crate::lymaille::driver::ExtrasSessionStore<(), ()>>,
        ) {
        }
        witness_plat(None);
        witness_bornes_garde_pompe(None, None, None, None);
        witness_pilotage_store(None, None, None, None, None, None);
    }

    // Sous `workflow` et `lymaille`, les types du lanceur existent (`./launcher.sdd`) ; sous
    // `lymaille` seul, `SessionSubagentLauncher` n'existe pas — le `#[cfg]` qui garde
    // `mod launcher;` est lui-même le témoin de cette absence (un test de compile-fail exigerait
    // `trybuild`, hors graphe).
    #[cfg(all(feature = "workflow", feature = "lymaille"))]
    #[test]
    fn le_lanceur_se_nomme_sous_workflow_et_lymaille() {
        fn witness_lanceur(
            _: Option<crate::lymaille::driver::SessionSubagentLauncher>,
            _: Option<crate::lymaille::driver::LauncherScope>,
            _: Option<crate::lymaille::driver::TurnScope>,
        ) {
        }
        witness_lanceur(None, None, None);
    }
}
