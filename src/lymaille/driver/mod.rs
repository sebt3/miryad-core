//! Pilotage de la délégation des sessions interactives (`./mod.sdd`, DSD
//! `miryad-core/delegation-sessions`, `DEC-7`) : bornes de la délégation (`limits`), garde des
//! tours lancés par un watcher (`guard`), pompe des notifications MCP (`pump`), pilote qui tient
//! les objets de la session entre les tours (`delegation`), décorateur du store de session
//! (`store`), lanceur des sous-agents de la session (`launcher`, sous `workflow` et `lymaille`)
//! et table des pilotes de session (`sessions`, sous `workflow` et `lymaille`).
//! La façade `SessionHost` de `lymaille` n'est pas utilisée : miryad assemble à chaque tour
//! (renvoi à `DEC-7`) ; `replicas = 1`, le limiteur est local au processus (`DEC-3`).

mod delegation;
mod guard;
#[cfg(all(feature = "workflow", feature = "lymaille"))]
mod launcher;
mod limits;
mod pump;
#[cfg(all(feature = "workflow", feature = "lymaille"))]
mod sessions;
mod store;

/// Les bornes de la délégation, ré-exportées à plat (`./mod.sdd`) : l'hôte règle les bornes.
pub use limits::DelegationLimits;

/// La table des pilotes de délégation des sessions, ré-exportée à plat (`./mod.sdd`,
/// amendement du 2026-12-07) : le champ `AssembleDeps::delegation` est public, l'hôte la
/// construit.
#[cfg(all(feature = "workflow", feature = "lymaille"))]
pub use sessions::DelegationSessions;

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
// Allow conservé : `SharedExtras` et `ExtrasSessionStore` sont consommés par
// ./../interactive/assemble.sdd (case G7, run G-c, amendement du 2026-12-07) ; `StateExtras` ne
// l'est que sous `workflow` (l'implémentation de `TurnExtras`) — il reste non consommé sous
// `lymaille` seule. ./mod.sdd.
#[allow(unused_imports)]
pub(crate) use store::{ExtrasSessionStore, SharedExtras, StateExtras};
// Allow provisoire : consommateur ./../interactive/assemble.sdd (G2) et
// ./../interactive/manager.sdd (run H-a) ; l'allow disparaît avec eux. ./mod.sdd, amendement du
// 2026-12-07 (lot 9).
#[cfg(all(feature = "workflow", feature = "lymaille"))]
#[allow(unused_imports)]
pub(crate) use sessions::SessionDelegation;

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
            // Amendement ./store.sdd du 2026-12-07 (lot 9, run G-c) : `SharedExtras` se nomme
            // par son chemin plat comme les autres items `pub(crate)` du module.
            _: Option<crate::lymaille::driver::SharedExtras>,
        ) {
        }
        witness_plat(None);
        witness_bornes_garde_pompe(None, None, None, None);
        witness_pilotage_store(None, None, None, None, None, None, None);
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

    // Amendement du 2026-12-07 (lot 9, ./sessions.sdd) : `DelegationSessions` résout à plat
    // depuis `crate::lymaille` et `SessionDelegation` se nomme par
    // `crate::lymaille::driver::SessionDelegation`. `PinOutcome` (épinglage) n'existe pas encore :
    // c'est du run H-a — il ne se temoigne pas ici.
    #[cfg(all(feature = "workflow", feature = "lymaille"))]
    #[test]
    fn la_table_des_pilotes_se_nomme_sous_workflow_et_lymaille() {
        fn witness_sessions(
            _: Option<crate::lymaille::DelegationSessions>,
            _: Option<crate::lymaille::driver::SessionDelegation>,
        ) {
        }
        witness_sessions(None, None);
    }
}
