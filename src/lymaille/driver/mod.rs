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

// Allow conservé : `DriverReport` et `DriverValues` n'ont aucun consommateur de production —
// ils se nomment par chemin plat dans les témoins de ./mod.sdd ; sous `lymaille` seule, la ligne
// entière est inactive (l'import de l'assemblage est sous `workflow`). ./mod.sdd.
#[allow(unused_imports)]
pub(crate) use delegation::{DelegationDriver, DriverDeps, DriverReport, DriverValues};
// Allow conservé : le consommateur de production de `AutoTurnGuard`/`AutoTurn` est la boucle
// d'avance de ./../interactive/manager.sdd (run H-a) ; les noms plats ne servent que de témoins
// de ./mod.sdd en test. ./mod.sdd.
#[allow(unused_imports)]
pub(crate) use guard::{AutoTurn, AutoTurnGuard};
// Les trois noms sont consommés par l'assemblage sous `workflow` + `lymaille` (lot 9) ; la
// ligne elle-même est gatinguée sous ces deux features. ./mod.sdd.
#[cfg(all(feature = "workflow", feature = "lymaille"))]
pub(crate) use launcher::{LauncherScope, SessionSubagentLauncher, TurnScope};
// Allow conservé : `McpPump` n'est consommé que sous `workflow` (l'import de l'assemblage est
// sous `workflow`) ; sous `lymaille` seule il ne sert que de témoin de ./mod.sdd. `NotificationSource`
// est consommé dans toutes les combinaisons (assemblage, `mcp_mount`). ./mod.sdd.
#[allow(unused_imports)]
pub(crate) use pump::{McpPump, NotificationSource};
// Allow conservé : `StateExtras` n'est consommé que sous `workflow` (l'implémentation de
// `TurnExtras`) ; sous `lymaille` seule il ne sert que de témoin de ./mod.sdd. ./mod.sdd.
#[allow(unused_imports)]
pub(crate) use store::{ExtrasSessionStore, SharedExtras, StateExtras};
// Le nom est consommé par l'assemblage sous `workflow` ; la ligne est gatinguée sous
// `workflow` + `lymaille`. ./mod.sdd.
#[cfg(all(feature = "workflow", feature = "lymaille"))]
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
