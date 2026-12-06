//! Pilotage de la délégation des sessions interactives (`./mod.sdd`, DSD
//! `miryad-core/delegation-sessions`, `DEC-7`) : bornes de la délégation (`limits`), garde des
//! tours lancés par un watcher (`guard`) et pompe des notifications MCP (`pump`). La façade
//! `SessionHost` de `lymaille` n'est pas utilisée : miryad assemble à chaque tour (renvoi à
//! `DEC-7`) ; `replicas = 1`, le limiteur est local au processus (`DEC-3`).

mod delegation;
mod guard;
mod limits;
mod pump;
mod store;
