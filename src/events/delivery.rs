//! Entité de la table `miryad_event_deliveries` (feature `events`) — contrat porté par
//! `./delivery.sdd`.
//!
//! L'état de remise par consommateur (DSD `miryad-core/events`, `FR-3`, `FR-7`, `DEC-3`,
//! amendement 2026-11-26) : une ligne `(event_id, consumer)` porte les essais, l'échéance du
//! prochain et l'issue. Une ligne est **soldée** quand `state` vaut `delivered` ou `abandoned`
//! (alors `settled_at` est posé) ; `pending` : un essai a échoué ou la remise est différée,
//! `next_attempt_at` dit quand la reprendre. L'absence de ligne vaut « jamais essayé ». Le
//! dispatcher (`./dispatch.sdd`) en est le seul lecteur et écrivain ; la purge (`FR-5`) exige
//! une ligne soldée pour **chacun** des consommateurs enregistrés. Pas de `MiryadResource`, pas
//! de relation ni de clé étrangère vers `miryad_events` (`Must not` d'ici) : la purge supprime
//! les deux tables explicitement et dans l'ordre. Le schéma est celui de `./migration.rs`,
//! mappé un-à-un, sans logique.

use sea_orm::entity::prelude::*;

/// État `pending` du contrat `Exposes` de ./delivery.sdd : un essai a échoué ou la remise est
/// différée — `next_attempt_at` dit quand la reprendre.
// `dead_code` : constante du contrat `Exposes` amendé de ./delivery.sdd (2026-11-26), lue à
// partir de la case 14 (suivi des essais) — la case 9 n'écrit que `delivered`.
#[allow(dead_code)]
pub(crate) const STATE_PENDING: &str = "pending";

/// État `delivered` du contrat `Exposes` de ./delivery.sdd : remise réussie, ligne soldée,
/// `settled_at` posé.
pub(crate) const STATE_DELIVERED: &str = "delivered";

/// État `abandoned` du contrat `Exposes` de ./delivery.sdd : remise abandonnée, ligne soldée,
/// `settled_at` posé.
// `dead_code` : constante du contrat `Exposes` amendé de ./delivery.sdd (2026-11-26), lue à
// partir de la case 14 (suivi des essais) — la case 9 n'écrit que `delivered`.
#[allow(dead_code)]
pub(crate) const STATE_ABANDONED: &str = "abandoned";

/// Ligne d'état de remise persistée — la table `miryad_event_deliveries` posée par
/// `m20261124_000002` (`./migration.sdd`, amendée 2026-11-26), six colonnes du contrat
/// `Exposes` de ./delivery.sdd, clé primaire composite.
#[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
#[sea_orm(table_name = "miryad_event_deliveries")]
pub struct Model {
    /// Identifiant de l'événement remis — première composante de la clé primaire composite,
    /// sans clé étrangère vers `miryad_events` (`Must not` de ./delivery.sdd).
    #[sea_orm(primary_key, auto_increment = false)]
    pub event_id: i64,
    /// Nom du consommateur (enregistré par ./config.sdd, `[a-z0-9-]` de 1 à 64 octets) —
    /// seconde composante de la clé primaire composite.
    #[sea_orm(primary_key, auto_increment = false)]
    pub consumer: String,
    /// État de la remise : [`STATE_PENDING`], [`STATE_DELIVERED`] ou [`STATE_ABANDONED`] —
    /// colonne chaîne de 16, posé par ./dispatch.sdd (aucun défaut serveur, `Must` de
    /// ./migration.sdd).
    pub state: String,
    /// Nombre d'essais effectués pour ce couple `(event_id, consumer)`.
    pub attempts: i32,
    /// Quand reprendre une remise `pending` (`Must` de ./delivery.sdd).
    pub next_attempt_at: DateTimeUtc,
    /// Horodatage de la solde, posé par ./dispatch.sdd quand `state` devient `delivered` ou
    /// `abandoned` ; `None` tant que la ligne est `pending`.
    pub settled_at: Option<DateTimeUtc>,
}

/// Aucune relation (`Must not` de ./delivery.sdd).
#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}

#[cfg(test)]
mod tests {
    // Test-first : les Scenario de ./delivery.sdd d'abord.
    use sea_orm::EntityName as _;
    use sea_orm::Iden as _;
    use sea_orm::Iterable as _;
    use sea_orm::PrimaryKeyToColumn as _;

    /// Scenario « la clé primaire est composite » : les colonnes de `PrimaryKey`, dans
    /// l'ordre, sont `event_id` puis `consumer`.
    #[test]
    fn scenario_la_cle_primaire_est_composite() {
        let names: Vec<String> = super::PrimaryKey::iter()
            .map(|cle| cle.into_column().to_string())
            .collect();
        assert_eq!(
            names,
            vec!["event_id", "consumer"],
            "clé primaire composite (`event_id`, `consumer`) — `Exposes` de ./delivery.sdd"
        );
    }

    /// Scenario « le modèle mappe les six colonnes » (amendé 2026-11-26) : `Entity` expose
    /// exactement `event_id`, `consumer`, `state`, `attempts`, `next_attempt_at`,
    /// `settled_at`, sur la table `miryad_event_deliveries`.
    #[test]
    fn scenario_le_modele_mappe_les_six_colonnes() {
        let names: Vec<String> = super::Column::iter().map(|colonne| colonne.to_string()).collect();
        assert_eq!(
            names,
            vec![
                "event_id",
                "consumer",
                "state",
                "attempts",
                "next_attempt_at",
                "settled_at"
            ],
            "les colonnes sont exactement celles du `Exposes` amendé de ./delivery.sdd"
        );
        assert_eq!(
            super::Entity.table_name(),
            "miryad_event_deliveries",
            "la table est `miryad_event_deliveries` (m20261124_000002 de ./migration.sdd)"
        );
    }

    /// `Exposes` « constantes d'état » (verrou hors Scenario) : les valeurs persistées de
    /// `state` sont exactement `pending`, `delivered`, `abandoned` — c'est ce que lit la
    /// purge et ce que la sélection des reprises comparera (case 14).
    #[test]
    fn les_constantes_portent_les_etats_du_contrat() {
        assert_eq!(super::STATE_PENDING, "pending");
        assert_eq!(super::STATE_DELIVERED, "delivered");
        assert_eq!(super::STATE_ABANDONED, "abandoned");
    }
}
