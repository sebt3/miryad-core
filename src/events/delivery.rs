//! Entité de la table `miryad_event_deliveries` (feature `events`) — contrat porté par
//! `./delivery.sdd`.

//! Entité de la table `miryad_event_deliveries` (feature `events`) — contrat porté par
//! `./delivery.sdd`.
//!
//! L'état de remise par consommateur (DSD `miryad-core/events`, `FR-3`) : une ligne
//! `(event_id, consumer)` existe **si et seulement si** le consommateur a traité l'événement
//! avec succès — le dispatcher (`./dispatch.sdd`) est le seul lecteur et écrivain, une remise
//! échouée n'écrit rien. Pas de `MiryadResource`, pas de relation ni de clé étrangère vers
//! `miryad_events` (`Must not` d'ici) : la purge supprime les deux tables explicitement et
//! dans l'ordre. Le schéma est celui de `./migration.rs`, mappé un-à-un, sans logique.

use sea_orm::entity::prelude::*;

/// Ligne d'état de remise persistée — la table `miryad_event_deliveries` posée par
/// `m20261124_000002` (`./migration.sdd`), trois colonnes du contrat `Exposes` de
/// ./delivery.sdd, clé primaire composite.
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
    /// Horodatage de la remise, posé par ./dispatch.sdd à l'instant du succès (aucun défaut
    /// serveur, `Must` de ./migration.sdd).
    pub delivered_at: DateTimeUtc,
}

/// Aucune relation (`Must not` de ./delivery.sdd).
#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}

#[cfg(test)]
mod tests {
    // Test-first : les Scenario de ./delivery.sdd d'abord. À ce stade le fichier ne déclare
    // encore aucune entité — les tests ci-dessous échouent à la compilation, pour la bonne
    // raison : `super::Model` / `super::Entity` / `super::Column` / `super::PrimaryKey`
    // n'existent pas.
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

    /// Scenario « le modèle mappe les trois colonnes » : `Entity` expose exactement
    /// `event_id`, `consumer`, `delivered_at`, sur la table `miryad_event_deliveries`.
    #[test]
    fn scenario_le_modele_mappe_les_trois_colonnes() {
        let names: Vec<String> = super::Column::iter().map(|colonne| colonne.to_string()).collect();
        assert_eq!(
            names,
            vec!["event_id", "consumer", "delivered_at"],
            "les colonnes sont exactement celles du `Exposes` de ./delivery.sdd"
        );
        assert_eq!(
            super::Entity.table_name(),
            "miryad_event_deliveries",
            "la table est `miryad_event_deliveries` (m20261124_000002 de ./migration.sdd)"
        );
    }
}
