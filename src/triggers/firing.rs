//! Entité de la table `miryad_trigger_firings` (feature `triggers`) — contrat porté par
//! `./firing.sdd`.
//!
//! La trace des tirs soumis à cadence (DSD `miryad-core/triggers`, `FR-8`, `DEC-7`) : une ligne
//! `(binding_id, event_id)` dit qu'une liaison a tiré pour un événement, et quand. Elle sert la
//! cadence de 10 s et évite qu'une remise reprise ne compte deux fois. Écrit et lu par
//! `./consumer.sdd` (case 21) ; `./schedule.sdd` en purge les lignes orphelines. Pas de
//! `MiryadResource`, aucune relation ni clé étrangère (`Must not` de ./firing.sdd). Le schéma
//! est celui de la seconde migration de `./migration.rs` (case 19), mappé un-à-un, sans logique.

use sea_orm::entity::prelude::*;

/// Ligne de trace des tirs persistée — la table `miryad_trigger_firings` posée par la seconde
/// migration `@triggers` (`./migration.sdd`, case 19), trois colonnes du contrat `Exposes` de
/// ./firing.sdd, clé primaire composite.
#[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
#[sea_orm(table_name = "miryad_trigger_firings")]
pub struct Model {
    /// Identifiant de la liaison (`miryad_workflow_triggers.id`) — première composante de la clé
    /// primaire composite, sans clé étrangère (`Must not` de ./firing.sdd).
    #[sea_orm(primary_key, auto_increment = false)]
    pub binding_id: i32,
    /// Identifiant de l'événement pour lequel la liaison a tiré (`miryad_events.id`) — seconde
    /// composante de la clé primaire composite, sans clé étrangère.
    #[sea_orm(primary_key, auto_increment = false)]
    pub event_id: i64,
    /// Horodatage du tir.
    pub fired_at: DateTimeUtc,
}

/// Aucune relation (`Must not` de ./firing.sdd).
#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}

#[cfg(test)]
mod tests {
    // Test-first : le Scenario de ./firing.sdd d'abord.
    use sea_orm::EntityName as _;
    use sea_orm::Iden as _;
    use sea_orm::Iterable as _;
    use sea_orm::PrimaryKeyToColumn as _;

    /// Scenario « le modèle mappe la table des tirs » : `Entity` expose exactement `binding_id`,
    /// `event_id`, `fired_at`, la clé primaire composite (`binding_id`, `event_id`), sur la table
    /// `miryad_trigger_firings`.
    #[test]
    fn scenario_le_modele_mappe_la_table_des_tirs() {
        let names: Vec<String> = super::Column::iter().map(|colonne| colonne.to_string()).collect();
        assert_eq!(
            names,
            vec!["binding_id", "event_id", "fired_at"],
            "les colonnes sont exactement celles du `Exposes` de ./firing.sdd"
        );
        let cles: Vec<String> = super::PrimaryKey::iter()
            .map(|cle| cle.into_column().to_string())
            .collect();
        assert_eq!(
            cles,
            vec!["binding_id", "event_id"],
            "clé primaire composite (`binding_id`, `event_id`) — `Exposes` de ./firing.sdd"
        );
        assert_eq!(
            super::Entity.table_name(),
            "miryad_trigger_firings",
            "la table est `miryad_trigger_firings` (seconde migration de ./migration.sdd, case 19)"
        );
    }
}
