//! Entité de la table `miryad_events` (feature `events`) — contrat porté par
//! `./entity.sdd`.
//!
//! L'entité de la boîte d'envoi (DSD `miryad-core/events`, `FR-1`, `FR-2`) : une ligne
//! **append-only** écrite dans la transaction de l'émetteur (`./emit.sdd`), lue par le
//! dispatcher (`./dispatch.sdd`). Ce n'est **pas** une `MiryadResource` : aucune route REST
//! ni outil MCP en v1 ; le `Model` est l'événement public, ré-exporté sous le nom `Event`
//! (`./mod.sdd`). Aucune colonne de remise ici : l'état de remise vit dans
//! `miryad_event_deliveries` (`./delivery.sdd`) ; le schéma est celui de `./migration.rs`,
//! mappé un-à-un, sans logique ni relation.

use sea_orm::entity::prelude::*;
use serde::Deserialize;
use serde::Serialize;

/// Ligne du journal persistée — la table `miryad_events` posée par `m20261124_000002`
/// (`./migration.sdd`), six colonnes du contrat `Exposes` de ./entity.sdd amendé
/// (2026-11-26).
#[derive(Clone, Debug, PartialEq, DeriveEntityModel, Serialize, Deserialize)]
#[sea_orm(table_name = "miryad_events")]
pub struct Model {
    /// Clé primaire `big_integer` auto-incrémentée (convention `miryad_*` de la crate).
    #[sea_orm(primary_key)]
    pub id: i64,
    /// Nom qualifié du type d'événement, déclaré par son émetteur (`./config.sdd`) ;
    /// colonne chaîne de 128.
    pub kind: String,
    /// Clé de la chose concernée, par exemple `feeds/42` ; colonne chaîne de 255.
    pub scope: String,
    /// Charge utile : objet JSON de références et de résumés minimaux (DSD `FR-4`), colonne
    /// `json` (jamais `json_binary`, `Must not` de ./migration.sdd). `Json` est l'alias de
    /// `serde_json::Value` dans le prelude `sea_orm` 2 (`pub use serde_json::Value as Json`).
    pub payload: Json,
    /// Horodatage de l'écriture, posé par ./emit.sdd à l'instant courant (aucun défaut
    /// serveur, `Must` de ./migration.sdd).
    pub created_at: DateTimeUtc,
    /// Clé de déduplication (DSD `events#FR-8`, amendement 2026-11-26) : nullable, unique
    /// via `uq_miryad_events_dedup_key` (`./migration.sdd`) ; absente de la sérialisation —
    /// elle n'est pas une donnée publique de l'événement.
    #[serde(skip)]
    pub dedup_key: Option<String>,
}

/// Aucune relation (`Must not` de ./entity.sdd) : pas de clé étrangère vers d'autres tables,
/// la purge de ./dispatch.sdd supprime les deux tables explicitement et dans l'ordre.
#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}

#[cfg(test)]
mod tests {
    use sea_orm::EntityName as _;
    use sea_orm::Iden as _;
    use sea_orm::Iterable as _;

    /// Scenario « le modèle mappe les six colonnes » (amendement 2026-11-26) : les colonnes
    /// de `Entity` sont exactement `id`, `kind`, `scope`, `payload`, `created_at`,
    /// `dedup_key` (dans cet ordre de déclaration), et la table est `miryad_events`.
    #[test]
    fn scenario_le_modele_mappe_les_six_colonnes() {
        let names: Vec<String> = super::Column::iter().map(|column| column.to_string()).collect();
        assert_eq!(
            names,
            vec!["id", "kind", "scope", "payload", "created_at", "dedup_key"],
            "les colonnes sont exactement celles du `Exposes` de ./entity.sdd amendé"
        );
        assert_eq!(
            super::Entity.table_name(),
            "miryad_events",
            "la table est `miryad_events` (m20261124_000002 de ./migration.sdd)"
        );
    }

    /// Scenario « aller-retour d'un événement » (amendement 2026-11-26) : un `Model` complet,
    /// porteur d'un `dedup_key`, sérialisé puis désérialisé rend une valeur identique à
    /// `dedup_key` près — absent de la sérialisation (`#[serde(skip)]`), il revient `None`.
    #[test]
    fn scenario_aller_retour_d_un_evenement() {
        let evenement = super::Model {
            id: 42,
            kind: "feeds.entry.created".to_string(),
            scope: "feed/42".to_string(),
            payload: serde_json::json!({"entry": 7}),
            created_at: chrono::DateTime::parse_from_rfc3339("2026-11-24T12:00:00Z")
                .expect("fixture RFC 3339 valide")
                .with_timezone(&chrono::Utc),
            dedup_key: Some("feed/42:entry/7".to_string()),
        };
        let texte = serde_json::to_string(&evenement).expect("un Model complet se sérialise");
        assert!(
            !texte.contains("dedup_key"),
            "`dedup_key` est absent de la sérialisation : {texte}"
        );
        let relu: super::Model = serde_json::from_str(&texte).expect("la forme sérialisée s'ourdit en Model");
        assert_eq!(relu.dedup_key, None, "à la relecture, `dedup_key` revient `None`");
        let mut attendu = evenement;
        attendu.dedup_key = None;
        assert_eq!(relu, attendu, "l'aller-retour est identique à `dedup_key` près");
    }

    /// Scenario « l'entité n'est pas une ressource applicative » : aucun `impl
    /// MiryadResource` pour `Entity` dans le graphe de la crate. Preuve par la sonde :
    /// la méthode inhérente (applicable seulement sous la bound `MiryadResource`) a priorité
    /// sur le repli par défaut ; si elle n'est pas choisie, l'impl n'existe pas. Le `Then`
    /// de la spec renvoie aussi à l'absence de montage REST/MCP (Scenario de ./mod.sdd).
    #[test]
    fn scenario_l_entite_n_est_pas_une_ressource_applicative() {
        struct Sonde<T: ?Sized>(std::marker::PhantomData<T>);
        impl<T: crate::resource::MiryadResource> Sonde<T> {
            fn est_ressource(&self) -> bool {
                // `self` est nominalement référencé (`size_of_val`) : la réponse de la
                // sonde tient au choix de cette méthode, jamais à son corps.
                let _taille = std::mem::size_of_val(self);
                true
            }
        }
        trait Repli {
            fn est_ressource(&self) -> bool {
                false
            }
        }
        impl<T: ?Sized> Repli for Sonde<T> {}
        // Garde de soundesse de la sonde : elle dit `true` pour une entité qui **est** une
        // ressource (`workflow::definition::Entity`, `impl MiryadResource` réel) — sans quoi
        // le `false` ci-dessous serait un faux négatif structurel.
        assert!(
            Sonde::<crate::workflow::definition::Entity>(std::marker::PhantomData).est_ressource(),
            "la sonde doit dire `true` pour une entité qui implante MiryadResource"
        );
        let sonde = Sonde::<super::Entity>(std::marker::PhantomData);
        assert!(
            !sonde.est_ressource(),
            "aucun `impl MiryadResource` ne doit exister pour l'entité du journal (Must de ./entity.sdd)"
        );
    }
}
