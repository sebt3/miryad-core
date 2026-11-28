//! Coupure d'un utilisateur et règle de couverture (`./mute.sdd`).
//!
//! La table `miryad_notification_mutes` posée par `m20261128_000001` (`./migration.sdd`),
//! mappée un-à-un sans logique ni relation, et la règle pure [`covers`] : types égaux et
//! portée couverte par `scope_covers` de `../events/model.rs` — la règle de portée est
//! partagée, jamais recopiée. Aucune lecture de base depuis `covers`.

use sea_orm::entity::prelude::*;

/// Ligne de coupure persistée — la table `miryad_notification_mutes` posée par
/// `m20261128_000001` (`./migration.sdd`), quatre colonnes du contrat `Exposes` de
/// ./mute.sdd, dans l'ordre de la spec.
#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
#[sea_orm(table_name = "miryad_notification_mutes")]
pub struct Model {
    /// Clé primaire `integer` auto-incrémentée ; colonne entière de la migration.
    #[sea_orm(primary_key)]
    pub id: i32,
    /// Destinataire : identifiant de `miryad_users` ; colonne `integer`.
    pub user_id: i32,
    /// Type qualifié coupé ; colonne chaîne de 128.
    pub kind: String,
    /// Portée coupée ; colonne chaîne de 255 — la chaîne vide vaut « toutes les portées ».
    pub scope: String,
}

/// Aucune relation (`Must not` de ./mute.sdd) : pas de clé étrangère vers `miryad_users`.
#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}

/// Dit si la coupure (`mute_kind`, `mute_scope`) couvre l'événement (`kind`, `scope`)
/// (`./mute.sdd`) : les types sont égaux **et** `scope_covers(mute_scope, scope)` — la règle
/// de portée de `../events/model.rs`, appelée, jamais recopiée.
// Case N5 (2026-11-28, ./mute.sdd) : appelant de production à la case N6 (./consumer.sdd) ;
// sans lui, cet item est mort sous le graphe `notifications` seul — allow retiré par N6.
#[allow(dead_code)]
pub(crate) fn covers(mute_kind: &str, mute_scope: &str, kind: &str, scope: &str) -> bool {
    mute_kind == kind && crate::events::model::scope_covers(mute_scope, scope)
}

#[cfg(test)]
mod tests {
    use super::ActiveModel;
    use super::Entity;
    use super::covers;
    use crate::migration::Migrator;
    use sea_orm::ActiveModelTrait as _;
    use sea_orm::ActiveValue::{NotSet, Set};
    use sea_orm::ConnectOptions;
    use sea_orm::Database;
    use sea_orm::DatabaseConnection;
    use sea_orm::EntityTrait as _;
    use sea_orm_migration::MigratorTrait as _;

    // ── Banc ─────────────────────────────────────────────────────────────────────────
    //
    // SQLite en mémoire monté par le `Migrator` de la crate (la migration du module
    // `notifications` y est chaînée depuis la case N3). Une seule connexion, comme dans
    // ./entity.rs : sinon chaque connexion du pool verrait sa propre base mémoire. `covers`
    // est pure : les deux premiers Scenario n'ouvrent aucune base (`Must not` de ./mute.sdd).

    /// Base SQLite en mémoire migrée, une seule connexion.
    async fn db_migree() -> DatabaseConnection {
        let mut opts = ConnectOptions::new("sqlite::memory:");
        opts.max_connections(1).min_connections(1);
        let db = Database::connect(opts)
            .await
            .expect("base SQLite mémoire ouverte");
        Migrator::up(&db, None)
            .await
            .expect("les migrations de la crate montent la base de test");
        db
    }

    /// Scenario « la coupure couvre la portée et ses sous-chemins seulement » : une coupure
    /// du type `feeds.entry.created` sur `feeds/1` couvre `feeds/1` et `feeds/1/entry/9`,
    /// pas `feeds/12` (nom voisin) ni `feeds` (plus court) ; un autre type sur `feeds/1`
    /// n'est pas couvert.
    #[test]
    fn la_coupure_couvre_la_portee_et_ses_sous_chemins_seulement() {
        for (scope, attendu) in [
            ("feeds/1", true),
            ("feeds/1/entry/9", true),
            ("feeds/12", false),
            ("feeds", false),
        ] {
            assert_eq!(
                covers("feeds.entry.created", "feeds/1", "feeds.entry.created", scope),
                attendu,
                "la coupure feeds/1 sur {scope}"
            );
        }
        assert!(
            !covers("feeds.entry.created", "feeds/1", "feeds.entry.updated", "feeds/1"),
            "un autre type sur feeds/1 n'est pas couvert"
        );
    }

    /// Scenario « une coupure sans portée couvre tout le type » : une coupure de portée vide
    /// sur `workflow.run.finished` couvre une portée quelconque de ce type, et aucun autre
    /// type.
    #[test]
    fn une_coupure_sans_portee_couvre_tout_le_type() {
        for scope in ["workflow/run/7", "workflow", ""] {
            assert!(
                covers("workflow.run.finished", "", "workflow.run.finished", scope),
                "une coupure sans portée couvre {scope} du type"
            );
        }
        assert!(
            !covers(
                "workflow.run.finished",
                "",
                "feeds.entry.created",
                "workflow/run/7"
            ),
            "une coupure sans portée ne couvre pas un autre type"
        );
    }

    /// Scenario « le modèle relit ce que la table porte » : base SQLite migrée, coupure
    /// insérée par `ActiveModel`, relue : les quatre champs sont rendus à l'identique.
    #[tokio::test]
    async fn le_modele_relit_ce_que_la_table_porte() {
        let db = db_migree().await;
        let inseree = ActiveModel {
            id: NotSet,
            user_id: Set(7),
            kind: Set("feeds.entry.created".to_string()),
            scope: Set("feeds/1".to_string()),
        }
        .insert(&db)
        .await
        .expect("l'insertion de la coupure par ActiveModel réussit");
        let relue = Entity::find()
            .one(&db)
            .await
            .expect("la relecture de la coupure réussit")
            .expect("la coupure insérée est relue");
        assert_eq!(relue.id, inseree.id, "l'identifiant est rendu à l'identique");
        assert_eq!(relue.user_id, 7, "`user_id` est rendu à l'identique");
        assert_eq!(
            relue.kind, "feeds.entry.created",
            "`kind` est rendu à l'identique"
        );
        assert_eq!(relue.scope, "feeds/1", "`scope` est rendu à l'identique");
        assert_eq!(relue, inseree, "les quatre champs sont rendus à l'identique");
    }
}
