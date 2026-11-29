//! Gestion des coupures et catalogue des types notifiables (feature `notifications`) —
//! contrat porté par `./preferences.sdd` (lot 2, case N9).
//!
//! Ce que l'utilisateur gère de ses préférences (DSD `miryad-core/notifications`, `FR-3`,
//! `FR-4`, `FR-8`) : les fonctions que `./rest.sdd` et `./mcp.sdd` exposent à l'identique.
//! Le catalogue vient du registre d'`../events/config.rs` (les seuls types **avec** règle
//! d'audience) ; les coupures sont les lignes de `./mute.rs`, aucune autre table n'est
//! touchée (`Must not` de ./preferences.sdd).

use sea_orm::ActiveModelTrait as _;
use sea_orm::ActiveValue::{NotSet, Set};
use sea_orm::ColumnTrait;
use sea_orm::DatabaseConnection;
use sea_orm::EntityTrait as _;
use sea_orm::Order;
use sea_orm::QueryFilter as _;
use sea_orm::QueryOrder as _;

use serde::Serialize;

use super::error::{NotificationsError, NotificationsFailure};
use super::mute;
use crate::events::config::EventsConfig;

/// Une coupure rendue par ce module — `Exposes` de ./preferences.sdd.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct MuteView {
    /// Clé primaire de la ligne.
    pub id: i32,
    /// Type qualifié coupé.
    pub kind: String,
    /// Portée coupée ; `None` : toutes les portées (ligne de portée vide).
    pub scope: Option<String>,
}

/// Un type notifiable du catalogue — `Exposes` de ./preferences.sdd.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct KindView {
    /// Nom qualifié du type.
    pub name: String,
    /// Description consignée à l'enregistrement (`../events/config.rs`).
    pub description: String,
}

/// Projection d'une ligne de ./mute.rs vers la vue rendue : la chaîne vide de `scope`
/// vaut « toutes les portées » et est rendue `None`.
impl From<mute::Model> for MuteView {
    fn from(modele: mute::Model) -> Self {
        Self {
            id: modele.id,
            kind: modele.kind,
            scope: if modele.scope.is_empty() {
                None
            } else {
                Some(modele.scope)
            },
        }
    }
}

/// Couture de [`list_kinds`], configuration en paramètre (patron de `notify_for_event` de
/// ./consumer.rs) : `None` vaut « cellule d'`events` jamais posée » — erreur typée, aucun
/// catalogue implicite.
pub(crate) fn list_kinds_with(events: Option<&EventsConfig>) -> Result<Vec<KindView>, NotificationsError> {
    let Some(configuration) = events else {
        return Err(NotificationsError::NotConfigured);
    };
    Ok(configuration
        .kinds()
        .notifiable()
        .into_iter()
        .map(|(name, description)| KindView {
            name: name.to_string(),
            description: description.to_string(),
        })
        .collect())
}

/// Le catalogue des types notifiables — `Must` de ./preferences.sdd : les seuls types qui ont
/// une règle d'audience, avec leur description, par nom croissant (`list_kinds_with` sous la
/// cellule d'`events`).
///
/// # Errors
///
/// [`NotificationsError::NotConfigured`] (`MRD-NOTIFICATIONS-005`) sans configuration d'`events`.
pub fn list_kinds() -> Result<Vec<KindView>, NotificationsError> {
    list_kinds_with(crate::events::config::current().ok())
}

/// Les coupures de `user_id` et elles seules, par `id` croissant (`Must` de ./preferences.sdd),
/// rendues par [`MuteView`] : la chaîne vide de `scope` y devient `None`.
///
/// # Errors
///
/// [`NotificationsFailure::Db`] sur toute erreur de base.
pub async fn list_mutes(
    db: &DatabaseConnection,
    user_id: i32,
) -> Result<Vec<MuteView>, NotificationsFailure> {
    let lignes = mute::Entity::find()
        .filter(mute::Column::UserId.eq(user_id))
        .order_by(mute::Column::Id, Order::Asc)
        .all(db)
        .await?;
    Ok(lignes.into_iter().map(MuteView::from).collect())
}

/// Couture de [`add_mute`], configuration en paramètre — l'ordre de validation exact du `Must`
/// de ./preferences.sdd : configuration (`005`), type notifiable au sens du catalogue (`001`),
/// portée fournie non vide, acceptée par `validate_scope` et sans `/` final (`002`). Rien n'est
/// écrit si une validation échoue. Idempotente : une coupure identique (même triplet stocké)
/// rend la ligne existante, sans seconde écriture.
pub(crate) async fn add_mute_with(
    events: Option<&EventsConfig>,
    db: &DatabaseConnection,
    user_id: i32,
    kind: &str,
    scope: Option<&str>,
) -> Result<MuteView, NotificationsFailure> {
    let Some(configuration) = events else {
        return Err(NotificationsError::NotConfigured.into());
    };
    if configuration.kinds().audience(kind).is_none() {
        return Err(NotificationsError::UnknownKind.into());
    }
    let scope_stockee = match scope {
        None => String::new(),
        Some(portee) => {
            if portee.is_empty() || portee.ends_with('/') {
                return Err(NotificationsError::InvalidScope.into());
            }
            crate::events::model::validate_scope(portee).map_err(|_| NotificationsError::InvalidScope)?;
            portee.to_string()
        }
    };
    let existante = mute::Entity::find()
        .filter(mute::Column::UserId.eq(user_id))
        .filter(mute::Column::Kind.eq(kind))
        .filter(mute::Column::Scope.eq(scope_stockee.as_str()))
        .one(db)
        .await?;
    if let Some(ligne) = existante {
        return Ok(ligne.into());
    }
    let inseree = mute::ActiveModel {
        id: NotSet,
        user_id: Set(user_id),
        kind: Set(kind.to_string()),
        scope: Set(scope_stockee),
    }
    .insert(db)
    .await?;
    Ok(inseree.into())
}

/// Ajoute la coupure de `user_id`, ou rend la ligne existante si la même coupure est déjà là
/// (`Must` de ./preferences.sdd) — la cellule d'`events` est lue ici, puis déléguée à
/// [`add_mute_with`].
///
/// # Errors
///
/// [`NotificationsError::NotConfigured`] (`MRD-NOTIFICATIONS-005`) sans configuration d'`events`,
/// [`NotificationsError::UnknownKind`] (`MRD-NOTIFICATIONS-001`) pour un type non notifiable,
/// [`NotificationsError::InvalidScope`] (`MRD-NOTIFICATIONS-002`) pour une portée invalide, dans
/// cet ordre ; [`NotificationsFailure::Db`] sur toute erreur de base.
pub async fn add_mute(
    db: &DatabaseConnection,
    user_id: i32,
    kind: &str,
    scope: Option<&str>,
) -> Result<MuteView, NotificationsFailure> {
    add_mute_with(crate::events::config::current().ok(), db, user_id, kind, scope).await
}

/// Retire la coupure `id` de `user_id` (`Must` de ./preferences.sdd) : un `id` absent ou celui
/// d'un autre utilisateur rend `NotFound` sans distinction ; le retrait ne dépend d'aucune
/// configuration — un type qui n'est plus déclaré se retire pareil.
///
/// # Errors
///
/// [`NotificationsError::NotFound`] (`MRD-NOTIFICATIONS-003`) si aucune ligne de `user_id` ne
/// porte cet `id` ; [`NotificationsFailure::Db`] sur toute erreur de base.
pub async fn remove_mute(db: &DatabaseConnection, user_id: i32, id: i32) -> Result<(), NotificationsFailure> {
    let resultat = mute::Entity::delete_many()
        .filter(mute::Column::UserId.eq(user_id))
        .filter(mute::Column::Id.eq(id))
        .exec(db)
        .await?;
    if resultat.rows_affected == 0 {
        return Err(NotificationsError::NotFound.into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::KindView;
    use super::MuteView;
    use super::add_mute;
    use super::add_mute_with;
    use super::list_kinds;
    use super::list_kinds_with;
    use super::list_mutes;
    use super::remove_mute;
    use crate::events::audience::Audience;
    use crate::events::config::EventKinds;
    use crate::events::config::EventsConfig;
    use crate::migration::Migrator;
    use crate::notifications::error::{NotificationsError, NotificationsFailure};
    use crate::notifications::mute;
    use sea_orm::ActiveModelTrait as _;
    use sea_orm::ActiveValue::{NotSet, Set};
    use sea_orm::ConnectOptions;
    use sea_orm::Database;
    use sea_orm::DatabaseConnection;
    use sea_orm::EntityTrait as _;
    use sea_orm::QueryOrder as _;
    use sea_orm_migration::MigratorTrait as _;
    use std::sync::Arc;

    // ── Banc ─────────────────────────────────────────────────────────────────────────
    //
    // SQLite en mémoire monté par le `Migrator` de la crate (la table `miryad_notification_mutes`
    // y est posée depuis la case N3), une seule connexion — patron de ./consumer.rs. La
    // configuration d'`events` arrive en paramètre des coutures (la cellule `OnceLock` du
    // processus reste vierge) ; les fonctions publiques, elles, lisent la cellule — jamais posée
    // dans ce binaire, c'est la preuve du `005` de délégation.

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

    /// Règle d'audience factice sans comportement observable ici : seule sa présence compte,
    /// le catalogue ne teste pas l'audience elle-même (patron de ./consumer.rs).
    struct RegleFixe;

    #[async_trait::async_trait]
    impl Audience for RegleFixe {
        async fn members(
            &self,
            _db: &DatabaseConnection,
            _event: &crate::events::Event,
        ) -> Result<Vec<i32>, sea_orm::DbErr> {
            Ok(Vec::new())
        }
    }

    /// Configuration d'`events` déclarant `b.audible` et `a.audible` avec règle (dans cet ordre
    /// d'enregistrement, pour que l'ordre de rendu prouve le tri) et `c.muet` sans règle.
    fn config_avec_types() -> EventsConfig {
        let mut kinds = EventKinds::default();
        kinds
            .register_with_audience(
                "b.audible",
                "règle de b",
                Arc::new(RegleFixe) as Arc<dyn Audience>,
            )
            .expect("le type de test est dans la grammaire de ../events/model.sdd");
        kinds
            .register_with_audience(
                "a.audible",
                "règle de a",
                Arc::new(RegleFixe) as Arc<dyn Audience>,
            )
            .expect("le second type de test est dans la grammaire de ../events/model.sdd");
        kinds
            .register("c.muet", "sans règle")
            .expect("le type sans règle est dans la grammaire de ../events/model.sdd");
        EventsConfig::new(kinds)
    }

    /// Le code `MRD-NOTIFICATIONS-NNN` d'un rendu attendu en échec `Invalid` ; panique sinon.
    fn code_du_rendu(rendu: &Result<impl std::fmt::Debug, NotificationsFailure>) -> &'static str {
        match rendu {
            Ok(valeur) => panic!("un échec était attendu, rendu : {valeur:?}"),
            Err(NotificationsFailure::Invalid(err)) => err.code(),
            Err(NotificationsFailure::Db(err)) => {
                panic!("un DbErr n'était attendu par aucun scénario : {err}")
            }
        }
    }

    /// Les coupures persistées, par `id` croissant (relues par l'entité, pas par la vue testée).
    async fn coupures_persistees(db: &DatabaseConnection) -> Vec<mute::Model> {
        mute::Entity::find()
            .order_by(mute::Column::Id, sea_orm::Order::Asc)
            .all(db)
            .await
            .expect("la lecture des coupures réussit")
    }

    // ── Scénarios ──

    /// Scenario « le catalogue ne montre que les types notifiables » : `b.audible` et
    /// `a.audible` avec règle, `c.muet` sans règle — `list_kinds_with` rend `a.audible` puis
    /// `b.audible` avec leurs descriptions (tri prouvé par l'ordre d'enregistrement inverse),
    /// puis sans configuration rend `005`.
    #[test]
    fn scenario_le_catalogue_ne_montre_que_les_types_notifiables() {
        let rendu = list_kinds_with(Some(&config_avec_types()));
        assert_eq!(
            rendu,
            Ok(vec![
                KindView {
                    name: "a.audible".to_string(),
                    description: "règle de a".to_string(),
                },
                KindView {
                    name: "b.audible".to_string(),
                    description: "règle de b".to_string(),
                },
            ]),
            "`a.audible` puis `b.audible` avec leurs descriptions, jamais `c.muet`"
        );
        let rendu = list_kinds_with(None);
        let err = rendu.expect_err("sans configuration, le catalogue est une erreur typée");
        assert_eq!(err, NotificationsError::NotConfigured, "{err}");
        assert_eq!(err.code(), "MRD-NOTIFICATIONS-005");
    }

    /// Scenario « une coupure invalide n'écrit rien » : aucune configuration (`005`), le type
    /// sans règle puis un type inconnu (`001` chacun), puis les portées vide, `a/`, de 256
    /// octets et à caractère de contrôle (quatre `002`) — et la table reste vide.
    #[tokio::test]
    async fn scenario_une_coupure_invalide_n_ecrit_rien() {
        let db = db_migree().await;
        let config = config_avec_types();
        let rendu = add_mute_with(None, &db, 11, "a.audible", None).await;
        assert_eq!(
            code_du_rendu(&rendu),
            "MRD-NOTIFICATIONS-005",
            "aucune configuration d'abord"
        );
        let rendu = add_mute_with(Some(&config), &db, 11, "c.muet", None).await;
        assert_eq!(
            code_du_rendu(&rendu),
            "MRD-NOTIFICATIONS-001",
            "un type sans règle n'est pas notifiable"
        );
        let rendu = add_mute_with(Some(&config), &db, 11, "inconnu.type", None).await;
        assert_eq!(
            code_du_rendu(&rendu),
            "MRD-NOTIFICATIONS-001",
            "un type inconnu n'est pas notifiable"
        );
        let portee_trop_longue = "s".repeat(256);
        let portee_de_controle = "a\u{7}b";
        for portee in ["a/", portee_trop_longue.as_str(), portee_de_controle] {
            let rendu = add_mute_with(Some(&config), &db, 11, "a.audible", Some(portee)).await;
            assert_eq!(
                code_du_rendu(&rendu),
                "MRD-NOTIFICATIONS-002",
                "la portée {portee:?} est invalide"
            );
        }
        // La portée vide est le premier des quatre `002` (la liste bouclée ci-dessus
        // commence par `a/` pour des raisons de formatage ; celui-ci est explicite).
        let rendu = add_mute_with(Some(&config), &db, 11, "a.audible", Some("")).await;
        assert_eq!(
            code_du_rendu(&rendu),
            "MRD-NOTIFICATIONS-002",
            "la portée vide est invalide quand elle est fournie"
        );
        assert!(
            coupures_persistees(&db).await.is_empty(),
            "aucune validation échouée n'a rien écrit"
        );
    }

    /// Scenario « couper deux fois ne crée qu'une ligne » : la même coupure avec portée,
    /// ajoutée deux fois, rend le même `id` ; idem sans portée — la table porte deux lignes et
    /// la portée absente est rendue `None`, `list_mutes` les rend par `id` croissant.
    #[tokio::test]
    async fn scenario_couper_deux_fois_ne_cree_qu_une_ligne() {
        let db = db_migree().await;
        let config = config_avec_types();
        let premiere = add_mute_with(Some(&config), &db, 11, "a.audible", Some("feeds/1"))
            .await
            .expect("la première coupure avec portée s'ajoute");
        assert_eq!(
            premiere.scope.as_deref(),
            Some("feeds/1"),
            "la portée fournie est rendue"
        );
        let reprise = add_mute_with(Some(&config), &db, 11, "a.audible", Some("feeds/1"))
            .await
            .expect("la coupure identique est retrouvée");
        assert_eq!(premiere.id, reprise.id, "la paire avec portée rend le même id");
        let sans = add_mute_with(Some(&config), &db, 11, "a.audible", None)
            .await
            .expect("la coupure sans portée s'ajoute");
        let reprise_sans = add_mute_with(Some(&config), &db, 11, "a.audible", None)
            .await
            .expect("la coupure identique sans portée est retrouvée");
        assert_eq!(sans.id, reprise_sans.id, "la paire sans portée rend le même id");
        assert_eq!(sans.scope, None, "la portée absente est rendue None");
        let lignes = coupures_persistees(&db).await;
        assert_eq!(lignes.len(), 2, "deux lignes seulement : {lignes:?}");
        assert!(
            lignes.iter().any(|ligne| ligne.scope.is_empty()),
            "la portée absente est stockée vide : {lignes:?}"
        );
        let vues = list_mutes(&db, 11).await.expect("la liste réussit");
        assert_eq!(
            vues,
            vec![
                MuteView {
                    id: premiere.id,
                    kind: "a.audible".to_string(),
                    scope: Some("feeds/1".to_string()),
                },
                MuteView {
                    id: sans.id,
                    kind: "a.audible".to_string(),
                    scope: None,
                },
            ],
            "`list_mutes` rend les deux vues par id croissant"
        );
    }

    /// Scenario « chacun ne gère que ses coupures » : `ben` (12) a une coupure ; `ana` (11)
    /// liste vide, retirer celle de `ben` rend `NotFound` (`003`) — comme un `id` absent — et
    /// la ligne de `ben` reste.
    #[tokio::test]
    async fn scenario_chacun_ne_gere_que_ses_coupures() {
        let db = db_migree().await;
        let config = config_avec_types();
        let coupure = add_mute_with(Some(&config), &db, 12, "a.audible", None)
            .await
            .expect("la coupure de ben s'ajoute");
        let vues = list_mutes(&db, 11).await.expect("la liste d'ana réussit");
        assert!(vues.is_empty(), "ana ne voit que ses coupures : {vues:?}");
        let rendu = remove_mute(&db, 11, coupure.id).await;
        assert_eq!(
            code_du_rendu(&rendu),
            "MRD-NOTIFICATIONS-003",
            "retirer la coupure d'autrui est `NotFound`, sans distinction"
        );
        let rendu = remove_mute(&db, 11, 999_999).await;
        assert_eq!(
            code_du_rendu(&rendu),
            "MRD-NOTIFICATIONS-003",
            "un id absent rend le même `NotFound`"
        );
        let lignes = coupures_persistees(&db).await;
        assert_eq!(lignes.len(), 1, "la ligne de ben est restée : {lignes:?}");
        let vues = list_mutes(&db, 12).await.expect("la liste de ben réussit");
        assert_eq!(vues, vec![coupure], "ben retrouve sa coupure inchangée");
    }

    /// Scenario « une coupure d'un type disparu se retire » : la coupure est insérée par
    /// l'entité d'un type qu'aucune configuration ne déclare (la cellule reste vierge) ;
    /// `remove_mute` par son auteur réussit et la ligne a disparu.
    #[tokio::test]
    async fn scenario_une_coupure_d_un_type_disparu_se_retire() {
        let db = db_migree().await;
        let inseree = mute::ActiveModel {
            id: NotSet,
            user_id: Set(11),
            kind: Set("ancien.type".to_string()),
            scope: Set(String::new()),
        }
        .insert(&db)
        .await
        .expect("la coupure d'un type non déclaré s'insère par l'entité");
        remove_mute(&db, 11, inseree.id)
            .await
            .expect("le retrait réussit même si le type n'est plus déclaré");
        assert!(coupures_persistees(&db).await.is_empty(), "la ligne a disparu");
    }

    /// `Exposes` sur les surfaces publiques : la délégation lit la cellule d'`events` — jamais
    /// posée dans ce binaire — et rend `005`, sans toucher la base pour le catalogue.
    #[tokio::test]
    async fn fonctions_publiques_sans_configuration_rendent_005() {
        let rendu = list_kinds();
        let err = rendu.expect_err("la cellule n'est jamais posée dans ce binaire");
        assert_eq!(err, NotificationsError::NotConfigured, "{err}");
        assert_eq!(err.code(), "MRD-NOTIFICATIONS-005");
        let db = db_migree().await;
        let rendu = add_mute(&db, 11, "a.audible", None).await;
        assert_eq!(
            code_du_rendu(&rendu),
            "MRD-NOTIFICATIONS-005",
            "`add_mute` délègue avec la cellule lue, ici absente"
        );
        assert!(
            coupures_persistees(&db).await.is_empty(),
            "rien n'est écrit sans configuration"
        );
    }

    /// `Exposes` : `MuteView` et `KindView` portent `serde::Serialize` avec les champs dits —
    /// `scope` rendu `null` quand la coupure couvre toutes les portées.
    #[test]
    fn les_vues_se_serialisent_comme_dit() {
        assert_eq!(
            serde_json::to_value(MuteView {
                id: 3,
                kind: "a.audible".to_string(),
                scope: None,
            })
            .expect("la vue se sérialise"),
            serde_json::json!({"id": 3, "kind": "a.audible", "scope": null}),
            "`scope` absent est rendu `null`"
        );
        assert_eq!(
            serde_json::to_value(KindView {
                name: "a.audible".to_string(),
                description: "règle de a".to_string(),
            })
            .expect("la vue se sérialise"),
            serde_json::json!({"name": "a.audible", "description": "règle de a"}),
            "le catalogue porte nom et description"
        );
    }
}
