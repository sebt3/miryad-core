//! Lecture des entrées et de leur état personnel (`./entries.sdd`, DSD `miryad-core/feeds`
//! `FR-2`, `FR-3`, `FR-8`) : les fonctions que `./rest.sdd`, `./mcp.sdd` et `./host.sdd`
//! exposent. L'appartenance à un abonnement est la **seule** règle d'accès.
//!
//! Périmètre de la case F12 : la lecture seule — [`list_entries`] et [`get_entry`]. L'état en
//! écriture — `set_entry_state` et `mark_all_read` (case F13 de ./entries.sdd) — n'est pas
//! encore implémenté ici.

use sea_orm::ColumnTrait as _;
use sea_orm::EntityTrait as _;
use sea_orm::ExprTrait as _;
use sea_orm::Order;
use sea_orm::PaginatorTrait as _;
use sea_orm::QueryFilter as _;
use sea_orm::QueryOrder as _;
use sea_orm::sea_query::Expr;
use sea_orm::sea_query::SelectStatement;
use sea_orm::sea_query::SimpleExpr;

use super::config::FeedsService;
use super::entity::{entry, state, subscription};
use super::error::{FeedsError, FeedsFailure};
use crate::query::{PagedResult, Pagination};

/// Entrée telle qu'une liste la rend (`./entries.sdd`, `Exposes`) : les colonnes de la ligne
/// d'entrée hors `content` (`Must not` : jamais de contenu dans une liste), augmentées de
/// l'état **de l'appelant** — `read_at` et `liked_at` gauches-joints depuis la table des états.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct EntryItem {
    /// Identifiant de la ligne d'entrée (`big_integer`).
    pub id: i64,
    /// Flux dont est issue l'entrée.
    pub feed_id: i32,
    /// Titre de l'entrée.
    pub title: Option<String>,
    /// Lien canonique de l'entrée.
    pub link: Option<String>,
    /// Auteur déclaré.
    pub author: Option<String>,
    /// Résumé de l'entrée.
    pub summary: Option<String>,
    /// Publication déclarée par le flux.
    pub published_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Mise à jour déclarée par le flux.
    pub updated_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Horodatage de la récupération qui a produit la ligne.
    pub fetched_at: chrono::DateTime<chrono::Utc>,
    /// Lecture par l'appelant — `None` s'il n'a pas lu (ou n'a pas de ligne d'état).
    pub read_at: Option<chrono::DateTime<chrono::Utc>>,
    /// « Aimé » par l'appelant — `None` sinon.
    pub liked_at: Option<chrono::DateTime<chrono::Utc>>,
}

/// Entrée telle que le détail la rend (`./entries.sdd`, `Exposes`) : l'`EntryItem` aplati à la
/// sérialisation plus le `content` complet. L'état rendu est celui de l'appelant.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct EntryDetail {
    /// L'entrée et l'état de l'appelant, aplatis au même niveau que `content`.
    #[serde(flatten)]
    pub entry: EntryItem,
    /// Corps complet de l'entrée — rendu ici, jamais dans une liste.
    pub content: Option<String>,
}

/// Filtres de liste cumulatifs (`./entries.sdd`, `Exposes`) : restreindre au flux, aux non
/// lues, aux aimées — tous appliqués en base, jamais en mémoire.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct EntryFilter {
    /// Restreindre à ce flux — un flux non suivi rend une page vide.
    pub feed_id: Option<i32>,
    /// Ne garder que les entrées sans `read_at` pour l'appelant.
    pub unread_only: bool,
    /// Ne garder que les entrées avec `liked_at` pour l'appelant.
    pub liked_only: bool,
}

/// Sous-requête corrélée « le flux de la ligne d'entrée est suivi par `user_id` » (`Must` de
/// ./entries.sdd : l'abonnement est la seule règle d'accès). Patron des `EXISTS` corrélés de
/// ./subscriptions.rs (`non_lues`).
fn abonnements_de(user_id: i32) -> SelectStatement {
    let mut sous_requete = SelectStatement::new();
    sous_requete
        .expr(Expr::val(1))
        .from(subscription::Entity)
        .and_where(Expr::col((subscription::Entity, subscription::Column::UserId)).eq(user_id))
        .and_where(
            Expr::col((subscription::Entity, subscription::Column::FeedId))
                .equals((entry::Entity, entry::Column::FeedId)),
        );
    sous_requete
}

/// Sous-requête corrélée « l'état de `user_id` sur la ligne d'entrée a `colonne` posée ».
/// `unread_only` l'emploie niée (`NOT EXISTS` : pas de ligne d'état vaut entrée non lue),
/// `liked_only` directe. Une seule ligne d'état par (`user_id`, `entrée`) (clé primaire de
/// ./entity.rs) : les deux formes excluent tout doublement de ligne.
fn etat_drapeau_pose(user_id: i32, colonne: state::Column) -> SelectStatement {
    let mut sous_requete = SelectStatement::new();
    sous_requete
        .expr(Expr::val(1))
        .from(state::Entity)
        .and_where(Expr::col((state::Entity, state::Column::UserId)).eq(user_id))
        .and_where(
            Expr::col((state::Entity, state::Column::EntryId)).equals((entry::Entity, entry::Column::Id)),
        )
        .and_where(Expr::col((state::Entity, colonne)).is_not_null());
    sous_requete
}

/// L'`EntryItem` d'une ligne d'entrée et de l'état — éventuel — de l'appelant.
fn item_de(ligne: entry::Model, etat: Option<&state::Model>) -> EntryItem {
    EntryItem {
        id: ligne.id,
        feed_id: ligne.feed_id,
        title: ligne.title,
        link: ligne.link,
        author: ligne.author,
        summary: ligne.summary,
        published_at: ligne.published_at,
        updated_at: ligne.updated_at,
        fetched_at: ligne.fetched_at,
        read_at: etat.and_then(|etat| etat.read_at),
        liked_at: etat.and_then(|etat| etat.liked_at),
    }
}

/// Les états de `user_id` sur ces entrées, en une requête (les listes ne chargent jamais
/// toutes les entrées d'un utilisateur, `Must not` de ./entries.sdd).
async fn etats_de_l_appelant<C: sea_orm::ConnectionTrait>(
    db: &C,
    user_id: i32,
    identifiants: Vec<i64>,
) -> Result<Vec<state::Model>, FeedsFailure> {
    if identifiants.is_empty() {
        return Ok(Vec::new());
    }
    Ok(state::Entity::find()
        .filter(
            state::Column::UserId
                .eq(user_id)
                .and(state::Column::EntryId.is_in(identifiants)),
        )
        .all(db)
        .await?)
}

/// Lister les entrées des flux suivis par `user_id`, par `id` décroissant, filtres cumulatifs
/// appliqués en base, paginée selon `/src/query.sdd` (`./entries.sdd`, `Exposes`) :
/// `total_items` compte la sélection, pas la table. Aucune entrée d'un flux non suivi
/// n'entre dans la sélection ni dans le compte ; `content` n'est jamais rendu ici
/// (`Must not`).
///
/// # Errors
///
/// Tout `DbErr` nu par [`FeedsFailure::Db`].
pub async fn list_entries(
    service: &FeedsService,
    user_id: i32,
    filter: &EntryFilter,
    pagination: Pagination,
) -> Result<PagedResult<EntryItem>, FeedsFailure> {
    let db = service.db();
    let mut select = entry::Entity::find().filter(SimpleExpr::exists(abonnements_de(user_id)));
    if let Some(feed_id) = filter.feed_id {
        select = select.filter(entry::Column::FeedId.eq(feed_id));
    }
    if filter.unread_only {
        select = select.filter(SimpleExpr::not_exists(etat_drapeau_pose(
            user_id,
            state::Column::ReadAt,
        )));
    }
    if filter.liked_only {
        select = select.filter(SimpleExpr::exists(etat_drapeau_pose(
            user_id,
            state::Column::LikedAt,
        )));
    }
    let select = select.order_by(entry::Column::Id, Order::Desc);
    let paginator = select.paginate(db, pagination.per_page);
    let totaux = paginator.num_items_and_pages().await?;
    let lignes = paginator.fetch_page(pagination.page.saturating_sub(1)).await?;
    let identifiants: Vec<i64> = lignes.iter().map(|ligne| ligne.id).collect();
    let etats = etats_de_l_appelant(db, user_id, identifiants).await?;
    let items = lignes
        .into_iter()
        .map(|ligne| {
            let etat = etats.iter().find(|etat| etat.entry_id == ligne.id);
            item_de(ligne, etat)
        })
        .collect();
    Ok(PagedResult {
        items,
        page: pagination.page,
        per_page: pagination.per_page,
        total_items: totaux.number_of_items,
        total_pages: totaux.number_of_pages,
    })
}

/// Le détail d'une entrée (`./entries.sdd`, `Exposes`) : le contenu complet et l'état de
/// l'appelant. Entrée absente ou d'un flux non suivi : `NotFound` sans distinction (`Must`) —
/// la sélection même de la requête porte la règle d'accès.
///
/// # Errors
///
/// [`FeedsError::NotFound`] (`MRD-FEEDS-003`) si l'entrée n'existe pas ou n'appartient à
/// aucun flux suivi par `user_id` ; tout `DbErr` nu par [`FeedsFailure::Db`].
pub async fn get_entry(
    service: &FeedsService,
    user_id: i32,
    entry_id: i64,
) -> Result<EntryDetail, FeedsFailure> {
    let db = service.db();
    let Some(ligne) = entry::Entity::find()
        .filter(entry::Column::Id.eq(entry_id))
        .filter(SimpleExpr::exists(abonnements_de(user_id)))
        .one(db)
        .await?
    else {
        tracing::debug!("feeds get_entry: entree absente ou flux non suivi");
        return Err(FeedsError::NotFound.into());
    };
    let etat = state::Entity::find()
        .filter(
            state::Column::UserId
                .eq(user_id)
                .and(state::Column::EntryId.eq(entry_id)),
        )
        .one(db)
        .await?;
    let content = ligne.content.clone();
    Ok(EntryDetail {
        entry: item_de(ligne, etat.as_ref()),
        content,
    })
}

#[cfg(test)]
mod tests {
    use super::{EntryFilter, EntryItem, get_entry, list_entries};
    use crate::feeds::config::{FeedsLimits, FeedsService};
    use crate::feeds::entity::{entry, feed, state, subscription};
    use crate::feeds::error::FeedsFailure;
    use crate::feeds::fetch::Resolver;
    use crate::feeds::policy::FeedsNetPolicy;
    use crate::migration::Migrator;
    use crate::query::{PagedResult, Pagination};
    use crate::users::user;
    use async_trait::async_trait;
    use sea_orm::ActiveModelTrait as _;
    use sea_orm::ActiveValue::{NotSet, Set};
    use sea_orm::ConnectOptions;
    use sea_orm::Database;
    use sea_orm::DatabaseConnection;
    use sea_orm::EntityTrait as _;
    use sea_orm::PaginatorTrait as _;
    use sea_orm_migration::MigratorTrait as _;
    use std::net::{IpAddr, Ipv4Addr};
    use std::sync::Arc;

    // ── Banc ─────────────────────────────────────────────────────────────────────────
    //
    // SQLite en mémoire monté par le `Migrator` de la crate (les tables `miryad_feeds*` y
    // sont chaînées), une seule connexion (patron de ./entity.rs et ./subscriptions.rs).
    // Les abonnés sont de vraies lignes `miryad_users` ; flux, abonnements, entrées et états
    // sont insérés par les entités de ./entity.rs, sans passer par `subscribe`.

    /// Base SQLite en mémoire migrée, une seule connexion.
    async fn base() -> DatabaseConnection {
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

    /// Ligne `miryad_users` de fixture, rend son `id`.
    async fn utilisateur(db: &DatabaseConnection, sujet: &str) -> i32 {
        user::ActiveModel {
            id: NotSet,
            subject: Set(sujet.to_string()),
            email: Set(None),
            display_name: Set(None),
            created_at: Set(chrono::Utc::now()),
        }
        .insert(db)
        .await
        .expect("l'utilisateur de fixture s'insère")
        .id
    }

    /// Flux inséré par l'entité (patron de ./subscriptions.rs).
    async fn inserer_flux(db: &DatabaseConnection, url: &str) -> feed::Model {
        feed::ActiveModel {
            id: NotSet,
            url_hash: Set(format!("hash-{url}")),
            url: Set(url.to_string()),
            title: Set(Some("Titre".to_string())),
            etag: Set(None),
            last_modified: Set(None),
            last_fetched_at: Set(Some(chrono::Utc::now())),
            last_success_at: Set(Some(chrono::Utc::now())),
            next_fetch_at: Set(chrono::Utc::now()),
            created_at: Set(chrono::Utc::now()),
            failure_count: Set(0),
        }
        .insert(db)
        .await
        .expect("le flux de fixture s'insère")
    }

    /// Abonnement inséré par l'entité.
    async fn abonner(db: &DatabaseConnection, user_id: i32, feed_id: i32) {
        subscription::ActiveModel {
            id: NotSet,
            user_id: Set(user_id),
            feed_id: Set(feed_id),
            created_at: Set(chrono::Utc::now()),
        }
        .insert(db)
        .await
        .expect("l'abonnement de fixture s'insère");
    }

    /// Entrée insérée par l'entité, identité `{identite}`, contenu optionnel.
    async fn inserer_entree(
        db: &DatabaseConnection,
        feed_id: i32,
        identite: &str,
        content: Option<&str>,
    ) -> entry::Model {
        entry::ActiveModel {
            id: NotSet,
            feed_id: Set(feed_id),
            identity: Set(identite.to_string()),
            title: Set(Some(format!("Entrée {identite}"))),
            link: Set(None),
            summary: Set(None),
            content: Set(content.map(str::to_string)),
            author: Set(None),
            published_at: Set(None),
            updated_at: Set(None),
            fetched_at: Set(chrono::Utc::now()),
        }
        .insert(db)
        .await
        .expect("l'entrée de fixture s'insère")
    }

    /// État « lu » inséré par l'entité (`read_at` posé, `liked_at` absent).
    async fn marquer_lu(db: &DatabaseConnection, user_id: i32, entree_id: i64) {
        state::ActiveModel {
            user_id: Set(user_id),
            entry_id: Set(entree_id),
            read_at: Set(Some(chrono::Utc::now())),
            liked_at: Set(None),
        }
        .insert(db)
        .await
        .expect("l'état lu de fixture s'insère");
    }

    /// État « aimé » inséré par l'entité (`liked_at` posé, `read_at` absent).
    async fn marquer_aime(db: &DatabaseConnection, user_id: i32, entree_id: i64) {
        state::ActiveModel {
            user_id: Set(user_id),
            entry_id: Set(entree_id),
            read_at: Set(None),
            liked_at: Set(Some(chrono::Utc::now())),
        }
        .insert(db)
        .await
        .expect("l'état aimé de fixture s'insère");
    }

    /// Nombre de lignes de la table des états (assertion « aucune ligne d'état »).
    async fn compter_etats(db: &DatabaseConnection) -> u64 {
        state::Entity::find()
            .count(db)
            .await
            .expect("le comptage des états réussit")
    }

    /// Résolveur de test inutile ici : `fetch` n'est jamais appelé par la lecture.
    struct Inutile;
    #[async_trait]
    impl Resolver for Inutile {
        async fn resolve(&self, _host: &str, _port: u16) -> std::io::Result<Vec<IpAddr>> {
            Ok(vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        }
    }

    /// Service de test : aucune requête réseau dans ce module de lecture, environnement vide.
    fn service(db: DatabaseConnection) -> FeedsService {
        FeedsService::with_lookup(
            db,
            FeedsNetPolicy::default(),
            FeedsLimits::default(),
            |_| None,
            Arc::new(Inutile),
        )
        .expect("le service de test se construit")
    }

    /// Identifiants d'une page, dans l'ordre rendu.
    fn ids(page: &PagedResult<EntryItem>) -> Vec<i64> {
        page.items.iter().map(|item| item.id).collect()
    }

    /// Code `MRD-FEEDS-NNN` d'un refus attendu (patron de ./subscriptions.rs).
    fn code(refus: &FeedsFailure) -> &'static str {
        match refus {
            FeedsFailure::Invalid(err) => err.code(),
            FeedsFailure::Db(err) => {
                panic!("un refus en code MRD-FEEDS était attendu, pas un DbErr : {err}")
            }
        }
    }

    // ── Scenario « la liste suit les abonnements et les filtres » ────────────────────

    /// `ana` suit deux flux, `ben` un troisième ; une entrée lue et une aimée par `ana`.
    /// Sans filtre : ses seules entrées, par `id` décroissant, sans `content` dans la forme
    /// sérialisée ; par flux ; non lues ; aimées ; le flux de `ben` : page vide.
    #[tokio::test]
    async fn scenario_la_liste_suit_les_abonements_et_les_filtres() {
        let db = base().await;
        let ana = utilisateur(&db, "ana").await;
        let ben = utilisateur(&db, "ben").await;
        let flux_ana_1 = inserer_flux(&db, "https://exemple.org/ana-1.xml").await;
        let flux_ana_2 = inserer_flux(&db, "https://exemple.org/ana-2.xml").await;
        let flux_ben = inserer_flux(&db, "https://exemple.org/ben.xml").await;
        abonner(&db, ana, flux_ana_1.id).await;
        abonner(&db, ana, flux_ana_2.id).await;
        abonner(&db, ben, flux_ben.id).await;
        let e1 = inserer_entree(&db, flux_ana_1.id, "e1", None).await;
        let e2 = inserer_entree(&db, flux_ana_1.id, "e2", None).await;
        let e3 = inserer_entree(&db, flux_ana_2.id, "e3", None).await;
        inserer_entree(&db, flux_ben.id, "e4", None).await;
        marquer_lu(&db, ana, e1.id).await;
        marquer_aime(&db, ana, e2.id).await;
        let service = service(db.clone());

        let page = list_entries(
            &service,
            ana,
            &EntryFilter::default(),
            Pagination::from_raw(None, None),
        )
        .await
        .expect("la liste d'ana réussit");
        assert_eq!(
            ids(&page),
            vec![e3.id, e2.id, e1.id],
            "ses seules entrées, id décroissant"
        );
        assert_eq!(page.total_items, 3, "les entrées du flux de ben ne comptent pas");
        let rendu = serde_json::to_string(&page.items).expect("la page se sérialise");
        assert!(
            !rendu.contains("content"),
            "une liste ne rend jamais de content : {rendu}"
        );

        let par_flux = list_entries(
            &service,
            ana,
            &EntryFilter {
                feed_id: Some(flux_ana_2.id),
                ..Default::default()
            },
            Pagination::from_raw(None, None),
        )
        .await
        .expect("la liste par flux réussit");
        assert_eq!(ids(&par_flux), vec![e3.id]);

        let non_lues = list_entries(
            &service,
            ana,
            &EntryFilter {
                feed_id: None,
                unread_only: true,
                liked_only: false,
            },
            Pagination::from_raw(None, None),
        )
        .await
        .expect("la liste des non lues réussit");
        assert_eq!(ids(&non_lues), vec![e3.id, e2.id], "e1 est lue par ana");

        let aimees = list_entries(
            &service,
            ana,
            &EntryFilter {
                feed_id: None,
                unread_only: false,
                liked_only: true,
            },
            Pagination::from_raw(None, None),
        )
        .await
        .expect("la liste des aimées réussit");
        assert_eq!(ids(&aimees), vec![e2.id], "seule e2 est aimée");

        let etranger = list_entries(
            &service,
            ana,
            &EntryFilter {
                feed_id: Some(flux_ben.id),
                ..Default::default()
            },
            Pagination::from_raw(None, None),
        )
        .await
        .expect("un flux non suivi rend une page vide, pas une erreur");
        assert!(etranger.items.is_empty(), "ana n'est pas abonnée au flux de ben");
        assert_eq!(etranger.total_items, 0);
    }

    // ── Scenario « la pagination se fait sur la sélection » ──────────────────────────

    /// Cinq non lues et deux lues : la page 2 de taille 2 des non lues rend les troisième et
    /// quatrième par `id` décroissant, `total_items` 5 — le comptage porte sur la sélection
    /// filtrée, pas sur la table.
    #[tokio::test]
    async fn scenario_la_pagination_se_fait_sur_la_selection() {
        let db = base().await;
        let ana = utilisateur(&db, "ana").await;
        let flux = inserer_flux(&db, "https://exemple.org/pages.xml").await;
        abonner(&db, ana, flux.id).await;
        let mut entrees = Vec::new();
        for index in 1..=7 {
            entrees.push(inserer_entree(&db, flux.id, &format!("p{index}"), None).await);
        }
        marquer_lu(&db, ana, entrees[0].id).await;
        marquer_lu(&db, ana, entrees[1].id).await;
        let service = service(db.clone());

        let page = list_entries(
            &service,
            ana,
            &EntryFilter {
                feed_id: None,
                unread_only: true,
                liked_only: false,
            },
            Pagination::from_raw(Some(2), Some(2)),
        )
        .await
        .expect("la page 2 des non lues réussit");
        assert_eq!(
            ids(&page),
            vec![entrees[4].id, entrees[3].id],
            "les troisième et quatrième non lues par id décroissant"
        );
        assert_eq!(
            page.total_items, 5,
            "total_items compte la sélection, pas la table"
        );
        assert_eq!(page.total_pages, 3);
        assert_eq!(page.page, 2);
        assert_eq!(page.per_page, 2);
    }

    // ── Scenario « une entrée étrangère n'existe pas » (moitié lecture) ──────────────

    /// La moitié `get_entry` du Scenario : une entrée d'un flux suivi par `ben` seul et un
    /// identifiant absent rendent tous deux `003`, sans distinction, et la lecture n'écrit
    /// aucune ligne d'état. La moitié `set_entry_state` sera faite en case F13.
    #[tokio::test]
    async fn scenario_une_entree_etrangere_n_existe_pas_en_lecture() {
        let db = base().await;
        let ana = utilisateur(&db, "ana").await;
        let ben = utilisateur(&db, "ben").await;
        let flux_ben = inserer_flux(&db, "https://exemple.org/ben-seul.xml").await;
        abonner(&db, ben, flux_ben.id).await;
        let e = inserer_entree(&db, flux_ben.id, "e-trangere", None).await;
        let service = service(db.clone());

        let refus = get_entry(&service, ana, e.id)
            .await
            .expect_err("une entrée d'un flux non suivi n'existe pas pour ana");
        assert_eq!(code(&refus), "MRD-FEEDS-003", "{refus}");
        let refus = get_entry(&service, ana, 999_999)
            .await
            .expect_err("un identifiant absent rend le même refus, sans distinction");
        assert_eq!(code(&refus), "MRD-FEEDS-003", "{refus}");

        assert_eq!(
            compter_etats(&db).await,
            0,
            "la lecture n'écrit aucune ligne d'état"
        );
        // set_entry_state sur ces mêmes entrées : case F13 de ./entries.sdd.
    }

    // ── Scenario « le détail porte le contenu et l'état de l'appelant » ──────────────

    /// Une entrée avec contenu, lue par `ben`, aimée par `ana` : `ana` y voit son contenu,
    /// son `liked_at` posé et son `read_at` absent — l'état de `ben` ne transparaît nulle
    /// part. À la sérialisation, le détail est aplati : `content` au même niveau que `id`.
    #[tokio::test]
    async fn scenario_le_detail_porte_le_contenu_et_lestat_de_l_appelant() {
        let db = base().await;
        let ana = utilisateur(&db, "ana").await;
        let ben = utilisateur(&db, "ben").await;
        let flux = inserer_flux(&db, "https://exemple.org/detail.xml").await;
        abonner(&db, ana, flux.id).await;
        abonner(&db, ben, flux.id).await;
        let e = inserer_entree(&db, flux.id, "e-detail", Some("<p>corps</p>")).await;
        marquer_lu(&db, ben, e.id).await;
        marquer_aime(&db, ana, e.id).await;
        let service = service(db.clone());

        let detail = get_entry(&service, ana, e.id)
            .await
            .expect("ana lit une entrée de son flux");
        assert_eq!(detail.entry.id, e.id);
        assert_eq!(detail.entry.feed_id, flux.id);
        assert_eq!(
            detail.content.as_deref(),
            Some("<p>corps</p>"),
            "le détail porte le contenu"
        );
        assert!(detail.entry.liked_at.is_some(), "ana a aimée : liked_at posé");
        assert!(
            detail.entry.read_at.is_none(),
            "ana n'a pas lue : read_at absent, malgré la lecture de ben"
        );

        let rendu = serde_json::to_value(&detail).expect("le détail se sérialise");
        assert_eq!(
            rendu.get("content").and_then(serde_json::Value::as_str),
            Some("<p>corps</p>"),
            "content est aplati au niveau racine : {rendu}"
        );
        assert_eq!(
            rendu.get("id").and_then(serde_json::Value::as_i64),
            Some(e.id),
            "entry est aplati : {rendu}"
        );
        assert!(
            rendu.get("entry").is_none(),
            "rien n'est niché sous entry : {rendu}"
        );
    }
}
