//! Lecture des entrées et de leur état personnel (`./entries.sdd`, DSD `miryad-core/feeds`
//! `FR-2`, `FR-3`, `FR-8`) : les fonctions que `./rest.sdd`, `./mcp.sdd` et `./host.sdd`
//! exposent. L'appartenance à un abonnement est la **seule** règle d'accès.
//!
//! Périmètre des cases F12 et F13 : la lecture — [`list_entries`] et [`get_entry`] — et
//! l'état en écriture — [`set_entry_state`] et [`mark_all_read`] (case F13 de ./entries.sdd).
//! La case V4 (amendement 2026-11-29) ajoute sous `embedding` les deux fonctions consommées
//! par la recherche : `subscribed_condition` et `items_by_ids`, sans changer les fonctions
//! publiques ci-dessus.

use sea_orm::ColumnTrait as _;
use sea_orm::ConnectionTrait as _;
use sea_orm::EntityTrait as _;
use sea_orm::ExprTrait as _;
use sea_orm::Order;
use sea_orm::PaginatorTrait as _;
use sea_orm::QueryFilter as _;
use sea_orm::QueryOrder as _;
use sea_orm::sea_query::Expr;
use sea_orm::sea_query::InsertStatement;
use sea_orm::sea_query::OnConflict;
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

/// Changement d'état demandé (`./entries.sdd`, `Exposes`) : `Some(true)` pose la date si
/// absente, `Some(false)` l'efface, `None` ne touche pas à cette colonne (`Must`).
#[derive(Clone, Copy, Debug, Default)]
pub struct EntryStateChange {
    /// Marque « lue » de l'appelant.
    pub read: Option<bool>,
    /// Marque « aimée » de l'appelant.
    pub liked: Option<bool>,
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

/// Marquer l'entrée `entry_id` pour `user_id` (`./entries.sdd`, `Exposes`) : entrée absente ou
/// d'un flux non suivi : `NotFound` sans distinction — la sélection porte la règle d'accès
/// avant toute écriture. Puis la ligne d'état est créée si absente (`INSERT` sur la clé
/// composée, `ON CONFLICT DO NOTHING`) et chaque drapeau demandé met à jour **sa seule
/// colonne** : `Some(true)` pose la date là où elle est `NULL` seulement (jamais de
/// réécriture), `Some(false)` l'efface, `None` n'émet aucun `SET`. Deux écritures concurrentes
/// sur des colonnes différentes se conservent : chaque `UPDATE` ne touche qu'une colonne.
///
/// # Errors
///
/// [`FeedsError::NotFound`] (`MRD-FEEDS-003`) si l'entrée n'existe pas ou n'appartient à
/// aucun flux suivi par `user_id` ; tout `DbErr` nu par [`FeedsFailure::Db`].
pub async fn set_entry_state(
    service: &FeedsService,
    user_id: i32,
    entry_id: i64,
    change: EntryStateChange,
) -> Result<(), FeedsFailure> {
    let db = service.db();
    let accessible = entry::Entity::find()
        .filter(entry::Column::Id.eq(entry_id))
        .filter(SimpleExpr::exists(abonnements_de(user_id)))
        .one(db)
        .await?;
    if accessible.is_none() {
        tracing::debug!("feeds set_entry_state: entree absente ou flux non suivi");
        return Err(FeedsError::NotFound.into());
    }
    let _essai = state::Entity::insert(state::ActiveModel {
        user_id: sea_orm::ActiveValue::Set(user_id),
        entry_id: sea_orm::ActiveValue::Set(entry_id),
        read_at: sea_orm::ActiveValue::Set(None),
        liked_at: sea_orm::ActiveValue::Set(None),
    })
    .on_conflict_do_nothing_on([state::Column::UserId, state::Column::EntryId])
    .exec(db)
    .await?;
    if let Some(lu) = change.read {
        marquer_drapeau(db, user_id, entry_id, state::Column::ReadAt, lu).await?;
    }
    if let Some(aime) = change.liked {
        marquer_drapeau(db, user_id, entry_id, state::Column::LikedAt, aime).await?;
    }
    Ok(())
}

/// Un seul `UPDATE` sur la seule colonne visée de la ligne d'état de (`user_id`, `entry_id`) :
/// `true` pose l'horodatage du jour là où la colonne est `NULL` (`WHERE ... IS NULL` : une
/// date existante n'est jamais réécrite), `false` la met à `NULL`.
async fn marquer_drapeau<C: sea_orm::ConnectionTrait>(
    db: &C,
    user_id: i32,
    entry_id: i64,
    colonne: state::Column,
    pose: bool,
) -> Result<(), FeedsFailure> {
    let update = state::Entity::update_many()
        .col_expr(
            colonne,
            Expr::value(if pose {
                Some(chrono::Utc::now())
            } else {
                None::<chrono::DateTime<chrono::Utc>>
            }),
        )
        .filter(state::Column::UserId.eq(user_id))
        .filter(state::Column::EntryId.eq(entry_id));
    let _resultat = if pose {
        update.filter(colonne.is_null()).exec(db).await?
    } else {
        update.exec(db).await?
    };
    Ok(())
}

/// Plafond d'entrées par lot de [`mark_all_read`] (`Must` de ./entries.sdd : « traitement par
/// lots de 500 au plus »).
const LOT_MARQUAGE: u64 = 500;

/// Marquer lues toutes les entrées non lues d'`id <= up_to` des flux suivis par `user_id`,
/// du flux donné ou de tous (`./entries.sdd`, `Exposes`) : jamais de chargement mémoire des
/// entrées — chaque lot est une instruction unique `INSERT ... SELECT ... ON CONFLICT DO
/// UPDATE` bornée par `LIMIT 500` sur la sélection des candidates (flux suivis, borne,
/// drapeau lu non posé) ; le `DO UPDATE SET read_at = excluded.read_at WHERE read_at IS NULL`
/// pose la date des lignes d'état existantes sans jamais en réécrire une. La boucle s'arrête
/// dès qu'un lot marque moins de 500 entrées : la sélection est épuisée. Le rendu est le
/// total marqué, additionné sans débordement. Un `feed_id` non suivi sélectionne zéro entrée.
///
/// # Errors
///
/// Tout `DbErr` nu par [`FeedsFailure::Db`].
pub async fn mark_all_read(
    service: &FeedsService,
    user_id: i32,
    feed_id: Option<i32>,
    up_to: i64,
) -> Result<u64, FeedsFailure> {
    let db = service.db();
    let now = chrono::Utc::now();
    let mut total = 0_u64;
    loop {
        let mut candidats = SelectStatement::new();
        candidats
            .expr(Expr::val(user_id))
            .expr(Expr::col((entry::Entity, entry::Column::Id)))
            .expr(Expr::val(now))
            .from(entry::Entity)
            .and_where(SimpleExpr::exists(abonnements_de(user_id)))
            .and_where_option(feed_id.map(|flux| entry::Column::FeedId.eq(flux)))
            .and_where(entry::Column::Id.lte(up_to))
            .and_where(SimpleExpr::not_exists(etat_drapeau_pose(
                user_id,
                state::Column::ReadAt,
            )))
            .limit(LOT_MARQUAGE);
        let mut marquage = InsertStatement::new();
        marquage.into_table(state::Entity);
        marquage.columns([
            state::Column::UserId,
            state::Column::EntryId,
            state::Column::ReadAt,
        ]);
        marquage
            .select_from(candidats)
            .map_err(|cause| sea_orm::DbErr::Custom(cause.to_string()))?;
        marquage.on_conflict(
            OnConflict::columns([state::Column::UserId, state::Column::EntryId])
                .update_column(state::Column::ReadAt)
                .action_and_where(Expr::col((state::Entity, state::Column::ReadAt)).is_null())
                .to_owned(),
        );
        let resultat = db.execute(&marquage).await?;
        let marquees = resultat.rows_affected();
        total = total.saturating_add(marquees);
        if marquees < LOT_MARQUAGE {
            break;
        }
    }
    Ok(total)
}

/// La **même** règle d'accès que [`list_entries`], en forme `Condition` (`./entries.sdd`,
/// amendement 2026-11-29) : « le flux de la ligne d'entrée est suivi par `user_id` » — la
/// sous-requête `abonnements_de`, écrite une seule fois. Consommée par ./search.rs (case V6).
#[allow(dead_code)] // Morte jusqu'à ./search.rs (case V6 de ./search.sdd) ; ./entries.sdd, amendement 2026-11-29.
#[cfg(feature = "embedding")]
pub(crate) fn subscribed_condition(user_id: i32) -> sea_orm::Condition {
    sea_orm::Condition::all().add(SimpleExpr::exists(abonnements_de(user_id)))
}

/// Relit les entrées par identifiant (`./entries.sdd`, amendement 2026-11-29) : dans l'ordre
/// des identifiants reçus, les seules entrées d'un flux suivi par `user_id` — la règle d'accès
/// est portée par [`subscribed_condition`] dans la sélection même — avec l'état de l'appelant,
/// les autres (étrangères ou disparues) omises ; une liste vide ne fait aucune requête. L'état
/// est relu en une requête `IN` sur les seules lignes trouvées (jamais toutes les entrées de
/// l'utilisateur, `Must not`). Le `DbErr` traverse nu. Consommée par ./search.rs (case V6).
#[allow(dead_code)] // Morte jusqu'à ./search.rs (case V6 de ./search.sdd) ; ./entries.sdd, amendement 2026-11-29.
#[cfg(feature = "embedding")]
pub(crate) async fn items_by_ids(
    db: &sea_orm::DatabaseConnection,
    user_id: i32,
    ids: &[i64],
) -> Result<Vec<EntryItem>, sea_orm::DbErr> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let lignes = entry::Entity::find()
        .filter(entry::Column::Id.is_in(ids.iter().copied()))
        .filter(subscribed_condition(user_id))
        .all(db)
        .await?;
    let identifiants: Vec<i64> = lignes.iter().map(|ligne| ligne.id).collect();
    let etats = if identifiants.is_empty() {
        Vec::new()
    } else {
        state::Entity::find()
            .filter(
                state::Column::UserId
                    .eq(user_id)
                    .and(state::Column::EntryId.is_in(identifiants)),
            )
            .all(db)
            .await?
    };
    let items = ids
        .iter()
        .filter_map(|recu| lignes.iter().find(|ligne| ligne.id == *recu).cloned())
        .map(|ligne| {
            let id = ligne.id;
            item_de(ligne, etats.iter().find(|etat| etat.entry_id == id))
        })
        .collect();
    Ok(items)
}

#[cfg(test)]
mod tests {
    use super::{
        EntryFilter, EntryItem, EntryStateChange, get_entry, list_entries, mark_all_read, set_entry_state,
    };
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
    use sea_orm::ColumnTrait as _;
    use sea_orm::ConnectOptions;
    use sea_orm::Database;
    use sea_orm::DatabaseConnection;
    use sea_orm::EntityTrait as _;
    use sea_orm::ExprTrait as _;
    use sea_orm::PaginatorTrait as _;
    use sea_orm::QueryFilter as _;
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

    /// Relecture directe de la ligne d'état de (`user_id`, entrée) — `None` si aucune ligne.
    async fn relire_etat(db: &DatabaseConnection, user_id: i32, entree_id: i64) -> Option<state::Model> {
        state::Entity::find()
            .filter(
                state::Column::UserId
                    .eq(user_id)
                    .and(state::Column::EntryId.eq(entree_id)),
            )
            .one(db)
            .await
            .expect("la relecture de l'état réussit")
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

    // ── Scenario « une entrée étrangère n'existe pas » (les deux moitiés) ────────────

    /// Une entrée d'un flux suivi par `ben` seul et un identifiant absent rendent tous deux
    /// `003`, sans distinction, en lecture comme en écriture, et aucune ligne d'état n'est
    /// écrite sur ce chemin.
    #[tokio::test]
    async fn scenario_une_entree_etrangere_n_existe_pas() {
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

        let refus = set_entry_state(
            &service,
            ana,
            e.id,
            EntryStateChange {
                read: Some(true),
                liked: Some(true),
            },
        )
        .await
        .expect_err("marquer une entrée d'un flux non suivi n'existe pas pour ana");
        assert_eq!(code(&refus), "MRD-FEEDS-003", "{refus}");
        let refus = set_entry_state(&service, ana, 999_999, EntryStateChange::default())
            .await
            .expect_err("marquer un identifiant absent rend le même refus, sans distinction");
        assert_eq!(code(&refus), "MRD-FEEDS-003", "{refus}");

        assert_eq!(
            compter_etats(&db).await,
            0,
            "ni la lecture ni l'écriture sur une entrée étrangère n'écrivent de ligne d'état"
        );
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

    // ── Scenario « chaque drapeau vit sa vie » ───────────────────────────────────────

    /// Une entrée sans état : `ana` la marque lue deux fois (relecture entre les deux), puis
    /// aimée, puis non lue, puis un changement vide. La seconde marque lue ne réécrit pas la
    /// date ; l'amour ne touche pas `read_at` ; `Some(false)` efface `read_at` en conservant
    /// `liked_at` ; le changement vide ne modifie rien.
    #[tokio::test]
    async fn scenario_chaque_drapeau_vit_sa_vie() {
        let db = base().await;
        let ana = utilisateur(&db, "ana").await;
        let flux = inserer_flux(&db, "https://exemple.org/drapeaux.xml").await;
        abonner(&db, ana, flux.id).await;
        let e = inserer_entree(&db, flux.id, "e-drapeaux", None).await;
        let service = service(db.clone());

        // première marque lue : read_at posé, liked_at absent.
        set_entry_state(
            &service,
            ana,
            e.id,
            EntryStateChange {
                read: Some(true),
                liked: None,
            },
        )
        .await
        .expect("ana marque lue une entrée de son flux");
        let premier = relire_etat(&db, ana, e.id)
            .await
            .expect("la marque a créé la ligne d'état");
        let date_lue = premier.read_at.expect("read_at est posé");
        assert!(premier.liked_at.is_none(), "liked_at reste absent");

        // relecture, puis seconde marque lue : read_at inchangé, pas réécrit.
        let relue = get_entry(&service, ana, e.id)
            .await
            .expect("ana relit son entrée");
        assert_eq!(
            relue.entry.read_at,
            Some(date_lue),
            "relecture avant le second appel"
        );
        set_entry_state(
            &service,
            ana,
            e.id,
            EntryStateChange {
                read: Some(true),
                liked: None,
            },
        )
        .await
        .expect("la seconde marque lue réussit");
        let relu = relire_etat(&db, ana, e.id)
            .await
            .expect("la ligne d'état est toujours là");
        assert_eq!(
            relu.read_at,
            Some(date_lue),
            "Some(true) ne réécrit pas une date existante"
        );

        // puis aimée : liked_at posé, read_at intact.
        set_entry_state(
            &service,
            ana,
            e.id,
            EntryStateChange {
                read: None,
                liked: Some(true),
            },
        )
        .await
        .expect("ana aime son entrée");
        let relu = relire_etat(&db, ana, e.id)
            .await
            .expect("la ligne d'état est toujours là");
        let date_aimee = relu.liked_at.expect("liked_at est posé");
        assert_eq!(relu.read_at, Some(date_lue), "None ne touche pas read_at");

        // puis non lue : read_at effacé, liked_at CONSERVÉ.
        set_entry_state(
            &service,
            ana,
            e.id,
            EntryStateChange {
                read: Some(false),
                liked: None,
            },
        )
        .await
        .expect("ana retire la lecture");
        let relu = relire_etat(&db, ana, e.id)
            .await
            .expect("la ligne d'état est toujours là");
        assert_eq!(relu.read_at, None, "Some(false) efface read_at");
        assert_eq!(relu.liked_at, Some(date_aimee), "liked_at est conservé");

        // changement vide : rien ne bouge.
        set_entry_state(&service, ana, e.id, EntryStateChange::default())
            .await
            .expect("un changement vide réussit");
        let relu = relire_etat(&db, ana, e.id)
            .await
            .expect("la ligne d'état est toujours là");
        assert_eq!(relu.read_at, None, "le changement vide n'efface rien");
        assert_eq!(
            relu.liked_at,
            Some(date_aimee),
            "le changement vide ne réécrit rien"
        );
    }

    // ── Scenario « tout marquer respecte la borne et les abonnements » ───────────────

    /// Des entrées vues jusqu'à `N` dans deux flux d'`ana`, une plus récente (`id > N`), une
    /// du flux de `ben` (`id <= N`) : `mark_all_read(None, N)` ne lit que les anciennes
    /// d'`ana` et rend leur nombre ; la borne et l'abonnement bornent l'UPDATE ; `mark_all_read`
    /// sur un flux non suivi rend zéro, sans erreur.
    #[tokio::test]
    async fn scenario_tout_marquer_respecte_la_borne_et_les_abonnements() {
        let db = base().await;
        let ana = utilisateur(&db, "ana").await;
        let ben = utilisateur(&db, "ben").await;
        let flux_ana_1 = inserer_flux(&db, "https://exemple.org/borne-1.xml").await;
        let flux_ana_2 = inserer_flux(&db, "https://exemple.org/borne-2.xml").await;
        let flux_ben = inserer_flux(&db, "https://exemple.org/borne-ben.xml").await;
        abonner(&db, ana, flux_ana_1.id).await;
        abonner(&db, ana, flux_ana_2.id).await;
        abonner(&db, ben, flux_ben.id).await;
        let a1 = inserer_entree(&db, flux_ana_1.id, "a1", None).await;
        let a2 = inserer_entree(&db, flux_ana_1.id, "a2", None).await;
        let b1 = inserer_entree(&db, flux_ben.id, "b1", None).await;
        let a3 = inserer_entree(&db, flux_ana_2.id, "a3", None).await;
        let n = a3.id;
        let a4 = inserer_entree(&db, flux_ana_1.id, "a4", None).await;
        assert!(b1.id <= n && a4.id > n, "les ids incrémentés posent la borne");
        let service = service(db.clone());

        let marquées = mark_all_read(&service, ana, None, n)
            .await
            .expect("ana marque tout jusqu'à N");
        assert_eq!(marquées, 3, "ses trois anciennes, ni plus ni moins");
        for entree in [a1.id, a2.id, a3.id] {
            let relu = relire_etat(&db, ana, entree)
                .await
                .expect("les anciennes ont une ligne d'état");
            assert!(relu.read_at.is_some(), "l'entrée {entree} est lue");
        }
        assert!(
            relire_etat(&db, ana, a4.id).await.is_none(),
            "la plus récente que la borne reste non lue, sans ligne d'état"
        );
        assert!(
            relire_etat(&db, ana, b1.id).await.is_none(),
            "l'entrée du flux de ben n'est pas à ana : aucune ligne"
        );
        assert!(
            relire_etat(&db, ben, b1.id).await.is_none(),
            "le marquage d'ana n'écrit rien pour ben"
        );

        let marquées = mark_all_read(&service, ana, Some(flux_ben.id), n)
            .await
            .expect("un flux non suivi marque zéro, sans erreur");
        assert_eq!(marquées, 0, "un feed_id non suivi ne marqua jamais");
    }

    // ── Scenario « un grand retard se marque en entier » ─────────────────────────────

    /// 1 201 entrées non lues dans le flux d'`ana` : `mark_all_read` les marque toutes, par
    /// lots de 500 au plus — le nombre rendu, supérieur à un lot, prouve que la boucle de
    /// lots épuise la sélection sans jamais charger les entrées en mémoire.
    #[tokio::test]
    async fn scenario_un_grand_retard_se_marque_en_entier() {
        let db = base().await;
        let ana = utilisateur(&db, "ana").await;
        let flux = inserer_flux(&db, "https://exemple.org/retard.xml").await;
        abonner(&db, ana, flux.id).await;
        let mut derniere = None;
        for index in 1..=1_201 {
            derniere = Some(inserer_entree(&db, flux.id, &format!("r{index}"), None).await);
        }
        let up_to = derniere.expect("la dernière entrée du retard s'insère").id;
        let service = service(db.clone());

        let marquées = mark_all_read(&service, ana, None, up_to)
            .await
            .expect("le grand retard se marque d'un coup");
        assert_eq!(
            marquées, 1_201,
            "les 1 201 sont marquées : au-delà d'un lot de 500, la boucle de lots mord"
        );
        assert_eq!(compter_etats(&db).await, 1_201, "une ligne d'état lue par entrée");
    }

    // ── Scenario « les entrées relues par identifiant restent celles de l'abonné » ────

    /// Des entrées d'un flux suivi par `ana` et d'un flux de `ben`, une lue par `ana` :
    /// `items_by_ids` reçoit trois identifiants mêlés dans le désordre et rend les seules
    /// entrées suivies, dans l'ordre reçu (non la table), avec l'état de l'appelante —
    /// l'étrangère est omise ; puis une liste vide, qui rend rien.
    #[cfg(feature = "embedding")]
    #[tokio::test]
    async fn scenario_les_entrees_relues_par_identifiant_restant_celles_de_l_abonne() {
        use super::items_by_ids;
        let db = base().await;
        let ana = utilisateur(&db, "ana").await;
        let ben = utilisateur(&db, "ben").await;
        let flux_ana = inserer_flux(&db, "https://exemple.org/v4-ana.xml").await;
        let flux_ben = inserer_flux(&db, "https://exemple.org/v4-ben.xml").await;
        abonner(&db, ana, flux_ana.id).await;
        abonner(&db, ben, flux_ben.id).await;
        let e1 = inserer_entree(&db, flux_ana.id, "v4-e1", None).await;
        let e2 = inserer_entree(&db, flux_ana.id, "v4-e2", None).await;
        let e3 = inserer_entree(&db, flux_ben.id, "v4-e3", None).await;
        marquer_lu(&db, ana, e2.id).await;

        // Trois identifiants mêlés dans le désordre : l'étrangère d'abord, puis les suivies
        // dans un ordre inverse de la table — l'ordre rendu suit la réception, pas la base.
        let rendues = items_by_ids(&db, ana, &[e3.id, e2.id, e1.id])
            .await
            .expect("la relecture par identifiants mêlés réussit");
        assert_eq!(
            rendues.iter().map(|item| item.id).collect::<Vec<_>>(),
            vec![e2.id, e1.id],
            "les seules entrées suivies, dans l'ordre reçu, l'étrangère e3 omise"
        );
        assert!(
            rendues[0].read_at.is_some(),
            "e2 est rendue avec l'état de l'appelante : lu"
        );
        assert!(rendues[0].liked_at.is_none());
        assert!(
            rendues[1].read_at.is_none(),
            "e1 n'est pas lue par ana : read_at absent"
        );

        let vide = items_by_ids(&db, ana, &[])
            .await
            .expect("une liste vide rend le vide, sans erreur");
        assert!(vide.is_empty(), "liste vide : rien à rendre");
    }

    /// Verrou anti-vacuité du « ne fait aucune requête pour une liste vide » : une
    /// `MockDatabase` sans résultat préparé réussit sur la liste vide (aucune requête émise)
    /// et rougit à la moindre requête — le second appel prouve que la première réussite
    /// n'est pas due à une base qui rend tout vide.
    #[cfg(feature = "embedding")]
    #[tokio::test]
    async fn items_by_ids_ne_fait_aucune_requete_pour_une_liste_vide() {
        use super::items_by_ids;
        let db = sea_orm::MockDatabase::new(sea_orm::DatabaseBackend::Sqlite).into_connection();
        let vide = items_by_ids(&db, 1, &[])
            .await
            .expect("liste vide : aucune requête n'est émise, même vers une mock sans rien préparé");
        assert!(vide.is_empty(), "liste vide : rien à rendre");
        let refus = items_by_ids(&db, 1, &[42])
            .await
            .expect_err("anti-vacuité : cette mock rougit dès qu'une requête est émise");
        let _ = refus;
    }
}
