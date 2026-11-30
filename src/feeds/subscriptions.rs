//! Vie des abonnements et, par elle, vie des flux (`./subscriptions.sdd`, DSD
//! `miryad-core/feeds` `FR-1`, `FR-3`, `FR-4`, `FR-9`, `FR-12`, `DEC-1`, `DEC-4`, `DEC-13`,
//! `DEC-14`) : les fonctions que `./rest.sdd`, `./mcp.sdd` et `./host.sdd` exposent. Le
//! plafond est double-vérifié (avant tout réseau, puis sous le verrou de la ligne
//! `miryad_users`, avant celui du flux) et la création d'un flux inconnu — récupération et
//! analyse — se déroule hors de toute transaction.

use std::fmt;

use sea_orm::ActiveValue::{NotSet, Set};
use sea_orm::ColumnTrait as _;
use sea_orm::ConnectionTrait;
use sea_orm::DbErr;
use sea_orm::EntityTrait as _;
use sea_orm::ExprTrait as _;
use sea_orm::PaginatorTrait as _;
use sea_orm::QueryFilter as _;
use sea_orm::QueryOrder as _;
use sea_orm::QuerySelect as _;
use sea_orm::TransactionTrait as _;
use sea_orm::TryInsertResult;
use sea_orm::sea_query::Expr;
use sea_orm::sea_query::SelectStatement;
use sea_orm::sea_query::SimpleExpr;

use super::config::FeedsLimits;
use super::config::FeedsService;
use super::entity::{entry, feed, state, subscription};
use super::error::{FeedsError, FeedsFailure};
use super::fetch::{FetchOutcome, Validators};
use super::ingest::store_entries;
use super::parse::{ParsedFeed, parse_feed};
use super::policy::normalize_url;
use crate::query::{PagedResult, Pagination};
use crate::users::user;
use sea_orm::Order;

/// Vue d'un abonnement telle que les surfaces la rendent (`./subscriptions.sdd`, `Exposes`) :
/// le flux vu depuis l'abonné, avec son compte d'entrées non lues.
#[derive(Clone, PartialEq, serde::Serialize)]
pub struct SubscriptionView {
    /// Identifiant du flux suivi.
    pub feed_id: i32,
    /// URL du flux, telle que stockée (forme normalisée à la création). Elle peut porter un
    /// jeton d'accès : jamais rendue par `Debug` (`Must not` de ./subscriptions.sdd).
    pub url: String,
    /// Titre constaté à la dernière récupération.
    pub title: Option<String>,
    /// Souscription — `created_at` de la ligne d'abonnement.
    pub subscribed_at: chrono::DateTime<chrono::Utc>,
    /// Dernière récupération réussie du flux.
    pub last_success_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Essais consécutifs à l'échec depuis la dernière réussite.
    pub failure_count: i32,
    /// Entrées du flux sans état lu de cet utilisateur, comptées en base.
    pub unread: u64,
}

impl fmt::Debug for SubscriptionView {
    /// Tous les champs sauf l'URL, rendue `"<redacted>"` (`Exposes` de
    /// ./subscriptions.sdd : `Debug` manuel, l'URL peut porter un jeton d'accès).
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SubscriptionView")
            .field("feed_id", &self.feed_id)
            .field("url", &"<redacted>")
            .field("title", &self.title)
            .field("subscribed_at", &self.subscribed_at)
            .field("last_success_at", &self.last_success_at)
            .field("failure_count", &self.failure_count)
            .field("unread", &self.unread)
            .finish()
    }
}

/// Issue interne d'une transaction d'insertion sur un flux connu : soit l'abonnement est
/// réglé (vue, créé ou retrouvé), soit la ligne du flux a disparu entre la lecture initiale
/// et le verrou — poursuivre alors comme pour un flux inconnu (`./subscriptions.sdd`, `Must`).
enum Suite {
    Abonnement(SubscriptionView, bool),
    FluxDisparu,
}

/// Empreinte d'un flux : SHA-256 hexadécimal de sa forme normalisée (`./subscriptions.sdd`,
/// `Must`) — la seule identité comparée pour retrouver un flux.
fn empreinte(url: &str) -> String {
    hex::encode(<sha2::Sha256 as sha2::Digest>::digest(url.as_bytes()))
}

/// Instant `instant` plus `secondes`, sans jamais déborder silencieusement : une somme hors
/// portée de `DateTime` retombe sur l'instant reçu (`harnais`, `arithmetic_side_effects`).
fn apres(instant: chrono::DateTime<chrono::Utc>, secondes: u64) -> chrono::DateTime<chrono::Utc> {
    let pas = chrono::TimeDelta::seconds(i64::try_from(secondes).unwrap_or(i64::MAX));
    instant.checked_add_signed(pas).unwrap_or(instant)
}

/// L'abonné a-t-il encore de la marge avant son plafond ? (`FR-12`.)
async fn sous_le_plafond<C: ConnectionTrait>(
    db: &C,
    limits: &FeedsLimits,
    user_id: i32,
) -> Result<bool, DbErr> {
    let compte = subscription::Entity::find()
        .filter(subscription::Column::UserId.eq(user_id))
        .count(db)
        .await?;
    Ok(compte < limits.max_subscriptions_per_user)
}

/// L'abonnement (`user_id`, `feed_id`), s'il existe.
async fn deja_abonne<C: ConnectionTrait>(
    db: &C,
    user_id: i32,
    feed_id: i32,
) -> Result<Option<subscription::Model>, DbErr> {
    subscription::Entity::find()
        .filter(
            subscription::Column::UserId
                .eq(user_id)
                .and(subscription::Column::FeedId.eq(feed_id)),
        )
        .one(db)
        .await
}

/// Le refus du plafond avant toute requête réseau : l'utilisateur est au plafond **et** n'a
/// pas cet abonnement (`./subscriptions.sdd`, `Must`, `FR-12`).
async fn refusee_au_plafond<C: ConnectionTrait>(
    db: &C,
    limits: &FeedsLimits,
    user_id: i32,
    url_hash: &str,
) -> Result<bool, DbErr> {
    if sous_le_plafond(db, limits, user_id).await? {
        return Ok(false);
    }
    let flux = feed::Entity::find()
        .filter(feed::Column::UrlHash.eq(url_hash))
        .one(db)
        .await?;
    let Some(flux) = flux else {
        return Ok(true);
    };
    Ok(deja_abonne(db, user_id, flux.id).await?.is_none())
}

/// Verrou anti-interblocage : la ligne `miryad_users` de l'utilisateur, `FOR UPDATE`
/// (`lock_exclusive`, no-op sous SQLite), **avant** toute ligne de flux (`./subscriptions.sdd`,
/// `Must`, `DEC-14`). Une ligne absente ne verrouille rien : la table d'abonnement ne porte
/// aucune clé étrangère (`./entity.sdd`), l'absence n'est pas une erreur ici.
async fn verrouiller_utilisateur<C: ConnectionTrait>(db: &C, user_id: i32) -> Result<(), DbErr> {
    user::Entity::find_by_id(user_id)
        .lock_exclusive()
        .one(db)
        .await
        .map(|_| ())
}

/// Compte des entrées du flux sans état lu de cet utilisateur, en base et sans charger les
/// entrées (`./subscriptions.sdd`, `Must`) : un `COUNT` filtré par un `NOT EXISTS` corrélé
/// sur les états `read_at` posés.
async fn non_lues<C: ConnectionTrait>(db: &C, feed_id: i32, user_id: i32) -> Result<u64, DbErr> {
    let mut lue = SelectStatement::new();
    lue.expr(Expr::val(1))
        .from(state::Entity)
        .and_where(
            Expr::col((state::Entity, state::Column::EntryId)).equals((entry::Entity, entry::Column::Id)),
        )
        .and_where(Expr::col((state::Entity, state::Column::UserId)).eq(user_id))
        .and_where(Expr::col((state::Entity, state::Column::ReadAt)).is_not_null());
    entry::Entity::find()
        .filter(entry::Column::FeedId.eq(feed_id))
        .filter(SimpleExpr::not_exists(lue))
        .count(db)
        .await
}

/// La vue d'un abonnement : le flux lu, l'instant de souscription et les non lues comptées en
/// base (`Exposes`).
async fn vue_abonnement<C: ConnectionTrait>(
    db: &C,
    flux: &feed::Model,
    user_id: i32,
) -> Result<SubscriptionView, DbErr> {
    let abonnement = deja_abonne(db, user_id, flux.id)
        .await?
        .ok_or_else(|| DbErr::RecordNotFound("abonnement absent entre-temps".to_string()))?;
    Ok(SubscriptionView {
        feed_id: flux.id,
        url: flux.url.clone(),
        title: flux.title.clone(),
        subscribed_at: abonnement.created_at,
        last_success_at: flux.last_success_at,
        failure_count: flux.failure_count,
        unread: non_lues(db, flux.id, user_id).await?,
    })
}

/// Insertion de l'abonnement sous les verrous déjà tenus : `ON CONFLICT (user_id, feed_id)
/// DO NOTHING` — un conflit retrouvé par le résultat de l'insertion
/// (`TryInsertResult::Conflicted`) est un « déjà abonné », pas un échec
/// (`./subscriptions.sdd`, `Must`). Sous sea-orm 2.0.4, `TryInsert::exec()` avale
/// `Err(RecordNotInserted)` en `Ok(Conflicted)` (`executor/insert.rs:110-111`) : le match sur
/// l'enum est la seule discrimination vivante.
async fn inserer_abonnement<C: ConnectionTrait>(
    db: &C,
    flux: &feed::Model,
    user_id: i32,
) -> Result<(SubscriptionView, bool), FeedsFailure> {
    let nouveau = subscription::ActiveModel {
        id: NotSet,
        user_id: Set(user_id),
        feed_id: Set(flux.id),
        created_at: Set(chrono::Utc::now()),
    };
    let cree = match subscription::Entity::insert(nouveau)
        .on_conflict_do_nothing_on([subscription::Column::UserId, subscription::Column::FeedId])
        .exec(db)
        .await?
    {
        TryInsertResult::Inserted(_) => true,
        TryInsertResult::Conflicted => false,
        // Jamais vide ici : l'insertion porte un seul ActiveModel (`Empty` n'existe que pour
        // un `TryInsert` construit depuis un itérateur vide).
        TryInsertResult::Empty => {
            return Err(DbErr::RecordNotFound("aucun abonnement à insérer".to_string()).into());
        }
    };
    Ok((vue_abonnement(db, flux, user_id).await?, cree))
}

/// Transaction d'insertion sur un flux **connu** : verrou de l'utilisateur, revérification
/// du plafond, verrou de la ligne du flux, insertion sans aucune requête réseau ; ligne
/// disparue sous le verrou : poursuivre comme un flux inconnu (`./subscriptions.sdd`, `Must`).
async fn abonner_a_flux_connu(
    service: &FeedsService,
    user_id: i32,
    feed_id: i32,
) -> Result<Suite, FeedsFailure> {
    let db = service.db();
    let tx = db.begin().await?;
    verrouiller_utilisateur(&tx, user_id).await?;
    if deja_abonne(&tx, user_id, feed_id).await?.is_some() {
        let vue_flux = feed::Entity::find_by_id(feed_id).one(&tx).await?;
        let Some(flux) = vue_flux else {
            tx.rollback().await?;
            return Ok(Suite::FluxDisparu);
        };
        let vue = vue_abonnement(&tx, &flux, user_id).await?;
        tx.rollback().await?;
        return Ok(Suite::Abonnement(vue, false));
    }
    if !sous_le_plafond(&tx, &service.limits(), user_id).await? {
        tx.rollback().await?;
        tracing::debug!("feeds subscribe: plafond atteint apres verrou utilisateur");
        return Err(FeedsError::SubscriptionLimit.into());
    }
    let Some(flux_verrou) = feed::Entity::find_by_id(feed_id)
        .lock_exclusive()
        .one(&tx)
        .await?
    else {
        tx.rollback().await?;
        return Ok(Suite::FluxDisparu);
    };
    let rendu = inserer_abonnement(&tx, &flux_verrou, user_id).await;
    match rendu {
        Ok(vu) => {
            tx.commit().await?;
            Ok(Suite::Abonnement(vu.0, vu.1))
        }
        Err(defaut) => {
            rollback(tx).await;
            Err(defaut)
        }
    }
}

/// Transaction de création d'un flux **récupéré et analysé hors transaction** : verrou de
/// l'utilisateur puis du flux (ordre anti-interblocage), insertion `ON CONFLICT (url_hash)
/// DO NOTHING`, écriture des entrées **seulement si ce même appel a créé le flux**, puis
/// abonnement. Un refus au plafond après le verrou ne laisse rien écrit, flux compris
/// (rollback) (`./subscriptions.sdd`, `Must`, `FR-1`, `FR-9`).
async fn creer_flux_et_abonner(
    service: &FeedsService,
    user_id: i32,
    url_normalisee: &str,
    url_hash: &str,
    analyse: &ParsedFeed,
    validateurs: &Validators,
) -> Result<(SubscriptionView, bool), FeedsFailure> {
    let db = service.db();
    let maintenant = chrono::Utc::now();
    let tx = db.begin().await?;
    let suite = creer_dans_tx(
        &tx,
        service,
        user_id,
        url_normalisee,
        url_hash,
        analyse,
        validateurs,
        maintenant,
    )
    .await;
    match suite {
        Ok(rendu) => {
            tx.commit().await?;
            Ok(rendu)
        }
        Err(defaut) => {
            rollback(tx).await;
            Err(defaut)
        }
    }
}

/// Le corps de la transaction de création — toute erreur ici fait rollback, flux compris.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)] // ./subscriptions.sdd Must : la séquence transactionnelle (verrou user, plafond, insert flux DO NOTHING, verrou flux, store_entries conditionnel, abonnement) est un bloc indivisible — la scinder ouvrait une fenêtre entre les deux moitiés.
async fn creer_dans_tx<C: ConnectionTrait>(
    tx: &C,
    service: &FeedsService,
    user_id: i32,
    url_normalisee: &str,
    url_hash: &str,
    analyse: &ParsedFeed,
    validateurs: &Validators,
    maintenant: chrono::DateTime<chrono::Utc>,
) -> Result<(SubscriptionView, bool), FeedsFailure> {
    verrouiller_utilisateur(tx, user_id).await?;
    if let Some(flux) = feed::Entity::find()
        .filter(feed::Column::UrlHash.eq(url_hash))
        .one(tx)
        .await?
        && deja_abonne(tx, user_id, flux.id).await?.is_some()
    {
        let vue = vue_abonnement(tx, &flux, user_id).await?;
        return Ok((vue, false));
    }
    if !sous_le_plafond(tx, &service.limits(), user_id).await? {
        tracing::debug!("feeds subscribe: plafond atteint apres verrou utilisateur");
        return Err(FeedsError::SubscriptionLimit.into());
    }
    let nouveau = feed::ActiveModel {
        id: NotSet,
        url_hash: Set(url_hash.to_string()),
        url: Set(url_normalisee.to_string()),
        title: Set(analyse.title.clone()),
        etag: Set(validateurs.etag.clone()),
        last_modified: Set(validateurs.last_modified.clone()),
        last_fetched_at: Set(Some(maintenant)),
        last_success_at: Set(Some(maintenant)),
        next_fetch_at: Set(apres(maintenant, service.limits().fetch_interval_secs)),
        created_at: Set(maintenant),
        failure_count: Set(0),
    };
    // Discrimination créé/conflit par le résultat de l'insertion : sous sea-orm 2.0.4, le
    // `exec()` du `TryInsert` rendu par `on_conflict_do_nothing_on` avale
    // `Err(RecordNotInserted)` en `Ok(Conflicted)` (`executor/insert.rs:110-111`) — seul le
    // match sur l'enum distingue le créateur du perdant, et `store_entries` n'est appelé que
    // par le créateur (`Must` : « seulement si ce même appel l'a créé »).
    let cree = match feed::Entity::insert(nouveau)
        .on_conflict_do_nothing_on([feed::Column::UrlHash])
        .exec(tx)
        .await?
    {
        TryInsertResult::Inserted(_) => true,
        TryInsertResult::Conflicted => false,
        // Jamais vide ici : l'insertion porte un seul ActiveModel.
        TryInsertResult::Empty => {
            return Err(DbErr::RecordNotFound("aucun flux à insérer".to_string()).into());
        }
    };
    let Some(flux_verrou) = feed::Entity::find()
        .filter(feed::Column::UrlHash.eq(url_hash))
        .lock_exclusive()
        .one(tx)
        .await?
    else {
        return Err(DbErr::RecordNotFound("flux absent après l'insertion".to_string()).into());
    };
    if cree {
        store_entries(tx, flux_verrou.id, &analyse.entries, maintenant).await?;
    }
    inserer_abonnement(tx, &flux_verrou, user_id).await
}

/// Rollback d'une transaction dont l'issue s'annonce comme un refus : un échec du rollback
/// lui-même est une anomalie de base, tracée sans rien révéler, et le refus d'origine
/// l'emporte (`./subscriptions.sdd`, `Must not` : rien n'est écrit sur un refus).
async fn rollback(tx: sea_orm::DatabaseTransaction) {
    if let Err(defaut) = tx.rollback().await {
        tracing::debug!("feeds subscribe: rollback impossible : {defaut}");
    }
}

/// S'abonner à une URL de flux (`./subscriptions.sdd`, `Exposes`). Le booléen dit que
/// l'abonnement vient d'être créé.
///
/// # Errors
///
/// [`FeedsError::InvalidUrl`] (`MRD-FEEDS-001`) pour une URL refusée avant toute requête ;
/// [`FeedsError::FeedUnavailable`] (`MRD-FEEDS-002`) pour toute récupération ou analyse en
/// échec ; [`FeedsError::SubscriptionLimit`] (`MRD-FEEDS-006`) au plafond ; tout `DbErr` nu
/// par [`FeedsFailure::Db`].
pub async fn subscribe(
    service: &FeedsService,
    user_id: i32,
    url: &str,
) -> Result<(SubscriptionView, bool), FeedsFailure> {
    let normalisee = normalize_url(url)?;
    let url_hash = empreinte(normalisee.as_str());
    let db = service.db();
    if refusee_au_plafond(db, &service.limits(), user_id, &url_hash).await? {
        tracing::debug!("feeds subscribe: plafond atteint avant toute requete");
        return Err(FeedsError::SubscriptionLimit.into());
    }
    if let Some(flux) = feed::Entity::find()
        .filter(feed::Column::UrlHash.eq(&url_hash))
        .one(db)
        .await?
    {
        match abonner_a_flux_connu(service, user_id, flux.id).await? {
            Suite::Abonnement(vue, cree) => return Ok((vue, cree)),
            Suite::FluxDisparu => {}
        }
    }
    // Flux inconnu : récupération et analyse hors de toute transaction, aucun verrou tenu
    // pendant la requête réseau (`FR-1`).
    let rendu = service
        .fetcher()
        .fetch(&normalisee, &Validators::default())
        .await?;
    let FetchOutcome::Fetched { body, validators } = rendu else {
        return Err(FeedsError::FeedUnavailable.into());
    };
    let analyse = parse_feed(&body, &normalisee, service.limits().max_entries_per_fetch)?;
    creer_flux_et_abonner(
        service,
        user_id,
        normalisee.as_str(),
        &url_hash,
        &analyse,
        &validators,
    )
    .await
}

/// Se désabonner d'un flux (`./subscriptions.sdd`, `Exposes`). Plus aucun abonné : le flux,
/// ses entrées et leurs états partent avec l'abonnement.
///
/// # Errors
///
/// [`FeedsError::NotFound`] (`MRD-FEEDS-003`) si le flux ou l'abonnement est absent, sans
/// distinction ; tout `DbErr` nu par [`FeedsFailure::Db`].
pub async fn unsubscribe(service: &FeedsService, user_id: i32, feed_id: i32) -> Result<(), FeedsFailure> {
    let db = service.db();
    let tx = db.begin().await?;
    let Some(_flux_verrou) = feed::Entity::find_by_id(feed_id)
        .lock_exclusive()
        .one(&tx)
        .await?
    else {
        rollback(tx).await;
        return Err(FeedsError::NotFound.into());
    };
    let retire = subscription::Entity::delete_many()
        .filter(
            subscription::Column::UserId
                .eq(user_id)
                .and(subscription::Column::FeedId.eq(feed_id)),
        )
        .exec(&tx)
        .await?;
    if retire.rows_affected == 0 {
        rollback(tx).await;
        return Err(FeedsError::NotFound.into());
    }
    let restants = subscription::Entity::find()
        .filter(subscription::Column::FeedId.eq(feed_id))
        .count(&tx)
        .await?;
    if restants == 0 {
        let mut entrees_du_flux = SelectStatement::new();
        entrees_du_flux
            .expr(Expr::col((entry::Entity, entry::Column::Id)))
            .from(entry::Entity)
            .and_where(Expr::col((entry::Entity, entry::Column::FeedId)).eq(feed_id));
        state::Entity::delete_many()
            .filter(Expr::col((state::Entity, state::Column::EntryId)).in_subquery(entrees_du_flux))
            .exec(&tx)
            .await?;
        entry::Entity::delete_many()
            .filter(entry::Column::FeedId.eq(feed_id))
            .exec(&tx)
            .await?;
        feed::Entity::delete_by_id(feed_id).exec(&tx).await?;
    }
    tx.commit().await?;
    Ok(())
}

/// Lister les abonnements de l'utilisateur, par `feed_id` croissant, paginés selon
/// `/src/query.sdd` (`./subscriptions.sdd`, `Exposes`).
///
/// # Errors
///
/// Tout `DbErr` nu par [`FeedsFailure::Db`].
pub async fn list_subscriptions(
    service: &FeedsService,
    user_id: i32,
    pagination: Pagination,
) -> Result<PagedResult<SubscriptionView>, FeedsFailure> {
    let db = service.db();
    let select = subscription::Entity::find()
        .filter(subscription::Column::UserId.eq(user_id))
        .order_by(subscription::Column::FeedId, Order::Asc);
    let paginator = select.paginate(db, pagination.per_page);
    let totaux = paginator.num_items_and_pages().await?;
    let lignes = paginator.fetch_page(pagination.page.saturating_sub(1)).await?;
    let identifiants: Vec<i32> = lignes.iter().map(|ligne| ligne.feed_id).collect();
    let flux = if identifiants.is_empty() {
        Vec::new()
    } else {
        feed::Entity::find()
            .filter(feed::Column::Id.is_in(identifiants))
            .all(db)
            .await?
    };
    let mut items = Vec::with_capacity(lignes.len());
    for ligne in lignes {
        let Some(flux) = flux.iter().find(|flux| flux.id == ligne.feed_id) else {
            return Err(DbErr::RecordNotFound("abonnement pointant un flux absent".to_string()).into());
        };
        items.push(SubscriptionView {
            feed_id: flux.id,
            url: flux.url.clone(),
            title: flux.title.clone(),
            subscribed_at: ligne.created_at,
            last_success_at: flux.last_success_at,
            failure_count: flux.failure_count,
            unread: non_lues(db, flux.id, user_id).await?,
        });
    }
    Ok(PagedResult {
        items,
        page: pagination.page,
        per_page: pagination.per_page,
        total_items: totaux.number_of_items,
        total_pages: totaux.number_of_pages,
    })
}

#[cfg(test)]
mod tests {
    use super::{creer_dans_tx, inserer_abonnement, list_subscriptions, subscribe, unsubscribe};
    use crate::feeds::config::{FeedsLimits, FeedsService};
    use crate::feeds::entity::{entry, feed, state, subscription};
    use crate::feeds::error::FeedsFailure;
    use crate::feeds::fetch::{Resolver, Validators};
    use crate::feeds::parse::{ParsedEntry, ParsedFeed};
    use crate::feeds::policy::{FeedsNetPolicy, IpNet};
    use crate::migration::Migrator;
    use crate::query::Pagination;
    use crate::users::user;
    use async_trait::async_trait;
    use sea_orm::ActiveModelTrait as _;
    use sea_orm::ActiveValue::{NotSet, Set};
    use sea_orm::ColumnTrait as _;
    use sea_orm::ConnectOptions;
    use sea_orm::ConnectionTrait as _;
    use sea_orm::Database;
    use sea_orm::DatabaseConnection;
    use sea_orm::EntityTrait as _;
    use sea_orm::ExprTrait as _;
    use sea_orm::PaginatorTrait as _;
    use sea_orm::QueryFilter as _;
    use sea_orm::TransactionTrait as _;
    use sea_orm_migration::MigratorTrait as _;
    use std::fmt::Write as _;
    use std::net::{IpAddr, Ipv4Addr};
    use std::sync::Arc;
    use std::sync::Mutex;
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio::net::TcpStream;

    // ── Banc ─────────────────────────────────────────────────────────────────────────
    //
    // SQLite en mémoire monté par le `Migrator` de la crate (les tables `miryad_feeds*` et
    // `miryad_events` y sont chaînées — `feeds` implique `events`), une seule connexion
    // (patron de ./entity.rs). Les abonnés sont de vraies lignes `miryad_users` : le verrou
    // d'anti-interblocage de ./subscriptions.sdd porte sur cette table.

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

    /// Empreinte attendue : SHA-256 hexadécimal de la forme normalisée.
    fn empreinte(texte: &str) -> String {
        hex::encode(<sha2::Sha256 as sha2::Digest>::digest(texte.as_bytes()))
    }

    /// Nombre de lignes de chaque table du module (fixtures et assertions de tables vides).
    async fn compter_flux(db: &DatabaseConnection) -> u64 {
        feed::Entity::find()
            .count(db)
            .await
            .expect("le comptage des flux réussit")
    }

    async fn compter_abonnements(db: &DatabaseConnection) -> u64 {
        subscription::Entity::find()
            .count(db)
            .await
            .expect("le comptage des abonnements réussit")
    }

    async fn compter_entrees(db: &DatabaseConnection) -> u64 {
        entry::Entity::find()
            .count(db)
            .await
            .expect("le comptage des entrées réussit")
    }

    async fn compter_etats(db: &DatabaseConnection) -> u64 {
        state::Entity::find()
            .count(db)
            .await
            .expect("le comptage des états réussit")
    }

    async fn compter_evenements(db: &DatabaseConnection) -> u64 {
        crate::events::entity::Entity::find()
            .count(db)
            .await
            .expect("le comptage des événements réussit")
    }

    // ── Résolveur et serveur factices (patron de ./fetch.rs) ─────────────────────────

    /// Résolveur de test : rend toujours la boucle locale, ne touche jamais le DNS.
    struct BoucleLocal;

    #[async_trait]
    impl Resolver for BoucleLocal {
        async fn resolve(&self, _host: &str, _port: u16) -> std::io::Result<Vec<IpAddr>> {
            Ok(vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        }
    }

    /// Serveur HTTP factice : écouteur TCP manuel sur `127.0.0.1:0`, une réponse scriptée
    /// par chemin demandé (`None` : `404`). Chaque requête reçue est enregistrée — le
    /// compteur des `Scenario` « sans requête ».
    /// Fabrique de réponses du serveur factice : réponse crue par chemin demandé, `None`
    /// pour un `404`. Alias — le type nu déclenche `type_complexity` du harnais.
    type FacteurReponse = Arc<dyn Fn(&str) -> Option<Vec<u8>> + Send + Sync>;

    async fn servir(ecouteur: TcpListener, requetes: Arc<Mutex<Vec<String>>>, repond: FacteurReponse) {
        loop {
            let Ok((flux, _)) = ecouteur.accept().await else {
                return;
            };
            let requetes = Arc::clone(&requetes);
            let repond = Arc::clone(&repond);
            tokio::spawn(async move {
                let Some((mut flux, uri)) = lire(flux).await else {
                    return;
                };
                requetes.lock().expect("verrou de test").push(uri.clone());
                let chemin = uri.split_once('?').map_or(uri.as_str(), |(chemin, _)| chemin);
                let corps = repond(chemin).unwrap_or_else(|| {
                    b"HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n".to_vec()
                });
                let _ = flux.write_all(&corps).await;
                let _ = flux.flush().await;
            });
        }
    }

    /// Ecouteur factice : rend un Atom de deux entrées par chemin (`/{nom}.xml` → titre
    /// `Flux {nom}`, identités `{nom}-{index}`), et enregistre les URIs reçues.
    async fn ecouteur_factice() -> (u16, Arc<Mutex<Vec<String>>>) {
        let ecouteur = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("écouteur TCP libre sur 127.0.0.1");
        let port = ecouteur.local_addr().expect("port de l'écouteur").port();
        let requetes = Arc::new(Mutex::new(Vec::new()));
        let partage = Arc::clone(&requetes);
        let script: FacteurReponse = Arc::new(|chemin| {
            let suffixe = chemin.trim_start_matches('/').trim_end_matches(".xml");
            Some(reponse_atomique(
                atome(&format!("Flux {suffixe}"), suffixe, 2).as_bytes(),
            ))
        });
        tokio::spawn(servir(ecouteur, partage, script));
        (port, requetes)
    }

    /// Lit l'en-tête d'une requête GET (aucun corps) jusqu'à `\r\n\r\n`, rend le flux et
    /// l'URI demandée.
    async fn lire(mut flux: TcpStream) -> Option<(TcpStream, String)> {
        let mut tampon: Vec<u8> = Vec::new();
        let mut morceau = [0u8; 512];
        loop {
            if tampon.windows(4).any(|fenetre| fenetre == b"\r\n\r\n") {
                break;
            }
            let Ok(lu) = flux.read(&mut morceau).await else {
                return None;
            };
            if lu == 0 {
                return None;
            }
            tampon.extend_from_slice(morceau.get(..lu)?);
        }
        let tete = tampon.windows(4).position(|fenetre| fenetre == b"\r\n\r\n")?;
        let tete = std::str::from_utf8(tampon.get(..tete)?).ok()?;
        let uri = tete.lines().next()?.split(' ').nth(1)?.to_string();
        Some((flux, uri))
    }

    /// Réponse `200` avec corps Atom, `ETag` et `Last-Modified` (validateurs à stocker à la
    /// création du flux).
    fn reponse_atomique(corps: &[u8]) -> Vec<u8> {
        let mut reponse = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/atom+xml\r\ncontent-length: {}\r\netag: \"w1\"\r\nlast-modified: Tue, 24 Nov 2026 08:00:00 GMT\r\nconnection: close\r\n\r\n",
            corps.len()
        )
        .into_bytes();
        reponse.extend_from_slice(corps);
        reponse
    }

    /// Réponse `200` rendant une page HTML — pas un flux.
    fn reponse_html() -> Vec<u8> {
        let corps = b"<!DOCTYPE html><html><body>page</body></html>";
        let mut reponse = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: text/html\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            corps.len()
        )
        .into_bytes();
        reponse.extend_from_slice(corps);
        reponse
    }

    /// Document Atom de `nombre` entrées, identifiées par `{suffixe}-{index}`.
    fn atome(titre: &str, suffixe: &str, nombre: usize) -> String {
        let mut entrees = String::new();
        for index in 1..=nombre {
            let _ = write!(
                entrees,
                "<entry><title>Entrée {index}</title><id>{suffixe}-{index}</id><link href=\"https://exemple.org/{suffixe}-{index}\"/><updated>2026-11-01T1{}:00:00Z</updated></entry>",
                index % 10,
            );
        }
        format!(
            "<?xml version=\"1.0\" encoding=\"utf-8\"?><feed xmlns=\"http://www.w3.org/2005/Atom\"><title>{titre}</title><updated>2026-11-01T10:00:00Z</updated>{entrees}</feed>"
        )
    }

    /// Service de test : politique n'autorisant que `127.0.0.1/32`, environnement vide,
    /// résolveur factice sur la boucle locale, plafond paramétrable.
    fn service(db: DatabaseConnection, plafond: u64) -> FeedsService {
        let politique = FeedsNetPolicy {
            allowed_cidrs: vec!["127.0.0.1/32".parse::<IpNet>().expect("cidr de test")],
            ..Default::default()
        };
        let bornes = FeedsLimits {
            max_subscriptions_per_user: plafond,
            ..FeedsLimits::default()
        };
        FeedsService::with_lookup(db, politique, bornes, |_| None, Arc::new(BoucleLocal))
            .expect("le service de test se construit")
    }

    /// Code `MRD-FEEDS-NNN` d'un refus attendu.
    fn code(refus: &FeedsFailure) -> &'static str {
        match refus {
            FeedsFailure::Invalid(err) => err.code(),
            FeedsFailure::Db(err) => {
                panic!("un refus en code MRD-FEEDS était attendu, pas un DbErr : {err}")
            }
        }
    }

    /// Ligne du flux d'empreinte donnée.
    async fn flux_par_hash(db: &DatabaseConnection, hash: &str) -> Option<feed::Model> {
        feed::Entity::find()
            .filter(feed::Column::UrlHash.eq(hash))
            .one(db)
            .await
            .expect("la relecture du flux réussit")
    }

    /// Abonnement (`user_id`, `feed_id`).
    async fn abonnement(db: &DatabaseConnection, user_id: i32, feed_id: i32) -> Option<subscription::Model> {
        subscription::Entity::find()
            .filter(
                subscription::Column::UserId
                    .eq(user_id)
                    .and(subscription::Column::FeedId.eq(feed_id)),
            )
            .one(db)
            .await
            .expect("la relecture de l'abonnement réussit")
    }

    /// Flux inséré par l'entité (patron de ./audience.rs), empreinte de son URL.
    async fn inserer_flux(db: &DatabaseConnection, url: &str) -> feed::Model {
        feed::ActiveModel {
            id: NotSet,
            url_hash: Set(empreinte(url)),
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

    /// Entrée insérée par l'entité, identité `{identite}`.
    async fn inserer_entree(db: &DatabaseConnection, feed_id: i32, identite: &str) -> entry::Model {
        entry::ActiveModel {
            id: NotSet,
            feed_id: Set(feed_id),
            identity: Set(identite.to_string()),
            title: Set(Some(format!("Entrée {identite}"))),
            link: Set(None),
            summary: Set(None),
            content: Set(None),
            author: Set(None),
            published_at: Set(None),
            updated_at: Set(None),
            fetched_at: Set(chrono::Utc::now()),
        }
        .insert(db)
        .await
        .expect("l'entrée de fixture s'insère")
    }

    /// État « lu » inséré par l'entité (`read_at` posé).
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

    // ── Scenario « deux abonnés partagent un flux » ──────────────────────────────────

    /// Une seule et même URL écrite différemment (casse de l'hôte et fragment pour `ana`)
    /// ne crée qu'un flux, deux entrées et deux abonnements — et le serveur n'est vu qu'une
    /// fois. Le flux porte l'empreinte SHA-256 de la forme normalisée, les validateurs lus,
    /// `failure_count` 0 et `next_fetch_at` à l'instant plus l'intervalle.
    #[tokio::test]
    async fn scenario_deux_abonnes_partagent_un_flux() {
        let (port, requetes) = ecouteur_factice().await;
        let db = base().await;
        let ana = utilisateur(&db, "ana").await;
        let ben = utilisateur(&db, "ben").await;
        let service = service(db.clone(), 200);

        let (vue_ana, cree) = subscribe(&service, ana, &format!("http://LOCALHOST:{port}/flux.xml#ancre"))
            .await
            .expect("ana s'abonne au flux neuf");
        assert!(cree, "le premier abonnement est une création");
        let (vue_ben, cree) = subscribe(&service, ben, &format!("http://localhost:{port}/flux.xml"))
            .await
            .expect("ben s'abonne au même flux");
        assert!(cree, "le second abonnement est aussi une création");

        let normalisee = format!("http://localhost:{port}/flux.xml");
        assert_eq!(vue_ana.url, normalisee, "la vue rend la forme normalisée");
        assert_eq!(vue_ana.title.as_deref(), Some("Flux flux"));
        assert_eq!(vue_ana.unread, 2, "deux entrées non lues");
        assert_eq!(vue_ana.failure_count, 0);
        assert_eq!(vue_ben.feed_id, vue_ana.feed_id);
        assert_eq!(vue_ben.unread, 2, "ben voit les mêmes entrées");

        assert_eq!(compter_flux(&db).await, 1, "un seul flux");
        assert_eq!(compter_entrees(&db).await, 2, "deux entrées");
        assert_eq!(compter_abonnements(&db).await, 2, "deux abonnements");
        assert_eq!(
            requetes.lock().expect("verrou de test").len(),
            1,
            "une seule requête au serveur"
        );

        let flux = flux_par_hash(&db, &empreinte(&normalisee))
            .await
            .expect("le flux porte l'empreinte SHA-256 de la forme normalisée");
        assert_eq!(flux.url, normalisee);
        assert_eq!(flux.etag.as_deref(), Some("\"w1\""), "l'ETag est stocké");
        assert_eq!(
            flux.last_modified.as_deref(),
            Some("Tue, 24 Nov 2026 08:00:00 GMT"),
            "Last-Modified est stocké"
        );
        assert_eq!(flux.failure_count, 0);
        assert_eq!(
            flux.last_success_at, flux.last_fetched_at,
            "les deux horodatages à l'instant courant"
        );
        let success = flux.last_success_at.expect("last_success_at posé");
        assert!(flux.last_fetched_at.is_some_and(|i| i <= chrono::Utc::now()));
        let intervalle = flux.next_fetch_at.signed_duration_since(success);
        assert!(
            intervalle >= chrono::TimeDelta::seconds(60) && intervalle <= chrono::TimeDelta::seconds(901),
            "next_fetch_at à l'instant courant plus fetch_interval_secs : {intervalle}"
        );
    }

    // ── Scenario « ce qui n'est pas un flux ne crée rien » ───────────────────────────

    /// Page HTML rendue par un serveur → `002` ; adresse refusée par la garde
    /// (`169.254.169.254` littéral, hors `allowed_cidrs`, jamais contactée) → `002` ;
    /// `ftp://a/` refusé à la normalisation → `001` sans requête. Les quatre tables restent
    /// vides.
    #[tokio::test]
    async fn scenario_ce_qui_n_est_pas_un_flux_ne_cree_rien() {
        let db = base().await;
        let ana = utilisateur(&db, "ana").await;
        let service = service(db.clone(), 200);

        let ecouteur = TcpListener::bind("127.0.0.1:0").await.expect("écouteur libre");
        let port_html = ecouteur.local_addr().expect("port").port();
        tokio::spawn(servir(
            ecouteur,
            Arc::new(Mutex::new(Vec::new())),
            Arc::new(|_chemin| Some(reponse_html())),
        ));

        let refus = subscribe(&service, ana, &format!("http://localhost:{port_html}/page.html"))
            .await
            .expect_err("une page HTML n'est pas un flux");
        assert_eq!(code(&refus), "MRD-FEEDS-002", "{refus}");
        let refus = subscribe(&service, ana, "http://169.254.169.254/meta")
            .await
            .expect_err("la garde refuse cette adresse, jamais contactée");
        assert_eq!(code(&refus), "MRD-FEEDS-002", "{refus}");
        let refus = subscribe(&service, ana, "ftp://a/")
            .await
            .expect_err("le schéma ftp est refusé avant toute requête");
        assert_eq!(code(&refus), "MRD-FEEDS-001", "{refus}");

        assert_eq!(compter_flux(&db).await, 0);
        assert_eq!(compter_abonnements(&db).await, 0);
        assert_eq!(compter_entrees(&db).await, 0);
        assert_eq!(compter_etats(&db).await, 0);
    }

    // ── Scenario « la création est silencieuse » ─────────────────────────────────────

    /// Aucune configuration d'`events` n'est posée ; l'abonnement réussit, les entrées sont
    /// non lues (aucun état écrit) et `miryad_events` reste vide — la création n'émet aucun
    /// événement (`FR-9`, `DEC-4`).
    #[tokio::test]
    async fn scenario_la_creation_est_silencieuse() {
        let (port, _requetes) = ecouteur_factice().await;
        let db = base().await;
        let ana = utilisateur(&db, "ana").await;
        let service = service(db.clone(), 200);

        let (vue, cree) = subscribe(&service, ana, &format!("http://localhost:{port}/muet.xml"))
            .await
            .expect("l'abonnement à un flux neuf réussit sans configuration events");
        assert!(cree);
        assert_eq!(vue.unread, 2, "les entrées sont non lues");
        assert_eq!(compter_etats(&db).await, 0, "aucun état écrit");
        assert_eq!(
            compter_evenements(&db).await,
            0,
            "aucun événement écrit dans miryad_events"
        );
    }

    // ── Scenario « s'abonner deux fois ne double rien » ──────────────────────────────

    /// Le second appel rend la même vue et `false`, une seule ligne d'abonnement.
    #[tokio::test]
    async fn scenario_s_abonner_deux_fois_ne_double_rien() {
        let (port, requetes) = ecouteur_factice().await;
        let db = base().await;
        let ana = utilisateur(&db, "ana").await;
        let url = format!("http://localhost:{port}/double.xml");
        let service = service(db.clone(), 200);

        let (premier, cree) = subscribe(&service, ana, &url)
            .await
            .expect("le premier abonnement réussit");
        assert!(cree);
        let (second, cree) = subscribe(&service, ana, &url)
            .await
            .expect("le second abonnement réussit aussi");
        assert!(!cree, "le second appel dit que rien n'a été créé");
        assert_eq!(second, premier, "la vue est la même");
        assert_eq!(compter_abonnements(&db).await, 1, "une seule ligne");
        assert_eq!(
            requetes.lock().expect("verrou de test").len(),
            1,
            "la seconde souscription ne re-demande rien au serveur"
        );
    }

    // ── Scenario « le dernier désabonnement emporte le flux » ────────────────────────

    /// `ana` et `ben` abonnés, des états pour chacun ; après le désabonnement d'`ana` tout
    /// reste, états d'`ana` compris ; après celui de `ben`, dernier abonné, les quatre
    /// tables sont vides (`FR-4`).
    #[tokio::test]
    async fn scenario_le_dernier_desabonnement_emporte_le_flux() {
        let (port, _requetes) = ecouteur_factice().await;
        let db = base().await;
        let ana = utilisateur(&db, "ana").await;
        let ben = utilisateur(&db, "ben").await;
        let url = format!("http://localhost:{port}/quitter.xml");
        let service = service(db.clone(), 200);
        subscribe(&service, ana, &url).await.expect("ana s'abonne");
        subscribe(&service, ben, &url).await.expect("ben s'abonne");

        let entrees = entry::Entity::find()
            .all(&db)
            .await
            .expect("les entrées se lisent");
        assert_eq!(entrees.len(), 2);
        marquer_lu(&db, ana, entrees.first().expect("deux entrées").id).await;
        marquer_lu(&db, ben, entrees.get(1).expect("deux entrées").id).await;
        let flux = feed::Entity::find()
            .one(&db)
            .await
            .expect("le flux se relit")
            .expect("le flux existe");

        unsubscribe(&service, ana, flux.id)
            .await
            .expect("ana se désabonne");
        assert_eq!(compter_flux(&db).await, 1, "le flux reste");
        assert_eq!(compter_entrees(&db).await, 2, "les entrées restent");
        assert_eq!(compter_abonnements(&db).await, 1, "l'abonnement de ben reste");
        assert_eq!(
            compter_etats(&db).await,
            2,
            "les états restent, y compris ceux d'ana"
        );
        assert!(
            abonnement(&db, ana, flux.id).await.is_none(),
            "l'abonnement d'ana est parti"
        );

        unsubscribe(&service, ben, flux.id)
            .await
            .expect("ben, dernier abonné, se désabonne");
        assert_eq!(compter_flux(&db).await, 0);
        assert_eq!(compter_entrees(&db).await, 0);
        assert_eq!(compter_abonnements(&db).await, 0);
        assert_eq!(compter_etats(&db).await, 0);
    }

    // ── Scenario « personne ne touche l'abonnement d'autrui » ────────────────────────

    /// `ben` seul abonné : la liste d'`ana` est vide, son désabonnement du flux de `ben`
    /// comme d'un flux absent rendent `003` sans distinction, l'abonnement de `ben` reste.
    #[tokio::test]
    async fn scenario_personne_ne_touche_l_abonnement_d_autrui() {
        let (port, _requetes) = ecouteur_factice().await;
        let db = base().await;
        let ana = utilisateur(&db, "ana").await;
        let ben = utilisateur(&db, "ben").await;
        let service = service(db.clone(), 200);
        let (vue_ben, _) = subscribe(&service, ben, &format!("http://localhost:{port}/ben.xml"))
            .await
            .expect("ben s'abonne");

        let page = list_subscriptions(&service, ana, Pagination::from_raw(None, None))
            .await
            .expect("la liste d'ana réussit");
        assert!(page.items.is_empty(), "ana n'a aucun abonnement");
        assert_eq!(page.total_items, 0);
        assert_eq!(page.total_pages, 0, "0 ligne donne 0 page");

        let refus = unsubscribe(&service, ana, vue_ben.feed_id)
            .await
            .expect_err("ana ne peut pas se désabonner d'un flux où elle n'est pas");
        assert_eq!(code(&refus), "MRD-FEEDS-003", "{refus}");
        let refus = unsubscribe(&service, ana, 999)
            .await
            .expect_err("un flux absent rend le même refus, sans distinction");
        assert_eq!(code(&refus), "MRD-FEEDS-003", "{refus}");

        assert!(
            abonnement(&db, ben, vue_ben.feed_id).await.is_some(),
            "l'abonnement de ben est intact"
        );
        assert_eq!(compter_flux(&db).await, 1, "le flux est intact");
    }

    // ── Scenario « la liste compte les non lues de chacun » ──────────────────────────

    /// Deux flux, `ana` a lu une entrée du premier ; pages de taille `1` par `feed_id`
    /// croissant, `total_items` 2 ; les `unread` de `ben` diffèrent ; le `Debug` de la vue
    /// masque l'URL.
    #[tokio::test]
    async fn scenario_la_liste_compte_les_non_lues_de_chacun() {
        let db = base().await;
        let ana = utilisateur(&db, "ana").await;
        let ben = utilisateur(&db, "ben").await;
        let flux_a = inserer_flux(&db, "https://prive.exemple.org/a.xml?token=secret").await;
        let flux_b = inserer_flux(&db, "https://exemple.org/b.xml").await;
        assert!(flux_a.id < flux_b.id, "fixture en ordre feed_id croissant");
        for abonné in [ana, ben] {
            abonner(&db, abonné, flux_a.id).await;
            abonner(&db, abonné, flux_b.id).await;
        }
        let entree_a1 = inserer_entree(&db, flux_a.id, "a-1").await;
        inserer_entree(&db, flux_a.id, "a-2").await;
        inserer_entree(&db, flux_b.id, "b-1").await;
        inserer_entree(&db, flux_b.id, "b-2").await;
        marquer_lu(&db, ana, entree_a1.id).await;
        let service = service(db.clone(), 200);

        let page1 = list_subscriptions(&service, ana, Pagination::from_raw(Some(1), Some(1)))
            .await
            .expect("la page 1 d'ana réussit");
        assert_eq!(page1.items.len(), 1);
        assert_eq!(page1.items.first().expect("une ligne").feed_id, flux_a.id);
        assert_eq!(
            page1.items.first().expect("une ligne").unread,
            1,
            "ana en a lu une"
        );
        assert_eq!(page1.total_items, 2);
        assert_eq!(page1.total_pages, 2);
        assert_eq!(page1.page, 1);
        assert_eq!(page1.per_page, 1);

        let page2 = list_subscriptions(&service, ana, Pagination::from_raw(Some(2), Some(1)))
            .await
            .expect("la page 2 d'ana réussit");
        assert_eq!(
            page2.items.first().expect("une ligne").feed_id,
            flux_b.id,
            "ordre par feed_id croissant"
        );
        assert_eq!(page2.items.first().expect("une ligne").unread, 2);

        let page_ben = list_subscriptions(&service, ben, Pagination::from_raw(Some(1), Some(1)))
            .await
            .expect("la page 1 de ben réussit");
        assert_eq!(page_ben.items.first().expect("une ligne").feed_id, flux_a.id);
        assert_eq!(
            page_ben.items.first().expect("une ligne").unread,
            2,
            "les non lues de ben diffèrent : il n'a rien lu"
        );

        let rendu = format!("{:?}", page_ben.items.first().expect("une ligne"));
        assert!(!rendu.contains("secret"), "le Debug masque l'URL : {rendu}");
        assert!(!rendu.contains("exemple"), "le Debug masque l'hôte : {rendu}");
        assert!(rendu.contains("feed_id"), "le Debug rend le reste : {rendu}");
    }

    // ── Scenario « le plafond refuse sans requête et ne gêne pas l'existant » ─────────

    /// Plafond de 2, `ana` au plafond : le troisième flux est refusé par `006` sans aucune
    /// requête au serveur ni écriture ; le ré-abonnement au premier réussit à `false` ; un
    /// désabonnement libère une place pour le troisième ; `ben`, sous son propre compteur,
    /// s'y abonne librement.
    #[tokio::test]
    async fn scenario_le_plafond_refuse_sans_requete_et_ne_gene_pas_l_existant() {
        let (port, requetes) = ecouteur_factice().await;
        let db = base().await;
        let ana = utilisateur(&db, "ana").await;
        let ben = utilisateur(&db, "ben").await;
        let service = service(db.clone(), 2);
        let url = |nom: &str| format!("http://localhost:{port}/{nom}.xml");

        let (vue_un, cree) = subscribe(&service, ana, &url("un"))
            .await
            .expect("ana s'abonne à un");
        assert!(cree);
        subscribe(&service, ana, &url("deux"))
            .await
            .expect("ana s'abonne à deux");
        let avant = requetes.lock().expect("verrou de test").len();
        assert_eq!(avant, 2, "deux flux créés, deux requêtes");

        let refus = subscribe(&service, ana, &url("trois"))
            .await
            .expect_err("le plafond refuse le troisième");
        assert_eq!(code(&refus), "MRD-FEEDS-006", "{refus}");
        assert_eq!(
            requetes.lock().expect("verrou de test").len(),
            avant,
            "le refus n'émet aucune requête réseau"
        );
        assert_eq!(compter_flux(&db).await, 2, "rien n'est écrit, flux compris");
        assert_eq!(compter_entrees(&db).await, 4);
        assert_eq!(compter_abonnements(&db).await, 2);

        let (vue_un_bis, cree) = subscribe(&service, ana, &url("un"))
            .await
            .expect("le ré-abonnement au premier réussit malgré le plafond");
        assert!(!cree, "l'abonnement n'a pas été recréé");
        assert_eq!(vue_un_bis, vue_un, "la même vue");
        assert_eq!(
            requetes.lock().expect("verrou de test").len(),
            avant,
            "encore sans requête"
        );

        unsubscribe(&service, ana, vue_un.feed_id)
            .await
            .expect("ana se désabonne d'un");
        let (vue_trois, cree) = subscribe(&service, ana, &url("trois"))
            .await
            .expect("une place libérée, le troisième passe");
        assert!(cree);
        assert_eq!(vue_trois.title.as_deref(), Some("Flux trois"));

        let (vue_ben, cree) = subscribe(&service, ben, &url("trois"))
            .await
            .expect("ben, sous son propre compteur, s'abonne au troisième");
        assert!(cree, "l'abonnement de ben vient d'être créé");
        assert_eq!(vue_ben.feed_id, vue_trois.feed_id);
    }

    // ── Discrimination créé/conflit des insertions `DO NOTHING` ──────────────────────
    //
    // Sous sea-orm 2.0.4, `TryInsert::exec()` (la forme rendue par
    // `on_conflict_do_nothing_on`) avale `Err(RecordNotInserted)` en
    // `Ok(TryInsertResult::Conflicted)` (executor/insert.rs:110-111) et ne rend jamais
    // l'erreur : un `Ok(_) => true` aveugle ferait passer tout perdant de conflit pour un
    // créateur. La discrimination est le match sur `TryInsertResult`. Ces deux tests
    // atteignent le bras conflit par le plus court banc (sans PostgreSQL, sans concurrence
    // réelle) et rougissent chacun si le `cree` correspondant redevient « vrai sur `Ok(_)` ».

    /// Entrée analysée de fixture, identité donnée, autres champs vides.
    fn entree_analysee(identite: &str) -> ParsedEntry {
        ParsedEntry {
            identity: identite.to_string(),
            title: Some(format!("Entrée {identite}")),
            link: None,
            author: None,
            summary: None,
            content: None,
            published_at: None,
            updated_at: None,
        }
    }

    /// Le flux « gagnant » — même empreinte — est apparu entre la vérification initiale de
    /// `subscribe` et la transaction de création ; ici posé par l'entité avant un appel
    /// direct à `creer_dans_tx` (banc le plus simple qui atteigne le bras conflit, sans
    /// concurrencer SQLite). Le perdant doit s'abonner au flux du gagnant **sans écrire une
    /// de ses entrées** (`Must` de ./subscriptions.sdd : `store_entries` seulement si ce
    /// même appel a créé le flux). Si `cree` redevient vrai sur conflit, `store_entries`
    /// écrit les deux entrées analysées et `compter_entrees` fait rougir ce test.
    #[tokio::test]
    async fn le_perdant_d_un_conflit_d_url_n_ecrit_aucune_entree() {
        let db = base().await;
        let ana = utilisateur(&db, "ana").await;
        let url = "https://exemple.org/gagne.xml";
        let url_hash = empreinte(url);
        let flux = inserer_flux(&db, url).await;
        let service = service(db.clone(), 200);
        let analyse = ParsedFeed {
            title: Some("Flux gagnant".to_string()),
            entries: vec![entree_analysee("gagne-1"), entree_analysee("gagne-2")],
        };

        let tx = db.begin().await.expect("la transaction de test s'ouvre");
        let (vue, cree) = creer_dans_tx(
            &tx,
            &service,
            ana,
            url,
            &url_hash,
            &analyse,
            &Validators::default(),
            chrono::Utc::now(),
        )
        .await
        .expect("le perdant s'abonne au flux du gagnant");
        tx.commit().await.expect("la transaction de test se commit");

        assert!(cree, "l'abonnement du perdant est bien créé");
        assert_eq!(vue.feed_id, flux.id, "le perdant rejoint le flux existant");
        assert_eq!(
            vue.title.as_deref(),
            Some("Titre"),
            "le titre du flux du gagnant est conservé"
        );
        assert_eq!(compter_entrees(&db).await, 0, "le perdant n'écrit aucune entrée");
        assert!(
            abonnement(&db, ana, flux.id).await.is_some(),
            "le perdant s'abonne au flux du gagnant"
        );
    }

    /// Le raccourci `deja_abonne` sous verrou rend `false` sur le chemin normal (testé par
    /// « s'abonner deux fois ne double rien ») ; la branche d'insertion en conflit doit
    /// discriminer de même. Banc : l'abonnement existe déjà et `inserer_abonnement` est
    /// appelée directement, sans le raccourci — branche atteinte en production quand la
    /// ligne apparaît entre le raccourci et l'insertion. Sans discrimination réelle (bras
    /// `Err(RecordNotInserted)` mort sous sea-orm 2.0.4), `cree` serait vrai et le premier
    /// assert rougit.
    #[tokio::test]
    async fn le_conflit_d_insertion_d_abonnement_rend_faux() {
        let db = base().await;
        let ana = utilisateur(&db, "ana").await;
        let flux = inserer_flux(&db, "https://exemple.org/revient.xml").await;
        abonner(&db, ana, flux.id).await;

        let tx = db.begin().await.expect("la transaction de test s'ouvre");
        let (vue, cree) = inserer_abonnement(&tx, &flux, ana)
            .await
            .expect("l'insertion sur conflit rend une vue, pas une erreur");
        tx.commit().await.expect("la transaction de test se commit");

        assert!(!cree, "le conflit d'insertion n'est pas une création");
        assert_eq!(compter_abonnements(&db).await, 1, "une seule ligne");
        assert_eq!(vue.feed_id, flux.id);
    }

    // ── Scénarios PostgreSQL (`#[ignore]`, banc `MIRYAD_TEST_PG_URL`) ────────────────
    //
    // Patron des tests pg de la crate (`../events/migration.rs`, `../dashboards/migration.rs`) :
    // schéma neuf `t_<16 hex>` par test via une connexion d'amorçage, pool dont le
    // `search_path` est ce schéma **puis `public`**, `Migrator::up` ensuite. Les messages
    // d'échec ne contiennent jamais l'URL (elle porte un mot de passe).

    /// Variable d'environnement portant l'URL PostgreSQL de test (jamais affichée).
    const PG_URL_VAR: &str = "MIRYAD_TEST_PG_URL";

    fn pg_url() -> Option<String> {
        std::env::var(PG_URL_VAR).ok().filter(|v| !v.is_empty())
    }

    /// Les messages d'échec ne contiennent jamais l'URL : l'`DbErr` d'origine est écarté,
    /// pas affiché (patron de `../events/migration.rs`).
    fn scrub_url(texte: &str, url: &str) -> String {
        texte.replace(url, "<url>")
    }

    /// Base neuve d'un test pg : schéma `t_<16 hex>` créé via une connexion d'amorçage,
    /// pool dont le `search_path` est ce schéma **puis `public`** (case V1,
    /// `../vector_migration.sdd` : sans `public`, le type `vector` de l'extension `pgvector`
    /// du banc est introuvable).
    async fn pg_schema_db() -> DatabaseConnection {
        let url = pg_url().expect("MIRYAD_TEST_PG_URL posée pour ce test");
        let amorcage = Database::connect(url.as_str()).await.unwrap_or_else(|err| {
            panic!(
                "connexion PostgreSQL impossible : {}",
                scrub_url(&err.to_string(), &url)
            )
        });
        let schema = format!("t_{:016x}", rand::random::<u64>());
        amorcage
            .execute_unprepared(&format!("CREATE SCHEMA \"{schema}\""))
            .await
            .unwrap_or_else(|err| {
                panic!(
                    "création du schéma de test impossible : {}",
                    scrub_url(&err.to_string(), &url)
                )
            });
        amorcage.close().await.unwrap_or_else(|err| {
            panic!(
                "fermeture de l'amorçage impossible : {}",
                scrub_url(&err.to_string(), &url)
            )
        });
        let mut opts = ConnectOptions::new(url.clone());
        opts.set_schema_search_path(format!("{schema},public"));
        Database::connect(opts).await.unwrap_or_else(|err| {
            panic!(
                "pool sur le schéma de test impossible : {}",
                scrub_url(&err.to_string(), &url)
            )
        })
    }

    /// Aucun abonnement n' pointe un flux absent ; aucune entrée ne pointe un flux absent ;
    /// aucun état ne pointe une entrée absente.
    async fn aucune_ligne_orpheline(db: &DatabaseConnection, tour: u32) {
        for abonnement in subscription::Entity::find()
            .all(db)
            .await
            .expect("les abonnements se lisent")
        {
            assert!(
                feed::Entity::find_by_id(abonnement.feed_id)
                    .one(db)
                    .await
                    .expect("la relecture du flux pointé réussit")
                    .is_some(),
                "tour {tour} : l'abonnement {} pointe un flux absent",
                abonnement.id
            );
        }
        for entree in entry::Entity::find()
            .all(db)
            .await
            .expect("les entrées se lisent")
        {
            assert!(
                feed::Entity::find_by_id(entree.feed_id)
                    .one(db)
                    .await
                    .expect("la relecture du flux de l'entrée réussit")
                    .is_some(),
                "tour {tour} : l'entrée {} pointe un flux absent",
                entree.id
            );
        }
        for etat in state::Entity::find().all(db).await.expect("les états se lisent") {
            assert!(
                entry::Entity::find_by_id(etat.entry_id)
                    .one(db)
                    .await
                    .expect("la relecture de l'entrée pointée réussit")
                    .is_some(),
                "tour {tour} : l'état {}/{} pointe une entrée absente",
                etat.user_id,
                etat.entry_id
            );
        }
    }

    /// Scenario « un abonnement concurrent garde son flux (PostgreSQL) » : `ana` seule
    /// abonnée se désabonne pendant que `ben` s'abonne à la même URL, répété sur deux
    /// tâches. À chaque tour l'abonnement de `ben` existe et pointe un flux existant, sans
    /// ligne orpheline. Banc : `MIRYAD_TEST_PG_URL=postgres://… cargo test
    /// --no-default-features --features feeds -- --ignored`.
    #[tokio::test]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL) : les verrous FOR UPDATE n'existent que sur PostgreSQL ; banc : MIRYAD_TEST_PG_URL=postgres://… cargo test --no-default-features --features feeds -- --ignored"]
    async fn scenario_un_abonnement_concurrent_garde_son_flux() {
        let db = pg_schema_db().await;
        Migrator::up(&db, None)
            .await
            .expect("les migrations montent le schéma PostgreSQL");
        let (port, _requetes) = ecouteur_factice().await;
        let ana = utilisateur(&db, "ana").await;
        let ben = utilisateur(&db, "ben").await;
        let service = service(db.clone(), 200);
        let url = format!("http://localhost:{port}/flux.xml");
        subscribe(&service, ana, &url).await.expect("ana crée le flux");

        for tour in 0..5u32 {
            // Chaque tour part d'ana abonée au flux courant.
            let flux = flux_par_hash(&db, &empreinte(&url))
                .await
                .expect("au début de chaque tour, le flux existe");
            if abonnement(&db, ana, flux.id).await.is_none() {
                subscribe(&service, ana, &url)
                    .await
                    .expect("ana se réabonne pour le tour");
            }
            let (retour_ana, retour_ben) = tokio::join!(
                unsubscribe(&service, ana, flux.id),
                subscribe(&service, ben, &url)
            );
            retour_ana.expect("ana se désabonne");
            retour_ben.expect("ben s'abonne ou retrouve son abonnement");
            let ben_abonne = subscription::Entity::find()
                .filter(subscription::Column::UserId.eq(ben))
                .all(&db)
                .await
                .expect("les abonnements de ben se lisent");
            assert!(
                !ben_abonne.is_empty(),
                "tour {tour} : ben doit avoir un abonnement"
            );
            for ligne in &ben_abonne {
                assert!(
                    feed::Entity::find_by_id(ligne.feed_id)
                        .one(&db)
                        .await
                        .expect("la relecture du flux de ben réussit")
                        .is_some(),
                    "tour {tour} : l'abonnement de ben doit pointer un flux existant"
                );
            }
            aucune_ligne_orpheline(&db, tour).await;
        }
    }

    /// Scenario « le plafond tient sous des abonnements simultanés (PostgreSQL) » : plafond
    /// de 2, `ana` abonnée à un flux ; trois `subscribe` simultanés vers trois flux neufs
    /// rendent un succès et deux `006`, et aucun flux sans abonné ne subsiste — le verrou de
    /// la ligne `miryad_users` sérialise la revérification du plafond. Banc :
    /// `MIRYAD_TEST_PG_URL=postgres://… cargo test --no-default-features --features feeds
    /// -- --ignored`.
    #[tokio::test]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL) : les verrous FOR UPDATE n'existent que sur PostgreSQL ; banc : MIRYAD_TEST_PG_URL=postgres://… cargo test --no-default-features --features feeds -- --ignored"]
    async fn scenario_le_plafond_tient_sous_des_abonnements_simultanes() {
        let db = pg_schema_db().await;
        Migrator::up(&db, None)
            .await
            .expect("les migrations montent le schéma PostgreSQL");
        let (port, _requetes) = ecouteur_factice().await;
        let ana = utilisateur(&db, "ana").await;
        let service = service(db.clone(), 2);
        subscribe(&service, ana, &format!("http://localhost:{port}/premier.xml"))
            .await
            .expect("ana s'abonne au premier flux");

        let deux = format!("http://localhost:{port}/deuxieme.xml");
        let trois = format!("http://localhost:{port}/troisieme.xml");
        let quatre = format!("http://localhost:{port}/quatrieme.xml");
        let (un, deux, trois) = tokio::join!(
            subscribe(&service, ana, &deux),
            subscribe(&service, ana, &trois),
            subscribe(&service, ana, &quatre)
        );

        let resultats = [un, deux, trois];
        let succes = resultats.iter().filter(|rendu| rendu.is_ok()).count();
        let refus = resultats
            .iter()
            .filter(|rendu| {
                matches!(rendu, Err(defaut) if matches!(defaut, FeedsFailure::Invalid(err) if err.code() == "MRD-FEEDS-006"))
            })
            .count();
        assert_eq!(succes, 1, "un seul des trois simultanés réussit");
        assert_eq!(refus, 2, "les deux autres rendent 006");

        aucune_ligne_orpheline(&db, 0).await;
        let flux_tous = feed::Entity::find().all(&db).await.expect("les flux se lisent");
        assert_eq!(flux_tous.len(), 2, "aucun flux refusé n'a survécu au rollback");
        for flux in &flux_tous {
            let abonnes = subscription::Entity::find()
                .filter(subscription::Column::FeedId.eq(flux.id))
                .count(&db)
                .await
                .expect("les abonnés du flux se comptent");
            assert!(abonnes > 0, "aucun flux sans abonné ne subsiste");
        }
    }

    /// Scenario (case V1, `../vector_migration.sdd`) : le `search_path` posé par
    /// `pg_schema_db` porte le schéma neuf **puis `public`** — sans ce `public`, le type
    /// `vector` de l'extension `pgvector` (qui vit dans `public` sur le banc) serait
    /// introuvable dès que la liste centrale des migrations portera des colonnes `vector`.
    /// Banc : `MIRYAD_TEST_PG_URL=… cargo test --all-features -- --ignored`.
    #[tokio::test]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
    async fn le_search_path_de_test_resout_le_type_vector() {
        let db = pg_schema_db().await;
        let ligne = db
            .query_one_raw(sea_orm::Statement::from_string(
                db.get_database_backend(),
                "SELECT current_schema() AS sch, (to_regtype('vector') IS NOT NULL)::text AS connu"
                    .to_owned(),
            ))
            .await
            .expect("la sonde de search_path réussit")
            .expect("la sonde rend une ligne");
        let schema: String = ligne
            .try_get::<String>("", "sch")
            .expect("current_schema() est une chaîne");
        assert!(
            schema.starts_with("t_"),
            "le schéma courant est un schéma de test neuf : {schema}"
        );
        let connu: String = ligne
            .try_get::<String>("", "connu")
            .expect("la sonde to_regtype est une chaîne");
        assert_eq!(
            connu, "true",
            "le type vector se résout dans le search_path : celui-ci doit porter public après le schéma de test"
        );
    }
}
