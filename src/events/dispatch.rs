//! Remise des événements aux consommateurs (`./dispatch.sdd`).
//!
//! Le dispatcher (DSD `miryad-core/events`, `FR-3`, `FR-5`, `DEC-2`) : [`dispatch_once`] est
//! un cycle — pour chaque consommateur enregistré (`./config.sdd`), dans une transaction, il
//! sélectionne au plus `batch_size` événements **sans ligne de remise** pour ce consommateur
//! (`./delivery.sdd`), `ORDER BY id`, `FOR UPDATE SKIP LOCKED`, appelle `handle`, inscrit la
//! ligne de remise au succès, puis purge les événements remis à tous et plus anciens que la
//! rétention. La remise est **au moins une fois** : la ligne de remise n'est écrite qu'après
//! un `handle` réussi, dans la même transaction que la sélection — un crash avant le commit
//! fait re-remettre, jamais perdre. Les consommateurs (`triggers`, `notifications`) sont
//! idempotents.
//!
//! Pendants de cette tâche (bloqués par une dépendance non livrée, `Tasks` de `./dispatch.sdd`) :
//! `EventsDispatcher` (implémentation de `workflow::periodic::PeriodicJob`, tick sur la clé
//! `events:dispatch`) et `start_dispatcher` (`start_periodic`) viennent avec le cycle de
//! `/src/workflow/periodic.sdd`, dont le fichier `periodic.rs` n'existe pas encore.

use std::sync::Arc;

use async_trait::async_trait;
use sea_orm::ActiveModelTrait;
use sea_orm::ActiveValue::Set;
use sea_orm::ColumnTrait;
use sea_orm::DatabaseConnection;
use sea_orm::EntityTrait;
use sea_orm::Order;
use sea_orm::QueryFilter;
use sea_orm::QueryOrder;
use sea_orm::QuerySelect;
use sea_orm::TransactionTrait;
use sea_orm::sea_query::Expr;
use sea_orm::sea_query::ExprTrait;
use sea_orm::sea_query::LockBehavior;
use sea_orm::sea_query::LockType;
use sea_orm::sea_query::SelectStatement;
use sea_orm::sea_query::SimpleExpr;

use super::config::current;
use super::delivery;
use super::entity;
use super::entity::Model as Event;
use super::error::EventsFailure;

/// Un consommateur d'événements enregistré par l'hôte (`./config.sdd`, DSD
/// `miryad-core/events`, `FR-3`) : `name()` est son identifiant stable dans les lignes de
/// remise (`./delivery.sdd`), `handle` traite un événement — au moins une fois, le
/// consommateur est idempotent. Le message d'erreur de `handle` est journalisé par le
/// dispatcher, jamais rendu ailleurs ; il ne contient jamais la charge utile.
#[async_trait]
pub trait EventConsumer: Send + Sync + 'static {
    /// Nom stable du consommateur : `[a-z0-9-]`, 1 à 64 octets (`./config.sdd`).
    fn name(&self) -> &'static str;

    /// Traite un événement. `Err(message)` : échec à retenter au cycle suivant ; le message
    /// est journalisé (`./dispatch.sdd`), jamais rendu.
    async fn handle(&self, db: &DatabaseConnection, event: &Event) -> Result<(), String>;
}

/// Le résultat d'un cycle de [`dispatch_once`] : remises réussies, remises en échec
/// (`failed`) et événements purgés (`purged`) (`./dispatch.sdd`, `Exposes`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DispatchReport {
    /// Lignes de remise écrites pendant ce cycle (succès de `handle`).
    pub delivered: u32,
    /// Appels de `handle` ayant rendu `Err` — retentés au cycle suivant.
    pub failed: u32,
    /// Événements purgés (remis à tous et plus anciens que la rétention).
    pub purged: u64,
}

/// Plafond de la purge : au plus 1 000 événements par cycle (`./dispatch.sdd`, `Must`).
const MAX_PURGE_PER_CYCLE: u64 = 1_000;

/// Un cycle du dispatcher (`./dispatch.sdd`) : pour **chaque** consommateur configuré, dans
/// une transaction, sélectionner au plus `batch_size` événements sans ligne de remise pour ce
/// consommateur (`ORDER BY id`, `FOR UPDATE SKIP LOCKED`), appeler `handle` — succès : ligne
/// de remise à l'instant courant ; échec : journaliser et **passer au suivant**, sans rien
/// écrire — puis valider. Puis purger (`FR-5`). Deux répliques parallèles ne remettent jamais
/// le même événement au même consommateur (`SKIP LOCKED`). `handle` reçoit la connexion
/// ordinaire, jamais la transaction de remise : ses écritures sont indépendantes (au moins une
/// fois, consommateur idempotent).
///
/// # Errors
///
/// [`EventsError::NotConfigured`] (`MRD-EVENTS-005`, via `EventsFailure::Invalid`) si la
/// configuration n'est pas posée ; tout `DbErr` nu par [`EventsFailure::Db`].
pub async fn dispatch_once(db: &DatabaseConnection) -> Result<DispatchReport, EventsFailure> {
    let config = current()?;
    let consumers = config.consumers();
    let limits = config.limits();
    let batch_size = limits.batch_size;
    let mut delivered: u32 = 0;
    let mut failed: u32 = 0;
    for consumer in consumers {
        let (ok, ko) = remettre_a(db, consumer.as_ref(), batch_size).await?;
        delivered = delivered.saturating_add(ok);
        failed = failed.saturating_add(ko);
    }
    let purged = purger(db, consumers, limits.retention_secs).await?;
    Ok(DispatchReport {
        delivered,
        failed,
        purged,
    })
}

/// Une phase de remise : la transaction d'un consommateur — sélection `FOR UPDATE SKIP
/// LOCKED` des événements sans ligne de remise pour lui, `handle` sur la connexion ordinaire,
/// ligne de remise au succès uniquement, dans la même transaction. Rend (succès, échecs).
async fn remettre_a(
    db: &DatabaseConnection,
    consumer: &dyn EventConsumer,
    batch_size: i64,
) -> Result<(u32, u32), EventsFailure> {
    let tx = db.begin().await?;
    // `configure` (`./config.sdd`) refuse `batch_size <= 0` : la conversion échoue hors d'un
    // état atteignable par la cellule ; dans ce cas impossible, lot vide, aucune remise.
    let limite = u64::try_from(batch_size).unwrap_or(0);
    let pending = entity::Entity::find()
        .filter(SimpleExpr::not_exists(remise_par_consumateur(consumer.name())))
        .order_by(entity::Column::Id, Order::Asc)
        .limit(limite)
        .lock_with_behavior(LockType::Update, LockBehavior::SkipLocked)
        .all(&tx)
        .await?;
    let mut ok: u32 = 0;
    let mut ko: u32 = 0;
    for event in pending {
        match consumer.handle(db, &event).await {
            Ok(()) => {
                delivery::ActiveModel {
                    event_id: Set(event.id),
                    consumer: Set(consumer.name().to_owned()),
                    delivered_at: Set(chrono::Utc::now()),
                }
                .insert(&tx)
                .await?;
                ok = ok.saturating_add(1);
            }
            Err(message) => {
                // Le message vient du consommateur : il ne contient jamais la charge utile
                // (contrat de `EventConsumer`) ; la charge utile de l'événement n'est jamais
                // citée ici.
                tracing::warn!(
                    kind = %event.kind,
                    event_id = event.id,
                    consumer = %consumer.name(),
                    %message,
                    "event delivery failed"
                );
                ko = ko.saturating_add(1);
            }
        }
    }
    tx.commit().await?;
    Ok((ok, ko))
}

/// La purge (`FR-5`) : événements `created_at < maintenant − retention_secs` **et** ayant une
/// ligne de remise pour chacun des consommateurs — lignes de remise d'abord, événements
/// ensuite, dans l'ordre, au plus [`MAX_PURGE_PER_CYCLE`] par cycle. Un événement non remis à
/// tous n'est jamais purgé ; sans consommateur configuré, rien n'est purgé (aucun événement
/// n'est « remis à tous »).
async fn purger(
    db: &DatabaseConnection,
    consumers: &[Arc<dyn EventConsumer>],
    retention_secs: i64,
) -> Result<u64, EventsFailure> {
    if consumers.is_empty() {
        return Ok(0);
    }
    // `configure` refuse `retention_secs <= 0` ; une borne débordant un `TimeDelta` ou la
    // plage horodatable est hors de portée du raisable — dans ces cas impossibles, aucune purge.
    let Some(retention) = chrono::TimeDelta::try_seconds(retention_secs) else {
        return Ok(0);
    };
    let Some(cutoff) = chrono::Utc::now().checked_sub_signed(retention) else {
        return Ok(0);
    };
    let requete = consumers
        .iter()
        .fold(entity::Entity::find(), |requete, consommateur| {
            requete.filter(SimpleExpr::exists(remise_par_consumateur(consommateur.name())))
        })
        .filter(entity::Column::CreatedAt.lt(cutoff))
        .order_by(entity::Column::Id, Order::Asc)
        .limit(MAX_PURGE_PER_CYCLE);
    let candidats = requete.all(db).await?;
    if candidats.is_empty() {
        return Ok(0);
    }
    let ids: Vec<i64> = candidats.iter().map(|evenement| evenement.id).collect();
    let tx = db.begin().await?;
    delivery::Entity::delete_many()
        .filter(delivery::Column::EventId.is_in(ids.clone()))
        .exec(&tx)
        .await?;
    let rapport = entity::Entity::delete_many()
        .filter(entity::Column::Id.is_in(ids))
        .exec(&tx)
        .await?;
    tx.commit().await?;
    Ok(rapport.rows_affected)
}

/// Le sous-select corrélé « ligne de remise de l'événement courant pour le consommateur `name` »
/// (`./delivery.sdd`) — lu ni par le filtre `NOT EXISTS` de la sélection, ni par le `EXISTS` de
/// la purge : la ligne existe **si et seulement si** la remise a réussi.
fn remise_par_consumateur(name: &str) -> SelectStatement {
    let mut sous_select = SelectStatement::new();
    sous_select
        .expr(Expr::val(1))
        .from(delivery::Entity)
        .and_where(
            Expr::col((delivery::Entity, delivery::Column::EventId))
                .equals((entity::Entity, entity::Column::Id)),
        )
        .and_where(Expr::col((delivery::Entity, delivery::Column::Consumer)).eq(name));
    sous_select
}

#[cfg(test)]
mod tests {
    use super::dispatch_once;
    use crate::events::error::EventsError;
    use crate::events::error::EventsFailure;
    use sea_orm::DbBackend;
    use sea_orm::MockDatabase;

    /// `Raises` « `EventsFailure::Invalid` : `005` » : dans ce processus de test de la libraire
    /// la cellule de `./config.sdd` n'est jamais posée — `dispatch_once` rend
    /// `NotConfigured` (`005`) et **rien n'est exécuté** : le journal des énoncés reste vide
    /// (pas même une sélection : la configuration prime sur toute lecture).
    #[tokio::test]
    async fn dispatch_sans_configuration_rend_005_sans_aucun_enonce() {
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let rendu = dispatch_once(&db).await;
        match rendu {
            Err(EventsFailure::Invalid(err)) => {
                assert_eq!(err, EventsError::NotConfigured, "{err}");
                assert_eq!(err.code(), "MRD-EVENTS-005");
            }
            other => panic!("attendu `Invalid(NotConfigured)`, rendu : {other:?}"),
        }
        let log = db.into_transaction_log();
        assert!(log.is_empty(), "aucun énoncé avant la configuration : {log:?}");
    }
}
