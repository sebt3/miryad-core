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
//! Horloge : le dispatcher est aussi une [`PeriodicJob`] de l'objet Restate périodique
//! (`/src/workflow/periodic.sdd`), préfixe `"events"`, clé `events:dispatch` —
//! [`EventsDispatcher`] à enregistrer dans les `PeriodicJobs` de l'hôte, [`start_dispatcher`] à
//! appeler au démarrage de chaque réplique (DSD `miryad-core/events`, `DEC-2`).

use std::sync::Arc;
use std::time::Duration;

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
use crate::workflow::client::WorkflowConfig;
use crate::workflow::error::WorkflowError;
use crate::workflow::periodic::JobUnavailable;
use crate::workflow::periodic::PeriodicJob;
use crate::workflow::periodic::start_periodic;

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

/// La clé d'objet de la chaîne de dispatch (`./dispatch.sdd`, `Exposes`) : préfixe `"events"`,
/// identifiant `dispatch` — la seule clé que [`EventsDispatcher`] reconnaît.
const CLE_DISPATCH: &str = "events:dispatch";

/// Le dispatcher vu par l'horloge des tâches récurrentes (`./dispatch.sdd`, `Exposes`, DSD
/// `miryad-core/events` `DEC-2`) : une [`PeriodicJob`] de préfixe `"events"` dont le tick de la
/// clé `events:dispatch` exécute un [`dispatch_once`] et en journalise le résultat (`debug`) ou
/// l'erreur (`error`, jamais de charge utile) — `tick` journalise et rend `Ok`, les consommateurs
/// sont idempotents.
pub struct EventsDispatcher {
    db: DatabaseConnection,
}

impl EventsDispatcher {
    /// Attache la connexion du journal au dispatcher ; l'hôte l'enregistre dans les
    /// `PeriodicJobs` de son endpoint Restate.
    #[must_use]
    pub fn new(db: DatabaseConnection) -> Self {
        Self { db }
    }
}

#[async_trait]
impl PeriodicJob for EventsDispatcher {
    fn prefix(&self) -> &'static str {
        "events"
    }

    /// `events:dispatch` → le tick posé dans la configuration (`./config.sdd`) ; toute autre
    /// clé → `Ok(None)` (la chaîne s'arrête). Choix conservateur ( `[?]` des `Tasks` de
    /// `./dispatch.sdd`) : configuration pas encore posée, `Ok(None)` aussi — un tick sur une
    /// cellule vide ne ferait que journaliser `MRD-EVENTS-005`, et `configure` précède de toute
    /// façon le démarrage de l'endpoint.
    async fn interval(&self, key: &str) -> Result<Option<Duration>, JobUnavailable> {
        if key != CLE_DISPATCH {
            return Ok(None);
        }
        Ok(current()
            .ok()
            .map(|config| Duration::from_secs(config.limits().tick_secs)))
    }

    /// Un cycle de remise et purge, journalisé : le rapport en `debug`, l'erreur en `error`.
    /// Le `Display` d'`EventsFailure` porte le code `MRD-EVENTS-NNN` ou le `DbErr` de passage —
    /// jamais une charge utile d'événement (`Must` de `./dispatch.sdd`). Une erreur est
    /// journalisée par le dispatcher, qui rend `Ok` : les consommateurs sont idempotents.
    async fn tick(&self, key: &str, _due_ms: i64) -> Result<(), JobUnavailable> {
        match dispatch_once(&self.db).await {
            Ok(rapport) => {
                tracing::debug!(
                    key,
                    delivered = rapport.delivered,
                    failed = rapport.failed,
                    purged = rapport.purged,
                    "event dispatch cycle"
                );
            }
            Err(erreur) => {
                tracing::error!(key, %erreur, "event dispatch cycle failed");
            }
        }
        Ok(())
    }
}

/// Arme la chaîne de dispatch (`./dispatch.sdd`, `Exposes`) : `start_periodic` sur la clé
/// `events:dispatch`, idempotent, à appeler au démarrage de chaque réplique — sans consommateur
/// configuré, `dispatch_once` ne remet ni ne purge rien, la chaîne tourne à vide.
///
/// # Errors
///
/// Les codes de `start_periodic` (`/src/workflow/periodic.sdd`) : `MRD-WORKFLOW-001` (ingress
/// injoignable), `MRD-WORKFLOW-002` (ingress hors `2xx`), `MRD-WORKFLOW-007` (configuration ou
/// clé invalides — la clé de cette fonction est par construction valide).
pub async fn start_dispatcher(config: &WorkflowConfig, http: &reqwest::Client) -> Result<(), WorkflowError> {
    start_periodic(config, http, CLE_DISPATCH).await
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
                let now = chrono::Utc::now();
                delivery::ActiveModel {
                    event_id: Set(event.id),
                    consumer: Set(consumer.name().to_owned()),
                    // Remise réussie : ligne soldée `delivered` (`Must` amendé de
                    // ./delivery.sdd). Suivi d'essais minimal — le dispatch actuel ne
                    // retente pas : `attempts = 1`, `next_attempt_at` à l'instant courant ;
                    // le vrai suivi (reprises `pending`) est la case 14.
                    state: Set(delivery::STATE_DELIVERED.to_owned()),
                    attempts: Set(1),
                    next_attempt_at: Set(now),
                    settled_at: Set(Some(now)),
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
    use super::EventsDispatcher;
    use super::dispatch_once;
    use super::start_dispatcher;
    use crate::events::error::EventsError;
    use crate::events::error::EventsFailure;
    use crate::workflow::client::WorkflowConfig;
    use crate::workflow::periodic::PeriodicJob;
    use sea_orm::DbBackend;
    use sea_orm::MockDatabase;
    use std::io::Read as _;
    use std::io::Write as _;

    /// Scenario « le dispatcher est une tâche périodique » — moitié sans configuration : le
    /// préfixe porté est `"events"`, quel que soit l'état de la cellule (les deux autres
    /// assertions du scénario, `interval` `Some`/`None`, exigent la pose de la cellule et
    /// s'exercent dans un processus fils de `/tests/events_dispatch.rs`).
    #[test]
    fn le_dispatcher_porte_le_prefixe_events() {
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        assert_eq!(EventsDispatcher::new(db).prefix(), "events");
    }

    /// `Exposes` « `start_dispatcher` = `start_periodic(…, "events:dispatch")` » : la requête
    /// effectivement postée est `POST /Periodic/events:dispatch/start` — un mini-serveur
    /// monoprocessus capte la ligne de requête puis répond `204` (patron des mini-serveurs de
    /// `crate::workflow::error::tests`).
    #[tokio::test]
    async fn start_dispatcher_poste_le_start_de_events_dispatch() {
        let Ok(listener) = std::net::TcpListener::bind("127.0.0.1:0") else {
            panic!("impossible de binder un port libre sur 127.0.0.1");
        };
        let Ok(addr) = listener.local_addr() else {
            panic!("adresse locale indisponible");
        };
        let (tx, rx) = std::sync::mpsc::channel::<String>();
        std::thread::spawn(move || {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            let _ = stream.set_read_timeout(Some(std::time::Duration::from_secs(10)));
            let mut buf: Vec<u8> = Vec::new();
            let mut chunk = [0u8; 1024];
            loop {
                let Ok(lu) = stream.read(&mut chunk) else {
                    return;
                };
                if lu == 0 {
                    break;
                }
                buf.extend_from_slice(&chunk[..lu]);
                if buf.windows(4).position(|w| w == b"\r\n\r\n").is_some() {
                    break;
                }
            }
            let requete = String::from_utf8_lossy(&buf).into_owned();
            let tete = "HTTP/1.1 204 No Content\r\nconnection: close\r\n\r\n";
            let _ = stream.write_all(tete.as_bytes());
            let _ = stream.flush();
            let _ = tx.send(requete);
        });
        let config = WorkflowConfig {
            admin_url: format!("http://127.0.0.1:{}", addr.port()),
            ingress_url: format!("http://127.0.0.1:{}", addr.port()),
            deployment_url: "http://127.0.0.1:9080".to_string(),
        };
        let Ok(client) = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(10))
            .build()
        else {
            panic!("le client reqwest de test doit se construire");
        };
        start_dispatcher(&config, &client)
            .await
            .expect("le start de la chaîne doit être accepté (204)");
        let Ok(requete) = rx.recv_timeout(std::time::Duration::from_secs(10)) else {
            panic!("aucune requête n'a été reçue par le mini-serveur");
        };
        assert!(
            requete
                .lines()
                .next()
                .is_some_and(|l| l.starts_with("POST /Periodic/events:dispatch/start")),
            "la clé armée doit être « events:dispatch », requête reçue : {requete}"
        );
    }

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
