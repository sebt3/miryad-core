//! Émission transactionnelle d'un événement (`./emit.sdd`).
//!
//! API d'émission (DSD `miryad-core/events`, `FR-1`, `FR-2`, `FR-4`) : [`emit`] écrit
//! l'événement **dans la connexion de l'émetteur**, qui est sa transaction — l'événement
//! existe si et seulement si la donnée qui l'a produit existe (boîte d'envoi,
//! `./entity.sdd`). Générique sur `ConnectionTrait` (`miryad-core#CON-7`) : l'émetteur
//! passe sa `DatabaseTransaction`. La configuration posée (`./config.sdd`) fixe les types
//! déclarés et la borne de charge utile ; la remise aux consommateurs est le travail du
//! dispatcher (`./dispatch.sdd`), jamais d'ici.

use sea_orm::ActiveModelTrait;
use sea_orm::ActiveValue;
use sea_orm::ConnectionTrait;
use sea_orm::DbErr;
use sea_orm::EntityTrait;
use sea_orm::NotSet;
use sea_orm::sea_query::OnConflict;

use super::config::EventsConfig;
use super::config::current;
use super::entity::ActiveModel;
use super::entity::Column;
use super::entity::Entity;
use super::error::EventsError;
use super::error::EventsFailure;
use super::model::NewEvent;
use super::model::validate_payload;
use super::model::validate_scope;

/// Longueur maximale d'une clé de déduplication, mesurée en **octets** : la colonne `dedup_key`
/// est `varchar(255)` (`./entity.sdd`, `./migration.sdd`, amendement 2026-11-26) et PostgreSQL
/// compte des **caractères** ; cette borne en octets est donc plus stricte que la colonne
/// (255 octets UTF-8 font au plus 255 caractères). Rejet conservateur : une clé multioctet
/// peut être refusée alors qu'elle tiendrait dans la colonne, mais aucune clé acceptée ici ne
/// peut déborder la colonne.
const MAX_DEDUP_KEY_BYTES: usize = 255;

/// Écrit `event` dans `miryad_events` sur la connexion `db` — la transaction de
/// l'émetteur : rien n'est ouvert ni validé ici, une transaction annulée par l'appelant
/// n'en laisse aucune ligne (`./emit.sdd`). Valide dans l'ordre configuration posée,
/// type déclaré, portée, charge utile ; rien n'est écrit si une validation échoue. Rend
/// l'identifiant de la ligne insérée. Ne journalise que le type et la portée, au niveau
/// `debug` — jamais la charge utile.
///
/// # Errors
///
/// [`EventsError::NotConfigured`] (`005`) si la configuration n'est pas posée ;
/// [`EventsError::UnknownKind`] (`001`) si `event.kind` n'est pas déclaré dans
/// `EventKinds` ; [`EventsError::InvalidScope`] (`004`) si `event.scope` sort de la
/// grammaire de `./model.sdd` ; [`EventsError::PayloadInvalid`] (`003`) si `event.payload`
/// n'est pas un objet ou dépasse `max_payload_bytes` ; tout `DbErr` nu par
/// [`EventsFailure::Db`].
pub async fn emit<C: ConnectionTrait>(db: &C, event: NewEvent) -> Result<i64, EventsFailure> {
    let config = current()?;
    if !config.kinds().contains(&event.kind) {
        return Err(EventsFailure::Invalid(EventsError::UnknownKind {
            kind: event.kind,
        }));
    }
    validate_scope(&event.scope)?;
    validate_payload(&event.payload, config.limits().max_payload_bytes)?;
    tracing::debug!(
        kind = %event.kind,
        scope = %event.scope,
        "event accepted for emission"
    );
    let line = ActiveModel {
        id: NotSet,
        kind: ActiveValue::Set(event.kind),
        scope: ActiveValue::Set(event.scope),
        payload: ActiveValue::Set(event.payload),
        created_at: ActiveValue::Set(chrono::Utc::now()),
        // `dedup_key` nulle (Exposes de ./emit.sdd) ; le portage de la clé par l'API
        // d'émission est la case 11 — colonne omise de l'`INSERT`, défaut `NULL`.
        dedup_key: NotSet,
    };
    let saved = line.insert(db).await?;
    Ok(saved.id)
}

/// Valide une clé de déduplication (`./emit.sdd`, Exposes amendé du 2026-11-26) : non vide,
/// `MAX_DEDUP_KEY_BYTES` (255) octets au plus — la borne de la colonne `dedup_key`. Rend
/// `InvalidScope` (`004`), même code qu'une portée invalide : hors de la grammaire du
/// journal, l'appelant n'a qu'un seul `004` à traiter.
fn validate_dedup_key(dedup_key: &str) -> Result<(), EventsError> {
    if dedup_key.is_empty() || dedup_key.len() > MAX_DEDUP_KEY_BYTES {
        return Err(EventsError::InvalidScope);
    }
    Ok(())
}

/// Écrit `event` dans `miryad_events` muni de `dedup_key`, une seule fois par clé
/// (DSD `events#FR-8`, amendement 2026-11-26) : l'`INSERT` porte
/// `ON CONFLICT (dedup_key) DO NOTHING` — rendu par sea-query sur la voie `Entity::insert`,
/// exécution réelle réservée à PostgreSQL (la clé nulle de `emit` ne conflict jamais, les
/// `NULL` n'étant jamais égaux entre eux). Mêmes validations qu'[`emit`] dans le même ordre,
/// validation de la clé comprise dans l'étape `004` : rien n'est écrit si une validation
/// échoue. Rend `true` si la ligne est écrite, `false` si la clé existait déjà —
/// `DbErr::RecordNotInserted` (jeu `RETURNING` vide du conflit) est cartographié en `false`,
/// jamais en erreur : la transaction de l'appelant reste utilisable après un conflit. Ne
/// journalise que le type et la portée, au niveau `debug` — jamais la charge utile.
///
/// [`emit_once`] est la lecture de [`current`] suivie de [`emit_once_avec`] : il n'existe
/// qu'une écriture dédupliquée dans la crate (`./emit.sdd`, arbitrage du 2026-11-27 ;
/// `./run_finished.sdd` est le second appelant, par la couture à configuration en paramètre).
///
/// # Errors
///
/// Les mêmes rejets qu'[`emit`] : [`EventsError::NotConfigured`] (`005`, lu par [`emit_once`]
/// depuis [`current`]), [`EventsError::UnknownKind`] (`001`), [`EventsError::InvalidScope`]
/// (`004`) — portée invalide ou clé vide ou de plus de 255 octets — ,
/// [`EventsError::PayloadInvalid`] (`003`) ; tout autre `DbErr` nu par [`EventsFailure::Db`].
pub async fn emit_once<C: ConnectionTrait>(
    db: &C,
    event: NewEvent,
    dedup_key: &str,
) -> Result<bool, EventsFailure> {
    let config = current()?;
    emit_once_avec(config, db, event, dedup_key).await
}

/// Le corps d'[`emit_once`], configuration en paramètre (`./emit.sdd`, `Exposes` amendé du
/// 2026-11-27) : mêmes validations (2) à (4) dans le même ordre, même écriture, même trace —
/// la lecture de [`current`] n'est pas d'ici. `emit_once` n'est que cette lecture suivie de
/// cet appel.
pub(crate) async fn emit_once_avec<C: ConnectionTrait>(
    config: &EventsConfig,
    db: &C,
    event: NewEvent,
    dedup_key: &str,
) -> Result<bool, EventsFailure> {
    if !config.kinds().contains(&event.kind) {
        return Err(EventsFailure::Invalid(EventsError::UnknownKind {
            kind: event.kind,
        }));
    }
    // La clé invalide rend le même `004` que la portée : le rang exact entre les deux est
    // sans effet observable, un seul code est rendu dans les deux cas (`Must` de l'ordre).
    validate_dedup_key(dedup_key)?;
    validate_scope(&event.scope)?;
    validate_payload(&event.payload, config.limits().max_payload_bytes)?;
    tracing::debug!(
        kind = %event.kind,
        scope = %event.scope,
        "event accepted for emission"
    );
    let line = ActiveModel {
        id: NotSet,
        kind: ActiveValue::Set(event.kind),
        scope: ActiveValue::Set(event.scope),
        payload: ActiveValue::Set(event.payload),
        created_at: ActiveValue::Set(chrono::Utc::now()),
        dedup_key: ActiveValue::Set(Some(dedup_key.to_owned())),
    };
    match Entity::insert(line)
        .on_conflict(OnConflict::column(Column::DedupKey).do_nothing().to_owned())
        .exec(db)
        .await
    {
        Ok(_inserted) => Ok(true),
        // Conflit neutralisé par `DO NOTHING` : pas de ligne retournée (voie `RETURNING` du
        // graphe PostgreSQL) — la clé existait, la transaction n'est pas marquée.
        Err(DbErr::RecordNotInserted) => Ok(false),
        Err(err) => Err(EventsFailure::Db(err)),
    }
}

#[cfg(test)]
mod tests {
    use super::emit;
    use crate::events::error::EventsError;
    use crate::events::error::EventsFailure;
    use crate::events::model::NewEvent;
    use sea_orm::DbBackend;
    use sea_orm::MockDatabase;

    /// Scenario « avant configuration l'erreur est typée » : dans ce processus de test de
    /// la libraire la cellule de `./config.sdd` n'est jamais posée — `emit` rend
    /// `NotConfigured` (`005`) et **rien n'est écrit** : le journal des énoncés reste vide
    /// (`MockDatabase` 2.0.4 n'évalue ni ne rejette rien par lui-même, c'est le journal qui
    /// prouve).
    #[tokio::test]
    async fn scenario_avant_configuration_l_erreur_est_typee() {
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let rendu = emit(
            &db,
            NewEvent {
                kind: "feeds.entry.created".to_string(),
                scope: "feed/42".to_string(),
                payload: serde_json::json!({"entry": 7}),
            },
        )
        .await;
        match rendu {
            Err(EventsFailure::Invalid(err)) => {
                assert_eq!(err, EventsError::NotConfigured, "{err}");
                assert_eq!(err.code(), "MRD-EVENTS-005");
            }
            other => panic!("attendu `Invalid(NotConfigured)`, rendu : {other:?}"),
        }
        let log = db.into_transaction_log();
        assert!(log.is_empty(), "aucune écriture avant la configuration : {log:?}");
    }

    /// Contract « `dedup_key` vide … `InvalidScope` (`004`) avant écriture » (Exposes amendé
    /// du 2026-11-26) : la clé vide est refusée par `004`. La preuve « avant écriture » par la
    /// voie publique (cellule posée, journal vide) vit dans la fonction du scénario neuf de
    /// `/tests/events_config.rs` — la cellule `OnceLock` de `./config.sdd` n'est jamais posée
    /// dans ce processus de la libraire, `emit_once` y rendrait `005` avant même de regarder la
    /// clé.
    #[test]
    fn scenario_cle_de_deduplication_vide_est_refusee() {
        let rendu = super::validate_dedup_key("");
        match rendu {
            Err(err @ EventsError::InvalidScope) => {
                assert_eq!(err.code(), "MRD-EVENTS-004", "{err}");
            }
            other => panic!("attendu `InvalidScope`, rendu : {other:?}"),
        }
    }

    /// Contract « `dedup_key` … de plus de 255 octets : `InvalidScope` (`004`) » (Exposes
    /// amendé du 2026-11-26) : 255 octets passent (borne comprise), 256 sont refusés par
    /// `004`.
    #[test]
    fn scenario_cle_de_deduplication_bornee_a_255_octets() {
        let a_255 = "k".repeat(255);
        super::validate_dedup_key(&a_255).expect("255 octets, borne incluse, doivent passer");
        let a_256 = "k".repeat(256);
        let rendu = super::validate_dedup_key(&a_256);
        match rendu {
            Err(err @ EventsError::InvalidScope) => {
                assert_eq!(err.code(), "MRD-EVENTS-004", "{err}");
            }
            other => panic!("attendu `InvalidScope` pour 256 octets, rendu : {other:?}"),
        }
    }
}
