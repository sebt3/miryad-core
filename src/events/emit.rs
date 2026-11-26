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
use sea_orm::NotSet;

use super::config::current;
use super::entity::ActiveModel;
use super::error::EventsError;
use super::error::EventsFailure;
use super::model::NewEvent;
use super::model::validate_payload;
use super::model::validate_scope;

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
}
