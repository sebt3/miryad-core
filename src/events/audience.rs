//! Règle d'audience des types d'événements (feature `events`) — contrat porté par
//! `./audience.sdd`.
//!
//! La règle d'audience d'un type (DSD `miryad-core/events`, `FR-6`, `DEC-4`) : pour un
//! événement donné, les utilisateurs de la crate qui peuvent le recevoir. Déclarée par
//! l'émetteur avec son type (`./config.sdd`), consultée à la remise par tout consommateur
//! qui agit pour un utilisateur (`triggers`, `notifications`). Un type sans règle
//! n'a pour audience personne — aucune audience implicite, pas même aux administrateurs.
//! La règle n'est jamais mise en cache et ne journalise aucune charge utile (`Must not` de
//! ./audience.sdd).

use async_trait::async_trait;
use sea_orm::DatabaseConnection;

use super::config::EventsConfig;
use super::entity::Model as Event;

/// La règle d'audience d'un type d'événement (`./audience.sdd`, DSD `miryad-core/events`,
/// `FR-6`, `DEC-4`) : déclarée par l'émetteur avec son type (`./config.sdd`), consultée à la
/// remise par tout consommateur qui agit pour un utilisateur.
#[async_trait]
pub trait Audience: Send + Sync + 'static {
    /// Les identifiants `miryad_users.id` des utilisateurs qui peuvent recevoir `event`,
    /// sous les droits **courants** (`./audience.sdd`, `Exposes`) — la liste rendue par la
    /// règle, telle quelle, jamais élargie.
    ///
    /// # Errors
    ///
    /// Tout `sea_orm::DbErr` rencontré par la règle, propagé nu (`./audience.sdd`, `Must`).
    async fn members(&self, db: &DatabaseConnection, event: &Event) -> Result<Vec<i32>, sea_orm::DbErr>;
}

/// L'audience de `event` : la règle du type `event.kind` posée dans `config`, consultée sous
/// les droits courants (`./audience.sdd`, `Exposes`) — liste vide, **sans aucune requête**, si
/// le type n'a pas de règle ou n'est pas déclaré ; sinon la liste rendue par la règle, telle
/// quelle, `DbErr` propagé nu ; aucune audience implicite aux administrateurs.
#[cfg_attr(not(any(feature = "triggers", feature = "notifications")), allow(dead_code))] // Case N6 de ./../notifications/consumer.sdd : appelants de production — ./../triggers/consumer.rs (feature `triggers`) et ./../notifications/consumer.rs (feature `notifications`) ; allow seulement sous une combinaison de /tooling.sdd sans aucun des deux, jamais un allow inconditionnel.
pub(crate) async fn audience_of(
    config: &EventsConfig,
    db: &DatabaseConnection,
    event: &Event,
) -> Result<Vec<i32>, sea_orm::DbErr> {
    match config.kinds().audience(&event.kind) {
        None => Ok(Vec::new()),
        Some(regle) => regle.members(db, event).await,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::Mutex;

    use super::Audience;
    use super::Event;
    use super::audience_of;
    use crate::events::config::EventKinds;
    use crate::events::config::EventsConfig;
    use async_trait::async_trait;
    use sea_orm::DatabaseConnection;
    use sea_orm::DbBackend;
    use sea_orm::MockDatabase;

    /// Règle factice rendant une liste fixe, sans toucher la base — témoin d'appelabilité du
    /// trait ; la consultation effective via `audience_of` est prouvée par les deux `Scenario`
    /// ci-dessous (case 13).
    struct RegleFactice(Vec<i32>);

    #[async_trait]
    impl Audience for RegleFactice {
        async fn members(
            &self,
            _db: &DatabaseConnection,
            _event: &Event,
        ) -> Result<Vec<i32>, sea_orm::DbErr> {
            Ok(self.0.clone())
        }
    }

    /// Règle témoin : rend la liste donnée et mémorise le `kind` de l'événement reçu, preuve
    /// que « la règle a reçu l'événement » (`Scenario` case 13).
    struct RegleTemoin {
        rend: Vec<i32>,
        recu: Mutex<Option<String>>,
    }

    #[async_trait]
    impl Audience for RegleTemoin {
        async fn members(&self, _db: &DatabaseConnection, event: &Event) -> Result<Vec<i32>, sea_orm::DbErr> {
            *self.recu.lock().expect("le mutex de test n'est pas empoigné") = Some(event.kind.clone());
            Ok(self.rend.clone())
        }
    }

    fn evenement() -> Event {
        Event {
            id: 1,
            kind: "feeds.entry.created".to_string(),
            scope: "feed/42".to_string(),
            payload: serde_json::json!({"entry": 7}),
            created_at: chrono::DateTime::parse_from_rfc3339("2026-11-26T12:00:00Z")
                .expect("fixture RFC 3339 valide")
                .with_timezone(&chrono::Utc),
            dedup_key: None,
        }
    }

    /// Témoin minimal (livré par la case 12) : le trait est objet-safe — nommable sous
    /// `dyn Audience` via un `Box` — et sa méthode unique est appelable par un objet
    /// dynamiquement typé, rendant la liste de la règle telle quelle.
    #[tokio::test]
    async fn trait_objet_safe_et_appelable() {
        let rule: Box<dyn Audience> = Box::new(RegleFactice(vec![3, 5]));
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let rendus = rule
            .members(&db, &evenement())
            .await
            .expect("la règle factice ne rend jamais d'erreur");
        assert_eq!(rendus, vec![3, 5], "la liste de la règle est rendue telle quelle");
    }

    /// Scenario « un type sans règle n'a personne pour audience » : un type déclaré par
    /// `register` (sans règle), une `MockDatabase` à file vide — `audience_of` rend une liste
    /// vide et le journal de la base reste vide, preuve qu'aucune requête n'a été faite
    /// (`Must` de ./audience.sdd).
    #[tokio::test]
    async fn scenario_un_type_sans_regle_na_personne_pour_audience() {
        let mut kinds = EventKinds::default();
        kinds
            .register("feeds.entry.created", "Une entrée de flux a été créée.")
            .expect("le type de test est dans la grammaire de ./model.sdd");
        let config = EventsConfig::new(kinds);
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let rendus = audience_of(&config, &db, &evenement())
            .await
            .expect("aucun.DbErr : le type sans règle ne consulte personne");
        assert!(rendus.is_empty(), "un type sans règle n'a pour audience personne");
        assert!(
            db.into_transaction_log().is_empty(),
            "aucune requête pour un type sans règle"
        );
    }

    /// Scenario « la règle du type est consultée » : un type déclaré avec une règle factice
    /// rendant `[3, 5]` — `audience_of` rend `[3, 5]` et la règle a reçu l'événement.
    #[tokio::test]
    async fn scenario_la_regle_du_type_est_consultee() {
        let mut kinds = EventKinds::default();
        let rule = Arc::new(RegleTemoin {
            rend: vec![3, 5],
            recu: Mutex::new(None),
        });
        kinds
            .register_with_audience(
                "feeds.entry.created",
                "Une entrée de flux a été créée.",
                Arc::clone(&rule) as Arc<dyn Audience>,
            )
            .expect("le type de test avec règle est valide");
        let config = EventsConfig::new(kinds);
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let event = evenement();
        let rendus = audience_of(&config, &db, &event)
            .await
            .expect("la règle factice ne rend jamais d'erreur");
        assert_eq!(rendus, vec![3, 5], "la liste de la règle est rendue telle quelle");
        let recu = rule.recu.lock().expect("le mutex de test n'est pas empoigné");
        assert_eq!(
            recu.as_deref(),
            Some("feeds.entry.created"),
            "la règle a reçu l'événement consulté"
        );
    }
}
