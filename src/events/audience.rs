//! Règle d'audience des types d'événements (feature `events`) — contrat porté par
//! `./audience.sdd`.
//!
//! La règle d'audience d'un type (DSD `miryad-core/events`, `FR-6`, `DEC-4`) : pour un
//! événement donné, les utilisateurs de la crate qui peuvent le recevoir. Déclarée par
//! l'émetteur avec son type (`./config.sdd`), consultée à la remise par tout consommateur
//! qui agit pour un utilisateur (`triggers`, plus tard `notifications`). Un type sans règle
//! n'a pour audience personne — aucune audience implicite, pas même aux administrateurs.
//! La règle n'est jamais mise en cache et ne journalise aucune charge utile (`Must not` de
//! ./audience.sdd).

use async_trait::async_trait;
use sea_orm::DatabaseConnection;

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

#[cfg(test)]
mod tests {
    use super::Audience;
    use super::Event;
    use async_trait::async_trait;
    use sea_orm::DatabaseConnection;
    use sea_orm::DbBackend;
    use sea_orm::MockDatabase;

    /// Règle factice rendant une liste fixe, sans toucher la base — témoin d'appelabilité du
    /// trait, la consultation effective via `audience_of` est la case 13 de ./audience.sdd.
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

    /// Témoin minimal (aucun `Scenario` de ./audience.sdd n'est mobilisable avant la
    /// livraison d'`audience_of`, case 13) : le trait est objet-safe — nommable sous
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
}
