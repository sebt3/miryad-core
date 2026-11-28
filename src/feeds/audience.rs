//! L'événement « nouvelle entrée » des flux et ses destinataires (feature `feeds`) — contrat
//! porté par `./audience.sdd` (DSD `miryad-core/feeds`, `FR-3`, `FR-9` ; `miryad-core/events`,
//! `FR-6`).
//!
//! [`FEED_ENTRY_CREATED`] est le type émis par le poll (`./poll.sdd`) quand une entrée nouvelle
//! est ingérée ; sa portée, [`feed_scope`], nomme le flux. [`FeedAudience`] est la règle
//! d'audience déclarée avec le type par [`register_feed_events`] : les `user_id` des abonnés du
//! flux, sous les abonnements **courants** — personne d'autre, jamais un administrateur ni le
//! système, et la charge utile n'est jamais lue (`Must not` de ./audience.sdd).

use async_trait::async_trait;
use sea_orm::ColumnTrait;
use sea_orm::DatabaseConnection;
use sea_orm::DbErr;
use sea_orm::EntityTrait;
use sea_orm::QueryFilter;
use std::sync::Arc;

use super::entity::subscription;
use crate::events::audience::Audience;
use crate::events::config::EventKinds;
use crate::events::entity::Model as Event;
use crate::events::error::EventsError;

/// Type d'événement émis à chaque entrée nouvelle d'un flux (`./audience.sdd`, `Exposes`).
pub const FEED_ENTRY_CREATED: &str = "feeds.entry.created";

/// La portée d'un flux — `feeds/{feed_id}` (`./audience.sdd`, `Exposes`) : la seule forme que
/// [`FeedAudience`] sait lire.
#[must_use]
pub fn feed_scope(feed_id: i32) -> String {
    format!("feeds/{feed_id}")
}

/// L'identifiant de flux nommé par une portée : exactement `feeds/<entier strictement positif
/// sans signe ni zéro de tête>` (`Must` de ./audience.sdd) — `None` pour toute autre forme,
/// y compris un nombre trop grand pour `i32`. Aucun `unwrap` : préfixe retiré par
/// `strip_prefix`, premier octet exigé chiffre et non nul (`+`, `-`, `0` et `01` sont ainsi
/// refusés), octets suivants exigés chiffres, puis `parse` qui rend `None` sur le débordement
/// au lieu de déborder.
fn feed_id_dans_portee(portee: &str) -> Option<i32> {
    let chiffres = portee.strip_prefix("feeds/")?;
    let mut octets = chiffres.as_bytes().iter();
    let premier = *octets.next()?;
    if premier == b'0' || !premier.is_ascii_digit() {
        return None;
    }
    if !octets.all(u8::is_ascii_digit) {
        return None;
    }
    chiffres.parse::<i32>().ok()
}

/// La règle d'audience de [`FEED_ENTRY_CREATED`] (`./audience.sdd`, `Exposes`) : les abonnés du
/// flux nommé par la portée, sous les abonnements courants.
#[derive(Clone, Copy, Debug, Default)]
pub struct FeedAudience;

#[async_trait]
impl Audience for FeedAudience {
    async fn members(&self, db: &DatabaseConnection, event: &Event) -> Result<Vec<i32>, DbErr> {
        // Portée malformée ou étrangère : personne, **sans aucune requête** (`Must`). La
        // charge utile n'est jamais lue (`Must not`).
        let Some(feed_id) = feed_id_dans_portee(&event.scope) else {
            return Ok(Vec::new());
        };
        // Les abonnements COURANTS du flux : une simple lecture de la table d'abonnement,
        // sans clé étrangère ni filtre supplémentaire — aucun administrateur ni compte
        // système ajouté (`Must not`).
        let abonnes = subscription::Entity::find()
            .filter(subscription::Column::FeedId.eq(feed_id))
            .all(db)
            .await?;
        Ok(abonnes.into_iter().map(|ligne| ligne.user_id).collect())
    }
}

/// Déclare [`FEED_ENTRY_CREATED`] dans le registre de l'hôte, avec `FeedAudience` (`./audience.sdd`,
/// `Exposes`).
///
/// # Errors
///
/// [`EventsError::InvalidRegistration`] (`MRD-EVENTS-007`) si le type est déjà déclaré ou si
/// `register_with_audience` refuse (`./../events/config.sdd`).
pub fn register_feed_events(kinds: &mut EventKinds) -> Result<(), EventsError> {
    kinds.register_with_audience(
        FEED_ENTRY_CREATED,
        "New entry in a subscribed feed",
        Arc::new(FeedAudience),
    )
}

#[cfg(test)]
mod tests {
    use super::Event;
    use super::FEED_ENTRY_CREATED;
    use super::FeedAudience;
    use super::feed_scope;
    use super::register_feed_events;
    use crate::events::audience::Audience;
    use crate::events::config::EventKinds;
    use crate::events::error::EventsError;
    use crate::feeds::entity::{feed, subscription};
    use crate::migration::Migrator;
    use sea_orm::ActiveModelTrait as _;
    use sea_orm::ActiveValue::Set;
    use sea_orm::ColumnTrait as _;
    use sea_orm::ConnectOptions;
    use sea_orm::Database;
    use sea_orm::DatabaseConnection;
    use sea_orm::DbBackend;
    use sea_orm::EntityTrait as _;
    use sea_orm::ExprTrait as _;
    use sea_orm::MockDatabase;
    use sea_orm::QueryFilter as _;
    use sea_orm_migration::MigratorTrait as _;

    // ── Banc ─────────────────────────────────────────────────────────────────────────
    //
    // SQLite en mémoire monté par le `Migrator` de la crate (les tables `miryad_feeds*` y
    // sont chaînées depuis la case F3), une seule connexion — sinon chaque connexion du pool
    // verrait sa propre base mémoire (patron de ./entity.rs).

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

    /// Instant fixe de fixture : aucune horloge de test ne filtre dans les assertions.
    fn instant_fixe(minute: u32) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::parse_from_rfc3339(&format!("2026-11-29T00:{minute:02}:00Z"))
            .expect("instant de fixture RFC 3339 valide")
            .with_timezone(&chrono::Utc)
    }

    /// Abonnés nommés du `Scenario` : de simples `user_id` (la table d'abonnement ne porte
    /// aucune clé étrangère, `./entity.sdd` — aucun compte `miryad_users` n'est nécessaire).
    const ANA: i32 = 11;
    const BEN: i32 = 12;
    const CAM: i32 = 13;

    /// Insère un flux identifiable (`hash` dans l'unique `url_hash`) et rend sa ligne.
    async fn inserer_flux(db: &DatabaseConnection, hash: &str) -> feed::Model {
        feed::ActiveModel {
            id: sea_orm::ActiveValue::NotSet,
            url_hash: Set(format!("hash-{hash}")),
            url: Set(format!("https://exemple.org/{hash}.xml")),
            title: Set(None),
            etag: Set(None),
            last_modified: Set(None),
            last_fetched_at: Set(None),
            last_success_at: Set(None),
            next_fetch_at: Set(instant_fixe(1)),
            created_at: Set(instant_fixe(2)),
            failure_count: Set(0),
        }
        .insert(db)
        .await
        .expect("le flux de fixture s'insère")
    }

    /// Abonne `user_id` au flux `feed_id` (par l'entité `subscription`, `./entity.sdd`).
    async fn abonner(db: &DatabaseConnection, user_id: i32, feed_id: i32) {
        subscription::ActiveModel {
            id: sea_orm::ActiveValue::NotSet,
            user_id: Set(user_id),
            feed_id: Set(feed_id),
            created_at: Set(instant_fixe(3)),
        }
        .insert(db)
        .await
        .expect("l'abonnement de fixture s'insère");
    }

    /// Événement de type [`FEED_ENTRY_CREATED`] de portée donnée. Sa charge utile est une
    /// SENTINELLE que la règle ne doit jamais lire (`Must not` de ./audience.sdd).
    fn evenement_portee(portee: &str) -> Event {
        Event {
            id: 1,
            kind: FEED_ENTRY_CREATED.to_string(),
            scope: portee.to_string(),
            payload: serde_json::json!({"sentinelle": "jamais lue par l'audience"}),
            created_at: instant_fixe(4),
            dedup_key: None,
        }
    }

    /// Scenario « les abonnés du flux, et eux seuls » : base SQLite migrée, `ana` et `ben`
    /// abonnés au flux 1, `cam` au flux 2 ; `members` sur un événement de portée
    /// `feed_scope(flux 1)` rend `{ana, ben}` (triée), puis `ana` seule après le désabonnement
    /// de `ben` — preuve des abonnements **courants** (`Must` de ./audience.sdd). `cam`
    /// n'apparaît dans aucune liste.
    #[tokio::test]
    async fn scenario_les_abonnes_du_flux_et_eux_seuls() {
        let db = db_migree().await;
        let flux1 = inserer_flux(&db, "un").await;
        let flux2 = inserer_flux(&db, "deux").await;
        assert_eq!((flux1.id, flux2.id), (1, 2), "les flux du Scenario sont 1 et 2");
        abonner(&db, ANA, flux1.id).await;
        abonner(&db, BEN, flux1.id).await;
        abonner(&db, CAM, flux2.id).await;

        let mut rendus = FeedAudience
            .members(&db, &evenement_portee(&feed_scope(flux1.id)))
            .await
            .expect("la lecture des abonnés du flux 1 réussit");
        rendus.sort_unstable();
        assert_eq!(rendus, vec![ANA, BEN], "ana et ben, abonnés du flux 1");

        // ben se désabonne : suppression de sa ligne d'abonnement.
        let retire = subscription::Entity::delete_many()
            .filter(
                subscription::Column::FeedId
                    .eq(flux1.id)
                    .and(subscription::Column::UserId.eq(BEN)),
            )
            .exec(&db)
            .await
            .expect("le désabonnement de ben s'exécute");
        assert_eq!(
            retire.rows_affected, 1,
            "la ligne d'abonnement de ben est retirée"
        );

        let mut rendus = FeedAudience
            .members(&db, &evenement_portee(&feed_scope(flux1.id)))
            .await
            .expect("la relecture des abonnés du flux 1 réussit");
        rendus.sort_unstable();
        assert_eq!(
            rendus,
            vec![ANA],
            "ana seule : la règle lit les abonnements COURANTS"
        );
    }

    /// Scenario « une portée étrangère n'a personne » : `MockDatabase` **sans aucune attente**,
    /// la preuve du « sans requête » du patron de `../events/audience.rs` — (i) toute requête
    /// sur cette base rendrait un `DbErr` visible (file de résultats vide) et le test échoue
    /// alors sur l'appel lui-même ; (ii) le journal des transactions doit rester vide, preuve
    /// directe qu'aucun énoncé n'a été émis. Patron retenu sur l'alternative « SQLite sans
    /// tables » : une erreur d'accès à une table absente prouverait moins qu'un journal vide
    /// affirmant « zéro énoncé ».
    #[tokio::test]
    async fn scenario_une_portee_etrangere_na_personne() {
        let db = MockDatabase::new(DbBackend::Sqlite).into_connection();
        for portee in [
            "feeds",
            "feeds/",
            "feeds/0",
            "feeds/01",
            "feeds/+1",
            "feeds/1/x",
            "workflow/1",
        ] {
            let rendus = FeedAudience
                .members(&db, &evenement_portee(portee))
                .await
                .unwrap_or_else(|err| panic!("aucune requête n'est attendue pour {portee:?} : {err}"));
            assert!(rendus.is_empty(), "portée {portee:?} : personne");
        }
        assert!(
            db.into_transaction_log().is_empty(),
            "aucune requête pour une portée malformée ou étrangère"
        );
    }

    /// Scenario « le type se déclare une fois avec son audience » : registre neuf,
    /// `register_feed_events` réussit, `FEED_ENTRY_CREATED` est déclaré et porte une audience
    /// (`audience(name).is_some()`) ; la seconde appelle rend `InvalidRegistration` (`007`).
    #[test]
    fn scenario_le_type_se_declare_une_fois_avec_son_audience() {
        let mut kinds = EventKinds::default();
        register_feed_events(&mut kinds).expect("la première déclaration du type réussit");
        assert!(kinds.contains(FEED_ENTRY_CREATED), "le type est déclaré");
        assert!(
            kinds.audience(FEED_ENTRY_CREATED).is_some(),
            "le type porte une audience (`register_with_audience`)"
        );
        match register_feed_events(&mut kinds) {
            Err(err) => {
                assert_eq!(err, EventsError::InvalidRegistration, "{err}");
                assert_eq!(err.code(), "MRD-EVENTS-007");
            }
            Ok(()) => panic!("la seconde déclaration du type doit être refusée"),
        }
    }
}
