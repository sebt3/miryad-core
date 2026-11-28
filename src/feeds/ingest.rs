//! Écriture dédupliquée des entrées d'un flux (`./ingest.sdd`, DSD `miryad-core/feeds`
//! `FR-6`) : la seule écriture de la table des entrées, à la création d'un flux comme à chaque
//! lecture. Les insertions suivent l'ordre **inverse** de la liste reçue — la liste va du plus
//! récent au plus ancien, insérer du plus ancien au plus récent fait désigner un identifiant
//! plus grand par une entrée plus haute dans le document. Aucune transaction ouverte, aucun
//! événement, aucune suppression, pas touche aux états : la transaction et le verrou du flux
//! appartiennent à l'appelant (`Must not` de ./ingest.sdd).

use crate::feeds::entity::entry;
use crate::feeds::parse::ParsedEntry;
use chrono::DurationRound as _;
use chrono::{DateTime, Utc};
use sea_orm::ActiveModelTrait as _;
use sea_orm::ActiveValue::{NotSet, Set};
use sea_orm::ColumnTrait as _;
use sea_orm::ConnectionTrait;
use sea_orm::DbErr;
use sea_orm::EntityTrait as _;
use sea_orm::QueryFilter as _;
use sea_orm::sea_query::OnConflict;
use std::collections::HashMap;

/// Identités chargées ou insérées par lot (`./ingest.sdd`, `Must`) : 500 au plus par requête.
const LOT: usize = 500;

/// Stocke les entrées analysées d'un flux (`./ingest.sdd`, `Exposes`) et rend les identifiants
/// des entrées **ajoutées**, croissants. Les existantes de ce flux sont chargées par lots
/// d'identités de [`LOT`] au plus ; une identité absente est insérée, par lots, `ON CONFLICT
/// (feed_id, identity) DO NOTHING` — un [`DbErr::RecordNotInserted`] est un succès et ses
/// entrées ne sont pas des ajoutées. Une identité connue dont un des sept champs comparés
/// diffère est mise à jour, `fetched_at` compris ; identique à la microseconde près, elle n'est
/// pas écrite. Écriture sur la connexion reçue : transaction et verrou du flux appartiennent à
/// l'appelant.
///
/// # Errors
///
/// Tout `DbErr` de la base, propagé nu.
pub(crate) async fn store_entries<C: ConnectionTrait>(
    db: &C,
    feed_id: i32,
    entries: &[ParsedEntry],
    fetched_at: DateTime<Utc>,
) -> Result<Vec<i64>, DbErr> {
    let existantes = charger_existantes(db, feed_id, entries).await?;
    // Mise à jour : identité connue dont un des sept champs comparés diffère — `fetched_at`
    // écrit aussi, `identity` et `feed_id` laissés en place (`Must` de ./ingest.sdd).
    for entree in entries {
        let Some(existante) = existantes.get(&entree.identity) else {
            continue;
        };
        if champs_identiques(existante, entree) {
            continue;
        }
        entry::ActiveModel {
            id: Set(existante.id),
            feed_id: NotSet,
            identity: NotSet,
            title: Set(entree.title.clone()),
            link: Set(entree.link.clone()),
            summary: Set(entree.summary.clone()),
            content: Set(entree.content.clone()),
            author: Set(entree.author.clone()),
            published_at: Set(entree.published_at),
            updated_at: Set(entree.updated_at),
            fetched_at: Set(fetched_at),
        }
        .update(db)
        .await?;
    }
    // Insertions en ordre **inverse** de la liste reçue — la liste va du plus récent au plus
    // ancien, insérer du plus ancien au plus récent fait désigner un identifiant plus grand
    // par une entrée plus haute dans le document (`Must` de ./ingest.sdd).
    let neuves: Vec<&ParsedEntry> = entries
        .iter()
        .rev()
        .filter(|entree| !existantes.contains_key(&entree.identity))
        .collect();
    let mut ajoutees: Vec<i64> = Vec::with_capacity(neuves.len());
    for lot in neuves.chunks(LOT) {
        let lignes = lot.iter().map(|entree| entry::ActiveModel {
            id: NotSet,
            feed_id: Set(feed_id),
            identity: Set(entree.identity.clone()),
            title: Set(entree.title.clone()),
            link: Set(entree.link.clone()),
            summary: Set(entree.summary.clone()),
            content: Set(entree.content.clone()),
            author: Set(entree.author.clone()),
            published_at: Set(entree.published_at),
            updated_at: Set(entree.updated_at),
            fetched_at: Set(fetched_at),
        });
        match entry::Entity::insert_many(lignes)
            .on_conflict(
                OnConflict::columns([entry::Column::FeedId, entry::Column::Identity])
                    .do_nothing()
                    .to_owned(),
            )
            .exec(db)
            .await
        {
            // Lot tenté : relire ses identités neuves pour leurs identifiants. Sous le verrou
            // du flux que l'appelant détient (`Must` de ./ingest.sdd), toute ligne portant une
            // identité absente du chargement vient de ce lot — c'est bien une ajoutée.
            Ok(_) => {
                let identites: Vec<String> = lot.iter().map(|entree| entree.identity.clone()).collect();
                let lignes = entry::Entity::find()
                    .filter(entry::Column::FeedId.eq(feed_id))
                    .filter(entry::Column::Identity.is_in(identites))
                    .all(db)
                    .await?;
                ajoutees.extend(lignes.into_iter().map(|ligne| ligne.id));
            }
            // `RecordNotInserted` : toutes les lignes du lot existaient déjà (`DO NOTHING`) —
            // un succès, et aucune de ses entrées n'est une ajoutée (`Must` de ./ingest.sdd).
            Err(DbErr::RecordNotInserted) => {}
            Err(err) => return Err(err),
        }
    }
    ajoutees.sort_unstable();
    Ok(ajoutees)
}

/// Charge les entrées existantes de ce flux pour les identités reçues, par lots de [`LOT`]
/// identités au plus (`Must` de ./ingest.sdd), indexées par identité.
async fn charger_existantes<C: ConnectionTrait>(
    db: &C,
    feed_id: i32,
    entries: &[ParsedEntry],
) -> Result<HashMap<String, entry::Model>, DbErr> {
    let identites: Vec<String> = entries.iter().map(|entree| entree.identity.clone()).collect();
    let mut existantes: HashMap<String, entry::Model> = HashMap::new();
    for lot in identites.chunks(LOT) {
        let lignes = entry::Entity::find()
            .filter(entry::Column::FeedId.eq(feed_id))
            .filter(entry::Column::Identity.is_in(lot.iter().cloned()))
            .all(db)
            .await?;
        existantes.extend(lignes.into_iter().map(|ligne| (ligne.identity.clone(), ligne)));
    }
    Ok(existantes)
}

/// Les sept champs comparés d'une entrée sont-ils identiques ? `fetched_at` n'en fait pas
/// partie : une relecture du même document n'écrit rien (`Must` de ./ingest.sdd).
fn champs_identiques(existante: &entry::Model, entree: &ParsedEntry) -> bool {
    existante.title == entree.title
        && existante.link == entree.link
        && existante.author == entree.author
        && existante.summary == entree.summary
        && existante.content == entree.content
        && date_identique(existante.published_at, entree.published_at)
        && date_identique(existante.updated_at, entree.updated_at)
}

/// Deux dates optionnelles sont-elles identiques à la microseconde près — précision de
/// comparaison fixée par ./ingest.sdd, les deux côtés étant tronqués avant comparaison ?
fn date_identique(a: Option<DateTime<Utc>>, b: Option<DateTime<Utc>>) -> bool {
    a.map(au_microseconde) == b.map(au_microseconde)
}

/// Tronque un instant à la microseconde : le résidu de nanosecondes est abandonné des deux
/// côtés de la comparaison (`Must` de ./ingest.sdd). `duration_trunc` ne sort hors plage
/// qu'aux bornes extrêmes de `i64` de secondes, hors de portée des horodatages de flux.
fn au_microseconde(instant: DateTime<Utc>) -> DateTime<Utc> {
    instant
        .duration_trunc(chrono::TimeDelta::microseconds(1))
        .unwrap_or(instant)
}

#[cfg(test)]
mod tests {
    use super::ParsedEntry;
    use super::store_entries;
    use crate::feeds::entity::{entry, feed};
    use crate::migration::Migrator;
    use sea_orm::ActiveModelTrait as _;
    use sea_orm::ActiveValue::{NotSet, Set};
    use sea_orm::ColumnTrait as _;
    use sea_orm::ConnectOptions;
    use sea_orm::Database;
    use sea_orm::DatabaseConnection;
    use sea_orm::EntityTrait as _;
    use sea_orm::Order;
    use sea_orm::QueryFilter as _;
    use sea_orm::QueryOrder as _;
    use sea_orm_migration::MigratorTrait as _;

    // ── Banc ──
    //
    // SQLite en mémoire monté par le `Migrator` de la crate (la migration du module `feeds` y
    // est chaînée depuis la case F3), une seule connexion — patron de ./entity.rs et de
    // `../notifications/consumer.rs`. Les flux sont insérés par l'entité `feed` directement :
    // le service de création (./subscriptions.rs, case F11) n'existe pas encore.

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

    /// Instant fixe de fixture (`minute` minutes après minuit le 29 novembre 2026), zéro
    /// nanoseconde résiduelle : aucune horloge de test ne filtre dans les assertions.
    fn instant_fixe(minute: u32) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::parse_from_rfc3339(&format!("2026-11-29T00:{minute:02}:00Z"))
            .expect("instant de fixture RFC 3339 valide")
            .with_timezone(&chrono::Utc)
    }

    /// Instant à la nanoseconde : minuit le 29 novembre 2026 plus `nanosecondes` résiduelles —
    /// matière du Scenario « rejouer n'écrit rien » (dates à la nanoseconde comprises).
    fn instant_na(nanosecondes: u32) -> chrono::DateTime<chrono::Utc> {
        instant_fixe(0) + chrono::TimeDelta::nanoseconds(i64::from(nanosecondes))
    }

    /// Entrée de test complète (sept champs renseignés), identité `id-{index:04}`.
    fn entree_test(
        index: usize,
        publiee: Option<chrono::DateTime<chrono::Utc>>,
        modifiee: Option<chrono::DateTime<chrono::Utc>>,
    ) -> ParsedEntry {
        ParsedEntry {
            identity: format!("id-{index:04}"),
            title: Some(format!("Entrée {index}")),
            link: Some(format!("https://exemple.org/{index}")),
            author: Some("Alice".to_string()),
            summary: Some("<p>résumé</p>".to_string()),
            content: Some("<p>corps</p>".to_string()),
            published_at: publiee,
            updated_at: modifiee,
        }
    }

    /// Insère un flux (`url_hash` distinct) par l'entité `feed` et rend sa ligne.
    async fn inserer_flux(db: &DatabaseConnection, hash: &str, url: &str) -> feed::Model {
        feed::ActiveModel {
            id: NotSet,
            url_hash: Set(hash.to_string()),
            url: Set(url.to_string()),
            title: NotSet,
            etag: NotSet,
            last_modified: NotSet,
            last_fetched_at: NotSet,
            last_success_at: NotSet,
            next_fetch_at: Set(instant_fixe(1)),
            created_at: Set(instant_fixe(1)),
            failure_count: Set(0),
        }
        .insert(db)
        .await
        .expect("le flux de test s'insère")
    }

    /// Les entrées d'un flux, triées par identifiant croissant.
    async fn entrees_de(db: &DatabaseConnection, feed_id: i32) -> Vec<entry::Model> {
        entry::Entity::find()
            .filter(entry::Column::FeedId.eq(feed_id))
            .order_by(entry::Column::Id, Order::Asc)
            .all(db)
            .await
            .expect("la lecture des entrées réussit")
    }

    // ── Scénarios ──

    /// Scenario « les entrées neuves sont ajoutées dans l'ordre inverse » : trois entrées
    /// listées de la plus récente à la plus ancienne → trois identifiants croissants, le plus
    /// grand pour la première de la liste. La morsure est l'ordre d'insertion : insérer dans
    /// l'ordre de la liste donnerait le plus grand identifiant à la plus ancienne.
    #[tokio::test]
    async fn scenario_les_entrees_neuves_sont_ajoutees_dans_l_ordre_inverse() {
        let db = db_migree().await;
        let flux = inserer_flux(&db, "hash-ordre", "https://exemple.org/ordre.xml").await;
        let tete = entree_test(1, Some(instant_fixe(30)), Some(instant_fixe(30)));
        let milieu = entree_test(2, Some(instant_fixe(20)), Some(instant_fixe(20)));
        let queue = entree_test(3, Some(instant_fixe(10)), Some(instant_fixe(10)));
        let rendu = store_entries(&db, flux.id, &[tete, milieu, queue], instant_fixe(40))
            .await
            .expect("le stockage réussit");
        assert_eq!(rendu.len(), 3, "trois ajoutées");
        assert!(
            rendu.windows(2).all(|pair| pair[0] < pair[1]),
            "les identifiants rendus sont croissants : {rendu:?}"
        );
        let lignes = entrees_de(&db, flux.id).await;
        assert_eq!(lignes.len(), 3, "trois lignes en base");
        let id_de = |titre: &str| -> i64 {
            lignes
                .iter()
                .find(|ligne| ligne.title.as_deref() == Some(titre))
                .unwrap_or_else(|| panic!("la ligne « {titre} » existe"))
                .id
        };
        assert_eq!(
            id_de("Entrée 1"),
            *rendu.last().expect("trois identifiants rendus"),
            "le plus grand identifiant désigne la première de la liste (plus récente)"
        );
        assert_eq!(
            id_de("Entrée 3"),
            rendu[0],
            "le plus petit identifiant désigne la dernière de la liste (plus ancienne)"
        );
    }

    /// Scenario « rejouer n'écrit rien » : mêmes entrées, dates à la nanoseconde comprises,
    /// déjà stockées, relecture avec une date de lecture plus tardive → aucune ajoutée et
    /// aucune ligne modifiée, prouvé par `fetched_at` re lu inchangé à la nanoseconde près
    /// (`fetched_at` ne participe pas à la comparaison de changement).
    #[tokio::test]
    async fn scenario_rejouer_n_ecrit_rien() {
        let db = db_migree().await;
        let flux = inserer_flux(&db, "hash-rejeu", "https://exemple.org/rejeu.xml").await;
        let publiee = instant_na(123_456_789);
        let modifiee = instant_na(987_654_321);
        let entrees: Vec<ParsedEntry> = (1..=3)
            .map(|index| entree_test(index, Some(publiee), Some(modifiee)))
            .collect();
        let premiere_lecture = instant_fixe(10);
        let rendu = store_entries(&db, flux.id, &entrees, premiere_lecture)
            .await
            .expect("le premier stockage réussit");
        assert_eq!(rendu.len(), 3, "les trois entrées sont d'abord ajoutées");
        let seconde_lecture = instant_fixe(20);
        let rendu = store_entries(&db, flux.id, &entrees, seconde_lecture)
            .await
            .expect("la relecture réussit");
        assert!(rendu.is_empty(), "aucune ajoutée au rejeu : {rendu:?}");
        let lignes = entrees_de(&db, flux.id).await;
        assert_eq!(lignes.len(), 3, "toujours trois lignes");
        for ligne in &lignes {
            assert_eq!(
                ligne.fetched_at, premiere_lecture,
                "identité {} : aucune ligne modifiée, `fetched_at` inchangé",
                ligne.identity
            );
            assert_eq!(
                ligne.published_at,
                Some(publiee),
                "identité {} : `published_at` inchangé à la nanoseconde",
                ligne.identity
            );
        }
    }

    /// Scenario « une entrée changée est mise à jour sans être ajoutée » : le titre change →
    /// aucune ajoutée, même identifiant, nouveau titre et nouvelle date de lecture.
    #[tokio::test]
    async fn scenario_une_entree_changee_est_mise_a_jour_sans_etre_ajoutee() {
        let db = db_migree().await;
        let flux = inserer_flux(&db, "hash-titre", "https://exemple.org/titre.xml").await;
        let entree = entree_test(1, Some(instant_fixe(10)), Some(instant_fixe(11)));
        let ajoutees = store_entries(&db, flux.id, std::slice::from_ref(&entree), instant_fixe(12))
            .await
            .expect("le premier stockage réussit");
        assert_eq!(ajoutees.len(), 1, "l'entrée est d'abord ajoutée");
        let changee = ParsedEntry {
            title: Some("Titre nouveau".to_string()),
            ..entree.clone()
        };
        let rendu = store_entries(&db, flux.id, std::slice::from_ref(&changee), instant_fixe(20))
            .await
            .expect("le second stockage réussit");
        assert!(rendu.is_empty(), "aucune ajoutée : {rendu:?}");
        let lignes = entrees_de(&db, flux.id).await;
        assert_eq!(lignes.len(), 1, "une seule ligne, pas d'ajout");
        let ligne = lignes.first().expect("la ligne de l'entrée");
        assert_eq!(ligne.id, ajoutees[0], "même identifiant");
        assert_eq!(
            ligne.title.as_deref(),
            Some("Titre nouveau"),
            "le nouveau titre est écrit"
        );
        assert_eq!(
            ligne.fetched_at,
            instant_fixe(20),
            "la nouvelle date de lecture est écrite"
        );
    }

    /// Scenario « une même identité vit dans deux flux » : la même entrée pour les flux 1 et 2
    /// est ajoutée par chacun — deux lignes, deux identifiants.
    #[tokio::test]
    async fn scenario_une_meme_identite_vit_dans_deux_flux() {
        let db = db_migree().await;
        let flux_un = inserer_flux(&db, "hash-un", "https://exemple.org/un.xml").await;
        let flux_deux = inserer_flux(&db, "hash-deux", "https://exemple.org/deux.xml").await;
        let entree = entree_test(1, Some(instant_fixe(10)), Some(instant_fixe(10)));
        let premier = store_entries(&db, flux_un.id, std::slice::from_ref(&entree), instant_fixe(20))
            .await
            .expect("le stockage du flux 1 réussit");
        let second = store_entries(&db, flux_deux.id, std::slice::from_ref(&entree), instant_fixe(20))
            .await
            .expect("le stockage du flux 2 réussit");
        assert_eq!(premier.len(), 1, "le flux 1 l'ajoute");
        assert_eq!(second.len(), 1, "le flux 2 l'ajoute");
        assert_ne!(premier[0], second[0], "deux lignes distinctes, deux identifiants");
        let lignes_un = entrees_de(&db, flux_un.id).await;
        let lignes_deux = entrees_de(&db, flux_deux.id).await;
        assert_eq!(lignes_un.len(), 1, "une ligne pour le flux 1");
        assert_eq!(lignes_deux.len(), 1, "une ligne pour le flux 2");
    }

    /// Scenario « un grand document est traité en entier » : 1 201 entrées, deux appels →
    /// 1 201 ajoutées (identifiants croissants), puis aucune. Les lots de 500 identités
    /// (chargement et insertion) restent sous la limite SQLite de variables par requête
    /// (`SQLITE_LIMIT_VARIABLE_NUMBER` : 32766 sur les versions récentes) : 1 201 < 32766,
    /// les trois lots de 500 au plus tiennent sans éclater la limite.
    #[tokio::test]
    async fn scenario_un_grand_document_est_traite_en_entier() {
        let db = db_migree().await;
        let flux = inserer_flux(&db, "hash-grand", "https://exemple.org/grand.xml").await;
        let base = instant_fixe(0);
        let entrees: Vec<ParsedEntry> = (0..1_201usize)
            .map(|index| {
                let date = base + chrono::TimeDelta::seconds(i64::try_from(index).expect("index"));
                entree_test(index, Some(date), Some(date))
            })
            .collect();
        let rendu = store_entries(&db, flux.id, &entrees, instant_fixe(30))
            .await
            .expect("le premier stockage réussit");
        assert_eq!(rendu.len(), 1_201, "les 1 201 entrées sont ajoutées");
        assert!(
            rendu.windows(2).all(|pair| pair[0] < pair[1]),
            "les identifiants rendus sont croissants"
        );
        let rendu = store_entries(&db, flux.id, &entrees, instant_fixe(40))
            .await
            .expect("le rejeu réussit");
        assert!(rendu.is_empty(), "aucune ajoutée au rejeu");
        assert_eq!(
            entrees_de(&db, flux.id).await.len(),
            1_201,
            "toujours 1 201 lignes"
        );
    }
}
