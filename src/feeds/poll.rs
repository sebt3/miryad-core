//! Interrogation des flux dus (`./poll.sdd`, DSD `miryad-core/feeds` `FR-6`, `FR-7`, `FR-9`) :
//! le corps idempotent du poll — réserver les flux échus par une mise à jour conditionnelle,
//! les récupérer hors de toute transaction avec leurs validateurs stockés, stocker les entrées,
//! replanifier. Un échec réseau ou d'analyse espace le flux (recul borné) et n'interrompt pas
//! le lot ; un `DbErr` interrompt l'appel et remonte. `./step.sdd` (case F16) en fait un step
//! de workflow.
//!
//! Case F14 : réservation, échecs, recul et `304`. Case F15 : la transaction de succès —
//! verrou, `store_entries`, émission des `FEED_ENTRY_CREATED` des entrées nouvelles d'un flux
//! déjà lu, dates, compteur et échéance.

use sea_orm::ColumnTrait as _;
use sea_orm::ConnectionTrait;
use sea_orm::DatabaseConnection;
use sea_orm::EntityTrait as _;
use sea_orm::Order;
use sea_orm::QueryFilter as _;
use sea_orm::QueryOrder as _;
use sea_orm::QuerySelect as _;
use sea_orm::TransactionTrait as _;
use sea_orm::entity::prelude::DateTimeUtc;
use sea_orm::sea_query::Expr;

use super::audience::FEED_ENTRY_CREATED;
use super::audience::feed_scope;
use super::config::FeedsLimits;
use super::config::FeedsService;
use super::entity::feed;
use super::error::FeedsError;
use super::error::FeedsFailure;
use super::fetch::FetchOutcome;
use super::fetch::Validators;
use super::ingest::store_entries;
use super::parse::ParsedFeed;
use super::parse::parse_feed;
use crate::events::config::EventsConfig;
use crate::events::config::current;
use crate::events::emit::emit_once_avec;
use crate::events::error::EventsFailure;
use crate::events::model::NewEvent;

/// Bilan d'un cycle d'interrogation (`./poll.sdd`, `Exposes`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct PollReport {
    /// Flux réservés par ce cycle (bail pris).
    pub claimed: u64,
    /// Flux dont le contenu a été lu et stocké.
    pub fetched: u64,
    /// Flux revalidés sans contenu nouveau (`304`).
    pub not_modified: u64,
    /// Flux dont la récupération ou l'analyse a échoué.
    pub failed: u64,
    /// Entrées nouvelles écrites par ce cycle.
    pub new_entries: u64,
}

/// Interroge les flux dus (`./poll.sdd`, `Exposes`) : lit la configuration du journal
/// d'événements (`../events/config.sdd`) puis appelle la couture à l'instant courant.
///
/// # Errors
///
/// [`FeedsError::NotConfigured`] (`MRD-FEEDS-005`) si la configuration d'`events` n'est pas
/// posée ou si [`FEED_ENTRY_CREATED`] n'est pas déclaré ; tout `DbErr` nu par
/// [`FeedsFailure::Db`].
pub async fn poll_due(service: &FeedsService) -> Result<PollReport, FeedsFailure> {
    let events = current().map_err(|_| FeedsError::NotConfigured)?;
    poll_due_avec(service, events, chrono::Utc::now()).await
}

/// Le corps idempotent du poll, configuration et instant en paramètre (`./poll.sdd`, `Must`).
///
/// # Errors
///
/// [`FeedsError::NotConfigured`] (`MRD-FEEDS-005`) si `FEED_ENTRY_CREATED` n'est pas déclaré
/// dans le registre porté par `events` ; tout `DbErr` nu par [`FeedsFailure::Db`] — un `DbErr`
/// interrompt l'appel. Celui de la transaction de succès a au préalable espacé le flux comme
/// un échec (amendement 2026-11-29, `OI-9`) ; les autres le laissent réservé jusqu'à
/// l'expiration du bail.
pub(crate) async fn poll_due_avec(
    service: &FeedsService,
    events: &EventsConfig,
    now: DateTimeUtc,
) -> Result<PollReport, FeedsFailure> {
    // Avant toute réservation (`Must`) : le type doit être **déclaré** — le même test
    // qu'`emit_once_avec` (`../events/emit.rs`, `EventKinds::contains`), pour qu'un registre
    // qui refuserait l'émission refuse ici la réservation avec le même `005`.
    if !events.kinds().contains(FEED_ENTRY_CREATED) {
        return Err(FeedsError::NotConfigured.into());
    }
    let bornes = service.limits();
    let db = service.db();
    // Sélection : au plus `poll_batch` flux échus, les plus anciennes échéances d'abord
    // (`Must`, `FR-7`).
    let dus = feed::Entity::find()
        .filter(feed::Column::NextFetchAt.lte(now))
        .order_by(feed::Column::NextFetchAt, Order::Asc)
        .order_by(feed::Column::Id, Order::Asc)
        .limit(bornes.poll_batch)
        .all(db)
        .await?;
    let mut rapport = PollReport::default();
    for flux in dus {
        // Réservation juste avant traitement : une mise à jour conditionnelle unique (`Must`,
        // `FR-7`) — zéro ligne touchée signifie qu'un autre poll a déjà pris le flux.
        let reserve = feed::Entity::update_many()
            .col_expr(
                feed::Column::NextFetchAt,
                Expr::value(apres(now, bornes.lease_secs)),
            )
            .filter(feed::Column::Id.eq(flux.id))
            .filter(feed::Column::NextFetchAt.lte(now))
            .exec(db)
            .await?;
        if reserve.rows_affected == 0 {
            continue;
        }
        rapport.claimed = rapport.claimed.saturating_add(1);
        match traiter_flux(service, events, &flux, now, &bornes).await? {
            Issue::Lu(ajoutees) => {
                rapport.fetched = rapport.fetched.saturating_add(1);
                rapport.new_entries = rapport.new_entries.saturating_add(ajoutees);
            }
            Issue::SansChangement => rapport.not_modified = rapport.not_modified.saturating_add(1),
            Issue::Echec => rapport.failed = rapport.failed.saturating_add(1),
        }
    }
    Ok(rapport)
}

/// Issue du traitement d'un flux réservé (`./poll.sdd`, `Must`) : contenu lu avec le nombre
/// d'entrées ajoutées, revalidation `304` sans changement, ou échec.
enum Issue {
    Lu(u64),
    SansChangement,
    Echec,
}

/// Traiter un flux réservé : récupération **hors transaction** avec les validateurs stockés,
/// puis replanification selon l'issue. Un échec de récupération ou d'analyse espace le flux et
/// ne remonte pas ; seul un `DbErr` remonte (`Must`).
async fn traiter_flux(
    service: &FeedsService,
    events: &EventsConfig,
    flux: &feed::Model,
    now: DateTimeUtc,
    bornes: &FeedsLimits,
) -> Result<Issue, FeedsFailure> {
    let db = service.db();
    let validateurs = Validators {
        etag: flux.etag.clone(),
        last_modified: flux.last_modified.clone(),
    };
    // Une URL stockée malformée est un échec de récupération comme les autres (`002`).
    let Ok(url) = reqwest::Url::parse(&flux.url) else {
        echec(db, flux, now, bornes).await?;
        return Ok(Issue::Echec);
    };
    match service.fetcher().fetch(&url, &validateurs).await {
        Err(_defaut) => {
            echec(db, flux, now, bornes).await?;
            Ok(Issue::Echec)
        }
        Ok(FetchOutcome::NotModified) => {
            // `304` : seul le suivi bouge — dates, compteur, échéance (`Must`) ; entrées,
            // titre et validateurs restent en place.
            feed::Entity::update_many()
                .col_expr(feed::Column::LastFetchedAt, Expr::value(Some(now)))
                .col_expr(feed::Column::LastSuccessAt, Expr::value(Some(now)))
                .col_expr(feed::Column::FailureCount, Expr::value(0))
                .col_expr(
                    feed::Column::NextFetchAt,
                    Expr::value(apres(now, bornes.fetch_interval_secs)),
                )
                .filter(feed::Column::Id.eq(flux.id))
                .exec(db)
                .await?;
            Ok(Issue::SansChangement)
        }
        Ok(FetchOutcome::Fetched { body, validators }) => {
            let analyse = match parse_feed(&body, &url, bornes.max_entries_per_fetch) {
                Ok(analyse) => analyse,
                Err(_defaut) => {
                    echec(db, flux, now, bornes).await?;
                    return Ok(Issue::Echec);
                }
            };
            let tx = db.begin().await?;
            match succes_dans_tx(&tx, events, flux, &analyse, &validators, now, bornes).await {
                Ok(ajoutees) => {
                    tx.commit().await?;
                    Ok(Issue::Lu(ajoutees))
                }
                Err(defaut) => {
                    rollback(tx).await;
                    // Amendement 2026-11-29 (`OI-9`, ./poll.sdd `Must`) : un `DbErr` de la
                    // transaction de succès (verrou, `store_entries`, écriture d'un événement
                    // ou du flux) espace le flux comme un échec de récupération, hors transaction
                    // et au mieux — l'échec de cette écriture est tracé et ignoré — puis
                    // l'erreur d'origine remonte et interrompt l'appel comme avant. Un refus
                    // d'émission devenu `NotConfigured` (`005`) ne tient pas au flux : il
                    // n'espace rien.
                    if matches!(defaut, FeedsFailure::Db(_))
                        && let Err(_defaut_recul) = echec(db, flux, now, bornes).await
                    {
                        tracing::warn!(
                            feed_id = flux.id,
                            code = "MRD-FEEDS-002",
                            "feeds poll: backoff after success transaction failure failed"
                        );
                    }
                    Err(defaut)
                }
            }
        }
    }
}

/// La transaction de succès (`./poll.sdd`, `Must`, case F15) : verrou exclusif de la ligne du
/// flux, `store_entries`, puis — pour chaque entrée ajoutée, **seulement si le flux avait déjà
/// un `last_success_at`** (relu sur la ligne verrouillée, avant `store_entries`) — émission de
/// `FEED_ENTRY_CREATED` par `emit_once_avec` (`../events/emit.rs`) : portée [`feed_scope`],
/// charge utile `{"feed_id", "entry_id"}`, clé `feeds-entry:{entry_id}`, dans l'ordre croissant
/// des identifiants rendus par `store_entries`. Un refus d'émission qui n'est pas un `DbErr`
/// devient [`FeedsError::NotConfigured`] (`005`) et interrompt l'appel ; le `DbErr` remonte nu.
/// Flux disparu sous le verrou : rien n'est écrit.
async fn succes_dans_tx<C: ConnectionTrait>(
    tx: &C,
    events: &EventsConfig,
    flux: &feed::Model,
    analyse: &ParsedFeed,
    validateurs: &Validators,
    now: DateTimeUtc,
    bornes: &FeedsLimits,
) -> Result<u64, FeedsFailure> {
    let Some(ligne) = feed::Entity::find_by_id(flux.id).lock_exclusive().one(tx).await? else {
        return Ok(0);
    };
    // La condition d'émission s'évalue sur la ligne **verrouillée**, avant toute écriture :
    // un premier succès (`last_success_at` nul) n'émet pas ses entrées initiales (`Must`).
    let deja_lu = ligne.last_success_at.is_some();
    let ajoutees = store_entries(tx, flux.id, &analyse.entries, now).await?;
    if deja_lu {
        // `store_entries` rend ses identifiants triés : cette boucle est l'ordre croissant
        // (`Must`). La déduplication par clé (`emit_once_avec`) rend le poll rejouable.
        for entry_id in &ajoutees {
            emit_once_avec(
                events,
                tx,
                NewEvent {
                    kind: FEED_ENTRY_CREATED.to_string(),
                    scope: feed_scope(flux.id),
                    payload: serde_json::json!({ "feed_id": flux.id, "entry_id": entry_id }),
                },
                &format!("feeds-entry:{entry_id}"),
            )
            .await
            .map_err(|refus| match refus {
                EventsFailure::Db(err) => FeedsFailure::Db(err),
                EventsFailure::Invalid(_) => FeedsError::NotConfigured.into(),
            })?;
        }
    }
    let ecrites = u64::try_from(ajoutees.len()).unwrap_or(u64::MAX);
    feed::Entity::update_many()
        .col_expr(feed::Column::Title, Expr::value(analyse.title.clone()))
        .col_expr(feed::Column::Etag, Expr::value(validateurs.etag.clone()))
        .col_expr(
            feed::Column::LastModified,
            Expr::value(validateurs.last_modified.clone()),
        )
        .col_expr(feed::Column::LastFetchedAt, Expr::value(Some(now)))
        .col_expr(feed::Column::LastSuccessAt, Expr::value(Some(now)))
        .col_expr(feed::Column::FailureCount, Expr::value(0))
        .col_expr(
            feed::Column::NextFetchAt,
            Expr::value(apres(now, bornes.fetch_interval_secs)),
        )
        .filter(feed::Column::Id.eq(flux.id))
        .exec(tx)
        .await?;
    Ok(ecrites)
}

/// Marquer un échec de récupération ou d'analyse (`./poll.sdd`, `Must`) : `last_fetched_at` à
/// `now`, compteur augmenté de un (saturé), échéance à `now + backoff_secs(nouveau compte)` ;
/// entrées, titre et validateurs intacts — aucune de leurs colonnes n'est touchée. Tracer
/// l'identifiant du flux et le code, jamais une URL ni un titre.
async fn echec(
    db: &DatabaseConnection,
    flux: &feed::Model,
    now: DateTimeUtc,
    bornes: &FeedsLimits,
) -> Result<(), FeedsFailure> {
    let nouveau = flux.failure_count.saturating_add(1);
    feed::Entity::update_many()
        .col_expr(feed::Column::LastFetchedAt, Expr::value(Some(now)))
        .col_expr(feed::Column::FailureCount, Expr::value(nouveau))
        .col_expr(
            feed::Column::NextFetchAt,
            Expr::value(apres(now, backoff_secs(bornes, nouveau))),
        )
        .filter(feed::Column::Id.eq(flux.id))
        .exec(db)
        .await?;
    tracing::warn!(
        feed_id = flux.id,
        code = "MRD-FEEDS-002",
        "feeds poll: fetch or parse failed"
    );
    Ok(())
}

/// Rollback d'une transaction dont l'issue est un refus : un échec du rollback est une anomalie
/// de base tracée sans rien révéler ; le refus d'origine l'emporte.
async fn rollback(tx: sea_orm::DatabaseTransaction) {
    if let Err(defaut) = tx.rollback().await {
        tracing::debug!("feeds poll: rollback impossible : {defaut}");
    }
}

/// Le recul entre deux tentatives sur un flux en échec (`./poll.sdd`, `Must`) :
/// `fetch_interval_secs × 2^min(failures, 16)`, saturé, plafonné à `max_backoff_secs`.
pub(crate) fn backoff_secs(limits: &FeedsLimits, failures: i32) -> u64 {
    let exposant = u32::try_from(failures.clamp(0, 16)).unwrap_or(16);
    // `2^16` tient toujours en `u64` : le `checked_pow` n'est là que pour refuser tout
    // débordement silencieux si la borne d'exposant bougeait (`harnais`,
    // `arithmetic_side_effects`).
    let facteur = 2u64.checked_pow(exposant).unwrap_or(u64::MAX);
    limits
        .fetch_interval_secs
        .saturating_mul(facteur)
        .min(limits.max_backoff_secs)
}

/// Instant `instant` plus `secondes`, sans jamais déborder silencieusement : une somme hors
/// portée de `DateTime` retombe sur l'instant reçu (`harnais`, `arithmetic_side_effects`).
/// Patron de `./subscriptions.rs`.
fn apres(instant: DateTimeUtc, secondes: u64) -> DateTimeUtc {
    let pas = chrono::TimeDelta::seconds(i64::try_from(secondes).unwrap_or(i64::MAX));
    instant.checked_add_signed(pas).unwrap_or(instant)
}

#[cfg(test)]
mod tests {
    use super::PollReport;
    use super::apres;
    use super::backoff_secs;
    use super::poll_due;
    use super::poll_due_avec;
    use crate::events::config::EventKinds;
    use crate::events::config::EventsConfig;
    use crate::feeds::audience::FEED_ENTRY_CREATED;
    use crate::feeds::audience::feed_scope;
    use crate::feeds::audience::register_feed_events;
    use crate::feeds::config::FeedsLimits;
    use crate::feeds::config::FeedsService;
    use crate::feeds::entity::entry;
    use crate::feeds::entity::feed;
    use crate::feeds::entity::subscription;
    use crate::feeds::error::FeedsFailure;
    use crate::feeds::fetch::Resolver;
    use crate::feeds::policy::FeedsNetPolicy;
    use crate::feeds::policy::IpNet;
    use crate::migration::Migrator;
    use crate::test_pg::test_db;
    use async_trait::async_trait;
    use sea_orm::ActiveModelTrait as _;
    use sea_orm::ActiveValue::NotSet;
    use sea_orm::ActiveValue::Set;
    use sea_orm::ColumnTrait as _;
    use sea_orm::ConnectOptions;
    use sea_orm::ConnectionTrait as _;
    use sea_orm::Database;
    use sea_orm::DatabaseConnection;
    use sea_orm::DbBackend;
    use sea_orm::EntityTrait as _;
    use sea_orm::PaginatorTrait as _;
    use sea_orm::QueryFilter as _;
    use sea_orm::sea_query::Expr;
    use sea_orm_migration::MigratorTrait as _;
    use std::fmt::Write as _;
    use std::net::IpAddr;
    use std::net::Ipv4Addr;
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
    // (patron de ./entity.rs). Flux et abonnements sont posés par les entités (patron de
    // ./audience.rs et ./subscriptions.rs).

    /// Instant fixe de Scenario : `now` est un paramètre de la couture, aucune horloge de test
    /// ne filtre dans les assertions.
    fn t0() -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::parse_from_rfc3339("2026-11-29T12:00:00Z")
            .expect("instant de fixture RFC 3339 valide")
            .with_timezone(&chrono::Utc)
    }

    /// Résolveur de test : rend toujours la boucle locale, ne touche jamais le DNS (patron de
    /// ./subscriptions.rs).
    struct BoucleLocal;

    #[async_trait]
    impl Resolver for BoucleLocal {
        async fn resolve(&self, _host: &str, _port: u16) -> std::io::Result<Vec<IpAddr>> {
            Ok(vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        }
    }

    /// Fabrique de réponses du serveur factice : réponse crue par (`chemin`, tête complète de
    /// la requête), `None` pour un `404`. La tête est passée pour le `Scenario` du `304` — la
    /// réponse n'est rendue que si les conditionnels stockés sont reçus.
    type FacteurReponse = Arc<dyn Fn(&str, &str) -> Option<Vec<u8>> + Send + Sync>;

    async fn servir(ecouteur: TcpListener, requetes: Arc<Mutex<Vec<String>>>, repond: FacteurReponse) {
        loop {
            let Ok((flux, _)) = ecouteur.accept().await else {
                return;
            };
            let requetes = Arc::clone(&requetes);
            let repond = Arc::clone(&repond);
            tokio::spawn(async move {
                let Some((mut flux, tete)) = lire(flux).await else {
                    return;
                };
                let Some(uri) = tete
                    .lines()
                    .next()
                    .and_then(|ligne| ligne.split(' ').nth(1).map(str::to_owned))
                else {
                    return;
                };
                requetes.lock().expect("verrou de test").push(uri.clone());
                let chemin = uri.split_once('?').map_or(uri.as_str(), |(chemin, _)| chemin);
                let corps = repond(chemin, &tete).unwrap_or_else(|| {
                    b"HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n".to_vec()
                });
                let _ = flux.write_all(&corps).await;
                let _ = flux.flush().await;
            });
        }
    }

    /// Ecouteur factice scripté : rend l'URI demandée et la tête complète au script, enregistre
    /// les URIs reçues, dans l'ordre de traitement.
    async fn ecouteur_script(script: FacteurReponse) -> (u16, Arc<Mutex<Vec<String>>>) {
        let ecouteur = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("écouteur TCP libre sur 127.0.0.1");
        let port = ecouteur.local_addr().expect("port de l'écouteur").port();
        let requetes = Arc::new(Mutex::new(Vec::new()));
        tokio::spawn(servir(ecouteur, Arc::clone(&requetes), script));
        (port, requetes)
    }

    /// Ecouteur rendant un Atom de deux entrées par chemin (`/{nom}.xml` → titre `Flux {nom}`,
    /// identités `{nom}-{index}`), comme celui de ./subscriptions.rs.
    async fn ecouteur_atomique() -> (u16, Arc<Mutex<Vec<String>>>) {
        let script: FacteurReponse = Arc::new(|chemin, _tete| {
            let suffixe = chemin.trim_start_matches('/').trim_end_matches(".xml");
            Some(reponse_atomique(
                atome(&format!("Flux {suffixe}"), suffixe, 2).as_bytes(),
            ))
        });
        ecouteur_script(script).await
    }

    /// Lit l'en-tête d'une requête GET (aucun corps) jusqu'à `\r\n\r\n`, rend le flux et la
    /// tête complète (ligne de requête et en-têtes).
    async fn lire(mut flux: TcpStream) -> Option<(TcpStream, String)> {
        let mut tampon: Vec<u8> = Vec::new();
        let mut morceau = [0u8; 512];
        loop {
            if let Some(fin) = tampon.windows(4).position(|fenetre| fenetre == b"\r\n\r\n") {
                let tete = std::str::from_utf8(tampon.get(..fin)?).ok()?.to_string();
                return Some((flux, tete));
            }
            let Ok(lu) = flux.read(&mut morceau).await else {
                return None;
            };
            if lu == 0 {
                return None;
            }
            tampon.extend_from_slice(morceau.get(..lu)?);
        }
    }

    /// Réponse `200` avec corps Atom, `ETag` et `Last-Modified`.
    fn reponse_atomique(corps: &[u8]) -> Vec<u8> {
        let mut reponse = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/atom+xml\r\ncontent-length: {}\r\netag: \"w1\"\r\nlast-modified: Tue, 24 Nov 2026 08:00:00 GMT\r\nconnection: close\r\n\r\n",
            corps.len()
        )
        .into_bytes();
        reponse.extend_from_slice(corps);
        reponse
    }

    /// Réponse `500` sans corps — la récupération échoue.
    fn reponse_500() -> Vec<u8> {
        b"HTTP/1.1 500 Internal Server Error\r\ncontent-length: 0\r\nconnection: close\r\n\r\n".to_vec()
    }

    /// Réponse `304` sans corps.
    fn reponse_304() -> Vec<u8> {
        b"HTTP/1.1 304 Not Modified\r\nconnection: close\r\n\r\n".to_vec()
    }

    /// Document Atom de `nombre` entrées, identifiées par `{suffixe}-{index}` (patron de
    /// ./subscriptions.rs).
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
    /// résolveur factice sur la boucle locale, bornes paramétrables.
    fn service(db: DatabaseConnection, limits: FeedsLimits) -> FeedsService {
        let politique = FeedsNetPolicy {
            allowed_cidrs: vec!["127.0.0.1/32".parse::<IpNet>().expect("cidr de test")],
            ..Default::default()
        };
        FeedsService::with_lookup(db, politique, limits, |_| None, Arc::new(BoucleLocal))
            .expect("le service de test se construit")
    }

    /// Configuration d'`events` déclarant `FEED_ENTRY_CREATED` avec son audience (la pose de
    /// l'hôte, par ./audience.rs).
    fn config_evenements() -> EventsConfig {
        let mut kinds = EventKinds::default();
        register_feed_events(&mut kinds).expect("le type de flux se déclare");
        EventsConfig::new(kinds)
    }

    /// Configuration d'`events` au registre **vide** : `FEED_ENTRY_CREATED` n'y est pas.
    fn config_sans_type() -> EventsConfig {
        EventsConfig::new(EventKinds::default())
    }

    /// Flux inséré par l'entité avec son échéance et son compteur d'échecs.
    async fn inserer_flux(
        db: &DatabaseConnection,
        url: &str,
        next_fetch_at: chrono::DateTime<chrono::Utc>,
        failure_count: i32,
        etag: Option<&str>,
        last_modified: Option<&str>,
    ) -> feed::Model {
        feed::ActiveModel {
            id: NotSet,
            url_hash: Set(format!("hash-{url}")),
            url: Set(url.to_string()),
            title: Set(Some("Titre".to_string())),
            etag: Set(etag.map(str::to_owned)),
            last_modified: Set(last_modified.map(str::to_owned)),
            last_fetched_at: Set(None),
            last_success_at: Set(None),
            next_fetch_at: Set(next_fetch_at),
            created_at: Set(t0()),
            failure_count: Set(failure_count),
        }
        .insert(db)
        .await
        .expect("le flux de fixture s'insère")
    }

    /// Entrée de fixture posée par l'entité, identité donnée.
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
            fetched_at: Set(t0()),
        }
        .insert(db)
        .await
        .expect("l'entrée de fixture s'insère")
    }

    /// Relecture d'un flux, assertions à l'appui.
    async fn recharger_flux(db: &DatabaseConnection, feed_id: i32) -> feed::Model {
        feed::Entity::find_by_id(feed_id)
            .one(db)
            .await
            .expect("la relecture du flux réussit")
            .expect("le flux existe")
    }

    /// Entrées du flux, dans l'ordre d'identifiant.
    async fn entrees_du_flux(db: &DatabaseConnection, feed_id: i32) -> Vec<entry::Model> {
        let mut lignes = entry::Entity::find()
            .filter(entry::Column::FeedId.eq(feed_id))
            .all(db)
            .await
            .expect("les entrées du flux se lisent");
        lignes.sort_by_key(|ligne| ligne.id);
        lignes
    }

    async fn compter_evenements(db: &DatabaseConnection) -> u64 {
        crate::events::entity::Entity::find()
            .count(db)
            .await
            .expect("le comptage des événements réussit")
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

    /// URIs enregistrées par le serveur factice.
    fn uris(recues: &Arc<Mutex<Vec<String>>>) -> Vec<String> {
        recues.lock().expect("verrou de test").clone()
    }

    /// Relecture du journal `miryad_events` dans l'ordre d'insertion : l'identifiant de la
    /// table est auto-incrémenté, l'ordre croissant de ses `id` **est** l'ordre d'insertion
    /// (la morsure de l'ordre d'émission des `Scenario` de la case F15).
    async fn journal_evenements(db: &DatabaseConnection) -> Vec<crate::events::entity::Model> {
        let mut lignes = crate::events::entity::Entity::find()
            .all(db)
            .await
            .expect("le journal des événements se relit");
        lignes.sort_by_key(|ligne| ligne.id);
        lignes
    }

    /// Abonnement de fixture (patron de ./audience.rs) : la table ne porte aucune clé
    /// étrangère, aucun compte `miryad_users` n'est nécessaire.
    async fn abonner(db: &DatabaseConnection, user_id: i32, feed_id: i32) {
        subscription::ActiveModel {
            id: NotSet,
            user_id: Set(user_id),
            feed_id: Set(feed_id),
            created_at: Set(t0()),
        }
        .insert(db)
        .await
        .expect("l'abonnement de fixture s'insère");
    }

    // ── Scenario « seuls les flux échus sont lus, dans la limite du lot » ─────────────

    /// Trois flux échus à des échéances distinctes, un à échéance future, `poll_batch` 2 :
    /// au premier appel deux requêtes, les deux plus anciennes échéances d'abord ; au second
    /// appel au même instant une seule (la troisième échéance) ; le flux futur jamais. Le
    /// succès pose le titre, les validateurs, les dates, le compteur à 0 et l'échéance à
    /// `now + intervalle` ; un flux nouveau (premier succès) n'émet rien (condition d'émission,
    /// case F15).
    #[tokio::test]
    async fn scenario_seuls_les_flux_echus_sont_lus_dans_la_limite_du_lot() {
        let (port, recues) = ecouteur_atomique().await;
        let db = test_db().await;
        let maintenant = t0();
        let url = |nom: &str| format!("http://localhost:{port}/{nom}.xml");
        // échéances distinctes : a le plus ancien, puis b, puis c ; `futur` dans 3 600 s.
        let a = inserer_flux(&db, &url("a"), maintenant, 0, None, None).await;
        let b = inserer_flux(&db, &url("b"), maintenant, 0, None, None).await;
        let c = inserer_flux(&db, &url("c"), maintenant, 0, None, None).await;
        let futur = inserer_flux(&db, &url("futur"), maintenant, 0, None, None).await;
        replanifier(&db, &a, 300).await;
        replanifier(&db, &b, 200).await;
        replanifier(&db, &c, 100).await;
        replanifier(&db, &futur, -3_600).await;
        let service = service(
            db.clone(),
            FeedsLimits {
                poll_batch: 2,
                ..FeedsLimits::default()
            },
        );
        let events = config_evenements();

        let rapport1 = poll_due_avec(&service, &events, maintenant)
            .await
            .expect("le premier tour réussit");
        assert_eq!(rapport1.claimed, 2, "deux flux réservés, limite du lot");
        assert_eq!(rapport1.fetched, 2, "deux lectures");
        assert_eq!(rapport1.failed, 0);
        assert_eq!(rapport1.new_entries, 4, "deux entrées par flux");
        assert_eq!(
            uris(&recues),
            vec!["/a.xml".to_string(), "/b.xml".to_string()],
            "les deux plus anciennes échéances d'abord, une requête par flux"
        );

        let rapport2 = poll_due_avec(&service, &events, maintenant)
            .await
            .expect("le second tour au même instant réussit");
        assert_eq!(rapport2.claimed, 1, "le troisième flux, dernier échu");
        assert_eq!(rapport2.fetched, 1);
        assert_eq!(
            uris(&recues).get(2).map(String::as_str),
            Some("/c.xml"),
            "la troisième échéance au second tour"
        );

        let rapport3 = poll_due_avec(&service, &events, maintenant)
            .await
            .expect("le troisième tour au même instant réussit");
        assert_eq!(rapport3, PollReport::default(), "plus rien d'échu");
        assert!(
            uris(&recues).iter().all(|u| u != "/futur.xml"),
            "le flux futur n'est jamais demandé : {:?}",
            uris(&recues)
        );

        let a_relu = recharger_flux(&db, a.id).await;
        assert_eq!(a_relu.failure_count, 0);
        assert_eq!(a_relu.last_success_at, Some(maintenant));
        assert_eq!(a_relu.last_fetched_at, Some(maintenant));
        assert_eq!(
            a_relu.next_fetch_at,
            apres(maintenant, 900),
            "échéance à now + fetch_interval_secs"
        );
        assert_eq!(a_relu.title.as_deref(), Some("Flux a"), "titre constaté");
        assert_eq!(a_relu.etag.as_deref(), Some("\"w1\""), "validateur stocké");
        assert_eq!(
            a_relu.last_modified.as_deref(),
            Some("Tue, 24 Nov 2026 08:00:00 GMT")
        );
        assert_eq!(a_relu.last_success_at, Some(maintenant));
        assert_eq!(entrees_du_flux(&db, a.id).await.len(), 2, "entrées écrites");
        assert_eq!(
            compter_evenements(&db).await,
            0,
            "premier succès d'un flux nouveau (`last_success_at` nul avant) : ses entrées \
             initiales n'émettent rien (condition d'émission de la case F15, ./poll.sdd `Must`)"
        );
    }

    /// Replanifie la fixture : `next_fetch_at = t0 - secondes` (négatif : `t0 + |secondes|`).
    async fn replanifier(db: &DatabaseConnection, flux: &feed::Model, secondes_avant: i64) {
        let avant = chrono::TimeDelta::seconds(-secondes_avant);
        let instant = t0().checked_add_signed(avant).expect("borne de fixture");
        feed::Entity::update_many()
            .col_expr(feed::Column::NextFetchAt, Expr::value(instant))
            .filter(feed::Column::Id.eq(flux.id))
            .exec(db)
            .await
            .expect("la fixture est replanifiée");
    }

    // ── Scenario « un échec espace et n'efface rien » ─────────────────────────────────

    /// Intervalle 900, plafond 86 400 : aux deux premières échéances le recul vaut 1 800 puis
    /// 3 600 secondes, `failure_count` 1 puis 2, les entrées restent, et le flux sain du même
    /// lot est lu quand même — `PollReport.failed` 1 par tour.
    #[tokio::test]
    async fn scenario_un_echec_espace_et_n_efface_rien() {
        let script: FacteurReponse = Arc::new(|chemin, _tete| {
            if chemin == "/ko.xml" {
                Some(reponse_500())
            } else {
                let suffixe = chemin.trim_start_matches('/').trim_end_matches(".xml");
                Some(reponse_atomique(
                    atome(&format!("Flux {suffixe}"), suffixe, 2).as_bytes(),
                ))
            }
        });
        let (port, _recues) = ecouteur_script(script).await;
        let db = test_db().await;
        let maintenant = t0();
        let ko = inserer_flux(
            &db,
            &format!("http://localhost:{port}/ko.xml"),
            maintenant,
            0,
            None,
            None,
        )
        .await;
        inserer_entree(&db, ko.id, "ko-1").await;
        let sain = inserer_flux(
            &db,
            &format!("http://localhost:{port}/sain.xml"),
            maintenant,
            0,
            None,
            None,
        )
        .await;
        let service = service(db.clone(), FeedsLimits::default());
        let events = config_evenements();

        let tour1 = poll_due_avec(&service, &events, maintenant)
            .await
            .expect("un échec de flux n'interrompt pas le tour");
        assert_eq!(tour1.failed, 1, "le flux 500 compte un échec");
        assert_eq!(tour1.fetched, 1, "le flux sain du même lot est lu quand même");
        let ko1 = recharger_flux(&db, ko.id).await;
        assert_eq!(ko1.failure_count, 1, "première échéance : compteur 1");
        assert_eq!(ko1.last_fetched_at, Some(maintenant));
        assert_eq!(ko1.last_success_at, None, "rien de réussi depuis");
        assert_eq!(ko1.next_fetch_at, apres(maintenant, 1_800), "recul 900 × 2^1");
        let sain1 = recharger_flux(&db, sain.id).await;
        assert_eq!(sain1.failure_count, 0, "le flux sain n'est pas pénalisé");
        assert_eq!(sain1.last_success_at, Some(maintenant));
        assert_eq!(entrees_du_flux(&db, ko.id).await.len(), 1, "l'entrée est intacte");

        // Seconde échéance : à now + 1 800.
        let tour2_instant = apres(maintenant, 1_800);
        let tour2 = poll_due_avec(&service, &events, tour2_instant)
            .await
            .expect("le second tour réussit");
        assert_eq!(tour2.failed, 1, "un échec par tour");
        assert_eq!(tour2.fetched, 1, "le flux sain est relu lui aussi");
        let ko2 = recharger_flux(&db, ko.id).await;
        assert_eq!(ko2.failure_count, 2, "deuxième échéance : compteur 2");
        assert_eq!(ko2.next_fetch_at, apres(tour2_instant, 3_600), "recul 900 × 2^2");
        assert_eq!(ko2.last_fetched_at, Some(tour2_instant));
        let entrees = entrees_du_flux(&db, ko.id).await;
        assert_eq!(entrees.len(), 1, "toujours la même entrée, intacte");
        assert_eq!(entrees.first().map(|e| e.identity.as_str()), Some("ko-1"));
    }

    // ── Scenario « le recul est plafonné » ────────────────────────────────────────────

    /// `backoff_secs` fonction pure, bornes 900/86 400 : 0 → 900, 1 → 1 800, 7 → 86 400
    /// (900 × 128 = 115 200 plafonné), 2 000 000 000 → 86 400 (exposant plafonné à 16,
    /// produit sursaturant puis plafond).
    #[test]
    fn scenario_le_recul_est_plafonne() {
        for bornes in [
            FeedsLimits::default(),
            FeedsLimits {
                fetch_interval_secs: 900,
                max_backoff_secs: 86_400,
                ..FeedsLimits::default()
            },
        ] {
            assert_eq!(backoff_secs(&bornes, 0), 900, "défauts 900/86400 : {bornes:?}");
            assert_eq!(backoff_secs(&bornes, 1), 1_800, "{bornes:?}");
            assert_eq!(backoff_secs(&bornes, 7), 86_400, "{bornes:?}");
            assert_eq!(backoff_secs(&bornes, 2_000_000_000), 86_400, "{bornes:?}");
        }
    }

    // ── Scenario « un 304 ne change que le suivi » ────────────────────────────────────

    /// Flux en échec (compteur 3) avec validateurs stockés, serveur qui ne rend `304` que
    /// quand il reçoit les conditionnels stockés : compteur à 0, échéance à +900, dates à
    /// `now`, entrées, titre et validateurs intacts, aucun événement.
    #[tokio::test]
    async fn scenario_un_304_ne_change_que_le_suivi() {
        let script: FacteurReponse = Arc::new(|chemin, tete| {
            let tete = tete.to_lowercase();
            if chemin == "/valide.xml"
                && tete.contains("if-none-match: \"v1\"")
                && tete.contains("if-modified-since:")
            {
                Some(reponse_304())
            } else {
                Some(reponse_500())
            }
        });
        let (port, recues) = ecouteur_script(script).await;
        let db = test_db().await;
        let maintenant = t0();
        let flux = inserer_flux(
            &db,
            &format!("http://localhost:{port}/valide.xml"),
            maintenant,
            3,
            Some("\"v1\""),
            Some("Tue, 24 Nov 2026 08:00:00 GMT"),
        )
        .await;
        inserer_entree(&db, flux.id, "v-1").await;
        inserer_entree(&db, flux.id, "v-2").await;
        let service = service(db.clone(), FeedsLimits::default());
        let events = config_evenements();

        let rapport = poll_due_avec(&service, &events, maintenant)
            .await
            .expect("le tour sur 304 réussit");
        assert_eq!(rapport.claimed, 1);
        assert_eq!(rapport.not_modified, 1, "revalidation sans contenu nouveau");
        assert_eq!(rapport.fetched, 0);
        assert_eq!(rapport.failed, 0, "le 304 n'est pas un échec");
        assert_eq!(
            uris(&recues),
            vec!["/valide.xml".to_string()],
            "une seule requête, qui a porté les conditionnels (sinon le serveur rendait 500)"
        );

        let relu = recharger_flux(&db, flux.id).await;
        assert_eq!(relu.failure_count, 0, "compteur remis à 0");
        assert_eq!(relu.last_fetched_at, Some(maintenant));
        assert_eq!(relu.last_success_at, Some(maintenant));
        assert_eq!(relu.next_fetch_at, apres(maintenant, 900));
        assert_eq!(relu.title.as_deref(), Some("Titre"), "titre inchangé");
        assert_eq!(relu.etag.as_deref(), Some("\"v1\""), "validateurs inchangés");
        assert_eq!(
            relu.last_modified.as_deref(),
            Some("Tue, 24 Nov 2026 08:00:00 GMT")
        );
        let entrees = entrees_du_flux(&db, flux.id).await;
        assert_eq!(entrees.len(), 2, "entrées intactes");
        assert!(
            entrees.iter().all(|e| e.fetched_at == t0()),
            "aucune entrée réécrite"
        );
        assert_eq!(compter_evenements(&db).await, 0, "aucun événement");
    }

    // ── Scenario « une entrée apparue émet une fois » ─────────────────────────────────

    /// Case F15. Le flux est d'abord lu une fois : premier succès, `last_success_at` nul
    /// avant — la condition d'émission est fermée et **aucune** de ses entrées initiales
    /// n'émet (le test 1 de la case F14 le verrouille aussi, « 0 événement »). Le serveur
    /// ajoute alors deux entrées : le poll à l'échéance suivante en ajoute deux et émet deux
    /// `FEED_ENTRY_CREATED` de portée `feeds/{id}`, charge utile `{"feed_id","entry_id"}`,
    /// clé `feeds-entry:{entry_id}`, dans l'ordre croissant des identifiants d'entrée (l'ordre
    /// d'insertion au journal). Second poll sans autre changement : rien de de plus, aucune
    /// re-émission.
    #[tokio::test]
    async fn scenario_une_entree_apparue_emet_une_fois() {
        let nombre = Arc::new(Mutex::new(2usize));
        let script_nombre = Arc::clone(&nombre);
        let script: FacteurReponse = Arc::new(move |chemin, _tete| {
            let suffixe = chemin.trim_start_matches('/').trim_end_matches(".xml");
            let rendu = *script_nombre.lock().expect("verrou de test");
            Some(reponse_atomique(
                atome(&format!("Flux {suffixe}"), suffixe, rendu).as_bytes(),
            ))
        });
        let (port, _recues) = ecouteur_script(script).await;
        let db = test_db().await;
        let maintenant = t0();
        let flux = inserer_flux(
            &db,
            &format!("http://localhost:{port}/e.xml"),
            maintenant,
            0,
            None,
            None,
        )
        .await;
        let service = service(db.clone(), FeedsLimits::default());
        let events = config_evenements();

        // Premier succès du flux : `last_success_at` nul avant, aucune émission (`Must` de
        // ./poll.sdd : émettre « si le flux avait déjà un last_success_at »).
        let tour1 = poll_due_avec(&service, &events, maintenant)
            .await
            .expect("le premier tour réussit");
        assert_eq!(tour1.new_entries, 2, "les deux entrées initiales sont écrites");
        assert_eq!(
            recharger_flux(&db, flux.id).await.last_success_at,
            Some(maintenant)
        );
        assert_eq!(
            compter_evenements(&db).await,
            0,
            "un flux nouveau n'émet pas ses entrées initiales"
        );

        // Le serveur ajoute deux entrées ; le flux est relu à son échéance suivante.
        let avant: Vec<i64> = entrees_du_flux(&db, flux.id)
            .await
            .into_iter()
            .map(|entree| entree.id)
            .collect();
        *nombre.lock().expect("verrou de test") = 4;
        let tour2_instant = apres(maintenant, 900);
        let tour2 = poll_due_avec(&service, &events, tour2_instant)
            .await
            .expect("le second tour réussit");
        assert_eq!(tour2.fetched, 1);
        assert_eq!(tour2.new_entries, 2, "deux entrées ajoutées");

        let entrees = entrees_du_flux(&db, flux.id).await;
        assert_eq!(entrees.len(), 4, "quatre entrées au total");
        let mut ajoutees: Vec<i64> = entrees
            .iter()
            .map(|entree| entree.id)
            .filter(|id| !avant.contains(id))
            .collect();
        ajoutees.sort_unstable();
        assert_eq!(ajoutees.len(), 2, "les deux entrées neuves ont un identifiant");

        let journal = journal_evenements(&db).await;
        assert_eq!(journal.len(), 2, "deux événements, un par entrée ajoutée");
        let mut entry_ids_emis: Vec<i64> = Vec::new();
        for (index, ligne) in journal.iter().enumerate() {
            assert_eq!(ligne.kind, FEED_ENTRY_CREATED, "le type est FEED_ENTRY_CREATED");
            assert_eq!(ligne.scope, feed_scope(flux.id), "portée feeds/<id>");
            let cle = format!("feeds-entry:{}", ajoutees[index]);
            assert_eq!(
                ligne.dedup_key.as_deref(),
                Some(cle.as_str()),
                "clé de déduplication feeds-entry:<entry_id>"
            );
            assert_eq!(
                ligne.payload.get("feed_id").and_then(serde_json::Value::as_i64),
                Some(i64::from(flux.id)),
                "charge utile portant feed_id"
            );
            let emis = ligne.payload.get("entry_id").and_then(serde_json::Value::as_i64);
            assert_eq!(emis, Some(ajoutees[index]), "charge utile portant entry_id");
            entry_ids_emis.push(emis.unwrap_or(ajoutees[index]));
        }
        assert!(
            entry_ids_emis.is_sorted(),
            "émission dans l'ordre croissant des entry_id : {entry_ids_emis:?} \
             (journal trié par id, auto-incrémenté = ordre d'insertion)"
        );

        // Second poll sans autre changement : rien de de plus, aucune re-émission.
        let tour3_instant = apres(maintenant, 1_800);
        let tour3 = poll_due_avec(&service, &events, tour3_instant)
            .await
            .expect("le troisième tour réussit");
        assert_eq!(tour3.fetched, 1);
        assert_eq!(tour3.new_entries, 0, "aucune entrée nouvelle");
        assert_eq!(entrees_du_flux(&db, flux.id).await.len(), 4, "rien d'ajouté");
        assert_eq!(compter_evenements(&db).await, 2, "puis rien : aucune re-émission");
    }

    // ── Scenario « une entrée modifiée n'émet pas » ───────────────────────────────────

    /// Case F15. Le flux est lu une première fois (premier succès, une entrée), puis le
    /// serveur rend la **même identité** sous un titre différent : `store_entries` met à jour
    /// sans retour d'ajoutée — le titre est mis à jour, **aucun** événement n'est écrit,
    /// quand bien même le flux a désormais un `last_success_at` préexistant.
    #[tokio::test]
    async fn scenario_une_entree_modifiee_n_emet_pas() {
        let changement = Arc::new(Mutex::new(false));
        let script_changement = Arc::clone(&changement);
        let script: FacteurReponse = Arc::new(move |_chemin, _tete| {
            let titre = if *script_changement.lock().expect("verrou de test") {
                "Titre changé"
            } else {
                "Entrée d'origine"
            };
            let corps = format!(
                "<?xml version=\"1.0\" encoding=\"utf-8\"?><feed xmlns=\"http://www.w3.org/2005/Atom\"><title>Flux m</title><updated>2026-11-01T10:00:00Z</updated><entry><title>{titre}</title><id>m-1</id><link href=\"https://exemple.org/m-1\"/><updated>2026-11-01T11:00:00Z</updated></entry></feed>"
            );
            Some(reponse_atomique(corps.as_bytes()))
        });
        let (port, _recues) = ecouteur_script(script).await;
        let db = test_db().await;
        let maintenant = t0();
        let flux = inserer_flux(
            &db,
            &format!("http://localhost:{port}/m.xml"),
            maintenant,
            0,
            None,
            None,
        )
        .await;
        let service = service(db.clone(), FeedsLimits::default());
        let events = config_evenements();

        // Premier succès : l'entrée est ajoutée, le flux a désormais un `last_success_at`.
        let tour1 = poll_due_avec(&service, &events, maintenant)
            .await
            .expect("le premier tour réussit");
        assert_eq!(tour1.new_entries, 1, "l'entrée est d'abord ajoutée");
        assert_eq!(compter_evenements(&db).await, 0, "premier succès, rien n'émet");

        // Le serveur rend la même identité sous un titre nouveau ; le `last_success_at`
        // préexiste désormais.
        *changement.lock().expect("verrou de test") = true;
        let tour2 = poll_due_avec(&service, &events, apres(maintenant, 900))
            .await
            .expect("le second tour réussit");
        assert_eq!(tour2.fetched, 1);
        assert_eq!(tour2.new_entries, 0, "mise à jour, pas ajout");

        let entrees = entrees_du_flux(&db, flux.id).await;
        assert_eq!(entrees.len(), 1, "toujours la même entrée");
        assert_eq!(
            entrees.first().and_then(|entree| entree.title.as_deref()),
            Some("Titre changé"),
            "le titre est mis à jour"
        );
        assert_eq!(
            compter_evenements(&db).await,
            0,
            "store_entries met à jour sans retour d'ajoutée : aucun événement"
        );
        let relu = recharger_flux(&db, flux.id).await;
        assert_eq!(relu.last_success_at, Some(apres(maintenant, 900)), "succès suivi");
        assert_eq!(relu.title.as_deref(), Some("Flux m"), "titre du flux constaté");
    }

    // ── Scenario « sans configuration, rien n'est réservé » ───────────────────────────

    /// Registre d'`events` sans `FEED_ENTRY_CREATED` : `005`, aucune requête au serveur et les
    /// échéances inchangées — la vérification précède toute réservation. La variante hors
    /// configuration cellulaire (`poll_due`, la `OnceLock` n'est jamais posée dans le processus
    /// de test de la librairie) rend le même `005`.
    #[tokio::test]
    async fn scenario_sans_configuration_rien_n_est_reserve() {
        let (port, recues) = ecouteur_atomique().await;
        let db = test_db().await;
        let maintenant = t0();
        let un = inserer_flux(
            &db,
            &format!("http://localhost:{port}/un.xml"),
            maintenant,
            0,
            None,
            None,
        )
        .await;
        let deux = inserer_flux(
            &db,
            &format!("http://localhost:{port}/deux.xml"),
            maintenant,
            0,
            None,
            None,
        )
        .await;
        let service = service(db.clone(), FeedsLimits::default());

        let refus = poll_due_avec(&service, &config_sans_type(), maintenant)
            .await
            .expect_err("un registre sans FEED_ENTRY_CREATED doit refuser");
        assert_eq!(code(&refus), "MRD-FEEDS-005", "{refus}");
        assert!(uris(&recues).is_empty(), "aucune requête au serveur");
        assert_eq!(recharger_flux(&db, un.id).await.next_fetch_at, maintenant);
        assert_eq!(recharger_flux(&db, deux.id).await.next_fetch_at, maintenant);

        // Variante sans configuration posée du tout : la lecture de `current` échoue avant
        // toute réservation, même code.
        let refus = poll_due(&service)
            .await
            .expect_err("sans configuration d'events posée, poll_due doit refuser");
        assert_eq!(code(&refus), "MRD-FEEDS-005", "{refus}");
        assert!(uris(&recues).is_empty(), "toujours aucune requête");
        assert_eq!(recharger_flux(&db, un.id).await.next_fetch_at, maintenant);
        assert_eq!(recharger_flux(&db, deux.id).await.next_fetch_at, maintenant);
    }

    // ── Scenario « un flux supprimé pendant sa lecture ne laisse rien » ────────────────

    /// Case F15. Serveur factice qui, **pendant sa réponse** — après avoir lu la requête,
    /// avant de la rendre — supprime le flux et son abonnement : la suppression tombe entre
    /// la récupération hors transaction et la transaction de succès. Le verrou exclusif ne
    /// trouve plus la ligne : aucune écriture — ni entrée, ni événement — et le flux reste
    /// absent.
    #[tokio::test]
    async fn scenario_un_flux_supprime_pendant_sa_lecture_ne_laisse_rien() {
        let db = test_db().await;
        let maintenant = t0();
        let ecouteur = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("écouteur TCP libre sur 127.0.0.1");
        let port = ecouteur.local_addr().expect("port de l'écouteur").port();
        let flux = inserer_flux(
            &db,
            &format!("http://localhost:{port}/r.xml"),
            maintenant,
            0,
            None,
            None,
        )
        .await;
        abonner(&db, 7, flux.id).await;
        let feed_id = flux.id;
        let db_serveur = db.clone();
        // La suppression est faite par le serveur lui-même sur sa connexion — la sienne est
        // libre pendant que le poll attend le corps HTTP — et **précède** la réponse, donc
        // toute transaction de succès du poll.
        tokio::spawn(async move {
            let Ok((flux_tcp, _)) = ecouteur.accept().await else {
                return;
            };
            let Some((mut flux_tcp, _tete)) = lire(flux_tcp).await else {
                return;
            };
            let _ = subscription::Entity::delete_many()
                .filter(subscription::Column::FeedId.eq(feed_id))
                .exec(&db_serveur)
                .await;
            let _ = feed::Entity::delete_by_id(feed_id).exec(&db_serveur).await;
            let corps = reponse_atomique(atome("Flux r", "r", 2).as_bytes());
            let _ = flux_tcp.write_all(&corps).await;
            let _ = flux_tcp.flush().await;
        });
        let service = service(db.clone(), FeedsLimits::default());
        let events = config_evenements();

        let rapport = poll_due_avec(&service, &events, maintenant)
            .await
            .expect("la suppression en cours de lecture n'interrompt pas l'appel");
        assert_eq!(rapport.claimed, 1, "le flux avait bien été réservé");
        assert_eq!(rapport.new_entries, 0, "aucune entrée écrite");
        assert!(
            feed::Entity::find_by_id(flux.id)
                .one(&db)
                .await
                .expect("la relecture du flux réussit")
                .is_none(),
            "le flux reste absent"
        );
        assert!(
            subscription::Entity::find()
                .filter(subscription::Column::FeedId.eq(flux.id))
                .all(&db)
                .await
                .expect("la relecture des abonnements réussit")
                .is_empty(),
            "l'abonnement est resté absent"
        );
        assert!(
            entrees_du_flux(&db, flux.id).await.is_empty(),
            "aucune entrée écrite"
        );
        assert_eq!(compter_evenements(&db).await, 0, "aucun événement écrit");
    }

    // ── Scenario « une entrée que la base refuse espace son flux » ────────────────────

    /// Titre d'entrée que la base refuse (case C3, `OI-9`) : le choix est arbitraire, seul
    /// compte qu'aucune autre entrée du banc ne le porte.
    const TITRE_REFUSE: &str = "Entrée refusée par le banc";

    /// Document Atom d'une seule entrée portant le titre refusé (identité `ko-1`).
    fn doc_refuse() -> String {
        format!(
            "<?xml version=\"1.0\" encoding=\"utf-8\"?><feed xmlns=\"http://www.w3.org/2005/Atom\"><title>Flux ko</title><updated>2026-11-01T10:00:00Z</updated><entry><title>{TITRE_REFUSE}</title><id>ko-1</id><link href=\"https://exemple.org/ko-1\"/><updated>2026-11-01T11:00:00Z</updated></entry></feed>"
        )
    }

    /// Déclencheur de panne de la case C3 sur la table des entrées migrée, selon le backend
    /// (case W8 (b) de `../test_pg.sdd`) : sous PostgreSQL, une fonction PL/pgSQL et un trigger
    /// `BEFORE INSERT` qui lève une exception ; sous SQLite, le déclencheur `RAISE(ABORT)`
    /// d'origine. Tout `INSERT` d'une entrée portant ce titre avorte la requête — donc la
    /// transaction de succès du poll — d'un `DbErr`.
    async fn declencheur_refus(db: &DatabaseConnection, titre: &str) {
        if db.get_database_backend() == DbBackend::Postgres {
            db.execute_unprepared(&format!(
                "CREATE FUNCTION miryad_test_refus_entree() RETURNS trigger LANGUAGE plpgsql \
                 AS $miryad$ \
                 BEGIN \
                     IF NEW.\"title\" = '{titre}' THEN \
                         RAISE EXCEPTION 'entrée refusée par le banc'; \
                     END IF; \
                     RETURN NEW; \
                 END \
                 $miryad$"
            ))
            .await
            .expect("la fonction PL/pgSQL de refus se pose");
            db.execute_unprepared(
                "CREATE TRIGGER miryad_test_refus_entree BEFORE INSERT ON miryad_feeds_entries \
                 FOR EACH ROW EXECUTE FUNCTION miryad_test_refus_entree()",
            )
            .await
            .expect("le déclencheur PostgreSQL se pose sur la table des entrées");
        } else {
            db.execute_unprepared(&format!(
                "CREATE TRIGGER miryad_test_refus_entree BEFORE INSERT ON miryad_feeds_entries \
                 FOR EACH ROW WHEN NEW.title = '{titre}' \
                 BEGIN SELECT RAISE(ABORT, 'entrée refusée par le banc'); END"
            ))
            .await
            .expect("le déclencheur SQLite se pose sur la table des entrées");
        }
    }

    /// Case C3 (`OI-9`, ./poll.sdd `Must` amendé 2026-11-29). Deux flux échus, la base refusant
    /// par déclencheur l'écriture d'une entrée du premier : le premier appel rend le `DbErr` nu
    /// et interrompt l'appel — mais **espace** le flux comme un échec, hors transaction et au
    /// mieux : `last_fetched_at` à `now`, `failure_count` 1, échéance au recul `900 × 2^1`
    /// (au-delà du bail de 600 s), transaction annulée donc aucune entrée nouvelle. Le second
    /// appel au même instant lit l'autre flux et **ne revisite pas** le premier — morsure de
    /// l'interruption : sans le recul, l'échéance serait restée à celle du bail et le flux
    /// reviendrait dans le lot.
    #[tokio::test]
    async fn scenario_une_entree_que_la_base_refuse_espace_son_flux() {
        let script: FacteurReponse = Arc::new(|chemin, _tete| {
            if chemin == "/ko.xml" {
                Some(reponse_atomique(doc_refuse().as_bytes()))
            } else {
                let suffixe = chemin.trim_start_matches('/').trim_end_matches(".xml");
                Some(reponse_atomique(
                    atome(&format!("Flux {suffixe}"), suffixe, 2).as_bytes(),
                ))
            }
        });
        let (port, recues) = ecouteur_script(script).await;
        let db = test_db().await;
        declencheur_refus(&db, TITRE_REFUSE).await;
        let maintenant = t0();
        let ko = inserer_flux(
            &db,
            &format!("http://localhost:{port}/ko.xml"),
            maintenant,
            0,
            None,
            None,
        )
        .await;
        let sain = inserer_flux(
            &db,
            &format!("http://localhost:{port}/sain.xml"),
            maintenant,
            0,
            None,
            None,
        )
        .await;
        let service = service(db.clone(), FeedsLimits::default());
        let events = config_evenements();

        let refus = poll_due_avec(&service, &events, maintenant)
            .await
            .expect_err("l'entrée refusée par la base fait remonter le DbErr et interrompt l'appel");
        assert!(
            matches!(refus, FeedsFailure::Db(_)),
            "le refus de la base remonte nu, sans code MRD-FEEDS : {refus}"
        );
        assert_eq!(
            uris(&recues),
            vec!["/ko.xml".to_string()],
            "l'appel est interrompu : le second flux n'est pas lu au premier tour"
        );

        let ko1 = recharger_flux(&db, ko.id).await;
        assert_eq!(
            ko1.failure_count, 1,
            "le DbErr de la transaction de succès espace le flux comme un échec"
        );
        assert_eq!(ko1.last_fetched_at, Some(maintenant), "date de lecture posée");
        assert_eq!(
            ko1.next_fetch_at,
            apres(maintenant, 1_800),
            "échéance au recul 900 × 2^1, et non au bail de 600 s"
        );
        assert_eq!(ko1.last_success_at, None, "aucun succès depuis");
        assert!(
            entrees_du_flux(&db, ko.id).await.is_empty(),
            "transaction annulée : aucune entrée nouvelle"
        );

        let tour2 = poll_due_avec(&service, &events, maintenant)
            .await
            .expect("le second tour au même instant réussit");
        assert_eq!(
            tour2.claimed, 1,
            "seul l'autre flux est échu : le recul du premier est au-delà de now"
        );
        assert_eq!(tour2.fetched, 1, "l'autre flux est lu");
        assert_eq!(
            uris(&recues).get(1).map(String::as_str),
            Some("/sain.xml"),
            "le second appel lit l'autre flux"
        );
        assert_eq!(
            uris(&recues).iter().filter(|u| *u == "/ko.xml").count(),
            1,
            "le premier flux n'est pas revisité : {:?}",
            uris(&recues)
        );
        assert_eq!(
            recharger_flux(&db, sain.id).await.last_success_at,
            Some(maintenant)
        );
    }

    /// Case C3 (`OI-9`), l'autre versant du contrat amendé : un refus d'émission devenu
    /// `NotConfigured` (`005`) **n'espace rien** — il ne tient pas au flux. Une configuration
    /// qui déclare le type (la porte du `005` est passée) mais borne la charge utile à un octet
    /// fait refuser `emit_once_avec` (`PayloadInvalid` mappé en `005`) au deuxième tour : le
    /// refus remonte, la transaction est annulée, et le flux reste à l'échéance de sa
    /// réservation (bail 600 s), compteur à 0 — aucun recul.
    #[tokio::test]
    async fn refus_emission_devenu_notconfigured_n_espace_rien() {
        let nombre = Arc::new(Mutex::new(1usize));
        let script_nombre = Arc::clone(&nombre);
        let script: FacteurReponse = Arc::new(move |chemin, _tete| {
            let suffixe = chemin.trim_start_matches('/').trim_end_matches(".xml");
            let rendu = *script_nombre.lock().expect("verrou de test");
            Some(reponse_atomique(
                atome(&format!("Flux {suffixe}"), suffixe, rendu).as_bytes(),
            ))
        });
        let (port, _recues) = ecouteur_script(script).await;
        let db = test_db().await;
        let maintenant = t0();
        let flux = inserer_flux(
            &db,
            &format!("http://localhost:{port}/p.xml"),
            maintenant,
            0,
            None,
            None,
        )
        .await;
        let service = service(db.clone(), FeedsLimits::default());
        let events = config_evenements();

        // Premier succès : le flux a un `last_success_at`, l'émission devient possible au tour
        // suivant, où une entrée nouvelle arrive.
        let tour1 = poll_due_avec(&service, &events, maintenant)
            .await
            .expect("le premier tour réussit");
        assert_eq!(tour1.new_entries, 1, "l'entrée initiale est écrite");
        *nombre.lock().expect("verrou de test") = 2;

        let tour2_instant = apres(maintenant, 900);
        let events_bornee = config_evenements().with_limits(crate::events::config::EventLimits {
            max_payload_bytes: 1,
            ..Default::default()
        });
        let refus = poll_due_avec(&service, &events_bornee, tour2_instant)
            .await
            .expect_err("une charge utile hors borne fait refuser l'émission : l'appel est interrompu");
        assert_eq!(code(&refus), "MRD-FEEDS-005", "{refus}");

        let relu = recharger_flux(&db, flux.id).await;
        assert_eq!(
            relu.failure_count, 0,
            "un refus d'émission n'espace rien : compteur à 0"
        );
        assert_eq!(
            relu.next_fetch_at,
            apres(tour2_instant, 600),
            "laissé à l'échéance de sa réservation (bail 600 s), sans recul"
        );
        assert_eq!(
            relu.last_fetched_at,
            Some(maintenant),
            "la date de lecture du succès précédent est intacte"
        );
        assert_eq!(
            entrees_du_flux(&db, flux.id).await.len(),
            1,
            "transaction annulée : l'entrée nouvelle n'est pas écrite"
        );
        assert_eq!(compter_evenements(&db).await, 0, "aucun événement écrit");
    }

    // ── Scenario « deux interrogations simultanées ne partagent aucun flux (PostgreSQL) »

    // Patron des tests pg de la crate (./subscriptions.rs, `../events/migration.rs`) : schéma
    // neuf `t_<10 chiffres>_<8 hex>` par test via une connexion d'amorçage, pool dont le `search_path` est
    // ce schéma **puis `public`**, `Migrator::up` ensuite. Les messages d'échec ne
    // contiennent jamais l'URL.

    /// Variable d'environnement portant l'URL PostgreSQL de test (jamais affichée).
    const PG_URL_VAR: &str = "MIRYAD_TEST_PG_URL";

    fn pg_url() -> Option<String> {
        std::env::var(PG_URL_VAR).ok().filter(|v| !v.is_empty())
    }

    /// Les messages d'échec ne contiennent jamais l'URL : l'`DbErr` d'origine est écarté, pas
    /// affiché (patron de `../events/migration.rs`).
    fn scrub_url(texte: &str, url: &str) -> String {
        texte.replace(url, "<url>")
    }

    /// Base neuve d'un test pg : schéma `t_<10 chiffres>_<8 hex>` créé via une connexion d'amorçage, pool
    /// dont le `search_path` est ce schéma **puis `public`** (case V1, `../vector_migration.sdd` :
    /// sans `public`, le type `vector` de l'extension `pgvector` du banc est introuvable).
    async fn pg_schema_db() -> DatabaseConnection {
        let url = pg_url().expect("MIRYAD_TEST_PG_URL posée pour ce test");
        let amorcage = Database::connect(url.as_str()).await.unwrap_or_else(|err| {
            panic!(
                "connexion PostgreSQL impossible : {}",
                scrub_url(&err.to_string(), &url)
            )
        });
        let schema = crate::test_pg::fresh_schema(&amorcage)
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

    /// Vingt flux échus, deux `poll_due_avec` simultanées : chaque flux est demandé une seule
    /// fois — la réservation par mise à jour conditionnelle exclut tout partage. Banc :
    /// `MIRYAD_TEST_PG_URL=postgres://… cargo test --no-default-features --features feeds
    /// -- --ignored`.
    #[tokio::test]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL) : la réservation concurrente éprouve l'UPDATE conditionnel sous verrou réel ; banc : MIRYAD_TEST_PG_URL=postgres://… cargo test --no-default-features --features feeds -- --ignored"]
    async fn scenario_deux_interrogations_simultanees_ne_partagent_aucun_flux() {
        let (port, recues) = ecouteur_atomique().await;
        let db = pg_schema_db().await;
        Migrator::up(&db, None)
            .await
            .expect("les migrations montent le schéma PostgreSQL");
        let maintenant = t0();
        for index in 0..20 {
            inserer_flux(
                &db,
                &format!("http://localhost:{port}/f{index}.xml"),
                maintenant,
                0,
                None,
                None,
            )
            .await;
        }
        let service = service(db.clone(), FeedsLimits::default());
        let events = config_evenements();

        let (une, deux) = tokio::join!(
            poll_due_avec(&service, &events, maintenant),
            poll_due_avec(&service, &events, maintenant)
        );
        let une = une.expect("la première interrogation réussit");
        let deux = deux.expect("la seconde interrogation réussit");
        assert_eq!(une.failed + deux.failed, 0, "aucun échec");
        assert_eq!(
            une.claimed + deux.claimed,
            20,
            "vingt flux réservés, aucun partagé"
        );
        assert_eq!(une.fetched + deux.fetched, 20, "vingt lectures");
        let lues = uris(&recues);
        assert_eq!(lues.len(), 20, "vingt requêtes au total");
        for index in 0..20 {
            let chemin = format!("/f{index}.xml");
            assert_eq!(
                lues.iter().filter(|u| **u == chemin).count(),
                1,
                "chaque flux est demandé une seule fois"
            );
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
