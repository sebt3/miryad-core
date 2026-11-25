//! Horloge des tâches récurrentes de la crate (feature `workflow`, `./periodic.sdd`) : un objet
//! virtuel Restate `Periodic`, clé = identifiant de tâche (`prefixe:…`), dont `start` est
//! idempotent et dont `run` **se replanifie d'abord** (`send_after`) puis exécute le travail —
//! patron de l'exemple `cron.rs` de `restate-sdk` 0.12.1 (DSD `miryad-core/triggers#DEC-1`).
//!
//! Les tâches sont des [`PeriodicJob`] enregistrées par préfixe de clé dans [`PeriodicJobs`] ;
//! `events` (dispatcher), `triggers` (liaisons horaires) et plus tard `feeds` et `embedding` en
//! sont les clients. L'hôte lie [`Periodic`] à son endpoint Restate comme `DagInterpreter` et
//! `StepDispatcher`, et arme chaque chaîne par [`start_periodic`] (idempotent).

use std::sync::Arc;
use std::time::Duration;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use async_trait::async_trait;
use restate_sdk::prelude::{
    ContextClient, ContextReadState, ContextSideEffects, ContextWriteState, HandlerError, HandlerResult,
    ObjectContext,
};

use crate::workflow::client::WorkflowConfig;
use crate::workflow::error::WorkflowError;
use crate::workflow::error::classify_transport_error;

/// La tâche récurrente branchée sur l'horloge (`./periodic.sdd`, `Exposes`) : `prefix()` route
/// les clés (avant le premier `:`) ; `interval(key)` rend le délai avant le prochain tick —
/// `None` **arrête la chaîne** (liaison supprimée ou désactivée) ; `tick(key)` est le travail,
/// reçu avec la clé **entière**. `tick` ne rend aucune erreur : une erreur est journalisée par
/// la tâche elle-même.
#[async_trait]
pub trait PeriodicJob: Send + Sync + 'static {
    /// Préfixe de clé servi par la tâche : `[a-z0-9-]`, sans `:` (`"events"`, `"triggers"`, …).
    fn prefix(&self) -> &'static str;

    /// Délai avant le prochain tick de cette clé ; `None` pour arrêter la chaîne.
    async fn interval(&self, key: &str) -> Option<Duration>;

    /// Le travail d'un tick. Ne rend rien : les erreurs sont journalisées par la tâche.
    async fn tick(&self, key: &str);
}

/// Le registre préfixe → tâche ([`PeriodicJob`]) utilisé par l'objet `Periodic` pour router une
/// clé. `Clone` : chaque liaison d'endpoint partage le même registre.
#[derive(Clone, Default)]
pub struct PeriodicJobs {
    jobs: Vec<Arc<dyn PeriodicJob>>,
}

impl PeriodicJobs {
    /// Enregistre `job` sous son [`prefix`](PeriodicJob::prefix).
    ///
    /// # Errors
    ///
    /// [`WorkflowError::InvalidConfig`] (`MRD-WORKFLOW-007`) si le préfixe est vide, sort de la
    /// grammaire `[a-z0-9-]` (cette grammaire exclut donc le `:`) ou porte le préfixe d'une
    /// tâche déjà enregistrée ; le registre est alors inchangé.
    pub fn register(&mut self, job: Arc<dyn PeriodicJob>) -> Result<(), WorkflowError> {
        let prefixe = job.prefix();
        if prefixe.is_empty() {
            return Err(WorkflowError::InvalidConfig(
                "periodic job prefix is empty, expected [a-z0-9-]".to_string(),
            ));
        }
        if !prefixe
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            return Err(WorkflowError::InvalidConfig(format!(
                "periodic job prefix is not [a-z0-9-]: {prefixe}"
            )));
        }
        if self.jobs.iter().any(|j| j.prefix() == prefixe) {
            return Err(WorkflowError::InvalidConfig(format!(
                "periodic job prefix already registered: {prefixe}"
            )));
        }
        self.jobs.push(job);
        Ok(())
    }

    /// La tâche dont le préfixe précède le premier `:` de `key` ; `None` si aucune tâche
    /// n'est enregistrée sous ce préfixe (clé orpheline). Seule le routage regarde le
    /// préfixe : la clé **entière** est ce que la tâche reçoit (`Must` de `./periodic.sdd`).
    pub(crate) fn job_for(&self, key: &str) -> Option<&Arc<dyn PeriodicJob>> {
        let prefixe = key.split(':').next().unwrap_or(key);
        self.jobs.iter().find(|j| j.prefix() == prefixe)
    }
}

/// La clé d'état Restate de l'objet : l'instant du prochain tick, en millisecondes UTC (`i64`).
const ETAT_PROCHAINE_ECHEANCE: &str = "next_due_ms";

/// Marge d'incertitude sur la vie d'une chaîne (`./periodic.sdd`, `Must` de `start`) : une
/// échéance dépassée de plus d'une minute signale une chaîne suspendue (DSD `triggers#OI-1`),
/// à réarmer.
const MARGE_VIVANTE_MS: i64 = 60_000;

/// Longueur maximale d'une clé d'objet acceptée par [`start_periodic`], en octets.
const MAX_CLE_OCTETS: usize = 128;

/// L'objet virtuel Restate `Periodic` (`./periodic.sdd`) : clé = identifiant de tâche, deux
/// handlers sans entrée — `start` (armement idempotent) et `run` (tick et replanification).
/// Servi par l'hôte sur son propre endpoint, comme `DagInterpreter`.
pub struct Periodic {
    jobs: PeriodicJobs,
}

impl Periodic {
    /// Attache le registre de tâches au service ; l'hôte lie ensuite l'instance à son `Endpoint`.
    #[must_use]
    pub fn new(jobs: PeriodicJobs) -> Self {
        Self { jobs }
    }
}

#[restate_sdk::object(name = "Periodic", client_visibility = "pub(crate)")]
impl Periodic {
    /// Arme la chaîne si elle n'est pas déjà vivante : échéance présente à moins d'une minute →
    /// rien ; échéance absente ou dépassée de plus d'une minute (chaîne suspendue) → armer sur
    /// l'`interval` courant de la tâche. Idempotent : deux appels ne créent qu'une chaîne.
    #[handler]
    async fn start(&self, ctx: ObjectContext<'_>) -> Result<(), HandlerError> {
        let cle = ctx.key();
        let echeance = ctx.get::<i64>(ETAT_PROCHAINE_ECHEANCE).await?;
        let maintenant = ctx.run(heure_journalisee).await?;
        if let Some(echeance) = echeance
            && maintenant < echeance.saturating_add(MARGE_VIVANTE_MS)
        {
            return Ok(());
        }
        match tache_vers(&self.jobs, cle) {
            Some(job) => match job.interval(cle).await {
                None => ctx.clear(ETAT_PROCHAINE_ECHEANCE),
                Some(intervalle) => armer(&ctx, maintenant, intervalle),
            },
            None => ctx.clear(ETAT_PROCHAINE_ECHEANCE),
        }
        Ok(())
    }

    /// Un tick : `interval` `None` arrête la chaîne (état effacé) ; sinon **replanification
    /// d'abord** (état + `send_after`), puis `tick` — un `tick` qui panique est rattrapé et
    /// journalisé, `run` rend toujours `Ok` : un échec du travail ne rompt jamais la chaîne.
    #[handler]
    async fn run(&self, ctx: ObjectContext<'_>) -> Result<(), HandlerError> {
        let cle = ctx.key();
        match tache_vers(&self.jobs, cle) {
            Some(job) => match job.interval(cle).await {
                None => ctx.clear(ETAT_PROCHAINE_ECHEANCE),
                Some(intervalle) => {
                    let maintenant = ctx.run(heure_journalisee).await?;
                    armer(&ctx, maintenant, intervalle);
                    tick_a_l_abri(Arc::clone(job), cle.to_owned()).await;
                }
            },
            None => ctx.clear(ETAT_PROCHAINE_ECHEANCE),
        }
        Ok(())
    }
}

/// Routage de la clé vers sa tâche, avec la trace d'avertissement du `Must` « jamais de boucle
/// sur une clé orpheline » : une clé dont le préfixe n'a pas de tâche enregistrée arrête la
/// chaîne (état effacé par l'appelant) et journalise l'avertissement.
fn tache_vers<'a>(jobs: &'a PeriodicJobs, cle: &str) -> Option<&'a Arc<dyn PeriodicJob>> {
    let trouvee = jobs.job_for(cle);
    if trouvee.is_none() {
        tracing::warn!(
            key = %cle,
            "periodic chain stopped: no job registered for this key prefix"
        );
    }
    trouvee
}

/// Armer : poser `next_due_ms = maintenant + d` puis `send_after(d)` vers `run` du même objet
/// (`Must` de `./periodic.sdd`). L'arithmétique sature (`i64::MAX`) : une échéance hors plage
/// reste dans le futur — la replanification reprend plus tard, jamais avant l'heure.
fn armer(ctx: &ObjectContext<'_>, maintenant: i64, intervalle: Duration) {
    ctx.set(
        ETAT_PROCHAINE_ECHEANCE,
        maintenant.saturating_add(millisecondes(intervalle)),
    );
    ctx.object_client::<PeriodicClient>(ctx.key())
        .run()
        .send_after(intervalle);
}

/// Arme la chaîne `key` de l'objet `Periodic` : `POST {ingress_url}/Periodic/{key}/start`, corps
/// vide ; idempotent, à appeler au démarrage de chaque réplique.
///
/// # Errors
///
/// - [`WorkflowError::InvalidConfig`] (`MRD-WORKFLOW-007`) : `key` hors de la grammaire
///   `[A-Za-z0-9:_-]` sur 1 à 128 octets ou sans `:`, refusée **avant toute requête** ; ou
///   `ingress_url` (ou `admin_url`) invalide par [`WorkflowConfig::validate`].
/// - [`WorkflowError::RestateUnreachable`] (`MRD-WORKFLOW-001`) : ingress injoignable.
/// - [`WorkflowError::RestateRejected`] (`MRD-WORKFLOW-002`) : l'ingress répond hors `2xx`,
///   corps verbatim (comme `trigger_run` de ./client.rs).
pub async fn start_periodic(
    config: &WorkflowConfig,
    http: &reqwest::Client,
    key: &str,
) -> Result<(), WorkflowError> {
    valider_cle(key)?;
    config.validate()?;
    let reponse = http
        .post(format!("{}/Periodic/{}/start", config.ingress_url, key))
        .send()
        .await
        .map_err(classify_transport_error)?;
    let statut = reponse.status();
    if !statut.is_success() {
        let corps = reponse.text().await.map_err(classify_transport_error)?;
        return Err(WorkflowError::RestateRejected {
            status: statut.as_u16(),
            body: corps,
        });
    }
    Ok(())
}

/// Grammaire d'une clé d'objet : `[A-Za-z0-9:_-]`, 1 à 128 octets, contenant au moins un `:` —
/// vérifiée avant toute requête (`./periodic.sdd`, `Scenario` « une clé mal formée est refusée
/// avant toute requête »).
fn valider_cle(cle: &str) -> Result<(), WorkflowError> {
    let correcte = !cle.is_empty()
        && cle.len() <= MAX_CLE_OCTETS
        && cle
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b':' | b'_' | b'-'))
        && cle.contains(':');
    if correcte {
        return Ok(());
    }
    Err(WorkflowError::InvalidConfig(format!(
        "periodic key must be 1 to {MAX_CLE_OCTETS} bytes of [A-Za-z0-9:_-] containing a ':': {cle}"
    )))
}

/// Le `tick` de `job` exécuté sur une tâche tokio dédiée, sa panique rattrapée par la `JoinError`
/// et journalisée (clé seulement) : `run` peut rendre `Ok` quoi qu'il arrive (`Must` de
/// `./periodic.sdd`). `restate-sdk` sert ses handlers sur tokio (`http_server`) ; le rattrapage
/// n'a pas de courant porteur hors runtime tokio.
async fn tick_a_l_abri(job: Arc<dyn PeriodicJob>, cle: String) {
    let cle_pour_trace = cle.clone();
    let jointure = tokio::spawn(async move {
        job.tick(&cle).await;
    });
    match jointure.await {
        Ok(()) => {}
        Err(erreur) if erreur.is_panic() => {
            tracing::error!(key = %cle_pour_trace, "periodic tick panicked");
        }
        Err(_) => {
            tracing::error!(key = %cle_pour_trace, "periodic tick was cancelled");
        }
    }
}

/// Fermeture de `ctx.run` lisant l'heure (`Must` de `./periodic.sdd` : horodatage **journalisé**,
/// rejeu déterministe — jamais de `SystemTime::now` hors d'un `ctx.run`). Avant 1970 (hors
/// réalité du déploiement) : `0`.
async fn heure_journalisee() -> HandlerResult<i64> {
    Ok(maintenant_ms())
}

/// L'instant courant en millisecondes UTC, lu **uniquement** par [`heure_journalisee`] dans un
/// `ctx.run`.
fn maintenant_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

/// Un [`Duration`] en millisecondes, saturé à `i64::MAX` (durées bien au-delà de tout intervalle
/// de tick ; l'état et la replanification restent cohérents dans tous les cas).
fn millisecondes(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    // ── Tâches factices ──

    /// Tâche de fixture : enregistre dans `recus` chaque clé entière reçue par `tick`.
    struct Sonde {
        prefix: &'static str,
        recus: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl PeriodicJob for Sonde {
        fn prefix(&self) -> &'static str {
            self.prefix
        }
        async fn interval(&self, _key: &str) -> Option<Duration> {
            Some(Duration::from_secs(3))
        }
        async fn tick(&self, key: &str) {
            self.recus.lock().expect("journal de test").push(key.to_string());
        }
    }

    /// Tâche de fixture dont `tick` panique à son deuxième appel, réussit aux autres ; le
    /// compteur est partagé avec le test (`Arc`) pour l'observer sans `Any`/downcast.
    struct Paniqueuse {
        appels: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl PeriodicJob for Paniqueuse {
        fn prefix(&self) -> &'static str {
            "sonde"
        }
        async fn interval(&self, _key: &str) -> Option<Duration> {
            Some(Duration::from_secs(3))
        }
        async fn tick(&self, _key: &str) {
            let n = self.appels.fetch_add(1, Ordering::SeqCst) + 1;
            assert!(n != 2, "tick de fixture : panique au deuxième appel");
        }
    }

    /// Se lie à un port libre de la boucle locale puis le relâche : toute connexion suivante est
    /// refusée — l'« ingress injoignable » du test de clé, sans serveur du tout (patron de
    /// `crate::workflow::error::tests`).
    fn port_firme() -> u16 {
        let Ok(listener) = std::net::TcpListener::bind("127.0.0.1:0") else {
            panic!("impossible de binder un port libre sur 127.0.0.1");
        };
        let Ok(addr) = listener.local_addr() else {
            panic!("adresse locale indisponible");
        };
        drop(listener);
        addr.port()
    }

    fn client_test() -> reqwest::Client {
        let Ok(client) = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(10))
            .build()
        else {
            panic!("le client reqwest de test doit se construire");
        };
        client
    }

    /// Scenario « un préfixe se route vers sa tâche » : deux tâches factices `"events"` et
    /// `"triggers"` ; `"events:dispatch"` et `"triggers:7"` atteignent chacune **sa** tâche avec
    /// la **clé entière**. Une clé d'un préfixe inconnu ne route nulle part.
    #[tokio::test]
    async fn un_prefixe_se_route_vers_sa_tache() {
        let recus_events = Arc::new(Mutex::new(Vec::new()));
        let recus_triggers = Arc::new(Mutex::new(Vec::new()));
        let mut jobs = PeriodicJobs::default();
        jobs.register(Arc::new(Sonde {
            prefix: "events",
            recus: Arc::clone(&recus_events),
        }))
        .expect("le préfixe « events » est libre");
        jobs.register(Arc::new(Sonde {
            prefix: "triggers",
            recus: Arc::clone(&recus_triggers),
        }))
        .expect("le préfixe « triggers » est libre");

        for cle in ["events:dispatch", "triggers:7"] {
            let trouvee = jobs
                .job_for(cle)
                .unwrap_or_else(|| panic!("la clé {cle} doit atteindre sa tâche"));
            trouvee.tick(cle).await;
        }
        assert_eq!(
            *recus_events.lock().expect("journal events"),
            vec!["events:dispatch".to_string()],
            "la clé du préfixe « events » atteint la tâche events avec la clé entière"
        );
        assert_eq!(
            *recus_triggers.lock().expect("journal triggers"),
            vec!["triggers:7".to_string()],
            "la clé du préfixe « triggers » atteint la tâche triggers avec la clé entière"
        );
        assert!(
            jobs.job_for("inconnu:1").is_none(),
            "aucune tâche sous le préfixe « inconnu »"
        );
    }

    /// Scenario « register refuse un préfixe mauvais ou pris » : sur un registre portant
    /// `"events"`, un second `"events"`, le préfixe vide et `"Ev:ents"` rendent chacun
    /// `InvalidConfig` (`MRD-WORKFLOW-007`) et le registre reste inchangé (un préfixe neuf
    /// s'enregistre toujours après les échecs, `"events"` reste unique et routable).
    #[test]
    fn register_refuse_un_prefixe_mauvais_ou_pris() {
        let refusables: [(&str, &str); 3] = [
            ("events", "second « events » : préfixe déjà pris"),
            ("", "préfixe vide"),
            ("Ev:ents", "hors grammaire [a-z0-9-] et portant un « : »"),
        ];
        let mut jobs = PeriodicJobs::default();
        jobs.register(Arc::new(Sonde {
            prefix: "events",
            recus: Arc::new(Mutex::new(Vec::new())),
        }))
        .expect("le premier « events » s'enregistre");
        for (prefix, quoi) in refusables {
            let err = jobs
                .register(Arc::new(Sonde {
                    prefix,
                    recus: Arc::new(Mutex::new(Vec::new())),
                }))
                .expect_err(quoi);
            assert!(
                matches!(err, WorkflowError::InvalidConfig(_)),
                "attendu InvalidConfig pour {quoi}, rendu : {err}"
            );
            assert!(
                err.to_string()
                    .starts_with("MRD-WORKFLOW-007: invalid workflow configuration: "),
                "le code 007 doit ouvrir le rendu, rendu : {err}"
            );
        }
        // Registre inchangé : « events » reste routable et un préfixe neuf s'enregistre encore.
        assert!(jobs.job_for("events:dispatch").is_some(), "« events » est intact");
        jobs.register(Arc::new(Sonde {
            prefix: "feeds",
            recus: Arc::new(Mutex::new(Vec::new())),
        }))
        .expect("les refus n'ont rien corrompu : « feeds » s'enregistre");
        assert!(jobs.job_for("feeds:x").is_some());
    }

    /// Scenario « une clé mal formée est refusée avant toute requête » : `""`,
    /// `"sans-deux-points"`, `"a/b:c"` et une clé de 129 octets rendent chacune `InvalidConfig`
    /// (`MRD-WORKFLOW-007`) **sans contacter l'ingress** — l'ingress de ce test est un port
    /// refusant : un appel réseau aurait rendu `RestateUnreachable` (`001`), jamais `007`.
    #[tokio::test]
    async fn une_cle_mal_formee_est_refusee_avant_toute_requete() {
        let config = WorkflowConfig {
            admin_url: format!("http://127.0.0.1:{}", port_firme()),
            ingress_url: format!("http://127.0.0.1:{}", port_firme()),
            deployment_url: "http://127.0.0.1:9080".to_string(),
        };
        let cle_129 = format!("x:{}", "y".repeat(127));
        assert_eq!(cle_129.len(), 129, "la fixture doit faire 129 octets");
        for cle in ["", "sans-deux-points", "a/b:c", cle_129.as_str()] {
            let rendu = start_periodic(&config, &client_test(), cle).await;
            let Err(err) = rendu else {
                panic!("la clé {cle:?} devait être refusée, rendu : Ok");
            };
            assert!(
                matches!(err, WorkflowError::InvalidConfig(_)),
                "la clé {cle:?} doit rendre InvalidConfig avant toute requête, rendu : {err}"
            );
            assert!(
                err.to_string()
                    .starts_with("MRD-WORKFLOW-007: invalid workflow configuration: "),
                "le code 007 doit ouvrir le rendu, rendu : {err}"
            );
        }
    }

    /// Moitié rattrapable du Scenario « une chaîne survit à l'échec de son travail » : le seam
    /// `tick_a_l_abri` rattrape la panique du deuxième appel de `tick` sans la propager, et la
    /// tâche est rappelée après (la chaîne n'est pas rompue). La survie sur un vrai banc Restate
    /// s'exerce dans `/tests/workflow_periodic.rs`.
    #[tokio::test]
    async fn un_tick_qui_panique_est_rattrape_sans_rompre_la_chaine() {
        let appels = Arc::new(AtomicUsize::new(0));
        let tache: Arc<dyn PeriodicJob> = Arc::new(Paniqueuse {
            appels: Arc::clone(&appels),
        });
        tick_a_l_abri(Arc::clone(&tache), "sonde:a".to_string()).await;
        tick_a_l_abri(Arc::clone(&tache), "sonde:a".to_string()).await;
        tick_a_l_abri(tache, "sonde:a".to_string()).await;
        assert_eq!(
            appels.load(Ordering::SeqCst),
            3,
            "les trois ticks ont été tentés : la panique du deuxième n'a rompu ni l'appel ni la suite"
        );
    }
}
