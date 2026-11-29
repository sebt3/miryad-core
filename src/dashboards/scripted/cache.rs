//! Cache des résultats de widgets scriptés — trait et implémentation mémoire (`./cache.sdd`).
//!
//! Clé **(sujet, contexte, tableau, widget, empreinte du script)** : un résultat ne passe
//! jamais d'un spectateur à un autre. Le cache fournit le mécanisme — durée de vie à l'appel,
//! partage d'une exécution en cours via une tâche `tokio::spawn`, annulation du jeton quand le
//! dernier demandeur abandonne — la politique (défauts, plafonds) reste à l'hôte. L'horloge
//! passe uniquement par [`Clock`] ; `MemoryWidgetCache` est mono-réplique, état du processus.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use chrono::{DateTime, TimeDelta, Utc};
use futures::future::BoxFuture;
use vynil_core::cancel::CancelToken;

use crate::dashboards::error::DashboardsError;
use crate::dashboards::model::WidgetOutput;

/// Source de `computed_at` et de l'âge d'une entrée : la production passe `Utc::now`,
/// les tests une horloge réglable. Aucune lecture de l'horloge système ailleurs.
pub type Clock = Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>;

/// Clé d'une entrée : `(sujet, contexte, tableau, widget, empreinte du script)`.
/// `script_hash` change dès que le script change, ce qui invalide l'entrée ancienne.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct CacheKey {
    /// Identifiant du sujet demandeur — un résultat ne passe jamais d'un spectateur à un autre.
    pub subject: String,
    /// Contexte du widget (chaîne `lymaille`).
    pub context: String,
    /// Identifiant du tableau de bord.
    pub dashboard: i32,
    /// Identifiant du widget dans la définition du tableau.
    pub widget: String,
    /// Empreinte du script au moment de l'appel.
    pub script_hash: u64,
}

/// Résultat d'une exécution, horodaté par le cache.
#[derive(Clone, Debug)]
pub struct Entry {
    /// Sortie validée du script.
    pub output: WidgetOutput,
    /// Horodatage posé par le cache (via [`Clock`]) à la fin du calcul.
    pub computed_at: DateTime<Utc>,
    /// Durée du calcul rapportée par le calculateur, en millisecondes.
    pub duration_ms: u64,
}

/// Résultat d'un `get_or_compute` : l'entrée, et si elle vient du cache.
#[derive(Clone, Debug)]
pub struct Fetched {
    /// L'entrée servie ou calculée.
    pub entry: Entry,
    /// Vrai seulement quand l'entrée vient du cache ; un calcul pour cet appel ou partagé
    /// depuis une exécution déclenchée par un autre appel vaut faux.
    pub cached: bool,
}

/// Fermeture de calcul d'une entrée : reçoit le jeton d'annulation créé par le cache,
/// rend l'entrée ou l'erreur du calcul.
pub type ComputeFn =
    Box<dyn FnOnce(CancelToken) -> BoxFuture<'static, Result<Entry, DashboardsError>> + Send>;

/// Mécanisme de cache des widgets scriptés, objet-sûr. Seul appelant : `./service.sdd`.
pub trait WidgetCache: Send + Sync {
    /// Rend l'entrée de `key` : depuis le cache si elle est plus jeune que `ttl_secs` et que
    /// `refresh` est faux, sinon par `compute` — en partageant une exécution déjà en cours pour
    /// la même clé. `ttl_secs == 0` désactive le service du cache (recalcul à chaque appel).
    /// Une exécution dont tous les demandeurs ont abandonné est annulée et n'écrit pas d'entrée.
    /// (`BoxFuture` est déjà `#[must_use]` par la trait `Future`.)
    fn get_or_compute(
        &self,
        key: CacheKey,
        ttl_secs: u64,
        refresh: bool,
        compute: ComputeFn,
    ) -> BoxFuture<'_, Result<Fetched, DashboardsError>>;
}

/// Résultat partagé d'une exécution en cours, lu par tous ses demandeurs.
type Outcome = Result<Entry, DashboardsError>;

/// Exécution en cours pour une clé : canal de résultat, compte de demandeurs, jeton créé
/// par le cache (cloné dans `compute`, annulé quand le dernier demandeur abandonne).
struct InFlight {
    tx: tokio::sync::watch::Sender<Option<Outcome>>,
    waiters: AtomicUsize,
    token: CancelToken,
}

/// Entrée conservée : l'entrée publique et le `ttl_secs` de l'appel qui l'a calculée — son
/// expiration est `computed_at` + cette durée (borne de mémoire, amendement 2026-11-26).
struct Stored {
    entry: Entry,
    ttl_secs: u64,
}

/// État partagé de [`MemoryWidgetCache`] (le `Clone` du type partage cet `Arc`).
struct Inner {
    clock: Clock,
    entries: Mutex<HashMap<CacheKey, Stored>>,
    inflights: Mutex<HashMap<CacheKey, Arc<InFlight>>>,
}

/// Verrou sans panique sur Mutex poisonné : l'état interne reste exploitable, une panique
/// ailleurs ne doit pas transformer le cache en panique.
fn lock_shared<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// L'entrée est-elle servable : son âge, mesuré par `now` (venu de la [`Clock`]), est
/// **inférieur** à `ttl_secs`. Un `ttl_secs` au-delà de la portée de `TimeDelta` n'expire
/// jamais en pratique.
fn entry_is_fresh(entry: &Entry, now: DateTime<Utc>, ttl_secs: u64) -> bool {
    let ttl = i64::try_from(ttl_secs).ok().and_then(TimeDelta::try_seconds);
    match ttl {
        Some(ttl) => now.signed_duration_since(entry.computed_at) < ttl,
        None => true,
    }
}

/// L'entrée conservée est-elle servable à un appel de `ttl_secs` donné : non expirée par la
/// durée de vie de l'appel qui l'a calculée (amendement 2026-11-26) **et** d'âge inférieur au
/// `ttl_secs` de l'appel (`Must` d'origine).
fn entry_is_servable(stored: &Stored, now: DateTime<Utc>, call_ttl_secs: u64) -> bool {
    entry_is_fresh(&stored.entry, now, call_ttl_secs.min(stored.ttl_secs))
}

/// Purge à chaque insertion (borne de mémoire, amendement 2026-11-26) : retire les entrées
/// expirées — expiration = `computed_at` + le `ttl_secs` de l'appel qui les a calculées — et
/// toute entrée de même (sujet, contexte, tableau, widget) à une autre empreinte de script que
/// celle insérée.
fn purge_for_insert(entries: &mut HashMap<CacheKey, Stored>, now: DateTime<Utc>, key: &CacheKey) {
    entries.retain(|existing, stored| {
        let expired = !entry_is_fresh(&stored.entry, now, stored.ttl_secs);
        let same_target = existing.subject == key.subject
            && existing.context == key.context
            && existing.dashboard == key.dashboard
            && existing.widget == key.widget;
        let superseded = same_target && existing.script_hash != key.script_hash;
        !(expired || superseded)
    });
}

/// Couture `cfg(test)` pour le Scenario « un appel arrivé à l'achèvement ne recalcule pas » :
/// le prochain appel de `get_or_compute` portant la clé armée s'arrête entre la première lecture
/// de l'entrée et la création de l'exécution, et attend la libération. Aucune production ne
/// compile ce module ; l'armement est clé par clé pour n'intercepter que l'appel visé.
#[cfg(test)]
mod test_seam {
    use std::sync::mpsc::Receiver;
    use std::sync::{Mutex, OnceLock};

    use super::CacheKey;
    use super::lock_shared;
    use tokio::sync::Notify;

    /// Couture armée : clé visée, signal d'arrivée, channel de libération.
    pub struct Armed {
        pub key: CacheKey,
        pub reached: std::sync::Arc<Notify>,
        pub release: Receiver<()>,
    }

    fn armed() -> &'static Mutex<Option<Armed>> {
        static ARMED: OnceLock<Mutex<Option<Armed>>> = OnceLock::new();
        ARMED.get_or_init(|| Mutex::new(None))
    }

    /// Arme la couture : le prochain appel de `get_or_compute` sur `key` s'y arrêtera.
    pub fn arm(key: CacheKey, reached: std::sync::Arc<Notify>, release: Receiver<()>) {
        *lock_shared(armed()) = Some(Armed {
            key,
            reached,
            release,
        });
    }

    /// Déclenche la couture si l'appel courant porte la clé armée : signale l'arrivée, attend
    /// la libération (le récepteur lâché — test interrompu — libère sans bloquer).
    pub fn fire(key: &CacheKey) {
        let taken = {
            let mut guard = lock_shared(armed());
            let matches = guard.as_ref().is_some_and(|a| &a.key == key);
            if matches { guard.take() } else { None }
        };
        if let Some(seam) = taken {
            seam.reached.notify_one();
            let _ = seam.release.recv();
        }
    }
}

/// Garde d'un demandeur inscrit sur une exécution en cours : son Drop décrément le compte de
/// demandeurs — abandon ou achèvement — et, quand le dernier s'en va, annule le jeton créé
/// par le cache et retire l'exécution de la table. Si l'exécution s'est déjà achevée (entrée
/// retirée de la table par `run_compute`), le garde ne fait plus rien.
struct InFlightGuard {
    inner: Arc<Inner>,
    key: CacheKey,
    inflight: Arc<InFlight>,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        let mut inflights = lock_shared(&self.inner.inflights);
        let ours = inflights
            .get(&self.key)
            .is_some_and(|current| Arc::ptr_eq(current, &self.inflight));
        if !ours {
            return;
        }
        let previous = self.inflight.waiters.fetch_sub(1, Ordering::AcqRel);
        if previous == 1 {
            self.inflight.token.cancel();
            inflights.remove(&self.key);
        }
    }
}

/// Future d'un demandeur : attend le résultat partagé sur le canal de l'exécution. Le garde
/// vit aussi longtemps que l'attente : l'abandon de la future est l'abandon du demandeur.
/// `Err` du canal (expéditeur disparu sans résultat, ex. runtime fermé) rend `Internal`.
fn wait_for_outcome(
    mut rx: tokio::sync::watch::Receiver<Option<Outcome>>,
    guard: InFlightGuard,
) -> BoxFuture<'static, Result<Fetched, DashboardsError>> {
    Box::pin(async move {
        let _requested = guard;
        loop {
            let taken = rx.borrow_and_update().clone();
            if let Some(outcome) = taken {
                return match outcome {
                    Ok(computed) => Ok(Fetched {
                        entry: computed,
                        cached: false,
                    }),
                    Err(err) => Err(err),
                };
            }
            if rx.changed().await.is_err() {
                return Err(DashboardsError::Internal);
            }
        }
    })
}

/// Tâche qui exécute `compute` pour une clé : le corps de `compute` court dans sa propre
/// tâche `tokio::spawn` (l'abandon d'un demandeur n'interrompt pas l'exécution partagée, et
/// une panique y est captée en `JoinError`). À l'achèvement : si l'exécution est toujours la
/// sienne (aucun abandon total ne l'a déposée), l'entrée est horodatée par la [`Clock`] puis
/// conservée — jamais après annulation, jamais sur un échec, jamais avec `ttl_secs` 0 — sous le
/// même verrou qui la retire de la table des exécutions en cours, après purge des entrées
/// expirées et périmées (amendement 2026-11-26) ; le résultat n'est diffusé qu'ensuite.
async fn run_compute(
    inner: Arc<Inner>,
    key: CacheKey,
    inflight: Arc<InFlight>,
    token: CancelToken,
    ttl_secs: u64,
    compute: ComputeFn,
) {
    let outcome: Outcome = match tokio::spawn(compute(token)).await {
        Ok(result) => {
            let now = (inner.clock)();
            result.map(|mut computed| {
                computed.computed_at = now;
                computed
            })
        }
        Err(join_err) => {
            // Panique (ou abandon de tâche) : Internal (024) pour tous les demandeurs,
            // sans resume_unwind ni entrée (`./cache.sdd`, Raises).
            tracing::warn!(
                cancelled = join_err.is_cancelled(),
                panicked = join_err.is_panic(),
                "dashboards::scripted::cache: la tâche de calcul s'est terminée sans résultat"
            );
            Err(DashboardsError::Internal)
        }
    };
    {
        // La table des exécutions en cours est verrouillée pendant toute l'insertion : un
        // appel qui cherche à créer une exécution sous ce verrou voit l'entrée dès qu'il n'y a
        // plus d'exécution — la fenêtre de double calcul est fermée (amendement 2026-11-26).
        let mut inflights = lock_shared(&inner.inflights);
        let ours = inflights
            .get(&key)
            .is_some_and(|current| Arc::ptr_eq(current, &inflight));
        if ours {
            if let Ok(computed) = &outcome
                && ttl_secs != 0
                && !inflight.token.is_cancelled()
            {
                let mut entries = lock_shared(&inner.entries);
                purge_for_insert(&mut entries, computed.computed_at, &key);
                entries.insert(
                    key.clone(),
                    Stored {
                        entry: computed.clone(),
                        ttl_secs,
                    },
                );
            }
            inflights.remove(&key);
        }
    }
    let _ = inflight.tx.send(Some(outcome));
}

/// Cache en mémoire du processus, mono-réplique. `Clone` partage le même état.
#[derive(Clone)]
pub struct MemoryWidgetCache {
    inner: Arc<Inner>,
}

/// Couture `cfg(test)` d'introspection : Snapshot des clés présentes en cache, pour les
/// Scenarios qui prouvent que le cache ne retient rien d'expiré ou de périmé.
#[cfg(test)]
impl MemoryWidgetCache {
    fn test_entries(&self) -> Vec<CacheKey> {
        lock_shared(&self.inner.entries).keys().cloned().collect()
    }
}

impl MemoryWidgetCache {
    /// Cache vide horodaté par `clock`.
    #[must_use]
    pub fn new(clock: Clock) -> Self {
        Self {
            inner: Arc::new(Inner {
                clock,
                entries: Mutex::new(HashMap::new()),
                inflights: Mutex::new(HashMap::new()),
            }),
        }
    }
}

impl WidgetCache for MemoryWidgetCache {
    fn get_or_compute(
        &self,
        key: CacheKey,
        ttl_secs: u64,
        refresh: bool,
        compute: ComputeFn,
    ) -> BoxFuture<'_, Result<Fetched, DashboardsError>> {
        // Service du cache (première lecture) : une entrée plus jeune que `ttl_secs`, jamais
        // avec `refresh` vrai ni avec `ttl_secs` 0 (le cache est désactivé à l'appel).
        let now = (self.inner.clock)();
        if ttl_secs != 0 && !refresh {
            let entries = lock_shared(&self.inner.entries);
            if let Some(stored) = entries
                .get(&key)
                .filter(|stored| entry_is_servable(stored, now, ttl_secs))
            {
                let fetched = Fetched {
                    entry: stored.entry.clone(),
                    cached: true,
                };
                return Box::pin(std::future::ready(Ok(fetched)));
            }
        }
        #[cfg(test)]
        test_seam::fire(&key);
        // Partage ou déclenchement de l'exécution : la table des exécutions en cours est
        // verrouillée de la recherche à l'insertion, et l'entrée est revérifiée sous ce verrou
        // (sauf `refresh` ou `ttl_secs` 0) — un appel arrivé à l'achèvement d'une exécution
        // trouve son entrée au lieu d'en déclencher une seconde (amendement 2026-11-26).
        let mut inflights = lock_shared(&self.inner.inflights);
        if let Some(inflight) = inflights.get(&key) {
            inflight.waiters.fetch_add(1, Ordering::AcqRel);
            let rx = inflight.tx.subscribe();
            let guard = InFlightGuard {
                inner: Arc::clone(&self.inner),
                key,
                inflight: Arc::clone(inflight),
            };
            return wait_for_outcome(rx, guard);
        }
        if ttl_secs != 0 && !refresh {
            let entries = lock_shared(&self.inner.entries);
            if let Some(stored) = entries
                .get(&key)
                .filter(|stored| entry_is_servable(stored, now, ttl_secs))
            {
                let fetched = Fetched {
                    entry: stored.entry.clone(),
                    cached: true,
                };
                return Box::pin(std::future::ready(Ok(fetched)));
            }
        }
        // Le calcul court dans une tâche du runtime ; hors runtime, aucune panique de
        // `tokio::spawn` : le contrat rend Internal (024).
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return Box::pin(std::future::ready(Err(DashboardsError::Internal)));
        };
        let token = CancelToken::new();
        let (tx, rx) = tokio::sync::watch::channel(None);
        let inflight = Arc::new(InFlight {
            tx,
            waiters: AtomicUsize::new(1),
            token: token.clone(),
        });
        inflights.insert(key.clone(), Arc::clone(&inflight));
        drop(inflights);
        handle.spawn(run_compute(
            Arc::clone(&self.inner),
            key.clone(),
            Arc::clone(&inflight),
            token,
            ttl_secs,
            compute,
        ));
        let guard = InFlightGuard {
            inner: Arc::clone(&self.inner),
            key,
            inflight,
        };
        wait_for_outcome(rx, guard)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
    use std::time::Duration;

    use chrono::{DateTime, TimeDelta, Utc};
    use futures::future::join_all;
    use serde_json::json;
    use tokio::sync::{Notify, oneshot};
    use vynil_core::cancel::CancelToken;

    use super::{CacheKey, Clock, ComputeFn, Entry, MemoryWidgetCache, WidgetCache};
    use crate::dashboards::error::DashboardsError;
    use crate::dashboards::model::WidgetOutput;

    /// Instant de référence de l'horloge réglable des tests.
    fn epoch() -> DateTime<Utc> {
        DateTime::from_timestamp(1_700_000_000, 0).unwrap()
    }

    /// Horloge réglable : `epoch` + les secondes posées par le test dans le compteur rendu.
    fn test_clock() -> (Clock, Arc<AtomicI64>) {
        let offset = Arc::new(AtomicI64::new(0));
        let handle = Arc::clone(&offset);
        let clock: Clock = Arc::new(move || epoch() + TimeDelta::seconds(handle.load(Ordering::SeqCst)));
        (clock, offset)
    }

    fn key(subject: &str, script_hash: u64) -> CacheKey {
        CacheKey {
            subject: subject.to_string(),
            context: "ctx".to_string(),
            dashboard: 7,
            widget: "w1".to_string(),
            script_hash,
        }
    }

    fn entry(value: i64) -> Entry {
        Entry {
            output: WidgetOutput {
                widget_type: "stat".to_string(),
                config: json!({ "v": value }),
            },
            computed_at: epoch(),
            duration_ms: 1,
        }
    }

    /// `compute` immédiat : incrémente `count` à l'appel, rend `entry(value)`.
    fn compute(count: Arc<AtomicUsize>, value: i64) -> ComputeFn {
        Box::new(move |_token: CancelToken| {
            count.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move { Ok(entry(value)) })
        })
    }

    /// Scenario « le second appel dans la durée de vie ne recalcule pas » : une entrée calculée
    /// il y a 10 s avec `ttl_secs` 3600 est servie sans rappel de `compute`, `cached` vrai.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scenario_le_second_appel_dans_la_duree_de_vie_ne_recalcule_pas() {
        let (clock, offset) = test_clock();
        let cache = MemoryWidgetCache::new(clock);
        let count = Arc::new(AtomicUsize::new(0));
        let k = key("ana", 1);
        let first = cache
            .get_or_compute(k.clone(), 3600, false, compute(Arc::clone(&count), 1))
            .await
            .expect("le premier calcul réussit");
        assert!(!first.cached, "le premier appel calcule, ne sert pas du cache");
        assert_eq!(count.load(Ordering::SeqCst), 1);
        offset.store(10, Ordering::SeqCst);
        let second = cache
            .get_or_compute(k, 3600, false, compute(Arc::clone(&count), 2))
            .await
            .expect("le second appel réussit");
        assert!(second.cached, "une entrée de 10 s sous ttl 3600 est servie");
        assert_eq!(second.entry.output.config, json!({ "v": 1 }));
        assert_eq!(
            count.load(Ordering::SeqCst),
            1,
            "compute n'est pas appelé par le second appel"
        );
    }

    /// Scenario « un autre utilisateur ne reçoit pas le résultat du premier » : `subject` est
    /// dans la clé, « ben » déclenche son propre calcul.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scenario_un_autre_utilisateur_ne_recoit_pas_le_resultat_du_premier() {
        let (clock, _offset) = test_clock();
        let cache = MemoryWidgetCache::new(clock);
        let count_ana = Arc::new(AtomicUsize::new(0));
        let count_ben = Arc::new(AtomicUsize::new(0));
        let first = cache
            .get_or_compute(key("ana", 1), 3600, false, compute(Arc::clone(&count_ana), 1))
            .await
            .expect("le calcul d'ana réussit");
        assert!(!first.cached);
        let second = cache
            .get_or_compute(key("ben", 1), 3600, false, compute(Arc::clone(&count_ben), 2))
            .await
            .expect("le calcul de ben réussit");
        assert_eq!(count_ben.load(Ordering::SeqCst), 1, "compute est appelé pour ben");
        assert!(!second.cached, "ben ne reçoit pas l'entrée d'ana");
        assert_eq!(second.entry.output.config, json!({ "v": 2 }));
    }

    /// Scenario « modifier le script ou actualiser relance » : un changement de `script_hash`
    /// puis un appel avec `refresh` vrai appellent `compute` dans les deux cas.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scenario_modifier_le_script_ou_actualiser_relance() {
        let (clock, _offset) = test_clock();
        let cache = MemoryWidgetCache::new(clock);
        let count = Arc::new(AtomicUsize::new(0));
        cache
            .get_or_compute(key("ana", 1), 3600, false, compute(Arc::clone(&count), 1))
            .await
            .expect("le calcul initial réussit");
        assert_eq!(count.load(Ordering::SeqCst), 1);
        let changed = cache
            .get_or_compute(key("ana", 2), 3600, false, compute(Arc::clone(&count), 2))
            .await
            .expect("le calcul sous nouvel empreinte réussit");
        assert_eq!(count.load(Ordering::SeqCst), 2, "changer script_hash relance");
        assert!(!changed.cached);
        let refreshed = cache
            .get_or_compute(key("ana", 2), 3600, true, compute(Arc::clone(&count), 3))
            .await
            .expect("le calcul avec refresh réussit");
        assert_eq!(count.load(Ordering::SeqCst), 3, "refresh vrai relance");
        assert!(!refreshed.cached);
    }

    /// Scenario « `ttl_secs` 0 désactive le cache » : même avec une entrée calculée à l'instant,
    /// `ttl_secs` 0 recalcule.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scenario_ttl_0_desactive_le_cache() {
        let (clock, _offset) = test_clock();
        let cache = MemoryWidgetCache::new(clock);
        let count = Arc::new(AtomicUsize::new(0));
        cache
            .get_or_compute(key("ana", 1), 3600, false, compute(Arc::clone(&count), 1))
            .await
            .expect("le calcul initial réussit");
        assert_eq!(count.load(Ordering::SeqCst), 1);
        let bypassed = cache
            .get_or_compute(key("ana", 1), 0, false, compute(Arc::clone(&count), 2))
            .await
            .expect("l'appel avec ttl 0 réussit");
        assert_eq!(count.load(Ordering::SeqCst), 2, "ttl 0 désactive le cache");
        assert!(!bypassed.cached);
        assert_eq!(bypassed.entry.output.config, json!({ "v": 2 }));
    }

    /// Scenario « des demandes concurrentes partagent une execution » : dix appels simultanes
    /// sur la meme cle sans entree appellent compute une seule fois et recoivent le meme
    /// resultat, cached faux.
    ///
    /// La premisse « simultanés » est garantie par une barrière d'arrivées, pas par le seul
    /// `join_all` : l'inscription d'un demandeur est synchrone à l'appel de `get_or_compute`,
    /// donc un compteur incrémenté après chaque appel sait exactement quand les dix sont
    /// engagés. Le calcul attend la dixième arrivée avant de rendre : l'entrée ne peut pas
    /// être insérée avant le dixième engagement, et aucun demandeur ne peut tomber sur elle
    /// (`cached` vrai). Sans cette barrière, sous charge, la tâche de calcul spawnée au premier
    /// appel pouvait s'achever entre deux appels et un demandeur suivant tombait sur
    /// l'entrée fraîchement insérée, `cached = true` (flottant nominé par la batterie de
    /// clôture 2026-11-25).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scenario_des_demandes_concurrentes_partagent_une_execution() {
        let (clock, _offset) = test_clock();
        let cache = MemoryWidgetCache::new(clock);
        let count = Arc::new(AtomicUsize::new(0));
        let never = Arc::new(AtomicUsize::new(0));
        let arrived = Arc::new(AtomicUsize::new(0));
        let (all_arrived_tx, all_arrived_rx) = oneshot::channel::<()>();
        // Le calcul du créateur attend la barrière : un oneshot est amorti, le signal émis
        // à la dixième arrivée parvient au calcul qu'il parte avant ou après.
        let barriered: ComputeFn = {
            let count = Arc::clone(&count);
            Box::new(move |_token: CancelToken| {
                count.fetch_add(1, Ordering::SeqCst);
                Box::pin(async move {
                    all_arrived_rx
                        .await
                        .expect("barrière : les dix demandeurs se sont engagés");
                    Ok(entry(42))
                }) as futures::future::BoxFuture<'static, Result<Entry, DashboardsError>>
            })
        };
        let k = key("ana", 1);
        let mut all_arrived_tx = Some(all_arrived_tx);
        // Premier appel : créateur de l'exécution, il porte le calcul à barrière.
        let mut futures = vec![cache.get_or_compute(k.clone(), 3600, false, barriered)];
        if arrived.fetch_add(1, Ordering::SeqCst) + 1 == 10
            && let Some(tx) = all_arrived_tx.take()
        {
            let _ = tx.send(());
        }
        // Les neuf suivants partagent l'exécution ; le `compute` qu'ils passent ne doit
        // jamais être appelé (compteur `never`).
        for _ in 1..10 {
            futures.push(cache.get_or_compute(k.clone(), 3600, false, compute(Arc::clone(&never), 99)));
            if arrived.fetch_add(1, Ordering::SeqCst) + 1 == 10
                && let Some(tx) = all_arrived_tx.take()
            {
                let _ = tx.send(());
            }
        }
        let results = join_all(futures).await;
        assert_eq!(
            count.load(Ordering::SeqCst),
            1,
            "compute est appelé une seule fois"
        );
        assert_eq!(
            never.load(Ordering::SeqCst),
            0,
            "les neuf autres demandeurs ont partagé l'exécution"
        );
        let expected = json!({ "v": 42 });
        for result in results {
            let fetched = result.expect("les dix demandeurs reçoivent le résultat");
            assert!(!fetched.cached, "une exécution partagée n'est pas du cache");
            assert_eq!(fetched.entry.output.config, expected);
        }
    }

    /// Scenario « refresh rejoint une execution en cours » : une execution est en cours pour une
    /// cle ; un second appel de meme cle arrive avec `refresh` vrai, puis l'execution s'acheve ;
    /// `compute` a ete appele une seule fois et les deux appels reçoivent le meme resultat.
    ///
    /// L'interclassement est verrou par le patron de barriere d'arrivees du test
    /// « des demandes concurrentes partagent une execution » (couture `cfg(test)` de la case 6) :
    /// l'appel createur porte un calcul qui demarre, signale son demarrage et attend a la
    /// barriere — l'execution est donc garantie en cours, sans attente reelle. L'appel
    /// `refresh` vrai s'inscrit sur l'execution en cours de facon synchrone a l'appel de
    /// `get_or_compute` (recherche dans la table des executions sous verrou), ne peut donc
    /// pas manquer son achevement. La couture `test_seam` n'est pas armee : aucune cle visee.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scenario_refresh_rejoint_une_execution_en_cours() {
        let (clock, _offset) = test_clock();
        let cache = MemoryWidgetCache::new(clock);
        let count = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new(Notify::new());
        let (started_tx, started_rx) = oneshot::channel::<()>();
        let slow = {
            let count = Arc::clone(&count);
            let gate = Arc::clone(&gate);
            Box::new(move |_token: CancelToken| {
                count.fetch_add(1, Ordering::SeqCst);
                let g = Arc::clone(&gate);
                Box::pin(async move {
                    let _ = started_tx.send(());
                    g.notified().await;
                    Ok(entry(1))
                }) as futures::future::BoxFuture<'static, Result<Entry, DashboardsError>>
            }) as ComputeFn
        };
        // Le `compute` passe par l'appel B ne doit jamais etre appele (compteur `never`).
        let never = Arc::new(AtomicUsize::new(0));
        let k = key("ana", 1);
        // Appel A, `refresh` faux : cree l'execution ; son inscription dans la table des
        // executions en cours est synchrone a l'appel de `get_or_compute`.
        let first = cache.get_or_compute(k.clone(), 3600, false, slow);
        // Premisse « une execution en cours pour une cle » : le calcul a demarre et retient
        // l'execution a la barriere ; rien ne peut s'achever avant la liberation.
        started_rx
            .await
            .expect("le calcul de l'appel A demarre et retient l'execution");
        // Appel B, `refresh` vrai sur la meme cle : il rejoint l'execution en cours de facon
        // synchrone a l'appel (le `compute` qu'il passe ne doit jamais etre appele).
        let second = cache.get_or_compute(k, 3600, true, compute(Arc::clone(&never), 99));
        // L'execution s'acheve : les deux demandeurs recoivent le resultat partage.
        gate.notify_one();
        let a = first.await.expect("l'appel A reussit");
        let b = second.await.expect("l'appel B reussit");
        assert_eq!(
            count.load(Ordering::SeqCst),
            1,
            "compute n'a ete appele qu'une seule fois"
        );
        assert_eq!(
            never.load(Ordering::SeqCst),
            0,
            "l'appel avec refresh vrai a rejoint l'execution en cours au lieu d'en declencher une"
        );
        assert_eq!(
            a.entry.output.config, b.entry.output.config,
            "les deux appels recoivent le meme resultat"
        );
        assert_eq!(a.entry.output.config, json!({ "v": 1 }));
        assert!(!a.cached && !b.cached, "un resultat partage n'est pas du cache");
    }

    /// Scenario « l'abandon de tous les demandeurs ne laisse pas d'entree » : l'unique
    /// demandeur abandonne, l'execution s'acheve avec succes, aucune entree n'est conservee
    /// et l'appel suivant recalcule.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scenario_labandon_de_tous_les_demandeurs_ne_laisse_pas_dentree() {
        let (clock, _offset) = test_clock();
        let cache = MemoryWidgetCache::new(clock);
        let gate = Arc::new(Notify::new());
        let release = Arc::clone(&gate);
        let (started_tx, started_rx) = oneshot::channel();
        let slow = Box::new(move |_token: CancelToken| {
            let g = Arc::clone(&gate);
            Box::pin(async move {
                let _ = started_tx.send(());
                g.notified().await;
                Ok(entry(1))
            }) as futures::future::BoxFuture<'static, Result<Entry, DashboardsError>>
        });
        let k = key("ana", 1);
        let abandoned = cache.get_or_compute(k.clone(), 3600, false, slow);
        // L'inscription est synchrone à l'appel : abandonner la future suffit à retirer le
        // seul demandeur. La porte ne s'ouvre qu'ensuite : le calcul, qui peut courir sur un
        // autre thread dès l'appel, ne doit pas s'achever tant qu'un demandeur attend.
        drop(abandoned);
        started_rx.await.expect("le calcul démarre");
        release.notify_one();
        // Achèvement de l'exécution abandonnée : sa tâche rend alors sa référence à l'état
        // partagé, seule détenue en dehors du cache.
        tokio::time::timeout(Duration::from_secs(5), async {
            while Arc::strong_count(&cache.inner) > 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("garde-fou : l'exécution abandonnée s'achève");
        // Son achèvement n'a dû laisser aucune entrée : la preuve est que l'appel suivant
        // rappelle compute (le délai n'est qu'un garde-fou contre un blocage, jamais atteint
        // quand le comportement est correct).
        let (again_tx, again_rx) = oneshot::channel();
        let again = Box::new(move |_token: CancelToken| {
            Box::pin(async move {
                let _ = again_tx.send(());
                Ok(entry(2))
            }) as futures::future::BoxFuture<'static, Result<Entry, DashboardsError>>
        });
        let second = cache.get_or_compute(k, 3600, false, again);
        tokio::time::timeout(Duration::from_secs(5), again_rx)
            .await
            .expect("garde-fou : le second appel recalcule (aucune attente quand le cache est correct)")
            .expect("le signal de recalcul est émis");
        let fetched = second.await.expect("le second appel réussit");
        assert!(!fetched.cached, "aucune entrée n'a été conservée");
        assert_eq!(fetched.entry.output.config, json!({ "v": 2 }));
    }

    /// Scenario « le jeton n'est annulé que par le dernier abandon » : deux demandeurs, le
    /// premier abandonne (jeton intact), le second annule.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scenario_le_jeton_nest_annule_que_par_le_dernier_abandon() {
        let (clock, _offset) = test_clock();
        let cache = MemoryWidgetCache::new(clock);
        let count = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new(Notify::new());
        let (token_tx, token_rx) = oneshot::channel::<CancelToken>();
        let slow = {
            let count = Arc::clone(&count);
            let gate = Arc::clone(&gate);
            Box::new(move |token: CancelToken| {
                count.fetch_add(1, Ordering::SeqCst);
                let g = Arc::clone(&gate);
                Box::pin(async move {
                    let _ = token_tx.send(token);
                    g.notified().await;
                    Ok(entry(1))
                }) as futures::future::BoxFuture<'static, Result<Entry, DashboardsError>>
            }) as ComputeFn
        };
        let never_count = Arc::new(AtomicUsize::new(0));
        let k = key("ana", 1);
        let fut1 = cache.get_or_compute(k.clone(), 3600, false, slow);
        let fut2 = cache.get_or_compute(k, 3600, false, compute(Arc::clone(&never_count), 9));
        let token = token_rx.await.expect("le calcul partageé démarre");
        assert_eq!(count.load(Ordering::SeqCst), 1, "une seule exécution partagée");
        assert!(!token.is_cancelled());
        drop(fut1);
        assert!(
            !token.is_cancelled(),
            "l'abandon du premier demandeur n'annule pas le jeton"
        );
        drop(fut2);
        assert!(token.is_cancelled(), "le dernier abandon annule le jeton");
        assert_eq!(
            never_count.load(Ordering::SeqCst),
            0,
            "fut2 a partagé l'exécution"
        );
        gate.notify_one();
    }

    /// Scenario « un calcul qui panique rend une erreur, sans entrée » : les deux appels
    /// rendent `Internal` (024) et `compute` est appelé les deux fois.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scenario_un_calcul_qui_panique_rond_une_erreur_sans_entree() {
        let (clock, _offset) = test_clock();
        let cache = MemoryWidgetCache::new(clock);
        let count = Arc::new(AtomicUsize::new(0));
        let panicking = || {
            let count = Arc::clone(&count);
            Box::new(move |_token: CancelToken| {
                count.fetch_add(1, Ordering::SeqCst);
                Box::pin(async move {
                    let message = String::from("compute volontairement panic — Scenario du cache");
                    assert!(message.is_empty(), "{message}");
                    Ok(entry(0))
                }) as futures::future::BoxFuture<'static, Result<Entry, DashboardsError>>
            })
        };
        let k = key("ana", 1);
        let first = cache.get_or_compute(k.clone(), 3600, false, panicking()).await;
        assert!(
            matches!(first, Err(DashboardsError::Internal)),
            "la panique rend Internal (024), jamais resume_unwind : {first:?}"
        );
        assert_eq!(DashboardsError::Internal.code(), "MRD-DASHBOARDS-024");
        assert_eq!(count.load(Ordering::SeqCst), 1);
        let second = cache.get_or_compute(k, 3600, false, panicking()).await;
        assert!(
            matches!(second, Err(DashboardsError::Internal)),
            "sans entrée conservée, le second appel recalcule et panique de nouveau : {second:?}"
        );
        assert_eq!(
            count.load(Ordering::SeqCst),
            2,
            "compute est appelé les deux fois"
        );
    }

    /// Scenario « un échec n'est pas conservé » : l'erreur de `compute` traverse telle quelle
    /// et l'appel répété rappelle `compute`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scenario_un_echec_nest_pas_conserve() {
        let (clock, _offset) = test_clock();
        let cache = MemoryWidgetCache::new(clock);
        let count = Arc::new(AtomicUsize::new(0));
        let failing = || {
            let count = Arc::clone(&count);
            Box::new(move |_token: CancelToken| {
                count.fetch_add(1, Ordering::SeqCst);
                Box::pin(async move { Err(DashboardsError::ScriptTimeout) })
                    as futures::future::BoxFuture<'static, Result<Entry, DashboardsError>>
            })
        };
        let k = key("ana", 1);
        let first = cache.get_or_compute(k.clone(), 3600, false, failing()).await;
        assert!(
            matches!(first, Err(DashboardsError::ScriptTimeout)),
            "l'erreur de compute traverse telle quelle : {first:?}"
        );
        assert_eq!(count.load(Ordering::SeqCst), 1);
        let second = cache.get_or_compute(k, 3600, false, failing()).await;
        assert!(
            matches!(second, Err(DashboardsError::ScriptTimeout)),
            "l'échec répété rend de nouveau l'erreur : {second:?}"
        );
        assert_eq!(count.load(Ordering::SeqCst), 2, "un échec n'est pas conservé");
    }

    /// Scenario « les entrées expirées ou périmées ne s'accumulent pas » : une entrée à
    /// `ttl_secs` 10, l'horloge avancée de 11 s, puis deux scripts successifs d'un même widget ;
    /// chaque insertion purge les entrées expirées et toute entrée de même (sujet, contexte,
    /// tableau, widget) à une autre empreinte. Sans attente réelle : horloge réglable.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scenario_les_entrees_expirees_ou_perimees_ne_s_accumulent_pas() {
        let (clock, offset) = test_clock();
        let cache = MemoryWidgetCache::new(clock);
        let count = Arc::new(AtomicUsize::new(0));
        // Entrées à `ttl_secs` 10 : une pour ana (le widget visé), une pour ben (prouve que la
        // purge des expirées est globale à l'insertion).
        cache
            .get_or_compute(key("ana", 1), 10, false, compute(Arc::clone(&count), 1))
            .await
            .expect("le calcul initial d'ana réussit");
        cache
            .get_or_compute(key("ben", 1), 10, false, compute(Arc::clone(&count), 1))
            .await
            .expect("le calcul initial de ben réussit");
        assert_eq!(count.load(Ordering::SeqCst), 2);
        // Horloge avancée de 11 s : les deux entrées sont expirées (expiration = computed_at
        // + le ttl de l'appel qui les a calculées).
        offset.store(11, Ordering::SeqCst);
        // Deux scripts successifs d'un même widget (même sujet, même contexte, même tableau,
        // même widget, empreintes 2 puis 3).
        let second = cache
            .get_or_compute(key("ana", 2), 10, false, compute(Arc::clone(&count), 2))
            .await
            .expect("le second script réussit");
        assert!(!second.cached, "expirée, l'entrée d'empreinte 1 n'est pas servie");
        let third = cache
            .get_or_compute(key("ana", 3), 10, false, compute(Arc::clone(&count), 3))
            .await
            .expect("le troisième script réussit");
        assert!(
            !third.cached,
            "l'entrée d'empreinte 2 a été périmée par l'empreinte 3"
        );
        assert_eq!(count.load(Ordering::SeqCst), 4, "les quatre calculs ont eu lieu");
        assert_eq!(
            cache.test_entries(),
            vec![key("ana", 3)],
            "le cache ne garde que les entrées non expirées, une seule par \
             (sujet, contexte, tableau, widget)"
        );
    }

    /// Scenario « un appel arrivé à l'achèvement ne recalcule pas » : une exécution s'achève
    /// pendant qu'un second appel de même clé, sans `refresh`, cherche à en créer une ; la
    /// couture `cfg(test)` l'arrête entre la première lecture et la création. `compute` n'est
    /// appelé qu'une fois. Sans attente réelle : interclassement piloté par la couture.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scenario_un_appel_arrive_a_l_achevement_ne_recalcule_pas() {
        use std::sync::mpsc::channel;
        let (clock, _offset) = test_clock();
        let cache = MemoryWidgetCache::new(clock);
        let count = Arc::new(AtomicUsize::new(0));
        // Clé dédiée : l'armement de la couture est clé par clé, les autres tests du binaire ne
        // sont jamais interceptés.
        let k = CacheKey {
            subject: "zoe".to_string(),
            context: "ctx".to_string(),
            dashboard: 99,
            widget: "ws".to_string(),
            script_hash: 77,
        };
        // Appel A : exécution lente qui attend que le test ouvre la barrière.
        let (gate_tx, gate_rx) = oneshot::channel::<()>();
        let slow = {
            let count = Arc::clone(&count);
            Box::new(move |_token: CancelToken| {
                count.fetch_add(1, Ordering::SeqCst);
                Box::pin(async move {
                    gate_rx.await.expect("la barrière du calcul A est ouverte");
                    Ok(entry(1))
                }) as futures::future::BoxFuture<'static, Result<Entry, DashboardsError>>
            }) as ComputeFn
        };
        let first = cache.get_or_compute(k.clone(), 3600, false, slow);
        // Appel B : la couture armée l'arrête après sa première lecture (ratée), avant toute
        // création d'exécution.
        let reached = Arc::new(Notify::new());
        let (release_tx, release_rx) = channel::<()>();
        super::test_seam::arm(k.clone(), Arc::clone(&reached), release_rx);
        let cache_b = cache.clone();
        let count_b = Arc::clone(&count);
        let k_b = k.clone();
        let handle_b = tokio::spawn(async move {
            cache_b
                .get_or_compute(k_b, 3600, false, compute(count_b, 2))
                .await
        });
        reached.notified().await;
        // L'exécution de A s'achève (entrée insérée, exécution retirée de la table) pendant que
        // B est à la couture ; B est libéré ensuite.
        gate_tx.send(()).expect("la barrière de A est ouverte");
        let a = first.await.expect("l'appel A réussit");
        assert!(!a.cached, "A calcule, aucune entrée ne précédait");
        release_tx.send(()).expect("B est libéré de la couture");
        let b = handle_b
            .await
            .expect("la tâche de B s'est achevée")
            .expect("l'appel B réussit");
        assert_eq!(
            count.load(Ordering::SeqCst),
            1,
            "compute n'est appelé qu'une fois : B trouve l'entrée insérée à l'achèvement de A"
        );
        assert!(b.cached, "B est servi depuis le cache, pas par un second calcul");
        assert_eq!(b.entry.output.config, json!({ "v": 1 }));
    }
}
