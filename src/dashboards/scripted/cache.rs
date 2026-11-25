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

/// État partagé de [`MemoryWidgetCache`] (le `Clone` du type partage cet `Arc`).
struct Inner {
    clock: Clock,
    entries: Mutex<HashMap<CacheKey, Entry>>,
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
/// conservée — jamais après annulation, jamais sur un échec —, et le résultat est diffusé.
async fn run_compute(
    inner: Arc<Inner>,
    key: CacheKey,
    inflight: Arc<InFlight>,
    token: CancelToken,
    compute: ComputeFn,
) {
    let outcome: Outcome = match tokio::spawn(compute(token)).await {
        Ok(result) => result.map(|mut computed| {
            computed.computed_at = (inner.clock)();
            computed
        }),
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
    let ours = {
        let mut inflights = lock_shared(&inner.inflights);
        let ours = inflights
            .get(&key)
            .is_some_and(|current| Arc::ptr_eq(current, &inflight));
        if ours {
            inflights.remove(&key);
        }
        ours
    };
    if ours
        && !inflight.token.is_cancelled()
        && let Ok(computed) = &outcome
    {
        lock_shared(&inner.entries).insert(key.clone(), computed.clone());
    }
    let _ = inflight.tx.send(Some(outcome));
}

/// Cache en mémoire du processus, mono-réplique. `Clone` partage le même état.
#[derive(Clone)]
pub struct MemoryWidgetCache {
    inner: Arc<Inner>,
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
        // Service du cache : une entrée plus jeune que `ttl_secs`, jamais avec `refresh`
        // vrai ni avec `ttl_secs` 0 (le cache est désactivé à l'appel).
        let now = (self.inner.clock)();
        if ttl_secs != 0 && !refresh {
            let entries = lock_shared(&self.inner.entries);
            if let Some(entry) = entries
                .get(&key)
                .filter(|entry| entry_is_fresh(entry, now, ttl_secs))
            {
                let fetched = Fetched {
                    entry: entry.clone(),
                    cached: true,
                };
                return Box::pin(std::future::ready(Ok(fetched)));
            }
        }
        // Partage ou déclenchement de l'exécution : deux appels concurrents ne créent
        // jamais deux exécutions pour la même clé (la reprise est rejouée sous le second
        // verrou si un créateur a gagné la course entre les deux).
        let inflights = lock_shared(&self.inner.inflights);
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
        drop(inflights);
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
        let mut inflights = lock_shared(&self.inner.inflights);
        if let Some(existing) = inflights.get(&key) {
            // Course gagnée entre le drop du verrou et la reprise : on rejoint l'exécution
            // créée entre-temps, `compute` n'est pas appelé.
            existing.waiters.fetch_add(1, Ordering::AcqRel);
            let rx = existing.tx.subscribe();
            let guard = InFlightGuard {
                inner: Arc::clone(&self.inner),
                key,
                inflight: Arc::clone(existing),
            };
            return wait_for_outcome(rx, guard);
        }
        inflights.insert(key.clone(), Arc::clone(&inflight));
        drop(inflights);
        handle.spawn(run_compute(
            Arc::clone(&self.inner),
            key.clone(),
            Arc::clone(&inflight),
            token,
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

    /// Scenario « l'abandon de tous les demandeurs ne laisse pas d'entree » : l'unique
    /// demandeur abandonne, l'execution s'acheve avec succes, aucune entree n'est conservee
    /// et l'appel suivant recalcule.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scenario_labandon_de_tous_les_demandeurs_ne_laisse_pas_dentree() {
        let (clock, _offset) = test_clock();
        let cache = MemoryWidgetCache::new(clock);
        let gate = Arc::new(Notify::new());
        gate.notify_one();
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
        // seul demandeur, avant même que le calcul ne démarre.
        drop(abandoned);
        started_rx.await.expect("le calcul démarre");
        // Son achèvement ne doit laisser aucune entrée : le preuve est que l'appel suivant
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
}
