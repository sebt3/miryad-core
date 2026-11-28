//! Service du module flux et ses bornes (`./config.sdd`, DSD `miryad-core/feeds` `FR-5`,
//! `FR-10`, `DEC-11`) : la valeur que l'hôte construit **une fois** et passe à toutes les
//! surfaces du module. Aucune cellule globale, aucune requête à la construction.

use std::ffi::OsString;
use std::fmt;
use std::sync::Arc;

use sea_orm::DatabaseConnection;

use super::error::FeedsError;
use super::fetch::{Fetcher, Resolver, SystemResolver};
use super::policy::FeedsNetPolicy;

/// Bornes d'interrogation des flux (`./config.sdd`, `Exposes`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FeedsLimits {
    /// Période du tick de poll, en secondes.
    pub fetch_interval_secs: u64,
    /// Plafond du recul entre deux tentatives sur un flux en échec, en secondes.
    pub max_backoff_secs: u64,
    /// Abonnements examinés par cycle de poll.
    pub poll_batch: u64,
    /// Durée du bail d'un poll, en secondes.
    pub lease_secs: u64,
    /// Entrées produites au plus par récupération.
    pub max_entries_per_fetch: usize,
    /// Plafond d'abonnements par utilisateur.
    pub max_subscriptions_per_user: u64,
}

impl Default for FeedsLimits {
    /// Les bornes du DSD (`FR-5`) : 900 secondes d'intervalle, 86 400 secondes de recul,
    /// 50 abonnements par cycle, bail de 600 secondes, 500 entrées par récupération,
    /// 200 abonnements par utilisateur.
    fn default() -> Self {
        Self {
            fetch_interval_secs: 900,
            max_backoff_secs: 86_400,
            poll_batch: 50,
            lease_secs: 600,
            max_entries_per_fetch: 500,
            max_subscriptions_per_user: 200,
        }
    }
}

/// Le service du module flux (`./config.sdd`) : la base, le récupérateur gardé et les bornes.
/// Construit une fois par l'hôte, `Clone` ; passe à toutes les surfaces.
#[derive(Clone)]
// allow(dead_code) — champs lus par les appelants à venir : ./subscriptions.sdd (case F11)
// lit `db`, ./ingest.sdd (case F10) lit `fetcher` ; `./config.sdd`, References.
#[allow(dead_code)]
pub struct FeedsService {
    db: DatabaseConnection,
    fetcher: Fetcher,
    limits: FeedsLimits,
}

impl FeedsService {
    /// Construit le service (`./config.sdd`, `Exposes`) : environnement du processus,
    /// `SystemResolver`.
    ///
    /// # Errors
    ///
    /// [`FeedsError::InvalidConfig`] (`MRD-FEEDS-004`) si l'environnement ou une borne est
    /// invalide.
    pub fn new(
        db: DatabaseConnection,
        policy: FeedsNetPolicy,
        limits: FeedsLimits,
    ) -> Result<Self, FeedsError> {
        Self::with_lookup(
            db,
            policy,
            limits,
            // Fermeture plutôt que l'item `std::env::var_os` seul : un item de fonction ne
            // satisfait pas `for<'a> Fn(&'a str)` sous la forme désugarée du paramètre
            // générique ; le seul accès à l'environnement reste `std::env::var_os`.
            |name: &str| std::env::var_os(name),
            Arc::new(SystemResolver),
        )
    }

    /// Couture de test (`./config.sdd`, `Exposes`) : `new` l'appelle avec `std::env::var_os`
    /// et `SystemResolver` ; les tests posent `lookup` et `resolver` factices.
    ///
    /// Applique **toujours** l'environnement à la politique reçue (`FR-10` : un hôte ne peut
    /// pas l'omettre), puis valide les bornes du `Must` contre le `timeout_secs` effectif de
    /// la politique ainsi amendée. Ne lance aucune requête et ne pose aucun état global.
    pub(crate) fn with_lookup(
        db: DatabaseConnection,
        policy: FeedsNetPolicy,
        limits: FeedsLimits,
        lookup: impl Fn(&str) -> Option<OsString>,
        resolver: Arc<dyn Resolver>,
    ) -> Result<Self, FeedsError> {
        let policy = policy.with_env(lookup)?;
        valider_bornes(&limits, policy.timeout_secs)?;
        Ok(Self {
            db,
            fetcher: Fetcher::new(policy, resolver),
            limits,
        })
    }

    /// La base du service.
    // allow(dead_code) — appelants à venir : ./subscriptions.sdd et ./ingest.sdd (cases
    // F10/F11) et le poll (case F14) lisent ces accesseurs ; `./config.sdd`, References.
    #[allow(dead_code)]
    pub(crate) fn db(&self) -> &DatabaseConnection {
        &self.db
    }

    /// Le récupérateur gardé du service.
    #[allow(dead_code)]
    pub(crate) fn fetcher(&self) -> &Fetcher {
        &self.fetcher
    }

    /// Les bornes du service.
    #[allow(dead_code)]
    pub(crate) fn limits(&self) -> FeedsLimits {
        self.limits
    }
}

#[allow(clippy::missing_fields_in_debug)] // ./config.sdd Exposes : Debug manuel de FeedsService — bornes seulement, jamais la base ni la politique (ses cidrs).
impl fmt::Debug for FeedsService {
    /// Les bornes seulement (`./config.sdd`, `Exposes`) : ni la base, ni la politique — son
    /// `Debug` peut porter des cidrs et des hôtes.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FeedsService")
            .field("limits", &self.limits)
            .finish()
    }
}

/// Valide les bornes (`./config.sdd`, `Must`) contre le `timeout_secs` **effectif** de la
/// politique, environnement déjà appliqué. Chaque refus nomme le champ fautif, jamais sa
/// valeur.
fn valider_bornes(limits: &FeedsLimits, timeout_secs: u64) -> Result<(), FeedsError> {
    if !(60..=2_592_000).contains(&limits.fetch_interval_secs) {
        return Err(FeedsError::InvalidConfig("fetch_interval_secs"));
    }
    if limits.max_backoff_secs < limits.fetch_interval_secs {
        return Err(FeedsError::InvalidConfig("max_backoff_secs"));
    }
    if !(1..=1_000).contains(&limits.poll_batch) {
        return Err(FeedsError::InvalidConfig("poll_batch"));
    }
    if !(1..=10_000).contains(&limits.max_entries_per_fetch) {
        return Err(FeedsError::InvalidConfig("max_entries_per_fetch"));
    }
    if !(1..=10_000).contains(&limits.max_subscriptions_per_user) {
        return Err(FeedsError::InvalidConfig("max_subscriptions_per_user"));
    }
    // Le bail doit couvrir strictement le délai de récupération effectif : un bail égal
    // laisserait une récupération en cours expirer avec son bail (`./config.sdd`, `Must`).
    if limits.lease_secs <= timeout_secs {
        return Err(FeedsError::InvalidConfig("lease_secs"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::ffi::OsString;
    use std::sync::Arc;

    use super::{FeedsLimits, FeedsService};
    use crate::feeds::error::FeedsError;
    use crate::feeds::fetch::Resolver;
    use crate::feeds::fetch::SystemResolver;
    use crate::feeds::policy::FeedsNetPolicy;

    /// Base factice : le `MockDatabase` de `sea-orm`, backend SQLite, à **zéro attente**.
    /// Aucune connexion n'est ouverte et aucune requête n'est possible : la moindre
    /// interpellation en construction rendrait une `DbErr` que les assertions `Ok` des tests
    /// reflètent. « Aucune requête à la construction » (`Must not`) est prouvée ici par
    /// l'absence d'attente consommable plus la lecture du corps de `with_lookup`, qui ne
    /// dresse que les champs.
    fn base_factice() -> sea_orm::DatabaseConnection {
        sea_orm::MockDatabase::new(sea_orm::DbBackend::Sqlite).into_connection()
    }

    /// Un environnement qui ne pose que `MIRYAD_FEEDS_TIMEOUT_SECS` à `value`.
    fn environ_timeout(value: &'static str) -> impl Fn(&str) -> Option<OsString> {
        move |name: &str| {
            if name == "MIRYAD_FEEDS_TIMEOUT_SECS" {
                Some(OsString::from(value))
            } else {
                None
            }
        }
    }

    /// Un environnement qui ne pose rien.
    fn environ_vide(name: &str) -> Option<OsString> {
        let _ = name;
        None
    }

    /// Le résolveur des tests : `SystemResolver`, jamais appelé — `fetch` n'est invoqué par
    /// aucun scénario de cette spec.
    fn resolveur() -> Arc<dyn Resolver> {
        Arc::new(SystemResolver)
    }

    /// Scenario « les défauts sont valides » : base, politique et bornes par défaut,
    /// environnement vide — la construction réussit et rend exactement les bornes par défaut
    /// (900 / 86 400 / 50 / 600 / 500 / 200). La base à zéro attente n'a rien vu passer.
    #[test]
    fn scenario_les_defauts_sont_valides() {
        let service = FeedsService::with_lookup(
            base_factice(),
            FeedsNetPolicy::default(),
            FeedsLimits::default(),
            environ_vide,
            resolveur(),
        )
        .expect("les défauts sont cohérents : la construction doit réussir");
        let limits = service.limits();
        assert_eq!(
            limits,
            FeedsLimits::default(),
            "les bornes rendues sont les défauts"
        );
        assert_eq!(limits.fetch_interval_secs, 900);
        assert_eq!(limits.max_backoff_secs, 86_400);
        assert_eq!(limits.poll_batch, 50);
        assert_eq!(limits.lease_secs, 600);
        assert_eq!(limits.max_entries_per_fetch, 500);
        assert_eq!(limits.max_subscriptions_per_user, 200);
        assert_eq!(service.clone().limits(), limits, "`Clone` préserve les bornes");
        // `Debug` manuel : les bornes seules — ni la base, ni la politique (ses cidrs).
        let rendered = format!("{service:?}");
        assert!(rendered.contains("FeedsService"), "{rendered}");
        assert!(rendered.contains("fetch_interval_secs: 900"), "{rendered}");
        assert!(
            !rendered.contains("max_bytes") && !rendered.contains("allowed"),
            "la politique ne transparaît pas dans le Debug : {rendered}"
        );
        // Rien n'a été demandé à la base : le mock à zéro attente n'a rien exécuté (sa
        // trace d'exécution est vide par construction — aucune attente n'a pu être levée).
        let _ = service.db();
        let _ = service.fetcher();
    }

    /// Scenario « l'environnement s'applique toujours » : `MIRYAD_FEEDS_TIMEOUT_SECS` posée à
    /// `abc` puis à `700` — deux `InvalidConfig` nommant la variable (`abc` illisible, `700`
    /// hors de la plage `1..=300` de la politique) ; puis posée à `300` avec un bail de 300 —
    /// `InvalidConfig` nommant `lease_secs`, preuve que le délai **effectif** après
    /// environnement (300, non le défaut 10) gouverne la comparaison stricte. Jamais la valeur
    /// ne transparaît.
    #[test]
    fn scenario_lenvironnement_s_applique_toujours() {
        for value in ["abc", "700"] {
            let err = FeedsService::with_lookup(
                base_factice(),
                FeedsNetPolicy::default(),
                FeedsLimits::default(),
                environ_timeout(value),
                resolveur(),
            )
            .expect_err("l'environnement doit toujours être appliqué : il rend la faute");
            assert_eq!(
                err,
                FeedsError::InvalidConfig("MIRYAD_FEEDS_TIMEOUT_SECS"),
                "`{value}` doit rendre l'erreur nommant la variable"
            );
            assert_eq!(err.code(), "MRD-FEEDS-004");
            assert!(
                !err.message().contains(value),
                "la valeur fautive ne transparaît jamais : {}",
                err.message()
            );
        }
        let limits = FeedsLimits {
            lease_secs: 300,
            ..FeedsLimits::default()
        };
        let err = FeedsService::with_lookup(
            base_factice(),
            FeedsNetPolicy::default(),
            limits,
            environ_timeout("300"),
            resolveur(),
        )
        .expect_err("un bail égal au délai effectif est refusé (strictement supérieur exigé)");
        assert_eq!(err, FeedsError::InvalidConfig("lease_secs"), "{err}");
        assert_eq!(err.code(), "MRD-FEEDS-004");
    }

    /// Scenario « une borne hors limites est refusée » : tour à tour un intervalle de 59, un
    /// recul inférieur à l'intervalle, un lot de 0, un maximum d'entrées de 0 et un plafond
    /// d'abonnements de 0 — chacun `InvalidConfig` nommant son champ.
    #[test]
    fn scenario_une_borne_hors_limites_est_refusee() {
        let defaut = FeedsLimits::default();
        let cas: [(FeedsLimits, &str); 5] = [
            (
                FeedsLimits {
                    fetch_interval_secs: 59,
                    ..defaut
                },
                "fetch_interval_secs",
            ),
            (
                FeedsLimits {
                    max_backoff_secs: 30,
                    ..defaut
                },
                "max_backoff_secs",
            ),
            (
                FeedsLimits {
                    poll_batch: 0,
                    ..defaut
                },
                "poll_batch",
            ),
            (
                FeedsLimits {
                    max_entries_per_fetch: 0,
                    ..defaut
                },
                "max_entries_per_fetch",
            ),
            (
                FeedsLimits {
                    max_subscriptions_per_user: 0,
                    ..defaut
                },
                "max_subscriptions_per_user",
            ),
        ];
        for (limits, champ) in cas {
            let err = FeedsService::with_lookup(
                base_factice(),
                FeedsNetPolicy::default(),
                limits,
                environ_vide,
                resolveur(),
            )
            .expect_err("une borne hors limites doit refuser la construction");
            assert_eq!(err, FeedsError::InvalidConfig(champ), "{err}");
            assert_eq!(err.code(), "MRD-FEEDS-004");
        }
    }
}
