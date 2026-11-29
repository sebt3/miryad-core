//! Configuration du journal d'événements par cellule de processus (`./config.sdd`).
//!
//! L'hôte configure le journal **une fois** au démarrage (DSD `miryad-core/events`, `FR-1`,
//! `FR-3`, `FR-4`, `FR-5`) : les types d'événement que les émetteurs déclarent
//! ([`EventKinds`]), les consommateurs à qui le dispatcher remet
//! ([`EventConsumer`](super::dispatch::EventConsumer)) et les bornes ([`EventLimits`]), posés
//! dans une cellule `OnceLock` de processus, comme `workflow::configure_policy` et
//! `dashboards::configure`. L'émission (`./emit.sdd`) et le dispatch (`./dispatch.sdd`) sont
//! des fonctions de bibliothèque sans état qui lisent cette cellule par [`current`].

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::sync::OnceLock;

use super::audience::Audience;
use super::dispatch::EventConsumer;
use super::error::EventsError;
use super::model::validate_kind_name;

/// Longueur maximale d'une description de type d'événement, en octets (`./config.sdd`).
const MAX_DESCRIPTION_BYTES: usize = 200;

/// Longueur maximale d'un nom de consommateur, en octets (`./config.sdd`).
const MAX_CONSUMER_NAME_BYTES: usize = 64;

/// Bornes du journal (DSD `miryad-core/events`, `FR-4`, `FR-5`, `DEC-3`, `OI-2`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EventLimits {
    /// Taille maximale d'une charge utile, en octets.
    pub max_payload_bytes: usize,
    /// Nombre maximal d'événements remis à un consommateur par cycle.
    pub batch_size: i64,
    /// Âge au-delà duquel un événement remis à tous est purgé, en secondes.
    pub retention_secs: i64,
    /// Période du tick de dispatch, en secondes.
    pub tick_secs: u64,
    /// Nombre d'essais de remise avant échec définitif (DSD `DEC-3`).
    pub max_attempts: i32,
    /// Base (en secondes) de la remise différée entre deux essais (DSD `DEC-3`).
    pub retry_base_secs: i64,
    /// Plafond (en secondes) de la remise différée entre deux essais (DSD `DEC-3`).
    pub retry_max_secs: i64,
}

impl Default for EventLimits {
    /// Les bornes du DSD (`FR-4`, `FR-5`, `DEC-3`) : 16 384 octets, 50 événements par cycle,
    /// rétention de 7 jours (**ASSUMPTION** : DSD `OI-2` à confirmer), tick de 5 secondes,
    /// 48 essais, remise différée de 5 secondes plafonnée à 3 600 secondes.
    fn default() -> Self {
        Self {
            max_payload_bytes: 16_384,
            batch_size: 50,
            retention_secs: 604_800,
            tick_secs: 5,
            max_attempts: 48,
            retry_base_secs: 5,
            retry_max_secs: 3_600,
        }
    }
}

/// Une entrée du registre des types : sa description et sa règle d'audience éventuelle
/// (`./config.sdd`, amendement 2026-11-26).
#[derive(Clone)]
struct EntreeType {
    /// Description bornée à 200 octets.
    #[cfg_attr(not(feature = "notifications"), allow(dead_code))] // ./config.sdd amendement 2026-11-27
    // (`notifications#FR-8`) : sous `notifications`, `EventKinds::notifiable` la lit — le « lecteur
    // à venir » de la case 13 est livré par la case N9. Hors cette feature, le module n'a que
    // `events` et nul lecteur : le champ reste consigné, vivant seulement sous `notifications`.
    description: String,
    /// Règle d'audience déclarée avec le type (`./audience.sdd`) ; `None` pour un type sans
    /// règle.
    audience: Option<Arc<dyn Audience>>,
}

/// Le registre des types d'événement déclarés par l'hôte : noms valides (`./model.sdd`),
/// une fois chacun, descriptions bornées, règle d'audience éventuelle par type.
#[derive(Clone, Default)]
pub struct EventKinds {
    /// Entrée par nom de type ; `BTreeMap` : l'ordre de `names()` est alphabétique.
    entries: BTreeMap<String, EntreeType>,
}

impl EventKinds {
    /// Déclare le type `name` avec sa `description`, **sans** règle d'audience : son audience
    /// est vide (`./audience.sdd`).
    ///
    /// # Errors
    ///
    /// [`EventsError::InvalidRegistration`] (`MRD-EVENTS-007`) si `name` viole la grammaire de
    /// `validate_kind_name` (`./model.sdd`), si `name` est déjà enregistré, ou si
    /// `description` dépasse 200 octets.
    pub fn register(&mut self, name: &str, description: &str) -> Result<(), EventsError> {
        self.insérer(name, description, None)
    }

    /// Déclare le type `name` avec sa `description` et sa règle d'audience (`./audience.sdd`,
    /// DSD `FR-6`) : mêmes refus que [`register`](Self::register).
    ///
    /// # Errors
    ///
    /// [`EventsError::InvalidRegistration`] (`MRD-EVENTS-007`) si `name` viole la grammaire de
    /// `validate_kind_name` (`./model.sdd`), si `name` est déjà enregistré, ou si
    /// `description` dépasse 200 octets.
    pub fn register_with_audience(
        &mut self,
        name: &str,
        description: &str,
        audience: Arc<dyn Audience>,
    ) -> Result<(), EventsError> {
        self.insérer(name, description, Some(audience))
    }

    /// Vérifie les mêmes bornes que `register` puis insère l'entrée.
    fn insérer(
        &mut self,
        name: &str,
        description: &str,
        audience: Option<Arc<dyn Audience>>,
    ) -> Result<(), EventsError> {
        validate_kind_name(name).map_err(|_| EventsError::InvalidRegistration)?;
        if description.len() > MAX_DESCRIPTION_BYTES {
            return Err(EventsError::InvalidRegistration);
        }
        if self.entries.contains_key(name) {
            return Err(EventsError::InvalidRegistration);
        }
        self.entries.insert(
            name.to_string(),
            EntreeType {
                description: description.to_string(),
                audience,
            },
        );
        Ok(())
    }

    /// La règle d'audience déclarée pour le type `name`, `None` si le type n'en a pas ou n'est
    /// pas déclaré (`./config.sdd`, amendement 2026-11-26).
    pub(crate) fn audience(&self, name: &str) -> Option<&Arc<dyn Audience>> {
        self.entries.get(name).and_then(|entree| entree.audience.as_ref())
    }

    /// Le type `name` est-il déclaré ?
    #[must_use]
    pub fn contains(&self, name: &str) -> bool {
        self.entries.contains_key(name)
    }

    /// Les types **notifiables** : (nom, description) des seuls types déclarés avec une règle
    /// d'audience, par nom croissant (`./config.sdd`, amendement 2026-11-27 — catalogue de
    /// `../notifications/preferences.rs`).
    #[cfg(feature = "notifications")]
    pub(crate) fn notifiable(&self) -> Vec<(&str, &str)> {
        self.entries
            .iter()
            .filter(|(_, entree)| entree.audience.is_some())
            .map(|(name, entree)| (name.as_str(), entree.description.as_str()))
            .collect()
    }

    /// Les noms déclarés, triés par ordre alphabétique, sans doublon.
    #[must_use]
    pub fn names(&self) -> Vec<&str> {
        self.entries.keys().map(String::as_str).collect()
    }
}

#[allow(clippy::missing_fields_in_debug)] // ./config.sdd Exposes amendé 2026-11-26 : Debug manuel d'EventKinds — noms seulement, jamais les descriptions ni les règles.
impl fmt::Debug for EventKinds {
    /// Noms des types déclarés seulement : ni les descriptions, ni les règles d'audience.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EventKinds")
            .field("names", &self.names())
            .finish()
    }
}

/// La configuration posée une fois par processus : registre des types, consommateurs, bornes.
#[derive(Clone)]
pub struct EventsConfig {
    kinds: EventKinds,
    consumers: Vec<Arc<dyn EventConsumer>>,
    limits: EventLimits,
    /// Connexion retenue par [`EventsConfig::with_run_events`] pour l'émetteur
    /// `workflow.run.finished` (`./run_finished.sdd`, amendement 2026-11-26) ; `None` tant que
    /// `with_run_events` n'a rien déclaré.
    run_db: Option<sea_orm::DatabaseConnection>,
}

impl EventsConfig {
    /// Construit la configuration du registre de types donné, sans consommateur, aux bornes
    /// par défaut. Un registre vide est légal : aucune émission ne passera.
    #[must_use]
    pub fn new(kinds: EventKinds) -> Self {
        Self {
            kinds,
            consumers: Vec::new(),
            limits: EventLimits::default(),
            run_db: None,
        }
    }

    /// Ajoute un consommateur à cette configuration.
    ///
    /// # Errors
    ///
    /// [`EventsError::InvalidRegistration`] (`MRD-EVENTS-007`) si `consumer.name()` sort de la
    /// grammaire `[a-z0-9-]` sur 1 à 64 octets, ou porte le nom d'un consommateur déjà ajouté.
    pub fn with_consumer(self, consumer: Arc<dyn EventConsumer>) -> Result<Self, EventsError> {
        let name = consumer.name();
        if !est_nom_de_consommateur(name) || self.consumers.iter().any(|c| c.name() == name) {
            return Err(EventsError::InvalidRegistration);
        }
        let mut updated = self;
        updated.consumers.push(consumer);
        Ok(updated)
    }

    /// Remplace les bornes de cette configuration. Ne valide rien : la validation est pour
    /// [`configure`].
    #[must_use]
    pub fn with_limits(self, limits: EventLimits) -> Self {
        Self { limits, ..self }
    }

    /// Déclare [`RUN_FINISHED_KIND`](super::run_finished::RUN_FINISHED_KIND) avec sa règle
    /// d'audience [`RunAudience`](super::run_finished::RunAudience) et retient la connexion
    /// `db` pour l'émetteur de fin de run (`./config.sdd`, amendement 2026-11-26, DSD
    /// `events#FR-6`, `FR-8`).
    ///
    /// # Errors
    ///
    /// [`EventsError::InvalidRegistration`] (`MRD-EVENTS-007`) si le type est déjà déclaré —
    /// la connexion n'est alors pas retenue.
    pub fn with_run_events(self, db: sea_orm::DatabaseConnection) -> Result<Self, EventsError> {
        let mut updated = self;
        updated.kinds.register_with_audience(
            super::run_finished::RUN_FINISHED_KIND,
            "Un run de workflow de premier niveau s'est terminé.",
            Arc::new(super::run_finished::RunAudience),
        )?;
        updated.run_db = Some(db);
        Ok(updated)
    }

    /// Le registre des types déclarés.
    pub(crate) fn kinds(&self) -> &EventKinds {
        &self.kinds
    }

    /// Les consommateurs enregistrés.
    pub(crate) fn consumers(&self) -> &[Arc<dyn EventConsumer>] {
        &self.consumers
    }

    /// Les bornes effectives du journal.
    pub(crate) fn limits(&self) -> EventLimits {
        self.limits
    }

    /// La connexion retenue par [`with_run_events`](Self::with_run_events) ; `None` sans
    /// événements de run déclarés (`./config.sdd`, amendement 2026-11-26).
    pub(crate) fn run_db(&self) -> Option<&sea_orm::DatabaseConnection> {
        self.run_db.as_ref()
    }
}

/// Le nom d'un consommateur est-il `[a-z0-9-]` sur 1 à 64 octets (`./config.sdd`) ?
fn est_nom_de_consommateur(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_CONSUMER_NAME_BYTES
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

#[allow(clippy::missing_fields_in_debug)] // ./config.sdd Exposes : Debug manuel — noms de types et bornes, jamais les consommateurs.
impl fmt::Debug for EventsConfig {
    /// Noms de types et bornes seulement : ni le contenu du registre, ni les consommateurs.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EventsConfig")
            .field("kinds", &"EventKinds")
            .field("consumers", &"dyn EventConsumer")
            .field("limits", &self.limits)
            .finish()
    }
}

/// Cellule de configuration du processus — posée uniquement par [`configure`], lue par
/// `./emit.sdd` et `./dispatch.sdd`. Jamais posée, [`current`] est une erreur typée : aucun
/// défaut implicite ne remplace `configure`.
static CONFIG: OnceLock<EventsConfig> = OnceLock::new();

/// Fixe la configuration du journal — à appeler au plus une fois par processus.
///
/// # Errors
///
/// [`EventsError::InvalidRegistration`] (`MRD-EVENTS-007`) si les bornes sont invalides
/// (`batch_size <= 0`, `retention_secs <= 0`, `tick_secs == 0`, `max_payload_bytes == 0`,
/// `max_attempts <= 0`, `retry_base_secs <= 0` ou `retry_max_secs < retry_base_secs`) —
/// la cellule n'est alors pas posée ; [`EventsError::AlreadyConfigured`] (`MRD-EVENTS-006`) si
/// une configuration a déjà été posée : un second appel ne change rien, la première
/// configuration reste effective.
pub fn configure(config: EventsConfig) -> Result<(), EventsError> {
    let limits = config.limits;
    if limits.max_payload_bytes == 0
        || limits.batch_size <= 0
        || limits.retention_secs <= 0
        || limits.tick_secs == 0
        || limits.max_attempts <= 0
        || limits.retry_base_secs <= 0
        || limits.retry_max_secs < limits.retry_base_secs
    {
        return Err(EventsError::InvalidRegistration);
    }
    CONFIG.set(config).map_err(|_| EventsError::AlreadyConfigured)
}

/// La configuration posée ; [`EventsError::NotConfigured`] (`MRD-EVENTS-005`) avant
/// `configure`, jamais un défaut implicite. Sans allocation ni verrou autre que `OnceLock`.
pub(crate) fn current() -> Result<&'static EventsConfig, EventsError> {
    CONFIG.get().ok_or(EventsError::NotConfigured)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use async_trait::async_trait;

    use super::EventKinds;
    use super::EventLimits;
    use super::EventsConfig;
    use super::configure;
    use super::current;
    use crate::events::dispatch::EventConsumer;
    use crate::events::entity::Model;
    use crate::events::error::EventsError;

    /// Consommateur factice portant un nom statique donné : seul `name()` compte ici ;
    /// `handle` n'est appelé par aucun scénario de cette spec.
    struct ConsommateurNomme {
        nom: &'static str,
    }

    #[async_trait]
    impl EventConsumer for ConsommateurNomme {
        fn name(&self) -> &'static str {
            self.nom
        }

        async fn handle(
            &self,
            _db: &sea_orm::DatabaseConnection,
            _event: &Model,
        ) -> Result<crate::events::dispatch::Delivery, String> {
            Ok(crate::events::dispatch::Delivery::Done)
        }
    }

    /// Scenario « un type s'enregistre une fois et se valide » : sur un `EventKinds` vide,
    /// `register("feeds.entry.created", "…")` réussit, le second appel du même nom rend
    /// `InvalidRegistration` (`007`), `register("Feeds", "")` (nom hors grammaire) rend
    /// `InvalidRegistration` aussi, et `contains("feeds.entry.created")` est vrai.
    #[test]
    fn scenario_un_type_s_enregistre_une_fois_et_se_valide() {
        let mut kinds = EventKinds::default();
        assert!(
            !kinds.contains("feeds.entry.created"),
            "le registre par défaut est vide"
        );
        kinds
            .register("feeds.entry.created", "…")
            .expect("le premier enregistrement d'un nom valide réussit");
        let err = kinds
            .register("feeds.entry.created", "doublon")
            .expect_err("un nom déjà pris ne peut pas être enregistré deux fois");
        assert_eq!(err, EventsError::InvalidRegistration, "{err}");
        assert_eq!(err.code(), "MRD-EVENTS-007");
        let err = kinds
            .register("Feeds", "")
            .expect_err("« Feeds » n'est pas dans la grammaire de ./model.sdd");
        assert_eq!(err, EventsError::InvalidRegistration, "{err}");
        assert_eq!(err.code(), "MRD-EVENTS-007");
        assert!(
            kinds.contains("feeds.entry.created"),
            "le type enregistré est contenu"
        );
    }

    /// `Must` « `names()` triées et sans doublon » : enregistrés dans le désordre, et l'un deux
    /// reclamé en doublon (refusé), les noms rendus sont alphabétiques et uniques.
    #[test]
    fn scenario_les_noms_sont_tries_et_sans_doublon() {
        let mut kinds = EventKinds::default();
        for name in ["zeta.deux", "alpha.un", "migre.trois", "alpha.un"] {
            let rendu = kinds.register(name, "");
            if name == "alpha.un" {
                let _ = rendu;
            } else {
                rendu.expect("le nom est dans la grammaire et libre");
            }
        }
        assert_eq!(kinds.names(), vec!["alpha.un", "migre.trois", "zeta.deux"]);
    }

    /// Scenario « un consommateur mal nommé ou dupliqué est refusé » : deux consommateurs
    /// nommés `triggers` et un nommé `Bad Name` passés à `with_consumer` — le premier réussit,
    /// le doublon et le mal nommé rendent `InvalidRegistration` (`007`).
    #[test]
    fn scenario_un_consommateur_mal_nomme_ou_duplique_est_refuse() {
        let base = EventsConfig::new(EventKinds::default());
        let pose = base
            .with_consumer(Arc::new(ConsommateurNomme { nom: "triggers" }))
            .expect("le premier consommateur bien nommé s'enregistre");
        let err = pose
            .clone()
            .with_consumer(Arc::new(ConsommateurNomme { nom: "triggers" }))
            .expect_err("un nom de consommateur déjà pris ne peut pas être ajouté deux fois");
        assert_eq!(err, EventsError::InvalidRegistration, "{err}");
        assert_eq!(err.code(), "MRD-EVENTS-007");
        let err = pose
            .with_consumer(Arc::new(ConsommateurNomme { nom: "Bad Name" }))
            .expect_err("« Bad Name » sort de la grammaire [a-z0-9-]");
        assert_eq!(err, EventsError::InvalidRegistration, "{err}");
        assert_eq!(err.code(), "MRD-EVENTS-007");
    }

    /// Scenario « les bornes par défaut sont celles du DSD » (amendé 2026-11-26) :
    /// `EventLimits::default()` porte 16 384 octets, 50 par cycle, 604 800 secondes de
    /// rétention (7 jours, DSD `OI-2`), un tick de 5 secondes, 48 essais, une remise de 5 s
    /// et un plafond de 3 600 s (DSD `DEC-3`).
    #[test]
    fn scenario_les_bornes_par_defaut_sont_celles_du_dsd() {
        let limits = EventLimits::default();
        assert_eq!(
            limits.max_payload_bytes, 16_384,
            "borne de charge utile : DSD FR-4"
        );
        assert_eq!(limits.batch_size, 50, "taille de lot par cycle : DSD FR-4");
        assert_eq!(limits.retention_secs, 604_800, "rétention de 7 jours : DSD OI-2");
        assert_eq!(limits.tick_secs, 5, "période du tick : DSD FR-5");
        assert_eq!(
            limits.max_attempts, 48,
            "essais avant échec définitif : DSD DEC-3"
        );
        assert_eq!(
            limits.retry_base_secs, 5,
            "base de la remise différée : DSD DEC-3"
        );
        assert_eq!(
            limits.retry_max_secs, 3_600,
            "plafond de la remise différée : DSD DEC-3"
        );
    }

    /// Scenario « une borne invalide fait échouer `configure` » (amendé 2026-11-26) :
    /// `batch_size` à `0`, `tick_secs` à `0`, `retention_secs` à `0`, `max_payload_bytes` à
    /// `0` — et les trois cas neufs du `Must` (`max_attempts` à `0`, `retry_base_secs` à `0`,
    /// `retry_max_secs` inférieur à `retry_base_secs`) — rendent chacun
    /// `InvalidRegistration` (`007`) ; dans ce processus de test de la libraire aucune pose
    /// valide n'a jamais eu lieu : `current()` rend `NotConfigured` (`005`), preuve que la
    /// cellule est restée vide (le « avant tout appel » du `Scenario` « processus dédié » est
    /// verrouillé ici).
    #[test]
    fn scenario_une_borne_invalide_fait_echouer_configure() {
        let defaut = EventLimits::default();
        let invalides = [
            EventLimits {
                batch_size: 0,
                ..defaut
            },
            EventLimits {
                tick_secs: 0,
                ..defaut
            },
            EventLimits {
                retention_secs: 0,
                ..defaut
            },
            EventLimits {
                max_payload_bytes: 0,
                ..defaut
            },
            EventLimits {
                max_attempts: 0,
                ..defaut
            },
            EventLimits {
                retry_base_secs: 0,
                ..defaut
            },
            EventLimits {
                retry_max_secs: 1,
                retry_base_secs: 60,
                ..defaut
            },
        ];
        for limits in invalides {
            let err = configure(EventsConfig::new(EventKinds::default()).with_limits(limits))
                .expect_err("une borne nulle ou négative doit être refusée");
            assert_eq!(err, EventsError::InvalidRegistration, "{err}");
            assert_eq!(err.code(), "MRD-EVENTS-007");
        }
        let rendu = current();
        assert!(
            matches!(rendu, Err(EventsError::NotConfigured)),
            "`current` sans pose valide doit rendre `NotConfigured`, jamais un défaut implicite"
        );
        let Err(err) = rendu else {
            panic!("la cellule ne doit pas être posée dans ce processus");
        };
        assert_eq!(err.code(), "MRD-EVENTS-005");
    }

    /// `Exposes` « `Clone`, `Debug` manuel » : le rendu porte les types et les bornes, jamais
    /// le contenu du registre ni les consommateurs.
    #[test]
    fn debug_ne_porte_que_noms_de_types_et_bornes() {
        let mut kinds = EventKinds::default();
        kinds
            .register("feeds.entry.created", "…")
            .expect("le type de test est valide");
        let config = EventsConfig::new(kinds)
            .with_consumer(Arc::new(ConsommateurNomme { nom: "triggers" }))
            .expect("le consommateur de test est bien nommé")
            .with_limits(EventLimits {
                max_payload_bytes: 4_096,
                ..EventLimits::default()
            });
        assert_eq!(
            config.clone().limits().max_payload_bytes,
            4_096,
            "`Clone` préserve les bornes"
        );
        let rendered = format!("{config:?}");
        assert!(rendered.contains("EventsConfig"), "{rendered}");
        assert!(rendered.contains("dyn EventConsumer"), "{rendered}");
        assert!(rendered.contains("max_payload_bytes: 4096"), "{rendered}");
        assert!(
            !rendered.contains("feeds.entry.created") && !rendered.contains("triggers"),
            "ni le registre ni les consommateurs ne transparaissent : {rendered}"
        );
    }

    /// Règle d'audience factice sans comportement observable ici : seul son arc compte, la
    /// consultation effective est prouvée dans les tests de ./audience.rs.
    struct RegleFactice;

    #[async_trait]
    impl crate::events::audience::Audience for RegleFactice {
        async fn members(
            &self,
            _db: &sea_orm::DatabaseConnection,
            _event: &Model,
        ) -> Result<Vec<i32>, sea_orm::DbErr> {
            Ok(Vec::new())
        }
    }

    /// `Exposes` amendé 2026-11-26 : `register_with_audience` refuse ce que `register` refuse
    /// (nom hors grammaire, doublon — `007`) ; `audience()` rend la règle posée pour un type
    /// déclaré avec règle, `None` pour un type sans règle et pour un type non déclaré.
    #[test]
    fn register_with_audience_refuse_comme_register_et_audience_rend_la_regre() {
        let mut kinds = EventKinds::default();
        let rule: Arc<dyn crate::events::audience::Audience> = Arc::new(RegleFactice);
        kinds
            .register_with_audience("feeds.entry.created", "…", Arc::clone(&rule))
            .expect("le premier enregistrement d'un nom valide réussit");
        let err = kinds
            .register_with_audience("feeds.entry.created", "doublon", Arc::clone(&rule))
            .expect_err("un nom déjà pris ne peut pas être enregistré deux fois");
        assert_eq!(err, EventsError::InvalidRegistration, "{err}");
        assert_eq!(err.code(), "MRD-EVENTS-007");
        let err = kinds
            .register_with_audience("Feeds", "", Arc::clone(&rule))
            .expect_err("« Feeds » n'est pas dans la grammaire de ./model.sdd");
        assert_eq!(err, EventsError::InvalidRegistration, "{err}");
        assert_eq!(err.code(), "MRD-EVENTS-007");
        let description_trop_longue = "x".repeat(201);
        let err = kinds
            .register_with_audience("zeta.deux", &description_trop_longue, Arc::clone(&rule))
            .expect_err("une description de 201 octets dépasse la borne de 200");
        assert_eq!(err, EventsError::InvalidRegistration, "{err}");
        assert_eq!(err.code(), "MRD-EVENTS-007");
        kinds
            .register("zeta.deux", "sans règle")
            .expect("le type sans règle s'enregistre normalement");
        assert!(
            Arc::ptr_eq(
                kinds
                    .audience("feeds.entry.created")
                    .expect("la règle est rendue"),
                &rule
            ),
            "audience rend l'arc posé avec le type"
        );
        assert!(
            kinds.audience("zeta.deux").is_none(),
            "un type déclaré sans règle n'a pas d'audience"
        );
        assert!(
            kinds.audience("inexistant.type").is_none(),
            "un type non déclaré n'a pas d'audience"
        );
    }

    /// `Exposes` amendé 2026-11-26 : le `Debug` d'`EventKinds` est manuel et ne porte que les
    /// noms — ni les descriptions, ni les règles d'audience.
    #[test]
    fn debug_event_kinds_ne_porte_que_les_noms() {
        let mut kinds = EventKinds::default();
        kinds
            .register_with_audience(
                "alpha.un",
                "une description",
                Arc::new(RegleFactice) as Arc<dyn crate::events::audience::Audience>,
            )
            .expect("le type avec règle est valide");
        kinds
            .register("zeta.deux", "une autre description")
            .expect("le type sans règle est valide");
        let rendered = format!("{kinds:?}");
        assert!(rendered.contains("alpha.un"), "{rendered}");
        assert!(rendered.contains("zeta.deux"), "{rendered}");
        assert!(
            !rendered.contains("description"),
            "les descriptions ne transparaissent pas : {rendered}"
        );
    }

    /// Scenario « les événements de run se déclarent avec leur audience » (amendé 2026-11-26,
    /// case 15) : sur une configuration neuve, la première `with_run_events` déclare
    /// `RUN_FINISHED_KIND` avec une règle d'audience et retient la connexion ; la seconde,
    /// appelée sur le résultat, rend `InvalidRegistration` (`007`).
    #[test]
    fn scenario_les_evenements_de_run_se_declarent_avec_leur_audience() {
        let db = sea_orm::MockDatabase::new(sea_orm::DbBackend::Postgres).into_connection();
        let config = EventsConfig::new(EventKinds::default())
            .with_run_events(db.clone())
            .expect("la première déclaration des événements de run réussit");
        assert!(
            config
                .kinds()
                .contains(crate::events::run_finished::RUN_FINISHED_KIND),
            "`workflow.run.finished` est déclaré"
        );
        assert!(
            config
                .kinds()
                .audience(crate::events::run_finished::RUN_FINISHED_KIND)
                .is_some(),
            "le type est déclaré avec sa règle d'audience"
        );
        assert!(config.run_db().is_some(), "la connexion est retenue");
        let err = config
            .with_run_events(db)
            .expect_err("un type déjà déclaré ne peut pas être redéclaré");
        assert_eq!(err, EventsError::InvalidRegistration, "{err}");
        assert_eq!(err.code(), "MRD-EVENTS-007");
    }

    /// Scenario « les types notifiables sont ceux qui ont une règle » (amendement 2026-11-27,
    /// case N9, catalogue de `../notifications/preferences.sdd`) : `b.avec` et `a.avec`
    /// déclarés avec règle et `c.sans` déclaré sans règle — `notifiable` rend `a.avec` puis
    /// `b.avec` avec leurs descriptions, sans `c.sans`.
    #[cfg(feature = "notifications")]
    #[test]
    fn scenario_les_types_notifiables_sont_ceux_qui_ont_une_regle() {
        let mut kinds = EventKinds::default();
        let rule: Arc<dyn crate::events::audience::Audience> = Arc::new(RegleFactice);
        kinds
            .register_with_audience("b.avec", "description de b", Arc::clone(&rule))
            .expect("le type avec règle est valide");
        kinds
            .register_with_audience("a.avec", "description de a", Arc::clone(&rule))
            .expect("le second type avec règle est valide");
        kinds
            .register("c.sans", "description de c")
            .expect("le type sans règle est valide");
        assert_eq!(
            kinds.notifiable(),
            vec![("a.avec", "description de a"), ("b.avec", "description de b")],
            "les types avec règle, par nom croissant, avec leurs descriptions, sans `c.sans`"
        );
    }
}
