//! Le service d'embedding monté par l'hôte (`./config.sdd`, DSD `miryad-core/embedding`,
//! `FR-3`) : la valeur construite **une fois** et passée aux surfaces et au step, sans cellule
//! globale et sans requête à la construction (précédent `../feeds/config.rs`).

use sea_orm::DatabaseConnection;
use sea_orm::DbBackend;
use std::fmt;
use std::sync::Arc;

use crate::embedding::error::EmbeddingError;
use crate::embedding::provider::EmbeddingProvider;
use crate::embedding::source::EmbeddableResource;
use crate::embedding::target::ResourceTarget;
use crate::embedding::target::Target;

/// Bornes du moteur d'embedding (`./config.sdd`, `Exposes`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EmbeddingLimits {
    /// Textes vectorisés par lot.
    pub batch_size: u64,
    /// Lots traités au plus par exécution du step de reconciliation.
    pub max_batches_per_run: u32,
    /// Duree du bail d'un lot en cours, en secondes.
    pub lease_secs: u64,
    /// Recul de base d'une tentative echouee, en secondes.
    pub retry_base_secs: u64,
    /// Plafond du recul entre deux tentatives, en secondes.
    pub retry_max_secs: u64,
    /// Delai maximal d'un appel fournisseur dans une recherche, en secondes.
    pub query_timeout_secs: u64,
}

impl Default for EmbeddingLimits {
    /// Les defauts de la spec (`Exposes`, ASSUMPTION DSD `OI-6`) : 32 / 20 / 600 / 60 / 3 600 / 10.
    fn default() -> Self {
        Self {
            batch_size: 32,
            max_batches_per_run: 20,
            lease_secs: 600,
            retry_base_secs: 60,
            retry_max_secs: 3_600,
            query_timeout_secs: 10,
        }
    }
}

/// Le service du module d'embedding (`./config.sdd`) : la base, le fournisseur eventuel, les
/// bornes et les tables enregistrees.
///
/// Doc pour l'hote (`Must`) : sans fournisseur la crate est **inerte** — la recherche est
/// degradee au mot-cle et aucune tache de reconciliation n'est produite. Un service se construit
/// **entierement** (base, fournisseur, bornes, `register` des entites) avant d'etre clone vers
/// les surfaces. La base recue est celle ou les migrations ont pose les colonnes
/// (`./migration.sdd`).
#[derive(Clone)]
pub struct EmbeddingService {
    db: DatabaseConnection,
    provider: Option<Arc<dyn EmbeddingProvider>>,
    limits: EmbeddingLimits,
    /// Cibles enregistrees, toujours triees par nom de table croissant.
    targets: Vec<Arc<dyn Target>>,
}

impl EmbeddingService {
    /// Construit le service nu sur `db` (`./config.sdd`, `Exposes`). Aucune requête n'est
    /// faite : le backend est lu sur la connexion, pas interrogée.
    ///
    /// # Errors
    ///
    /// [`EmbeddingError::InvalidConfig`] nommant `backend` si le backend n'est pas PostgreSQL.
    pub fn new(db: DatabaseConnection) -> Result<Self, EmbeddingError> {
        if db.get_database_backend() != DbBackend::Postgres {
            return Err(EmbeddingError::InvalidConfig("backend"));
        }
        Ok(Self {
            db,
            provider: None,
            limits: EmbeddingLimits::default(),
            targets: Vec::new(),
        })
    }

    /// Attache le fournisseur (`./config.sdd`, `Exposes`) : `model_id` non vide et de 256 octets
    /// au plus, `dimensions` dans `1..=16_000`.
    ///
    /// # Errors
    ///
    /// [`EmbeddingError::InvalidConfig`] nommant `model_id` ou `dimensions` si le fournisseur est
    /// invalide.
    pub fn with_provider(mut self, provider: Arc<dyn EmbeddingProvider>) -> Result<Self, EmbeddingError> {
        let model_id = provider.model_id();
        if model_id.is_empty() || model_id.len() > 256 {
            return Err(EmbeddingError::InvalidConfig("model_id"));
        }
        if !(1..=16_000).contains(&provider.dimensions()) {
            return Err(EmbeddingError::InvalidConfig("dimensions"));
        }
        self.provider = Some(provider);
        Ok(self)
    }

    /// Pose les bornes (`./config.sdd`, `Exposes`) : `batch_size` et `max_batches_per_run` dans
    /// `1..=1_000`, `lease_secs` dans `60..=86_400`, `retry_base_secs` au moins 1,
    /// `retry_max_secs` au moins egal a la base, `query_timeout_secs` dans `1..=300`.
    ///
    /// # Errors
    ///
    /// [`EmbeddingError::InvalidConfig`] nommant le champ hors limites.
    pub fn with_limits(mut self, limits: EmbeddingLimits) -> Result<Self, EmbeddingError> {
        if !(1..=1_000).contains(&limits.batch_size) {
            return Err(EmbeddingError::InvalidConfig("batch_size"));
        }
        if !(1..=1_000).contains(&limits.max_batches_per_run) {
            return Err(EmbeddingError::InvalidConfig("max_batches_per_run"));
        }
        if !(60..=86_400).contains(&limits.lease_secs) {
            return Err(EmbeddingError::InvalidConfig("lease_secs"));
        }
        if limits.retry_base_secs < 1 {
            return Err(EmbeddingError::InvalidConfig("retry_base_secs"));
        }
        if limits.retry_max_secs < limits.retry_base_secs {
            return Err(EmbeddingError::InvalidConfig("retry_max_secs"));
        }
        if !(1..=300).contains(&limits.query_timeout_secs) {
            return Err(EmbeddingError::InvalidConfig("query_timeout_secs"));
        }
        self.limits = limits;
        Ok(self)
    }

    /// Enregistre la cible de la ressource `E` (`./config.sdd`, `Exposes`).
    ///
    /// # Errors
    ///
    /// [`EmbeddingError::InvalidDeclaration`] nommant la regle violee par la declaration, ou
    /// `table_registered` si la table l'est deja.
    pub fn register<E: EmbeddableResource>(self) -> Result<Self, EmbeddingError> {
        self.register_target(Arc::new(ResourceTarget::<E>::new()?))
    }

    /// Le fournisseur est-il pose ?
    #[must_use]
    pub fn has_provider(&self) -> bool {
        self.provider.is_some()
    }

    // Pas encore d'appelant hors tests : consommé par la case E9 (./reconcile.sdd) et la case
    // E12 (./search.sdd) — allow admis par ./mod.sdd (Must, cases E1 à E16) jusqu'à E17.
    #[allow(dead_code)]
    pub(crate) fn db(&self) -> &DatabaseConnection {
        &self.db
    }

    // Pas encore d'appelant hors tests : consommé par la case E9 (./reconcile.sdd) et la case
    // E12 (./search.sdd) — allow admis par ./mod.sdd (Must, cases E1 à E16) jusqu'à E17.
    #[allow(dead_code)]
    pub(crate) fn provider(&self) -> Option<&dyn EmbeddingProvider> {
        self.provider.as_deref()
    }

    // Pas encore d'appelant hors tests : consommé par la case E9 (./reconcile.sdd) et la case
    // E12 (./search.sdd) — allow admis par ./mod.sdd (Must, cases E1 à E16) jusqu'à E17.
    #[allow(dead_code)]
    pub(crate) fn limits(&self) -> EmbeddingLimits {
        self.limits
    }

    // Pas encore d'appelant hors tests : consommé par la case E9 (./reconcile.sdd) — allow admis
    // par ./mod.sdd (Must, cases E1 à E16) jusqu'à E17.
    #[allow(dead_code)]
    pub(crate) fn targets(&self) -> Vec<&dyn Target> {
        self.targets.iter().map(|target| &**target).collect()
    }

    // Pas encore d'appelant hors tests : consommé par la case E12 (./search.sdd) — allow admis
    // par ./mod.sdd (Must, cases E1 à E16) jusqu'à E17.
    #[allow(dead_code)]
    pub(crate) fn target(&self, table: &str) -> Option<&dyn Target> {
        let index = self.targets.partition_point(|target| target.table() < table);
        self.targets
            .get(index)
            .filter(|t| t.table() == table)
            .map(|t| &**t)
    }

    /// Enregistre une cible deja construite (couture des entrees de flux, `../feeds/vector.sdd`).
    ///
    /// # Errors
    ///
    /// [`EmbeddingError::InvalidDeclaration`] nommant `table_registered` si la table l'est deja.
    pub(crate) fn register_target(mut self, target: Arc<dyn Target>) -> Result<Self, EmbeddingError> {
        let position = self
            .targets
            .partition_point(|existing| existing.table() < target.table());
        if self
            .targets
            .get(position)
            .is_some_and(|existing| existing.table() == target.table())
        {
            return Err(EmbeddingError::InvalidDeclaration("table_registered"));
        }
        self.targets.insert(position, target);
        Ok(self)
    }
}

#[allow(clippy::missing_fields_in_debug)] // ./config.sdd Must : Debug manuel — ni la base ni le fournisseur ne paraissent ; tables, modele et bornes seulement.
impl fmt::Debug for EmbeddingService {
    /// Les tables enregistrees, l'identifiant du modele (ou `None` sans fournisseur) et les
    /// bornes (`./config.sdd`, `Must`) : ni la base, ni le fournisseur.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let tables: Vec<&str> = self.targets.iter().map(|target| target.table()).collect();
        f.debug_struct("EmbeddingService")
            .field("tables", &tables)
            .field(
                "model",
                &self.provider.as_ref().map(|provider| provider.model_id()),
            )
            .field("limits", &self.limits)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::{EmbeddingLimits, EmbeddingService};
    use crate::embedding::error::EmbeddingError;
    use crate::embedding::provider::EmbeddingProvider;
    use crate::embedding::target::Target;
    use crate::embedding::test_support::ScriptedProvider;
    use sea_orm::Database;
    use sea_orm::DatabaseConnection;
    use sea_orm::DbBackend;
    use sea_orm::MockDatabase;
    use std::sync::Arc;

    /// Base PostgreSQL factice : `MockDatabase` a zero attente, aucune requete n'est possible
    /// sans attente pose (patron de `../target.rs`).
    fn base_pg() -> DatabaseConnection {
        MockDatabase::new(DbBackend::Postgres).into_connection()
    }

    /// Entite de table `alpha_rows` (Scenario 4) : declaration valide a une colonne source.
    mod alpha {
        use crate::embedding::source::EmbeddableResource;
        use crate::resource::{AccessPolicy, MiryadResource};
        use sea_orm::entity::prelude::*;
        use serde::{Deserialize, Serialize};

        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
        #[sea_orm(table_name = "alpha_rows")]
        pub struct Model {
            #[sea_orm(primary_key)]
            pub id: i32,
            pub title: String,
        }

        #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
        pub enum Relation {}

        impl ActiveModelBehavior for ActiveModel {}

        impl MiryadResource for Entity {
            fn resource_name() -> &'static str {
                "alpha_rows"
            }
            fn read_policy() -> AccessPolicy {
                AccessPolicy::Public
            }
            fn write_policy() -> AccessPolicy {
                AccessPolicy::Public
            }
            fn owner_column() -> Option<Column> {
                None
            }
        }

        impl EmbeddableResource for Entity {
            fn embedding_columns() -> Vec<Column> {
                vec![Column::Title]
            }
        }
    }

    /// Entite de table `zeta_rows` (Scenario 4) : declaration valide a une colonne source.
    mod zeta {
        use crate::embedding::source::EmbeddableResource;
        use crate::resource::{AccessPolicy, MiryadResource};
        use sea_orm::entity::prelude::*;
        use serde::{Deserialize, Serialize};

        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
        #[sea_orm(table_name = "zeta_rows")]
        pub struct Model {
            #[sea_orm(primary_key)]
            pub id: i32,
            pub title: String,
        }

        #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
        pub enum Relation {}

        impl ActiveModelBehavior for ActiveModel {}

        impl MiryadResource for Entity {
            fn resource_name() -> &'static str {
                "zeta_rows"
            }
            fn read_policy() -> AccessPolicy {
                AccessPolicy::Public
            }
            fn write_policy() -> AccessPolicy {
                AccessPolicy::Public
            }
            fn owner_column() -> Option<Column> {
                None
            }
        }

        impl EmbeddableResource for Entity {
            fn embedding_columns() -> Vec<Column> {
                vec![Column::Title]
            }
        }
    }

    /// Scenario « seul PostgreSQL est monte » : une base SQLite reelle est refusee par
    /// `InvalidConfig("backend")` ; un `MockDatabase` PostgreSQL monte un service sans fournisseur
    /// ni table, sans qu'aucune requete atteigne la base.
    #[tokio::test]
    async fn scenario_seul_postgresql_est_monte() {
        let sqlite = Database::connect("sqlite::memory:")
            .await
            .expect("une base SQLite en memoire doit se connecter");
        let err = EmbeddingService::new(sqlite).expect_err("une base SQLite doit etre refusee");
        assert_eq!(err, EmbeddingError::InvalidConfig("backend"), "{err}");
        assert_eq!(err.code(), "MRD-EMBEDDING-005");
        let db = base_pg();
        let temoin = db.clone();
        let service = EmbeddingService::new(db).expect("PostgreSQL doit etre monte");
        assert!(
            temoin.into_transaction_log().is_empty(),
            "aucune requete ne doit partir au montage"
        );
        assert!(!service.has_provider(), "le service nu n'a pas de fournisseur");
        assert!(service.targets().is_empty(), "le service nu n'a aucune table");
    }

    /// Scenario « le fournisseur est controle » : modele vide, modele de 257 octets, dimension 0,
    /// dimension 16 001 — quatre refus nommant le champ ; un fournisseur valide passe et
    /// `has_provider` devient vrai.
    #[test]
    fn scenario_le_fournisseur_est_controle() {
        let refus: Vec<(Arc<dyn EmbeddingProvider>, &str)> = vec![
            (Arc::new(ScriptedProvider::nouveau("", 4)), "model_id"),
            (
                Arc::new(ScriptedProvider::nouveau(&"m".repeat(257), 4)),
                "model_id",
            ),
            (Arc::new(ScriptedProvider::nouveau("modele", 0)), "dimensions"),
            (
                Arc::new(ScriptedProvider::nouveau("modele", 16_001)),
                "dimensions",
            ),
        ];
        for (fournisseur, champ) in refus {
            let err = EmbeddingService::new(base_pg())
                .expect("la base PostgreSQL se monte")
                .with_provider(fournisseur)
                .expect_err("le fournisseur invalide doit etre refuse");
            assert_eq!(err, EmbeddingError::InvalidConfig(champ), "{err}");
            assert_eq!(err.code(), "MRD-EMBEDDING-005");
        }
        let service = EmbeddingService::new(base_pg())
            .expect("la base PostgreSQL se monte")
            .with_provider(Arc::new(ScriptedProvider::nouveau("modele", 4)))
            .expect("le fournisseur valide doit passer");
        assert!(service.has_provider(), "le fournisseur valide est pose");
    }

    /// Scenario « les bornes sont tenues » : les defauts passent et valent 32 / 20 / 600 / 60 /
    /// 3 600 / 10 ; chaque franchissement — lot nul, lots nuls, bail de 59, recul de base nul,
    /// plafond inferieur a la base, delai nul — nomme son champ.
    #[test]
    fn scenario_les_bornes_sont_tenues() {
        let defaut = EmbeddingLimits::default();
        assert_eq!(
            (
                defaut.batch_size,
                defaut.max_batches_per_run,
                defaut.lease_secs,
                defaut.retry_base_secs,
                defaut.retry_max_secs,
                defaut.query_timeout_secs
            ),
            (32, 20, 600, 60, 3_600, 10),
            "les defauts de la spec"
        );
        let service = EmbeddingService::new(base_pg()).expect("la base PostgreSQL se monte");
        let service = service
            .clone()
            .with_limits(defaut)
            .expect("les defauts sont dans les limites");
        assert_eq!(service.limits(), defaut, "les bornes posees sont rendues");
        let cas: Vec<(EmbeddingLimits, &str)> = vec![
            (
                EmbeddingLimits {
                    batch_size: 0,
                    ..defaut
                },
                "batch_size",
            ),
            (
                EmbeddingLimits {
                    max_batches_per_run: 0,
                    ..defaut
                },
                "max_batches_per_run",
            ),
            (
                EmbeddingLimits {
                    lease_secs: 59,
                    ..defaut
                },
                "lease_secs",
            ),
            (
                EmbeddingLimits {
                    retry_base_secs: 0,
                    ..defaut
                },
                "retry_base_secs",
            ),
            (
                EmbeddingLimits {
                    retry_max_secs: 59,
                    ..defaut
                },
                "retry_max_secs",
            ),
            (
                EmbeddingLimits {
                    query_timeout_secs: 0,
                    ..defaut
                },
                "query_timeout_secs",
            ),
        ];
        for (limits, champ) in cas {
            let err = service
                .clone()
                .with_limits(limits)
                .expect_err("une borne franchie doit refuser la construction");
            assert_eq!(err, EmbeddingError::InvalidConfig(champ), "{err}");
            assert_eq!(err.code(), "MRD-EMBEDDING-005");
        }
    }

    /// Scenario « une table ne s'enregistre qu'une fois » : deux entites de tables distinctes,
    /// enregistrees dans l'ordre inverse du tri, donnent deux cibles triees par table ; `target`
    /// rend par nom et `None` ailleurs ; re-enregistrer la premiere rend
    /// `InvalidDeclaration("table_registered")`.
    #[test]
    fn scenario_une_table_ne_s_enregistre_qu_une_fois() {
        let service = EmbeddingService::new(base_pg()).expect("la base PostgreSQL se monte");
        let service = service
            .register::<zeta::Entity>()
            .expect("la premiere table s'enregistre");
        let service = service
            .register::<alpha::Entity>()
            .expect("la seconde table s'enregistre");
        let tables: Vec<&str> = service.targets().iter().map(|t| t.table()).collect();
        assert_eq!(
            tables,
            ["alpha_rows", "zeta_rows"],
            "les cibles sont triees par nom de table croissant"
        );
        assert_eq!(
            service.target("alpha_rows").map(Target::table),
            Some("alpha_rows")
        );
        assert_eq!(service.target("zeta_rows").map(Target::table), Some("zeta_rows"));
        assert!(
            service.target("absente_rows").is_none(),
            "une table inconnue rend None"
        );
        let err = service
            .register::<alpha::Entity>()
            .expect_err("une table enregistree deux fois doit etre refusee");
        assert_eq!(
            err,
            EmbeddingError::InvalidDeclaration("table_registered"),
            "{err}"
        );
        assert_eq!(err.code(), "MRD-EMBEDDING-001");
    }

    /// Scenario « le Debug ne montre ni base ni fournisseur » : un service complet rendu par
    /// `Debug` montre ses tables, l'identifiant du modele et ses bornes ; ni la base (la trace du
    /// `MockDatabase`, le nom de `DatabaseConnection`, le backend) ni le fournisseur (son type
    /// concret) n'y paraissent.
    #[test]
    fn scenario_le_debug_ne_mountre_ni_base_ni_fournisseur() {
        let service = EmbeddingService::new(base_pg())
            .expect("la base PostgreSQL se monte")
            .with_provider(Arc::new(ScriptedProvider::nouveau("modele-vu", 4)))
            .expect("le fournisseur valide se monte")
            .register::<alpha::Entity>()
            .expect("la table s'enregistre");
        let rendered = format!("{service:?}");
        assert!(
            rendered.contains("alpha_rows"),
            "les tables paraissent : {rendered}"
        );
        assert!(rendered.contains("modele-vu"), "le modele parait : {rendered}");
        assert!(
            rendered.contains("batch_size: 32"),
            "les bornes paraissent : {rendered}"
        );
        for absent in [
            "MockDatabase",
            "DatabaseConnection",
            "ScriptedProvider",
            "sqlx",
            "Postgres",
        ] {
            assert!(
                !rendered.contains(absent),
                "« {absent} » ne doit pas paraitre : {rendered}"
            );
        }
    }
}
