//! Banc PostgreSQL + pgvector et fournisseur scripté (`./test_support.sdd`, DSD
//! `miryad-core/embedding`, `DEC-2`) : les deux outils partagés par les tests d'`embedding`
//! (et, sous `feeds`, par ceux de la recherche des flux). Compilé sous `#[cfg(test)]`
//! seulement, sous la feature `embedding`.
//!
//! Banc : `MIRYAD_TEST_PG_URL=… cargo test --all-features -- --ignored banc_pg`.

use crate::embedding::provider::Embedding;
use crate::embedding::provider::EmbeddingProvider;
use crate::embedding::provider::ProviderError;
use async_trait::async_trait;
use rand::Rng;
use rand::SeedableRng;
use sea_orm::ConnectOptions;
use sea_orm::ConnectionTrait;
use sea_orm::Database;
use sea_orm::DatabaseConnection;
use std::collections::HashMap;
use std::collections::hash_map::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use tokio::sync::Notify;

/// Variable d'environnement qui porte l'URL PostgreSQL du banc (jamais affichée : elle porte
/// un mot de passe).
const PG_URL_VAR: &str = "MIRYAD_TEST_PG_URL";

/// Base neuve pour un test `embedding` : un schéma neuf `t_<16 hex>` créé sur la base de
/// `MIRYAD_TEST_PG_URL` via une connexion d'amorçage, puis un pool dont le `search_path` est
/// ce schéma **puis `public`** (`./test_support.sdd`, `Exposes`). Le `public` est nécessaire :
/// c'est là que vit l'extension `vector` du banc, que `pg_db` ne crée jamais — un `vector`
/// créé sous un `search_path` de test seul vivrait dans ce schéma, invisible des autres.
///
/// La virgule est sans espace : `sea-orm` 2.0.4 découpe sur la virgule et cite chaque nom tel
/// quel (`SET search_path = "<schéma>","public"`, source `src/driver/sqlx_postgres.rs:98-115`).
///
/// Les schémas créés restent : la base de test est jetable. Aucun message d'échec ne contient
/// l'URL — l'`DbErr` d'origine est épuré, pas affiché tel quel.
///
/// # Panics
///
/// Si `MIRYAD_TEST_PG_URL` est absente ou vide (message fixe nommant la variable), ou si une
/// étape du montage du banc échoue (message épuré de l'URL).
pub(crate) async fn pg_db() -> DatabaseConnection {
    let url = std::env::var(PG_URL_VAR)
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| panic!("{PG_URL_VAR} absente : ce test exige le banc PostgreSQL"));
    // L'erreur d'origine est conservée pour le diagnostic, l'URL (mot de passe) en est retirée.
    let scrub = |what: &str, err: sea_orm::DbErr| -> String {
        format!(
            "PostgreSQL de test : {what} : {}",
            err.to_string().replace(url.as_str(), "<url>")
        )
    };
    let schema = format!("t_{:016x}", rand::random::<u64>());
    let boot = Database::connect(url.as_str())
        .await
        .unwrap_or_else(|err| panic!("{}", scrub("connexion d'amorçage impossible", err)));
    boot.execute_unprepared(&format!("CREATE SCHEMA \"{schema}\""))
        .await
        .unwrap_or_else(|err| panic!("{}", scrub("création du schéma de test impossible", err)));
    boot.close()
        .await
        .unwrap_or_else(|err| panic!("{}", scrub("fermeture de l'amorçage impossible", err)));
    let mut opts = ConnectOptions::new(url.clone());
    opts.set_schema_search_path(format!("{schema},public"));
    Database::connect(opts)
        .await
        .unwrap_or_else(|err| panic!("{}", scrub("pool sur le schéma de test impossible", err)))
}

/// Comportement programmé pour un texte (`./test_support.sdd`, `Exposes`) : erreur par lot
/// (`Rejected`, `Unavailable`) ou signal `truncated` porté par le vecteur de ce texte.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Comportement {
    /// Le service refuse ces textes → `ProviderError::Rejected` pour tout lot les contenant.
    Rejected,
    /// Panne concernant ces textes → `ProviderError::Unavailable` pour tout lot les contenant.
    Unavailable,
    /// Le vecteur de ce texte porte le signal `truncated` (`FR-9`).
    Truncated,
}

/// État interne du fournisseur scripté : fixations, comportements, panne globale et lots reçus.
#[derive(Default)]
struct Etat {
    vecteurs_fixes: HashMap<String, Vec<f64>>,
    comportements: HashMap<String, Comportement>,
    panne_globale: Option<ProviderError>,
    appels: Vec<Vec<String>>,
}

/// Porte de suspension (`./test_support.sdd`, `Exposes`) : tant qu'elle est fermée, `embed`
/// est suspendue ; chaque entrée dans `embed` émet un signal consommable par
/// `attend_entree`. Clonable : le test tient une poignée pendant que le fournisseur est
/// partagé.
#[derive(Clone)]
pub(crate) struct Porte {
    entree: Arc<Notify>,
    ouverture: Arc<Notify>,
    ouverte: Arc<AtomicBool>,
}

impl Porte {
    fn nouvelle() -> Self {
        Self {
            entree: Arc::new(Notify::new()),
            ouverture: Arc::new(Notify::new()),
            ouverte: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Attend le prochain signal d'entrée dans un appel `embed`.
    pub(crate) async fn attend_entree(&self) {
        self.entree.notified().await;
    }

    /// Attend que la porte soit ouverte. L'ordre `store` puis `notify_one` dans `ouvre` et la
    /// relecture de l'atomic en boucle ferment la fenêtre course signal/inscription.
    async fn attend_ouverture(&self) {
        loop {
            if self.ouverte.load(Ordering::Acquire) {
                return;
            }
            self.ouverture.notified().await;
        }
    }

    /// Ouvre la porte : tout `embed` suspendu rend désormais.
    pub(crate) fn ouvre(&self) {
        self.ouverte.store(true, Ordering::Release);
        self.ouverture.notify_one();
    }
}

/// Fournisseur d'embedding scripté (`./test_support.sdd`, `Exposes`, DSD `DEC-2`) : modèle et
/// dimension au choix, vecteur déterministe par texte (fixable texte par texte), comportements
/// programmables par texte ou globaux, lots reçus enregistrés, porte facultative de suspension.
pub(crate) struct ScriptedProvider {
    modele: String,
    dimensions: usize,
    etat: Mutex<Etat>,
    porte: Option<Porte>,
}

/// Vecteur déterministe d'un texte : graine = hachage fixe du texte (`DefaultHasher::new`,
/// clés fixes), composantes dans `[0.25, 1.0)` — toujours finies, sous `f32::MAX` et au moins
/// une au-dessus de `f32::MIN_POSITIVE`, donc exploitables par `embed_checked`
/// (`./provider.sdd`). Deux textes différents donnent des vecteurs différents à dimension
/// égale avec une probabilité écrasante (hachage 64 bits + tirages indépendants).
fn vecteur_deterministe(texte: &str, dimensions: usize) -> Vec<f64> {
    let mut hasher = DefaultHasher::new();
    texte.hash(&mut hasher);
    let graine = hasher.finish();
    let mut rng = rand::rngs::StdRng::seed_from_u64(graine);
    (0..dimensions).map(|_| rng.gen_range(0.25..1.0)).collect()
}

impl ScriptedProvider {
    /// Fournisseur de modèle `modele` et de dimension `dimensions`, sans script ni porte.
    pub(crate) fn nouveau(modele: &str, dimensions: usize) -> Self {
        Self {
            modele: modele.to_string(),
            dimensions,
            etat: Mutex::new(Etat::default()),
            porte: None,
        }
    }

    /// Fixe le vecteur rendu pour `texte` (sinon le vecteur est le déterministe du texte).
    pub(crate) fn avec_vecteur(self, texte: &str, vecteur: Vec<f64>) -> Self {
        self.etat
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .vecteurs_fixes
            .insert(texte.to_string(), vecteur);
        self
    }

    /// Programme le comportement `comportement` pour `texte`.
    pub(crate) fn avec_comportement(self, texte: &str, comportement: Comportement) -> Self {
        self.etat
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .comportements
            .insert(texte.to_string(), comportement);
        self
    }

    /// Panne globale : tout lot rend `erreur`, quel que soit son contenu.
    pub(crate) fn en_panne(self, erreur: ProviderError) -> Self {
        self.etat
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .panne_globale = Some(erreur);
        self
    }

    /// Installe une porte fermée et rend la poignée qui permet de l'ouvrir et de guetter
    /// l'entrée dans `embed`.
    pub(crate) fn avec_porte(mut self) -> (Self, Porte) {
        let porte = Porte::nouvelle();
        self.porte = Some(porte.clone());
        (self, porte)
    }

    /// Les lots reçus, dans l'ordre d'entrée dans `embed` (y compris les appels suspendus).
    pub(crate) fn appels(&self) -> Vec<Vec<String>> {
        self.etat
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .appels
            .clone()
    }
}

#[async_trait]
impl EmbeddingProvider for ScriptedProvider {
    fn model_id(&self) -> &str {
        &self.modele
    }

    fn dimensions(&self) -> usize {
        self.dimensions
    }

    async fn embed(&self, texts: &[String]) -> Result<Vec<Embedding>, ProviderError> {
        {
            let mut etat = self.etat.lock().unwrap_or_else(PoisonError::into_inner);
            etat.appels.push(texts.to_vec());
        }
        if let Some(porte) = &self.porte {
            porte.entree.notify_one();
            porte.attend_ouverture().await;
        }
        let (vecteurs_fixes, comportements, panne_globale) = {
            let etat = self.etat.lock().unwrap_or_else(PoisonError::into_inner);
            (
                etat.vecteurs_fixes.clone(),
                etat.comportements.clone(),
                etat.panne_globale,
            )
        };
        if let Some(erreur) = panne_globale {
            return Err(erreur);
        }
        // Amendement 2026-11-30 : un lot portant à la fois un texte `Rejected` et un texte
        // `Unavailable` rend `Rejected`, quel que soit leur ordre.
        if texts
            .iter()
            .any(|texte| comportements.get(texte) == Some(&Comportement::Rejected))
        {
            return Err(ProviderError::Rejected);
        }
        if texts
            .iter()
            .any(|texte| comportements.get(texte) == Some(&Comportement::Unavailable))
        {
            return Err(ProviderError::Unavailable);
        }
        Ok(texts
            .iter()
            .map(|texte| Embedding {
                vector: vecteurs_fixes
                    .get(texte)
                    .cloned()
                    .unwrap_or_else(|| vecteur_deterministe(texte, self.dimensions)),
                truncated: matches!(comportements.get(texte), Some(Comportement::Truncated)),
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use crate::embedding::provider::EmbeddingProvider as _;
    use crate::embedding::provider::ProviderError;
    use crate::embedding::test_support::Comportement;
    use crate::embedding::test_support::ScriptedProvider;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::time::timeout;

    /// Scenario « la base de test connaît le type vector » — test sur le banc, convention de
    /// la spec : un test qui exige PostgreSQL pour `embedding` vit dans `mod banc_pg` et
    /// porte `#[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]`. Banc :
    /// `MIRYAD_TEST_PG_URL=… cargo test --all-features -- --ignored banc_pg`.
    mod banc_pg {
        use crate::embedding::test_support::pg_db;
        use sea_orm::ConnectionTrait;
        use sea_orm::Statement;

        /// Sonde : `probe_vector` vit-elle dans le schéma courant de cette base ?
        async fn table_dans_schema_courant(db: &sea_orm::DatabaseConnection) -> bool {
            db.query_one_raw(Statement::from_string(
                db.get_database_backend(),
                "SELECT tablename FROM pg_tables \
                 WHERE schemaname = current_schema() AND tablename = 'probe_vector'"
                    .to_owned(),
            ))
            .await
            .expect("la sonde pg_tables réussit")
            .is_some()
        }

        /// `#[ignore]` faute de banc ; rejouer avec
        /// `MIRYAD_TEST_PG_URL=… cargo test --all-features -- --ignored banc_pg`.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn la_base_de_test_connait_le_type_vector() {
            let db = pg_db().await;
            // L'extension vector vient du banc (public) : aucun test ne la crée ni ne la
            // supprime. La création ci-dessous prouve qu'elle est visible par le search_path
            // « <schéma>,public ».
            db.execute_unprepared("CREATE TABLE probe_vector (id integer PRIMARY KEY, emb vector(3))")
                .await
                .expect("CREATE TABLE avec une colonne vector(3) réussit dans le schéma neuf");

            let schema: String = db
                .query_one_raw(Statement::from_string(
                    db.get_database_backend(),
                    "SELECT current_schema() AS nom".to_owned(),
                ))
                .await
                .expect("la sonde current_schema() réussit")
                .expect("current_schema() rend une valeur")
                .try_get::<String>("", "nom")
                .expect("current_schema() est une chaîne");
            assert!(
                schema.starts_with("t_"),
                "le schéma courant est un schéma de test neuf : {schema}"
            );
            assert!(
                table_dans_schema_courant(&db).await,
                "la table probe_vector vit dans le schéma neuf"
            );

            // Une SECONDE base pg_db ne voit pas la table : ni par la sonde sur son schéma
            // courant, ni par résolution dans son search_path.
            let second = pg_db().await;
            assert!(
                !table_dans_schema_courant(&second).await,
                "la table du premier schéma est invisible de la seconde base"
            );
            let resolu = second.execute_unprepared("SELECT emb FROM probe_vector").await;
            assert!(
                resolu.is_err(),
                "probe_vector ne se résout pas dans le search_path de la seconde base"
            );
        }
    }

    /// Scenario « le fournisseur scripté est déterministe et pilotable » : dimension 3, un
    /// texte programmé `Rejected`, porte fermée. Le signal d'entrée arrive, rien ne rend
    /// avant l'ouverture (mesure : la tâche n'est pas finie après une attente bornée), puis
    /// `Rejected` pour le lot contenant ce texte ; des vecteurs identiques pour des textes
    /// identiques ailleurs ; les lots reçus sont enregistrés.
    #[tokio::test]
    async fn le_fournisseur_scripte_est_deterministe_et_pilotable() {
        let (fournisseur, porte) = ScriptedProvider::nouveau("scripte", 3)
            .avec_comportement("interdit", Comportement::Rejected)
            .avec_porte();
        let fournisseur = Arc::new(fournisseur);

        let lot: Vec<String> = vec!["alpha".to_string(), "interdit".to_string()];
        let tache = {
            let fournisseur = Arc::clone(&fournisseur);
            let lot = lot.clone();
            tokio::spawn(async move { fournisseur.embed(&lot).await })
        };

        // le signal d'entrée dans l'appel arrive
        timeout(Duration::from_secs(5), porte.attend_entree())
            .await
            .expect("le signal d'entrée dans l'appel doit arriver");

        // rien ne rend tant que la porte est fermée
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !tache.is_finished(),
            "rien ne doit rendre tant que la porte est fermée"
        );

        // ouverture → Rejected pour le lot contenant le texte programmé
        porte.ouvre();
        let rendu = timeout(Duration::from_secs(5), tache)
            .await
            .expect("la tâche rend après l'ouverture de la porte")
            .expect("la tâche ne panique pas");
        assert_eq!(
            rendu.map(|_| ()),
            Err(ProviderError::Rejected),
            "le lot contenant le texte programmé Rejected est rejeté"
        );

        // des vecteurs identiques pour des textes identiques ailleurs
        let autres: Vec<String> = vec!["alpha".to_string(), "beta".to_string()];
        let premier = fournisseur
            .embed(&autres)
            .await
            .expect("un lot sans texte programmé rend des vecteurs");
        let second = fournisseur
            .embed(&autres)
            .await
            .expect("le même lot rejoué rend la même chose");
        assert_eq!(
            premier, second,
            "des vecteurs identiques pour des textes identiques"
        );
        assert_eq!(premier.len(), autres.len(), "un vecteur par texte");
        for vecteur in &premier {
            assert_eq!(vecteur.vector.len(), 3, "la dimension choisie est tenue");
            assert!(
                !vecteur.truncated,
                "aucun texte de ce lot n'est programmé truncated"
            );
        }
        let alpha = premier.first().expect("un premier vecteur");
        let beta = premier.get(1).expect("un second vecteur");
        assert_ne!(
            alpha.vector, beta.vector,
            "deux textes différents donnent des vecteurs différents"
        );

        // les lots reçus sont enregistrés, dans l'ordre
        let appels = fournisseur.appels();
        assert_eq!(appels.len(), 3, "les trois lots reçus sont enregistrés");
        assert_eq!(
            appels.first().expect("un premier lot"),
            &lot,
            "le premier lot enregistré est celui passé à la tâche suspendue"
        );
        assert_eq!(
            appels.get(1).expect("un second lot"),
            appels.get(2).expect("un troisième lot"),
            "les deux lots suivants, identiques, sont enregistrés tels quels"
        );
    }

    /// Scenario « le refus prime sur la panne » : un texte programmé `Rejected` et un autre
    /// `Unavailable`. `embed` reçoit les deux dans un ordre puis dans l'autre, puis le second
    /// seul : `Rejected`, `Rejected`, puis `Unavailable`.
    #[tokio::test]
    async fn le_refus_prime_sur_la_panne() {
        let fournisseur = ScriptedProvider::nouveau("scripte", 3)
            .avec_comportement("refuse", Comportement::Rejected)
            .avec_comportement("panne", Comportement::Unavailable);

        let premier = fournisseur
            .embed(&["refuse".to_string(), "panne".to_string()])
            .await;
        assert_eq!(
            premier.map(|_| ()),
            Err(ProviderError::Rejected),
            "le refus prime sur la panne, quel que soit l'ordre"
        );

        let second = fournisseur
            .embed(&["panne".to_string(), "refuse".to_string()])
            .await;
        assert_eq!(
            second.map(|_| ()),
            Err(ProviderError::Rejected),
            "le refus prime sur la panne, quel que soit l'ordre"
        );

        let seul = fournisseur.embed(&["panne".to_string()]).await;
        assert_eq!(
            seul.map(|_| ()),
            Err(ProviderError::Unavailable),
            "le texte seul rend la panne"
        );
    }
}
