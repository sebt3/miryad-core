//! Index sémantiques des Memory (features `lymaille` et `embedding`) — contrat porté par
//! `./semantic.sdd` (DSD `miryad-core/memoire-semantique`, `FR-3`, `FR-4`, `FR-6`, `OI-12`).
//!
//! Phase test-first de la case S4 : squelette de `MemoryIndex` et tests du banc d'abord.

use std::collections::HashMap;
use std::num::NonZeroUsize;

use ::lymaille::MemoryLevel;
use ::lymaille::SemanticSearch;
use ::lymaille::SemanticSearchError;
use sea_orm::Condition;
use sea_orm::ConnectionTrait as _;
use sea_orm::DatabaseConnection;
use sea_orm::DbErr;
use sea_orm::sea_query::Alias;
use sea_orm::sea_query::Expr;
use sea_orm::sea_query::ExprTrait as _;
use sea_orm::sea_query::Query;
use vynil_core::rt::block_on;

use crate::embedding::config::EmbeddingService;
use crate::embedding::reconcile::reconcile_scope;
use crate::embedding::search::MAX_SEARCH_LIMIT;
use crate::embedding::search::SearchParams;
use crate::embedding::search::validate;
use crate::embedding::search::vector_ids;
use crate::lymaille::store::vector::MEMORIES_TABLE;

/// Texte fixe de l'erreur de recherche sémantique indisponible (`./semantic.sdd`, `Exposes`).
pub(crate) const SEARCH_UNAVAILABLE: &str = "semantic search unavailable";

/// Texte fixe de l'erreur d'une requête invalide (`./semantic.sdd`, `Raises`).
const REQUETE_INVALIDE: &str = "invalid query";

/// Plafond de lignes réconciliées par une recherche (`./semantic.sdd`, `Exposes`, `OI-12`).
pub(crate) const SCOPE_RECONCILE_MAX: u64 = 50;

/// Index sémantique d'une portée de Memory (`./semantic.sdd`, `Exposes`).
#[allow(dead_code)] // ./natives.sdd, case S6 : consommateur attendu (la recherche des Memory par l'agent).
pub(crate) struct MemoryIndex {
    service: EmbeddingService,
    subject: String,
    level: MemoryLevel,
    reference: String,
}

#[allow(dead_code)] // ./natives.sdd, case S6 : consommateur attendu (la recherche des Memory par l'agent).
impl MemoryIndex {
    /// Index de la portée (`subject`, `level`, `reference`) sur le service d'embedding.
    pub(crate) fn new(
        service: EmbeddingService,
        subject: String,
        level: MemoryLevel,
        reference: String,
    ) -> Self {
        Self {
            service,
            subject,
            level,
            reference,
        }
    }
}

#[allow(dead_code)] // ./natives.sdd, case S6 : consommateur attendu (la recherche des Memory par l'agent).
impl MemoryIndex {
    /// Condition de la portée : égalités sur `subject`, `level` et `reference`.
    fn condition(&self) -> Condition {
        Condition::all()
            .add(Expr::col(Alias::new("subject")).eq(self.subject.as_str()))
            .add(Expr::col(Alias::new("level")).eq(self.level.as_str()))
            .add(Expr::col(Alias::new("reference")).eq(self.reference.as_str()))
    }

    /// Portée de la réconciliation : les mêmes égalités, en noms de colonnes statiques.
    fn portee(&self) -> Vec<(&'static str, String)> {
        vec![
            ("subject", self.subject.clone()),
            ("level", self.level.as_str().to_owned()),
            ("reference", self.reference.clone()),
        ]
    }
}

#[allow(dead_code)] // ./natives.sdd, case S6 : consommateur attendu (la recherche des Memory par l'agent) ; cette impl rend vivants `search` et ses appels.
impl SemanticSearch for MemoryIndex {
    /// Recherche de la portée, dans cet ordre (`./semantic.sdd`, `Must`) : validation de la
    /// requête, réconciliation de la portée (une panne ne l'empêche pas), voie vectorielle
    /// seule sous la même portée (aucun repli par mot-clé), relecture des `memory_id` sous la
    /// même portée, score `1 − distance / 2`.
    fn search(&self, query: &str, limit: NonZeroUsize) -> Result<Vec<(f64, String)>, SemanticSearchError> {
        let limite = Ord::min(
            u64::try_from(limit.get()).unwrap_or(MAX_SEARCH_LIMIT),
            MAX_SEARCH_LIMIT,
        );
        let valide = validate(SearchParams {
            query: query.to_owned(),
            limit: Some(limite),
            max_distance: None,
        })
        .map_err(|_| SemanticSearchError::new(REQUETE_INVALIDE))?;
        let Some(cible) = self.service.target(MEMORIES_TABLE) else {
            tracing::warn!(
                table = MEMORIES_TABLE,
                categorie = "cible_absente",
                "recherche des Memory indisponible"
            );
            return Err(SemanticSearchError::new(SEARCH_UNAVAILABLE));
        };

        // Réconciliation de la portée (`DEC-14`, `OI-12`) : une panne est tracée sans contenu et
        // la recherche continue.
        match block_on(reconcile_scope(
            &self.service,
            MEMORIES_TABLE,
            &self.portee(),
            SCOPE_RECONCILE_MAX,
        )) {
            Ok(Ok(rapport)) if rapport.claimed >= SCOPE_RECONCILE_MAX => {
                tracing::warn!(
                    table = MEMORIES_TABLE,
                    categorie = "reste_en_attente",
                    "portée : des lignes restent à vectoriser, le step planifié les rattrape"
                );
            }
            Ok(Ok(_)) => {}
            Ok(Err(_)) | Err(_) => {
                tracing::warn!(
                    table = MEMORIES_TABLE,
                    categorie = "reconciliation_en_echec",
                    "portée : réconciliation en échec, la recherche continue"
                );
            }
        }

        let trouves = match block_on(vector_ids::<i64>(&self.service, cible, self.condition(), &valide)) {
            Ok(Ok(Some(trouves))) => trouves,
            Ok(Ok(None)) => {
                tracing::warn!(
                    table = MEMORIES_TABLE,
                    categorie = "voie_vectorielle_indisponible",
                    "recherche des Memory indisponible"
                );
                return Err(SemanticSearchError::new(SEARCH_UNAVAILABLE));
            }
            Ok(Err(_)) | Err(_) => {
                tracing::warn!(
                    table = MEMORIES_TABLE,
                    categorie = "base",
                    "recherche des Memory en échec"
                );
                return Err(SemanticSearchError::new(SEARCH_UNAVAILABLE));
            }
        };
        if let Ok(Ok(resultats)) = block_on(relire(self.service.db(), self.condition(), &trouves)) {
            Ok(resultats)
        } else {
            tracing::warn!(
                table = MEMORIES_TABLE,
                categorie = "relecture",
                "recherche des Memory en échec"
            );
            Err(SemanticSearchError::new(SEARCH_UNAVAILABLE))
        }
    }
}

/// Relit le `memory_id` des `vector_id` trouvés, sous la même `condition`, et rend
/// `(score, memory_id)` dans l'ordre des distances ; une Memory disparue est omise.
async fn relire(
    db: &DatabaseConnection,
    condition: Condition,
    trouves: &[(i64, f64)],
) -> Result<Vec<(f64, String)>, DbErr> {
    if trouves.is_empty() {
        return Ok(Vec::new());
    }
    let select = Query::select()
        .columns([Alias::new("vector_id"), Alias::new("memory_id")])
        .from(Alias::new(MEMORIES_TABLE))
        .cond_where(condition)
        .and_where(Expr::col(Alias::new("vector_id")).is_in(trouves.iter().map(|(id, _)| *id)))
        .to_owned();
    let mut par_id = HashMap::new();
    for ligne in db.query_all(&select).await? {
        let id: i64 = ligne.try_get("", "vector_id")?;
        let memory_id: String = ligne.try_get("", "memory_id")?;
        par_id.insert(id, memory_id);
    }
    Ok(trouves
        .iter()
        .filter_map(|(id, distance)| {
            par_id
                .get(id)
                .map(|memory_id| (1.0 - distance / 2.0, memory_id.clone()))
        })
        .collect())
}

#[cfg(test)]
mod tests {
    /// Tests exigeant PostgreSQL + pgvector : `banc_pg`, `#[ignore]` sans banc. Banc :
    /// `MIRYAD_TEST_PG_URL=… cargo test --all-features -- --ignored banc_pg`.
    mod banc_pg {
        use super::super::MemoryIndex;
        use super::super::SEARCH_UNAVAILABLE;
        use crate::embedding::config::EmbeddingService;
        use crate::embedding::provider::ProviderError;
        use crate::embedding::reconcile::reconcile;
        use crate::embedding::test_support::ScriptedProvider;
        use crate::embedding::test_support::pg_db;
        use crate::lymaille::store::memory::SeaMemoryStore;
        use crate::lymaille::store::vector::register_lymaille_memories;
        use crate::migration::Migrator;
        use ::lymaille::Memory;
        use ::lymaille::MemoryLevel;
        use ::lymaille::MemoryScope;
        use ::lymaille::MemoryStore as _;
        use ::lymaille::SemanticSearch as _;
        use ::lymaille::SessionId;
        use ::lymaille::memory_embedding_text;
        use sea_orm::ConnectionTrait as _;
        use sea_orm::DatabaseConnection;
        use sea_orm_migration::MigratorTrait as _;
        use std::num::NonZeroUsize;
        use std::sync::Arc;

        /// Base du banc : les tables de la crate, migrées par le migrateur central.
        async fn base() -> DatabaseConnection {
            let db = pg_db().await;
            Migrator::up(&db, None)
                .await
                .expect("les tables de la crate se posent sur le banc");
            db
        }

        /// Service d'embedding sur `db` avec le fournisseur `fournisseur` et les Memory inscrites.
        fn service(db: &DatabaseConnection, fournisseur: Arc<ScriptedProvider>) -> EmbeddingService {
            register_lymaille_memories(
                EmbeddingService::new(db.clone())
                    .expect("le service d'embedding se monte")
                    .with_provider(fournisseur)
                    .expect("le fournisseur se monte"),
            )
            .expect("les Memory s'inscrivent")
        }

        /// Requête commune des scénarios : son vecteur est fixé par le fournisseur scripté.
        const REQUETE: &str = "requête";

        /// Scenario « la recherche reste dans sa portée » : des Memory d'`alice` (utilisateur
        /// `alpha`, niveau session `s1`) et de `bob` (utilisateur `alpha`) ; la plus proche de
        /// la requête est celle de `bob`. L'index utilisateur d'`alice` ne rend que ses Memory
        /// utilisateur, par score décroissant.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn la_recherche_reste_dans_sa_portee() {
            let db = base().await;
            let alice = SeaMemoryStore::new(db.clone(), "alice".to_string());
            let bob = SeaMemoryStore::new(db.clone(), "bob".to_string());
            let session = SessionId::new("s1").expect("un identifiant de session non vide");
            let a_proche =
                Memory::new("a-proche", "titre a proche", "corps a proche").expect("une Memory valide");
            let a_loin = Memory::new("a-loin", "titre a loin", "corps a loin").expect("une Memory valide");
            let a_session =
                Memory::new("a-session", "titre a session", "corps a session").expect("une Memory valide");
            let b_proche =
                Memory::new("b-proche", "titre b proche", "corps b proche").expect("une Memory valide");
            alice
                .put(&MemoryScope::user("alpha"), &a_proche)
                .await
                .expect("la Memory d'alice s'écrit");
            alice
                .put(&MemoryScope::user("alpha"), &a_loin)
                .await
                .expect("la Memory d'alice s'écrit");
            alice
                .put(&MemoryScope::session(&session), &a_session)
                .await
                .expect("la Memory de session d'alice s'écrit");
            bob.put(&MemoryScope::user("alpha"), &b_proche)
                .await
                .expect("la Memory de bob s'écrit");

            let fournisseur = Arc::new(
                ScriptedProvider::nouveau("m1", 3)
                    .avec_vecteur(REQUETE, vec![1.0, 0.0, 0.0])
                    .avec_vecteur(&memory_embedding_text(&a_proche), vec![1.0, 0.2, 0.0])
                    .avec_vecteur(&memory_embedding_text(&a_loin), vec![0.0, 1.0, 0.0])
                    .avec_vecteur(&memory_embedding_text(&a_session), vec![1.0, 0.0, 0.0])
                    .avec_vecteur(&memory_embedding_text(&b_proche), vec![1.0, 0.05, 0.0]),
            );
            let service = service(&db, fournisseur);
            // Toutes les Memory sont vectorisées : seule la portée décide de ce qui revient.
            let rapport = reconcile(&service).await.expect("la vectorisation réussit");
            assert_eq!(rapport.embedded, 4, "les quatre Memory sont vectorisées");

            let index = MemoryIndex::new(
                service.clone(),
                "alice".to_string(),
                MemoryLevel::User,
                "alpha".to_string(),
            );
            let rendu = index
                .search(REQUETE, NonZeroUsize::new(10).expect("une limite non nulle"))
                .expect("la recherche de la portée réussit");
            let identifiants: Vec<&str> = rendu.iter().map(|(_, id)| id.as_str()).collect();
            assert_eq!(
                identifiants,
                vec!["a-proche", "a-loin"],
                "seules les Memory utilisateur d'alice, par score décroissant"
            );
            assert!(
                rendu.windows(2).all(|pair| pair[0].0 >= pair[1].0),
                "scores décroissants : {rendu:?}"
            );
        }

        /// Scenario « une Memory écrite est trouvée aussitôt » : une Memory utilisateur d'`alice`
        /// écrite à l'instant, non vectorisée, aucun step n'a tourné ; la recherche de sa portée
        /// la trouve.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn une_memory_ecrite_est_trouvee_aussitot() {
            let db = base().await;
            let alice = SeaMemoryStore::new(db.clone(), "alice".to_string());
            let neuve = Memory::new("neuve", "sujet neuf", "corps neuf").expect("une Memory valide");
            alice
                .put(&MemoryScope::user("alpha"), &neuve)
                .await
                .expect("la Memory d'alice s'écrit");

            let fournisseur = Arc::new(
                ScriptedProvider::nouveau("m1", 3)
                    .avec_vecteur(REQUETE, vec![1.0, 0.0, 0.0])
                    .avec_vecteur(&memory_embedding_text(&neuve), vec![1.0, 0.0, 0.0]),
            );
            let service = service(&db, Arc::clone(&fournisseur));
            assert!(
                fournisseur.appels().is_empty(),
                "aucun step n'a tourné : le fournisseur n'a rien reçu"
            );

            let index = MemoryIndex::new(
                service,
                "alice".to_string(),
                MemoryLevel::User,
                "alpha".to_string(),
            );
            let rendu = index
                .search(REQUETE, NonZeroUsize::new(10).expect("une limite non nulle"))
                .expect("la recherche réussit");
            let identifiants: Vec<&str> = rendu.iter().map(|(_, id)| id.as_str()).collect();
            assert_eq!(
                identifiants,
                vec!["neuve"],
                "la Memory écrite à l'instant est trouvée"
            );
        }

        /// Must « une panne de réconciliation n'empêche pas la recherche » : une Memory d'`alice`
        /// est vectorisée par une réconciliation complète, une seconde est écrite ensuite (non
        /// vectorisée). La réconciliation de la portée échoue : la colonne `embedding_claimed_until`
        /// que sa réservation lit est retirée (une erreur de base, seule voie où `reconcile_scope`
        /// rend `Err`). La recherche rend quand même la Memory déjà indexée.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn une_panne_de_reconciliation_n_empeche_pas_la_recherche() {
            let db = base().await;
            let alice = SeaMemoryStore::new(db.clone(), "alice".to_string());
            let indexee =
                Memory::new("indexee", "titre indexee", "corps indexee").expect("une Memory valide");
            alice
                .put(&MemoryScope::user("alpha"), &indexee)
                .await
                .expect("la Memory indexée s'écrit");

            let fournisseur = Arc::new(
                ScriptedProvider::nouveau("m1", 3)
                    .avec_vecteur(REQUETE, vec![1.0, 0.0, 0.0])
                    .avec_vecteur(&memory_embedding_text(&indexee), vec![1.0, 0.0, 0.0]),
            );
            let service = service(&db, fournisseur);
            let rapport = reconcile(&service)
                .await
                .expect("la vectorisation initiale réussit");
            assert_eq!(rapport.embedded, 1, "la Memory indexée est vectorisée");

            let ajoutee =
                Memory::new("ajoutee", "titre ajoutee", "corps ajoutee").expect("une Memory valide");
            alice
                .put(&MemoryScope::user("alpha"), &ajoutee)
                .await
                .expect("la Memory ajoutée s'écrit");
            db.execute_unprepared("ALTER TABLE miryad_lymaille_memories DROP COLUMN embedding_claimed_until")
                .await
                .expect("la colonne de bail se retire pour provoquer la panne");

            let index = MemoryIndex::new(
                service,
                "alice".to_string(),
                MemoryLevel::User,
                "alpha".to_string(),
            );
            let rendu = index
                .search(REQUETE, NonZeroUsize::new(10).expect("une limite non nulle"))
                .expect("la panne de réconciliation n'empêche pas la recherche");
            let identifiants: Vec<&str> = rendu.iter().map(|(_, id)| id.as_str()).collect();
            assert_eq!(identifiants, vec!["indexee"], "la Memory déjà indexée est rendue");
        }

        /// Scenario « un fournisseur en panne échoue sans repli » : fournisseur en panne, une
        /// Memory contient le mot de la requête ; l'erreur est `SEARCH_UNAVAILABLE`, sans la
        /// requête, et aucun résultat par mot-clé n'est rendu.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn un_fournisseur_en_panne_echoue_sans_repli() {
            let db = base().await;
            let alice = SeaMemoryStore::new(db.clone(), "alice".to_string());
            let memoire = Memory::new("canard", "titre canard", "corps canard").expect("une Memory valide");
            alice
                .put(&MemoryScope::user("alpha"), &memoire)
                .await
                .expect("la Memory d'alice s'écrit");

            let fournisseur =
                Arc::new(ScriptedProvider::nouveau("m1", 3).en_panne(ProviderError::Unavailable));
            let service = service(&db, fournisseur);
            let index = MemoryIndex::new(
                service,
                "alice".to_string(),
                MemoryLevel::User,
                "alpha".to_string(),
            );
            let erreur = index
                .search("canard", NonZeroUsize::new(10).expect("une limite non nulle"))
                .expect_err("fournisseur en panne : la recherche échoue");
            assert_eq!(
                erreur.to_string(),
                SEARCH_UNAVAILABLE,
                "le texte fixe, sans repli"
            );
            assert!(
                !erreur.to_string().contains("canard"),
                "l'erreur ne porte pas la requête"
            );
        }
    }
}
