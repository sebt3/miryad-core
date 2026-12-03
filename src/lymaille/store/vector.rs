//! Les Memory comme table vectorisée (feature `embedding`, en plus de `lymaille`) — contrat porté
//! par `./vector.sdd` (DSD `miryad-core/memoire-semantique`, `FR-3`, `DEC-3`).
//!
//! Phase test-first : squelette de cible et d'enregistrement, tests des `Scenario` d'abord.

use std::sync::Arc;

use ::lymaille::Memory;
use ::lymaille::memory_embedding_text;
use async_trait::async_trait;
use sea_orm::ConnectionTrait;
use sea_orm::DatabaseConnection;
use sea_orm::DbErr;
use sea_orm::sea_query::{Alias, Expr, ExprTrait as _, Query};
use serde_json::Value;

use crate::embedding::config::EmbeddingService;
use crate::embedding::error::EmbeddingError;
use crate::embedding::target::Target;

/// Table des Memory vectorisée (`./vector.sdd`, `Must`).
pub(crate) const MEMORIES_TABLE: &str = "miryad_lymaille_memories";

/// Cible de vectorisation des Memory (`./vector.sdd`, `Exposes`).
pub(crate) struct MemoryTarget {
    /// Colonnes sources : la seule `memory`.
    source_columns: Vec<String>,
}

impl MemoryTarget {
    /// Cible de la table des Memory, colonne source `memory`.
    fn new() -> Self {
        Self {
            source_columns: vec!["memory".to_string()],
        }
    }
}

#[async_trait]
impl Target for MemoryTarget {
    fn table(&self) -> &str {
        MEMORIES_TABLE
    }

    fn id_column(&self) -> &'static str {
        "vector_id"
    }

    fn source_columns(&self) -> &[String] {
        &self.source_columns
    }

    /// Texte de chaque Memory lue par `vector_id` : `memory_embedding_text` sur la `Memory`
    /// désérialisée. Une ligne illisible est omise et tracée sans son contenu (`./vector.sdd`).
    async fn texts(&self, db: &DatabaseConnection, ids: &[i64]) -> Result<Vec<(i64, String)>, DbErr> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let select = Query::select()
            .columns([Alias::new("vector_id"), Alias::new("memory")])
            .from(Alias::new(MEMORIES_TABLE))
            .and_where(Expr::col(Alias::new("vector_id")).is_in(ids.iter().copied()))
            .to_owned();
        let rows = db.query_all(&select).await?;
        let mut textes = Vec::with_capacity(rows.len());
        for row in rows {
            let id: i64 = row.try_get("", "vector_id")?;
            let value: Value = row.try_get("", "memory")?;
            let Ok(memory) = serde_json::from_value::<Memory>(value) else {
                tracing::warn!(
                    vector_id = id,
                    "memory illisible : ligne omise de la vectorisation"
                );
                continue;
            };
            textes.push((id, memory_embedding_text(&memory)));
        }
        Ok(textes)
    }
}

/// Enregistre les Memory sur le service d'embedding (`./vector.sdd`, `Exposes`).
///
/// # Errors
///
/// [`EmbeddingError::InvalidDeclaration`] nommant `table_registered` si la table l'est déjà.
pub fn register_lymaille_memories(service: EmbeddingService) -> Result<EmbeddingService, EmbeddingError> {
    service.register_target(Arc::new(MemoryTarget::new()))
}

#[cfg(test)]
mod tests {
    use super::{MEMORIES_TABLE, MemoryTarget, register_lymaille_memories};
    use crate::embedding::config::EmbeddingService;
    use crate::embedding::error::EmbeddingError;
    use crate::embedding::target::Target;
    use crate::lymaille::store::memory::SeaMemoryStore;
    use ::lymaille::Memory;
    use ::lymaille::MemoryScope;
    use ::lymaille::MemoryStore as _;
    use ::lymaille::memory_embedding_text;
    use sea_orm::ConnectOptions;
    use sea_orm::ConnectionTrait;
    use sea_orm::Database;
    use sea_orm::DatabaseConnection;
    use sea_orm::DbBackend;
    use sea_orm::MockDatabase;
    use sea_orm_migration::SchemaManager;

    /// Base SQLite en mémoire, une seule connexion, migrée par le registre du module `lymaille`.
    /// La migration de vectorisation est un no-op hors PostgreSQL (`./vector_migration.sdd`) :
    /// la colonne `vector_id` que la cible lit est donc posée ici à la main, à l'image de ce que
    /// pose `m20261204_000001_add_lymaille_memory_embedding` sous PostgreSQL.
    async fn base_sqlite_avec_vector_id() -> DatabaseConnection {
        let mut opts = ConnectOptions::new("sqlite::memory:");
        opts.max_connections(1).min_connections(1);
        let db = Database::connect(opts)
            .await
            .expect("base SQLite mémoire ouverte");
        let manager = SchemaManager::new(&db);
        for migration in crate::lymaille::migration::migrations() {
            migration
                .up(&manager)
                .await
                .expect("les migrations lymaille s'appliquent sur SQLite");
        }
        db.execute_unprepared(&format!(
            "ALTER TABLE {MEMORIES_TABLE} ADD COLUMN vector_id INTEGER"
        ))
        .await
        .expect("la colonne vector_id se pose sur la table de test");
        db
    }

    /// Scenario « le texte d'une Memory est celui de lymaille » : deux Memory écrites par le
    /// store, de `vector_id` 1 et 2 ; `texts` avec 1, 2 et 3 rend les deux textes de
    /// `memory_embedding_text`, et rien pour 3.
    #[tokio::test]
    async fn le_texte_d_une_memory_est_celui_de_lymaille() {
        let db = base_sqlite_avec_vector_id().await;
        let store = SeaMemoryStore::new(db.clone(), "alice".to_string());
        let scope = MemoryScope::shared("alpha");
        let premiere = Memory::new("a", "titre a", "corps a").expect("une Memory valide");
        let seconde = Memory::new("b", "titre b", "corps b").expect("une Memory valide");
        store
            .put(&scope, &premiere)
            .await
            .expect("la première Memory s'écrit");
        store
            .put(&scope, &seconde)
            .await
            .expect("la seconde Memory s'écrit");
        db.execute_unprepared(&format!(
            "UPDATE {MEMORIES_TABLE} SET vector_id = 1 WHERE memory_id = 'a'"
        ))
        .await
        .expect("vector_id 1 se pose");
        db.execute_unprepared(&format!(
            "UPDATE {MEMORIES_TABLE} SET vector_id = 2 WHERE memory_id = 'b'"
        ))
        .await
        .expect("vector_id 2 se pose");

        let service = register_lymaille_memories(
            EmbeddingService::new(MockDatabase::new(DbBackend::Postgres).into_connection())
                .expect("le service d'embedding se monte"),
        )
        .expect("la première inscription réussit");
        let target = service
            .target(MEMORIES_TABLE)
            .expect("la cible des Memory est enregistrée");
        let mut got = target
            .texts(&db, &[1, 2, 3])
            .await
            .expect("texts lit les lignes présentes");
        got.sort();
        assert_eq!(
            got,
            vec![
                (1, memory_embedding_text(&premiere)),
                (2, memory_embedding_text(&seconde)),
            ],
            "les deux textes de memory_embedding_text, et rien pour l'identifiant absent"
        );
    }

    /// Scenario « une seconde déclaration est refusée » : un service où les Memory sont déjà
    /// enregistrées refuse la seconde inscription par `InvalidDeclaration("table_registered")`.
    #[test]
    fn une_seconde_declaration_est_refusee() {
        let service = register_lymaille_memories(
            EmbeddingService::new(MockDatabase::new(DbBackend::Postgres).into_connection())
                .expect("le service d'embedding se monte"),
        )
        .expect("la première inscription réussit");
        let err = register_lymaille_memories(service).expect_err("la seconde inscription doit échouer");
        assert_eq!(err, EmbeddingError::InvalidDeclaration("table_registered"));
    }

    /// Must « une ligne illisible est omise » : une ligne dont `memory` n'est pas une `Memory`
    /// valide est omise de `texts`, sans erreur, à côté d'une ligne valide qui reste rendue.
    #[tokio::test]
    async fn une_ligne_illisible_est_omise_sans_erreur() {
        let db = base_sqlite_avec_vector_id().await;
        let store = SeaMemoryStore::new(db.clone(), "alice".to_string());
        let scope = MemoryScope::shared("alpha");
        let valide = Memory::new("a", "titre a", "corps a").expect("une Memory valide");
        store
            .put(&scope, &valide)
            .await
            .expect("la Memory valide s'écrit");
        db.execute_unprepared(&format!(
            "UPDATE {MEMORIES_TABLE} SET vector_id = 1 WHERE memory_id = 'a'"
        ))
        .await
        .expect("vector_id 1 se pose");
        db.execute_unprepared(&format!(
            "INSERT INTO {MEMORIES_TABLE} \
             (subject, level, reference, memory_id, memory, vector_id) \
             VALUES ('alice', 'shared', 'alpha', 'casse', '{{\"autre\":1}}', 2)"
        ))
        .await
        .expect("la ligne illisible se pose");

        let got = MemoryTarget::new()
            .texts(&db, &[1, 2])
            .await
            .expect("texts n'échoue pas sur une ligne illisible");
        assert_eq!(
            got,
            vec![(1, memory_embedding_text(&valide))],
            "la ligne valide est rendue, la ligne illisible est omise"
        );
    }

    /// Tests exigeant PostgreSQL : filtre `banc_pg`, `#[ignore]` sans banc. Banc :
    /// `MIRYAD_TEST_PG_URL=… cargo test --all-features -- --ignored banc_pg`.
    mod banc_pg {
        use super::{MEMORIES_TABLE, register_lymaille_memories};
        use crate::embedding::config::EmbeddingService;
        use crate::embedding::test_support::pg_db;
        use crate::lymaille::store::memory::SeaMemoryStore;
        use ::lymaille::Memory;
        use ::lymaille::MemoryScope;
        use ::lymaille::MemoryStore as _;
        use ::lymaille::memory_embedding_text;
        use sea_orm::ConnectionTrait;
        use sea_orm::DatabaseConnection;
        use sea_orm::Statement;
        use sea_orm_migration::MigratorTrait as _;

        /// `vector_id` attribué à la ligne de `memory_id`.
        async fn vector_id_de(db: &DatabaseConnection, memory_id: &str) -> i64 {
            let row = db
                .query_one_raw(Statement::from_string(
                    db.get_database_backend(),
                    format!("SELECT vector_id FROM {MEMORIES_TABLE} WHERE memory_id = '{memory_id}'"),
                ))
                .await
                .expect("la sonde de vector_id réussit")
                .expect("la ligne existe");
            row.try_get::<i64>("", "vector_id")
                .expect("vector_id est renseigné")
        }

        /// Scenario « de la migration à la cible sous PostgreSQL » : migrateur central, deux
        /// Memory écrites par le store et une ligne `jsonb` qui n'est pas une `Memory` ; la cible
        /// enregistrée rend les deux textes exacts, et omet la ligne illisible et l'identifiant
        /// absent sans erreur.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn de_la_migration_a_la_cible_sous_postgresql() {
            let db = pg_db().await;
            crate::migration::Migrator::up(&db, None)
                .await
                .expect("le migrateur central s'applique sur le banc");
            let store = SeaMemoryStore::new(db.clone(), "alice".to_string());
            let scope = MemoryScope::shared("alpha");
            let a = Memory::new("a", "titre a", "corps a").expect("une Memory valide");
            let b = Memory::new("b", "titre b", "corps b").expect("une Memory valide");
            store.put(&scope, &a).await.expect("la Memory a s'écrit");
            store.put(&scope, &b).await.expect("la Memory b s'écrit");
            db.execute_unprepared(&format!(
                "INSERT INTO {MEMORIES_TABLE} \
                 (subject, level, reference, memory_id, memory) \
                 VALUES ('alice', 'shared', 'alpha', 'casse', '{{\"autre\":1}}'::jsonb)"
            ))
            .await
            .expect("la ligne illisible se pose en jsonb");

            let id_a = vector_id_de(&db, "a").await;
            let id_b = vector_id_de(&db, "b").await;
            let id_casse = vector_id_de(&db, "casse").await;
            assert!(
                id_a != id_b && id_a != id_casse && id_b != id_casse,
                "les vector_id sont attribués, uniques : {id_a}, {id_b}, {id_casse}"
            );

            let service = register_lymaille_memories(
                EmbeddingService::new(db.clone()).expect("le service d'embedding se monte"),
            )
            .expect("l'inscription réussit");
            let target = service
                .target(MEMORIES_TABLE)
                .expect("la cible des Memory est enregistrée");
            let mut got = target
                .texts(&db, &[id_a, id_b, id_casse, 999_999])
                .await
                .expect("texts n'échoue pas sur le banc");
            got.sort();
            let mut attendu = vec![
                (id_a, memory_embedding_text(&a)),
                (id_b, memory_embedding_text(&b)),
            ];
            attendu.sort();
            assert_eq!(
                got, attendu,
                "les deux textes exacts ; la ligne illisible et l'identifiant absent sont omis"
            );
        }
    }
}
