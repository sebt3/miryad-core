//! Colonnes et déclencheur d'une table vectorisée (`./migration.sdd`, DSD
//! `miryad-core/embedding`, `FR-2`, `DEC-1`, `DEC-2`, `DEC-4`, `DEC-6`, `DEC-7`).
//!
//! Les deux helpers que les migrations de l'application (et celle des flux,
//! `../feeds/vector_migration.sdd`) appellent pour rendre une table vectorisable :
//! `add_embedding_columns` pose les sept colonnes de la crate, la fonction plpgsql de péremption
//! et le déclencheur `BEFORE UPDATE` sur les colonnes sources ; `drop_embedding_columns` les
//! défait, dans l'ordre inverse, sans jamais toucher à l'extension `vector`.
//!
//! Les types et fonctions de `pgvector` ne sont pas qualifiés : le schéma de l'extension doit
//! être dans le `search_path` de la connexion appelante, et la création de `vector` par
//! `CREATE EXTENSION` exige un super-utilisateur.

use sea_orm::ConnectionTrait;
use sea_orm::DbBackend;
use sea_orm::DbErr;
use sea_orm::Statement;

use crate::embedding::error::EmbeddingError;
use crate::embedding::source::check_column_name;
use crate::embedding::source::check_table_name;

/// Les sept colonnes posées par `add_embedding_columns`, dans l'ordre du contrat
/// (`./migration.sdd`, `Must`) : types `pgvector` non qualifiés, défauts obligatoires —
/// l'application insère sans connaître ces colonnes.
const COLUMN_DEFS: &str = "ADD COLUMN \"embedding\" vector, \
                           ADD COLUMN \"embedding_model\" text, \
                           ADD COLUMN \"embedded_at\" timestamptz, \
                           ADD COLUMN \"embedding_revision\" bigint NOT NULL DEFAULT 0, \
                           ADD COLUMN \"embedding_stale\" boolean NOT NULL DEFAULT true, \
                           ADD COLUMN \"embedding_attempts\" integer NOT NULL DEFAULT 0, \
                           ADD COLUMN \"embedding_claimed_until\" timestamptz";

/// Les mêmes sept colonnes en vue de `DROP COLUMN`.
const COLUMN_DROPS: &str = "DROP COLUMN \"embedding\", DROP COLUMN \"embedding_model\", \
                            DROP COLUMN \"embedded_at\", DROP COLUMN \"embedding_revision\", \
                            DROP COLUMN \"embedding_stale\", DROP COLUMN \"embedding_attempts\", \
                            DROP COLUMN \"embedding_claimed_until\"";

/// Préfixe des noms de fonction et de déclencheur ; la table est bornée à 46 octets par
/// `check_table_name`, les noms complets tiennent en 63 (`../source.sdd`, `Must`).
const HELPER_PREFIX: &str = "miryad_embedding_";

/// Une erreur de déclaration ou d'extension rendue en `DbErr::Custom` portant le `Display` de
/// l'`EmbeddingError` (`./migration.sdd`, `Must`).
fn custom(err: &EmbeddingError) -> DbErr {
    DbErr::Custom(err.to_string())
}

/// Identifiant validé par `check_table_name`/`check_column_name`, donc interpolable entre
/// guillemets doubles (`./migration.sdd`, `Must`).
fn quote(name: &str) -> String {
    format!("\"{name}\"")
}

/// Garde commune aux deux helpers, avant toute requête : noms sûrs et base PostgreSQL
/// (`./migration.sdd`, `Must`).
fn guard<C: ConnectionTrait>(db: &C, table: &str) -> Result<(), DbErr> {
    check_table_name(table).map_err(|err| custom(&err))?;
    if db.get_database_backend() == DbBackend::Postgres {
        Ok(())
    } else {
        Err(custom(&EmbeddingError::ExtensionUnavailable))
    }
}

/// Rend une table vectorisable : ajoute les sept colonnes de la crate, crée la fonction
/// `miryad_embedding_<table>()` et le déclencheur `BEFORE UPDATE` périmant la ligne quand une
/// colonne source change (`./migration.sdd`, `Must`). Aucun index n'est posé ; `vector` ne
/// porte aucune dimension (`DEC-4`).
///
/// Les noms sont des noms **littéraux** écrits dans la migration appelante, jamais lus d'une
/// déclaration d'entité : une migration committée ne doit pas changer de sens quand la
/// déclaration change (`./migration.sdd`, `Accepts`).
///
/// # Exemple d'appel depuis `MigrationTrait::up`
///
/// ```text
/// async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
///     add_embedding_columns(manager.get_connection(), "articles", &["title", "body"]).await
/// }
/// ```
///
/// # Errors
///
/// [`DbErr::Custom`] portant le `Display` d'`EmbeddingError::InvalidDeclaration`
/// (`MRD-EMBEDDING-001`) si la table ou une colonne source n'est pas une identité SQL sûre ou
/// s'il n'y a aucune colonne, avant toute requête. [`DbErr::Custom`] portant `MRD-EMBEDDING-004`
/// si la base n'est pas PostgreSQL (sans requête), si `CREATE EXTENSION vector` échoue, ou si
/// le type `vector` n'est pas visible du `search_path`. Tout autre `DbErr` vient de la base.
pub async fn add_embedding_columns<C: ConnectionTrait>(
    db: &C,
    table: &str,
    source_columns: &[&str],
) -> Result<(), DbErr> {
    // Garde avant toute requête : noms sûrs, au moins une colonne, base PostgreSQL.
    guard(db, table)?;
    if source_columns.is_empty() {
        return Err(custom(&EmbeddingError::InvalidDeclaration("columns")));
    }
    for column in source_columns {
        check_column_name(column).map_err(|err| custom(&err))?;
    }
    // 1. L'extension si elle manque (le `vector` du banc vit dans `public` : la création est
    // alors un pas de côté). Son échec — comme une base où le type n'est pas visible — rend
    // 004 (`Must`).
    let installee = db
        .query_one_raw(Statement::from_string(
            db.get_database_backend(),
            "SELECT 1 FROM pg_extension WHERE extname = 'vector'".to_owned(),
        ))
        .await
        .map_err(|_| custom(&EmbeddingError::ExtensionUnavailable))?
        .is_some();
    if !installee {
        db.execute_unprepared("CREATE EXTENSION IF NOT EXISTS vector")
            .await
            .map_err(|_| custom(&EmbeddingError::ExtensionUnavailable))?;
    }
    // 2. Le type doit être visible du `search_path` courant, sinon les colonnes et la fonction
    // serait des SQL invalides : 004 typé plutôt qu'une erreur de syntaxe brute.
    let visible = db
        .query_one_raw(Statement::from_string(
            db.get_database_backend(),
            "SELECT to_regtype('vector') IS NOT NULL AS visible".to_owned(),
        ))
        .await
        .map_err(|_| custom(&EmbeddingError::ExtensionUnavailable))?
        .is_some_and(|row| row.try_get::<bool>("", "visible").unwrap_or(false));
    if !visible {
        return Err(custom(&EmbeddingError::ExtensionUnavailable));
    }
    let helper = quote(&format!("{HELPER_PREFIX}{table}"));
    let table = quote(table);
    // 3. Les sept colonnes, `vector` sans dimension (`DEC-4`).
    db.execute_unprepared(&format!("ALTER TABLE {table} {COLUMN_DEFS}"))
        .await?;
    // 4. La fonction de péremption : révision + 1, périmée, essais remis à zéro, bail libéré.
    db.execute_unprepared(&format!(
        "CREATE FUNCTION {helper}() RETURNS trigger LANGUAGE plpgsql AS $miryad$ \
         BEGIN \
             NEW.\"embedding_revision\" := OLD.\"embedding_revision\" + 1; \
             NEW.\"embedding_stale\" := true; \
             NEW.\"embedding_attempts\" := 0; \
             NEW.\"embedding_claimed_until\" := NULL; \
             RETURN NEW; \
         END \
         $miryad$"
    ))
    .await?;
    // 5. Le déclencheur, sur les colonnes sources et elles seules (`DEC-6`).
    let when = source_columns
        .iter()
        .map(|column| {
            let column = quote(column);
            format!("OLD.{column} IS DISTINCT FROM NEW.{column}")
        })
        .collect::<Vec<_>>()
        .join(" OR ");
    db.execute_unprepared(&format!(
        "CREATE TRIGGER {helper} BEFORE UPDATE ON {table} FOR EACH ROW \
         WHEN ({when}) EXECUTE FUNCTION {helper}()"
    ))
    .await
    .map(|_| ())
}

/// Défait `add_embedding_columns` : déclencheur, fonction, puis les sept colonnes, dans cet
/// ordre ; l'extension `vector` n'est jamais supprimée (`./migration.sdd`, `Must`).
///
/// Ni `add_embedding_columns` ni la présente fonction ne sont idempotentes : la seconde
/// application rend un `DbErr` de la base, comme les migrations de la crate.
///
/// Les noms sont des noms **littéraux** écrits dans la migration appelante (`Accepts`).
///
/// # Errors
///
/// [`DbErr::Custom`] portant le `Display` d'`EmbeddingError::InvalidDeclaration`
/// (`MRD-EMBEDDING-001`) si la table n'est pas une identité SQL sûre, avant toute requête ;
/// [`DbErr::Custom`] portant `MRD-EMBEDDING-004` si la base n'est pas PostgreSQL (sans
/// requête). Tout autre `DbErr` vient de la base (objet absent, colonnes inconnues).
pub async fn drop_embedding_columns<C: ConnectionTrait>(db: &C, table: &str) -> Result<(), DbErr> {
    // Garde avant toute requête ; non idempotent, comme add (`Must`).
    guard(db, table)?;
    let helper = quote(&format!("{HELPER_PREFIX}{table}"));
    let table = quote(table);
    db.execute_unprepared(&format!("DROP TRIGGER {helper} ON {table}"))
        .await?;
    db.execute_unprepared(&format!("DROP FUNCTION {helper}()"))
        .await?;
    // L'extension `vector` n'est jamais supprimée : elle est partagée.
    db.execute_unprepared(&format!("ALTER TABLE {table} {COLUMN_DROPS}"))
        .await
        .map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::add_embedding_columns;
    use super::drop_embedding_columns;
    use sea_orm::DbBackend;
    use sea_orm::DbErr;
    use sea_orm::MockDatabase;

    /// Scenario « un nom invalide n'atteint pas la base » : les deux helpers, appelés sur un
    /// `MockDatabase` PostgreSQL sans attente avec une table hostile, une colonne hostile puis
    /// aucune colonne, rendent `DbErr::Custom` portant le Display d'`InvalidDeclaration`
    /// (`MRD-EMBEDDING-001`) à chaque fois, et aucune requête n'atteint la base (journal de
    /// transactions vide).
    #[tokio::test]
    async fn scenario_un_nom_invalide_n_atteint_pas_la_base() {
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let hostile = "a\"; drop table x; --";
        let outcomes: Vec<(&str, Result<(), DbErr>)> = vec![
            (
                "table hostile (add)",
                add_embedding_columns(&db, hostile, &["title"]).await,
            ),
            (
                "colonne hostile (add)",
                add_embedding_columns(&db, "notes", &[hostile]).await,
            ),
            (
                "aucune colonne (add)",
                add_embedding_columns(&db, "notes", &[]).await,
            ),
            ("table hostile (drop)", drop_embedding_columns(&db, hostile).await),
        ];
        for (case, outcome) in &outcomes {
            match outcome {
                Err(DbErr::Custom(message)) => assert!(
                    message.contains("MRD-EMBEDDING-001"),
                    "cas {case} : le Custom doit porter le Display d'InvalidDeclaration : {message}"
                ),
                other => panic!("cas {case} : un DbErr::Custom portant 001 était attendu, rendu : {other:?}"),
            }
        }
        assert!(
            db.into_transaction_log().is_empty(),
            "aucune requête ne doit atteindre la base"
        );
    }

    /// Scenario « une base non PostgreSQL est refusée » : sur une base SQLite réelle en
    /// mémoire, les deux helpers rendent `DbErr::Custom` portant `MRD-EMBEDDING-004` sans
    /// requête ni modification.
    #[tokio::test]
    async fn scenario_une_base_non_postgresql_est_refusee() {
        let db = sea_orm::Database::connect("sqlite::memory:")
            .await
            .expect("une base SQLite en mémoire doit se connecter");
        let outcomes: Vec<(&str, Result<(), DbErr>)> = vec![
            ("add", add_embedding_columns(&db, "notes", &["title"]).await),
            ("drop", drop_embedding_columns(&db, "notes").await),
        ];
        for (case, outcome) in &outcomes {
            match outcome {
                Err(DbErr::Custom(message)) => assert!(
                    message.contains("MRD-EMBEDDING-004"),
                    "cas {case} : le Custom doit porter MRD-EMBEDDING-004 : {message}"
                ),
                other => panic!("cas {case} : un DbErr::Custom portant 004 était attendu, rendu : {other:?}"),
            }
        }
        // Aucune requête n'a été émise : la base en mémoire est inchangée.
        assert_eq!(db.get_database_backend(), DbBackend::Sqlite);
        db.close()
            .await
            .expect("la fermeture de la connexion SQLite réussit");
    }

    /// Tests exigeant PostgreSQL : convention de `./test_support.sdd`, chaque test son propre
    /// schéma (`pg_db`), filtre `banc_pg`, `#[ignore]` sans banc. Banc :
    /// `MIRYAD_TEST_PG_URL=… cargo test --all-features -- --ignored banc_pg`.
    mod banc_pg {
        use super::super::add_embedding_columns;
        use super::super::drop_embedding_columns;
        use crate::embedding::test_support::pg_db;
        use sea_orm::ConnectOptions;
        use sea_orm::ConnectionTrait;
        use sea_orm::Database;
        use sea_orm::DatabaseConnection;
        use sea_orm::DbErr;
        use sea_orm::Statement;

        /// Table `notes(id, title, body, views)` portant une ligne, puis
        /// `add_embedding_columns` pour `title` et `body`.
        async fn notes_posees() -> DatabaseConnection {
            let db = pg_db().await;
            db.execute_unprepared(
                "CREATE TABLE notes (id integer PRIMARY KEY, title text, body text, views integer)",
            )
            .await
            .expect("la table notes se pose");
            db.execute_unprepared(
                "INSERT INTO notes (id, title, body, views) VALUES (1, 'Titre', 'Corps', 0)",
            )
            .await
            .expect("la ligne se pose");
            add_embedding_columns(&db, "notes", &["title", "body"])
                .await
                .expect("add_embedding_columns réussit sur le banc");
            db
        }

        /// Les colonnes de la crate présentes sur `notes`, dans l'ordre de nom :
        /// `(nom, udt_name, est_nullable, défaut serveur ou "")`.
        async fn colonnes_crate(db: &DatabaseConnection) -> Vec<(String, String, String, String)> {
            let rows = db
                .query_all_raw(Statement::from_string(
                    db.get_database_backend(),
                    "SELECT column_name, udt_name, is_nullable, COALESCE(column_default, '') AS defaut \
                     FROM information_schema.columns \
                     WHERE table_schema = current_schema() AND table_name = 'notes' \
                     AND column_name IN \
                       ('embedding', 'embedding_model', 'embedded_at', 'embedding_revision', \
                        'embedding_stale', 'embedding_attempts', 'embedding_claimed_until') \
                     ORDER BY column_name"
                        .to_owned(),
                ))
                .await
                .expect("la sonde information_schema.columns réussit");
            rows.iter()
                .map(|row| {
                    (
                        row.try_get::<String>("", "column_name")
                            .expect("column_name est une chaîne"),
                        row.try_get::<String>("", "udt_name")
                            .expect("udt_name est une chaîne"),
                        row.try_get::<String>("", "is_nullable")
                            .expect("is_nullable est une chaîne"),
                        row.try_get::<String>("", "defaut")
                            .expect("defaut est une chaîne"),
                    )
                })
                .collect()
        }

        /// Le déclencheur `miryad_embedding_notes` existe-t-il sur une table du schéma courant ?
        /// Sonde filtrée au schéma courant (patron case C5 : sans ce filtre, les objets homonymes
        /// des schémas `t_*` résiduels d'autres tests fausseraient la réponse).
        async fn declencheur_present(db: &DatabaseConnection) -> bool {
            db.query_one_raw(Statement::from_string(
                db.get_database_backend(),
                "SELECT tg.tgname FROM pg_trigger tg \
                 JOIN pg_class c ON c.oid = tg.tgrelid \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = current_schema() AND tg.tgname = 'miryad_embedding_notes' \
                 AND NOT tg.tgisinternal"
                    .to_owned(),
            ))
            .await
            .expect("la sonde pg_trigger réussit")
            .is_some()
        }

        /// La fonction `miryad_embedding_notes()` existe-t-elle dans le schéma courant ?
        async fn fonction_presente(db: &DatabaseConnection) -> bool {
            db.query_one_raw(Statement::from_string(
                db.get_database_backend(),
                "SELECT p.proname FROM pg_proc p \
                 JOIN pg_namespace n ON n.oid = p.pronamespace \
                 WHERE n.nspname = current_schema() AND p.proname = 'miryad_embedding_notes'"
                    .to_owned(),
            ))
            .await
            .expect("la sonde pg_proc réussit")
            .is_some()
        }

        /// Les index de `notes` dans le schéma courant (`pg_indexes`, filtre case C5).
        async fn index_de_notes(db: &DatabaseConnection) -> Vec<String> {
            let rows = db
                .query_all_raw(Statement::from_string(
                    db.get_database_backend(),
                    "SELECT indexname FROM pg_indexes \
                     WHERE schemaname = current_schema() AND tablename = 'notes'"
                        .to_owned(),
                ))
                .await
                .expect("la sonde pg_indexes réussit");
            rows.iter()
                .map(|row| {
                    row.try_get::<String>("", "indexname")
                        .expect("indexname est une chaîne")
                })
                .collect()
        }

        /// État de suivi de la ligne `id` : `(stale, revision, attempts, bail_non_nul,
        /// vecteur_nul)`.
        async fn etat_de_ligne(db: &DatabaseConnection, id: i32) -> (bool, i64, i32, bool, bool) {
            let row = db
                .query_one_raw(Statement::from_string(
                    db.get_database_backend(),
                    format!(
                        "SELECT embedding_stale AS stale, embedding_revision AS revision, \
                         embedding_attempts AS attempts, \
                         embedding_claimed_until IS NOT NULL AS bail, \
                         embedding IS NULL AS vecteur_nul \
                         FROM notes WHERE id = {id}"
                    ),
                ))
                .await
                .expect("la sonde d'état réussit")
                .expect("la ligne existe");
            (
                row.try_get::<bool>("", "stale").expect("stale est un booléen"),
                row.try_get::<i64>("", "revision").expect("revision est un int8"),
                row.try_get::<i32>("", "attempts").expect("attempts est un int4"),
                row.try_get::<bool>("", "bail").expect("bail est un booléen"),
                row.try_get::<bool>("", "vecteur_nul")
                    .expect("vecteur_nul est un booléen"),
            )
        }

        /// Scenario « les colonnes et le déclencheur sont posés puis défaits » : après
        /// `add_embedding_columns` les sept colonnes sont aux types et défauts du contrat, la
        /// ligne est `stale` à vrai et révision 0, le déclencheur et la fonction existent, aucun
        /// index neuf ; après `drop_embedding_columns` plus rien de tout cela et l'extension est
        /// toujours là.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_les_colonnes_et_le_declencheur_sont_poses_puis_defaits() {
            let db = notes_posees().await;
            assert_eq!(
                colonnes_crate(&db).await,
                vec![
                    (
                        "embedded_at".to_string(),
                        "timestamptz".to_string(),
                        "YES".to_string(),
                        String::new()
                    ),
                    (
                        "embedding".to_string(),
                        "vector".to_string(),
                        "YES".to_string(),
                        String::new()
                    ),
                    (
                        "embedding_attempts".to_string(),
                        "int4".to_string(),
                        "NO".to_string(),
                        "0".to_string()
                    ),
                    (
                        "embedding_claimed_until".to_string(),
                        "timestamptz".to_string(),
                        "YES".to_string(),
                        String::new()
                    ),
                    (
                        "embedding_model".to_string(),
                        "text".to_string(),
                        "YES".to_string(),
                        String::new()
                    ),
                    (
                        "embedding_revision".to_string(),
                        "int8".to_string(),
                        "NO".to_string(),
                        "0".to_string()
                    ),
                    (
                        "embedding_stale".to_string(),
                        "bool".to_string(),
                        "NO".to_string(),
                        "true".to_string()
                    ),
                ],
                "les sept colonnes aux types et défauts du contrat"
            );
            let (stale, revision, _, _, _) = etat_de_ligne(&db, 1).await;
            assert!(stale, "la ligne posée est périmée");
            assert_eq!(revision, 0, "la révision de départ est 0");
            assert!(declencheur_present(&db).await, "le déclencheur est posé");
            assert!(fonction_presente(&db).await, "la fonction est posée");
            let index = index_de_notes(&db).await;
            assert_eq!(
                index.len(),
                1,
                "aucun index neuf : seul la clé primaire reste : {index:?}"
            );
            assert!(
                index.first().is_some_and(|name| name.ends_with("_pkey")),
                "l'unique index est celui de la clé primaire : {index:?}"
            );

            drop_embedding_columns(&db, "notes")
                .await
                .expect("drop_embedding_columns réussit sur le banc");
            assert!(
                colonnes_crate(&db).await.is_empty(),
                "les sept colonnes sont parties"
            );
            assert!(!declencheur_present(&db).await, "le déclencheur est parti");
            assert!(!fonction_presente(&db).await, "la fonction est partie");
            let apres = index_de_notes(&db).await;
            assert_eq!(apres, index, "les index n'ont pas bougé");
            let extension = db
                .query_one_raw(Statement::from_string(
                    db.get_database_backend(),
                    "SELECT extname FROM pg_extension WHERE extname = 'vector'".to_owned(),
                ))
                .await
                .expect("la sonde pg_extension réussit");
            assert!(extension.is_some(), "l'extension vector n'a pas été touchée");
        }

        /// Scenario « seule une colonne source périme la ligne » : `stale` faux, `attempts` 2,
        /// bail futur ; l'UPDATE de `views` ne change rien, l'UPDATE de `title` à la même valeur
        /// non plus, puis l'UPDATE de `body` avancé amène révision 1, `stale` vrai, `attempts` 0
        /// et bail effacé.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_seule_une_colonne_source_perime_la_ligne() {
            let db = notes_posees().await;
            db.execute_unprepared(
                "UPDATE notes SET embedding_stale = false, embedding_attempts = 2, \
                 embedding_claimed_until = '2999-01-01T00:00:00Z' WHERE id = 1",
            )
            .await
            .expect("l'état de départ se pose");
            let attendu = (false, 0, 2, true, true);
            assert_eq!(etat_de_ligne(&db, 1).await, attendu, "l'état de départ est posé");

            db.execute_unprepared("UPDATE notes SET views = 7 WHERE id = 1")
                .await
                .expect("la modification de views réussit");
            assert_eq!(
                etat_de_ligne(&db, 1).await,
                attendu,
                "views n'est pas une colonne source"
            );

            db.execute_unprepared("UPDATE notes SET title = title WHERE id = 1")
                .await
                .expect("la réécriture à l'identique réussit");
            assert_eq!(
                etat_de_ligne(&db, 1).await,
                attendu,
                "une source inchangée ne périme pas"
            );

            db.execute_unprepared("UPDATE notes SET body = 'Corps modifié' WHERE id = 1")
                .await
                .expect("la modification de body réussit");
            assert_eq!(
                etat_de_ligne(&db, 1).await,
                (true, 1, 0, false, true),
                "la source modifiée amène révision 1, stale vrai, attempts 0 et bail effacé"
            );
        }

        /// Scenario « une insertion ignore les colonnes de la crate » : insérer sans les nommer
        /// est accepté, avec `stale` vrai, révision 0 et vecteur nul.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_une_insertion_ignore_les_colonnes_de_la_crate() {
            let db = notes_posees().await;
            db.execute_unprepared(
                "INSERT INTO notes (id, title, body, views) VALUES (2, 'Deux', 'Corps deux', 0)",
            )
            .await
            .expect("une insertion sans les colonnes de la crate est acceptée");
            assert_eq!(
                etat_de_ligne(&db, 2).await,
                (true, 0, 0, false, true),
                "les défauts serveur posent stale vrai, révision 0 et vecteur nul"
            );
        }

        /// Scenario « la colonne accepte toute dimension » : des vecteurs de dimension 3 et 5,
        /// écrits sur deux lignes, sont tous deux acceptés.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_la_colonne_accepte_toute_dimension() {
            let db = notes_posees().await;
            db.execute_unprepared(
                "INSERT INTO notes (id, title, body, views) VALUES (2, 'Deux', 'Corps deux', 0)",
            )
            .await
            .expect("la seconde ligne se pose");
            db.execute_unprepared("UPDATE notes SET embedding = '[1,2,3]'::vector WHERE id = 1")
                .await
                .expect("un vecteur de dimension 3 est accepté");
            db.execute_unprepared("UPDATE notes SET embedding = '[1,2,3,4,5]'::vector WHERE id = 2")
                .await
                .expect("un vecteur de dimension 5 est accepté");
        }

        /// Scenario « sans type vector visible, l'erreur est typée » : une connexion propre, dont
        /// le `search_path` est un schéma neuf **sans** `public`, rend `MRD-EMBEDDING-004` et
        /// laisse la table intacte. Le `search_path` « `<schéma>`,public » de `pg_db` ne convient
        /// pas ici : c'est justement le `public` absent qu'il faut obtenir.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_sans_type_vector_visible_l_erreur_est_typee() {
            let url = std::env::var("MIRYAD_TEST_PG_URL").expect("MIRYAD_TEST_PG_URL posée pour ce test");
            let scrub_url = url.clone();
            let scrub = move |text: &str| text.replace(scrub_url.as_str(), "<url>");
            let boot = Database::connect(url.as_str()).await.unwrap_or_else(|err| {
                panic!("connexion d'amorçage impossible : {}", scrub(&err.to_string()))
            });
            let schema = format!("t_{:016x}", rand::random::<u64>());
            boot.execute_unprepared(&format!("CREATE SCHEMA \"{schema}\""))
                .await
                .unwrap_or_else(|err| panic!("création du schéma impossible : {}", scrub(&err.to_string())));
            boot.close().await.unwrap_or_else(|err| {
                panic!("fermeture de l'amorçage impossible : {}", scrub(&err.to_string()))
            });
            let mut opts = ConnectOptions::new(url);
            opts.set_schema_search_path(schema); // le schéma seul, sans public
            let db = Database::connect(opts).await.unwrap_or_else(|err| {
                panic!(
                    "pool sur le schéma sans public impossible : {}",
                    scrub(&err.to_string())
                )
            });
            db.execute_unprepared(
                "CREATE TABLE notes (id integer PRIMARY KEY, title text, body text, views integer)",
            )
            .await
            .expect("la table ordinaire se pose dans le schéma isolé");
            match add_embedding_columns(&db, "notes", &["title", "body"]).await {
                Err(DbErr::Custom(message)) => assert!(
                    message.contains("MRD-EMBEDDING-004"),
                    "le Custom doit porter MRD-EMBEDDING-004 : {message}"
                ),
                other => panic!("un DbErr::Custom portant 004 était attendu, rendu : {other:?}"),
            }
            assert!(
                colonnes_crate(&db).await.is_empty(),
                "aucune colonne de la crate n'est apparue"
            );
            assert!(!declencheur_present(&db).await, "aucun déclencheur n'est apparu");
            assert!(!fonction_presente(&db).await, "aucune fonction n'est apparue");
        }
    }
}
