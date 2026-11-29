//! Corps idempotent de la réconciliation (`./reconcile.sdd`, DSD `miryad-core/embedding`,
//! `FR-4`, `FR-5`, `FR-9`, `DEC-7`).
//!
//! Pour chaque cible enregistrée, par table croissante et au plus `max_batches_per_run` lots :
//! une **seule instruction** réserve les lignes à traiter par un bail (`FOR UPDATE SKIP LOCKED`,
//! clé triée par essais puis clé), les textes sont lus hors verrou puis vectorisés **hors de
//! toute transaction** par un seul appel `embed_checked` par lot, et chaque écriture est
//! conditionnée à la clé et à la révision réservées — une ligne modifiée pendant l'appel est
//! comptée `superseded`, jamais écrasée. Un texte vide ou blanc est soldé `NULL` sans fournisseur.
//! `./step.sdd` en fait un step.
//!
//! Case E9 : la réservation, le succès, le texte vide, la révision et la concurrence. Les échecs
//! du fournisseur peuvent encore remonter sans espacement ; la case E10 y installe l'espacement,
//! le repli unitaire et l'arrêt du run (`Tasks` de `./reconcile.sdd`).

use std::collections::HashMap;

use sea_orm::ConnectionTrait;
use sea_orm::DatabaseConnection;
use sea_orm::DbBackend;
use sea_orm::DbErr;
use sea_orm::Statement;
use sea_orm::Value;
use sea_orm::entity::prelude::DateTimeUtc;

use crate::embedding::config::EmbeddingLimits;
use crate::embedding::config::EmbeddingService;
use crate::embedding::error::EmbeddingError;
use crate::embedding::error::EmbeddingFailure;
use crate::embedding::provider::ProviderError;
use crate::embedding::provider::embed_checked;
use crate::embedding::provider::vector_literal;
use crate::embedding::target::Target;

/// Identifiant cité entre guillemets doubles : `table` et colonne de clé viennent de la
/// `declaration` validée au montage (`./source.sdd`, `./target.sdd`), donc interpolables.
fn quote(name: &str) -> String {
    format!("\"{name}\"")
}

/// Le prédicat SQL « à traiter » d'une ligne (`./reconcile.sdd`, `Must`) — **écriture unique**,
/// repris par `./search.sdd` pour son compte : `embedding_stale` OU le modèle enregistré diffère
/// de `modele` OU un vecteur présent n'est pas de `dimensions`.
///
/// Le modèle porte le numéro de paramètre `premier_param`, la dimension `premier_param + 1` ;
/// les valeurs rendues se lient dans cet ordre aux emplacements produits.
pub(crate) fn needs_work_sql(modele: &str, dimensions: i32, premier_param: usize) -> (String, Vec<Value>) {
    let param_dimensions = premier_param.saturating_add(1);
    (
        format!(
            "(\"embedding_stale\" OR \"embedding_model\" IS DISTINCT FROM ${premier_param} \
             OR (\"embedding\" IS NOT NULL AND vector_dims(\"embedding\") <> ${param_dimensions}))"
        ),
        vec![Value::from(modele.to_owned()), Value::Int(Some(dimensions))],
    )
}

/// Le recul avant la prochaine tentative d'une ligne (`./reconcile.sdd`, `Must`) :
/// `retry_base_secs × 2^min(max(attempts, 1) − 1, 16)`, saturé, plafonné à `retry_max_secs`.
// Pas encore d'appelant hors tests : consommé par ./reconcile.sdd case E10 (espacement, repli
// unitaire, arrêt du run) — allow admis par ./mod.sdd (Must, cases E1 à E16) jusqu'à E17.
#[allow(dead_code)]
pub(crate) fn backoff_secs(limits: &EmbeddingLimits, attempts: i32) -> u64 {
    let exposure = u32::try_from(attempts.max(1).saturating_sub(1))
        .unwrap_or(16)
        .min(16);
    let facteur = 2u64.checked_pow(exposure).unwrap_or(u64::MAX);
    limits
        .retry_base_secs
        .saturating_mul(facteur)
        .min(limits.retry_max_secs)
}

/// Une ligne réservée : la clé rendue par la réservation, la révision que doit porter l'écriture,
/// et les essais vus à la réservation.
#[derive(Clone, Copy)]
struct Reservation {
    cle: i64,
    revision: i64,
    // Consommée par ./reconcile.sdd case E10 (`backoff_secs` sur la réservation suivante) —
    // allow admis par ./mod.sdd (Must, cases E1 à E16) jusqu'à E17.
    #[allow(dead_code)]
    tentatives: i32,
}

/// La réservation d'un lot (`./reconcile.sdd`, `Must`) : **une seule instruction** qui pose le
/// bail sur les lignes à traiter dont le bail courant est absent ou échu, au plus `batch_size`,
/// `FOR UPDATE SKIP LOCKED`, par essais croissants puis clé croissante, et rend clé, révision et
/// essais. `maintenant` et l'échéance du bail viennent de l'horloge, relus à chaque lot.
async fn reserver(
    db: &DatabaseConnection,
    cible: &dyn Target,
    modele: &str,
    dimensions: usize,
    limites: &EmbeddingLimits,
    maintenant: DateTimeUtc,
) -> Result<Vec<Reservation>, DbErr> {
    let table = quote(cible.table());
    let cle = quote(cible.id_column());
    // La dimension est validée à 1..=16_000 par ./config.sdd : la conversion est sans échec
    // atteignable ; hors plage, un modèle impossible ne réserverait rien d'erroné.
    let dimensions = i32::try_from(dimensions).unwrap_or(i32::MAX);
    let (a_traiter, mut valeurs) = needs_work_sql(modele, dimensions, 1);
    // Paramètres : 1 modèle et 2 dimension (prédicat), 3 borne inférieure du bail, 4 taille du
    // lot, 5 échéance du bail posé.
    let limite = i64::try_from(limites.batch_size).unwrap_or(0); // borne 1..=1_000 (./config.sdd)
    let secondes = i64::try_from(limites.lease_secs).unwrap_or(i64::MAX); // borne 60..=86_400
    let duree = chrono::TimeDelta::try_seconds(secondes).unwrap_or_default();
    let echeance = maintenant.checked_add_signed(duree).unwrap_or(maintenant);
    valeurs.push(Value::from(maintenant));
    valeurs.push(Value::BigInt(Some(limite)));
    valeurs.push(Value::from(echeance));
    let sql = format!(
        "UPDATE {table} SET \"embedding_claimed_until\" = $5 \
         WHERE {cle} IN (SELECT {cle} FROM {table} \
         WHERE {a_traiter} \
         AND (\"embedding_claimed_until\" IS NULL OR \"embedding_claimed_until\" <= $3) \
         ORDER BY \"embedding_attempts\", {cle} LIMIT $4 \
         FOR UPDATE SKIP LOCKED) \
         RETURNING {cle}::bigint AS cle, \"embedding_revision\" AS revision, \
         \"embedding_attempts\" AS tentatives"
    );
    let lignes = db
        .query_all_raw(Statement::from_sql_and_values(DbBackend::Postgres, sql, valeurs))
        .await?;
    let mut reservations = Vec::with_capacity(lignes.len());
    for ligne in &lignes {
        reservations.push(Reservation {
            cle: ligne.try_get::<i64>("", "cle")?,
            revision: ligne.try_get::<i64>("", "revision")?,
            tentatives: ligne.try_get::<i32>("", "tentatives")?,
        });
    }
    Ok(reservations)
}

/// L'écriture conditionnée d'une ligne (`./reconcile.sdd`, `Must`) : vecteur (ou `NULL` pour un
/// texte vide), modèle, horodatage, péremption et essais soldés, bail libéré — seulement si la
/// ligne porte encore la révision réservée. Rend le nombre de lignes touchées : zéro est un
/// `superseded`, pas une erreur.
async fn ecrire_ligne(
    db: &DatabaseConnection,
    cible: &dyn Target,
    reservation: Reservation,
    vecteur: Option<&str>,
    modele: &str,
    maintenant: DateTimeUtc,
) -> Result<u64, DbErr> {
    let table = quote(cible.table());
    let cle = quote(cible.id_column());
    let solde = "\"embedding_stale\" = false, \"embedding_attempts\" = 0, \
                 \"embedding_claimed_until\" = NULL";
    let (sql, valeurs) = match vecteur {
        Some(litteral) => (
            format!(
                "UPDATE {table} SET \"embedding\" = $1::vector, \"embedding_model\" = $2, \
                 \"embedded_at\" = $3, {solde} \
                 WHERE {cle} = $4::bigint AND \"embedding_revision\" = $5"
            ),
            vec![
                Value::from(litteral.to_owned()),
                Value::from(modele.to_owned()),
                Value::from(maintenant),
                Value::BigInt(Some(reservation.cle)),
                Value::BigInt(Some(reservation.revision)),
            ],
        ),
        None => (
            format!(
                "UPDATE {table} SET \"embedding\" = NULL, \"embedding_model\" = $1, \
                 \"embedded_at\" = $2, {solde} \
                 WHERE {cle} = $3::bigint AND \"embedding_revision\" = $4"
            ),
            vec![
                Value::from(modele.to_owned()),
                Value::from(maintenant),
                Value::BigInt(Some(reservation.cle)),
                Value::BigInt(Some(reservation.revision)),
            ],
        ),
    };
    let execute = db
        .execute_raw(Statement::from_sql_and_values(DbBackend::Postgres, sql, valeurs))
        .await?;
    Ok(execute.rows_affected())
}

/// Le résultat d'un run de réconciliation (`./reconcile.sdd`, `Exposes`) : compteurs par issue.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct ReconcileReport {
    /// Lignes réservées par une réservation.
    pub claimed: u64,
    /// Lignes dont le vecteur a été écrit.
    pub embedded: u64,
    /// Lignes au texte vide ou blanc, écrites sans fournisseur.
    pub empty: u64,
    /// Lignes espacées après échec.
    pub failed: u64,
    /// Lignes dont la révision avait changé depuis la réservation, non écrites.
    pub superseded: u64,
    /// Lignes dont le texte a été tronqué par le fournisseur.
    pub truncated: u64,
}

/// Un run de réconciliation à l'horloge système (`./reconcile.sdd`, `Exposes`).
///
/// # Errors
///
/// [`EmbeddingFailure::Db`] pour tout `DbErr` nu levé par la base.
pub async fn reconcile(service: &EmbeddingService) -> Result<ReconcileReport, EmbeddingFailure> {
    reconcile_with(service, &chrono::Utc::now).await
}

/// Le corps du run avec une horloge injectée (`./reconcile.sdd`, `Exposes`) : `maintenant` est
/// relu à l'horloge **à chaque lot**, le bail court depuis la réservation et non depuis le début
/// du run. Aucune transaction n'est ouverte pendant un appel au fournisseur.
///
/// # Errors
///
/// [`EmbeddingFailure::Db`] pour tout `DbErr` nu levé par la base. À ce stade (case E9), un échec
/// du fournisseur remonte sans espacement : un repli provisoire commenté dans le code le rend en
/// `Invalid` ; la case E10 le remplace par l'espacement, le repli unitaire et l'arrêt du run.
pub(crate) async fn reconcile_with(
    service: &EmbeddingService,
    clock: &(dyn Fn() -> DateTimeUtc + Send + Sync),
) -> Result<ReconcileReport, EmbeddingFailure> {
    let Some(provider) = service.provider() else {
        // Sans fournisseur : rapport nul, aucune requête (`./reconcile.sdd`, `Must`).
        return Ok(ReconcileReport::default());
    };
    let db = service.db();
    let limites = service.limits();
    let modele = provider.model_id().to_owned();
    let dimensions = provider.dimensions();
    let mut rapport = ReconcileReport::default();
    for cible in service.targets() {
        for _ in 0..limites.max_batches_per_run {
            let maintenant = clock();
            let reservees = reserver(db, cible, &modele, dimensions, &limites, maintenant).await?;
            if reservees.is_empty() {
                break; // réservation vide : passer à la table suivante
            }
            rapport.claimed = rapport
                .claimed
                .saturating_add(u64::try_from(reservees.len()).unwrap_or(u64::MAX));
            let cles: Vec<i64> = reservees.iter().map(|reservation| reservation.cle).collect();
            let par_cle: HashMap<i64, String> = cible.texts(db, &cles).await?.into_iter().collect();
            let mut a_vectoriser: Vec<(Reservation, String)> = Vec::new();
            for reservation in reservees {
                match par_cle.get(&reservation.cle) {
                    // Un identifiant disparu est ignoré (`./reconcile.sdd`, `Must`).
                    None => {}
                    Some(texte) if texte.trim().is_empty() => {
                        let touche = ecrire_ligne(db, cible, reservation, None, &modele, maintenant).await?;
                        if touche == 0 {
                            rapport.superseded = rapport.superseded.saturating_add(1);
                        } else {
                            rapport.empty = rapport.empty.saturating_add(1);
                        }
                    }
                    Some(texte) => a_vectoriser.push((reservation, texte.clone())),
                }
            }
            if a_vectoriser.is_empty() {
                continue;
            }
            let textes: Vec<String> = a_vectoriser.iter().map(|(_, texte)| texte.clone()).collect();
            let rendus = match embed_checked(provider, &textes).await {
                Ok(rendus) => rendus,
                Err(erreur) => {
                    // [?] Case E9 : `EmbeddingFailure` n'a pas de variante portant un
                    // `ProviderError` et le `Raises` de ./reconcile.sdd ne nomme que `Db`.
                    // Choix provisoire : catégorie fixe tracée et `ExtensionUnavailable`, sans
                    // espacement ni repli ; la case E10 remplace cette branche (espacement,
                    // repli unitaire, arrêt du run).
                    let categorie = match erreur {
                        ProviderError::Rejected => "rejected",
                        ProviderError::Unavailable => "unavailable",
                    };
                    tracing::warn!(
                        table = cible.table(),
                        categorie,
                        "embedding reconcile provider failure"
                    );
                    return Err(EmbeddingFailure::Invalid(EmbeddingError::ExtensionUnavailable));
                }
            };
            for ((reservation, _), rendu) in a_vectoriser.into_iter().zip(rendus) {
                let litteral = vector_literal(&rendu.vector);
                let touche =
                    ecrire_ligne(db, cible, reservation, Some(&litteral), &modele, maintenant).await?;
                if touche == 0 {
                    rapport.superseded = rapport.superseded.saturating_add(1);
                    continue;
                }
                rapport.embedded = rapport.embedded.saturating_add(1);
                if rendu.truncated {
                    rapport.truncated = rapport.truncated.saturating_add(1);
                    // La troncature se signale sans le texte (`./reconcile.sdd`, `Must`, FR-9).
                    tracing::warn!(
                        table = cible.table(),
                        cle = reservation.cle,
                        "embedding texte tronque"
                    );
                }
            }
        }
    }
    tracing::debug!(
        claimed = rapport.claimed,
        embedded = rapport.embedded,
        empty = rapport.empty,
        failed = rapport.failed,
        superseded = rapport.superseded,
        truncated = rapport.truncated,
        "embedding reconcile run"
    );
    Ok(rapport)
}

#[cfg(test)]
mod tests {
    use super::ReconcileReport;
    use super::reconcile;
    use super::reconcile_with;
    use crate::embedding::config::EmbeddingService;
    use sea_orm::DbBackend;
    use sea_orm::MockDatabase;

    /// Scenario « sans fournisseur rien n'est fait » : un service sans fournisseur sur un
    /// `MockDatabase` sans attente rend un rapport nul et **aucune requête** n'atteint la base
    /// (journal vide).
    #[tokio::test]
    async fn scenario_sans_fournisseur_rien_n_est_fait() {
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let temoin = db.clone();
        let service = EmbeddingService::new(db).expect("la base PostgreSQL fictive se monte");
        let rapport = reconcile(&service)
            .await
            .expect("sans fournisseur le rapport est nul");
        assert_eq!(rapport, ReconcileReport::default(), "rapport nul");
        assert!(
            temoin.into_transaction_log().is_empty(),
            "aucune requete ne doit atteindre la base"
        );
    }

    /// Tests exigeant PostgreSQL : convention de `./test_support.sdd`, chaque test son propre
    /// schéma (`pg_db`), filtre `banc_pg`, `#[ignore]` sans banc. Banc :
    /// `MIRYAD_TEST_PG_URL=… cargo test --all-features -- --ignored banc_pg`.
    mod banc_pg {
        use super::ReconcileReport;
        use super::reconcile;
        use super::reconcile_with;
        use crate::embedding::config::EmbeddingLimits;
        use crate::embedding::config::EmbeddingService;
        use crate::embedding::migration::add_embedding_columns;
        use crate::embedding::test_support::ScriptedProvider;
        use sea_orm::ConnectOptions;
        use sea_orm::ConnectionTrait;
        use sea_orm::Database;
        use sea_orm::DatabaseConnection;
        use sea_orm::Statement;
        use std::sync::Arc;
        use std::time::Duration;
        use tokio::time::timeout;

        /// Entité de test : table `reconcile_notes(id, title)`, une colonne source `title`.
        mod notes {
            use crate::embedding::source::EmbeddableResource;
            use crate::resource::{AccessPolicy, MiryadResource};
            use sea_orm::entity::prelude::*;
            use serde::{Deserialize, Serialize};

            #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
            #[sea_orm(table_name = "reconcile_notes")]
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
                    "reconcile_notes"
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

        /// Schéma neuf, table posée par SQL direct, colonnes de la crate posées par le helper de
        /// `./migration.rs`, une ligne par titre dans l'ordre (`id` de 1 à `n`).
        async fn table_posee(titres: &[&str]) -> DatabaseConnection {
            let db = crate::embedding::test_support::pg_db().await;
            db.execute_unprepared(
                "CREATE TABLE reconcile_notes (id integer PRIMARY KEY, title text NOT NULL)",
            )
            .await
            .expect("la table reconcile_notes se pose");
            add_embedding_columns(&db, "reconcile_notes", &["title"])
                .await
                .expect("les colonnes d'embedding se posent sur le banc");
            for (index, titre) in titres.iter().enumerate() {
                let cle = i32::try_from(index + 1).expect("identifiant dans la plage i32");
                let titre_sql = titre.replace('\'', "''");
                db.execute_unprepared(&format!(
                    "INSERT INTO reconcile_notes (id, title) VALUES ({cle}, '{titre_sql}')"
                ))
                .await
                .expect("la ligne se pose");
            }
            db
        }

        /// Le service sur `db`, le fournisseur `fournisseur`, les bornes `limites`, la table
        /// `reconcile_notes` enregistree.
        fn service_sur(
            db: &DatabaseConnection,
            fournisseur: Arc<ScriptedProvider>,
            limites: EmbeddingLimits,
        ) -> EmbeddingService {
            EmbeddingService::new(db.clone())
                .expect("la base PostgreSQL se monte")
                .with_provider(fournisseur)
                .expect("le fournisseur se monte")
                .with_limits(limites)
                .expect("les bornes se posent")
                .register::<notes::Entity>()
                .expect("la table s'enregistre")
        }

        /// État de suivi de la ligne `id` : `(vecteur_nul, dimensions_ou_nul, modele,
        /// embedded_at_pose, stale, attempts, bail_non_nul)`.
        async fn etat_crate(
            db: &DatabaseConnection,
            id: i32,
        ) -> (bool, Option<i32>, Option<String>, bool, bool, i32, bool) {
            let row = db
                .query_one_raw(Statement::from_string(
                    db.get_database_backend(),
                    format!(
                        "SELECT embedding IS NULL AS vecteur_nul, \
                         CASE WHEN embedding IS NULL THEN NULL ELSE vector_dims(embedding) END AS dims, \
                         embedding_model AS modele, \
                         embedded_at IS NOT NULL AS embedded, \
                         embedding_stale AS stale, embedding_attempts AS attempts, \
                         embedding_claimed_until IS NOT NULL AS bail \
                         FROM reconcile_notes WHERE id = {id}"
                    ),
                ))
                .await
                .expect("la sonde d'etat reussit")
                .expect("la ligne existe");
            (
                row.try_get::<bool>("", "vecteur_nul")
                    .expect("vecteur_nul est un booleen"),
                row.try_get::<Option<i32>>("", "dims").expect("dims"),
                row.try_get::<Option<String>>("", "modele")
                    .expect("modele est une chaine"),
                row.try_get::<bool>("", "embedded")
                    .expect("embedded est un booleen"),
                row.try_get::<bool>("", "stale").expect("stale est un booleen"),
                row.try_get::<i32>("", "attempts").expect("attempts"),
                row.try_get::<bool>("", "bail").expect("bail est un booleen"),
            )
        }

        /// Scenario « les lignes neuves sont vectorisées par lots » : cinq lignes dont une au
        /// texte blanc, lot de 2 → quatre `embedded`, un `empty`, les colonnes du contrat, aucun
        /// lot de plus de deux textes, et un second run rend un rapport nul.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_les_lignes_neuves_sont_vectorisees_par_lots() {
            let db = table_posee(&["texte un", "texte deux", "texte trois", "texte quatre", "   "]).await;
            let fournisseur = Arc::new(ScriptedProvider::nouveau("m1", 4));
            let service = service_sur(
                &db,
                Arc::clone(&fournisseur),
                EmbeddingLimits {
                    batch_size: 2,
                    ..EmbeddingLimits::default()
                },
            );
            let rapport = reconcile_with(&service, &chrono::Utc::now)
                .await
                .expect("le run reussit");
            assert_eq!(rapport.claimed, 5, "les cinq lignes sont reservees");
            assert_eq!(rapport.embedded, 4, "quatre lignes vectorisees");
            assert_eq!(rapport.empty, 1, "la ligne au texte blanc compte empty");
            assert_eq!(rapport.failed, 0);
            assert_eq!(rapport.superseded, 0);
            assert_eq!(rapport.truncated, 0);

            let appels = fournisseur.appels();
            assert!(!appels.is_empty(), "le fournisseur a ete appele");
            for lot in &appels {
                assert!(lot.len() <= 2, "aucun lot de plus de deux textes : {lot:?}");
                assert!(
                    !lot.iter().any(|texte| texte.trim().is_empty()),
                    "un texte vide ne part jamais au fournisseur : {lot:?}"
                );
            }
            let envoyes: usize = appels.iter().map(Vec::len).sum();
            assert_eq!(envoyes, 4, "quatre textes envoyes au total");

            for id in 1..=4 {
                let (nul, dims, modele, embedded, stale, attempts, bail) = etat_crate(&db, id).await;
                assert!(!nul, "la ligne {id} a son vecteur");
                assert_eq!(dims, Some(4), "la dimension du modele courant est ecrite");
                assert_eq!(modele.as_deref(), Some("m1"), "le modele est ecrit");
                assert!(embedded, "embedded_at est pose");
                assert!(!stale, "la ligne n'est plus perimee");
                assert_eq!(attempts, 0, "les essais sont remis a zero");
                assert!(!bail, "le bail est libere");
            }
            let (nul, dims, modele, embedded, stale, attempts, bail) = etat_crate(&db, 5).await;
            assert!(nul, "le texte blanc laisse le vecteur a NULL");
            assert_eq!(dims, None, "aucun vecteur pour le texte blanc");
            assert_eq!(modele.as_deref(), Some("m1"), "le modele est quand meme ecrit");
            assert!(embedded, "embedded_at est pose pour le texte blanc");
            assert!(!stale, "le texte blanc n'est plus a traiter");
            assert_eq!(attempts, 0);
            assert!(!bail);

            let second = reconcile_with(&service, &chrono::Utc::now)
                .await
                .expect("le second run reussit");
            assert_eq!(
                second,
                ReconcileReport::default(),
                "un second run rend un rapport nul"
            );
        }

        /// Scenario « un changement de modèle ou de dimension réindexe tout » : vectorisées par
        /// `m1` en dimension 3, le run sous `m2` (même dimension) puis sous `m2` en dimension 5
        /// revectorise toutes les lignes, sans migration ; un run de plus ne fait rien.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_un_changement_de_modele_ou_de_dimension_reindexe_tout() {
            let db = table_posee(&["pomme", "poire", "prune"]).await;
            let service = service_sur(
                &db,
                Arc::new(ScriptedProvider::nouveau("m1", 3)),
                EmbeddingLimits::default(),
            );
            let premier = reconcile(&service).await.expect("le premier run reussit");
            assert_eq!(premier.embedded, 3, "les trois lignes sont vectorisees par m1");

            let service_m2 = service
                .clone()
                .with_provider(Arc::new(ScriptedProvider::nouveau("m2", 3)))
                .expect("le second fournisseur se monte");
            let second = reconcile(&service_m2).await.expect("le run sous m2 reussit");
            assert_eq!(second.embedded, 3, "le changement de modele revectorise tout");
            for id in 1..=3 {
                let (nul, dims, modele, ..) = etat_crate(&db, id).await;
                assert!(!nul);
                assert_eq!(dims, Some(3), "la dimension du modele courant est écrite");
                assert_eq!(modele.as_deref(), Some("m2"), "le nouveau modele est ecrit");
            }

            let service_m2_d5 = service_m2
                .clone()
                .with_provider(Arc::new(ScriptedProvider::nouveau("m2", 5)))
                .expect("le fournisseur de dimension 5 se monte");
            let troisieme = reconcile(&service_m2_d5)
                .await
                .expect("le run en dimension 5 reussit");
            assert_eq!(troisieme.embedded, 3, "le changement de dimension reindexe tout");
            for id in 1..=3 {
                let (_, dims, modele, ..) = etat_crate(&db, id).await;
                assert_eq!(dims, Some(5), "les vecteurs sont en dimension 5");
                assert_eq!(modele.as_deref(), Some("m2"));
            }

            let quatrieme = reconcile(&service_m2_d5)
                .await
                .expect("le run de controle reussit");
            assert_eq!(
                quatrieme,
                ReconcileReport::default(),
                "plus rien a traiter apres la reindexation"
            );
        }

        /// Scenario « une écriture pendant l'appel n'est ni bloquée ni écrasée » : fournisseur à
        /// porte fermée, un `UPDATE` ordinaire du texte pendant l'appel aboutit avant l'ouverture
        /// (délai de garde), aucun vecteur n'est écrit, `superseded` vaut 1, et le run suivant
        /// vectorise le nouveau texte.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_une_ecriture_pendant_l_appel_n_est_ni_bloquee_ni_ecrasee() {
            let db = table_posee(&["texte original"]).await;
            let (fournisseur, porte) = ScriptedProvider::nouveau("m1", 3).avec_porte();
            // Choix de test ( `[?]` du rapport, sans effet sur le contrat) : `max_batches_per_run`
            // vaut 1 pour borner le premier run à un lot — avec les defauts, la boucle re-reserverait
            // la ligne modifiee dans le meme run et la vectoriserait avant l'assertion « run suivant ».
            let service = service_sur(
                &db,
                Arc::new(fournisseur),
                EmbeddingLimits {
                    max_batches_per_run: 1,
                    ..EmbeddingLimits::default()
                },
            );

            let tache = {
                let service = service.clone();
                tokio::spawn(async move { reconcile_with(&service, &chrono::Utc::now).await })
            };
            timeout(Duration::from_secs(5), porte.attend_entree())
                .await
                .expect("l'entree dans l'appel au fournisseur doit arriver");

            // L'ecriture ordinaire aboutit pendant l'appel : aucun verrou n'est tenu (garde de 5 s).
            timeout(
                Duration::from_secs(5),
                db.execute_unprepared("UPDATE reconcile_notes SET title = 'texte modifie' WHERE id = 1"),
            )
            .await
            .expect("l'UPDATE ordinaire doit aboutir avant l'ouverture de la porte")
            .expect("l'UPDATE ordinaire reussit");
            assert!(
                !tache.is_finished(),
                "le run attend toujours le fournisseur quand l'UPDATE aboutit"
            );

            porte.ouvre();
            let rapport = timeout(Duration::from_secs(10), tache)
                .await
                .expect("le run rend apres l'ouverture")
                .expect("la tâche ne panique pas")
                .expect("le run reussit");
            assert_eq!(rapport.claimed, 1, "la ligne etait reservee");
            assert_eq!(rapport.superseded, 1, "la revision avait change");
            assert_eq!(
                rapport.embedded, 0,
                "aucun vecteur n'est ecrit sur une revision changee"
            );
            let (nul, dims, ..) = etat_crate(&db, 1).await;
            assert!(nul, "le vecteur calcule sur l'ancien texte n'est pas ecrit");
            assert_eq!(dims, None);

            let second = reconcile(&service).await.expect("le run suivant reussit");
            assert_eq!(
                second.embedded, 1,
                "le nouveau texte est vectorise au run suivant"
            );
            let (nul, dims, modele, ..) = etat_crate(&db, 1).await;
            assert!(!nul);
            assert_eq!(dims, Some(3));
            assert_eq!(modele.as_deref(), Some("m1"));
        }

        /// Scenario « deux réplicas ne réservent pas la même ligne » : vingt lignes, deux services
        /// sur deux connexions, lot de 20, portes fermées ; les deux runs lancés ensemble puis
        /// les portes ouvertes, chaque ligne est envoyée au fournisseur exactement une fois.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_deux_replicas_ne_reservent_pas_la_meme_ligne() {
            let titres: Vec<String> = (1..=20).map(|numero| format!("ligne {numero}")).collect();
            let titres_refer: Vec<&str> = titres.iter().map(String::as_str).collect();
            let db = table_posee(&titres_refer).await;

            // Seconde connexion sur le meme schema : une session propre, pool distinct.
            let url = std::env::var("MIRYAD_TEST_PG_URL").expect("MIRYAD_TEST_PG_URL posee pour ce test");
            let schema: String = db
                .query_one_raw(Statement::from_string(
                    db.get_database_backend(),
                    "SELECT current_schema() AS nom".to_owned(),
                ))
                .await
                .expect("la sonde current_schema reussit")
                .expect("un schema courant")
                .try_get("", "nom")
                .expect("current_schema est une chaine");
            let mut options = ConnectOptions::new(url);
            options.set_schema_search_path(format!("{schema},public"));
            let db_second = Database::connect(options)
                .await
                .expect("la seconde connexion sur le meme schema se monte");

            let (premier, porte_un) = ScriptedProvider::nouveau("m1", 3).avec_porte();
            let premier = Arc::new(premier);
            let (second, porte_deux) = ScriptedProvider::nouveau("m1", 3).avec_porte();
            let second = Arc::new(second);
            let limites = EmbeddingLimits {
                batch_size: 20,
                ..EmbeddingLimits::default()
            };
            let service_un = service_sur(&db, Arc::clone(&premier), limites);
            let service_deux = service_sur(&db_second, Arc::clone(&second), limites);

            let tache_un = tokio::spawn(async move { reconcile(&service_un).await });
            let tache_deux = tokio::spawn(async move { reconcile(&service_deux).await });
            // Les deux reservations sont emises presque ensemble ; les portes restent fermees.
            tokio::time::sleep(Duration::from_millis(300)).await;
            porte_un.ouvre();
            porte_deux.ouvre();
            let rapport_un = timeout(Duration::from_secs(10), tache_un)
                .await
                .expect("le premier run rend")
                .expect("la tache ne panique pas")
                .expect("le premier run reussit");
            let rapport_deux = timeout(Duration::from_secs(10), tache_deux)
                .await
                .expect("le second run rend")
                .expect("la tache ne panique pas")
                .expect("le second run reussit");

            assert_eq!(
                rapport_un.claimed + rapport_deux.claimed,
                20,
                "chaque ligne est reservee une fois"
            );
            assert_eq!(
                rapport_un.embedded + rapport_deux.embedded,
                20,
                "chaque ligne est vectorisee une fois"
            );
            let mut envoyes: Vec<String> = premier
                .appels()
                .into_iter()
                .flatten()
                .chain(second.appels().into_iter().flatten())
                .collect();
            envoyes.sort();
            let mut attendu = titres;
            attendu.sort();
            assert_eq!(envoyes, attendu, "chaque texte part exactement une fois");
        }

        /// Scenario « un bail expiré est repris » : des lignes réservées par un run abandonné
        /// pendant l'appel ; un run avant l'expiration (horloge injectée) ne fait rien, un run
        /// après l'expiration les vectorise.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_un_bail_expire_est_repris() {
            let db = table_posee(&["une ligne", "deux lignes"]).await;
            let (fournisseur, porte) = ScriptedProvider::nouveau("m1", 3).avec_porte();
            let service = service_sur(&db, Arc::new(fournisseur), EmbeddingLimits::default());

            let t0 = chrono::DateTime::parse_from_rfc3339("2030-01-01T00:00:00Z")
                .expect("instant fixe")
                .with_timezone(&chrono::Utc);
            let run_abandonne = {
                let service = service.clone();
                tokio::spawn(async move {
                    let horloge = move || t0;
                    reconcile_with(&service, &horloge).await
                })
            };
            timeout(Duration::from_secs(5), porte.attend_entree())
                .await
                .expect("l'entree dans l'appel du run abandonne doit arriver");
            run_abandonne.abort(); // le run est abandonne pendant l'appel fournisseur
            porte.ouvre();

            let horloge_t0 = {
                let instants = t0;
                move || instants
            };
            let avant = reconcile_with(&service, &horloge_t0)
                .await
                .expect("le run avant l'expiration reussit");
            assert_eq!(
                avant,
                ReconcileReport::default(),
                "rien ne doit etre reserve avant l'expiration du bail"
            );

            let t1 = t0 + chrono::Duration::try_seconds(601).expect("601 secondes");
            let horloge_t1 = move || t1;
            let apres = reconcile_with(&service, &horloge_t1)
                .await
                .expect("le run apres l'expiration reussit");
            assert_eq!(apres.claimed, 2, "les deux lignes sont reservees a l'expiration");
            assert_eq!(apres.embedded, 2, "les deux lignes sont vectorisees");
            for id in 1..=2 {
                let (nul, dims, modele, ..) = etat_crate(&db, id).await;
                assert!(!nul, "la ligne {id} a son vecteur");
                assert_eq!(dims, Some(3));
                assert_eq!(modele.as_deref(), Some("m1"));
            }
        }
    }
}
