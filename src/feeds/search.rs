//! Recherche sémantique des entrées suivies (features `feeds` et `embedding`) — contrat porté
//! par `./search.sdd` (DSD `miryad-core/embedding`, `FR-8`, `AC-8`) : le moteur commun des
//! surfaces ./rest.rs (case V7) et ./mcp.rs (case V8), borné par l'abonnement.
//!
//! [`search_entries`] délègue à `search_ids` de `../embedding/search.rs` sous la condition
//! d'abonnement de `subscribed_condition` (`./entries.rs`, amendement 2026-11-29) — la règle
//! d'accès n'est écrite qu'une fois, ici jamais réimplémentée — puis relit les entrées par
//! [`items_by_ids`] (`./entries.rs`), dans l'ordre des résultats et en gardant les distances.
//! La base est celle du service d'embedding ; `degraded` et `not_up_to_date` sont ceux de
//! `search_ids`.

use std::collections::HashMap;

use super::entity::entry;
use super::entries::EntryItem;
use super::entries::items_by_ids;
use super::entries::subscribed_condition;
use crate::embedding::config::EmbeddingService;
use crate::embedding::error::EmbeddingError;
use crate::embedding::error::EmbeddingFailure;
use crate::embedding::search::SearchHit;
use crate::embedding::search::SearchParams;
use crate::embedding::search::SearchResults;
use crate::embedding::search::search_ids;
use crate::embedding::search::validate;

/// Table vectorisée des entrées (`./vector.sdd`, `Must`) : la cible que `register_feed_entries`
/// enregistre ; son absence vaut recherche refusée.
const TABLE_ENTREES: &str = "miryad_feeds_entries";

/// La recherche des entrées suivies (`./search.sdd`, `Exposes`) : dans cet ordre `validate`,
/// cible des entrées (absente : `InvalidDeclaration("not_registered")`), `search_ids` sous
/// `subscribed_condition(user_id)`, puis relecture par [`items_by_ids`] dans l'ordre des
/// résultats, distances gardées, entrée disparue omise. `degraded` et `not_up_to_date` sont
/// ceux de `search_ids`.
///
/// # Errors
///
/// [`EmbeddingFailure::Invalid`] : refus de `validate` ([`EmbeddingError::InvalidQuery`]) ou
/// cible des entrées non enregistrée ([`EmbeddingError::InvalidDeclaration`] ,
/// `not_registered`). [`EmbeddingFailure::Db`] : toute erreur de la base sur la recherche ou
/// la relecture.
pub async fn search_entries(
    service: &EmbeddingService,
    user_id: i32,
    params: SearchParams,
) -> Result<SearchResults<EntryItem>, EmbeddingFailure> {
    let valide = validate(params)?;
    let Some(cible) = service.target(TABLE_ENTREES) else {
        return Err(EmbeddingFailure::Invalid(EmbeddingError::InvalidDeclaration(
            "not_registered",
        )));
    };
    let rendu =
        search_ids::<entry::Entity, i64>(service, cible, subscribed_condition(user_id), &valide).await?;
    // Relecture par `items_by_ids` : la regle d'abonnement est portee par la condition de sa
    // propre selection ; l'ordre recu est celui des resultats, la distance est gardee, une
    // entree disparue entre les deux temps est omise (`./search.sdd`, `Must`).
    let identifiants: Vec<i64> = rendu.items.iter().map(|hit| hit.item).collect();
    let par_id: HashMap<i64, EntryItem> = items_by_ids(service.db(), user_id, &identifiants)
        .await
        .map_err(EmbeddingFailure::Db)?
        .into_iter()
        .map(|item| (item.id, item))
        .collect();
    let items = rendu
        .items
        .iter()
        .filter_map(|hit| {
            par_id.get(&hit.item).cloned().map(|item| SearchHit {
                item,
                distance: hit.distance,
            })
        })
        .collect();
    Ok(SearchResults {
        items,
        degraded: rendu.degraded,
        not_up_to_date: rendu.not_up_to_date,
    })
}

#[cfg(test)]
mod tests {
    use super::search_entries;
    use crate::embedding::config::EmbeddingService;
    use crate::embedding::error::EmbeddingError;
    use crate::embedding::error::EmbeddingFailure;
    use crate::embedding::search::SearchParams;
    use sea_orm::DbBackend;
    use sea_orm::MockDatabase;

    /// Des paramètres valides pour la voie refusée avant toute requête.
    fn params(query: &str) -> SearchParams {
        SearchParams {
            query: query.to_string(),
            limit: None,
            max_distance: None,
        }
    }

    /// Scenario « sans enregistrement la recherche est refusée » : un service d'embedding sans
    /// la cible des entrées — `InvalidDeclaration("not_registered")`, et sur une base à zéro
    /// attente, aucune requête avant le refus.
    #[tokio::test]
    async fn scenario_sans_enregistrement_la_recherche_est_refusee() {
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let temoin = db.clone();
        // Le service sans la cible des entrées : jamais `register_feed_entries`.
        let service = EmbeddingService::new(db).expect("le service d'embedding se monte");
        let rendu = search_entries(&service, 1, params("recherche")).await;
        match rendu {
            Err(EmbeddingFailure::Invalid(EmbeddingError::InvalidDeclaration(regle))) => {
                assert_eq!(regle, "not_registered", "la règle nommée est l'absence de cible");
            }
            other => panic!("un InvalidDeclaration(\"not_registered\") était attendu, rendu : {other:?}"),
        }
        assert!(
            temoin.into_transaction_log().is_empty(),
            "le refusal precede toute requete"
        );
    }

    /// Tests exigeant PostgreSQL + pgvector : convention de `../embedding/test_support.sdd`,
    /// banc `MIRYAD_TEST_PG_URL=… cargo test --all-features -- --ignored banc_pg`.
    mod banc_pg {
        use super::params;
        use super::search_entries;
        use crate::embedding::config::EmbeddingService;
        use crate::embedding::reconcile::reconcile;
        use crate::embedding::test_support::ScriptedProvider;
        use crate::embedding::test_support::pg_db;
        use crate::feeds::entity::entry;
        use crate::feeds::entity::feed;
        use crate::feeds::entity::subscription;
        use crate::feeds::vector::register_feed_entries;
        use crate::migration::Migrator;
        use crate::users::resolve_user;
        use sea_orm::ActiveModelTrait as _;
        use sea_orm::ActiveValue::NotSet;
        use sea_orm::ActiveValue::Set;
        use sea_orm::DatabaseConnection;
        use sea_orm_migration::MigratorTrait as _;
        use std::sync::Arc;

        /// Base du banc : les tables de la crate (`Migrator::up` — comptes, flux, et sous
        /// `feeds` et `embedding` la vectorisation de `miryad_feeds_entries`).
        async fn base() -> DatabaseConnection {
            let db = pg_db().await;
            Migrator::up(&db, None)
                .await
                .expect("les tables de la crate se posent sur le banc");
            db
        }

        /// Flux inséré par l'entité (patron de ./entries.rs), rend son `id`.
        async fn flux(db: &DatabaseConnection, url: &str) -> i32 {
            feed::ActiveModel {
                id: NotSet,
                url_hash: Set(format!("hash-{url}")),
                url: Set(url.to_string()),
                title: Set(Some("Flux".to_string())),
                etag: Set(None),
                last_modified: Set(None),
                last_fetched_at: Set(Some(chrono::Utc::now())),
                last_success_at: Set(Some(chrono::Utc::now())),
                next_fetch_at: Set(chrono::Utc::now()),
                created_at: Set(chrono::Utc::now()),
                failure_count: Set(0),
            }
            .insert(db)
            .await
            .expect("le flux de fixture s'insere")
            .id
        }

        /// Abonnement inséré par l'entité (patron de ./entries.rs).
        async fn abonner(db: &DatabaseConnection, user_id: i32, feed_id: i32) {
            subscription::ActiveModel {
                id: NotSet,
                user_id: Set(user_id),
                feed_id: Set(feed_id),
                created_at: Set(chrono::Utc::now()),
            }
            .insert(db)
            .await
            .expect("l'abonnement de fixture s'insere");
        }

        /// Entrée d'un flux, par l'entité, rend son `id`.
        async fn entree(db: &DatabaseConnection, feed_id: i32, identite: &str, titre: &str) -> i64 {
            entry::ActiveModel {
                id: NotSet,
                feed_id: Set(feed_id),
                identity: Set(identite.to_string()),
                title: Set(Some(titre.to_string())),
                link: Set(None),
                summary: Set(None),
                content: Set(None),
                author: Set(None),
                published_at: Set(None),
                updated_at: Set(None),
                fetched_at: Set(chrono::Utc::now()),
            }
            .insert(db)
            .await
            .expect("l'entree de fixture s'insere")
            .id
        }

        /// Les identifiants rendus, dans l'ordre.
        fn identifiants(
            rendu: &crate::embedding::search::SearchResults<crate::feeds::entries::EntryItem>,
        ) -> Vec<i64> {
            rendu.items.iter().map(|hit| hit.item.id).collect()
        }

        /// Scenario « la recherche reste dans les flux suivis » : `ana` et `ben` aux
        /// abonnements disjoints, l'entrée la plus proche de la requête est chez `ben`, et une
        /// entrée non vectorisée de chaque côté est insérée après la vectorisation. `ana` ne
        /// voit que ses entrées, par distance croissante, et `not_up_to_date` ne compte que la
        /// sienne.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_la_recherche_reste_dans_les_flux_suivis() {
            let db = base().await;
            let ana = resolve_user(&db, "ana", None).await.expect("ana existe").id;
            let ben = resolve_user(&db, "ben", None).await.expect("ben existe").id;
            let flux_ana = flux(&db, "https://exemple.ana/suivis").await;
            let flux_ben = flux(&db, "https://exemple.ben/suivis").await;
            abonner(&db, ana, flux_ana).await;
            abonner(&db, ben, flux_ben).await;
            let a1 = entree(&db, flux_ana, "a1", "Alpha loin").await;
            let a2 = entree(&db, flux_ana, "a2", "Alpha tres loin").await;
            let b1 = entree(&db, flux_ben, "b1", "Beta tres proche").await;

            let script = ScriptedProvider::nouveau("m1", 3)
                .avec_vecteur("recherche", vec![1.0, 0.0, 0.0])
                .avec_vecteur("Alpha loin", vec![1.0, 0.5, 0.0])
                .avec_vecteur("Alpha tres loin", vec![0.0, 1.0, 0.0])
                .avec_vecteur("Beta tres proche", vec![1.0, 0.05, 0.0]);
            let fournisseur = Arc::new(script);
            let service = register_feed_entries(
                EmbeddingService::new(db.clone())
                    .expect("le service d'embedding se monte")
                    .with_provider(fournisseur)
                    .expect("le fournisseur se monte"),
            )
            .expect("les entrees s'enregistrent");
            let rapport = reconcile(&service).await.expect("la vectorisation reussit");
            assert_eq!(rapport.embedded, 3, "les trois entrees vectorisees le sont");

            // Les entees non vectorisees des deux cotes : inserees apres la vectorisation,
            // leur colonne d'embedding reste nulle et perimee.
            entree(&db, flux_ana, "a3", "Alpha non vectorisee").await;
            entree(&db, flux_ben, "b2", "Beta non vectorisee").await;

            let rendu = search_entries(&service, ana, params("recherche"))
                .await
                .expect("la recherche reussit");
            assert!(!rendu.degraded, "voie vectorielle : pas de repli");
            assert_eq!(
                identifiants(&rendu),
                vec![a1, a2],
                "ses seules entrees par distance croissante ; la plus proche d'autrui ({b1}) jamais"
            );
            let distances: Vec<f64> = rendu
                .items
                .iter()
                .map(|hit| hit.distance.expect("la voie vectorielle rend une distance"))
                .collect();
            assert!(
                distances.windows(2).all(|pair| pair[0] < pair[1]),
                "distances croissantes : {distances:?}"
            );
            assert!(
                distances.first().is_some_and(|d| *d < 0.2),
                "la premiere est la plus proche des siennes : {distances:?}"
            );
            assert_eq!(
                rendu.not_up_to_date, 1,
                "le compte ne porte que l'entree non vectorisee de l'appelante, jamais celle d'autrui"
            );
        }

        /// Scenario « le repli reste dans les flux suivis » : un service sans fournisseur, un
        /// mot présent dans les deux flux. Le repli se dit (`degraded` vrai) et ne rend que les
        /// entrées de l'appelante.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_le_repli_reste_dans_les_flux_suivis() {
            let db = base().await;
            let ana = resolve_user(&db, "ana", None).await.expect("ana existe").id;
            let ben = resolve_user(&db, "ben", None).await.expect("ben existe").id;
            let flux_ana = flux(&db, "https://exemple.ana/repli").await;
            let flux_ben = flux(&db, "https://exemple.ben/repli").await;
            abonner(&db, ana, flux_ana).await;
            abonner(&db, ben, flux_ben).await;
            let a1 = entree(&db, flux_ana, "r1", "Le mot partage d'ana, premier").await;
            let a2 = entree(&db, flux_ana, "r2", "Le mot partage d'ana, second").await;
            let _b1 = entree(&db, flux_ben, "r3", "Le mot partage de ben").await;

            let service = register_feed_entries(
                EmbeddingService::new(db.clone()).expect("le service d'embedding se monte"),
            )
            .expect("les entrees s'enregistrent");
            let rendu = search_entries(&service, ana, params("partage"))
                .await
                .expect("le repli est une recherche reussie");
            assert!(rendu.degraded, "sans fournisseur, le repli se dit");
            assert_eq!(
                identifiants(&rendu),
                vec![a1, a2],
                "ses seules entrees, jamais celles du flux d'autrui"
            );
            assert!(
                rendu.items.iter().all(|hit| hit.distance.is_none()),
                "le repli rend sans distance"
            );
        }
    }
}
