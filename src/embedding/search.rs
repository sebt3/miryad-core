//! Recherche sémantique sous la politique de lecture (`./search.sdd`, DSD
//! `miryad-core/embedding`, `FR-6`, `DEC-1`, `DEC-4`, `DEC-10`, `DEC-11`) : la seule recherche
//! de la crate — exacte, par distance cosinus, filtre d'accès dans la **même** requête, repli
//! par mot-clé signalé. REST, MCP, module d'agents et flux la reprennent.

use sea_orm::ActiveModelTrait;
use sea_orm::ActiveValue;
use sea_orm::ColumnTrait;
use sea_orm::Condition;
use sea_orm::ConnectionTrait as _;
use sea_orm::EntityTrait;
use sea_orm::IntoActiveModel;
use sea_orm::Iterable;
use sea_orm::PrimaryKeyToColumn;
use sea_orm::QueryFilter as _;
use sea_orm::TryGetable;
use sea_orm::Value;
use sea_orm::sea_query::Alias;
use sea_orm::sea_query::BinOper;
use sea_orm::sea_query::CaseStatement;
use sea_orm::sea_query::Expr;
use sea_orm::sea_query::ExprTrait;
use sea_orm::sea_query::Func;
use sea_orm::sea_query::Order;
use sea_orm::sea_query::Query;
use std::collections::HashMap;
use std::fmt;
use std::time::Duration;
use tracing::warn;

use crate::auth::principal::AuthPrincipal;
use crate::embedding::config::EmbeddingService;
use crate::embedding::error::EmbeddingError;
use crate::embedding::error::EmbeddingFailure;
use crate::embedding::provider::embed_checked;
use crate::embedding::provider::vector_literal;
use crate::embedding::source::EmbeddableResource;
use crate::embedding::source::declaration;
use crate::embedding::target::Target;
use crate::rbac::ListAccess;
use crate::rbac::list_access;
use crate::users::resolve_user;

/// Limite de recherche par défaut quand le paramètre est absent (`./search.sdd`, `Exposes`).
pub const DEFAULT_SEARCH_LIMIT: u64 = 10;
/// Limite maximale acceptée — toute limite plus haute est ramenée à cette borne
/// (`./search.sdd`, `Exposes`).
pub const MAX_SEARCH_LIMIT: u64 = 50;
/// Longueur maximale de la requête, en octets (`./search.sdd`, `Exposes`).
pub const MAX_QUERY_BYTES: usize = 2_048;
/// Seuil maximal accepté pour `max_distance` — la distance cosinus ne dépasse pas 2
/// (`./search.sdd`, `Accepts`).
const MAX_DISTANCE: f64 = 2.0;
/// Colonne de vecteur posée par `./migration.sdd` — nom fixe de la crate, jamais une valeur
/// d'appelant.
const COLONNE_VECTEUR: &str = "embedding";
/// Colonne de modèle posée par `./migration.sdd`.
const COLONNE_MODELE: &str = "embedding_model";

/// Les paramètres d'une recherche, tels que reçus d'une surface (`./search.sdd`, `Exposes`).
#[derive(Clone, Default)]
pub struct SearchParams {
    /// Texte cherché ; les espaces de bord sont retirés par `validate`.
    pub query: String,
    /// Nombre de résultats voulus ; absent = `DEFAULT_SEARCH_LIMIT`, ramené dans
    /// `1..=MAX_SEARCH_LIMIT`.
    pub limit: Option<u64>,
    /// Distance cosinus maximale acceptée ; absent = aucun seuil.
    pub max_distance: Option<f64>,
}

/// Le `Debug` ne montre jamais la requête (`./search.sdd`, `Exposes`) : seul son volume.
impl fmt::Debug for SearchParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SearchParams")
            .field("query", &format_args!("<{} octets>", self.query.len()))
            .field("limit", &self.limit)
            .field("max_distance", &self.max_distance)
            .finish()
    }
}

/// Un résultat de recherche : le modèle (ou la clé, côté `search_ids`) et sa distance cosinus ;
/// `None` dans le repli par mot-clé (`./search.sdd`, `Exposes`).
#[derive(Clone, Debug, serde::Serialize)]
pub struct SearchHit<T> {
    /// L'élément rendu.
    pub item: T,
    /// Distance cosinus de la requête, `None` quand la recherche est en repli.
    pub distance: Option<f64>,
}

/// Les résultats d'une recherche (`./search.sdd`, `Exposes`).
#[derive(Clone, Debug, serde::Serialize)]
pub struct SearchResults<T> {
    /// Les résultats, dans l'ordre rendu par la recherche.
    pub items: Vec<SearchHit<T>>,
    /// Vrai quand le repli par mot-clé a servi — jamais un repli silencieux.
    pub degraded: bool,
    /// Nombre de lignes **de la condition d'accès** non à jour (`DEC-10`).
    pub not_up_to_date: u64,
}

/// Les paramètres après `validate` (`./search.sdd`, `Exposes`).
#[derive(Clone, Debug)]
pub(crate) struct ValidParams {
    pub(crate) query: String,
    pub(crate) limit: u64,
    pub(crate) max_distance: Option<f64>,
}

/// Contrôle des paramètres avant toute requête (`./search.sdd`, `Must`).
///
/// # Errors
///
/// [`EmbeddingError::InvalidQuery`] : `"query"` si la requête, espaces de bord retirés, est
/// vide ou de plus de [`MAX_QUERY_BYTES`] ; `"max_distance"` si le seuil est non fini,
/// négatif ou supérieur à 2.
pub(crate) fn validate(params: SearchParams) -> Result<ValidParams, EmbeddingError> {
    let SearchParams {
        query,
        limit,
        max_distance,
    } = params;
    let query = query.trim().to_string();
    if query.is_empty() || query.len() > MAX_QUERY_BYTES {
        return Err(EmbeddingError::InvalidQuery("query"));
    }
    let limit = match limit {
        None => DEFAULT_SEARCH_LIMIT,
        Some(0) => 1,
        Some(n) if n > MAX_SEARCH_LIMIT => MAX_SEARCH_LIMIT,
        Some(n) => n,
    };
    if max_distance.is_some_and(|seuil| !seuil.is_finite() || seuil < 0.0 || seuil > MAX_DISTANCE) {
        return Err(EmbeddingError::InvalidQuery("max_distance"));
    }
    Ok(ValidParams {
        query,
        limit,
        max_distance,
    })
}

/// Repli vectoriel indisponible : placeholder du repli par mot-clé — la case E13
/// (`./search.sdd`, Scenarios 6 à 8) porte la règle réelle (`ILIKE` sur les colonnes sources,
/// `not_up_to_date`). En attendant, la voie dégradée ne rend aucune ligne mais se dit :
/// `degraded` vrai, catégorie fixe tracée en `warn!`, jamais la requête.
fn repli<T>(categorie: &str) -> SearchResults<T> {
    warn!(
        categorie = %categorie,
        "recherche sémantique en repli : voie vectorielle indisponible"
    );
    SearchResults {
        items: Vec::new(),
        degraded: true,
        not_up_to_date: 0, // compte sous condition : case E13
    }
}

/// La recherche sous la politique de lecture de `E` (`./search.sdd`, `Exposes`).
///
/// # Errors
///
/// [`EmbeddingFailure::Invalid`] : refus de `validate`, table non enregistrée
/// (`InvalidDeclaration("not_registered")`), ou politique de lecture refusant l'appelant
/// ([`EmbeddingError::Forbidden`], avant tout appel au fournisseur). [`EmbeddingFailure::Db`] :
/// toute erreur de la base sur `resolve_user`, `list_access`, la recherche ou la relecture.
pub async fn search<E: EmbeddableResource>(
    service: &EmbeddingService,
    principal: &AuthPrincipal,
    params: SearchParams,
) -> Result<SearchResults<E::Model>, EmbeddingFailure> {
    let valide = validate(params)?;
    let declaration = declaration::<E>()?;
    let Some(cible) = service.target(&declaration.table) else {
        return Err(EmbeddingFailure::Invalid(EmbeddingError::InvalidDeclaration(
            "not_registered",
        )));
    };
    let db = service.db();
    let user = resolve_user(db, &principal.subject, principal.email.as_deref())
        .await
        .map_err(EmbeddingFailure::Db)?;
    let condition = match list_access::<E>(db, &user).await.map_err(EmbeddingFailure::Db)? {
        ListAccess::Forbidden => {
            return Err(EmbeddingFailure::Invalid(EmbeddingError::Forbidden));
        }
        ListAccess::Unrestricted => Condition::all(),
        ListAccess::FilterByOwner(filtre) => filtre,
    };
    let rendu = search_ids::<E, i32>(service, cible, condition.clone(), &valide).await?;
    let cles: Vec<i32> = rendu.items.iter().map(|hit| hit.item).collect();
    let modeles: HashMap<i32, E::Model> = if cles.is_empty() {
        HashMap::new()
    } else {
        // La clé de la ressource est un `i32` (`RestEntity`) ; `declaration` a validé au
        // montage qu'une variante de clé primaire existe ; repli conservateur : sans colonne
        // lisible, aucune ligne ne peut être appariée, comme dans `./target.sdd`.
        let Some(colonne) = <E::PrimaryKey as Iterable>::iter()
            .next()
            .map(PrimaryKeyToColumn::into_column)
        else {
            return Err(EmbeddingFailure::Invalid(EmbeddingError::InvalidDeclaration(
                "columns",
            )));
        };
        E::find()
            .filter(condition)
            .filter(colonne.is_in(cles))
            .all(db)
            .await
            .map_err(EmbeddingFailure::Db)?
            .into_iter()
            .filter_map(|modele| {
                let (ActiveValue::Set(Value::Int(Some(cle)))
                | ActiveValue::Unchanged(Value::Int(Some(cle)))) =
                    modele.clone().into_active_model().get(colonne)
                else {
                    // Une ligne lue par l'entité porte sa clé ; toute autre valeur est un
                    // appariement impossible, le modèle est omis.
                    return None;
                };
                Some((cle, modele))
            })
            .collect::<HashMap<i32, E::Model>>()
    };
    let items = rendu
        .items
        .iter()
        .filter_map(|hit| {
            par_cle(&modeles, hit.item).map(|item| SearchHit {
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

/// Lecture d'une clé dans la table des modèles relus ; l'absence est un modèle disparu, omis
/// (`./search.sdd`, `Must`), jamais une erreur.
fn par_cle<T>(modeles: &HashMap<i32, T>, cle: i32) -> Option<T>
where
    T: Clone,
{
    modeles.get(&cle).cloned()
}

/// Le moteur commun, borné par `condition` (`./search.sdd`, `Exposes`) : la voie vectorielle,
/// puis le repli. `I` est le type de la clé de la cible (`i32` ou `i64`).
pub(crate) async fn search_ids<E: EntityTrait, I>(
    service: &EmbeddingService,
    target: &dyn Target,
    condition: Condition,
    params: &ValidParams,
) -> Result<SearchResults<I>, EmbeddingFailure>
where
    I: TryGetable + Clone,
{
    let _ = core::marker::PhantomData::<E>;
    let Some(fournisseur) = service.provider() else {
        return Ok(repli::<I>("fournisseur_absent")); // case E13 : repli par mot-clé
    };
    let modele = fournisseur.model_id().to_string();
    let dimensions = i32::try_from(fournisseur.dimensions())
        .map_err(|_| EmbeddingFailure::Invalid(EmbeddingError::InvalidConfig("dimensions")))?;
    let vecteur = match tokio::time::timeout(
        Duration::from_secs(service.limits().query_timeout_secs),
        embed_checked(fournisseur, std::slice::from_ref(&params.query)),
    )
    .await
    {
        Err(_elapsed) => return Ok(repli::<I>("delai_depasse")), // case E13 : repli par mot-clé
        Ok(Err(_)) => return Ok(repli::<I>("fournisseur_defaillant")), // case E13
        Ok(Ok(mut embeddings)) => match embeddings.pop() {
            Some(embedding) => embedding.vector,
            None => return Ok(repli::<I>("vecteur_invalide")), // case E13
        },
    };
    let db = service.db();
    let table = Alias::new(target.table());
    // Le nom de la clé vient de la déclaration validée au montage (`./target.sdd`) : Aliases
    // portés, jamais un nom d'appelant non contrôlé.
    let cle = Expr::col((table.clone(), Alias::new(target.id_column())));
    let vecteur_col = Expr::col((table.clone(), COLONNE_VECTEUR));
    let modele_col = Expr::col((table, COLONNE_MODELE));
    // `vector_dims(embedding) = d` : le garde du `CASE` comme filtre — une distance entre
    // dimensions différentes est une erreur PostgreSQL (`./search.sdd`, `Must`).
    let garde = Func::cust(Alias::new("vector_dims"))
        .arg(vecteur_col.clone())
        .eq(Expr::val(dimensions));
    let distance = Expr::Case(Box::new(CaseStatement::new().case(
        garde.clone(),
        vecteur_col.clone().binary(
            BinOper::Custom("<=>"),
            Expr::val(vector_literal(&vecteur)).cast_as(Alias::new("vector")),
        ),
    )));
    let mut select = Query::select();
    select
        .expr_as(cle.clone(), Alias::new("cle"))
        .expr_as(distance.clone(), Alias::new("distance"))
        .from(Alias::new(target.table()))
        .cond_where(condition)
        .and_where(vecteur_col.is_not_null())
        .and_where(modele_col.eq(Expr::val(modele)))
        .and_where(garde);
    if let Some(seuil) = params.max_distance {
        select.and_where(distance.clone().lte(Expr::val(seuil)));
    }
    select
        .order_by_expr(distance, Order::Asc)
        .order_by_expr(cle, Order::Asc)
        .limit(params.limit);
    let lignes = db.query_all(&select).await.map_err(EmbeddingFailure::Db)?;
    let mut items = Vec::with_capacity(lignes.len());
    for ligne in &lignes {
        let cle: I = ligne.try_get("", "cle").map_err(EmbeddingFailure::Db)?;
        let distance: Option<f64> = ligne.try_get("", "distance").map_err(EmbeddingFailure::Db)?;
        items.push(SearchHit { item: cle, distance });
    }
    Ok(SearchResults {
        items,
        degraded: false,
        not_up_to_date: 0, // compte sous condition : case E13
    })
}

#[cfg(test)]
mod tests {
    use super::MAX_QUERY_BYTES;
    use super::SearchHit;
    use super::SearchParams;
    use super::search;
    use crate::auth::principal::AuthPrincipal;
    use crate::auth::principal::PrincipalSource;
    use crate::embedding::config::EmbeddingService;
    use crate::embedding::error::EmbeddingError;
    use crate::embedding::error::EmbeddingFailure;
    use crate::embedding::test_support::ScriptedProvider;
    use sea_orm::DbBackend;
    use sea_orm::MockDatabase;
    use std::sync::Arc;

    /// Entité des voies vectorielles : table `search_notes(id, title)`, lecture `Public`,
    /// colonne source `title`.
    mod notes {
        use crate::embedding::source::EmbeddableResource;
        use crate::resource::{AccessPolicy, MiryadResource};
        use sea_orm::entity::prelude::*;
        use serde::{Deserialize, Serialize};

        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
        #[sea_orm(table_name = "search_notes")]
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
                "search_notes"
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

    /// Ressource `OwnerOnly` (Scenario « l'accès borne la recherche ») : table
    /// `search_owned_notes(id, title, owner_id)`.
    mod owned {
        use crate::embedding::source::EmbeddableResource;
        use crate::resource::{AccessPolicy, MiryadResource};
        use sea_orm::entity::prelude::*;
        use serde::{Deserialize, Serialize};

        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
        #[sea_orm(table_name = "search_owned_notes")]
        pub struct Model {
            #[sea_orm(primary_key)]
            pub id: i32,
            pub title: String,
            pub owner_id: i32,
        }

        #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
        pub enum Relation {}

        impl ActiveModelBehavior for ActiveModel {}

        impl MiryadResource for Entity {
            fn resource_name() -> &'static str {
                "search_owned_notes"
            }
            fn read_policy() -> AccessPolicy {
                AccessPolicy::OwnerOnly
            }
            fn write_policy() -> AccessPolicy {
                AccessPolicy::OwnerOnly
            }
            fn owner_column() -> Option<Column> {
                Some(Column::OwnerId)
            }
        }

        impl EmbeddableResource for Entity {
            fn embedding_columns() -> Vec<Column> {
                vec![Column::Title]
            }
        }
    }

    /// Ressource `AdminOnly` (Scenario « l'accès borne la recherche ») : table
    /// `search_admin_notes(id, title)`.
    mod adminres {
        use crate::embedding::source::EmbeddableResource;
        use crate::resource::{AccessPolicy, MiryadResource};
        use sea_orm::entity::prelude::*;
        use serde::{Deserialize, Serialize};

        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
        #[sea_orm(table_name = "search_admin_notes")]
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
                "search_admin_notes"
            }
            fn read_policy() -> AccessPolicy {
                AccessPolicy::AdminOnly
            }
            fn write_policy() -> AccessPolicy {
                AccessPolicy::AdminOnly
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

    /// Principal d'appel, sans charge utile utile ici.
    fn principal(sujet: &str) -> AuthPrincipal {
        AuthPrincipal {
            subject: sujet.to_string(),
            email: None,
            preferred_username: None,
            source: PrincipalSource::ApiToken { token_id: 1 },
        }
    }

    /// Extrait la borne nommée par un refus en `InvalidQuery` ; tout autre rendu est un échec.
    fn regle_refus(rendu: Result<impl std::fmt::Debug, EmbeddingFailure>) -> &'static str {
        match rendu {
            Err(EmbeddingFailure::Invalid(EmbeddingError::InvalidQuery(regle))) => regle,
            other => panic!("un InvalidQuery nommant la borne fautive était attendu, rendu : {other:?}"),
        }
    }

    /// Scenario « les paramètres invalides sont refusés avant tout » : sur un `MockDatabase`
    /// sans attente, une requête vide, blanche, de 2049 octets, puis le seuil `-0.1`, `2.1`,
    /// `NaN` — six `InvalidQuery` nommant le paramètre, sans qu'aucune requête n'atteigne la
    /// base et sans aucun appel au fournisseur.
    #[tokio::test]
    async fn scenario_les_parametres_invalides_sont_refuses_avant_tout() {
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let temoin = db.clone();
        let fournisseur = Arc::new(ScriptedProvider::nouveau("m1", 4));
        let service = EmbeddingService::new(db)
            .expect("la base PostgreSQL fictive se monte")
            .with_provider(fournisseur.clone())
            .expect("le fournisseur se monte")
            .register::<notes::Entity>()
            .expect("la table s'enregistre");
        let valide = SearchParams {
            query: "recherche".to_string(),
            limit: None,
            max_distance: None,
        };
        let cas: Vec<(SearchParams, &str)> = vec![
            (
                SearchParams {
                    query: String::new(),
                    ..valide.clone()
                },
                "query",
            ),
            (
                SearchParams {
                    query: "   ".to_string(),
                    ..valide.clone()
                },
                "query",
            ),
            (
                SearchParams {
                    query: "a".repeat(MAX_QUERY_BYTES + 1),
                    ..valide.clone()
                },
                "query",
            ),
            (
                SearchParams {
                    query: "recherche".to_string(),
                    limit: None,
                    max_distance: Some(-0.1),
                },
                "max_distance",
            ),
            (
                SearchParams {
                    query: "recherche".to_string(),
                    limit: None,
                    max_distance: Some(2.1),
                },
                "max_distance",
            ),
            (
                SearchParams {
                    query: "recherche".to_string(),
                    limit: None,
                    max_distance: Some(f64::NAN),
                },
                "max_distance",
            ),
        ];
        assert_eq!(cas.len(), 6, "les six refus du Scenario sont couverts");
        for (params, regle) in cas {
            let rendu = search::<notes::Entity>(&service, &principal("alice"), params).await;
            assert_eq!(regle_refus(rendu), regle, "la borne fautive doit être nommée");
        }
        assert!(
            temoin.into_transaction_log().is_empty(),
            "aucune requete ne doit atteindre la base"
        );
        assert!(
            fournisseur.appels().is_empty(),
            "aucun appel au fournisseur n'est fait"
        );
    }

    /// Tests exigeant PostgreSQL + pgvector : convention de `./test_support.sdd`, banc
    /// `MIRYAD_TEST_PG_URL=… cargo test --all-features -- --ignored banc_pg`.
    mod banc_pg {
        use super::SearchHit;
        use super::SearchParams;
        use super::adminres;
        use super::notes;
        use super::owned;
        use super::principal;
        use super::search;
        use crate::embedding::config::EmbeddingService;
        use crate::embedding::error::EmbeddingError;
        use crate::embedding::error::EmbeddingFailure;
        use crate::embedding::migration::add_embedding_columns;
        use crate::embedding::reconcile::reconcile;
        use crate::embedding::test_support::ScriptedProvider;
        use crate::embedding::test_support::pg_db;
        use crate::migration::Migrator;
        use crate::users::resolve_user;
        use crate::users::sync_group_memberships;
        use sea_orm::ConnectionTrait;
        use sea_orm::DatabaseConnection;
        use sea_orm_migration::MigratorTrait;
        use std::sync::Arc;

        /// Schéma neuf : les tables de la crate (`Migrator::up` — comptes, groupes, groupe
        /// `admin` seedé), puis `search_notes` avec ses colonnes d'embedding.
        async fn base_recherche() -> DatabaseConnection {
            let db = pg_db().await;
            Migrator::up(&db, None)
                .await
                .expect("les tables de la crate se posent sur le banc");
            db.execute_unprepared("CREATE TABLE search_notes (id integer PRIMARY KEY, title text NOT NULL)")
                .await
                .expect("la table search_notes se pose");
            add_embedding_columns(&db, "search_notes", &["title"])
                .await
                .expect("les colonnes d'embedding se posent sur le banc");
            db
        }

        /// Pose la ligne `(id, titre)` de `search_notes`.
        async fn inserer(db: &DatabaseConnection, cle: i32, titre: &str) {
            let titre_sql = titre.replace('\'', "''");
            db.execute_unprepared(&format!(
                "INSERT INTO search_notes (id, title) VALUES ({cle}, '{titre_sql}')"
            ))
            .await
            .expect("la ligne se pose");
        }

        /// Le service sur `db` avec le fournisseur `fournisseur` et `search_notes` enregistree.
        fn service_notes(db: &DatabaseConnection, fournisseur: Arc<ScriptedProvider>) -> EmbeddingService {
            EmbeddingService::new(db.clone())
                .expect("la base PostgreSQL se monte")
                .with_provider(fournisseur)
                .expect("le fournisseur se monte")
                .register::<notes::Entity>()
                .expect("la table s'enregistre")
        }

        /// Les clés rendues, dans l'ordre.
        fn cles<T: Clone>(resultats: &[SearchHit<T>], cle: impl Fn(&T) -> i32) -> Vec<i32> {
            resultats.iter().map(|hit| cle(&hit.item)).collect()
        }

        /// Scenario « les plus proches d'abord, bornés » : soixante lignes vectorisées sous
        /// `m1` (dimension 3), la plus proche la clé 1 ; une recherche sans limite rend 10
        /// résultats, puis `0` en rend 1, `3` en rend 3, `1000` en rend 50 — distances
        /// croissantes et `degraded` faux à chaque fois.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_les_plus_proches_d_abord_bornes() {
            let db = base_recherche().await;
            let mut script =
                ScriptedProvider::nouveau("m1", 3).avec_vecteur("recherche", vec![1.0, 0.0, 0.0]);
            for numero in 1..=60_i32 {
                script = script.avec_vecteur(
                    &format!("note {numero}"),
                    vec![1.0, f64::from(numero) * 0.01, 0.0],
                );
            }
            let fournisseur = Arc::new(script);
            for numero in 1..=60_i32 {
                inserer(&db, numero, &format!("note {numero}")).await;
            }
            let service = service_notes(&db, Arc::clone(&fournisseur));
            let rapport = reconcile(&service)
                .await
                .expect("la vectorisation des 60 lignes reussit");
            assert_eq!(rapport.embedded, 60, "les soixante lignes sont vectorisees");

            for (limite, attendu) in [(None, 10_usize), (Some(0), 1), (Some(3), 3), (Some(1000), 50)] {
                let rendu = search::<notes::Entity>(
                    &service,
                    &principal("alice"),
                    SearchParams {
                        query: "recherche".to_string(),
                        limit: limite,
                        max_distance: None,
                    },
                )
                .await
                .expect("la recherche reussit");
                assert_eq!(
                    rendu.items.len(),
                    attendu,
                    "limite {limite:?} : {attendu} résultats"
                );
                assert!(!rendu.degraded, "voie vectorielle : pas de repli");
                let distances: Vec<f64> = rendu
                    .items
                    .iter()
                    .map(|hit| hit.distance.expect("la voie vectorielle rend une distance"))
                    .collect();
                assert!(
                    distances.windows(2).all(|pair| pair[0] < pair[1]),
                    "les distances sont croissantes : {distances:?}"
                );
                let attendu_cles: Vec<i32> =
                    (1..=i32::try_from(attendu).expect("dans la plage i32")).collect();
                assert_eq!(
                    cles(&rendu.items, |modele| modele.id),
                    attendu_cles,
                    "les {attendu} plus proches, par clé croissante ici"
                );
            }
        }

        /// Scenario « l'accès borne la recherche » : deux comptes, la ligne d'autrui est la
        /// plus proche ; un non-admin ne voit que les siennes, l'`AdminOnly` rend `003` sans
        /// appel au fournisseur ; un admin (groupe `admin`) voit tout.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_l_acces_borne_la_recherche() {
            let db = pg_db().await;
            Migrator::up(&db, None)
                .await
                .expect("les tables de la crate se posent sur le banc");
            db.execute_unprepared(
                "CREATE TABLE search_owned_notes (id integer PRIMARY KEY, title text NOT NULL, owner_id integer NOT NULL)",
            )
            .await
            .expect("la table OwnerOnly se pose");
            add_embedding_columns(&db, "search_owned_notes", &["title"])
                .await
                .expect("les colonnes d'embedding se posent");
            db.execute_unprepared(
                "CREATE TABLE search_admin_notes (id integer PRIMARY KEY, title text NOT NULL)",
            )
            .await
            .expect("la table AdminOnly se pose");
            add_embedding_columns(&db, "search_admin_notes", &["title"])
                .await
                .expect("les colonnes d'embedding se posent");

            let script = ScriptedProvider::nouveau("m1", 3)
                .avec_vecteur("recherche", vec![1.0, 0.0, 0.0])
                .avec_vecteur("a moi", vec![1.0, 0.5, 0.0])
                .avec_vecteur("a autrui", vec![1.0, 0.05, 0.0])
                .avec_vecteur("sous administration", vec![1.0, 0.2, 0.0]);
            let fournisseur = Arc::new(script);
            let alice = resolve_user(&db, "alice", None).await.expect("alice existe");
            let bob = resolve_user(&db, "bob", None).await.expect("bob existe");
            db.execute_unprepared(&format!(
                "INSERT INTO search_owned_notes (id, title, owner_id) VALUES (1, 'a moi', {}), (2, 'a autrui', {})",
                alice.id, bob.id
            ))
            .await
            .expect("les lignes des deux comptes se posent");
            db.execute_unprepared(
                "INSERT INTO search_admin_notes (id, title) VALUES (1, 'sous administration')",
            )
            .await
            .expect("la ligne admin se pose");
            let service = EmbeddingService::new(db.clone())
                .expect("la base PostgreSQL se monte")
                .with_provider(fournisseur.clone())
                .expect("le fournisseur se monte")
                .register::<owned::Entity>()
                .expect("la table OwnerOnly s'enregistre")
                .register::<adminres::Entity>()
                .expect("la table AdminOnly s'enregistre");
            let rapport = reconcile(&service).await.expect("la vectorisation reussit");
            assert_eq!(rapport.embedded, 3, "les trois lignes sont vectorisees");
            let params = || SearchParams {
                query: "recherche".to_string(),
                limit: None,
                max_distance: None,
            };

            let rendu = search::<owned::Entity>(&service, &principal("alice"), params())
                .await
                .expect("la recherche OwnerOnly reussit");
            assert_eq!(
                cles(&rendu.items, |modele| modele.id),
                vec![1],
                "seules les lignes de l'appelant, jamais la plus proche d'autrui"
            );
            assert!(!rendu.degraded, "voie vectorielle");

            let appels_avant = fournisseur.appels().len();
            let rendu = search::<adminres::Entity>(&service, &principal("alice"), params()).await;
            match rendu {
                Err(EmbeddingFailure::Invalid(EmbeddingError::Forbidden)) => {}
                other => panic!("un refus Forbidden était attendu, rendu : {other:?}"),
            }
            assert_eq!(
                fournisseur.appels().len(),
                appels_avant,
                "le refus precede tout appel au fournisseur"
            );

            sync_group_memberships(&db, alice.id, &["admin".to_string()])
                .await
                .expect("alice devient admin du groupe admin");
            let rendu = search::<owned::Entity>(&service, &principal("alice"), params())
                .await
                .expect("la recherche de l'admin reussit");
            assert_eq!(
                cles(&rendu.items, |modele| modele.id),
                vec![2, 1],
                "l'admin voit tout, la plus proche (celle d'autrui) d'abord"
            );
            let rendu = search::<adminres::Entity>(&service, &principal("alice"), params())
                .await
                .expect("l'admin accède à l'AdminOnly");
            assert_eq!(rendu.items.len(), 1, "la ligne admin est visible");
        }

        /// Scenario « le seuil écarte les lointains » : trois lignes aux distances 0, 0.3 et 1
        /// ; un seuil de 0.5 en rend deux, aucun seuil les rend toutes les trois.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_le_seuil_ecarte_les_lointains() {
            let db = base_recherche().await;
            let script = ScriptedProvider::nouveau("m1", 3)
                .avec_vecteur("recherche", vec![1.0, 0.0, 0.0])
                .avec_vecteur("identique", vec![1.0, 0.0, 0.0])
                // `0.7² + 0.51 = 1` : vecteur unitaire à distance cosinus 0.3 de la requête.
                .avec_vecteur("medio", vec![0.7, (0.51_f64).sqrt(), 0.0])
                .avec_vecteur("lointain", vec![0.0, 1.0, 0.0]);
            let fournisseur = Arc::new(script);
            inserer(&db, 1, "identique").await;
            inserer(&db, 2, "medio").await;
            inserer(&db, 3, "lointain").await;
            let service = service_notes(&db, Arc::clone(&fournisseur));
            let rapport = reconcile(&service).await.expect("la vectorisation reussit");
            assert_eq!(rapport.embedded, 3, "les trois lignes sont vectorisees");

            let rendu = search::<notes::Entity>(
                &service,
                &principal("alice"),
                SearchParams {
                    query: "recherche".to_string(),
                    limit: None,
                    max_distance: Some(0.5),
                },
            )
            .await
            .expect("la recherche avec seuil reussit");
            assert_eq!(
                cles(&rendu.items, |modele| modele.id),
                vec![1, 2],
                "les deux lignes <= 0.5"
            );
            let distances: Vec<f64> = rendu
                .items
                .iter()
                .map(|hit| hit.distance.expect("une distance"))
                .collect();
            assert!(
                distances.first().is_some_and(|d| d.abs() < 1e-6),
                "la distance de la ligne identique vaut 0"
            );
            assert!(
                distances.get(1).is_some_and(|d| (d - 0.3).abs() < 1e-3),
                "la distance de la ligne medio vaut 0.3 : {distances:?}"
            );
            assert!(!rendu.degraded);

            let rendu = search::<notes::Entity>(
                &service,
                &principal("alice"),
                SearchParams {
                    query: "recherche".to_string(),
                    limit: None,
                    max_distance: None,
                },
            )
            .await
            .expect("la recherche sans seuil reussit");
            assert_eq!(
                cles(&rendu.items, |modele| modele.id),
                vec![1, 2, 3],
                "sans seuil, les trois"
            );
        }

        /// Scenario « modèles et dimensions étrangers sont ignorés, une ligne périmée reste »
        /// : sous seuil, seules les lignes du modèle et de la dimension courants reviennent,
        /// la `stale` comprise, et aucune erreur de dimension ne fuite.
        #[tokio::test]
        #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
        async fn scenario_modeles_et_dimensions_etrangers_sont_ignores_une_ligne_perimee_reste() {
            let db = base_recherche().await;
            let script = ScriptedProvider::nouveau("m1", 3)
                .avec_vecteur("recherche", vec![1.0, 0.0, 0.0])
                .avec_vecteur("courant", vec![1.0, 0.2, 0.0])
                .avec_vecteur("perimee", vec![1.0, 0.4, 0.0])
                .avec_vecteur("autre modele", vec![1.0, 0.01, 0.0])
                .avec_vecteur("autre dimension", vec![1.0, 0.01, 0.0]);
            let fournisseur = Arc::new(script);
            inserer(&db, 1, "courant").await;
            inserer(&db, 2, "perimee").await;
            inserer(&db, 3, "autre modele").await;
            inserer(&db, 4, "autre dimension").await;
            let service = service_notes(&db, Arc::clone(&fournisseur));
            let rapport = reconcile(&service).await.expect("la vectorisation reussit");
            assert_eq!(rapport.embedded, 4, "les quatre lignes sont vectorisees par m1");
            db.execute_unprepared("UPDATE search_notes SET embedding_stale = true WHERE id = 2")
                .await
                .expect("la ligne 2 est marquee perimee");
            db.execute_unprepared("UPDATE search_notes SET embedding_model = 'm2' WHERE id = 3")
                .await
                .expect("la ligne 3 passe sous un autre modele");
            db.execute_unprepared("UPDATE search_notes SET embedding = '[1,0]'::vector WHERE id = 4")
                .await
                .expect("la ligne 4 passe en dimension 2");

            let rendu = search::<notes::Entity>(
                &service,
                &principal("alice"),
                SearchParams {
                    query: "recherche".to_string(),
                    limit: None,
                    max_distance: Some(0.5),
                },
            )
            .await
            .expect("aucune erreur : le CASE garde la distance des dimensions étrangères");
            assert_eq!(
                cles(&rendu.items, |modele| modele.id),
                vec![1, 2],
                "seules les lignes du modele et de la dimension courants, la perimee comprise"
            );
            assert!(!rendu.degraded, "voie vectorielle : pas de repli");
        }
    }
}
