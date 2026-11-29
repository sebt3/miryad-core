//! Vue type-érasée d'une table vectorisée (`./target.sdd`, DSD `miryad-core/embedding`,
//! `FR-1`, `DEC-12`) : où écrire, quoi vectoriser, où chercher par mot-clé. La lecture y est
//! une lecture **système** : aucune politique d'accès ici, la recherche porte la sienne
//! (`./search.sdd`).

use async_trait::async_trait;
use sea_orm::ActiveModelTrait;
use sea_orm::ActiveValue;
use sea_orm::ColumnTrait;
use sea_orm::DatabaseConnection;
use sea_orm::DbErr;
use sea_orm::IntoActiveModel;
use sea_orm::Iterable;
use sea_orm::PrimaryKeyToColumn;
use sea_orm::QueryFilter as _;
use sea_orm::Value;
use std::marker::PhantomData;

use crate::embedding::error::EmbeddingError;
use crate::embedding::source::Declaration;
use crate::embedding::source::EmbeddableResource;
use crate::embedding::source::declaration;

/// Vue type-érasée d'une table vectorisée (`./target.sdd`, `Exposes`) : où écrire, quoi
/// vectoriser, où chercher par mot-clé. Commune aux ressources (`ResourceTarget`) et aux entrées
/// de flux (`../feeds/vector.sdd`).
// Pas encore d'appelant : consommé par la case E9 (./reconcile.sdd) et les cases E12/E13
// (./search.sdd), vérifiés dans leurs Tasks — allow admis par ./mod.sdd (case E17 le retire).
#[allow(dead_code)]
#[async_trait]
pub(crate) trait Target: Send + Sync {
    /// Nom de la table vectorisée, sans schéma.
    fn table(&self) -> &str;

    /// Colonne de clé primaire de la table.
    fn id_column(&self) -> &str;

    /// Colonnes sources, dans l'ordre où le texte est lu.
    fn source_columns(&self) -> &[String];

    /// Texte d'`embedding_text` de chaque ligne **présente** dont l'identifiant est demandé ;
    /// les identifiants absents ou hors de la plage `i32` sont omis, l'ordre est indifférent,
    /// une liste vide ne fait aucune requête (`./target.sdd`, `Must`). Lecture système :
    /// aucune politique d'accès ici, la recherche porte la sienne (`./search.sdd`).
    ///
    /// # Errors
    ///
    /// Tout `DbErr` nu levé par la lecture.
    async fn texts(&self, db: &DatabaseConnection, ids: &[i64]) -> Result<Vec<(i64, String)>, DbErr>;
}

/// La cible d'une ressource vectorisée (`./target.sdd`, `Exposes`) : la déclaration lue au
/// montage par `declaration::<E>()`, plus la marque du type d'entité pour lire les lignes.
// Pas encore d'appelant hors tests : consommé par la case E9 (./reconcile.sdd) et les cases
// E12/E13 (./search.sdd) — allow admis par ./mod.sdd (case E17 le retire).
#[allow(dead_code)]
pub(crate) struct ResourceTarget<E: EmbeddableResource> {
    /// Déclaration validée à la construction : table, colonne de clé, colonnes sources.
    declaration: Declaration,
    /// Marque du type d'entité, jamais instanciée ; `fn() -> E` rend la structure `Send + Sync`
    /// sans imposer de borne supplémentaire à `E`.
    entity: PhantomData<fn() -> E>,
}

impl<E: EmbeddableResource> ResourceTarget<E> {
    /// Construit la cible depuis la déclaration de `E`, validée par `declaration::<E>()`
    /// (`./target.sdd`, `Exposes`).
    ///
    /// # Errors
    ///
    /// [`EmbeddingError::InvalidDeclaration`] nommant la règle violée par la déclaration.
    // Pas encore d'appelant hors tests : consommé par la case E9 (./reconcile.sdd) et les cases
    // E12/E13 (./search.sdd) — allow admis par ./mod.sdd (case E17 le retire).
    #[allow(dead_code)]
    pub(crate) fn new() -> Result<Self, EmbeddingError> {
        Ok(Self {
            declaration: declaration::<E>()?,
            entity: PhantomData,
        })
    }
}

#[async_trait]
impl<E: EmbeddableResource> Target for ResourceTarget<E> {
    fn table(&self) -> &str {
        &self.declaration.table
    }

    fn id_column(&self) -> &str {
        &self.declaration.id_column
    }

    fn source_columns(&self) -> &[String] {
        &self.declaration.source_columns
    }

    async fn texts(&self, db: &DatabaseConnection, ids: &[i64]) -> Result<Vec<(i64, String)>, DbErr> {
        // La clé des ressources est un `i32` (`RestEntity`) : un identifiant hors de cette plage
        // ne peut désigner aucune ligne et n'entre pas dans la requête.
        let values: Vec<i32> = ids.iter().filter_map(|id| <i32>::try_from(*id).ok()).collect();
        if values.is_empty() {
            return Ok(Vec::new());
        }
        // `declaration` a validé au montage qu'une variante de clé primaire existe ; repli
        // conservateur : sans colonne lisible, aucune ligne ne peut être appariée.
        let Some(id_column) = <E::PrimaryKey as Iterable>::iter()
            .next()
            .map(PrimaryKeyToColumn::into_column)
        else {
            return Ok(Vec::new());
        };
        let rows = E::find().filter(id_column.is_in(values)).all(db).await?;
        let mut texts = Vec::with_capacity(rows.len());
        for row in rows {
            let id = match row.clone().into_active_model().get(id_column) {
                ActiveValue::Set(Value::Int(Some(id))) | ActiveValue::Unchanged(Value::Int(Some(id))) => {
                    i64::from(id)
                }
                // Une ligne lue par l'entité porte sa clé ; toute autre valeur est un
                // appariement impossible, l'identifiant est omis.
                _ => continue,
            };
            texts.push((id, E::embedding_text(&row)));
        }
        Ok(texts)
    }
}

#[cfg(test)]
mod tests {
    use crate::embedding::error::EmbeddingError;

    /// Extrait la règle nommée par une `InvalidDeclaration` ; tout autre rendu est un échec.
    fn invalid_rule(result: Result<(), EmbeddingError>) -> &'static str {
        match result {
            Err(EmbeddingError::InvalidDeclaration(rule)) => rule,
            other => panic!("une InvalidDeclaration était attendue, rendu : {other:?}"),
        }
    }

    /// Entité vectorisée valide (Scenario 1) : table `declared_rows`, clé `id`, colonnes
    /// déclarées `title`, `summary`, `body` dans cet ordre.
    mod declared {
        use crate::embedding::source::EmbeddableResource;
        use crate::resource::{AccessPolicy, MiryadResource};
        use sea_orm::entity::prelude::*;
        use serde::{Deserialize, Serialize};

        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
        #[sea_orm(table_name = "declared_rows")]
        pub struct Model {
            #[sea_orm(primary_key)]
            pub id: i32,
            pub title: String,
            pub summary: Option<String>,
            pub body: String,
        }

        #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
        pub enum Relation {}

        impl ActiveModelBehavior for ActiveModel {}

        impl MiryadResource for Entity {
            fn resource_name() -> &'static str {
                "declared_rows"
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
                vec![Column::Title, Column::Summary, Column::Body]
            }
        }
    }

    /// Entité à déclaration invalide (Scenario 1) : aucune colonne source déclarée, règle
    /// `columns`.
    mod nameless {
        use crate::embedding::source::EmbeddableResource;
        use crate::resource::{AccessPolicy, MiryadResource};
        use sea_orm::entity::prelude::*;
        use serde::{Deserialize, Serialize};

        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
        #[sea_orm(table_name = "nameless_rows")]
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
                "nameless_rows"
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
                Vec::new()
            }
        }
    }

    /// Ressource à texte surchargé (Scenario 2) : `embedding_text` lit la colonne déclarée
    /// `title` et la pare d'un préfixe reconnaissable.
    mod noted {
        use crate::embedding::source::EmbeddableResource;
        use crate::resource::{AccessPolicy, MiryadResource};
        use sea_orm::entity::prelude::*;
        use serde::{Deserialize, Serialize};

        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
        #[sea_orm(table_name = "noted_rows")]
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
                "noted_rows"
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
            fn embedding_text(model: &Model) -> String {
                format!("texte surchargé pour {}", model.title)
            }
        }
    }

    /// Scenario « la cible reflète la déclaration » : sur l'entité valide, `ResourceTarget::new`
    /// rend la table, la colonne de clé et les colonnes déclarées dans l'ordre ; sur l'entité
    /// invalide, `InvalidDeclaration` nommant `columns`.
    #[test]
    fn scenario_la_cible_reflete_la_declaration() {
        use super::ResourceTarget;
        use super::Target;
        let target =
            ResourceTarget::<declared::Entity>::new().expect("la cible de l'entité valide se construit");
        assert_eq!(target.table(), "declared_rows");
        assert_eq!(target.id_column(), "id");
        assert_eq!(
            target.source_columns(),
            ["title".to_string(), "summary".to_string(), "body".to_string()],
            "les colonnes déclarées, dans l'ordre"
        );
        assert_eq!(
            invalid_rule(super::ResourceTarget::<nameless::Entity>::new().map(|_| ())),
            "columns",
            "une entité sans colonne source doit être refusée par la règle columns"
        );
    }

    /// Scenario « les textes des lignes présentes » : deux lignes en base SQLite, un
    /// identifiant absent et `i64::MAX` dans la demande → deux couples, chacun au texte
    /// exactement surchargé de sa ligne.
    #[tokio::test]
    async fn scenario_les_textes_des_lignes_presentes() {
        use super::ResourceTarget;
        use super::Target;
        use sea_orm::ActiveModelTrait;
        use sea_orm::ActiveValue::Set;
        use sea_orm::ConnectionTrait;
        use sea_orm::Database;
        use sea_orm::Schema;
        let db = Database::connect("sqlite::memory:")
            .await
            .expect("une base SQLite en mémoire doit se connecter");
        let schema = Schema::new(db.get_database_backend());
        db.execute(&schema.create_table_from_entity(noted::Entity))
            .await
            .expect("la table noted_rows se pose");
        noted::ActiveModel {
            id: Set(1),
            title: Set("Premier".to_string()),
        }
        .insert(&db)
        .await
        .expect("la première ligne se pose");
        noted::ActiveModel {
            id: Set(2),
            title: Set("Seconde".to_string()),
        }
        .insert(&db)
        .await
        .expect("la seconde ligne se pose");
        let target =
            ResourceTarget::<noted::Entity>::new().expect("la cible de la ressource surchargée se construit");
        let mut got = target
            .texts(&db, &[1, 2, 999, i64::MAX])
            .await
            .expect("texts rend les couples des lignes présentes");
        got.sort();
        assert_eq!(
            got,
            vec![
                (1, "texte surchargé pour Premier".to_string()),
                (2, "texte surchargé pour Seconde".to_string()),
            ],
            "deux couples au texte surchargé exact ; l'absent 999 et i64::MAX sont omis"
        );
    }

    /// Scenario « aucun identifiant, aucune requête » : sur un `MockDatabase` sans attente, une
    /// liste vide rend une liste vide sans qu'aucune requête n'atteigne la base (journal vide).
    #[tokio::test]
    async fn scenario_aucun_identifiant_aucune_requete() {
        use super::ResourceTarget;
        use super::Target;
        use sea_orm::DbBackend;
        use sea_orm::MockDatabase;
        let db = MockDatabase::new(DbBackend::Postgres).into_connection();
        let target =
            ResourceTarget::<declared::Entity>::new().expect("la cible de l'entité valide se construit");
        let got = target
            .texts(&db, &[])
            .await
            .expect("une liste vide rend la liste vide");
        assert!(got.is_empty(), "aucun couple pour aucune demande : {got:?}");
        assert!(
            db.into_transaction_log().is_empty(),
            "aucune requête ne doit atteindre la base"
        );
    }
}
