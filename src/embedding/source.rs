//! Déclaration d'une ressource vectorisée (`./source.sdd`) — contrat optionnel
//! `EmbeddableResource`, texte par défaut d'une ligne et validation des noms interpolés en SQL.

use sea_orm::ActiveModelTrait;
use sea_orm::ActiveValue;
use sea_orm::ColumnTrait;
use sea_orm::ColumnType;
use sea_orm::IdenStatic;
use sea_orm::IntoActiveModel;
use sea_orm::Iterable;
use sea_orm::PrimaryKeyToColumn;
use sea_orm::Value;

use crate::embedding::error::EmbeddingError;
use crate::rest::RestEntity;

/// Nombre maximal de colonnes sources d'une déclaration (`./source.sdd`, `Must`).
const MAX_SOURCE_COLUMNS: usize = 16;

/// Les noms d'index et de déclencheur préfixent la table de `miryad_embedding_` : 63 octets
/// au total, la table est bornée à 46 (`./source.sdd`, `Must`).
const MAX_TABLE_NAME_BYTES: usize = 46;

/// Limite d'identité PostgreSQL (`./source.sdd`, `Must`).
const MAX_COLUMN_NAME_BYTES: usize = 63;

/// Contrat qu'une `MiryadResource` implémente pour être vectorisée (DSD
/// `miryad-core/embedding`, `FR-1`).
///
/// Une surcharge d'[`EmbeddableResource::embedding_text`] ne lit **que** les colonnes déclarées
/// par [`EmbeddableResource::embedding_columns`] sur la ligne qu'elle reçoit : lire d'autres
/// colonnes laisserait un vecteur périmé sans signal dès qu'une autre colonne change
/// (DSD `miryad-core/embedding`, `DEC-6`). Ajouter une colonne source à une table vectorisée
/// demande une migration (`./migration.sdd`).
pub trait EmbeddableResource: RestEntity {
    /// Colonnes sources dont le texte est vectorisé, dans l'ordre où il est lu.
    #[must_use]
    fn embedding_columns() -> Vec<Self::Column>;

    /// Texte de la ligne à confier au fournisseur — défaut [`default_text`]. Une surcharge qui
    /// lit autre chose que les [`embedding_columns`](Self::embedding_columns) déclarées laisse un
    /// vecteur périmé sans signal (`DEC-6`).
    #[must_use]
    fn embedding_text(model: &Self::Model) -> String {
        default_text::<Self>(model)
    }
}

/// Texte par défaut de `model` : pour chaque colonne déclarée dans l'ordre, sa valeur chaîne non
/// nulle dont les espaces de bord sont retirés, les vides écartées, le tout joint par `"\n\n"`
/// (`./source.sdd`, `Must`).
#[must_use]
pub fn default_text<E: EmbeddableResource>(model: &E::Model) -> String {
    let active = model.clone().into_active_model();
    let mut parts: Vec<String> = Vec::new();
    for column in E::embedding_columns() {
        let value = match active.get(column) {
            ActiveValue::Set(value) | ActiveValue::Unchanged(value) => value,
            // Une ligne construite depuis un Model a toute colonne posée ; NotSet est une
            // valeur absente, traitée comme nulle.
            ActiveValue::NotSet => continue,
        };
        let text = match value {
            Value::String(Some(text)) => text,
            Value::Char(Some(character)) => character.to_string(),
            // Nul (String/Char à `None`) ou hors texte : aucune valeur à joindre. Le type non
            // texte est écarté par `declaration` en amont, jamais par un panic ici.
            _ => continue,
        };
        let trimmed = text.trim();
        if trimmed.is_empty() {
            continue;
        }
        parts.push(trimmed.to_string());
    }
    parts.join("\n\n")
}

/// Déclaration lue depuis le type d'entité, prête à être interpolée en SQL (`./source.sdd`).
// Les champs n'ont pas encore d'appelant : consommés par la case E7 (./target.sdd,
// `ResourceTarget`) — allow admis par ./mod.sdd (case E17 les retire).
#[allow(dead_code)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Declaration {
    /// Nom de la table de l'entité, sans schéma.
    pub(crate) table: String,
    /// Colonne de clé primaire de l'entité.
    pub(crate) id_column: String,
    /// Colonnes sources déclarées, dans l'ordre.
    pub(crate) source_columns: Vec<String>,
}

/// Lit la déclaration d'une [`EmbeddableResource`] depuis son type seul, sans lire la base, et
/// la valide (`./source.sdd`, `Must`).
///
/// # Errors
///
/// Rend [`EmbeddingError::InvalidDeclaration`] nommant la règle violée : `"schema"` (l'entité
/// déclare un nom de schéma), `"table_name"`, `"columns"` (aucune colonne, plus de seize, ou un
/// doublon), `"column_name"` ou `"column_type"` (type autre que `Char`, `String` ou `Text`).
// Pas encore d'appelant : consommé par la case E7 (./target.sdd, `ResourceTarget::new`) —
// allow admis par ./mod.sdd (case E17 le retire).
#[allow(dead_code)]
pub(crate) fn declaration<E: EmbeddableResource>() -> Result<Declaration, EmbeddingError> {
    let entity = E::default();
    if entity.schema_name().is_some() {
        return Err(EmbeddingError::InvalidDeclaration("schema"));
    }
    let table = entity.table_name();
    check_table_name(table)?;
    let columns = E::embedding_columns();
    if columns.is_empty() || columns.len() > MAX_SOURCE_COLUMNS {
        return Err(EmbeddingError::InvalidDeclaration("columns"));
    }
    let names: Vec<&str> = columns.iter().map(IdenStatic::as_str).collect();
    for (index, name) in names.iter().enumerate() {
        if names
            .iter()
            .skip(index.saturating_add(1))
            .any(|other| other == name)
        {
            return Err(EmbeddingError::InvalidDeclaration("columns"));
        }
    }
    let id_column = <E::PrimaryKey as Iterable>::iter()
        .next()
        .map(PrimaryKeyToColumn::into_column)
        // Une entité sans variante de clé primaire est inexprimable par
        // `DeriveEntityModel` ; repli conservateur sur la règle des colonnes.
        .ok_or(EmbeddingError::InvalidDeclaration("columns"))?;
    check_column_name(id_column.as_str())?;
    let mut source_columns = Vec::with_capacity(columns.len());
    for column in &columns {
        check_column_name(column.as_str())?;
        let def = column.def();
        match def.get_column_type() {
            ColumnType::Char(_) | ColumnType::String(_) | ColumnType::Text => {}
            _ => return Err(EmbeddingError::InvalidDeclaration("column_type")),
        }
        source_columns.push(column.as_str().to_string());
    }
    Ok(Declaration {
        table: table.to_string(),
        id_column: id_column.as_str().to_string(),
        source_columns,
    })
}

/// Vrai si `name` est une identité SQL interpolable sûre : `[a-z_][a-z0-9_]*` de `max_bytes`
/// octets au plus (`./source.sdd`, `Must`).
fn is_safe_identifier(name: &str, max_bytes: usize) -> bool {
    let bytes = name.as_bytes();
    bytes.len() <= max_bytes
        && bytes
            .first()
            .is_some_and(|byte| *byte == b'_' || byte.is_ascii_lowercase())
        && bytes
            .iter()
            .all(|byte| *byte == b'_' || byte.is_ascii_lowercase() || byte.is_ascii_digit())
}

/// Valide un nom de table interpolé en SQL : `[a-z_][a-z0-9_]*` de 46 octets au plus (les noms
/// d'index et de déclencheur préfixent la table de `miryad_embedding_`, `./source.sdd`).
///
/// # Errors
///
/// Rend [`EmbeddingError::InvalidDeclaration("table_name")`] hors de cette forme.
// Pas encore d'appelant : consommé par la case E6 (./migration.sdd, garde avant requête) —
// allow admis par ./mod.sdd (case E17 le retire).
#[allow(dead_code)]
pub(crate) fn check_table_name(name: &str) -> Result<(), EmbeddingError> {
    if is_safe_identifier(name, MAX_TABLE_NAME_BYTES) {
        Ok(())
    } else {
        Err(EmbeddingError::InvalidDeclaration("table_name"))
    }
}

/// Valide un nom de colonne interpolé en SQL : `[a-z_][a-z0-9_]*` de 63 octets au plus
/// (`./source.sdd`).
///
/// # Errors
///
/// Rend [`EmbeddingError::InvalidDeclaration("column_name")`] hors de cette forme.
// Pas encore d'appelant : consommé par la case E6 (./migration.sdd, garde avant requête) —
// allow admis par ./mod.sdd (case E17 le retire).
#[allow(dead_code)]
pub(crate) fn check_column_name(name: &str) -> Result<(), EmbeddingError> {
    if is_safe_identifier(name, MAX_COLUMN_NAME_BYTES) {
        Ok(())
    } else {
        Err(EmbeddingError::InvalidDeclaration("column_name"))
    }
}

#[cfg(test)]
mod tests {
    use super::Declaration;
    use super::EmbeddableResource;
    use super::check_column_name;
    use super::check_table_name;
    use super::declaration;
    use crate::embedding::error::EmbeddingError;

    /// Extrait la règle nommée par une `InvalidDeclaration` ; tout autre rendu est un échec.
    fn invalid_rule(result: Result<Declaration, EmbeddingError>) -> &'static str {
        match result {
            Err(EmbeddingError::InvalidDeclaration(rule)) => rule,
            other => panic!("une InvalidDeclaration était attendue, rendu : {other:?}"),
        }
    }

    /// Entité du premier scénario : déclare `title`, `summary` (nullable) et `body`, dans cet
    /// ordre ; `secret` n'est pas déclarée.
    mod articles {
        use super::super::EmbeddableResource;
        use crate::resource::{AccessPolicy, MiryadResource};
        use sea_orm::entity::prelude::*;
        use serde::{Deserialize, Serialize};

        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
        #[sea_orm(table_name = "articles")]
        pub struct Model {
            #[sea_orm(primary_key)]
            pub id: i32,
            pub title: String,
            pub summary: Option<String>,
            pub body: String,
            pub secret: String,
        }

        #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
        pub enum Relation {}

        impl ActiveModelBehavior for ActiveModel {}

        impl MiryadResource for Entity {
            fn resource_name() -> &'static str {
                "articles"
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

    /// Entité qui surcharge `embedding_text` (Scenario 3).
    mod overriden {
        use super::super::EmbeddableResource;
        use crate::resource::{AccessPolicy, MiryadResource};
        use sea_orm::entity::prelude::*;
        use serde::{Deserialize, Serialize};

        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
        #[sea_orm(table_name = "overriden")]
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
                "overriden"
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

    /// Entité sans colonne déclarée (Scenario 5, règle `columns`).
    mod no_columns {
        use super::super::EmbeddableResource;
        use crate::resource::{AccessPolicy, MiryadResource};
        use sea_orm::entity::prelude::*;
        use serde::{Deserialize, Serialize};

        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
        #[sea_orm(table_name = "no_columns")]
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
                "no_columns"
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

    /// Entité à colonne répétée (Scenario 5, règle `columns`).
    mod dupe_columns {
        use super::super::EmbeddableResource;
        use crate::resource::{AccessPolicy, MiryadResource};
        use sea_orm::entity::prelude::*;
        use serde::{Deserialize, Serialize};

        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
        #[sea_orm(table_name = "dupe_columns")]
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
                "dupe_columns"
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
                vec![Column::Title, Column::Title]
            }
        }
    }

    /// Entité à colonne entière déclarée (Scenario 5, règle `column_type`).
    mod numeric_column {
        use super::super::EmbeddableResource;
        use crate::resource::{AccessPolicy, MiryadResource};
        use sea_orm::entity::prelude::*;
        use serde::{Deserialize, Serialize};

        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
        #[sea_orm(table_name = "numeric_column")]
        pub struct Model {
            #[sea_orm(primary_key)]
            pub id: i32,
            pub count: i32,
        }

        #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
        pub enum Relation {}

        impl ActiveModelBehavior for ActiveModel {}

        impl MiryadResource for Entity {
            fn resource_name() -> &'static str {
                "numeric_column"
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
                vec![Column::Count]
            }
        }
    }

    /// Entité à table de 47 octets (Scenario 5, règle `table_name`).
    mod long_table {
        use super::super::EmbeddableResource;
        use crate::resource::{AccessPolicy, MiryadResource};
        use sea_orm::entity::prelude::*;
        use serde::{Deserialize, Serialize};

        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
        #[sea_orm(table_name = "embedding_test_table_with_a_name_of_exactly_47z")]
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
                "long_table"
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

    /// Entité déclarant un nom de schéma (Scenario 5, règle `schema`).
    mod with_schema {
        use super::super::EmbeddableResource;
        use crate::resource::{AccessPolicy, MiryadResource};
        use sea_orm::entity::prelude::*;
        use serde::{Deserialize, Serialize};

        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeriveEntityModel)]
        #[sea_orm(schema_name = "public", table_name = "schemed")]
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
                "schemed"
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

    /// Scenario « le texte par défaut suit les colonnes déclarées » : `title` sans ses espaces
    /// de bord, `"\n\n"`, `body` ; le `summary` nul et la colonne non déclarée `secret` n'y
    /// figurent pas.
    #[test]
    fn scenario_le_texte_par_defaut_suivra_les_colonnes_declarees() {
        let row = articles::Model {
            id: 1,
            title: "  Titre  ".to_string(),
            summary: None,
            body: "Le corps de l'article".to_string(),
            secret: "confidentiel".to_string(),
        };
        let text = articles::Entity::embedding_text(&row);
        assert_eq!(text, "Titre\n\nLe corps de l'article");
        assert!(
            !text.contains("confidentiel"),
            "une colonne non déclarée ne doit pas figurer dans le texte : {text}"
        );
    }

    /// Scenario « une ligne sans texte rend une chaîne vide » : colonnes déclarées vides ou
    /// blanches → la chaîne vide.
    #[test]
    fn scenario_une_ligne_sans_texte_rend_une_chaine_vide() {
        let row = articles::Model {
            id: 2,
            title: "   ".to_string(),
            summary: Some("  ".to_string()),
            body: String::new(),
            secret: "peu importe".to_string(),
        };
        assert_eq!(articles::Entity::embedding_text(&row), "");
    }

    /// Scenario « une surcharge remplace le défaut » : c'est le texte de la surcharge qui est
    /// rendu.
    #[test]
    fn scenario_une_surcharge_remplace_le_defaut() {
        let row = overriden::Model {
            id: 1,
            title: "x".to_string(),
        };
        assert_eq!(overriden::Entity::embedding_text(&row), "texte surchargé pour x");
    }

    /// Scenario « une déclaration valide est lue » : nom de table, colonne de clé primaire et
    /// trois colonnes sources dans l'ordre.
    #[test]
    fn scenario_une_declaration_valide_est_lue() {
        assert_eq!(
            declaration::<articles::Entity>(),
            Ok(Declaration {
                table: "articles".to_string(),
                id_column: "id".to_string(),
                source_columns: vec!["title".to_string(), "summary".to_string(), "body".to_string()],
            })
        );
    }

    /// Scenario « les déclarations invalides sont refusées » : sans colonne → `columns`,
    /// doublon → `columns`, colonne entière → `column_type`, table de 47 octets → `table_name`,
    /// nom de schéma → `schema`.
    #[test]
    fn scenario_les_declarations_invalides_sont_refusees() {
        assert_eq!(
            invalid_rule(declaration::<no_columns::Entity>()),
            "columns",
            "une déclaration sans colonne source doit nommer la règle columns"
        );
        assert_eq!(
            invalid_rule(declaration::<dupe_columns::Entity>()),
            "columns",
            "une colonne répétée doit nommer la règle columns"
        );
        assert_eq!(
            invalid_rule(declaration::<numeric_column::Entity>()),
            "column_type",
            "une colonne entière doit nommer la règle column_type"
        );
        assert_eq!(
            sea_orm::EntityName::table_name(&long_table::Entity).len(),
            47,
            "la table de test doit bien faire 47 octets"
        );
        assert_eq!(
            invalid_rule(declaration::<long_table::Entity>()),
            "table_name",
            "une table de 47 octets doit nommer la règle table_name"
        );
        assert_eq!(
            invalid_rule(declaration::<with_schema::Entity>()),
            "schema",
            "une entité qui déclare un schéma doit nommer la règle schema"
        );
    }

    /// Scenario « les noms hostiles sont refusés » : les cinq noms sont refusés aux deux
    /// contrôles ; les bornes positives (table de 46 octets, colonne de 63) sont acceptées.
    #[test]
    fn scenario_les_noms_hostiles_sont_refuses() {
        let hostile: Vec<String> = vec![
            "a\"; drop table x; --".to_string(),
            "Titre".to_string(),
            "1a".to_string(),
            String::new(),
            "a".repeat(64),
        ];
        for name in &hostile {
            assert!(
                matches!(
                    check_table_name(name),
                    Err(EmbeddingError::InvalidDeclaration("table_name"))
                ),
                "le nom {name:?} doit être refusé comme nom de table"
            );
            assert!(
                matches!(
                    check_column_name(name),
                    Err(EmbeddingError::InvalidDeclaration("column_name"))
                ),
                "le nom {name:?} doit être refusé comme nom de colonne"
            );
        }
        assert_eq!(check_table_name(&format!("t{}", "a".repeat(45))), Ok(()));
        assert_eq!(check_column_name(&format!("c{}", "a".repeat(62))), Ok(()));
    }
}
