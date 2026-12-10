use std::collections::BTreeMap;
use std::future::Future;

use sea_orm::{ColumnTrait, DatabaseConnection, IdenStatic};
use serde_json::Value;

use crate::auth::AuthPrincipal;
use crate::mcp::app_tool::AppTool;
use crate::mcp::error::McpError;
use crate::mcp::format::OutputFormat;
use crate::mcp::handler::OPERATIONS;
use crate::resource::AccessPolicy;
use crate::rest::RestEntity;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum McpOp {
    List,
    Get,
    Create,
    Update,
    Delete,
}

/// Type JSON d'une colonne filtrable exposé dans l'`inputSchema` de `_list` (amendement du
/// 2026-11-16, issue #78) — même mapping `ColumnType` que `rest/openapi.rs`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FilterType {
    Integer,
    Boolean,
    String,
}

/// Déclarations de colonnes d'une entité, relues en direct à chaque appel (amendement du
/// 2026-11-16, issue #78) : colonnes filtrables avec leur type JSON, noms des colonnes triables.
/// `filter_column` n'y figure pas : elle ne donne lieu qu'à la propriété `filter`, toujours
/// déclarée par le handler.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct DeclaredColumns {
    pub(crate) filterable: Vec<(String, FilterType)>,
    pub(crate) sortable: Vec<String>,
}

/// Dispatch par nom d'entité (runtime) plutôt
/// que par type : `tools/call` arrive avec un nom de méthode string, pas un type Rust.
#[async_trait::async_trait]
pub(crate) trait McpEntity: Send + Sync {
    fn resource_name(&self) -> &'static str;
    fn declared_columns(&self) -> DeclaredColumns;
    async fn call(
        &self,
        op: McpOp,
        db: &DatabaseConnection,
        principal: &AuthPrincipal,
        params: Value,
    ) -> Result<Value, McpError>;
}

struct McpEntityImpl<E>(std::marker::PhantomData<E>);

#[derive(serde::Deserialize)]
struct ListParams {
    #[serde(default)]
    page: Option<u64>,
    #[serde(default)]
    per_page: Option<u64>,
    #[serde(default)]
    filter: Option<String>,
    #[serde(default)]
    sort: Option<String>,
    #[serde(default)]
    order: Option<String>,
    /// Issue #78 (parité MCP/REST, `registry.sdd` `Handles` du 2026-11-13) : toute autre clé de
    /// l'enveloppe est un critère d'égalité par colonne, transmis brut à `rest::core::list`.
    /// Les cinq noms réservés (`page`, `per_page`, `filter`, `sort`, `order`) sont captés par les
    /// champs nommés, jamais par cette map — parité des réservés de `rest::mod.rs` sans en
    /// répéter la liste.
    #[serde(flatten)]
    criteria: serde_json::Map<String, Value>,
}

/// (Amendement du 2026-11-13, issue #78, `registry.sdd` `Handles`) — convertit la valeur JSON
/// d'un critère en texte brut pour `query::ListQuery::filters` : chaîne reprise telle quelle
/// (sans Guillemets), nombre et booléen par `Display` ; une valeur non scalaire est
/// `McpError::InvalidParams` avant toute délégation. La conversion ne valide aucune colonne —
/// la trichotomie (colonne filtrable / colonne non déclarée / nom hors entité) est décidée par
/// `rest::core::list`, seule connaissance des colonnes.
fn scalar_filter_text(name: &str, value: Value) -> Result<String, McpError> {
    match value {
        Value::String(text) => Ok(text),
        Value::Number(number) => Ok(number.to_string()),
        Value::Bool(flag) => Ok(flag.to_string()),
        _ => Err(McpError::InvalidParams(format!(
            "filter value for key `{name}` must be a scalar: string, number or boolean expected"
        ))),
    }
}

/// Scinde `sort` de son suffixe de direction `:` — MÊME sémantique que
/// `split_sort_direction` de `./../rest/mod.rs` (fonction privée là-bas, hors du `Owns` de
/// cette spec — dupliquée faute de factorisable, `[?]` consigné dans `Tasks`) : la partie
/// avant le dernier `:` est le nom de colonne, le suffixe rend ascendant s'il porte `asc` où
/// qu'il soit, descendant sinon. Sans `:`, la direction reste l'affaire du seul `order`.
#[must_use]
fn split_sort_direction(sort: Option<&str>) -> (Option<String>, Option<&'static str>) {
    let Some(sort) = sort else {
        return (None, None);
    };
    match sort.rsplit_once(':') {
        Some((name, direction)) => (
            Some(name.to_string()),
            Some(if direction.to_ascii_lowercase().contains("asc") {
                "asc"
            } else {
                "desc"
            }),
        ),
        None => (Some(sort.to_string()), None),
    }
}

/// Noms réservés par la query string de `_list` (`page`, `per_page`, `filter`, `sort`, `order`) :
/// une colonne filtrable de ce nom ferait collision dans l'`inputSchema` (amendement 2026-11-16,
/// issue #78). Refusée au `register` par `assert!`.
const RESERVED_LIST_NAMES: &[&str] = &["page", "per_page", "filter", "sort", "order"];

/// Type JSON d'une colonne filtrable — même mapping `ColumnType` que `rest/openapi.rs`
/// (`filterable_parameter_type`). `None` pour un type hors de ce mapping : la colonne n'est alors
/// pas déclarée dans le schéma (`[?]` signalé à l'arbitrage).
fn filter_type(column_type: &sea_orm::sea_query::ColumnType) -> Option<FilterType> {
    use sea_orm::sea_query::ColumnType;
    match column_type {
        ColumnType::TinyInteger | ColumnType::SmallInteger | ColumnType::Integer | ColumnType::BigInteger => {
            Some(FilterType::Integer)
        }
        ColumnType::Boolean => Some(FilterType::Boolean),
        ColumnType::Char(_) | ColumnType::String(_) | ColumnType::Text => Some(FilterType::String),
        _ => None,
    }
}

/// Nom tel que cité dans les messages de refus d'enregistrement : tronqué à 32 caractères au
///-delà (issue #86, tâche A2 — le nom invalide peut être arbitrairement long).
fn name_label(name: &str) -> String {
    if name.chars().count() > 32 {
        name.chars().take(32).collect()
    } else {
        name.to_string()
    }
}

/// Relit en direct les déclarations de `E` (amendement 2026-11-16, issue #78) : rien n'est copié
/// au registre.
fn declared_columns_of<E: RestEntity>() -> DeclaredColumns {
    DeclaredColumns {
        filterable: E::filterable_columns()
            .into_iter()
            .filter_map(|column| {
                let filter_type = filter_type(column.def().get_column_type())?;
                Some((column.as_str().to_string(), filter_type))
            })
            .collect(),
        sortable: E::sortable_columns()
            .into_iter()
            .map(|column| column.as_str().to_string())
            .collect(),
    }
}

#[derive(serde::Deserialize)]
struct IdParams {
    id: i32,
}

#[async_trait::async_trait]
impl<E: RestEntity> McpEntity for McpEntityImpl<E> {
    fn resource_name(&self) -> &'static str {
        E::resource_name()
    }

    fn declared_columns(&self) -> DeclaredColumns {
        declared_columns_of::<E>()
    }

    async fn call(
        &self,
        op: McpOp,
        db: &DatabaseConnection,
        principal: &AuthPrincipal,
        params: Value,
    ) -> Result<Value, McpError> {
        match op {
            McpOp::List => {
                let params: ListParams =
                    serde_json::from_value(params).map_err(|e| McpError::InvalidParams(e.to_string()))?;
                // Issue #78 (parité MCP/REST) : les clés libres sont des critères d'égalité par
                // colonne, scalaires convertis en texte brut ; tri et `order` explicite l'emportent
                // sur le suffixe de `sort`. Aucune validation de colonne ici — la trichotomie et le
                // plafond `MAX_FILTERS` sont décidés par `rest::core::list` sur la MÊME déclaration
                // de colonnes que la surface REST, d'où `RestError::InvalidQuery` rendu
                // `McpError::InvalidParams` par le `From` de ./error.rs.
                let mut filters: Vec<(String, String)> = Vec::with_capacity(params.criteria.len());
                for (name, value) in params.criteria {
                    filters.push((name.clone(), scalar_filter_text(&name, value)?));
                }
                // Ordre stable par nom pour une transmission déterministe, comme le
                // `list_handler` de ./../rest/mod.rs.
                filters.sort_by_key(|entry| entry.0.clone());
                let (sort, suffix_order) = split_sort_direction(params.sort.as_deref());
                let order = params.order.or_else(|| suffix_order.map(str::to_string));
                let query = crate::query::ListQuery { filters, sort, order };
                let page = crate::rest::core::list::<E>(
                    db,
                    principal,
                    params.page,
                    params.per_page,
                    params.filter.as_deref(),
                    query,
                )
                .await?;
                serde_json::to_value(page).map_err(|e| McpError::Render(e.to_string()))
            }
            McpOp::Get => {
                let params: IdParams =
                    serde_json::from_value(params).map_err(|e| McpError::InvalidParams(e.to_string()))?;
                let record = crate::rest::core::get::<E>(db, principal, params.id).await?;
                serde_json::to_value(record).map_err(|e| McpError::Render(e.to_string()))
            }
            McpOp::Create => {
                let body: E::Model =
                    serde_json::from_value(params).map_err(|e| McpError::InvalidParams(e.to_string()))?;
                let created = crate::rest::core::create::<E>(db, principal, body).await?;
                serde_json::to_value(created).map_err(|e| McpError::Render(e.to_string()))
            }
            McpOp::Update => {
                // `id` est à la fois une clé de dispatch et un champ de `E::Model` (PK SeaORM,
                // non optionnel) : les extraire via un `#[serde(flatten)]` ferait perdre `id` au
                // profit du champ nommé, laissant `E::Model` sans PK à désérialiser. On lit donc
                // `params` deux fois — une fois pour `id` seul, une fois pour le modèle complet
                // (même convention que REST : la PK du corps est de toute façon écrasée par
                // `core::update`, cf. `rest/core.rs`).
                let IdParams { id } = serde_json::from_value(params.clone())
                    .map_err(|e| McpError::InvalidParams(e.to_string()))?;
                let body: E::Model =
                    serde_json::from_value(params).map_err(|e| McpError::InvalidParams(e.to_string()))?;
                let updated = crate::rest::core::update::<E>(db, principal, id, body).await?;
                serde_json::to_value(updated).map_err(|e| McpError::Render(e.to_string()))
            }
            McpOp::Delete => {
                let params: IdParams =
                    serde_json::from_value(params).map_err(|e| McpError::InvalidParams(e.to_string()))?;
                crate::rest::core::delete::<E>(db, principal, params.id).await?;
                Ok(Value::Null)
            }
        }
    }
}

/// Registre des entités montées sur le serveur MCP, avec le format de sortie choisi une fois
/// pour toute l'app (cf. `OutputFormat`).
///
/// `entities` est un `BTreeMap` (arbitré 2026-09-29) : l'ordre d'exposition est l'ordre
/// croissant des `resource_name`, stable entre exécutions — `tools/list` (`handler.rs`) itère
/// `entities.values()` dans cet ordre sans le retrier.
pub struct McpToolRegistry {
    pub(crate) format: OutputFormat,
    pub(crate) entities: BTreeMap<&'static str, Box<dyn McpEntity>>,
    /// Outils applicatifs de l'hôte (issue #86) : `BTreeMap` trié par nom, comme `entities` —
    /// `tools/list` n'a pas à retrier.
    pub(crate) tools: BTreeMap<String, AppTool>,
}

impl McpToolRegistry {
    /// Construit un registre vide (aucune entité montée) avec le format de sortie
    /// choisi une fois pour toute l'app ; les entités s'ajoutent ensuite par
    /// [`register`](Self::register).
    #[must_use]
    pub fn new(format: OutputFormat) -> Self {
        Self {
            format,
            entities: BTreeMap::new(),
            tools: BTreeMap::new(),
        }
    }

    /// Enregistre les 5 tools (`{resource_name}_list`, `_get`, `_create`, `_update`, `_delete`)
    /// pour `E`, sous la clé `E::resource_name()`, et rend `&mut Self` pour l'enchaînement.
    ///
    /// # Panics
    ///
    /// Refuse toute collision de clé par `assert!` explicite (arbitré 2026-09-29, `registry.sdd`
    /// `Must` « une clé déjà présente fait échouer `register` ») : un `resource_name` déjà
    /// enregistré — y compris par le même type enregistré deux fois — est une erreur de
    /// programmation détectée au démarrage, même logique que la collision refusée au montage du
    /// routeur REST (`rest/mod.rs`) et dans l'`IrRegistry`. Plus aucun remplacement silencieux,
    /// aucune re-registration idempotente ; le message cite le nom en collision.
    ///
    /// Refuse aussi symétriquement (issue #86, tâche A2) une entité dont l'un des cinq noms
    /// générés `{resource_name}{suffixe}` existe déjà parmi les outils applicatifs : le message
    /// cite ce nom d'outil ; `register_tool` refuse la collision inverse, l'ordre des deux
    /// appels ne décide jamais du gagnant.
    ///
    /// Refuse enfin (issue #105) une entité dont une colonne filtrable est d'un type hors
    /// {entier, booléen, texte}, c'est-à-dire sans facette dans le mapping `filter_type` de
    /// `declared_columns` : la colonne ne serait jamais annoncée dans le schéma de `_list`, et
    /// un filtre sur elle serait incohérent avec sa déclaration. Le message cite la colonne et
    /// le nom de l'entité, comme le refus des noms réservés.
    pub fn register<E: RestEntity>(&mut self) -> &mut Self {
        let name = E::resource_name();
        assert!(
            !self.entities.contains_key(name),
            "`{name}` is already registered in the MCP tool registry — duplicate `resource_name` \
             (the same entity type registered twice counts) is a programming error, refusing to \
             register it a second time"
        );
        for column in E::filterable_columns() {
            let column_name = column.as_str();
            assert!(
                !RESERVED_LIST_NAMES.contains(&column_name),
                "`{name}` declares a filterable column named `{column_name}` — `page`, `per_page`, \
                 `filter`, `sort` and `order` are reserved by the list query string, refusing to \
                 register it"
            );
            assert!(
                filter_type(column.def().get_column_type()).is_some(),
                "`{name}` declares a filterable column `{column_name}` of an unsupported type — \
                 only integer, boolean and text columns are filterable over MCP (the same mapping \
                 `declared_columns` uses for the `_list` schema); refusing to register an entity \
                 whose filterable column could never be advertised"
            );
        }
        for (suffix, _) in OPERATIONS {
            let tool_name = format!("{name}{suffix}");
            assert!(
                !self.tools.contains_key(&tool_name),
                "`{tool_name}` is already registered as an app tool — entity `{name}` generates a \
                 tool of that name (suffix `{suffix}`) and `tools/call` dispatches by suffix: the \
                 registration order must never decide the winner, refusing to register the entity"
            );
        }
        self.entities
            .insert(name, Box::new(McpEntityImpl::<E>(std::marker::PhantomData)));
        self
    }

    /// Enregistre un outil applicatif (non CRUD, hors parité REST/MCP — `mcp.md` `DEC-1`) sous
    /// son `name` dans `tools` : construit l'`AppTool` (`app_tool.rs`) de la `description`,
    /// l'`input_schema`, la `policy` et le `handler` donnés, et rend `&mut Self` pour
    /// l'enchaînement. L'enregistrement n'évalue aucune politique et ne valide aucun argument :
    /// il n'enregistre que, et refuse par `assert!` les noms invalides ou en collision, message
    /// citant le nom (même logique que `register`, arbitré 2026-09-29).
    ///
    /// # Panics
    ///
    /// Trois refus d'enregistrement, erreurs de programmation détectées au démarrage :
    ///
    /// - nom invalide : vide, plus de 128 caractères, ou portant un caractère hors
    ///   `[A-Za-z0-9_-]` (ensemble sûr pour tout client MCP) — le message cite le nom, tronqué à
    ///   32 caractères au-delà ;
    /// - outil applicatif de ce nom déjà enregistré (aucune collision entre outils applicatifs) ;
    /// - nom égal à `{resource_name}{suffixe}` pour une entité déjà enregistrée et un suffixe
    ///   des cinq outils générés (suffixes de `OPERATIONS` de ./handler.rs)
    ///   — `register::<E>` refuse la collision symétrique, `tools/call` découpant le nom par
    ///   suffixe.
    ///
    /// Les paniques d'`AppTool::new` (schéma JSON invalide, `AccessPolicy::OwnerOnly`) se
    /// propagent telles quelles. Aucun des trois refus ne modifie le registre.
    pub fn register_tool<F, Fut>(
        &mut self,
        name: impl Into<String>,
        description: impl Into<String>,
        input_schema: Value,
        policy: AccessPolicy,
        handler: F,
    ) -> &mut Self
    where
        F: Fn(DatabaseConnection, AuthPrincipal, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, McpError>> + Send + 'static,
    {
        let name = name.into();
        let label = name_label(&name);
        assert!(
            !name.is_empty()
                && name.chars().count() <= 128
                && name
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-'),
            "`{label}`: app tool names must be non-empty, at most 128 characters restricted to \
             `[A-Za-z0-9_-]` (a safe set for every MCP client), refusing to register it"
        );
        assert!(
            !self.tools.contains_key(&name),
            "`{name}` is already registered in the MCP tool registry — a duplicate app tool name \
             is a programming error, refusing to register it a second time"
        );
        for entity_name in self.entities.keys() {
            for (suffix, _) in OPERATIONS {
                assert!(
                    name != format!("{entity_name}{suffix}"),
                    "`{name}` collides with the generated tool `{name}` of entity `{entity_name}` \
                     (suffix `{suffix}`) — `tools/call` dispatches by suffix, the registration \
                     order must never decide the winner, refusing to register it"
                );
            }
        }
        let tool = AppTool::new(name.clone(), description.into(), input_schema, policy, handler);
        self.tools.insert(name, tool);
        self
    }
}

#[cfg(test)]
mod tests;
