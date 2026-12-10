//! Logique métier des 5 opérations CRUD génériques, indépendante d'axum — utilisée par les
//! handlers REST (`rest/mod.rs`) et par les tools MCP (feature 6), pour ne jamais dupliquer les
//! règles RBAC/pagination/injection de propriétaire entre les deux surfaces d'API.

use sea_orm::{
    ActiveModelTrait, ColumnTrait, Condition, DatabaseConnection, IntoActiveModel, Iterable, ModelTrait,
    PaginatorTrait, PrimaryKeyToColumn, QueryFilter, QueryOrder,
};

use crate::auth::AuthPrincipal;
use crate::query::{ListQuery, MAX_FILTERS, PagedResult, Pagination};
use crate::rbac::{ListAccess, can_create, can_read, can_write, list_access, static_verdict};
use crate::resource::AccessPolicy;
use crate::rest::RestEntity;
use crate::rest::error::RestError;
use crate::users::resolve_user;
use sea_orm::IdenStatic;
use std::str::FromStr;

/// `rest/core.sdd` (amendement du 2026-11-13, issue #77, arbitré 2026-11-14) — une `DbErr` dont
/// `sql_err()` est une violation de contrainte unique (détection SQLite codes 1555/2067 et
/// PostgreSQL 23505, portée par `sea_orm::DbErr::sql_err`, précédent `lymaille/resource_module.rs`)
/// est une décision de l'appelant : `RestError::UniqueViolation` (`MRD-REST-007`), dont le corps ne
/// cite ni la contrainte, ni la colonne, ni la valeur. Toute autre `DbErr` (NOT NULL, clé étrangère,
/// panne) reste `RestError::Database` (`MRD-REST-003`). La traduction n'existe qu'ici, appelée par
/// `create` et `update` seulement : `From<DbErr> for RestError` demeure le passage nu, pour que les
/// chemins de lecture et internes ne traduisent jamais une violation.
fn unique_violation_or_database(err: sea_orm::DbErr) -> RestError {
    if matches!(err.sql_err(), Some(sea_orm::SqlErr::UniqueConstraintViolation(_))) {
        RestError::UniqueViolation
    } else {
        RestError::Database(err)
    }
}

// rest/core.sdd `Must` : `E::PrimaryKey::iter()` ne peut être vide sous la bound PK `i32` — `expect` inatteignable compilable.
#[allow(clippy::expect_used)]
pub(crate) fn primary_key_column<E: RestEntity>() -> E::Column {
    E::PrimaryKey::iter()
        .next()
        .expect("RestEntity assumes exactly one primary key column")
        .into_column()
}

/// `Model::into_active_model()` (généré par `DeriveEntityModel`) marque tous les champs
/// `Unchanged`, pas `Set` — pertinent pour un modèle relu depuis la base, pas pour un corps de
/// requête PUT/POST qu'on veut écrire tel quel. `ActiveModelTrait::update()` n'inclut que les
/// champs `Set` dans la clause `SET` ; sans ce passage, un `PUT` n'écrirait aucune colonne
/// (`insert()` fonctionne quand même car il traite `Unchanged` comme une valeur à insérer, mais
/// `update()` ne le fait pas).
pub(crate) fn mark_all_set<E: RestEntity>(mut active: E::ActiveModel) -> E::ActiveModel {
    for col in E::Column::iter() {
        if let Some(value) = active.get(col).into_value() {
            active.set(col, value);
        }
    }
    active
}

/// `rest/core.sdd` (amendement du 2026-11-13, issue #78) — convertit la valeur brute d'un critère
/// selon le type SQL déclaré de la colonne : entiers, booléen (`true`/`false`), texte. `None` —
/// type hors contrat ou valeur non convertible — devient `RestError::InvalidQuery` chez l'appelant,
/// le message nomme la colonne, jamais la valeur.
fn typed_filter_value<E: RestEntity>(column: E::Column, raw: &str) -> Option<sea_orm::Value> {
    let def = column.def();
    match def.get_column_type() {
        sea_orm::ColumnType::TinyInteger => i8::from_str(raw).ok().map(|v| sea_orm::Value::TinyInt(Some(v))),
        sea_orm::ColumnType::SmallInteger => {
            i16::from_str(raw).ok().map(|v| sea_orm::Value::SmallInt(Some(v)))
        }
        sea_orm::ColumnType::Integer => i32::from_str(raw).ok().map(|v| sea_orm::Value::Int(Some(v))),
        sea_orm::ColumnType::BigInteger => i64::from_str(raw).ok().map(|v| sea_orm::Value::BigInt(Some(v))),
        sea_orm::ColumnType::Boolean => bool::from_str(raw).ok().map(|v| sea_orm::Value::Bool(Some(v))),
        sea_orm::ColumnType::Char(_) | sea_orm::ColumnType::String(_) | sea_orm::ColumnType::Text => {
            Some(sea_orm::Value::String(Some(raw.to_string())))
        }
        _ => None,
    }
}

/// `rest/core.sdd` (amendement du 2026-11-13, issue #78) — critères de liste, ajoutés en `AND` à
/// la condition déjà restreinte par la politique de lecture : plus de `MAX_FILTERS` critères ou un
/// nom répété → `InvalidQuery` ; un nom correspondant strictement à une colonne déclarée
/// filtrable (`filterable_columns`, `filter_column` compté comme une colonne filtrable de plus
/// quand il est `Some`) ajoute l'égalité exacte à valeur liée typée ; un nom qui est une colonne
/// de l'entité non déclarée filtrable → `InvalidQuery`, jamais ignoré ; un nom inconnu de l'entité
/// reste ignoré (tolérance aux clés inconnues de `rest/mod.sdd` conservée). Les noms ne sont
/// jamais interpolés — seuls les `Column` déclarés atteignent la requête.
fn apply_named_filters<E: RestEntity>(
    mut condition: Condition,
    filters: &[(String, String)],
) -> Result<Condition, RestError> {
    if filters.len() > MAX_FILTERS {
        return Err(RestError::InvalidQuery(format!(
            "too many filters: {MAX_FILTERS} maximum"
        )));
    }
    let mut declared: Vec<E::Column> = E::filterable_columns();
    if let Some(column) = E::filter_column() {
        declared.push(column);
    }
    let mut seen: Vec<&str> = Vec::new();
    for (name, raw) in filters {
        if seen.contains(&name.as_str()) {
            return Err(RestError::InvalidQuery(format!("duplicate filter name: {name}")));
        }
        seen.push(name.as_str());
        if let Some(column) = declared.iter().find(|column| column.as_str() == name.as_str()) {
            let value = typed_filter_value::<E>(*column, raw).ok_or_else(|| {
                RestError::InvalidQuery(format!(
                    "filter value not convertible for column: {}",
                    column.as_str()
                ))
            })?;
            condition = condition.add(column.eq(value));
        } else if E::Column::iter().any(|column| column.as_str() == name.as_str()) {
            return Err(RestError::InvalidQuery(format!("column not filterable: {name}")));
        }
    }
    Ok(condition)
}

/// `rest/core.sdd` (amendement du 2026-11-13, issue #78) — validation du tri : `sort` doit nommer
/// une colonne de `sortable_columns`, `order` ∈ {`asc`, `desc`} (défaut `asc`), `order` sans
/// `sort` → `InvalidQuery`. Le nom demandé n'est jamais interpolé : seule la colonne déclarée est
/// rendue ; la clé primaire croissante en départage est ajoutée par `list`, toujours.
fn resolve_sort<E: RestEntity>(query: &ListQuery) -> Result<Option<(E::Column, sea_orm::Order)>, RestError> {
    let order = match query.order.as_deref() {
        None | Some("asc") => sea_orm::Order::Asc,
        Some("desc") => sea_orm::Order::Desc,
        Some(_) => {
            return Err(RestError::InvalidQuery(
                "invalid order parameter: asc or desc expected".to_string(),
            ));
        }
    };
    match &query.sort {
        None => match &query.order {
            Some(_) => Err(RestError::InvalidQuery("order without sort".to_string())),
            None => Ok(None),
        },
        Some(name) => E::sortable_columns()
            .into_iter()
            .find(|column| column.as_str() == name.as_str())
            .map(|column| Some((column, order)))
            .ok_or_else(|| RestError::InvalidQuery(format!("column not sortable: {name}"))),
    }
}

pub(crate) async fn list<E: RestEntity>(
    db: &DatabaseConnection,
    principal: &AuthPrincipal,
    page: Option<u64>,
    per_page: Option<u64>,
    filter: Option<&str>,
    query: ListQuery,
) -> Result<PagedResult<E::Model>, RestError> {
    let user = resolve_user(db, &principal.subject, principal.email.as_deref()).await?;

    let condition = match list_access::<E>(db, &user).await? {
        ListAccess::Unrestricted => Condition::all(),
        ListAccess::FilterByOwner(condition) => condition,
        ListAccess::Forbidden => return Err(RestError::Forbidden),
    };
    let condition = match (E::filter_column(), filter) {
        (Some(col), Some(value)) => condition.add(col.eq(value)),
        _ => condition,
    };
    // `rest/core.sdd` (amendement du 2026-11-13, issue #78) : critères et tri appliqués **après**
    // la restriction de lecture et en `AND` avec elle — un critère ne peut que restreindre
    // davantage, jamais contourner la politique, y compris sur la colonne propriétaire d'`OwnerOnly`.
    let condition = apply_named_filters::<E>(condition, &query.filters)?;
    let sort = resolve_sort::<E>(&query)?;

    let pagination = Pagination::from_raw(page, per_page);
    // `rest/core.sdd` `Must` « toute liste est ordonnée » (arbitré 2026-09-29) et son amendement
    // #78 : le tri déclaré s'applique quand il est demandé, et la clé primaire croissante est
    // **toujours** ajoutée en clé de départage — pagination déterministe, aucune ligne sautée ni
    // dupliquée entre deux pages ; sans `sort`, l'ordre par clé primaire croissante est inchangé.
    let mut select = E::find().filter(condition);
    if let Some((column, order)) = sort {
        select = select.order_by(column, order);
    }
    let paginator = select
        .order_by_asc(primary_key_column::<E>())
        .paginate(db, pagination.per_page);
    let totals = paginator.num_items_and_pages().await?;
    // `query.sdd` borne `page >= 1` : `saturating_sub(1)` ne sature jamais, l'index rendu est
    // exactement `page - 1` (purge `arithmetic_side_effects` de `tooling.sdd`).
    let items = paginator.fetch_page(pagination.page.saturating_sub(1)).await?;

    Ok(PagedResult {
        items,
        page: pagination.page,
        per_page: pagination.per_page,
        total_items: totals.number_of_items,
        total_pages: totals.number_of_pages,
    })
}

pub(crate) async fn get<E: RestEntity>(
    db: &DatabaseConnection,
    principal: &AuthPrincipal,
    id: i32,
) -> Result<E::Model, RestError> {
    let user = resolve_user(db, &principal.subject, principal.email.as_deref()).await?;
    // Oracle d'existence (arbitrage `rest/core.sdd` 2026-09-27) : `AdminOnly` hors admin et
    // `Group` sans appartenance refusent avant toute requête sur la table de l'entité — un
    // étranger n'apprend jamais si la ligne existe. `Some(true)` (Public, admin, membre) est un
    // verdict déjà rendu : la ligne relue est rendue sans second appel rbac. `None`
    // (`OwnerOnly`, indécidable sans enregistrement) retombe sur `can_read` — dont le refus rend
    // `NotFound` comme un identifiant inexistant (amendement 2026-11-13, issue #77 : pas d'oracle
    // sous lecture `OwnerOnly`).
    let verdict = static_verdict::<E>(db, E::read_policy(), &user).await?;
    if verdict == Some(false) {
        return Err(RestError::Forbidden);
    }
    let record = E::find_by_id(id).one(db).await?.ok_or(RestError::NotFound)?;
    if verdict.is_none() && !can_read::<E>(db, &user, &record).await? {
        // `verdict` n'est `None` que sous `OwnerOnly` (`rbac::static_verdict`) : la politique
        // appliquée est bien `OwnerOnly` et le refus de `can_read` rend le même `NotFound` qu'un
        // identifiant inexistant — pas d'oracle d'existence (`rest/core.sdd`, amendement #77).
        return Err(RestError::NotFound);
    }
    Ok(record)
}

pub(crate) async fn create<E: RestEntity>(
    db: &DatabaseConnection,
    principal: &AuthPrincipal,
    body: E::Model,
) -> Result<E::Model, RestError> {
    let user = resolve_user(db, &principal.subject, principal.email.as_deref()).await?;

    if !can_create::<E>(db, &user).await? {
        return Err(RestError::Forbidden);
    }

    let mut active = mark_all_set::<E>(body.into_active_model());
    // Le hook métier s'exécute avant le PK-stripping/l'injection du propriétaire ci-dessous, pour
    // que ces deux invariants de sécurité restent les derniers mots — un hook buggé ne peut pas
    // les contourner en mutant l'ActiveModel. Son `Err` est converti par `RestError::from`
    // (amendement 2026-11-26 : panne de base → `Database`, rejet applicatif → `Application` sans
    // transformation ni code `MRD-*`).
    active = E::before_create(db, active, principal)
        .await
        .map_err(RestError::from)?;
    // La BD attribue l'id — jamais une PK choisie par le client.
    active.not_set(primary_key_column::<E>());
    // Un utilisateur ne peut jamais créer une ressource au nom de quelqu'un d'autre, même en le
    // demandant explicitement dans le corps de la requête. Depuis l'arbitrage `rest/core.sdd`
    // 2026-09-27, l'injection vaut pour toute entité déclarant `owner_column`, quelle que soit la
    // `write_policy` : une colonne déclarée signifie « reflète qui a créé la ligne », pas une
    // colonne éditable par les appelants autorisés hors `OwnerOnly`.
    if let Some(owner_col) = E::owner_column() {
        active.set(owner_col, sea_orm::Value::from(user.id));
    }

    // Violation d'unicité traduite en UniqueViolation (MRD-REST-007), toute autre DbErr en
    // Database (MRD-REST-003) — `rest/core.sdd`, amendement issue #77.
    active.insert(db).await.map_err(unique_violation_or_database)
}

pub(crate) async fn update<E: RestEntity>(
    db: &DatabaseConnection,
    principal: &AuthPrincipal,
    id: i32,
    body: E::Model,
) -> Result<E::Model, RestError> {
    let user = resolve_user(db, &principal.subject, principal.email.as_deref()).await?;
    // Même préfixe que `get` (arbitrage `rest/core.sdd` 2026-09-27) : verdict statique avant
    // relecture — `AdminOnly`/`Group` refusent sans jamais toucher la table de l'entité ;
    // `Some(true)` dispense de second appel rbac ; `None` (`OwnerOnly`) retombe sur `can_write`.
    let verdict = static_verdict::<E>(db, E::write_policy(), &user).await?;
    if verdict == Some(false) {
        return Err(RestError::Forbidden);
    }
    let existing = E::find_by_id(id).one(db).await?.ok_or(RestError::NotFound)?;

    if verdict.is_none() && !can_write::<E>(db, &user, &existing).await? {
        // Amendement `rest/core.sdd` 2026-11-13 (issue #77) : sous lecture `OwnerOnly` l'existence
        // de la ligne est un secret — le refus de `can_write` sur la ligne relue rend le même
        // `NotFound` qu'un identifiant inexistant, aucune écriture, hook jamais appelé. Sous toute
        // autre lecture (ex. `Public` avec écriture `OwnerOnly`, arbitré 2026-11-14) l'existence est
        // publique : `Forbidden` conservé.
        return Err(if E::read_policy() == AccessPolicy::OwnerOnly {
            RestError::NotFound
        } else {
            RestError::Forbidden
        });
    }

    let mut active = mark_all_set::<E>(body.into_active_model());
    // Le hook métier de la mise à jour s'exécute après `can_write` (déjà statué sur `existing`) et
    // avant les deux invariants ci-dessous, à la position symétrique de `before_create` dans
    // create() : ces deux invariants restent les derniers mots — un hook buggé ou hostile ne peut
    // ni déplacer la cible ni transférer la propriété (amendement `rest/core.sdd` 2026-09-23).
    // `existing` n'est prêté qu'en lecture seule ; son `Err` est converti par `RestError::from`
    // (amendement 2026-11-26 : panne de base → `Database`, rejet applicatif → `Application` sans
    // code `MRD-*`).
    active = E::before_update(db, active, &existing, principal)
        .await
        .map_err(RestError::from)?;
    // Force la PK depuis le chemin — ignore toute divergence dans le corps de la requête, y compris
    // celle que poserait le hook.
    active.set(primary_key_column::<E>(), sea_orm::Value::from(id));
    // Même invariant qu'à la création (cf. create()) : owner_column() n'est jamais éditable ni
    // par le client, même en le demandant explicitement dans le corps, ni par le hook — sinon un
    // owner_id divergent change silencieusement le propriétaire (incohérent avec la protection de
    // create()), ou un owner_id invalide fait échouer la requête sur une contrainte FK brute plutôt
    // qu'un 4xx propre. Depuis l'arbitrage 2026-09-27, la reconduction depuis `existing` vaut pour
    // toute entité déclarant `owner_column`, quelle que soit la `write_policy`.
    if let Some(owner_col) = E::owner_column() {
        active.set(owner_col, existing.get(owner_col));
    }

    active.update(db).await.map_err(|err| match err {
        // La ligne relue a disparu entre la relecture et l'`UPDATE` (course tolérée, fenêtre sans
        // verrou ni transaction — arbitrage `rest/core.sdd` 2026-09-27) : c'est un `404` légitime,
        // plus la panne `500` qu'un `DbErr` ordinaire traduisait jusqu'ici. Sur backend sans
        // `RETURNING` (type MySQL) `SeaORM` rend `RecordNotFound` après relecture vide là où
        // Postgres rend `RecordNotUpdated` — même disparition, même 404 (tâche « Revue 2026-09-29 »
        // de `rest/core.sdd`, aligné sur `auth/token.rs`).
        sea_orm::DbErr::RecordNotUpdated | sea_orm::DbErr::RecordNotFound(_) => RestError::NotFound,
        // Violation d'unicité traduite en UniqueViolation (MRD-REST-007), toute autre DbErr en
        // Database (MRD-REST-003) — `rest/core.sdd`, amendement issue #77.
        other => unique_violation_or_database(other),
    })
}

pub(crate) async fn delete<E: RestEntity>(
    db: &DatabaseConnection,
    principal: &AuthPrincipal,
    id: i32,
) -> Result<(), RestError> {
    let user = resolve_user(db, &principal.subject, principal.email.as_deref()).await?;
    // Oracle d'existence sur la `write_policy` applicable — même préfixe que `get` (arbitrage
    // `rest/core.sdd` 2026-09-27) : `Some(false)` refuse avant toute requête sur la table de
    // l'entité, `Some(true)` dispense du second appel rbac après relecture, `None` (`OwnerOnly`,
    // indécidable sans enregistrement) retombe sur `can_write`.
    let verdict = static_verdict::<E>(db, E::write_policy(), &user).await?;
    if verdict == Some(false) {
        return Err(RestError::Forbidden);
    }
    let existing = E::find_by_id(id).one(db).await?.ok_or(RestError::NotFound)?;

    if verdict.is_none() && !can_write::<E>(db, &user, &existing).await? {
        // Amendement `rest/core.sdd` 2026-11-13 (issue #77) : lecture `OwnerOnly` ⇒ existence
        // secrète, le refus rend le même `NotFound` qu'un identifiant inexistant et `before_delete`
        // n'est jamais appelé ; sinon (ex. lecture `Public`, arbitré 2026-11-14) `Forbidden`
        // conservé.
        return Err(if E::read_policy() == AccessPolicy::OwnerOnly {
            RestError::NotFound
        } else {
            RestError::Forbidden
        });
    }

    // Le hook métier de la suppression s'exécute après `can_write` (statué sur `existing`) et avant
    // toute émission de `DELETE` : un `Err` interrompt là, `delete_by_id` n'est jamais atteint
    // (amendement `rest/core.sdd` 2026-09-23). Aucun ActiveModel n'existe ici, `existing` est prêté
    // en lecture seule ; son `Err` est converti par `RestError::from` (amendement 2026-11-26 :
    // panne de base → `Database`, rejet applicatif → `Application` sans code `MRD-*`).
    E::before_delete(db, &existing, principal)
        .await
        .map_err(RestError::from)?;

    // Depuis l'arbitrage `rest/core.sdd` 2026-09-27, le résultat SQL est lu : la ligne relue a
    // disparu entre la relecture et le `DELETE` (course tolérée, pas de verrou) quand
    // `rows_affected` vaut `0` — c'est un `404`, plus jamais un `204` muet sur rien de supprimé.
    let result = E::delete_by_id(id).exec(db).await?;
    if result.rows_affected == 0 {
        return Err(RestError::NotFound);
    }
    Ok(())
}

#[cfg(test)]
mod tests;
