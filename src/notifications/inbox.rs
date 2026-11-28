//! Lecture groupée et compteurs de l'inbox (feature `notifications`) — contrat porté par
//! `./inbox.sdd` (lot 2, cases N7 et N8).
//!
//! Ce que l'utilisateur voit de ses notifications (DSD `miryad-core/notifications`, `FR-1`,
//! `FR-4`, `FR-6`, `DEC-1`) : les fonctions que `./rest.sdd` et `./mcp.sdd` exposent à
//! l'identique. Le regroupement, la pagination et le marquage — `mark_read`,
//! `mark_group_read` et `mark_all_read` (case N8) — se font **en base** (`Must not` de
//! ./inbox.sdd) : jamais charger toutes les lignes d'un utilisateur pour les regrouper en
//! mémoire.

use sea_orm::entity::prelude::*;
use sea_orm::sea_query::{Alias, Asterisk, Condition, Expr, Order, Query, SelectStatement, SimpleExpr};
use sea_orm::{ExprTrait, QueryOrder};

use serde::Serialize;

use super::entity;
use super::error::{NotificationsError, NotificationsFailure};
use crate::query::{PagedResult, Pagination};

/// Table lue par les requêtes agrégées de ce module — celle de ./entity.rs, lue en SQL cru
/// pour exprimer le `GROUP BY` (`Must not` de ./inbox.sdd : pas de regroupement en mémoire).
const TABLE: &str = "miryad_notifications";

/// Colonne qualifiée de la table pour les requêtes agrégées.
fn colonne(nom: &'static str) -> SimpleExpr {
    Expr::col((Alias::new(TABLE), nom))
}

/// `Must` de ./inbox.sdd : restreindre au destinataire, et ne garder que les non lues sauf
/// demande explicite des lues (`include_read`).
fn selection(user_id: i32, include_read: bool) -> Condition {
    let condition = Condition::all().add(colonne("user_id").eq(user_id));
    if include_read {
        condition
    } else {
        condition.add(colonne("read_at").is_null())
    }
}

/// Sous-requête « un rang par groupe de la sélection » : `SELECT 1 ... GROUP BY kind, scope`
/// en base, sans rien remonter.
fn sous_requete_groupes(user_id: i32, include_read: bool) -> SelectStatement {
    let mut sous_requete = Query::select();
    sous_requete
        .expr(Expr::val(1))
        .from(Alias::new(TABLE))
        .cond_where(selection(user_id, include_read))
        .group_by_col((Alias::new(TABLE), "kind"))
        .group_by_col((Alias::new(TABLE), "scope"));
    sous_requete.clone()
}

/// Nombre de groupes de la sélection : `COUNT` des rangs de [`sous_requete_groupes`], calculé
/// par la base.
fn nombre_de_groupes(user_id: i32, include_read: bool) -> SelectStatement {
    let mut comptage = Query::select();
    comptage
        .expr_as(Expr::col(Asterisk).count(), Alias::new("cnt"))
        .from_subquery(sous_requete_groupes(user_id, include_read), Alias::new("groupes"));
    comptage.clone()
}

/// Lit un compteur agrégé (`COUNT`/`SUM`) d'une ligne brute en `u64` : `COUNT` remonte un
/// signé selon la base ; une valeur négative est une anomalie de base, rendue `Db` sans
/// panic.
fn lire_compteur(ligne: &sea_orm::QueryResult, alias: &str) -> Result<u64, NotificationsFailure> {
    let brut: i64 = ligne.try_get("", alias).map_err(NotificationsFailure::Db)?;
    u64::try_from(brut)
        .map_err(|_| NotificationsFailure::Db(DbErr::Custom("aggregate counter is negative".to_string())))
}

/// Lit l'unique ligne d'une requête d'agrégat sans `GROUP BY` : l'absence de ligne est une
/// anomalie de base, `Db`, sans panic.
async fn lire_un_compteur(
    db: &DatabaseConnection,
    requete: &SelectStatement,
    alias: &str,
) -> Result<u64, NotificationsFailure> {
    let lignes = db.query_all(requete).await?;
    let ligne = lignes.into_iter().next().ok_or_else(|| {
        NotificationsFailure::Db(DbErr::Custom("aggregate counter row is missing".to_string()))
    })?;
    lire_compteur(&ligne, alias)
}

/// `OFFSET` SQL de la page demandée : `page` est bornée à `1` par `Pagination`, opérations
/// saturantes par sûreté (`arithmetic_side_effects` du harnais, tooling.sdd).
fn offset(pagination: Pagination) -> u64 {
    pagination
        .page
        .saturating_sub(1)
        .saturating_mul(pagination.per_page)
}

/// Nombre de pages de `total` éléments par page `per_page` : division majorante, `0` ligne
/// rend `0` page (../query.sdd) ; un `per_page` nul, impossible via `Pagination::from_raw`,
/// rend `0` page sans division par zéro.
fn nombre_de_pages(pagination: Pagination, total: u64) -> u64 {
    if pagination.per_page == 0 {
        0
    } else {
        total.div_ceil(pagination.per_page)
    }
}

/// Groups the notifications of `user_id` by (`kind`, `scope`), selection of unread lines
/// (or all with `include_read`), ordered by the highest selected `id` descending, paginated
/// per /src/query.sdd (`total_items` = number of groups). Grouping and pagination run in the
/// database (./inbox.sdd `Must not`): only the page and the latest rows it references are
/// loaded.
///
/// # Errors
///
/// [`NotificationsFailure::Db`] on any database error, including the anomaly of a latest
/// row purged between the aggregate and the fetch queries.
pub async fn list_groups(
    db: &DatabaseConnection,
    user_id: i32,
    include_read: bool,
    pagination: Pagination,
) -> Result<PagedResult<NotificationGroup>, NotificationsFailure> {
    // Une rangée par groupe, agrégée en base : count de la sélection, somme des non lues,
    // MAX(id) trié décroissant, page découpée par LIMIT/OFFSET.
    let mut page_groupes = Query::select();
    page_groupes
        .expr_as(colonne("kind"), Alias::new("kind"))
        .expr_as(colonne("scope"), Alias::new("scope"))
        .expr_as(Expr::col(Asterisk).count(), Alias::new("cnt"))
        .expr_as(
            Expr::case(colonne("read_at").is_null(), 1_i64)
                .finally(0_i64)
                .sum(),
            Alias::new("unread"),
        )
        .expr_as(colonne("id").max(), Alias::new("latest_id"))
        .from(Alias::new(TABLE))
        .cond_where(selection(user_id, include_read))
        .group_by_col((Alias::new(TABLE), "kind"))
        .group_by_col((Alias::new(TABLE), "scope"))
        .order_by_expr(colonne("id").max(), Order::Desc)
        .limit(pagination.per_page)
        .offset(offset(pagination));
    let lignes = db.query_all(&page_groupes).await?;
    let total_groupes = lire_un_compteur(db, &nombre_de_groupes(user_id, include_read), "cnt").await?;

    // latest_at et latest_payload portent la ligne du MAX(id) : relus par ces seuls ids (au
    // plus per_page), par l'entité — aucun recours aux colonnes nues propres à SQLite, la
    // requête d'agrégat reste portable.
    let mut ebauches: Vec<(String, String, u64, u64, i64)> = Vec::with_capacity(lignes.len());
    for ligne in &lignes {
        let kind: String = ligne.try_get("", "kind").map_err(NotificationsFailure::Db)?;
        let scope: String = ligne.try_get("", "scope").map_err(NotificationsFailure::Db)?;
        let count = lire_compteur(ligne, "cnt")?;
        let unread = lire_compteur(ligne, "unread")?;
        let latest_id: i64 = ligne.try_get("", "latest_id").map_err(NotificationsFailure::Db)?;
        ebauches.push((kind, scope, count, unread, latest_id));
    }
    let dernieres = if ebauches.is_empty() {
        Vec::new()
    } else {
        entity::Entity::find()
            .filter(entity::Column::Id.is_in(ebauches.iter().map(|(_, _, _, _, latest_id)| *latest_id)))
            .all(db)
            .await?
    };
    let mut items: Vec<NotificationGroup> = Vec::with_capacity(ebauches.len());
    for (kind, scope, count, unread, latest_id) in ebauches {
        // Chaque latest_id sort de l'agrégat de l'instant : une ligne absente (puragée entre
        // les deux requêtes) est une anomalie de base, `Db`, sans panic.
        let derniere = dernieres
            .iter()
            .find(|modele| modele.id == latest_id)
            .ok_or_else(|| {
                NotificationsFailure::Db(DbErr::Custom(
                    "group latest notification row is missing".to_string(),
                ))
            })?;
        items.push(NotificationGroup {
            kind,
            scope,
            count,
            unread,
            latest_id,
            latest_at: derniere.created_at,
            latest_payload: derniere.payload.clone(),
        });
    }
    Ok(PagedResult {
        items,
        page: pagination.page,
        per_page: pagination.per_page,
        total_items: total_groupes,
        total_pages: nombre_de_pages(pagination, total_groupes),
    })
}

/// Lists the items of the (`kind`, `scope`) group of `user_id`, selection of unread lines
/// (or all with `include_read`), ordered by `id` descending, paginated per /src/query.sdd
/// through the entity's paginator — `LIMIT`/`OFFSET` in the database.
///
/// # Errors
///
/// [`NotificationsFailure::Db`] on any database error.
pub async fn list_items(
    db: &DatabaseConnection,
    user_id: i32,
    kind: &str,
    scope: &str,
    include_read: bool,
    pagination: Pagination,
) -> Result<PagedResult<NotificationItem>, NotificationsFailure> {
    let mut requete = entity::Entity::find()
        .filter(entity::Column::UserId.eq(user_id))
        .filter(entity::Column::Kind.eq(kind))
        .filter(entity::Column::Scope.eq(scope));
    if !include_read {
        requete = requete.filter(entity::Column::ReadAt.is_null());
    }
    let paginator = requete
        .order_by_desc(entity::Column::Id)
        .paginate(db, pagination.per_page);
    let totaux = paginator.num_items_and_pages().await?;
    let items = paginator
        .fetch_page(pagination.page.saturating_sub(1))
        .await?
        .into_iter()
        .map(NotificationItem::from)
        .collect();
    Ok(PagedResult {
        items,
        page: pagination.page,
        per_page: pagination.per_page,
        total_items: totaux.number_of_items,
        total_pages: totaux.number_of_pages,
    })
}

/// Counts the unread lines of `user_id` and the number of their (`kind`, `scope`) groups
/// (./inbox.sdd `Must`): both counts run in the database.
///
/// # Errors
///
/// [`NotificationsFailure::Db`] on any database error.
pub async fn counts(
    db: &DatabaseConnection,
    user_id: i32,
) -> Result<NotificationCounts, NotificationsFailure> {
    let mut lignes = Query::select();
    lignes
        .expr_as(Expr::col(Asterisk).count(), Alias::new("cnt"))
        .from(Alias::new(TABLE))
        .cond_where(selection(user_id, false));
    let unread = lire_un_compteur(db, &lignes, "cnt").await?;
    let unread_groups = lire_un_compteur(db, &nombre_de_groupes(user_id, false), "cnt").await?;
    Ok(NotificationCounts {
        unread,
        unread_groups,
    })
}

/// Marks the notification `id` of `user_id` read: one `UPDATE` sets `read_at` only while it is
/// absent (./inbox.sdd `Must`), so a second call succeeds without rewriting it. An `id` that is
/// absent or belongs to another user yields [`NotificationsError::NotFound`] (`003`), without
/// distinction. The existence check is a `SELECT` run only when the `UPDATE` changed nothing.
///
/// # Errors
///
/// [`NotificationsFailure::Invalid`] (`MRD-NOTIFICATIONS-003`) when the row is unreachable for
/// this recipient; [`NotificationsFailure::Db`] on any database error.
pub async fn mark_read(db: &DatabaseConnection, user_id: i32, id: i64) -> Result<(), NotificationsFailure> {
    let resultat = entity::Entity::update_many()
        .col_expr(entity::Column::ReadAt, Expr::value(Some(chrono::Utc::now())))
        .filter(entity::Column::UserId.eq(user_id))
        .filter(entity::Column::Id.eq(id))
        .filter(entity::Column::ReadAt.is_null())
        .exec(db)
        .await?;
    if resultat.rows_affected == 0 {
        // Two cases left: the row is already read (idempotent success, nothing rewritten), or
        // it is unreachable for this recipient — absent or someone else's, without distinction.
        let existante = entity::Entity::find_by_id(id)
            .filter(entity::Column::UserId.eq(user_id))
            .one(db)
            .await?;
        if existante.is_none() {
            return Err(NotificationsError::NotFound.into());
        }
    }
    Ok(())
}

/// Marks every unread notification of the (`kind`, `scope`) group of `user_id` whose `id` is at
/// most `up_to` (./inbox.sdd `Must`): one `UPDATE` in the database, returning the number of rows
/// marked. A more recent notification of the group stays unread; another group is untouched.
///
/// # Errors
///
/// [`NotificationsFailure::Db`] on any database error.
pub async fn mark_group_read(
    db: &DatabaseConnection,
    user_id: i32,
    kind: &str,
    scope: &str,
    up_to: i64,
) -> Result<u64, NotificationsFailure> {
    let condition = Condition::all()
        .add(entity::Column::UserId.eq(user_id))
        .add(entity::Column::Kind.eq(kind))
        .add(entity::Column::Scope.eq(scope))
        .add(entity::Column::ReadAt.is_null())
        .add(entity::Column::Id.lte(up_to));
    let resultat = entity::Entity::update_many()
        .col_expr(entity::Column::ReadAt, Expr::value(Some(chrono::Utc::now())))
        .filter(condition)
        .exec(db)
        .await?;
    Ok(resultat.rows_affected)
}

/// Marks every unread notification of `user_id` whose `id` is at most `up_to` (./inbox.sdd
/// `Must`): one `UPDATE` in the database, returning the number of rows marked, under the same
/// bound as [`mark_group_read`] — a more recent notification stays unread.
///
/// # Errors
///
/// [`NotificationsFailure::Db`] on any database error.
pub async fn mark_all_read(
    db: &DatabaseConnection,
    user_id: i32,
    up_to: i64,
) -> Result<u64, NotificationsFailure> {
    let condition = Condition::all()
        .add(entity::Column::UserId.eq(user_id))
        .add(entity::Column::ReadAt.is_null())
        .add(entity::Column::Id.lte(up_to));
    let resultat = entity::Entity::update_many()
        .col_expr(entity::Column::ReadAt, Expr::value(Some(chrono::Utc::now())))
        .filter(condition)
        .exec(db)
        .await?;
    Ok(resultat.rows_affected)
}

/// Groupe de notifications de même couple (`kind`, `scope`) — `Exposes` de ./inbox.sdd.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct NotificationGroup {
    /// Type qualifié commun aux lignes du groupe.
    pub kind: String,
    /// Portée commune aux lignes du groupe.
    pub scope: String,
    /// Nombre de lignes de la sélection — les non lues, ou toutes avec `include_read`.
    pub count: u64,
    /// Nombre de non lues du groupe.
    pub unread: u64,
    /// Plus grand `id` de la sélection ; c'est sa ligne qui porte date et charge utile ci-dessous.
    pub latest_id: i64,
    /// `created_at` de la ligne la plus récente de la sélection.
    pub latest_at: DateTimeUtc,
    /// Charge utile de la ligne la plus récente de la sélection.
    pub latest_payload: Json,
}

/// Élément de notification — `Exposes` de ./inbox.sdd.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct NotificationItem {
    /// Clé primaire de la ligne.
    pub id: i64,
    /// Type qualifié de la notification.
    pub kind: String,
    /// Portée de la notification.
    pub scope: String,
    /// Charge utile de la ligne.
    pub payload: Json,
    /// Date de l'événement copié.
    pub created_at: DateTimeUtc,
    /// Horodatage de la lecture ; `None` tant que la notification n'est pas lue.
    pub read_at: Option<DateTimeUtc>,
}

/// Projection d'une ligne de ./entity.rs vers l'élément rendu par `list_items`.
impl From<entity::Model> for NotificationItem {
    fn from(modele: entity::Model) -> Self {
        Self {
            id: modele.id,
            kind: modele.kind,
            scope: modele.scope,
            payload: modele.payload,
            created_at: modele.created_at,
            read_at: modele.read_at,
        }
    }
}

/// Compteurs de l'inbox — `Exposes` de ./inbox.sdd.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct NotificationCounts {
    /// Nombre de lignes non lues de l'utilisateur.
    pub unread: u64,
    /// Nombre de groupes qui ont au moins une non lue.
    pub unread_groups: u64,
}

#[cfg(test)]
mod tests {
    use super::{counts, list_groups, list_items, mark_all_read, mark_group_read, mark_read};
    use crate::migration::Migrator;
    use crate::notifications::entity;
    use crate::notifications::entity::ActiveModel;
    use crate::notifications::error::{NotificationsError, NotificationsFailure};
    use crate::query::Pagination;
    use sea_orm::ActiveModelTrait as _;
    use sea_orm::ActiveValue::{NotSet, Set};
    use sea_orm::ConnectOptions;
    use sea_orm::Database;
    use sea_orm::DatabaseConnection;
    use sea_orm::EntityTrait as _;
    use sea_orm_migration::MigratorTrait as _;

    // ── Banc ─────────────────────────────────────────────────────────────────────────
    //
    // SQLite en mémoire monté par le `Migrator` de la crate (la migration du module
    // `notifications` y est chaînée depuis la case N3). Une seule connexion, comme dans
    // ./entity.rs : sinon chaque connexion du pool verrait sa propre base mémoire.

    /// Base SQLite en mémoire migrée, une seule connexion.
    async fn db_migree() -> DatabaseConnection {
        let mut opts = ConnectOptions::new("sqlite::memory:");
        opts.max_connections(1).min_connections(1);
        let db = Database::connect(opts)
            .await
            .expect("base SQLite mémoire ouverte");
        Migrator::up(&db, None)
            .await
            .expect("les migrations de la crate montent la base de test");
        db
    }

    /// Instant de fixture décalé de `secondes` : chaque ligne porte une date distincte,
    /// aucune horloge de test ne filtre dans les assertions.
    fn instant(secondes: i64) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::parse_from_rfc3339("2026-11-28T00:00:00Z")
            .expect("instant de fixture RFC 3339 valide")
            .with_timezone(&chrono::Utc)
            + chrono::Duration::try_seconds(secondes).expect("décalage en secondes")
    }

    /// Type qualifié de fixture, commun aux groupes d'un même test.
    const KIND: &str = "feeds.entry.created";
    /// Destinataire de fixture « ana ».
    const ANA: i32 = 1;
    /// Destinataire de fixture « ben ».
    const BEN: i32 = 2;

    /// Insère une notification par l'entité ./entity.rs et rend l'`id` qu'elle a pris.
    /// Sa charge utile vaut `{"n": event_id}` et sa date `instant(event_id)` : la ligne la
    /// plus récente d'un groupe se reconnaît donc à sa charge utile comme à sa date.
    async fn notifier(db: &DatabaseConnection, user_id: i32, scope: &str, event_id: i64, lue: bool) -> i64 {
        let modele = ActiveModel {
            id: NotSet,
            user_id: Set(user_id),
            event_id: Set(event_id),
            kind: Set(KIND.to_string()),
            scope: Set(scope.to_string()),
            payload: Set(serde_json::json!({"n": event_id})),
            created_at: Set(instant(event_id)),
            read_at: if lue {
                Set(Some(instant(event_id + 1000)))
            } else {
                NotSet
            },
        }
        .insert(db)
        .await
        .expect("l'insertion de la notification par l'entité réussit");
        modele.id
    }

    /// Relit le `read_at` de la notification d'`id` par l'entité ./entity.rs (banc de test).
    async fn lu_de_la_ligne(db: &DatabaseConnection, id: i64) -> Option<chrono::DateTime<chrono::Utc>> {
        entity::Entity::find_by_id(id)
            .one(db)
            .await
            .expect("la relecture de la notification réussit")
            .expect("la ligne insérée est relue")
            .read_at
    }

    /// Vérifie qu'une opération de marquage a rendu `NotFound` (`003`), la variante exacte,
    /// sans distinction d'absence et de bien d'autrui (`Must` de ./inbox.sdd).
    fn assert_not_found(resultat: Result<(), NotificationsFailure>, contexte: &str) {
        match resultat {
            Err(NotificationsFailure::Invalid(NotificationsError::NotFound)) => {}
            autre => {
                panic!("le marquage doit rendre NotFound (MRD-NOTIFICATIONS-003) — {contexte} : {autre:?}")
            }
        }
    }

    /// Scenario « douze faits semblables font un groupe de douze » : douze non lues d'ana de
    /// même type et portée `feed/1`, puis une non lue plus récente de portée `feed/2`.
    /// `list_groups` sans les lues rend deux groupes, le plus récent d'abord, le second de
    /// `count` 12 et `unread` 12, portant l'`id`, la date et la charge utile de sa dernière
    /// ligne.
    #[tokio::test]
    async fn douze_faits_semblables_font_un_groupe_de_douze() {
        let db = db_migree().await;
        let mut ids: Vec<i64> = Vec::new();
        for n in 1..=12_i64 {
            ids.push(notifier(&db, ANA, "feed/1", n, false).await);
        }
        let id_derniere = *ids.last().expect("douze ids rendus");
        let id_isole = notifier(&db, ANA, "feed/2", 100, false).await;
        let page = list_groups(&db, ANA, false, Pagination::from_raw(None, None))
            .await
            .expect("list_groups réussit");
        assert_eq!(page.items.len(), 2, "deux groupes rendus");
        assert_eq!(page.total_items, 2, "`total_items` est le nombre de groupes");
        assert_eq!(page.items[0].scope, "feed/2", "le plus récent d'abord");
        assert_eq!(page.items[0].latest_id, id_isole);
        assert_eq!(page.items[1].scope, "feed/1");
        assert_eq!(
            page.items[1].count, 12,
            "douze faits semblables font un groupe de douze"
        );
        assert_eq!(page.items[1].unread, 12, "les douze sont non lues");
        assert_eq!(page.items[1].latest_id, id_derniere, "l'id de sa dernière ligne");
        assert_eq!(
            page.items[1].latest_at,
            instant(12),
            "la date de sa dernière ligne"
        );
        assert_eq!(
            page.items[1].latest_payload,
            serde_json::json!({"n": 12}),
            "la charge utile de sa dernière ligne"
        );
    }

    /// Scenario « les lues n'apparaissent que sur demande » : un groupe `a` de trois dont une
    /// lue, et un groupe `b` entièrement lu d'une ligne. La lue de `a` est la plus récente du
    /// groupe, marquée par `mark_read` (case N8) : `latest_id` « dans la sélection » n'est plus
    /// confondable avec un `MAX(id)` global, sans le filtre de lecture. Sans les lues : un seul
    /// groupe de `count` 2 et `unread` 2, de `latest_id` le deuxième `id`. Avec : deux groupes,
    /// `count` 3 et 1, `unread` 2 et 0, et le `latest_id` de `a` est la lue la plus récente.
    #[tokio::test]
    async fn les_lues_n_apparaissent_que_sur_demande() {
        let db = db_migree().await;
        notifier(&db, ANA, "a", 1, false).await;
        let id_deuxieme = notifier(&db, ANA, "a", 2, false).await;
        let id_troisieme = notifier(&db, ANA, "a", 3, false).await;
        let id_groupe_b = notifier(&db, ANA, "b", 4, true).await;
        // Durcissement N8 : la lue est ici la ligne la plus récente du groupe `a` — un
        // `MAX(id)` sans le filtre de lecture serait visible à la première phase.
        mark_read(&db, ANA, id_troisieme)
            .await
            .expect("la plus récente du groupe a est marquée lue par mark_read");
        let sans = list_groups(&db, ANA, false, Pagination::from_raw(None, None))
            .await
            .expect("list_groups sans les lues réussit");
        assert_eq!(sans.items.len(), 1, "le groupe entièrement lu n'apparaît pas");
        assert_eq!(sans.total_items, 1);
        let groupe_a = sans.items.first().expect("un seul groupe");
        assert_eq!(groupe_a.scope, "a");
        assert_eq!(groupe_a.count, 2, "`count` compte la sélection des non lues");
        assert_eq!(groupe_a.unread, 2);
        assert_eq!(
            groupe_a.latest_id, id_deuxieme,
            "`latest_id` est le plus grand id de la sélection : la lue la plus récente est exclue, le `MAX(id)` global ne doit pas être rendu"
        );
        let avec = list_groups(&db, ANA, true, Pagination::from_raw(None, None))
            .await
            .expect("list_groups avec les lues réussit");
        assert_eq!(
            avec.items.len(),
            2,
            "avec les lues, le groupe entièrement lu apparaît"
        );
        assert_eq!(avec.total_items, 2);
        let groupe_a = avec
            .items
            .iter()
            .find(|groupe| groupe.scope == "a")
            .expect("le groupe a est rendu");
        let groupe_b = avec
            .items
            .iter()
            .find(|groupe| groupe.scope == "b")
            .expect("le groupe b est rendu");
        assert_eq!(
            (groupe_a.count, groupe_a.unread),
            (3, 2),
            "`count` compte la sélection entière"
        );
        assert_eq!(
            (groupe_b.count, groupe_b.unread),
            (1, 0),
            "le groupe entièrement lu rend 0 non lue"
        );
        assert_eq!(
            groupe_a.latest_id, id_troisieme,
            "sélection inclue, `latest_id` est la lue la plus récente du groupe"
        );
        assert_eq!(groupe_b.latest_id, id_groupe_b);
    }

    /// Scenario « les groupes et leurs éléments se paginent » : trois groupes dont un de cinq
    /// éléments au milieu par `latest_id` décroissant. La page 2 de taille 1 des groupes rend
    /// le deuxième groupe avec `total_items` 3 ; la page 1 de taille 2 de ses éléments rend
    /// les deux plus grands `id` avec `total_items` 5.
    #[tokio::test]
    async fn les_groupes_et_leurs_elements_se_paginent() {
        let db = db_migree().await;
        notifier(&db, ANA, "g1", 1, false).await;
        let mut ids_g2: Vec<i64> = Vec::new();
        for n in 2..=6_i64 {
            ids_g2.push(notifier(&db, ANA, "g2", n, false).await);
        }
        notifier(&db, ANA, "g3", 7, false).await;
        let page = list_groups(&db, ANA, false, Pagination::from_raw(Some(2), Some(1)))
            .await
            .expect("la page 2 de taille 1 des groupes réussit");
        assert_eq!(page.items.len(), 1, "une page de taille 1 rend un groupe");
        assert_eq!(
            page.items[0].scope, "g2",
            "le deuxième groupe par latest_id décroissant"
        );
        assert_eq!(page.total_items, 3, "`total_items` est le nombre de groupes");
        assert_eq!(page.total_pages, 3, "trois pages de taille 1");
        assert_eq!(page.page, 2, "la page rendue est un écho de la demande");
        assert_eq!(page.per_page, 1);
        let elements = list_items(
            &db,
            ANA,
            KIND,
            "g2",
            false,
            Pagination::from_raw(Some(1), Some(2)),
        )
        .await
        .expect("la page 1 de taille 2 des éléments réussit");
        assert_eq!(elements.items.len(), 2, "deux éléments rendus");
        let attendu: Vec<i64> = ids_g2.iter().rev().take(2).copied().collect();
        let rendu: Vec<i64> = elements.items.iter().map(|item| item.id).collect();
        assert_eq!(
            rendu, attendu,
            "les deux éléments d'id les plus grands, décroissants"
        );
        assert_eq!(
            elements.total_items, 5,
            "`total_items` est le nombre d'éléments du groupe"
        );
        assert_eq!(elements.total_pages, 3);
        assert_eq!(elements.page, 1);
        assert_eq!(elements.per_page, 2);
    }

    /// Scenario « les compteurs disent les lignes et les groupes non lus » : deux non lues en
    /// `x`, trois en `y`, un troisième groupe `z` entièrement lu de quatre lignes. `counts`
    /// rend cinq lignes non lues et `unread_groups` 2.
    #[tokio::test]
    async fn les_compteurs_disent_les_lignes_et_les_groupes_non_lus() {
        let db = db_migree().await;
        for n in 1..=2_i64 {
            notifier(&db, ANA, "x", n, false).await;
        }
        for n in 3..=5_i64 {
            notifier(&db, ANA, "y", n, false).await;
        }
        for n in 6..=9_i64 {
            notifier(&db, ANA, "z", n, true).await;
        }
        let compte = counts(&db, ANA).await.expect("counts réussit");
        assert_eq!(compte.unread, 5, "cinq lignes non lues");
        assert_eq!(compte.unread_groups, 2, "deux groupes ont des non lues");
    }

    /// Scenario « personne ne voit ni ne marque le bien d'autrui » (entier, moitiés lecture et
    /// marquage) : ben a une non lue et une lue. Par `list_groups` (avec et sans les lues),
    /// `list_items` (avec les lues) et `counts`, ana ne voit rien ; par `mark_read` elle reçoit
    /// `NotFound` sans distinction, par `mark_group_read` et `mark_all_read` elle marque zéro,
    /// et la ligne de ben reste non lue.
    #[tokio::test]
    async fn personne_ne_voit_ni_ne_marque_le_bien_d_autrui() {
        let db = db_migree().await;
        let id_de_ben = notifier(&db, BEN, "doc/9", 1, false).await;
        notifier(&db, BEN, "doc/9", 2, true).await;
        let groupes = list_groups(&db, ANA, false, Pagination::from_raw(None, None))
            .await
            .expect("list_groups d'ana réussit");
        assert!(groupes.items.is_empty(), "ana ne voit aucune ligne de ben");
        assert_eq!(groupes.total_items, 0);
        let avec_lues = list_groups(&db, ANA, true, Pagination::from_raw(None, None))
            .await
            .expect("list_groups d'ana avec les lues réussit");
        assert!(
            avec_lues.items.is_empty(),
            "les lues de ben ne passent pas non plus"
        );
        assert_eq!(avec_lues.total_items, 0);
        let elements = list_items(&db, ANA, KIND, "doc/9", true, Pagination::from_raw(None, None))
            .await
            .expect("list_items d'ana réussit");
        assert!(elements.items.is_empty(), "ana ne liste aucun élément de ben");
        assert_eq!(elements.total_items, 0);
        let compte = counts(&db, ANA).await.expect("counts d'ana réussit");
        assert_eq!(
            compte,
            super::NotificationCounts {
                unread: 0,
                unread_groups: 0
            },
            "compteurs nuls pour ana"
        );
        // Sanity du banc : les lignes de ben existent et sont non lues — sinon les assertions
        // ci-dessus ne prouveraient rien.
        let compte_ben = counts(&db, BEN).await.expect("counts de ben réussit");
        assert_eq!(compte_ben.unread, 1, "la non lue de ben est bien là");
        assert_eq!(compte_ben.unread_groups, 1);
        // Moitié MARQUAGE : ana ne marque rien de ce qu'elle ne voit pas. `mark_read` sur l'id
        // de ben rend NotFound, sans distinction avec un id absent ; les marquages par lot
        // marquent zéro ; la ligne de ben reste non lue.
        assert_not_found(
            mark_read(&db, ANA, id_de_ben).await,
            "mark_read sur l'id d'un autre utilisateur",
        );
        let marquees_groupe = mark_group_read(&db, ANA, KIND, "doc/9", id_de_ben)
            .await
            .expect("mark_group_read d'ana sur le groupe de ben réussit");
        assert_eq!(marquees_groupe, 0, "ana ne marque aucune ligne du groupe de ben");
        let marquees_tout = mark_all_read(&db, ANA, id_de_ben)
            .await
            .expect("mark_all_read d'ana réussit");
        assert_eq!(marquees_tout, 0, "ana ne marque rien du tout chez ben");
        assert!(
            lu_de_la_ligne(&db, id_de_ben).await.is_none(),
            "la ligne de ben reste non lue après les marquages d'ana"
        );
        let compte_ben_apres = counts(&db, BEN).await.expect("counts de ben réussit");
        assert_eq!(compte_ben_apres.unread, 1, "le compteur de ben est inchangé");
    }

    /// Scenario « marquer une notification est idempotent » : une non lue d'ana est marquée
    /// deux fois — deux succès, le même `read_at`, non réécrit. Puis `mark_read` rend
    /// `NotFound` (`003`) sans distinction, que l'`id` soit absent ou celui d'une notification
    /// de ben.
    #[tokio::test]
    async fn marquer_une_notification_est_idempotent() {
        let db = db_migree().await;
        let id = notifier(&db, ANA, "feed/1", 1, false).await;
        let id_de_ben = notifier(&db, BEN, "feed/1", 2, false).await;
        mark_read(&db, ANA, id)
            .await
            .expect("le premier marquage réussit");
        let premiere_lue = lu_de_la_ligne(&db, id)
            .await
            .expect("le premier marquage a posé read_at");
        mark_read(&db, ANA, id)
            .await
            .expect("le second marquage réussit sans rien réécrire");
        let relue = lu_de_la_ligne(&db, id).await;
        assert_eq!(relue, Some(premiere_lue), "`read_at` n'est pas réécrit");
        // Id absent → NotFound.
        assert_not_found(
            mark_read(&db, ANA, id + 1_000).await,
            "mark_read sur un id absent",
        );
        // Id d'un autre utilisateur → même NotFound, sans distinction.
        assert_not_found(
            mark_read(&db, ANA, id_de_ben).await,
            "mark_read sur l'id d'un autre utilisateur",
        );
    }

    /// Scenario « un groupe se marque jusqu'à la dernière vue » : quatre non lues en `g`
    /// (dernier `id` = borne N), une plus récente du même groupe, deux non lues en `h`.
    /// `mark_group_read` jusqu'à N rend le nombre des anciennes, les marque lues ; la récente
    /// et le groupe `h` restent non lus.
    #[tokio::test]
    async fn un_groupe_se_marque_jusqua_la_derniere_vue() {
        let db = db_migree().await;
        let mut ids: Vec<i64> = Vec::new();
        for n in 1..=4_i64 {
            ids.push(notifier(&db, ANA, "g", n, false).await);
        }
        let borne = *ids.last().expect("quatre ids rendus");
        let id_recente = notifier(&db, ANA, "g", 5, false).await;
        for n in 10..=11_i64 {
            notifier(&db, ANA, "h", n, false).await;
        }
        assert!(id_recente > borne, "sanity du banc : la récente dépasse la borne");
        let marquees = mark_group_read(&db, ANA, KIND, "g", borne)
            .await
            .expect("mark_group_read réussit");
        assert_eq!(marquees, 4, "le nombre rendu est celui des anciennes, jusqu'à N");
        let sans = list_groups(&db, ANA, false, Pagination::from_raw(None, None))
            .await
            .expect("list_groups sans les lues réussit");
        let groupe_g = sans
            .items
            .iter()
            .find(|groupe| groupe.scope == "g")
            .expect("le groupe g a encore une non lue");
        assert_eq!(
            (groupe_g.count, groupe_g.unread),
            (1, 1),
            "seule la récente du groupe g reste non lue"
        );
        assert_eq!(
            groupe_g.latest_id, id_recente,
            "c'est elle qui reste la dernière vue"
        );
        let groupe_h = sans
            .items
            .iter()
            .find(|groupe| groupe.scope == "h")
            .expect("le groupe h est intact");
        assert_eq!(
            (groupe_h.count, groupe_h.unread),
            (2, 2),
            "l'autre groupe n'est pas touché par le marquage de g"
        );
        let avec = list_groups(&db, ANA, true, Pagination::from_raw(None, None))
            .await
            .expect("list_groups avec les lues réussit");
        let groupe_g = avec
            .items
            .iter()
            .find(|groupe| groupe.scope == "g")
            .expect("le groupe g est rendu avec les lues");
        assert_eq!(
            (groupe_g.count, groupe_g.unread),
            (5, 1),
            "les quatre anciennes sont lues, la récente reste non lue"
        );
    }

    /// Scenario « tout marquer respecte la même borne » : deux non lues en `g`, deux en `h`
    /// (dernier `id` = borne N), puis une notification plus récente en `g`. `mark_all_read`
    /// jusqu'à N marque les quatre et ne laisse que la récente non lue.
    #[tokio::test]
    async fn tout_marquer_respecte_la_meme_borne() {
        let db = db_migree().await;
        for n in 1..=2_i64 {
            notifier(&db, ANA, "g", n, false).await;
        }
        notifier(&db, ANA, "h", 3, false).await;
        // La borne N est le dernier `id` des quatre notifications « vues ».
        let borne = notifier(&db, ANA, "h", 4, false).await;
        let id_recente = notifier(&db, ANA, "g", 5, false).await;
        let marquees = mark_all_read(&db, ANA, borne)
            .await
            .expect("mark_all_read réussit");
        assert_eq!(marquees, 4, "les quatre notifications de la borne sont marquées");
        assert!(id_recente > borne, "sanity du banc : la récente dépasse la borne");
        let compte = counts(&db, ANA).await.expect("counts réussit");
        assert_eq!(compte.unread, 1, "seule la récente reste non lue");
        assert_eq!(compte.unread_groups, 1, "elle seule forme un groupe non lu");
        let groupes = list_groups(&db, ANA, false, Pagination::from_raw(None, None))
            .await
            .expect("list_groups sans les lues réussit");
        assert_eq!(groupes.items.len(), 1, "un seul groupe a encore une non lue");
        assert_eq!(groupes.items.first().expect("un groupe").latest_id, id_recente);
    }
}
