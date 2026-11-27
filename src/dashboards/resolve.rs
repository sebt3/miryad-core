//! Résolution du tableau effectif et suppression par écran (`./resolve.sdd`).
//!
//! Fonctions de bibliothèque (DSD `miryad-core/dashboards`, `FR-4`, `FR-6`) : aucune route — la
//! route de résolution est à l'hôte (DSD `DEC-4`). Toutes trois sont génériques sur
//! `ConnectionTrait` (`miryad-core#CON-7`) et ne dérivent **aucune** identité : l'`owner_id` est
//! passé par l'appelant, une ligne d'un autre propriétaire n'est jamais rendue. La résolution est
//! en lecture seule — l'absence de personnalisation est le chemin normal, jamais un premier
//! passage qui écrit. Un `sea_orm::DbErr` traverse nu par [`DashboardsFailure::Db`], jamais
//! recodé. Portage de `app/src/dashboards/resolve.rs` de `vanyline`, sans la traduction
//! nom → identifiant (domaine).

use sea_orm::ColumnTrait;
use sea_orm::ConnectionTrait;
use sea_orm::EntityTrait;
use sea_orm::QueryFilter;

use super::config::current;
use super::entity::Column;
use super::entity::Entity;
use super::error::DashboardsError;
use super::error::DashboardsFailure;
use super::model::DashboardDef;
use super::model::DashboardView;
use super::model::Kind;
use super::model::Origin;
use super::model::Resolved;
use super::validate::validate_definition;
use super::validate::validate_screen;

/// Le seul genre qu'une résolution considère : la personnalisation de l'écran par le
/// propriétaire. Un tableau `complementary` ne se résout jamais ici — il s'ouvre par l'API
/// générique de la ressource (`Must` de ./resolve.sdd) ; `default` et `ephemeral` ne sont pas
/// des lignes.
const KIND_CUSTOM: &str = "custom";

/// Le tableau effectif de l'écran `screen` pour le propriétaire `owner_id` passé par l'appelant.
///
/// Chemin du `Must` de ./resolve.sdd, dans l'ordre : validation de l'écran (`014`) **avant**
/// toute lecture et avant toute lecture de la cellule de ./config.sdd ; `SELECT` borné
/// `owner_id` + `screen` + `kind = 'custom'` ; **trouvée** → `Origin::Custom` après
/// `validate_definition` en défense en profondeur — une ligne qui ne passe plus la validation est
/// une erreur `Invalid` journalisée en `tracing::error!`, jamais un retour silencieux au défaut ;
/// **absente** → le défaut de l'hôte `default_for(screen)`, `Origin::Default` et `id` `None`,
/// après la même validation (un défaut invalide est une faute de l'hôte, rendue en `Invalid`) ;
/// aucun défaut → `NoDefault` (`010`) journalisé en `tracing::error!`. Tout ou rien : aucune
/// fusion, aucun tri, aucun complément de la personnalisation avec le défaut.
///
/// # Errors
///
/// [`DashboardsError::InvalidScreen`] (`014`) si `screen` est invalide ;
/// [`DashboardsError::NoDefault`] (`010`) si aucune ligne et aucun défaut ; tout code de
/// `validate_definition` (`012`, `001`..`009`, `014`) sur la ligne stockée ou le défaut ; tout
/// `DbErr` nu par [`DashboardsFailure::Db`].
pub async fn resolve<C: ConnectionTrait>(
    db: &C,
    owner_id: i32,
    screen: &str,
) -> Result<Resolved, DashboardsFailure> {
    validate_screen(screen)?;
    let ligne = Entity::find()
        .filter(Column::OwnerId.eq(owner_id))
        .filter(Column::Screen.eq(screen))
        .filter(Column::Kind.eq(KIND_CUSTOM))
        .one(db)
        .await?;
    if let Some(ligne) = ligne {
        let def = DashboardDef {
            title: ligne.title.clone(),
            layout: ligne.body.layout.clone(),
            widgets: ligne.body.widgets.clone(),
        };
        if let Err(err) = validate_definition(&def, screen) {
            // La corruption se voit : erreur typée et trace d'erreur, jamais le défaut. La
            // configuration absente n'est pas une corruption de la ligne : elle se propage telle
            // quelle, sans trace.
            if !matches!(err, DashboardsError::NotConfigured) {
                tracing::error!(
                    code = err.code(),
                    screen,
                    "stored dashboard definition failed validation"
                );
            }
            return Err(err.into());
        }
        return Ok(Resolved {
            origin: Origin::Custom,
            dashboard: DashboardView {
                id: Some(ligne.id),
                screen: ligne.screen,
                kind: Kind::Custom,
                title: ligne.title,
                layout: ligne.body.layout,
                widgets: ligne.body.widgets,
            },
        });
    }
    if let Some(def) = current()?.defaults().default_for(screen) {
        validate_definition(&def, screen)?;
        return Ok(Resolved {
            origin: Origin::Default,
            dashboard: DashboardView {
                id: None,
                screen: screen.to_string(),
                kind: Kind::Default,
                title: def.title,
                layout: def.layout,
                widgets: def.widgets,
            },
        });
    }
    tracing::error!(
        code = DashboardsError::NoDefault.code(),
        screen,
        "no default dashboard for this screen"
    );
    Err(DashboardsError::NoDefault.into())
}

/// Supprime la personnalisation `custom` du propriétaire `owner_id` pour l'écran `screen`, rend
/// le nombre de lignes supprimées (`0` ou `1`) : après `reset`, [`resolve`] rend les défauts.
/// L'écran est d'abord validé (`014`) ; la suppression est **toujours** bornée au propriétaire
/// passé par l'appelant — la ligne d'un autre propriétaire ne peut pas être touchée.
///
/// # Errors
///
/// [`DashboardsError::InvalidScreen`] (`014`) si `screen` est invalide ; tout `DbErr` nu par
/// [`DashboardsFailure::Db`].
pub async fn reset<C: ConnectionTrait>(
    db: &C,
    owner_id: i32,
    screen: &str,
) -> Result<u64, DashboardsFailure> {
    validate_screen(screen)?;
    let resultat = Entity::delete_many()
        .filter(Column::OwnerId.eq(owner_id))
        .filter(Column::Screen.eq(screen))
        .filter(Column::Kind.eq(KIND_CUSTOM))
        .exec(db)
        .await?;
    Ok(resultat.rows_affected)
}

/// Supprime **tous** les tableaux de l'écran `screen` — `custom` et `complementary`, tous
/// propriétaires — et rend le nombre supprimé. La cascade « supprimer un projet » est un appel de
/// l'hôte (DSD `FR-6`) : la crate ne pose aucune clé étrangère. L'écran est d'abord validé
/// (`014`) ; la suppression n'est **jamais** restreinte à un propriétaire.
///
/// # Errors
///
/// [`DashboardsError::InvalidScreen`] (`014`) si `screen` est invalide ; tout `DbErr` nu par
/// [`DashboardsFailure::Db`].
pub async fn delete_by_screen<C: ConnectionTrait>(db: &C, screen: &str) -> Result<u64, DashboardsFailure> {
    validate_screen(screen)?;
    let resultat = Entity::delete_many()
        .filter(Column::Screen.eq(screen))
        .exec(db)
        .await?;
    Ok(resultat.rows_affected)
}

#[cfg(test)]
mod tests {
    use super::delete_by_screen;
    use super::reset;
    use super::resolve;
    use crate::dashboards::error::DashboardsFailure;
    use sea_orm::ConnectionTrait;

    /// Connexion simulée à file vide : toute requête émise rendrait une erreur de file vide
    /// consignée au journal — un journal vide prouve qu'aucune n'a été émise.
    fn mock_vide() -> sea_orm::DatabaseConnection {
        sea_orm::MockDatabase::new(sea_orm::DbBackend::Sqlite).into_connection()
    }

    /// Les énoncés effectivement émis, rendus par `Display` (valeurs injectées).
    fn statements_du_log(db: sea_orm::DatabaseConnection) -> Vec<String> {
        db.into_transaction_log()
            .iter()
            .flat_map(sea_orm::Transaction::statements)
            .map(ToString::to_string)
            .collect()
    }

    /// Le rendu d'un échec attendu, pour les messages d'assertion.
    fn rendu_echec<T>(resultat: &Result<T, DashboardsFailure>) -> String {
        match resultat {
            Ok(_) => "Ok(...)".to_string(),
            Err(err) => err.to_string(),
        }
    }

    /// Scenario « un écran invalide est refusé » (`./resolve.sdd`) — verrou d'ordre dans le
    /// processus **sans configuration** (la cellule de ./config.sdd n'est jamais posée ici,
    /// contrat des tests inline de la librairie) : `resolve`, `reset` et `delete_by_screen`
    /// rendent `InvalidScreen` (`014`) — et non `NotConfigured` (`012`) — et n'émettent aucune
    /// requête : la validation de l'écran passe avant la base et avant la cellule.
    #[tokio::test]
    async fn scenario_un_ecran_invalide_est_refuse_avant_cellule_et_avant_base() {
        let resultat = resolve(&mock_vide(), 1, "").await;
        match &resultat {
            Err(DashboardsFailure::Invalid(err)) => assert_eq!(err.code(), "MRD-DASHBOARDS-014"),
            _ => panic!(
                "écran vide sans configuration : attendu 014, rendu {}",
                rendu_echec(&resultat)
            ),
        }

        let resultat = reset(&mock_vide(), 1, "").await;
        match &resultat {
            Err(DashboardsFailure::Invalid(err)) => assert_eq!(err.code(), "MRD-DASHBOARDS-014"),
            _ => panic!(
                "écran vide sans configuration : attendu 014, rendu {}",
                rendu_echec(&resultat)
            ),
        }

        let resultat = delete_by_screen(&mock_vide(), "").await;
        match &resultat {
            Err(DashboardsFailure::Invalid(err)) => assert_eq!(err.code(), "MRD-DASHBOARDS-014"),
            _ => panic!(
                "écran vide sans configuration : attendu 014, rendu {}",
                rendu_echec(&resultat)
            ),
        }
    }

    /// Scenario (Raises « `012` » de ./resolve.sdd) : écran valide, cellule jamais posée — la
    /// `SELECT` est émise (le `Must` cherche la ligne avant de lire la cellule), puis
    /// `NotConfigured` (`012`) : ni défaut implicite, ni validation implicite, des deux voies —
    /// ligne absente (lecture de la cellule pour `default_for`) comme ligne trouvée
    /// (`validate_definition` en défense).
    #[tokio::test]
    async fn resolve_sans_configuration_rend_not_configured_apres_la_lecture() {
        use crate::dashboards::entity::Model;
        use crate::dashboards::model::DashboardBody;
        use crate::dashboards::model::Layout;

        let db = sea_orm::MockDatabase::new(sea_orm::DbBackend::Sqlite)
            .append_query_results::<Model, _, _>([[]])
            .into_connection();
        let rendu = resolve(&db, 1, "home").await.unwrap_err().to_string();
        assert!(
            rendu.starts_with("MRD-DASHBOARDS-012"),
            "voie sans ligne, cellule absente : attendu 012, rendu {rendu}"
        );
        assert_eq!(
            statements_du_log(db).len(),
            1,
            "le `SELECT` est émis avant la lecture de la cellule (ordre du `Must`)"
        );

        let fige = chrono::TimeZone::timestamp_opt(&chrono::Utc, 1_700_000_000, 0)
            .single()
            .expect("horodatage figé de test");
        let ligne = Model {
            id: 5,
            owner_id: 1,
            screen: "home".to_string(),
            kind: "custom".to_string(),
            title: "tableau".to_string(),
            body: DashboardBody {
                layout: Layout::default(),
                widgets: Vec::new(),
            },
            created_at: fige,
            updated_at: fige,
        };
        let db = sea_orm::MockDatabase::new(sea_orm::DbBackend::Sqlite)
            .append_query_results([[ligne]])
            .into_connection();
        let rendu = resolve(&db, 1, "home").await.unwrap_err().to_string();
        assert!(
            rendu.starts_with("MRD-DASHBOARDS-012"),
            "voie avec ligne, cellule absente : attendu 012, rendu {rendu}"
        );
    }

    // ── Scénarios 6 et 7 contre PostgreSQL réel (`#[ignore]`, convention du banc : variable
    // `MIRYAD_TEST_PG_URL`, modèle `src/dashboards/migration.rs`) ──────────────────────────
    //
    // Voie (b) de la double couverture : « la ligne du propriétaire 2 est intacte » et « celle
    // de `project/q` reste » sont des propriétés de **données** qu'une file `MockDatabase` ne
    // peut pas prouver (elle n'évalue pas les `WHERE`) — le binaire
    // `tests/dashboards_config.rs` verrouie de son côté l'énoncé émis (filtre borné de `reset`,
    // jamais borné de `delete_by_screen`). Ces tests montent un schéma neuf, posent la table par
    // la migration du module, puis éprouvent les deux suppressions. Ni `resolve` ni la cellule de
    // ./config.sdd n'y sont nécessaires : `reset` et `delete_by_screen` ne lisent que
    // `validate_screen`.

    /// Variable d'environnement portant l'URL PostgreSQL de test (jamais affichée).
    const PG_URL_VAR: &str = "MIRYAD_TEST_PG_URL";

    const TABLE: &str = "miryad_dashboards";

    fn pg_url() -> Option<String> {
        std::env::var(PG_URL_VAR).ok().filter(|v| !v.is_empty())
    }

    /// Les messages d'échec ne contiennent jamais l'URL (elle porte un mot de passe).
    fn scrub_url(text: &str, url: &str) -> String {
        text.replace(url, "<url>")
    }

    /// Base neuve d'un test : schéma `t_<16 hex>` posé par une connexion d'amorçage, pool dont
    /// le `search_path` est ce schéma (pattern `src/matrix/store/test_support.rs`).
    async fn pg_schema_db() -> sea_orm::DatabaseConnection {
        let url = pg_url().expect("MIRYAD_TEST_PG_URL posée pour ce test");
        let boot = sea_orm::Database::connect(url.as_str())
            .await
            .unwrap_or_else(|err| {
                panic!(
                    "connexion PostgreSQL impossible : {}",
                    scrub_url(&err.to_string(), &url)
                )
            });
        let schema = format!("t_{:016x}", rand::random::<u64>());
        boot.execute_unprepared(&format!("CREATE SCHEMA \"{schema}\""))
            .await
            .unwrap_or_else(|err| {
                panic!(
                    "création du schéma de test impossible : {}",
                    scrub_url(&err.to_string(), &url)
                )
            });
        boot.close().await.unwrap_or_else(|err| {
            panic!(
                "fermeture de l'amorçage impossible : {}",
                scrub_url(&err.to_string(), &url)
            )
        });
        let mut opts = sea_orm::ConnectOptions::new(url.clone());
        opts.set_schema_search_path(schema);
        sea_orm::Database::connect(opts).await.unwrap_or_else(|err| {
            panic!(
                "pool sur le schéma de test impossible : {}",
                scrub_url(&err.to_string(), &url)
            )
        })
    }

    /// La table posée par la migration du module (`crate::dashboards::migration::migrations`).
    async fn migrer(db: &sea_orm::DatabaseConnection) {
        for migration in crate::dashboards::migration::migrations() {
            migration
                .up(&sea_orm_migration::prelude::SchemaManager::new(db))
                .await
                .expect("up réussit sur une base PostgreSQL vide");
        }
    }

    /// Ligne insérée en SQL brut (la table, pas l'entité : ces scénarios n'éprouvent aucune
    /// écriture de la crate) — `body` vide, horodatages figés, comme `src/dashboards/migration.rs`.
    async fn inserer_ligne(db: &sea_orm::DatabaseConnection, owner_id: i64, screen: &str, kind: &str) {
        db.execute_unprepared(&format!(
            "INSERT INTO {TABLE} (owner_id, screen, kind, title, body, created_at, updated_at) \
             VALUES ({owner_id}, '{screen}', '{kind}', 'titre', '{{}}', \
             '2026-11-24T00:00:00Z', '2026-11-24T00:00:00Z')"
        ))
        .await
        .unwrap_or_else(|err| panic!("insertion ({owner_id}, {screen}, {kind}) impossible : {err}"));
    }

    /// Nombre de lignes de la table sous la condition `ou`.
    async fn compter(db: &sea_orm::DatabaseConnection, ou: &str) -> i64 {
        let lignes = db
            .query_all_raw(sea_orm::Statement::from_string(
                db.get_database_backend(),
                format!("SELECT COUNT(*) AS n FROM {TABLE} WHERE {ou}"),
            ))
            .await
            .expect("la sonde de comptage réussit");
        match lignes.first() {
            Some(ligne) => ligne.try_get::<i64>("", "n").expect("COUNT rend un entier"),
            None => panic!("COUNT rend exactement une ligne"),
        }
    }

    /// Scenario « reset rend les défauts » (`./resolve.sdd`) — voie PostgreSQL réel : deux lignes
    /// `custom` de `"home"`, des propriétaires 1 et 2 ; `reset(db, 1, "home")` rend `1`, ne
    /// laisse **aucune** ligne `custom` au propriétaire 1 et laisse la ligne du propriétaire 2
    /// **intacte**. Le « puis `resolve` rend `Default` » est prouvé par la voie `MockDatabase` du
    /// binaire `tests/dashboards_config.rs` (`resolve` exige la cellule posée, absente du
    /// processus de test de la librairie).
    #[tokio::test]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
    async fn scenario_reset_rend_les_defauts_sur_postgres_reel() {
        let db = pg_schema_db().await;
        migrer(&db).await;
        inserer_ligne(&db, 1, "home", "custom").await;
        inserer_ligne(&db, 2, "home", "custom").await;
        let supprimees = reset(&db, 1, "home").await.expect("reset sur une base réelle");
        assert_eq!(supprimees, 1, "`reset` rend le nombre de lignes supprimées");
        assert_eq!(
            compter(&db, "owner_id = 1 AND screen = 'home' AND kind = 'custom'").await,
            0,
            "la ligne du propriétaire 1 est supprimée"
        );
        assert_eq!(
            compter(&db, "owner_id = 2 AND screen = 'home' AND kind = 'custom'").await,
            1,
            "la ligne du propriétaire 2 est intacte"
        );
    }

    /// Scenario « `delete_by_screen` retire tous les propriétaires et tous les genres, et eux
    /// seuls » (`./resolve.sdd`) — voie PostgreSQL réel : sur `"project/p"` une `custom` du
    /// propriétaire 1 et une `complementary` du propriétaire 2, sur `"project/q"` une `custom` du
    /// propriétaire 1 ; `delete_by_screen(db, "project/p")` rend `2` et **la ligne de
    /// `"project/q"` reste**, seule en table.
    #[tokio::test]
    #[ignore = "exige PostgreSQL (MIRYAD_TEST_PG_URL)"]
    async fn scenario_delete_by_screen_ne_retire_que_lecran_vise_sur_postgres_reel() {
        let db = pg_schema_db().await;
        migrer(&db).await;
        inserer_ligne(&db, 1, "project/p", "custom").await;
        inserer_ligne(&db, 2, "project/p", "complementary").await;
        inserer_ligne(&db, 1, "project/q", "custom").await;
        let supprimees = delete_by_screen(&db, "project/p")
            .await
            .expect("delete_by_screen sur une base réelle");
        assert_eq!(
            supprimees, 2,
            "custom et complementary, tous propriétaires, de project/p"
        );
        assert_eq!(
            compter(&db, "screen = 'project/q' AND owner_id = 1 AND kind = 'custom'").await,
            1,
            "la ligne de project/q reste"
        );
        assert_eq!(
            compter(&db, "TRUE").await,
            1,
            "et elles seules : seule celle-là reste en table"
        );
    }
}
