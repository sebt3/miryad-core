//! Ressource `workflow_triggers` (feature `triggers`) — contrat porté par `./entity.sdd`.
//!
//! Table `miryad_workflow_triggers` posée par `./migration.rs` : une ligne lie une source
//! (`schedule` ou `event`) à une définition de workflow **du même propriétaire**, sous le
//! `subject` de ce propriétaire (DSD `miryad-core/triggers`, `FR-1`, `FR-2`, `FR-4`). Le CRUD
//! est celui de la crate (REST, MCP, module `resources` de `lymaille`, parité
//! `miryad-core#FR-1`) ; la garde d'écriture est ici. Les liaisons **internes**
//! (réconciliation d'embedding, interrogation des flux) ne sont pas des lignes : elles sont
//! déclarées au montage (`./config.sdd`) et ne se suppriment pas par l'API. Une liaison de
//! données s'écrit même avant `configure` : seul son tir en dépend.

use sea_orm::ActiveValue;
use sea_orm::entity::prelude::*;
use serde::Deserialize;
use serde::Serialize;

use chrono::Utc;

use super::error::TriggersError;
use super::error::to_hook_error;
use super::model::validate_name;
use super::model::validate_source;
use crate::auth::AuthPrincipal;
use crate::resource::AccessPolicy;
use crate::resource::HookError;
use crate::resource::MiryadResource;
use crate::users::user;
use crate::workflow::definition;

/// Ligne de liaison de données persistée — la table `miryad_workflow_triggers` posée par
/// `./migration.rs`.
#[derive(Clone, Debug, PartialEq, DeriveEntityModel, Serialize, Deserialize)]
#[sea_orm(table_name = "miryad_workflow_triggers")]
pub struct Model {
    /// Clé primaire entière auto-incrémentée.
    #[sea_orm(primary_key)]
    #[serde(default)]
    pub id: i32,
    /// Propriétaire de la ligne — colonne injectée par la crate **après** les hooks.
    #[serde(default)]
    pub owner_id: i32,
    /// Nom de la liaison, unique par propriétaire.
    pub name: String,
    /// La liaison tire-t-elle ?
    pub enabled: bool,
    /// `"schedule"` ou `"event"` — immuable après création.
    pub source_kind: String,
    /// Intervalle horaire en secondes, source `schedule` seule.
    pub interval_secs: Option<i64>,
    /// Type d'événement déclencheur, source `event` seule.
    pub event_kind: Option<String>,
    /// Préfixe de portée de l'événement, optionnel.
    pub scope_prefix: Option<String>,
    /// Nom de la définition de workflow visée, du même propriétaire.
    pub workflow_name: String,
    /// Variables statiques transmises au run, colonne JSON objet.
    pub vars: Json,
    /// Horodatage de création, posé par `before_create`.
    #[serde(default)]
    pub created_at: DateTimeUtc,
    /// Horodatage de la dernière écriture, posé par les deux hooks.
    #[serde(default)]
    pub updated_at: DateTimeUtc,
}

/// Aucune relation : `owner_id` n'est pas une clé étrangère (`Must not` de ./entity.sdd).
#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}

/// Taille maximale des variables statiques sérialisées d'une liaison — 16 Kio
/// (`./entity.sdd` `Must` (3)).
const VARS_MAX_BYTES: usize = 16 * 1024;

/// Chaîne effective d'une colonne d'`ActiveModel` : la valeur posée (`Set`/`Unchanged`, la
/// forme qu'écrit `rest::core::mark_all_set`), sinon le repli — `existing` à la mise à jour
/// (fusion contractuelle), `""` à la création où `NotSet` est hors contrat. La branche `NotSet`
/// n'est jamais une panic (précédent `../dashboards/entity.rs`).
fn chaine_effective<'a>(value: &'a ActiveValue<String>, repli: &'a str) -> &'a str {
    match value {
        ActiveValue::Set(text) | ActiveValue::Unchanged(text) => text.as_str(),
        ActiveValue::NotSet => repli,
    }
}

/// Chaîne optionnelle effective, même règle de fusion que [`chaine_effective`].
fn chaine_optionnelle_effective<'a>(
    value: &'a ActiveValue<Option<String>>,
    repli: Option<&'a str>,
) -> Option<&'a str> {
    match value {
        ActiveValue::Set(Some(text)) | ActiveValue::Unchanged(Some(text)) => Some(text.as_str()),
        ActiveValue::Set(None) | ActiveValue::Unchanged(None) => None,
        ActiveValue::NotSet => repli,
    }
}

/// Entier optionnel effectif, même règle de fusion.
fn entier_optionnel_effectif(value: &ActiveValue<Option<i64>>, repli: Option<i64>) -> Option<i64> {
    match value {
        ActiveValue::Set(valeur) | ActiveValue::Unchanged(valeur) => *valeur,
        ActiveValue::NotSet => repli,
    }
}

/// Corps JSON effectif, même règle de fusion.
fn json_effectif<'a>(value: &'a ActiveValue<Json>, repli: &'a Json) -> &'a Json {
    match value {
        ActiveValue::Set(valeur) | ActiveValue::Unchanged(valeur) => valeur,
        ActiveValue::NotSet => repli,
    }
}

/// Contrôles (1) à (3) du `Must` de ./entity.sdd, sur les valeurs effectives (posées ou
/// fusionnées de l'`ActiveModel`, `existing` absent à la création) : `validate_name` (`008`),
/// `validate_source` (`001`/`002`), puis `vars` — un objet JSON de 16 Kio sérialisé au plus
/// (`001`). Premier échec interrompu, chaque erreur convertie par `to_hook_error`. Aucune règle
/// de ./model.sdd n'est recopiée ici.
fn refuser_forme(
    name: &str,
    source_kind: &str,
    interval_secs: Option<i64>,
    event_kind: Option<&str>,
    scope_prefix: Option<&str>,
    vars: &Json,
) -> Result<(), HookError> {
    validate_name(name).map_err(|err| to_hook_error(&err))?;
    validate_source(source_kind, interval_secs, event_kind, scope_prefix)
        .map_err(|err| to_hook_error(&err))?;
    if !vars.is_object() {
        return Err(to_hook_error(&TriggersError::InvalidSource));
    }
    let taille = serde_json::to_vec(vars)
        .map(|octets| octets.len())
        .map_err(|_| to_hook_error(&TriggersError::InvalidSource))?;
    if taille > VARS_MAX_BYTES {
        return Err(to_hook_error(&TriggersError::InvalidSource));
    }
    Ok(())
}

/// Contrôles (1) à (3) du `Must` de ./entity.sdd sur l'`ActiveModel` reçu, valeurs fusionnées
/// d'`existing` à la mise à jour (colonne posée, sinon celle de la ligne) — lu par les deux
/// hooks avant toute requête, le `async` block n'emportant que le résultat.
fn refuser_forme_effective(active: &ActiveModel, existing: Option<&Model>) -> Result<(), HookError> {
    let vars_absentes = serde_json::Value::Null;
    let (nom, source, interval, evenement, prefixe, vars) = match existing {
        Some(ligne) => (
            ligne.name.as_str(),
            ligne.source_kind.as_str(),
            ligne.interval_secs,
            ligne.event_kind.as_deref(),
            ligne.scope_prefix.as_deref(),
            &ligne.vars,
        ),
        None => ("", "", None, None, None, &vars_absentes),
    };
    refuser_forme(
        chaine_effective(&active.name, nom),
        chaine_effective(&active.source_kind, source),
        entier_optionnel_effectif(&active.interval_secs, interval),
        chaine_optionnelle_effective(&active.event_kind, evenement),
        chaine_optionnelle_effective(&active.scope_prefix, prefixe),
        json_effectif(&active.vars, vars),
    )
}

/// Contrôle (4) du `Must` de ./entity.sdd : le propriétaire du principal possède une
/// définition nommée `workflow_name` — lecture de `miryad_users.subject` puis de la table des
/// définitions (`owner_id` égal à l'identifiant de l'utilisateur, `name` égal). Aucune ligne
/// trouvée — utilisateur absent du compte du principal ou définition d'un autre propriétaire —
/// rend `UnknownWorkflow` (`003`) ; le code 011 (`UnknownOwner`) est réservé au tir, la
/// présente lecture étant une écriture (./entity.sdd `Raises`). Un `DbErr` de lecture n'est
/// jamais recodé ni copié dans le message : il traverse nu par `From<sea_orm::DbErr>` pour
/// `HookError` (./entity.sdd `Must not`, amendement 2026-11-26).
async fn refuser_definition_non_possedee<C>(
    db: &C,
    principal: &AuthPrincipal,
    workflow_name: &str,
) -> Result<(), HookError>
where
    C: sea_orm::ConnectionTrait,
{
    let utilisateur = user::Entity::find()
        .filter(user::Column::Subject.eq(principal.subject.as_str()))
        .one(db)
        .await?;
    let Some(utilisateur) = utilisateur else {
        return Err(to_hook_error(&TriggersError::UnknownWorkflow));
    };
    let possedee = definition::Entity::find()
        .filter(definition::Column::Name.eq(workflow_name))
        .filter(definition::Column::OwnerId.eq(utilisateur.id))
        .one(db)
        .await?;
    if possedee.is_none() {
        return Err(to_hook_error(&TriggersError::UnknownWorkflow));
    }
    Ok(())
}

impl MiryadResource for Entity {
    fn resource_name() -> &'static str {
        "workflow_triggers"
    }

    fn read_policy() -> AccessPolicy {
        AccessPolicy::OwnerOnly
    }

    fn write_policy() -> AccessPolicy {
        AccessPolicy::OwnerOnly
    }

    fn owner_column() -> Option<<Self as EntityTrait>::Column> {
        Some(Column::OwnerId)
    }

    fn label_column() -> Option<<Self as EntityTrait>::Column> {
        Some(Column::Name)
    }

    fn filterable_columns() -> Vec<<Self as EntityTrait>::Column> {
        vec![Column::SourceKind, Column::Enabled, Column::EventKind]
    }

    fn sortable_columns() -> Vec<<Self as EntityTrait>::Column> {
        vec![Column::Id, Column::Name, Column::CreatedAt]
    }

    /// Garde d'écriture de la création, dans l'ordre du `Must` de ./entity.sdd : (1) nom,
    /// (2) source, (3) `vars` — contrôlés à l'appel du hook, avant toute requête —, puis (4)
    /// propriété de la définition visée, awaited — premier échec interrompu, erreurs converties
    /// par `to_hook_error` ; enfin (5) pose de `created_at` et `updated_at` à l'instant courant.
    /// Ne pose jamais `owner_id` : l'injection de la crate le fait **après** les hooks.
    fn before_create<C>(
        db: &C,
        mut active: Self::ActiveModel,
        principal: &AuthPrincipal,
    ) -> impl std::future::Future<Output = Result<Self::ActiveModel, HookError>> + Send
    where
        C: sea_orm::ConnectionTrait,
    {
        // La forme est contrôlée à l'appel (avant le futur) ; `async fn` ne peut exprimer la
        // borne `+ Send` de la signature, la forme `impl Future` du trait est conservée.
        let forme = refuser_forme_effective(&active, None);
        async move {
            forme?;
            let workflow_name = chaine_effective(&active.workflow_name, "").to_string();
            refuser_definition_non_possedee(db, principal, &workflow_name).await?;
            let now = Utc::now();
            active.created_at = ActiveValue::Set(now);
            active.updated_at = ActiveValue::Set(now);
            Ok(active)
        }
    }

    /// Garde d'écriture de la mise à jour : les mêmes contrôles (1) à (3) sur la **valeur
    /// fusionnée** (colonne posée, sinon celle d'`existing`), à l'appel du hook, puis
    /// immuabilité de `source_kind` (`ImmutableField` `007`, ./entity.sdd `Must`) et (4) le
    /// contrôle de propriété de la définition, awaited ; `created_at` reste celui de la ligne
    /// existante, `updated_at` est posé à l'instant courant.
    fn before_update<C>(
        db: &C,
        mut active: Self::ActiveModel,
        existing: &Self::Model,
        principal: &AuthPrincipal,
    ) -> impl std::future::Future<Output = Result<Self::ActiveModel, HookError>> + Send
    where
        C: sea_orm::ConnectionTrait,
    {
        let forme = refuser_forme_effective(&active, Some(existing));
        let source_changee =
            chaine_effective(&active.source_kind, &existing.source_kind) != existing.source_kind.as_str();
        async move {
            forme?;
            if source_changee {
                return Err(to_hook_error(&TriggersError::ImmutableField {
                    field: "source_kind",
                }));
            }
            let workflow_name = chaine_effective(&active.workflow_name, &existing.workflow_name).to_string();
            refuser_definition_non_possedee(db, principal, &workflow_name).await?;
            active.created_at = ActiveValue::Set(existing.created_at);
            active.updated_at = ActiveValue::Set(Utc::now());
            Ok(active)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::ActiveModel;
    use super::Entity;
    use super::Model;
    use crate::auth::AuthPrincipal;
    use crate::auth::PrincipalSource;
    use crate::migration::Migrator;
    use crate::resource::AccessPolicy;
    use crate::resource::MiryadResource;
    use crate::users::user;
    use crate::workflow::definition;
    use crate::workflow::definition::DagSteps;
    use chrono::Utc;
    use sea_orm::ActiveModelTrait as _;
    use sea_orm::ActiveValue::NotSet;
    use sea_orm::ActiveValue::Set;
    use sea_orm::ActiveValue::Unchanged;
    use sea_orm::ColumnTrait as _;
    use sea_orm::ConnectionTrait as _;
    use sea_orm::Database;
    use sea_orm::DatabaseConnection;
    use sea_orm::EntityName as _;
    use sea_orm::EntityTrait as _;
    use sea_orm::Iden as _;
    use sea_orm::IntoActiveModel as _;
    use sea_orm::QueryFilter as _;
    use sea_orm_migration::MigratorTrait as _;
    use serde_json::json;

    // ── Fixtures ───────────────────────────────────────────────────────────────────────
    //
    // Les hooks de ./entity.sdd lisent la base (`Must` (4) : identifiant de l'utilisateur du
    // principal via `miryad_users.subject`, puis définition du même nom et du même
    // propriétaire) : le banc est un SQLite en mémoire monté par le `Migrator` de la crate
    // (précédent `src/auth/token.rs`), la feature `triggers` impliquant `db` et `workflow`.
    // `MockDatabase` à file vide ne peut pas répondre à ces deux lectures.

    /// Sujet du principal propriétaire des liaisons de test.
    const OWNER_SUBJECT: &str = "sujet-proprio";

    /// Instant fixe des fixtures : aucune horloge de test ne filtre dans les assertions.
    fn instant_fixe() -> chrono::DateTime<Utc> {
        chrono::DateTime::from_timestamp(1_763_942_400, 0).expect("instant de fixture valide")
    }

    /// Base neuve portant deux utilisateurs (`OWNER_SUBJECT` et un autre) et deux définitions :
    /// `ma-def` au propriétaire du principal, `rapport` à l'autre utilisateur seulement.
    async fn db_fixture() -> DatabaseConnection {
        let db = Database::connect("sqlite::memory:")
            .await
            .expect("SQLite en mémoire disponible");
        Migrator::up(&db, None)
            .await
            .expect("les migrations de la crate montent la base de test");
        for subject in [OWNER_SUBJECT, "sujet-autre"] {
            user::ActiveModel {
                subject: Set(subject.to_string()),
                email: Set(None),
                display_name: Set(None),
                created_at: Set(instant_fixe()),
                ..Default::default()
            }
            .insert(&db)
            .await
            .expect("l'utilisateur de fixture s'insère");
        }
        let owner_id = user::Entity::find()
            .filter(user::Column::Subject.eq(OWNER_SUBJECT))
            .one(&db)
            .await
            .expect("la relecture de l'utilisateur réussit")
            .expect("l'utilisateur de fixture existe")
            .id;
        let other_id = user::Entity::find()
            .filter(user::Column::Subject.eq("sujet-autre"))
            .one(&db)
            .await
            .expect("la relecture de l'autre utilisateur réussit")
            .expect("l'autre utilisateur de fixture existe")
            .id;
        for (name, owner) in [("ma-def", Some(owner_id)), ("rapport", Some(other_id))] {
            definition::ActiveModel {
                name: Set(name.to_string()),
                steps: Set(DagSteps(Vec::new())),
                owner_id: Set(owner),
                created_at: Set(instant_fixe()),
                ..Default::default()
            }
            .insert(&db)
            .await
            .expect("la définition de fixture s'insère");
        }
        db
    }

    fn principal() -> AuthPrincipal {
        AuthPrincipal {
            subject: OWNER_SUBJECT.to_string(),
            email: None,
            preferred_username: None,
            source: PrincipalSource::ApiToken { token_id: 1 },
        }
    }

    /// `ActiveModel` dans la forme que produit `rest::core::mark_all_set` avant le hook :
    /// colonnes posées, clé et propriétaire non posés.
    fn active_avec(
        name: &str,
        source_kind: &str,
        interval_secs: Option<i64>,
        event_kind: Option<&str>,
        workflow_name: &str,
        vars: serde_json::Value,
    ) -> ActiveModel {
        ActiveModel {
            id: NotSet,
            owner_id: NotSet,
            name: Set(name.to_string()),
            enabled: Set(true),
            source_kind: Set(source_kind.to_string()),
            interval_secs: Set(interval_secs),
            event_kind: Set(event_kind.map(str::to_string)),
            scope_prefix: Set(None),
            workflow_name: Set(workflow_name.to_string()),
            vars: Set(vars),
            created_at: Set(instant_fixe()),
            updated_at: Set(instant_fixe()),
        }
    }

    /// Ligne `schedule` de la base, telle que relue par la surface avant une mise à jour.
    fn existing_schedule() -> Model {
        Model {
            id: 1,
            owner_id: 42,
            name: "liaison".to_string(),
            enabled: true,
            source_kind: "schedule".to_string(),
            interval_secs: Some(60),
            event_kind: None,
            scope_prefix: None,
            workflow_name: "ma-def".to_string(),
            vars: json!({}),
            created_at: instant_fixe(),
            updated_at: instant_fixe(),
        }
    }

    /// Extrait le code applicatif et le message d'un rejet attendu.
    fn rejection(err: crate::resource::HookError) -> (Option<String>, String) {
        (err.code, err.message)
    }

    /// Scenario « une liaison horaire valide s'écrit » : `Ok`, `created_at` et `updated_at`
    /// posés par le hook, `owner_id` non touché (injecté après les hooks).
    #[tokio::test]
    async fn scenario_une_liaison_horaire_valide_secrit() {
        let db = db_fixture().await;
        let rendu = Entity::before_create(
            &db,
            active_avec("liaison", "schedule", Some(60), None, "ma-def", json!({})),
            &principal(),
        )
        .await
        .expect("la liaison horaire valide passe le hook");
        assert!(
            matches!(rendu.created_at, Set(_)),
            "created_at est posé par le hook : {:?}",
            rendu.created_at
        );
        match rendu.created_at {
            Set(created) => assert!(
                created > instant_fixe(),
                "created_at est posé à l'instant courant, pas à la valeur soumise : {created}"
            ),
            other => panic!("created_at doit être posé : {other:?}"),
        }
        match rendu.updated_at {
            Set(updated) => assert!(
                updated > instant_fixe(),
                "updated_at est posé à l'instant courant, pas à la valeur soumise : {updated}"
            ),
            other => panic!("updated_at doit être posé : {other:?}"),
        }
        assert!(
            matches!(rendu.owner_id, NotSet),
            "le hook ne pose jamais owner_id : {:?}",
            rendu.owner_id
        );
    }

    /// Scenario « une liaison d'événement valide s'écrit » : `source_kind = "event"`,
    /// `event_kind` valide, préfixe de portée, définition possédée — `Ok`.
    #[tokio::test]
    async fn scenario_une_liaison_devenement_valide_secrit() {
        let db = db_fixture().await;
        let mut active = active_avec(
            "veille",
            "event",
            None,
            Some("feeds.entry.created"),
            "ma-def",
            json!({}),
        );
        active.scope_prefix = Set(Some("feed/".to_string()));
        Entity::before_create(&db, active, &principal())
            .await
            .expect("la liaison d'événement valide passe le hook");
    }

    /// Scenario « une définition d'un autre propriétaire est refusée » : `UnknownWorkflow`
    /// (`003`), jamais la définition d'autrui.
    #[tokio::test]
    async fn scenario_une_definition_dun_autre_proprietaire_est_refusee() {
        let db = db_fixture().await;
        let resultat = Entity::before_create(
            &db,
            active_avec("volee", "schedule", Some(60), None, "rapport", json!({})),
            &principal(),
        )
        .await;
        match resultat {
            Err(err) => {
                let (code, message) = rejection(err);
                assert_eq!(code.as_deref(), Some("trigger_invalid"), "le code est applicatif");
                assert!(
                    message.starts_with("MRD-TRIGGERS-003"),
                    "aucune définition de ce nom pour ce propriétaire : {message}"
                );
            }
            Ok(_) => panic!("la définition d'un autre utilisateur devait être refusée"),
        }
    }

    /// Scenario « les formes invalides sont refusées dans l'ordre » : nom vide `008`,
    /// intervalle hors bornes `002`, `vars` non-objet `001`.
    #[tokio::test]
    async fn scenario_les_formes_invalides_sont_refusees_dans_l_ordre() {
        let db = db_fixture().await;
        let cas = vec![
            (
                active_avec("", "schedule", Some(60), None, "ma-def", json!({})),
                "MRD-TRIGGERS-008",
            ),
            (
                active_avec("liaison", "schedule", Some(5), None, "ma-def", json!({})),
                "MRD-TRIGGERS-002",
            ),
            (
                active_avec("liaison", "schedule", Some(60), None, "ma-def", json!([1])),
                "MRD-TRIGGERS-001",
            ),
        ];
        for (active, attendu) in cas {
            match Entity::before_create(&db, active, &principal()).await {
                Err(err) => assert!(
                    err.message.starts_with(attendu),
                    "le rejet devait porter {attendu} : {:?}",
                    err.message
                ),
                Ok(_) => panic!("la forme invalide {attendu} devait être refusée"),
            }
        }
    }

    /// Scenario « la source est immuable » : `source_kind` modifié rend `ImmutableField`
    /// (`007`) ; un `interval_secs` modifié passe, `created_at` reste celui de la ligne et
    /// `updated_at` est rajeuni.
    #[tokio::test]
    async fn scenario_la_source_est_immuable() {
        let db = db_fixture().await;
        let muetee = ActiveModel {
            id: Unchanged(1),
            owner_id: Unchanged(42),
            name: Unchanged("liaison".to_string()),
            enabled: Unchanged(true),
            source_kind: Set("event".to_string()),
            interval_secs: Set(None),
            event_kind: Set(Some("feeds.entry.created".to_string())),
            scope_prefix: Set(None),
            workflow_name: Unchanged("ma-def".to_string()),
            vars: Unchanged(json!({})),
            created_at: Unchanged(instant_fixe()),
            updated_at: Unchanged(instant_fixe()),
        };
        match Entity::before_update(&db, muetee, &existing_schedule(), &principal()).await {
            Err(err) => assert!(
                err.message.starts_with("MRD-TRIGGERS-007"),
                "la source est immuable : {:?}",
                err.message
            ),
            Ok(_) => panic!("le changement de source devait être refusé"),
        }
        let interval_modifie = ActiveModel {
            interval_secs: Set(Some(30)),
            ..existing_schedule().into_active_model()
        };
        let rendu = Entity::before_update(&db, interval_modifie, &existing_schedule(), &principal())
            .await
            .expect("un intervalle modifié passe, la source étant inchangée");
        match rendu.created_at {
            sea_orm::ActiveValue::Set(created) | sea_orm::ActiveValue::Unchanged(created) => {
                assert_eq!(created, instant_fixe(), "created_at reste celui de la ligne");
            }
            sea_orm::ActiveValue::NotSet => panic!("created_at est conservé, jamais absent"),
        }
        match rendu.updated_at {
            sea_orm::ActiveValue::Set(updated) | sea_orm::ActiveValue::Unchanged(updated) => {
                assert!(updated >= instant_fixe(), "updated_at est rajeuni : {updated}");
            }
            sea_orm::ActiveValue::NotSet => panic!("updated_at est posé, jamais absent"),
        }
    }

    /// Scenario « la ressource est `OwnerOnly` » : nom, politiques et colonne propriétaire lus
    /// tels que la spec les expose — déclarations lues à l'identique par REST et MCP.
    #[test]
    fn scenario_la_ressource_est_owneronly() {
        assert_eq!(Entity::resource_name(), "workflow_triggers");
        assert_eq!(Entity::read_policy(), AccessPolicy::OwnerOnly);
        assert_eq!(Entity::write_policy(), AccessPolicy::OwnerOnly);
        assert_eq!(
            Entity.table_name(),
            "miryad_workflow_triggers",
            "la table est celle de ./migration.sdd"
        );
        assert_eq!(
            Entity::owner_column().map(|col| col.to_string()).as_deref(),
            Some("owner_id"),
            "la colonne propriétaire est owner_id"
        );
        assert_eq!(
            Entity::label_column().map(|col| col.to_string()).as_deref(),
            Some("name"),
            "la colonne de libellé est name"
        );
        let filtrables: Vec<String> = Entity::filterable_columns()
            .iter()
            .map(sea_orm::Iden::to_string)
            .collect();
        assert_eq!(
            filtrables,
            vec!["source_kind", "enabled", "event_kind"],
            "les colonnes filtrables sont SourceKind, Enabled, EventKind"
        );
        let triables: Vec<String> = Entity::sortable_columns()
            .iter()
            .map(sea_orm::Iden::to_string)
            .collect();
        assert_eq!(
            triables,
            vec!["id", "name", "created_at"],
            "les colonnes triables sont Id, Name, CreatedAt"
        );
    }

    /// Retire la table des définitions de la base de fixture : la lecture de définition du
    /// contrôle (4) tombe alors sur une panne de base (« table manquante »).
    async fn without_definitions_table(db: &DatabaseConnection) {
        db.execute_unprepared("DROP TABLE miryad_workflow_definitions")
            .await
            .expect("la table des définitions se retire de la base de test");
    }

    /// Vérifie qu'un `HookError` rendu par une lecture est une panne de base nue :
    /// `into_database_error` rend `Ok` et le message ne cite ni table ni texte de driver
    /// (`Must not` de ./entity.sdd, amendement 2026-11-26).
    fn assert_panne_de_base_nue(err: crate::resource::HookError) {
        assert!(err.code.is_none(), "pas de code applicatif sur une panne de base");
        let message = err.message.clone();
        assert!(
            !message.contains("miryad_workflow_definitions"),
            "le message ne cite pas la table : {message}"
        );
        assert!(
            !message.contains("no such table"),
            "le message ne cite pas le texte du driver : {message}"
        );
        assert!(
            err.into_database_error().is_ok(),
            "le HookError porte le DbErr nu : {message}"
        );
    }

    /// Scenario « une panne de base à la lecture de la définition n'est pas un rejet de la
    /// liaison » : table des définitions absente, `before_create` rend une erreur de base
    /// (`into_database_error` rend `Ok`), jamais un rejet `trigger_invalid`.
    #[tokio::test]
    async fn scenario_une_panne_de_base_a_la_lecture_de_la_definition_nest_pas_un_rejet_de_la_liaison() {
        let db = db_fixture().await;
        without_definitions_table(&db).await;
        let resultat = Entity::before_create(
            &db,
            active_avec("liaison", "schedule", Some(60), None, "ma-def", json!({})),
            &principal(),
        )
        .await
        .expect_err("la table des définitions manquante fait échouer la lecture");
        assert_panne_de_base_nue(resultat);
    }

    /// Volet `before_update` de la case 5 : l'autre lecture des mêmes lignes de contrôle (4)
    /// propage le même `DbErr` nu lors d'une panne de base sur la table des définitions.
    #[tokio::test]
    async fn panne_de_base_en_mise_a_jour_propage_le_db_err_nu() {
        let db = db_fixture().await;
        without_definitions_table(&db).await;
        let resultat = Entity::before_update(
            &db,
            existing_schedule().into_active_model(),
            &existing_schedule(),
            &principal(),
        )
        .await
        .expect_err("la table des définitions manquante fait échouer la lecture");
        assert_panne_de_base_nue(resultat);
    }
}
