//! Montage commun des modules natifs de Memory d'une session (`src/lymaille/natives.sdd`, case M1) :
//! `memory_session` et `memory_user`, avec les droits que la nature de l'agent donne (table
//! `native_modules` de `lymaille` 0.5.1, qui fait foi).

use std::sync::Arc;

use ::lymaille::{
    AgentKind, Clock, EngineBuilder, EventSink, MemoryAccess, MemoryLevel, MemoryScopes, NativeModule,
    SessionId, memory_module, memory_module_read_only, native_modules,
};

use crate::lymaille::LymailleError;
use crate::lymaille::store::LymailleStores;

/// Noms Rhai des modules de Memory montés par ce fichier, dans l'ordre de la table `lymaille`.
// Consommateur : M4 et M6 ; provisoire jusqu'à leur arrivée.
#[allow(dead_code)]
pub(crate) const MEMORY_MODULE_NAMES: [&str; 2] = ["memory_session", "memory_user"];

/// Ce que le montage d'une session lit de l'hôte pour rendre ses modules de Memory.
// Consommateur : M4 (session interactive) et M6 (sous-agent de workflow) ; provisoire jusqu'à M4.
#[allow(dead_code)]
pub(crate) struct MemoryEnv<'a> {
    /// Fabrique des stores, liée au `subject` de la session.
    pub(crate) stores: &'a LymailleStores,
    /// Identifiant de la session, portée du niveau de session.
    pub(crate) session: &'a SessionId,
    /// Canal des événements émis par les modules d'écriture.
    pub(crate) sink: &'a Arc<dyn EventSink>,
    /// Horloge des événements.
    pub(crate) clock: &'a Arc<dyn Clock>,
}

/// Rend les modules de Memory d'une nature d'agent, dans l'ordre de la table `lymaille`.
///
/// # Errors
///
/// `LymailleError::Config("unknown memory access")` si `lymaille` ajoute un accès que ce montage ne
/// connaît pas : jamais un accès accordé au silence.
// Consommateur : M4 et M6 ; provisoire jusqu'à leur arrivée.
#[allow(dead_code)]
pub(crate) fn memory_modules(
    kind: AgentKind,
    env: &MemoryEnv<'_>,
) -> Result<Vec<(&'static str, rhai::Module)>, LymailleError> {
    // Les stores et les portées sont ceux du `subject` : la référence utilisateur est ce `subject`,
    // la référence partagée reste vide (le niveau partagé n'est jamais monté ici).
    let memories = Arc::new(env.stores.memories());
    let scopes = || MemoryScopes::new(env.stores.subject(), "", env.session);
    let mut modules = Vec::new();
    for native in native_modules(kind, false, false) {
        let name = native.name();
        let module = match native {
            NativeModule::MemorySession => memory_module(
                MemoryLevel::Session,
                Arc::clone(&memories),
                scopes(),
                Arc::clone(env.sink),
                Arc::clone(env.clock),
            ),
            NativeModule::MemoryUser(MemoryAccess::Read) => memory_module_read_only(
                MemoryLevel::User,
                Arc::clone(&memories),
                scopes(),
                Arc::clone(env.sink),
                Arc::clone(env.clock),
            ),
            NativeModule::MemoryUser(MemoryAccess::ReadWrite) => memory_module(
                MemoryLevel::User,
                Arc::clone(&memories),
                scopes(),
                Arc::clone(env.sink),
                Arc::clone(env.clock),
            ),
            NativeModule::MemoryUser(_) => {
                return Err(LymailleError::Config("unknown memory access".to_owned()));
            }
            _ => continue,
        };
        modules.push((name, module));
    }
    Ok(modules)
}

/// Enregistre chaque module rendu sous son nom, dans l'ordre reçu.
// Consommateur : M4 et M6 ; provisoire jusqu'à leur arrivée.
#[allow(dead_code)]
// Erreur de 128 octets imposée en amont : `with_registration` exige `ScratchpadResult<()>` (natives.sdd, Must `register_modules`).
#[allow(clippy::result_large_err)]
pub(crate) fn register_modules(
    builder: EngineBuilder,
    modules: Vec<(&'static str, rhai::Module)>,
) -> EngineBuilder {
    modules.into_iter().fold(builder, |builder, (name, module)| {
        builder.with_registration(move |engine| {
            let _registered = engine.register_static_module(name, Arc::new(module));
            Ok(())
        })
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use ::lymaille::{
        AgentKind, CancelHandle, Clock, EventSink, ManualClock, NullSink, Presentation, Redactor, RunEnv,
        RunOutcome, RunStatus, Scratchpad, ScratchpadEngine, ScratchpadLimits, SessionId, Timestamp,
    };

    use super::{MEMORY_MODULE_NAMES, MemoryEnv, memory_modules, register_modules};
    use crate::lymaille::store::LymailleStores;
    use crate::lymaille::store::test_support::test_db;
    use sea_orm::sea_query::{Alias, Expr, ExprTrait, Query};
    use sea_orm::{ConnectionTrait, DatabaseConnection, QueryResult};

    /// Référence de portée d'une Memory utilisateur, lue en base (`miryad_lymaille_memories`) : la
    /// ligne est la clé `(subject, level, reference, memory_id)` que le store écrit.
    async fn user_reference_of(db: &DatabaseConnection, subject: &str, memory_id: &str) -> String {
        let select = Query::select()
            .column(Alias::new("reference"))
            .from(Alias::new("miryad_lymaille_memories"))
            .and_where(Expr::col(Alias::new("subject")).eq(subject))
            .and_where(Expr::col(Alias::new("level")).eq("user"))
            .and_where(Expr::col(Alias::new("memory_id")).eq(memory_id))
            .to_owned();
        let row: Option<QueryResult> = db
            .query_one(&select)
            .await
            .expect("la lecture de la Memory utilisateur réussit");
        row.expect("la Memory utilisateur est en base")
            .try_get::<String>("", "reference")
            .expect("la colonne reference se lit")
    }

    /// Les trois natures d'agent qui reçoivent un montage de Memory.
    const NATURES: [AgentKind; 3] = [AgentKind::Work, AgentKind::Config, AgentKind::Sub];

    /// Exécute `script` dans la session `session` de `stores`, avec les modules rendus pour `kind`.
    /// Chaque appel construit son moteur et sa pile : aucune variable ne survit d'un appel à l'autre.
    async fn execute(
        kind: AgentKind,
        stores: &LymailleStores,
        session: &SessionId,
        script: &str,
    ) -> RunOutcome {
        let sink: Arc<dyn EventSink> = Arc::new(NullSink::new());
        let clock: Arc<dyn Clock> = Arc::new(ManualClock::new(Timestamp::from_millis(1_000)));
        let env = MemoryEnv {
            stores,
            session,
            sink: &sink,
            clock: &clock,
        };
        let modules = memory_modules(kind, &env).expect("les modules de Memory se rendent");
        let engine = register_modules(
            ScratchpadEngine::builder(ScratchpadLimits::new(), Presentation::new()),
            modules,
        )
        .build()
        .expect("le moteur de test se construit");
        let pad = Scratchpad::new(Arc::new(engine));
        let redactor = Redactor::new();
        let run_env = RunEnv::new("agent-de-test", &redactor, clock.as_ref());
        pad.run(script, &CancelHandle::new(), &run_env).await
    }

    fn succeeded(outcome: &RunOutcome) -> bool {
        matches!(outcome.status(), RunStatus::Ok)
    }

    fn failed(outcome: &RunOutcome) -> bool {
        matches!(outcome.status(), RunStatus::Failed(_))
    }

    /// Scenario: les droits suivent la nature de l'agent
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn les_droits_suivent_la_nature_de_l_agent() {
        let db = test_db().await;
        let stores = LymailleStores::new(db.clone(), "alice");
        let session = SessionId::new("s1").expect("identifiant de session non vide");

        // Chaque nature rend `memory_session` et `memory_user`, et eux seuls.
        for kind in NATURES {
            let sink: Arc<dyn EventSink> = Arc::new(NullSink::new());
            let clock: Arc<dyn Clock> = Arc::new(ManualClock::new(Timestamp::from_millis(1_000)));
            let env = MemoryEnv {
                stores: &stores,
                session: &session,
                sink: &sink,
                clock: &clock,
            };
            let names: Vec<&str> = memory_modules(kind, &env)
                .expect("les modules de Memory se rendent")
                .iter()
                .map(|(name, _)| *name)
                .collect();
            assert_eq!(
                names,
                MEMORY_MODULE_NAMES.to_vec(),
                "modules de Memory pour {kind:?}"
            );
        }

        // Le niveau utilisateur est écrit par la configuration ; les autres natures le lisent.
        let written = execute(
            AgentKind::Config,
            &stores,
            &session,
            r#"memory_user::create("profil", "titre", "corps-utilisateur"); "ok""#,
        )
        .await;
        assert!(
            succeeded(&written),
            "la configuration écrit la Memory utilisateur: {}",
            written.text()
        );
        // La référence du niveau utilisateur est le `subject` des stores, pas une constante.
        assert_eq!(
            user_reference_of(&db, "alice", "profil").await,
            "alice",
            "la portée utilisateur est le subject d'alice"
        );

        for kind in NATURES {
            let nature = format!("{kind:?}").to_lowercase();

            // La mémoire de session s'écrit et se relit dans toutes les natures.
            let session_script = format!(
                r#"memory_session::create("session-{nature}", "titre", "corps-session-{nature}"); memory_session::read("session-{nature}").body"#
            );
            let session_outcome = execute(kind, &stores, &session, &session_script).await;
            assert!(
                succeeded(&session_outcome),
                "{kind:?} écrit la Memory de session: {}",
                session_outcome.text()
            );
            assert!(
                session_outcome
                    .text()
                    .contains(&format!("corps-session-{nature}")),
                "{kind:?} relit sa Memory de session: {}",
                session_outcome.text()
            );

            // Le niveau utilisateur répond en lecture dans toutes les natures.
            let read_outcome = execute(
                kind,
                &stores,
                &session,
                r#"let n = memory_user::list().len(); memory_user::read("profil").body"#,
            )
            .await;
            assert!(
                succeeded(&read_outcome),
                "{kind:?} lit le niveau utilisateur: {}",
                read_outcome.text()
            );
            assert!(
                read_outcome.text().contains("corps-utilisateur"),
                "{kind:?} relit la Memory utilisateur: {}",
                read_outcome.text()
            );

            // L'écriture utilisateur : réussie en configuration, refusée (fonction absente) ailleurs.
            let write_script = format!(r#"memory_user::create("ecriture-{nature}", "titre", "corps"); "ok""#);
            let write_outcome = execute(kind, &stores, &session, &write_script).await;
            if kind == AgentKind::Config {
                assert!(
                    succeeded(&write_outcome),
                    "la configuration écrit au niveau utilisateur: {}",
                    write_outcome.text()
                );
            } else {
                // Le refus est la fonction absente du module, pas une erreur quelconque.
                assert!(
                    failed(&write_outcome),
                    "{kind:?} n'écrit pas au niveau utilisateur: {}",
                    write_outcome.text()
                );
                assert!(
                    write_outcome.text().to_lowercase().contains("function not found"),
                    "{kind:?} échoue parce que la fonction d'écriture est absente: {}",
                    write_outcome.text()
                );
            }
        }
    }

    /// Scenario: les portées cloisonnent
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn les_portees_cloisonnent() {
        let db = test_db().await;
        let alice = LymailleStores::new(db.clone(), "alice");
        let bob = LymailleStores::new(db, "bob");
        let s1 = SessionId::new("s1").expect("identifiant de session non vide");
        let s2 = SessionId::new("s2").expect("identifiant de session non vide");

        // Une Memory utilisateur d'alice, écrite en configuration.
        let user = execute(
            AgentKind::Config,
            &alice,
            &s1,
            r#"memory_user::create("profil", "titre", "corps"); "ok""#,
        )
        .await;
        assert!(
            succeeded(&user),
            "la configuration écrit la Memory utilisateur d'alice: {}",
            user.text()
        );

        // Une Memory de session d'alice, dans la session s1.
        let note = execute(
            AgentKind::Work,
            &alice,
            &s1,
            r#"memory_session::create("note", "titre", "corps"); "ok""#,
        )
        .await;
        assert!(
            succeeded(&note),
            "alice écrit une Memory de session en s1: {}",
            note.text()
        );

        let listing =
            r#"memory_user::list().len().to_string() + "/" + memory_session::list().len().to_string()"#;

        // Alice, dans une autre session s2, voit la Memory utilisateur et aucune Memory de session.
        let alice_s2 = execute(AgentKind::Work, &alice, &s2, listing).await;
        assert!(
            succeeded(&alice_s2),
            "alice liste ses niveaux en s2: {}",
            alice_s2.text()
        );
        assert!(
            alice_s2.text() == "1/0",
            "alice voit 1 Memory utilisateur et 0 de session en s2: {}",
            alice_s2.text()
        );

        // Bob, aussi en session s1, ne voit rien.
        let bob_s1 = execute(AgentKind::Work, &bob, &s1, listing).await;
        assert!(
            succeeded(&bob_s1),
            "bob liste ses niveaux en s1: {}",
            bob_s1.text()
        );
        assert!(
            bob_s1.text() == "0/0",
            "bob ne voit rien, même en s1 d'alice: {}",
            bob_s1.text()
        );
    }
}
