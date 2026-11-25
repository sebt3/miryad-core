//! Couture d'exécution des widgets scriptés (`./executor.sdd`) : trait `ScriptExecutor` et
//! `CrateExecutor`, enveloppe de `ScriptRunner::run_cancellable` (`/src/lymaille/script_runner.sdd`).
//! Rien des droits, plafonds ou montage n'est réimplémenté ici : seule la traduction des erreurs
//! typées de `lymaille` en `DashboardsError` à messages fixes vit dans ce fichier.

use std::sync::Arc;

use async_trait::async_trait;
use serde_json::Value as JsonValue;
use vynil_core::cancel::CancelToken;

use crate::dashboards::error::DashboardsError;
use crate::lymaille::error::LymailleError;
use crate::lymaille::script_runner::{ScriptLimits, ScriptRunner};

/// Service d'exécution d'un script de widget par l'appelant (`./service.sdd`) : les tests
/// injectent un exécuteur factice, la production [`CrateExecutor`].
#[async_trait]
pub trait ScriptExecutor: Send + Sync {
    /// Exécute `source` sous `subject` dans le contexte `context`, annulable par `cancel`.
    ///
    /// # Errors
    ///
    /// `DashboardsError` : `017`..`020`, `022`, `023`, `024` (table de [`translate`]).
    async fn execute(
        &self,
        context: &str,
        subject: &str,
        source: &str,
        cancel: &CancelToken,
    ) -> Result<JsonValue, DashboardsError>;
}

/// Exécuteur de production : [`ScriptRunner`] de `lymaille` et les plafonds donnés par l'hôte,
/// transmis tels quels à `run_cancellable`. Le jeton d'un serveur MCP en mode `forward` n'est
/// jamais transmis (`None`), et aucun `ScriptRunner` n'est construit ici.
pub struct CrateExecutor {
    runner: Arc<ScriptRunner>,
    limits: ScriptLimits,
}

impl CrateExecutor {
    /// L'exécuteur branché sur un `ScriptRunner` partagé et les plafonds de l'hôte.
    #[must_use]
    pub fn new(runner: Arc<ScriptRunner>, limits: ScriptLimits) -> Self {
        Self { runner, limits }
    }
}

#[async_trait]
impl ScriptExecutor for CrateExecutor {
    async fn execute(
        &self,
        context: &str,
        subject: &str,
        source: &str,
        cancel: &CancelToken,
    ) -> Result<JsonValue, DashboardsError> {
        self.runner
            .run_cancellable(context, subject, source, &self.limits, None, cancel)
            .await
            .map_err(translate)
    }
}

/// Table de traduction `LymailleError` → `DashboardsError` (`./executor.sdd`, `Exposes`) :
/// erreurs typées de script mappées une à une, droits et sujet inconnu en `Forbidden` (`022`),
/// annulation en `Cancelled` (`023`), toute autre variante en `Internal` (`024`) à message fixe,
/// la cause étant journalisée et jamais rendue.
pub(crate) fn translate(error: LymailleError) -> DashboardsError {
    match error {
        LymailleError::ScriptTimeout => DashboardsError::ScriptTimeout,
        LymailleError::ScriptOperationLimit => DashboardsError::ScriptOperationLimit,
        LymailleError::ScriptResultTooLarge => DashboardsError::ScriptResultTooLarge,
        LymailleError::ScriptFailed(message) => DashboardsError::ScriptFailed { message },
        LymailleError::ScriptCancelled => DashboardsError::Cancelled,
        LymailleError::Forbidden(_) | LymailleError::UnknownSubject => DashboardsError::Forbidden,
        cause => {
            // `./executor.sdd` `Must` : la cause d'une panne interne est journalisée, jamais rendue.
            tracing::error!(
                cause = %cause,
                "dashboards::scripted::executor: panne interne lymaille traduite en Internal"
            );
            DashboardsError::Internal
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use sea_orm::ConnectionTrait;
    use sea_orm::DatabaseConnection;
    use sea_orm::sea_query::{Alias, Expr, Query};
    use serde_json::{Value as JsonValue, json};
    use vynil_core::Semver;
    use vynil_core::cancel::CancelToken;
    use zeroize::Zeroizing;

    use ::lymaille::{ContextLevel, ContextType, SystemClock, ToolsetContext};

    use super::{CrateExecutor, ScriptExecutor, translate};
    use crate::dashboards::error::DashboardsError;
    use crate::lymaille::error::LymailleError;
    use crate::lymaille::host_module::HostModules;
    use crate::lymaille::mcp_mount::RmcpConnectorFactory;
    use crate::lymaille::resource_module::ResourceRegistry;
    use crate::lymaille::script_runner::{ScriptDeps, ScriptLimits, ScriptRunner};
    use crate::lymaille::secret::SecretResolver;
    use crate::lymaille::store::test_support::test_db;
    use crate::users::resolve_user;

    // ── Capture des traces (fixture de `src/auth/oidc.rs`, même contrat) ────

    #[derive(Clone, Default)]
    struct CapturedTraces(Arc<Mutex<Vec<String>>>);

    impl CapturedTraces {
        fn lines(&self) -> Vec<String> {
            self.0.lock().expect("verrou de test non poisonné").clone()
        }
    }

    struct CaptureLayer(Arc<Mutex<Vec<String>>>);

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for CaptureLayer {
        fn on_event(&self, event: &tracing::Event<'_>, _ctx: tracing_subscriber::layer::Context<'_, S>) {
            if !event.metadata().target().starts_with("miryad_core") {
                return;
            }
            let mut visitor = MessageVisitor::default();
            event.record(&mut visitor);
            self.0
                .lock()
                .expect("verrou de test non poisonné")
                .push(visitor.finish());
        }
    }

    #[derive(Default)]
    struct MessageVisitor {
        rendered: String,
    }

    impl MessageVisitor {
        fn finish(&self) -> String {
            self.rendered.clone()
        }
    }

    impl tracing::field::Visit for MessageVisitor {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            use std::fmt::Write as _;

            if !self.rendered.is_empty() {
                self.rendered.push(' ');
            }
            let _ = write!(&mut self.rendered, "{}={value:?}", field.name());
        }
    }

    fn capture_traces() -> (tracing::subscriber::DefaultGuard, CapturedTraces) {
        use tracing_subscriber::layer::SubscriberExt as _;
        let captured = CapturedTraces::default();
        let subscriber =
            tracing_subscriber::registry::Registry::default().with(CaptureLayer(Arc::clone(&captured.0)));
        let guard = tracing::subscriber::set_default(subscriber);
        (guard, captured)
    }

    // ── Fixtures de base réelle (modèle de `src/lymaille/script_runner.rs`) ─

    /// Résolveur de secrets factice : jamais appelé par les scripts de ces Scenario.
    struct FixedSecret;

    impl SecretResolver for FixedSecret {
        fn resolve(&self, reference: &str) -> Result<Zeroizing<String>, LymailleError> {
            Ok(Zeroizing::new(format!("secret-{reference}")))
        }
    }

    /// Dépendances d'un `ScriptRunner` réel sans outil monté : registres vides, pas d'hôte.
    fn deps(db: DatabaseConnection) -> ScriptDeps {
        ScriptDeps {
            db,
            readers: Arc::new(ResourceRegistry::new()),
            host_modules: Arc::new(HostModules::new()),
            secrets: Arc::new(FixedSecret),
            clock: Arc::new(SystemClock::new()),
            host: None,
            mcp: Arc::new(RmcpConnectorFactory),
        }
    }

    /// Valeur de `script_grants` contractuelle : objet à exactement `toolsets` et `modules`.
    fn grants(toolsets: &[&str], modules: &[&str]) -> JsonValue {
        json!({"toolsets": toolsets, "modules": modules})
    }

    /// Ligne de type de contexte au catalogue, version active posée.
    async fn inserer_type(db: &DatabaseConnection, name: &str, script_grants: JsonValue, active: bool) {
        let context_type = ContextType::new(
            name.to_owned(),
            Semver::parse("1.0.0").expect("la version de fixture se parse"),
            json!({}),
        )
        .expect("le type de fixture se construit");
        let active_value = if active {
            serde_json::to_value(context_type).expect("l'actif se serialise")
        } else {
            JsonValue::Null
        };
        let active_expr = if active {
            Expr::val(active_value)
        } else {
            Expr::null()
        };
        let mut insert = Query::insert();
        insert
            .into_table(Alias::new("miryad_lymaille_catalog_context_types"))
            .columns([
                Alias::new("name"),
                Alias::new("version"),
                Alias::new("allowed_agents"),
                Alias::new("script_grants"),
                Alias::new("active"),
                Alias::new("draft"),
                Alias::new("created_at"),
            ])
            .values(vec![
                Expr::val(name),
                Expr::val("1.0.0"),
                Expr::val(json!([])),
                Expr::val(script_grants),
                active_expr,
                Expr::null(),
                Expr::val(chrono::Utc::now()),
            ])
            .expect("les colonnes et valeurs de fixture correspondent");
        db.execute(&insert).await.expect("ligne de type insérée");
    }

    /// Ligne de contexte du catalogue (`miryad_lymaille_catalog_contexts`), référence de type
    /// optionnelle.
    async fn inserer_contexte(db: &DatabaseConnection, name: &str, type_ref: Option<&str>) {
        let context = ToolsetContext::new(name.to_owned(), ContextLevel::Shared)
            .expect("le contexte de fixture se construit");
        let value = serde_json::to_value(context).expect("le contexte se serialise");
        let type_expr = match type_ref {
            Some(reference) => Expr::val(reference.to_owned()),
            None => Expr::null(),
        };
        let mut insert = Query::insert();
        insert
            .into_table(Alias::new("miryad_lymaille_catalog_contexts"))
            .columns([
                Alias::new("name"),
                Alias::new("context"),
                Alias::new("context_type"),
                Alias::new("created_at"),
            ])
            .values(vec![
                Expr::val(name),
                Expr::val(value),
                type_expr,
                Expr::val(chrono::Utc::now()),
            ])
            .expect("les colonnes et valeurs de fixture correspondent");
        db.execute(&insert).await.expect("ligne de contexte insérée");
    }

    /// Base réelle avec un type de contexte aux droits vides et son contexte `G_dash` ;
    /// `ana` y a un compte local, `ben` n'en a aucun. La fixture de type accordant un toolset
    /// et un serveur MCP reste absente de la crate (`./executor.sdd`, `[?]`) : le scenario
    /// d'identité est réalisé en identité seulement, comme dans `vanyline`.
    async fn base_avec_contexte() -> DatabaseConnection {
        let db = test_db().await;
        resolve_user(&db, "ana", None)
            .await
            .expect("le compte local d'ana est créé");
        inserer_type(&db, "G_t_dash", grants(&[], &[]), true).await;
        inserer_contexte(&db, "G_dash", Some("G_t_dash")).await;
        db
    }

    // ── Scénarios ───────────────────────────────────────────────────────────

    /// Scenario « les erreurs typées de lymaille deviennent des erreurs MRD-DASHBOARDS » :
    /// chaque variante mappe sur le code de la table de `./executor.sdd`.
    #[test]
    fn scenario_les_erreurs_typees_de_lymaille_deviennent_des_erreurs_mrd_dashboards() {
        let cases: Vec<(LymailleError, &str)> = vec![
            (LymailleError::ScriptTimeout, "MRD-DASHBOARDS-018"),
            (LymailleError::ScriptOperationLimit, "MRD-DASHBOARDS-019"),
            (LymailleError::ScriptResultTooLarge, "MRD-DASHBOARDS-020"),
            (LymailleError::ScriptFailed("x".to_string()), "MRD-DASHBOARDS-017"),
            (LymailleError::ScriptCancelled, "MRD-DASHBOARDS-023"),
            (
                LymailleError::Forbidden("script grants unavailable".to_string()),
                "MRD-DASHBOARDS-022",
            ),
            (LymailleError::UnknownSubject, "MRD-DASHBOARDS-022"),
        ];
        for (error, code) in cases {
            let rendered = translate(error);
            assert_eq!(rendered.code(), code, "traduction inattendue : {rendered:?}");
        }
        assert_eq!(
            translate(LymailleError::ScriptFailed("x".to_string())),
            DashboardsError::ScriptFailed {
                message: "x".to_string()
            },
            "le message du script passe tel quel (déjà sans source ni ligne)"
        );
    }

    /// Scenario « une panne interne ne fuit pas sa cause » : une `Store` portant une URL de
    /// base rend `Internal` (`024`) au message fixe sans cette URL, et la cause est journalisée.
    #[test]
    fn scenario_une_panne_interne_ne_fuit_pas_sa_cause() {
        let (_guard, captured) = capture_traces();
        let url = "https://usager:motdepasse@db.internal:5432/app";
        let rendered = translate(LymailleError::Store(format!("connection to {url} failed")));
        assert_eq!(rendered, DashboardsError::Internal);
        assert_eq!(rendered.code(), "MRD-DASHBOARDS-024");
        let message = rendered.message();
        assert!(
            !message.contains(url) && !message.contains("db.internal") && !message.contains("http"),
            "le message fixe ne porte jamais l'URL de la cause : {message}"
        );
        let traces = captured.lines();
        assert!(
            traces.iter().any(|line| line.contains(url)),
            "la cause est journalisée par tracing::error, jamais rendue : {traces:?}"
        );
    }

    /// Scenario « un script s'exécute sous le sujet donné, dans le contexte donné » :
    /// `ScriptRunner` réel sur base réelle — `ana` obtient son résultat, `ben` sans compte est
    /// refusé en `022`. Réalisé en identité seulement (fixture de toolset absente, `[?]`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scenario_un_script_sexecute_sous_le_sujet_donne_dans_le_contexte_donne() {
        let db = base_avec_contexte().await;
        let executor = CrateExecutor::new(
            Arc::new(ScriptRunner::new(deps(db.clone()))),
            ScriptLimits::default(),
        );
        let token = CancelToken::new();
        let rendu = executor
            .execute("G_dash", "ana", "42", &token)
            .await
            .expect("ana obtient le résultat de son script");
        assert_eq!(rendu, json!(42));
        let refus = executor
            .execute("G_dash", "ben", "42", &token)
            .await
            .expect_err("ben n'a aucun compte local");
        assert_eq!(
            refus.code(),
            "MRD-DASHBOARDS-022",
            "le sujet sans compte est refusé en Forbidden : {refus:?}"
        );
    }

    /// Scenario « l'annulation arrête le script » : `loop {}` coupé par le jeton, `Cancelled`
    /// (`023`) rendu sans attendre le plafond de durée.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scenario_lannulation_arrete_le_script_sans_attendre_le_plafond() {
        let db = base_avec_contexte().await;
        // `./executor.sdd` `Must` : aucun plafond n'est écrit dans ce fichier — seul le plafond
        // d'opérations est relevé à son maximum de type pour que l'annulation borne le test
        // avant tout dépassement ; la durée reste le défaut de l'hôte.
        let limites = ScriptLimits {
            max_operations: u64::MAX,
            ..Default::default()
        };
        let executor = CrateExecutor::new(Arc::new(ScriptRunner::new(deps(db.clone()))), limites.clone());
        let token = CancelToken::new();
        let canceller = {
            let annule = token.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(50)).await;
                annule.cancel();
            })
        };
        let started = tokio::time::Instant::now();
        let refus = executor
            .execute("G_dash", "ana", "loop {}", &token)
            .await
            .expect_err("une boucle sans fin ne rend jamais de résultat");
        let duree = started.elapsed();
        let _joined = canceller.await;
        assert_eq!(
            refus.code(),
            "MRD-DASHBOARDS-023",
            "l'annulation rend Cancelled : {refus:?}"
        );
        assert!(
            duree < limites.max_duration,
            "annulé sans attendre le plafond de durée : {duree:?} >= {:?}",
            limites.max_duration
        );
    }
}
