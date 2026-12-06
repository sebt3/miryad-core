//! Pompe des notifications MCP vers le concentrateur d'événements (`./pump.sdd`) : lecture
//! synchrone et non bloquante, jamais d'attente.

use std::fmt;
use std::sync::Arc;

use ::lymaille::{DelegationResult, EventHub, McpNotification, Redactor, Timestamp};

/// Source de notifications MCP d'un connecteur monté : rend une notification prête, `None` quand
/// rien n'est prêt (jamais d'attente).
#[allow(dead_code)] // ./pump.sdd : consommateur ./delegation.sdd (pilote) ; l'allow disparaît avec lui.
pub(crate) trait NotificationSource: Send + Sync {
    /// Rend une notification prête, `None` quand rien n'est prêt (jamais d'attente).
    fn try_next(&self) -> Option<McpNotification>;
}

/// Bornes de notifications lues par source et par appel : la file amont est elle-même bornée à
/// 256 (`./pump.sdd`, `OI-4`).
#[allow(dead_code)] // ./pump.sdd : consommateur ./delegation.sdd (pilote) ; l'allow disparaît avec lui.
pub(crate) const MAX_PER_DRAIN: usize = 256;

/// La pompe des notifications MCP d'une session : elle parcourt les sources dans l'ordre fourni,
/// masque les paramètres au `Redactor` de la session et livre chaque notification au concentrateur
/// sous la source intégrée `mcp`. Aucun état entre deux appels, aucune tâche, aucune attente.
#[allow(dead_code)] // ./pump.sdd : consommateur ./delegation.sdd (pilote) ; l'allow disparaît avec lui.
#[derive(Clone)]
pub(crate) struct McpPump {
    sources: Vec<Arc<dyn NotificationSource>>,
    redactor: Arc<Redactor>,
}

#[allow(dead_code)] // ./pump.sdd : consommateur ./delegation.sdd (pilote) ; l'allow disparaît avec lui.
impl McpPump {
    /// Construit une pompe sur les sources `sources` (dans l'ordre de livraison) et le
    /// `redactor` de la session.
    #[must_use]
    pub(crate) fn new(sources: Vec<Arc<dyn NotificationSource>>, redactor: Arc<Redactor>) -> Self {
        Self { sources, redactor }
    }

    /// Livre aux watchers de la session les notifications que les sources portent : le nombre de
    /// notifications livrées au concentrateur `hub`, à l'instant de l'avance `now`.
    pub(crate) fn drain(&self, hub: &EventHub, now: Timestamp) -> usize {
        self.deliver(|method, data| hub.notify("mcp", method, data, now))
    }

    /// Lit chaque source jusqu'à `None` ou [`MAX_PER_DRAIN`] notifications et livre chacune au
    /// concentrateur via `notify` ; un échec de livraison ne s'arrête pas : la notification est
    /// perdue, la lecture continue.
    fn deliver<F>(&self, mut notify: F) -> usize
    where
        F: FnMut(&str, serde_json::Value) -> DelegationResult<()>,
    {
        let mut delivered = 0usize;
        for source in &self.sources {
            for _ in 0..MAX_PER_DRAIN {
                let Some(notification) = source.try_next() else {
                    break;
                };
                let data = serde_json::json!({
                    "server": notification.server(),
                    "params": self.redactor.redact_json(notification.params()),
                });
                match notify(notification.method(), data) {
                    Ok(()) => delivered = delivered.saturating_add(1),
                    Err(_) => {
                        tracing::warn!(
                            "lymaille driver: MCP notification delivery refused, notification dropped"
                        );
                    }
                }
            }
        }
        delivered
    }
}

impl fmt::Debug for McpPump {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("McpPump")
            .field("source_count", &self.sources.len())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
    use std::sync::{Arc, Mutex};

    use serde_json::json;

    use ::lymaille::{DelegationError, EventHub, McpNotification, Redactor, Timestamp, WatchEvent};

    use super::{McpPump, NotificationSource};

    /// Source factice à file préprogrammée : rend les notifications une par une, puis `None`.
    struct FakeSource {
        queue: Mutex<VecDeque<McpNotification>>,
    }

    impl FakeSource {
        fn new(notifications: Vec<McpNotification>) -> Self {
            Self {
                queue: Mutex::new(VecDeque::from(notifications)),
            }
        }

        fn remaining(&self) -> usize {
            self.queue.lock().expect("test mutex is not poisoned").len()
        }
    }

    impl NotificationSource for FakeSource {
        fn try_next(&self) -> Option<McpNotification> {
            self.queue.lock().expect("test mutex is not poisoned").pop_front()
        }
    }

    fn redactor_with(secret: &str) -> Arc<Redactor> {
        let mut redactor = Redactor::new();
        redactor
            .add_secret(secret)
            .expect("the test secret is long enough and absent from the mask");
        Arc::new(redactor)
    }

    /// Trace capturée : niveau et texte (message puis champs `nom=valeur`).
    #[derive(Clone, Default)]
    struct CapturedTraces(Arc<Mutex<Vec<(tracing::Level, String)>>>);

    impl CapturedTraces {
        fn warns(&self) -> Vec<String> {
            self.0
                .lock()
                .expect("test mutex is not poisoned")
                .iter()
                .filter(|(level, _)| *level == tracing::Level::WARN)
                .map(|(_, text)| text.clone())
                .collect()
        }
    }

    struct CaptureLayer(Arc<Mutex<Vec<(tracing::Level, String)>>>);

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for CaptureLayer {
        fn on_event(&self, event: &tracing::Event<'_>, _ctx: tracing_subscriber::layer::Context<'_, S>) {
            if !event.metadata().target().starts_with("miryad_core") {
                return;
            }
            let mut visitor = MessageVisitor::default();
            event.record(&mut visitor);
            self.0
                .lock()
                .expect("test mutex is not poisoned")
                .push((*event.metadata().level(), visitor.finish()));
        }
    }

    /// Rend le message puis chaque champ sous la forme `nom=valeur`.
    #[derive(Default)]
    struct MessageVisitor {
        rendered: String,
    }

    impl MessageVisitor {
        fn finish(&self) -> String {
            self.rendered.clone()
        }

        fn push(&mut self, field: &str, value: &str) {
            use std::fmt::Write as _;
            if !self.rendered.is_empty() {
                self.rendered.push(' ');
            }
            let _ = write!(self.rendered, "{field}={value}");
        }
    }

    impl tracing::field::Visit for MessageVisitor {
        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            if field.name() == "message" {
                self.rendered = value.to_owned();
            } else {
                self.push(field.name(), value);
            }
        }

        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            if field.name() == "message" {
                self.rendered = format!("{value:?}");
            } else {
                self.push(field.name(), &format!("{value:?}"));
            }
        }
    }

    fn capture_traces() -> (tracing::subscriber::DefaultGuard, CapturedTraces) {
        use tracing_subscriber::layer::SubscriberExt as _;
        let captured = CapturedTraces::default();
        let subscriber =
            tracing_subscriber::registry::Registry::default().with(CaptureLayer(Arc::clone(&captured.0)));
        (tracing::subscriber::set_default(subscriber), captured)
    }

    // Scenario: une notification prête atteint le concentrateur, masquée
    #[test]
    fn a_ready_notification_reaches_the_hub_masked() {
        let hub = EventHub::new();
        let source = Arc::new(FakeSource::new(vec![McpNotification::new(
            "srv-files",
            "notifications/resources/updated",
            json!({"token": "s3cr3t-token"}),
        )]));
        let pump = McpPump::new(vec![source], redactor_with("s3cr3t-token"));
        let now = Timestamp::from_millis(42);

        let delivered = pump.drain(&hub, now);
        assert_eq!(delivered, 1, "the ready notification is delivered");

        let events = hub.poll().expect("the hub polls");
        assert_eq!(events.len(), 1, "exactly one event reaches the concentrator");
        let event = &events[0];
        assert_eq!(
            event.source(),
            "mcp",
            "the event comes from the built-in mcp source"
        );
        assert_eq!(
            event.name(),
            "notifications/resources/updated",
            "the event is named after the method"
        );
        assert_eq!(event.at(), now, "the event carries the instant of the advance");
        assert_eq!(
            event.data()["server"],
            json!("srv-files"),
            "the data carries the server"
        );
        let data_text = event.data().to_string();
        assert!(
            !data_text.contains("s3cr3t-token"),
            "the parameters are masked before the concentrator: {data_text}"
        );
        assert!(
            data_text.contains("*redacted secret*"),
            "the masked parameters carry the mask: {data_text}"
        );
    }

    // Scenario: aucune attente, aucune notification
    #[test]
    fn an_empty_source_waits_for_nothing() {
        let hub = EventHub::new();
        let pump = McpPump::new(
            vec![Arc::new(FakeSource::new(Vec::new()))],
            redactor_with("s3cr3t-token"),
        );

        let delivered = pump.drain(&hub, Timestamp::from_millis(1));
        assert_eq!(delivered, 0, "an empty source delivers nothing");
        assert!(
            hub.poll().expect("the hub polls").is_empty(),
            "the concentrator is untouched"
        );
    }

    // Scenario: une source bavarde est bornée
    #[test]
    fn a_chatty_source_is_bounded() {
        let hub = EventHub::new();
        let chatty: Vec<McpNotification> = (0..300)
            .map(|index| {
                McpNotification::new(
                    "srv-chatty",
                    "notifications/resources/list_changed",
                    json!({"index": index}),
                )
            })
            .collect();
        let first = Arc::new(FakeSource::new(chatty));
        let second = Arc::new(FakeSource::new(vec![McpNotification::new(
            "srv-quiet",
            "logs",
            json!({}),
        )]));
        let sources: Vec<Arc<dyn NotificationSource>> = vec![first.clone(), second.clone()];
        let pump = McpPump::new(sources, redactor_with("s3cr3t-token"));

        let delivered = pump.drain(&hub, Timestamp::from_millis(2));
        assert_eq!(delivered, 257, "256 from the chatty source, 1 from the second");
        assert_eq!(
            first.remaining(),
            44,
            "the chatty source keeps 44 notifications for the next call"
        );
        assert_eq!(second.remaining(), 0, "the second source is emptied");
        assert_eq!(
            hub.poll().expect("the hub polls").len(),
            257,
            "the concentrator received every delivered notification"
        );
    }

    // Scenario: l'ordre des sources est celui fourni
    #[test]
    fn the_source_order_is_the_provided_one() {
        let hub = EventHub::new();
        let first = Arc::new(FakeSource::new(vec![McpNotification::new(
            "srv-a",
            "a",
            json!({}),
        )]));
        let second = Arc::new(FakeSource::new(vec![McpNotification::new(
            "srv-b",
            "b",
            json!({}),
        )]));
        let pump = McpPump::new(vec![first, second], redactor_with("s3cr3t-token"));

        let delivered = pump.drain(&hub, Timestamp::from_millis(3));
        assert_eq!(delivered, 2, "both notifications are delivered");
        let events = hub.poll().expect("the hub polls");
        let names: Vec<&str> = events.iter().map(WatchEvent::name).collect();
        assert_eq!(names, vec!["a", "b"], "the concentrator receives a before b");
    }

    // Scenario: un échec de livraison ne perd que cette notification
    #[test]
    fn a_delivery_failure_loses_only_that_notification() {
        // `EventHub::notify` ne refuse jamais la source intégrée `mcp` sur un concentrateur
        // concret : seul un verrou empoisonné échouerait, injoignable depuis l'extérieur de
        // `lymaille`. L'échec est donc provoqué au niveau de la livraison elle-même — la
        // signature de `drain` reste celle de la spec (écart d'énoncé du Scenario, « un
        // concentrateur qui refuse », consigné par la validation du run A).
        let (_guard, captured) = capture_traces();
        let source = Arc::new(FakeSource::new(vec![
            McpNotification::new("srv-confidentiel", "methode-a", json!({"jeton": "s3cr3t-token"})),
            McpNotification::new("srv-confidentiel", "methode-b", json!({"jeton": "s3cr3t-token"})),
            McpNotification::new("srv-confidentiel", "methode-c", json!({"jeton": "s3cr3t-token"})),
        ]));
        let pump = McpPump::new(vec![source], redactor_with("s3cr3t-token"));
        let refusals = AtomicUsize::new(0);
        let delivered = pump.deliver(|_method, _data| {
            let refusal = refusals.fetch_add(1, AtomicOrdering::SeqCst);
            if refusal == 0 {
                Err(DelegationError::Poisoned)
            } else {
                Ok(())
            }
        });
        assert_eq!(
            delivered, 2,
            "the refused notification is lost, the two others are delivered"
        );
        let warns = captured.warns();
        assert_eq!(warns.len(), 1, "one warn trace, at fixed message");
        let warn = warns.first().map_or("", String::as_str);
        assert!(
            !warn.contains("srv-confidentiel")
                && !warn.contains("methode")
                && !warn.contains("s3cr3t-token")
                && !warn.contains("jeton"),
            "the trace carries no server, method, or parameters: {warn}"
        );
    }

    // Scenario: le Debug ne montre aucun contenu
    #[test]
    fn the_debug_shows_no_content() {
        let first = Arc::new(FakeSource::new(vec![McpNotification::new(
            "srv-alpha",
            "a",
            json!({}),
        )]));
        let second = Arc::new(FakeSource::new(vec![McpNotification::new(
            "srv-beta",
            "b",
            json!({}),
        )]));
        let pump = McpPump::new(vec![first, second], redactor_with("s3cr3t-token"));

        let debug = format!("{pump:?}");
        assert!(
            debug.contains("source_count: 2"),
            "the Debug shows the number of sources: {debug}"
        );
        assert!(
            !debug.contains("srv-alpha") && !debug.contains("srv-beta"),
            "the Debug shows no server name: {debug}"
        );
    }
}
