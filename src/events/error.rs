//! Erreurs `MRD-EVENTS-NNN` du journal d'événements (`./error.sdd`).
//!
//! Énumération unique du module `events` : un code par cas, un message **fixe et borné**
//! (jamais la charge utile d'un événement ni la portée). Un `sea_orm::DbErr` ne reçoit jamais
//! de code ici : il traverse nu par [`EventsFailure::Db`].

use std::fmt;

/// Budget de `EventsError::message` : 200 octets, coupe reculée sur une frontière de
/// caractère (`./error.sdd`, `Exposes`).
const MAX_MESSAGE_BYTES: usize = 200;

/// Erreur interne du module `events`. Chaque variante porte un code `MRD-EVENTS-NNN` et un
/// message fixe ; seul le nom de type fourni par l'appelant (`UnknownKind`) peut apparaître
/// dans le message, jamais une charge utile ni une portée.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum EventsError {
    /// `MRD-EVENTS-001` — type d'événement inconnu ; `kind` est le nom fourni par l'appelant.
    UnknownKind {
        /// Nom du type d'événement incriminé, fourni par l'appelant.
        kind: String,
    },
    /// `MRD-EVENTS-002` — nom de type d'événement hors grammaire (`./model.sdd`).
    InvalidKindName,
    /// `MRD-EVENTS-003` — charge utile qui n'est pas un objet JSON, ou plus grosse que la
    /// borne ; ni la charge utile ni son contenu n'apparaissent dans le message.
    PayloadInvalid,
    /// `MRD-EVENTS-004` — portée invalide (`./model.sdd`).
    InvalidScope,
    /// `MRD-EVENTS-005` — le journal d'événements n'est pas configuré.
    NotConfigured,
    /// `MRD-EVENTS-006` — seconde tentative de configuration du journal.
    AlreadyConfigured,
    /// `MRD-EVENTS-007` — enregistrement d'un type ou d'un consommateur refusé (mal nommé,
    /// déjà pris).
    InvalidRegistration,
    /// `MRD-EVENTS-008` — erreur interne du journal, sans charge utile.
    Internal,
}

impl EventsError {
    /// Code stable `MRD-EVENTS-NNN` de la variante.
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::UnknownKind { .. } => "MRD-EVENTS-001",
            Self::InvalidKindName => "MRD-EVENTS-002",
            Self::PayloadInvalid => "MRD-EVENTS-003",
            Self::InvalidScope => "MRD-EVENTS-004",
            Self::NotConfigured => "MRD-EVENTS-005",
            Self::AlreadyConfigured => "MRD-EVENTS-006",
            Self::InvalidRegistration => "MRD-EVENTS-007",
            Self::Internal => "MRD-EVENTS-008",
        }
    }

    /// Message fixe de la variante, borné à 200 octets sur une frontière de caractère. Seul
    /// le nom de type fourni par l'appelant (`UnknownKind`) peut y apparaître ; jamais une
    /// charge utile ni une portée.
    #[must_use]
    pub fn message(&self) -> String {
        let built = match self {
            Self::UnknownKind { kind } => format!("unknown event kind {kind}"),
            Self::InvalidKindName => "invalid event kind name".to_string(),
            Self::PayloadInvalid => {
                "event payload is not a JSON object or exceeds its size limit".to_string()
            }
            Self::InvalidScope => "invalid event scope".to_string(),
            Self::NotConfigured => "events are not configured".to_string(),
            Self::AlreadyConfigured => "events are already configured".to_string(),
            Self::InvalidRegistration => "invalid event registration".to_string(),
            Self::Internal => "internal event error".to_string(),
        };
        truncate_message(&built)
    }
}

impl fmt::Display for EventsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code(), self.message())
    }
}

impl std::error::Error for EventsError {}

/// Couper `text` à `MAX_MESSAGE_BYTES` au plus, en reculant à la frontière de caractère
/// précédente ; jamais d'indexation non gardée ni de panic.
fn truncate_message(text: &str) -> String {
    if text.len() <= MAX_MESSAGE_BYTES {
        return text.to_string();
    }
    // Un caractère UTF-8 fait au plus 4 octets : la boucle recule d'au plus 3 octets.
    let mut end = MAX_MESSAGE_BYTES;
    while !text.is_char_boundary(end) {
        end = end.saturating_sub(1);
    }
    match text.get(..end) {
        Some(cut) => cut.to_string(),
        None => String::new(),
    }
}

/// Enveloppe des fonctions du module qui touchent la base : un `sea_orm::DbErr` traverse nu,
/// jamais recodé en `MRD-EVENTS-*`.
#[derive(Debug)]
#[non_exhaustive]
pub enum EventsFailure {
    /// Rejet exprimable en `MRD-EVENTS-NNN`.
    Invalid(EventsError),
    /// Erreur de base traversante, sans code `MRD-*` ajouté.
    Db(sea_orm::DbErr),
}

impl From<EventsError> for EventsFailure {
    fn from(err: EventsError) -> Self {
        Self::Invalid(err)
    }
}

impl From<sea_orm::DbErr> for EventsFailure {
    fn from(err: sea_orm::DbErr) -> Self {
        Self::Db(err)
    }
}

impl fmt::Display for EventsFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(err) => fmt::Display::fmt(err, f),
            Self::Db(err) => fmt::Display::fmt(err, f),
        }
    }
}

impl std::error::Error for EventsFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Invalid(err) => Some(err),
            Self::Db(err) => Some(err),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::EventsError;
    use super::EventsFailure;

    /// Liste les 8 variantes de `./error.sdd` avec leur code et, le cas échéant, le nom de type
    /// que leur message doit porter.
    fn variants_and_codes() -> Vec<(EventsError, &'static str, Option<&'static str>)> {
        let kind = "feeds.entry.created";
        vec![
            (
                EventsError::UnknownKind {
                    kind: kind.to_string(),
                },
                "MRD-EVENTS-001",
                Some(kind),
            ),
            (EventsError::InvalidKindName, "MRD-EVENTS-002", None),
            (EventsError::PayloadInvalid, "MRD-EVENTS-003", None),
            (EventsError::InvalidScope, "MRD-EVENTS-004", None),
            (EventsError::NotConfigured, "MRD-EVENTS-005", None),
            (EventsError::AlreadyConfigured, "MRD-EVENTS-006", None),
            (EventsError::InvalidRegistration, "MRD-EVENTS-007", None),
            (EventsError::Internal, "MRD-EVENTS-008", None),
        ]
    }

    /// Scenario « chaque variante porte son code et un message fixe » : les 8 variantes sont
    /// instanciées, `code()` rend le `MRD-EVENTS-NNN` listé à `Exposes`, le `Display` commence
    /// par `"MRD-EVENTS-NNN: "`, le message ne porte que le nom de type fourni — et les 8 codes
    /// sont deux à deux distincts (un code n'est attribué qu'une fois).
    #[test]
    fn scenario_chaque_variante_porte_son_code_et_un_message_fixe() {
        let cases = variants_and_codes();
        assert_eq!(cases.len(), 8, "les 8 variantes de la spec sont couvertes");
        let mut codes: Vec<&str> = Vec::new();
        for (err, expected_code, embedded) in &cases {
            assert_eq!(err.code(), *expected_code, "code inattendu pour {err:?}");
            let rendered = err.to_string();
            assert!(
                rendered.starts_with(&format!("{expected_code}: ")),
                "le Display doit commencer par le code suivi de « : » : {rendered}"
            );
            let message = err.message();
            assert!(
                !message.is_empty(),
                "le message fixe ne doit pas être vide : {rendered}"
            );
            assert!(
                message.len() <= 200,
                "le message est borné à 200 octets : {} octets",
                message.len()
            );
            if let Some(name) = embedded {
                assert!(
                    message.contains(name),
                    "le message porte le nom de type fourni par l'appelant : {message}"
                );
            }
            assert!(
                !message.contains('{') && !message.contains('}'),
                "le message ne porte aucune charge utile JSON : {message}"
            );
            assert!(
                !codes.contains(expected_code),
                "le code {expected_code} est attribué deux fois"
            );
            codes.push(err.code());
        }
    }

    /// Scenario « un message ne cite jamais la charge utile » : la `PayloadInvalid` rend un
    /// message fixe d'au plus 200 octets, sans aucune valeur ni marque de charge utile JSON ;
    /// et une `UnknownKind` dont le nom de type ferait 10 000 octets rend un message tronqué à
    /// 200 octets, coupé sur une frontière de caractère, sans panic.
    #[test]
    fn scenario_un_message_ne_cite_jamais_la_charge_utile() {
        let message = EventsError::PayloadInvalid.message();
        assert!(
            !message.is_empty() && message.len() <= 200,
            "message fixe borné à 200 octets : {} octets",
            message.len()
        );
        assert!(
            !message.contains('{')
                && !message.contains('}')
                && !message.contains('[')
                && !message.contains('"'),
            "aucune valeur ni marque de charge utile dans le message : {message}"
        );
        let long_kind = "a".repeat(10_000);
        let err = EventsError::UnknownKind { kind: long_kind };
        let rendered = err.message();
        assert!(
            rendered.len() <= 200,
            "le message est borné à 200 octets : {} octets",
            rendered.len()
        );
        assert!(
            std::str::from_utf8(rendered.as_bytes()).is_ok(),
            "la troncature doit finir sur une frontière de caractère"
        );
        assert!(
            rendered.starts_with("unknown event kind "),
            "le message fixe garde son préfixe : {rendered}"
        );
    }

    /// Scenario « un `DbErr` traverse sans être recodé » : `From<sea_orm::DbErr>` construit la
    /// variante `Db`, le texte rendu est celui du `DbErr` nu, sans aucun code `MRD-EVENTS`.
    #[test]
    fn scenario_un_dberr_traverse_sans_etre_recode() {
        let db_err = sea_orm::DbErr::Custom("x".to_string());
        let rendered_db_err = db_err.to_string();
        let failure = EventsFailure::from(db_err);
        assert!(
            matches!(&failure, EventsFailure::Db(_)),
            "un DbErr doit atteindre la variante Db, jamais être recodé : {failure}"
        );
        let rendered = failure.to_string();
        assert_eq!(
            rendered, rendered_db_err,
            "le texte est celui du DbErr nu, sans code ajouté"
        );
        assert!(
            !rendered.contains("MRD-EVENTS"),
            "aucun code MRD-EVENTS ne doit apparaître : {rendered}"
        );
    }
}
