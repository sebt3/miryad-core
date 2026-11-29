//! Erreurs `MRD-NOTIFICATIONS-NNN` des notifications (`./error.sdd`).
//!
//! Énumération unique du module `notifications` : un code par cas, un message **fixe et borné**
//! (jamais une valeur fournie par un appelant ni une charge utile). Un `sea_orm::DbErr` ne
//! reçoit jamais de code ici : il traverse nu par [`NotificationsFailure::Db`].

use std::fmt;

/// Budget de `NotificationsError::message` : 200 octets, coupe reculée sur une frontière de
/// caractère (`./error.sdd`, `Exposes`).
const MAX_MESSAGE_BYTES: usize = 200;

/// Erreur interne du module `notifications`. Chaque variante porte un code
/// `MRD-NOTIFICATIONS-NNN` et un message fixe, sans valeur d'appelant ni charge utile.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum NotificationsError {
    /// `MRD-NOTIFICATIONS-001` — type non déclaré ou sans règle d'audience.
    UnknownKind,
    /// `MRD-NOTIFICATIONS-002` — portée invalide.
    InvalidScope,
    /// `MRD-NOTIFICATIONS-003` — notification absente pour ce destinataire.
    NotFound,
    /// `MRD-NOTIFICATIONS-004` — bornes de purge invalides.
    InvalidRegistration,
    /// `MRD-NOTIFICATIONS-005` — journal d'événements non configuré.
    NotConfigured,
}

impl NotificationsError {
    /// Code stable `MRD-NOTIFICATIONS-NNN` de la variante.
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::UnknownKind => "MRD-NOTIFICATIONS-001",
            Self::InvalidScope => "MRD-NOTIFICATIONS-002",
            Self::NotFound => "MRD-NOTIFICATIONS-003",
            Self::InvalidRegistration => "MRD-NOTIFICATIONS-004",
            Self::NotConfigured => "MRD-NOTIFICATIONS-005",
        }
    }

    /// Message fixe de la variante, borné à 200 octets sur une frontière de caractère ; jamais
    /// une valeur fournie par un appelant ni une charge utile.
    #[must_use]
    pub fn message(&self) -> String {
        let built = match self {
            Self::UnknownKind => "unknown notification kind".to_string(),
            Self::InvalidScope => "invalid notification scope".to_string(),
            Self::NotFound => "notification not found".to_string(),
            Self::InvalidRegistration => "invalid notification registration".to_string(),
            Self::NotConfigured => "the events journal is not configured".to_string(),
        };
        truncate_message(&built)
    }
}

impl fmt::Display for NotificationsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code(), self.message())
    }
}

impl std::error::Error for NotificationsError {}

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
/// jamais recodé en `MRD-NOTIFICATIONS-*`.
#[derive(Debug)]
#[non_exhaustive]
pub enum NotificationsFailure {
    /// Rejet exprimable en `MRD-NOTIFICATIONS-NNN`.
    Invalid(NotificationsError),
    /// Erreur de base traversante, sans code `MRD-*` ajouté.
    Db(sea_orm::DbErr),
}

impl From<NotificationsError> for NotificationsFailure {
    fn from(err: NotificationsError) -> Self {
        Self::Invalid(err)
    }
}

impl From<sea_orm::DbErr> for NotificationsFailure {
    fn from(err: sea_orm::DbErr) -> Self {
        Self::Db(err)
    }
}

impl fmt::Display for NotificationsFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(err) => fmt::Display::fmt(err, f),
            Self::Db(err) => fmt::Display::fmt(err, f),
        }
    }
}

impl std::error::Error for NotificationsFailure {}

#[cfg(test)]
mod tests {
    use super::NotificationsError;
    use super::NotificationsFailure;

    /// Liste les 5 variantes de `./error.sdd` avec leur code.
    fn variants_and_codes() -> Vec<(NotificationsError, &'static str)> {
        vec![
            (NotificationsError::UnknownKind, "MRD-NOTIFICATIONS-001"),
            (NotificationsError::InvalidScope, "MRD-NOTIFICATIONS-002"),
            (NotificationsError::NotFound, "MRD-NOTIFICATIONS-003"),
            (NotificationsError::InvalidRegistration, "MRD-NOTIFICATIONS-004"),
            (NotificationsError::NotConfigured, "MRD-NOTIFICATIONS-005"),
        ]
    }

    /// Scenario « chaque variante porte son code et un message fixe » : les 5 variantes sont
    /// instanciées, `code()` rend le `MRD-NOTIFICATIONS-NNN` listé à `Exposes`, les codes sont
    /// deux à deux distincts, le `Display` commence par son code suivi de « : », `message()` est
    /// non vide et tient en 200 octets.
    #[test]
    fn scenario_chaque_variante_porte_son_code_et_un_message_fixe() {
        let cases = variants_and_codes();
        assert_eq!(cases.len(), 5, "les 5 variantes de la spec sont couvertes");
        let mut codes: Vec<&str> = Vec::new();
        for (err, expected_code) in &cases {
            assert_eq!(err.code(), *expected_code, "code inattendu pour {err:?}");
            assert!(
                !codes.contains(expected_code),
                "le code {expected_code} est attribué deux fois"
            );
            codes.push(err.code());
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
        }
    }

    /// Scenario « un `DbErr` traverse nu » : `From<sea_orm::DbErr>` construit la variante `Db`
    /// qui porte l'erreur d'origine ; le texte rendu est celui du `DbErr` nu, sans code ajouté.
    #[test]
    fn scenario_un_dberr_traverse_nu() {
        let db_err = sea_orm::DbErr::Custom("x".to_string());
        let rendered_db_err = db_err.to_string();
        let failure = NotificationsFailure::from(db_err);
        assert!(
            matches!(&failure, NotificationsFailure::Db(_)),
            "un DbErr doit atteindre la variante Db, jamais être recodé : {failure}"
        );
        let rendered = failure.to_string();
        assert_eq!(
            rendered, rendered_db_err,
            "le texte est celui du DbErr nu porté par la variante Db"
        );
        assert!(
            !rendered.contains("MRD-NOTIFICATIONS"),
            "aucun code MRD-NOTIFICATIONS ne doit apparaître : {rendered}"
        );
    }
}
