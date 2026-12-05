//! Erreurs `MRD-FEEDS-NNN` des flux (`./error.sdd`).
//!
//! Énumération unique du module `feeds` : un code par cas, un message **fixe et borné**
//! (jamais une URL, une adresse, un statut HTTP, un corps ni une valeur fournie par un
//! appelant). Un `sea_orm::DbErr` ne reçoit jamais de code ici : il traverse nu par
//! [`FeedsFailure::Db`].

use std::fmt;

/// Erreur interne du module `feeds`. Chaque variante porte un code `MRD-FEEDS-NNN` et un
/// message fixe, sans URL, adresse, statut HTTP, corps ni valeur d'appelant.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FeedsError {
    /// `MRD-FEEDS-001` — URL refusée avant toute requête : syntaxe, schéma, identifiants,
    /// longueur.
    InvalidUrl,
    /// `MRD-FEEDS-002` — toute récupération ou analyse en échec, adresse refusée comprise
    /// (DSD `feeds` `DEC-9` : une seule erreur générique).
    FeedUnavailable,
    /// `MRD-FEEDS-003` — flux ou abonnement absent.
    NotFound,
    /// `MRD-FEEDS-004` — garde réseau, bornes ou variable d'environnement invalides. Porte
    /// le **nom** de la règle ou de la variable fautive, jamais sa valeur.
    InvalidConfig(&'static str),
    /// `MRD-FEEDS-005` — journal d'événements absent ou type de flux non déclaré.
    NotConfigured,
    /// `MRD-FEEDS-006` — plafond d'abonnements de l'utilisateur atteint.
    SubscriptionLimit,
}

impl FeedsError {
    /// Code stable `MRD-FEEDS-NNN` de la variante.
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidUrl => "MRD-FEEDS-001",
            Self::FeedUnavailable => "MRD-FEEDS-002",
            Self::NotFound => "MRD-FEEDS-003",
            Self::InvalidConfig(_) => "MRD-FEEDS-004",
            Self::NotConfigured => "MRD-FEEDS-005",
            Self::SubscriptionLimit => "MRD-FEEDS-006",
        }
    }

    /// Message fixe de la variante, borné à 200 octets sur une frontière de caractère ; jamais
    /// une URL, une adresse, un statut HTTP, un corps ni une valeur fournie par un appelant.
    /// `InvalidConfig` nomme la règle ou la variable fautive, jamais sa valeur.
    #[must_use]
    pub fn message(&self) -> String {
        let built = match self {
            Self::InvalidUrl => "invalid feed URL".to_string(),
            Self::FeedUnavailable => "feed unavailable".to_string(),
            Self::NotFound => "feed or subscription not found".to_string(),
            Self::InvalidConfig(name) => format!("invalid feeds configuration: {name}"),
            Self::NotConfigured => "feeds are not configured".to_string(),
            Self::SubscriptionLimit => "subscription limit reached".to_string(),
        };
        truncate_message(&built)
    }
}

impl fmt::Display for FeedsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code(), self.message())
    }
}

impl std::error::Error for FeedsError {}

/// Budget de `FeedsError::message` : 200 octets, coupe reculée sur une frontière de caractère
/// (`./error.sdd`, `Exposes`).
const MAX_MESSAGE_BYTES: usize = 200;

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
/// jamais recodé en `MRD-FEEDS-*`.
#[derive(Debug)]
pub enum FeedsFailure {
    /// Rejet exprimable en `MRD-FEEDS-NNN`.
    Invalid(FeedsError),
    /// Erreur de base traversante, sans code `MRD-*` ajouté.
    Db(sea_orm::DbErr),
}

impl From<FeedsError> for FeedsFailure {
    fn from(err: FeedsError) -> Self {
        Self::Invalid(err)
    }
}

impl From<sea_orm::DbErr> for FeedsFailure {
    fn from(err: sea_orm::DbErr) -> Self {
        Self::Db(err)
    }
}

impl fmt::Display for FeedsFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(err) => fmt::Display::fmt(err, f),
            Self::Db(err) => fmt::Display::fmt(err, f),
        }
    }
}

impl std::error::Error for FeedsFailure {}

#[cfg(test)]
mod tests {
    use super::FeedsError;
    use super::FeedsFailure;

    /// Liste les 6 variantes de `./error.sdd` avec leur code. `InvalidConfig` est instancié
    /// avec le **nom** d'une variable (jamais une valeur).
    fn variants_and_codes() -> Vec<(FeedsError, &'static str)> {
        vec![
            (FeedsError::InvalidUrl, "MRD-FEEDS-001"),
            (FeedsError::FeedUnavailable, "MRD-FEEDS-002"),
            (FeedsError::NotFound, "MRD-FEEDS-003"),
            (
                FeedsError::InvalidConfig("MIRYAD_FEEDS_MAX_BYTES"),
                "MRD-FEEDS-004",
            ),
            (FeedsError::NotConfigured, "MRD-FEEDS-005"),
            (FeedsError::SubscriptionLimit, "MRD-FEEDS-006"),
        ]
    }

    /// Scenario « chaque variante porte son code et un message fixe » : les 6 variantes sont
    /// instanciées, `code()` rend le `MRD-FEEDS-NNN` listé à `Exposes`, les six codes sont
    /// deux à deux distincts, le `Display` commence par son code suivi de « : », `message()`
    /// est non vide et tient en 200 octets.
    #[test]
    fn scenario_chaque_variante_porte_son_code_et_un_message_fixe() {
        let cases = variants_and_codes();
        assert_eq!(cases.len(), 6, "les 6 variantes de la spec sont couvertes");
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
    /// qui porte l'erreur d'origine ; le texte rendu est celui du `DbErr` nu, sans code ajouté
    /// (`DbErr` ne fait pas `PartialEq` : la comparaison passe par le texte rendu, comme le
    /// précédent `../notifications/error.rs`).
    #[test]
    fn scenario_un_dberr_traverse_nu() {
        let db_err = sea_orm::DbErr::Custom("x".to_string());
        let rendered_db_err = db_err.to_string();
        let failure = FeedsFailure::from(db_err);
        match &failure {
            FeedsFailure::Db(carried) => assert_eq!(
                carried.to_string(),
                rendered_db_err,
                "la variante Db doit porter l'erreur d'origine, non une copie recodée"
            ),
            other @ FeedsFailure::Invalid(_) => {
                panic!("un DbErr doit atteindre la variante Db, jamais être recodé : {other}")
            }
        }
        let rendered = failure.to_string();
        assert_eq!(
            rendered, rendered_db_err,
            "le texte est celui du DbErr nu porté par la variante Db"
        );
        assert!(
            !rendered.contains("MRD-FEEDS"),
            "aucun code MRD-FEEDS ne doit apparaître : {rendered}"
        );
    }
}
