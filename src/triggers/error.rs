//! Erreurs `MRD-TRIGGERS-NNN` des déclencheurs de workflow (`./error.sdd`).
//!
//! Énumération unique du module `triggers` : un code par cas, un message **fixe et borné**
//! (jamais une variable de run, une charge utile d'événement, ni le corps d'une réponse
//! Restate). Un `sea_orm::DbErr` ne reçoit jamais de code ici : il traverse nu par
//! [`TriggersFailure::Db`].

use std::fmt;

use crate::resource::HookError;

/// Budget de `TriggersError::message` : 200 octets, coupe reculée sur une frontière de
/// caractère (`./error.sdd`, `Exposes`).
const MAX_MESSAGE_BYTES: usize = 200;

/// Erreur interne du module `triggers`. Chaque variante porte un code `MRD-TRIGGERS-NNN` et un
/// message fixe ; seul le nom statique d'un champ immuable (`ImmutableField`) peut apparaître
/// dans le message, jamais une variable de run ni une charge utile.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum TriggersError {
    /// `MRD-TRIGGERS-001` — source invalide : `source_kind` hors {`schedule`, `event`},
    /// champs d'une source sur l'autre, ou `vars` hors contrat (`./model.sdd`).
    InvalidSource,
    /// `MRD-TRIGGERS-002` — intervalle horaire absent ou hors des bornes (`./model.sdd`).
    InvalidInterval,
    /// `MRD-TRIGGERS-003` — aucune définition de workflow de ce nom pour ce propriétaire.
    UnknownWorkflow,
    /// `MRD-TRIGGERS-004` — le module des déclencheurs n'est pas configuré.
    NotConfigured,
    /// `MRD-TRIGGERS-005` — seconde tentative de configuration.
    AlreadyConfigured,
    /// `MRD-TRIGGERS-006` — liaison interne mal nommée ou dupliquée à l'enregistrement.
    InvalidRegistration,
    /// `MRD-TRIGGERS-007` — écriture d'un champ immuable ; `field` est le nom statique du
    /// champ, jamais sa valeur.
    ImmutableField {
        /// Nom statique du champ immuable.
        field: &'static str,
    },
    /// `MRD-TRIGGERS-008` — nom de liaison hors grammaire (`./model.sdd`).
    InvalidName,
    /// `MRD-TRIGGERS-009` — Restate a refusé le run ou est injoignable ; le détail est
    /// journalisé par l'appelant, jamais porté ici.
    RunRejected,
    /// `MRD-TRIGGERS-010` — au tir : la définition visée a disparu ou est illisible.
    DefinitionUnavailable,
    /// `MRD-TRIGGERS-011` — au tir : le propriétaire n'a plus de compte.
    UnknownOwner,
    /// `MRD-TRIGGERS-012` — erreur interne du module, sans charge utile.
    Internal,
}

impl TriggersError {
    /// Code stable `MRD-TRIGGERS-NNN` de la variante.
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidSource => "MRD-TRIGGERS-001",
            Self::InvalidInterval => "MRD-TRIGGERS-002",
            Self::UnknownWorkflow => "MRD-TRIGGERS-003",
            Self::NotConfigured => "MRD-TRIGGERS-004",
            Self::AlreadyConfigured => "MRD-TRIGGERS-005",
            Self::InvalidRegistration => "MRD-TRIGGERS-006",
            Self::ImmutableField { .. } => "MRD-TRIGGERS-007",
            Self::InvalidName => "MRD-TRIGGERS-008",
            Self::RunRejected => "MRD-TRIGGERS-009",
            Self::DefinitionUnavailable => "MRD-TRIGGERS-010",
            Self::UnknownOwner => "MRD-TRIGGERS-011",
            Self::Internal => "MRD-TRIGGERS-012",
        }
    }

    /// Message fixe de la variante, borné à 200 octets sur une frontière de caractère. Seul le
    /// nom statique du champ (`ImmutableField`) peut y apparaître ; jamais une variable de run,
    /// une charge utile ni le corps d'une réponse Restate.
    #[must_use]
    pub fn message(&self) -> String {
        let built = match self {
            Self::InvalidSource => "invalid trigger source".to_string(),
            Self::InvalidInterval => "invalid schedule interval".to_string(),
            Self::UnknownWorkflow => "no workflow definition with this name for this owner".to_string(),
            Self::NotConfigured => "triggers are not configured".to_string(),
            Self::AlreadyConfigured => "triggers are already configured".to_string(),
            Self::InvalidRegistration => "invalid trigger registration".to_string(),
            Self::ImmutableField { field } => format!("field {field} is immutable"),
            Self::InvalidName => "invalid trigger name".to_string(),
            Self::RunRejected => "the run request was rejected".to_string(),
            Self::DefinitionUnavailable => {
                "the workflow definition is unavailable at trigger time".to_string()
            }
            Self::UnknownOwner => "the trigger owner has no user account".to_string(),
            Self::Internal => "internal trigger error".to_string(),
        };
        truncate_message(&built)
    }
}

impl fmt::Display for TriggersError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code(), self.message())
    }
}

impl std::error::Error for TriggersError {}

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
/// jamais recodé en `MRD-TRIGGERS-*`.
#[derive(Debug)]
#[non_exhaustive]
pub enum TriggersFailure {
    /// Rejet exprimable en `MRD-TRIGGERS-NNN`.
    Invalid(TriggersError),
    /// Erreur de base traversante, sans code `MRD-*` ajouté.
    Db(sea_orm::DbErr),
}

impl From<TriggersError> for TriggersFailure {
    fn from(err: TriggersError) -> Self {
        Self::Invalid(err)
    }
}

impl From<sea_orm::DbErr> for TriggersFailure {
    fn from(err: sea_orm::DbErr) -> Self {
        Self::Db(err)
    }
}

impl fmt::Display for TriggersFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(err) => fmt::Display::fmt(err, f),
            Self::Db(err) => fmt::Display::fmt(err, f),
        }
    }
}

impl std::error::Error for TriggersFailure {}

/// Conversion pour les hooks exposés aux applications consommatrices : `HookError` ne porte
/// jamais de code `MRD-*` (`/.specdd/bootstrap.project.md`) — le `code` est la constante
/// applicative `"trigger_invalid"`, le `message` porte le `Display` avec son identifiant.
#[allow(dead_code)] // ./error.sdd Exposes : conversion déclarée avec le fichier ; appelants à venir (./entity.sdd).
pub(crate) fn to_hook_error(err: &TriggersError) -> HookError {
    HookError::with_code("trigger_invalid", err.to_string())
}

#[cfg(test)]
mod tests {
    use super::TriggersError;
    use super::TriggersFailure;
    use super::to_hook_error;

    /// Liste les 12 variantes de `./error.sdd` avec leur code.
    fn variants_and_codes() -> Vec<(TriggersError, &'static str)> {
        vec![
            (TriggersError::InvalidSource, "MRD-TRIGGERS-001"),
            (TriggersError::InvalidInterval, "MRD-TRIGGERS-002"),
            (TriggersError::UnknownWorkflow, "MRD-TRIGGERS-003"),
            (TriggersError::NotConfigured, "MRD-TRIGGERS-004"),
            (TriggersError::AlreadyConfigured, "MRD-TRIGGERS-005"),
            (TriggersError::InvalidRegistration, "MRD-TRIGGERS-006"),
            (
                TriggersError::ImmutableField { field: "source_kind" },
                "MRD-TRIGGERS-007",
            ),
            (TriggersError::InvalidName, "MRD-TRIGGERS-008"),
            (TriggersError::RunRejected, "MRD-TRIGGERS-009"),
            (TriggersError::DefinitionUnavailable, "MRD-TRIGGERS-010"),
            (TriggersError::UnknownOwner, "MRD-TRIGGERS-011"),
            (TriggersError::Internal, "MRD-TRIGGERS-012"),
        ]
    }

    /// Scenario « chaque variante porte son code et un message fixe » : les 12 variantes sont
    /// instanciées, `code()` rend le `MRD-TRIGGERS-NNN` listé à `Exposes`, le `Display` commence
    /// par `"MRD-TRIGGERS-NNN: "`, le message est non vide, borné à 200 octets, sans marque de
    /// charge utile — et les 12 codes sont deux à deux distincts.
    #[test]
    fn scenario_chaque_variante_porte_son_code_et_un_message_fixe() {
        let cases = variants_and_codes();
        assert_eq!(cases.len(), 12, "les 12 variantes de la spec sont couvertes");
        let mut codes: Vec<&str> = Vec::new();
        for (err, expected_code) in &cases {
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

    /// Scenario « `RunRejected` ne cite jamais le corps Restate » : le message est un texte fixe,
    /// identique entre deux instances, sans marque de charge utile ni emprunt à une réponse.
    #[test]
    fn scenario_run_rejected_ne_cite_jamais_le_corps_restate() {
        let message = TriggersError::RunRejected.message();
        assert!(
            !message.is_empty() && message.len() <= 200,
            "message fixe borné à 200 octets : {message:?}"
        );
        assert_eq!(
            message,
            TriggersError::RunRejected.clone().message(),
            "deux instances de RunRejected rendent le même texte fixe"
        );
        assert!(
            !message.contains('{')
                && !message.contains('}')
                && !message.contains('"')
                && !message.contains("status"),
            "aucun texte venu d'une réponse Restate dans le message : {message}"
        );
    }

    /// Scenario « un `DbErr` traverse sans être recodé » : `From<sea_orm::DbErr>` construit la
    /// variante `Db`, le texte rendu est celui du `DbErr` nu, sans aucun code `MRD-TRIGGERS`.
    #[test]
    fn scenario_un_dberr_traverse_sans_etre_recode() {
        let db_err = sea_orm::DbErr::Custom("x".to_string());
        let rendered_db_err = db_err.to_string();
        let failure = TriggersFailure::from(db_err);
        assert!(
            matches!(&failure, TriggersFailure::Db(_)),
            "un DbErr doit atteindre la variante Db, jamais être recodé : {failure}"
        );
        let rendered = failure.to_string();
        assert_eq!(
            rendered, rendered_db_err,
            "le texte est celui du DbErr nu, sans code ajouté"
        );
        assert!(
            !rendered.contains("MRD-TRIGGERS"),
            "aucun code MRD-TRIGGERS ne doit apparaître : {rendered}"
        );
    }

    /// Scenario « la conversion en `HookError` ne porte pas de code MRD » : le `code` vaut la
    /// constante applicative `"trigger_invalid"` et le `message` est le `Display`, donc commence
    /// par `MRD-TRIGGERS-002`.
    #[test]
    fn scenario_conversion_hook_error_ne_porte_pas_de_code_mrd() {
        let hook = to_hook_error(&TriggersError::InvalidInterval);
        assert_eq!(
            hook.code.as_deref(),
            Some("trigger_invalid"),
            "HookError ne porte jamais de code MRD-* : {:?}",
            hook.code
        );
        assert!(
            hook.message.starts_with("MRD-TRIGGERS-002"),
            "le message est le Display de la variante : {}",
            hook.message
        );
    }
}
