//! Erreurs `MRD-EMBEDDING-NNN` des plongaisons (`./error.sdd`).
//!
//! Énumération unique du module `embedding` : un code par cas, un message **fixe et borné**
//! (jamais un texte vectorisé, une requête de recherche, une URL de fournisseur ni une valeur
//! fournie par un appelant). Un `sea_orm::DbErr` ne reçoit jamais de code ici : il traverse nu
//! par [`EmbeddingFailure::Db`].

use std::fmt;

/// Erreur interne du module `embedding`. Chaque variante porte un code `MRD-EMBEDDING-NNN` et un
/// message fixe, sans texte vectorisé, requête de recherche, URL de fournisseur ni valeur
/// d'appelant.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum EmbeddingError {
    /// `MRD-EMBEDDING-001` — déclaration de ressource, nom de table ou de colonne invalide,
    /// table enregistrée deux fois ou non enregistrée. Porte le **nom** de la règle ou de la
    /// colonne fautive, jamais une valeur d'appelant.
    InvalidDeclaration(&'static str),
    /// `MRD-EMBEDDING-002` — requête de recherche refusée. Porte le **nom** de la règle fautive,
    /// jamais la requête.
    InvalidQuery(&'static str),
    /// `MRD-EMBEDDING-003` — la politique de lecture refuse l'appelant.
    Forbidden,
    /// `MRD-EMBEDDING-004` — base non PostgreSQL, extension `vector` absente, non créable ou
    /// hors du `search_path`.
    ExtensionUnavailable,
    /// `MRD-EMBEDDING-005` — fournisseur ou bornes invalides, base non PostgreSQL au montage.
    /// Porte le **nom** du paramètre fautif, jamais sa valeur.
    InvalidConfig(&'static str),
}

impl EmbeddingError {
    /// Code stable `MRD-EMBEDDING-NNN` de la variante.
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidDeclaration(_) => "MRD-EMBEDDING-001",
            Self::InvalidQuery(_) => "MRD-EMBEDDING-002",
            Self::Forbidden => "MRD-EMBEDDING-003",
            Self::ExtensionUnavailable => "MRD-EMBEDDING-004",
            Self::InvalidConfig(_) => "MRD-EMBEDDING-005",
        }
    }

    /// Message fixe de la variante, borné à 200 octets sur une frontière de caractère ; jamais
    /// un texte vectorisé, une requête de recherche, une URL de fournisseur ni une valeur fournie
    /// par un appelant. `InvalidDeclaration`, `InvalidQuery` et `InvalidConfig` nomment la règle
    /// ou le paramètre fautifs, jamais leur valeur.
    #[must_use]
    pub fn message(&self) -> String {
        let built = match self {
            Self::InvalidDeclaration(name) => format!("invalid embedding declaration: {name}"),
            Self::InvalidQuery(name) => format!("invalid embedding search query rule: {name}"),
            Self::Forbidden => "embedding read policy denies the caller".to_string(),
            Self::ExtensionUnavailable => "embedding extension unavailable".to_string(),
            Self::InvalidConfig(name) => format!("invalid embedding configuration: {name}"),
        };
        truncate_message(&built)
    }
}

impl fmt::Display for EmbeddingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code(), self.message())
    }
}

impl std::error::Error for EmbeddingError {}

/// Budget de `EmbeddingError::message` : 200 octets, coupe reculée sur une frontière de caractère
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
/// jamais recodé en `MRD-EMBEDDING-*`.
#[derive(Debug)]
#[non_exhaustive]
pub enum EmbeddingFailure {
    /// Rejet exprimable en `MRD-EMBEDDING-NNN`.
    Invalid(EmbeddingError),
    /// Erreur de base traversante, sans code `MRD-*` ajouté.
    Db(sea_orm::DbErr),
}

impl From<EmbeddingError> for EmbeddingFailure {
    fn from(err: EmbeddingError) -> Self {
        Self::Invalid(err)
    }
}

impl From<sea_orm::DbErr> for EmbeddingFailure {
    fn from(err: sea_orm::DbErr) -> Self {
        Self::Db(err)
    }
}

impl fmt::Display for EmbeddingFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(err) => fmt::Display::fmt(err, f),
            Self::Db(err) => fmt::Display::fmt(err, f),
        }
    }
}

impl std::error::Error for EmbeddingFailure {}

#[cfg(test)]
mod tests {
    use super::EmbeddingError;
    use super::EmbeddingFailure;

    /// Scenario « chaque variante a un code et un message fixes » : les cinq variantes sont
    /// instanciées, `code()` rend le `MRD-EMBEDDING-NNN` listé à `Exposes`, les cinq codes sont
    /// deux à deux distincts, le `Display` commence par son code suivi de « : », `message()`
    /// est non vide et tient en 200 octets, et le nom porté par `001`, `002` et `005` figure
    /// dans le rendu.
    #[test]
    fn scenario_chaque_variante_a_un_code_et_un_message_fixes() {
        let cases: Vec<(EmbeddingError, &'static str, Option<&'static str>)> = vec![
            (
                EmbeddingError::InvalidDeclaration("miryad_embedding_column"),
                "MRD-EMBEDDING-001",
                Some("miryad_embedding_column"),
            ),
            (
                EmbeddingError::InvalidQuery("miryad_search_max_query_bytes"),
                "MRD-EMBEDDING-002",
                Some("miryad_search_max_query_bytes"),
            ),
            (EmbeddingError::Forbidden, "MRD-EMBEDDING-003", None),
            (EmbeddingError::ExtensionUnavailable, "MRD-EMBEDDING-004", None),
            (
                EmbeddingError::InvalidConfig("MIRYAD_EMBEDDING_MAX_INPUT_BYTES"),
                "MRD-EMBEDDING-005",
                Some("MIRYAD_EMBEDDING_MAX_INPUT_BYTES"),
            ),
        ];
        assert_eq!(cases.len(), 5, "les 5 variantes de la spec sont couvertes");
        let mut codes: Vec<&str> = Vec::new();
        for (err, expected_code, carried_name) in &cases {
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
            if let Some(name) = carried_name {
                assert!(
                    rendered.contains(name),
                    "le nom porté doit figurer dans le rendu : {rendered}"
                );
            }
        }
    }

    /// Scenario « un `DbErr` traverse nu » : `From<sea_orm::DbErr>` construit la variante `Db`
    /// qui porte l'erreur d'origine ; le texte rendu est celui du `DbErr` nu, sans code ajouté
    /// (`DbErr` ne fait pas `PartialEq` : la comparaison passe par le texte rendu, comme le
    /// précédent `../feeds/error.rs`).
    #[test]
    fn scenario_un_dberr_traverse_nu() {
        let db_err = sea_orm::DbErr::Custom("x".to_string());
        let rendered_db_err = db_err.to_string();
        let failure = EmbeddingFailure::from(db_err);
        match &failure {
            EmbeddingFailure::Db(carried) => assert_eq!(
                carried.to_string(),
                rendered_db_err,
                "la variante Db doit porter l'erreur d'origine, non une copie recodée"
            ),
            other => panic!("un DbErr doit atteindre la variante Db, jamais être recodé : {other}"),
        }
        let rendered = failure.to_string();
        assert_eq!(
            rendered, rendered_db_err,
            "le texte est celui du DbErr nu porté par la variante Db"
        );
        assert!(
            !rendered.contains("MRD-EMBEDDING"),
            "aucun code MRD-EMBEDDING ne doit apparaître : {rendered}"
        );
    }
}
