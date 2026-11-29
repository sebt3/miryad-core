//! Port d'embedding de la crate (`./provider.sdd`, DSD `miryad-core/embedding`, `FR-3`, `FR-9`,
//! `DEC-5`) : le port que l'application fournit au montage, utilisable en objet dynamique, et le
//! contrôle unique de ce qu'un fournisseur rend avant qu'un vecteur touche la base. La crate ne
//! construit aucun fournisseur.

use async_trait::async_trait;
use std::fmt;

/// Le port d'embedding que l'application fournit au montage (`./provider.sdd`, DSD
/// `miryad-core/embedding`, `FR-3`, `DEC-5`), utilisable en objet dynamique (`Arc<dyn …>`).
///
/// Contrat du port (`./provider.sdd`, `Must`) :
///
/// - `embed` rend **un vecteur par texte, dans l'ordre**, tous de la dimension annoncée par
///   `dimensions`, chacun avec son propre signal `truncated` ;
/// - un texte au-delà de la fenêtre du modèle est tronqué par l'implémentation et **signalé** par
///   `truncated` (`FR-9`) ;
/// - une erreur ne porte **ni adresse, ni clé, ni texte** : [`ProviderError`] ne porte aucun champ ;
/// - le port ne retente pas de lui-même : la relance appartient à l'appelant
///   (`./reconcile.sdd`) ;
/// - la durée d'un appel est bornée par l'implémentation.
#[async_trait]
pub trait EmbeddingProvider: Send + Sync + 'static {
    /// Identifiant stable du modèle derrière le port, enregistré avec chaque vecteur
    /// (`./provider.sdd`, `Exposes`).
    fn model_id(&self) -> &str;

    /// Nombre de composantes de chaque vecteur rendu par `embed` (`./provider.sdd`, `Exposes`).
    fn dimensions(&self) -> usize;

    /// Vecteurs des `texts`, un par texte, dans l'ordre, tous de la dimension annoncée
    /// (`./provider.sdd`, `Exposes`). Un texte au-delà de la fenêtre du modèle est tronqué et
    /// son signal `truncated` le dit. La durée de l'appel est bornée par l'implémentation ; le
    /// port ne retente pas de lui-même.
    ///
    /// # Errors
    ///
    /// [`ProviderError::Unavailable`] en cas de panne passagère, [`ProviderError::Rejected`] si
    /// le service refuse ces textes. Une erreur ne porte ni adresse, ni clé, ni texte.
    async fn embed(&self, texts: &[String]) -> Result<Vec<Embedding>, ProviderError>;
}

/// Le vecteur rendu pour un texte, avec son signal de troncature (`./provider.sdd`, `Exposes`).
#[derive(Clone, PartialEq)]
pub struct Embedding {
    /// Composantes du vecteur, au nombre de `EmbeddingProvider::dimensions`.
    pub vector: Vec<f64>,
    /// Le fournisseur a tronqué le texte avant de le vectoriser (`FR-9`).
    pub truncated: bool,
}

/// Le `Debug` de [`Embedding`] ne montre que la longueur et le signal de troncature : un vecteur
/// n'est jamais rendu dans une trace (`./provider.sdd`, `Must not`).
impl fmt::Debug for Embedding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Embedding")
            .field("len", &self.vector.len())
            .field("truncated", &self.truncated)
            .finish()
    }
}

/// L'erreur du port d'embedding (`./provider.sdd`, `Exposes`) : deux variantes, un `Display`
/// fixe, aucun champ — ni adresse, ni clé, ni texte.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ProviderError {
    /// Panne passagère ou réponse inexploitable : le lot entier sera retenté
    /// (`./provider.sdd`, `Exposes`).
    Unavailable,
    /// Le service refuse ces textes : inutile de les renvoyer tels quels
    /// (`./provider.sdd`, `Exposes`).
    Rejected,
}

impl fmt::Display for ProviderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable => f.write_str("embedding provider unavailable"),
            Self::Rejected => f.write_str("embedding provider rejected the texts"),
        }
    }
}

impl std::error::Error for ProviderError {}

/// Le contrôle unique de la réponse d'un fournisseur (`./provider.sdd`, `Must`) : une liste
/// vide rend une liste vide **sans appeler** le fournisseur ; sinon, une réponse dont le nombre
/// diffère du nombre de textes, dont un vecteur n'a pas `dimensions()` composantes, dont une
/// composante est non finie ou de valeur absolue supérieure à `f32::MAX`, ou qui est entièrement
/// nulle — une composante de valeur absolue inférieure à `f32::MIN_POSITIVE` comptant comme
/// nulle — vaut [`ProviderError::Unavailable`]. Toute erreur du fournisseur traverse inchangée.
#[allow(dead_code)] // Case E9 (./reconcile.sdd) puis E12 (./search.sdd) : premières appelantes ; allow admis par ./mod.sdd (Must, cases E1 à E16) jusqu'à E17.
pub(crate) async fn embed_checked(
    provider: &dyn EmbeddingProvider,
    texts: &[String],
) -> Result<Vec<Embedding>, ProviderError> {
    if texts.is_empty() {
        return Ok(Vec::new());
    }
    let embeddings = provider.embed(texts).await?;
    if embeddings.len() != texts.len() {
        return Err(ProviderError::Unavailable);
    }
    let dimensions = provider.dimensions();
    // Comparaisons en f64 sans conversion `as` entre flottants : `f64::from` est un `From`, exact.
    let f32_max = f64::from(f32::MAX);
    let min_positive = f64::from(f32::MIN_POSITIVE);
    for embedding in &embeddings {
        if embedding.vector.len() != dimensions {
            return Err(ProviderError::Unavailable);
        }
        let mut au_moins_une_utile = false;
        for composante in &embedding.vector {
            if !composante.is_finite() || composante.abs() > f32_max {
                return Err(ProviderError::Unavailable);
            }
            if composante.abs() >= min_positive {
                au_moins_une_utile = true;
            }
        }
        if !au_moins_une_utile {
            return Err(ProviderError::Unavailable);
        }
    }
    Ok(embeddings)
}

/// La forme texte `[a,b,c]` que PostgreSQL convertit en `vector` (`./provider.sdd`, `Exposes`) :
/// chaque composante au format flottant court, une composante de valeur absolue inférieure à
/// `f32::MIN_POSITIVE` écrite `0`.
#[allow(dead_code)] // Case E9 (./reconcile.sdd) puis E12 (./search.sdd) : premières appelantes ; allow admis par ./mod.sdd (Must, cases E1 à E16) jusqu'à E17.
pub(crate) fn vector_literal(vector: &[f64]) -> String {
    let min_positive = f64::from(f32::MIN_POSITIVE);
    let mut rendu = String::from("[");
    for (index, composante) in vector.iter().enumerate() {
        if index > 0 {
            rendu.push(',');
        }
        if composante.abs() < min_positive {
            rendu.push('0');
        } else {
            rendu.push_str(&composante.to_string());
        }
    }
    rendu.push(']');
    rendu
}

#[cfg(test)]
mod tests {
    use super::Embedding;
    use super::EmbeddingProvider;
    use super::ProviderError;
    use super::embed_checked;
    use super::vector_literal;
    use async_trait::async_trait;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    /// Dimension retenue par les fournisseurs factices : deux composantes suffisent à tous les
    /// cas (spec `./../provider.sdd`, Scenarios).
    const DIMENSIONS: usize = 2;

    /// Noms des fournisseurs factices, rendus par `model_id` (l'écriture en `const` suit le
    /// patron de `../../triggers/migration.rs` pour la signature `&str` du port).
    const NOM_FACTICE: &str = "factice";
    const NOM_COMPTEUR: &str = "compteur";

    fn textes() -> Vec<String> {
        vec!["premier texte".to_string(), "second texte".to_string()]
    }

    /// Fournisseur factice : rend un rendu fixé à la construction, sans jamais toucher une
    /// ressource extérieure (fournisseurs locaux au module de test, case E2).
    struct Factice {
        rendu: Result<Vec<Embedding>, ProviderError>,
    }

    impl Factice {
        fn rendant(rendu: Result<Vec<Embedding>, ProviderError>) -> Self {
            Self { rendu }
        }

        fn dynamic(rendu: Result<Vec<Embedding>, ProviderError>) -> Arc<dyn EmbeddingProvider> {
            Arc::new(Self::rendant(rendu))
        }
    }

    #[async_trait]
    impl EmbeddingProvider for Factice {
        fn model_id(&self) -> &str {
            NOM_FACTICE
        }

        fn dimensions(&self) -> usize {
            DIMENSIONS
        }

        async fn embed(&self, _texts: &[String]) -> Result<Vec<Embedding>, ProviderError> {
            self.rendu.clone()
        }
    }

    /// Fournisseur factice qui compte ses appels à `embed` (Scenario « une liste vide
    /// n'appelle personne »).
    struct Compteur {
        appels: AtomicUsize,
    }

    impl Compteur {
        fn nouveau() -> Self {
            Self {
                appels: AtomicUsize::new(0),
            }
        }
    }

    #[async_trait]
    impl EmbeddingProvider for Compteur {
        fn model_id(&self) -> &str {
            NOM_COMPTEUR
        }

        fn dimensions(&self) -> usize {
            DIMENSIONS
        }

        async fn embed(&self, _texts: &[String]) -> Result<Vec<Embedding>, ProviderError> {
            self.appels.fetch_add(1, Ordering::SeqCst);
            Ok(Vec::new())
        }
    }

    fn vecteur(composantes: Vec<f64>) -> Embedding {
        Embedding {
            vector: composantes,
            truncated: false,
        }
    }

    /// Scenario « le port s'utilise en objet dynamique » : le fournisseur est tenu dans un
    /// `Arc<dyn EmbeddingProvider>` ; `embed_checked` rend deux vecteurs dans l'ordre des
    /// textes et conserve le signal `truncated` de chacun.
    #[tokio::test]
    async fn scenario_le_port_s_utilise_en_objet_dynamique() {
        let attendu = vec![
            Embedding {
                vector: vec![1.0, 2.0],
                truncated: true,
            },
            Embedding {
                vector: vec![3.0, 4.0],
                truncated: false,
            },
        ];
        let provider: Arc<dyn EmbeddingProvider> = Factice::dynamic(Ok(attendu.clone()));
        let rendus = embed_checked(provider.as_ref(), &textes())
            .await
            .expect("le fournisseur factice ne rend jamais d'erreur");
        assert_eq!(rendus.len(), 2, "un vecteur par texte");
        assert_eq!(rendus, attendu, "les vecteurs sont rendus dans l'ordre");
        assert!(
            rendus[0].truncated && !rendus[1].truncated,
            "le signal truncated est conserve par vecteur"
        );
    }

    /// Scenario « une liste vide n'appelle personne » : `embed_checked` sur zero texte rend une
    /// liste vide et le compteur du fournisseur reste a zero.
    #[tokio::test]
    async fn scenario_une_liste_vide_n_appelle_personne() {
        let compteur = Arc::new(Compteur::nouveau());
        let provider: Arc<dyn EmbeddingProvider> = compteur.clone();
        let rendus = embed_checked(provider.as_ref(), &[])
            .await
            .expect("une liste vide rend une liste vide, jamais une erreur");
        assert!(rendus.is_empty(), "aucun vecteur pour aucun texte");
        assert_eq!(
            compteur.appels.load(Ordering::SeqCst),
            0,
            "le fournisseur n'est pas appele"
        );
    }

    /// Scenario « une reponse inexploitable est une indisponibilite » : chaque reponse listee a
    /// la spec — vecteur de trop, vecteur trop court, composante `NaN`, composante infinie,
    /// composante `1e39`, vecteur nul, vecteur dont toutes les composantes valent `1e-60` —
    /// vaut `Unavailable`.
    #[tokio::test]
    async fn scenario_une_reponse_inexploitable_est_une_indisponibilite() {
        let reponses: Vec<(&str, Vec<Embedding>)> = vec![
            (
                "un vecteur de trop",
                vec![
                    vecteur(vec![1.0, 2.0]),
                    vecteur(vec![3.0, 4.0]),
                    vecteur(vec![5.0, 6.0]),
                ],
            ),
            (
                "un vecteur trop court",
                vec![vecteur(vec![1.0, 2.0]), vecteur(vec![3.0])],
            ),
            (
                "une composante NaN",
                vec![vecteur(vec![f64::NAN, 2.0]), vecteur(vec![3.0, 4.0])],
            ),
            (
                "une composante infinie",
                vec![vecteur(vec![f64::INFINITY, 2.0]), vecteur(vec![3.0, 4.0])],
            ),
            (
                "une composante 1e39",
                vec![vecteur(vec![1e39, 2.0]), vecteur(vec![3.0, 4.0])],
            ),
            (
                "un vecteur nul",
                vec![vecteur(vec![0.0, 0.0]), vecteur(vec![3.0, 4.0])],
            ),
            (
                "toutes les composantes a 1e-60",
                vec![vecteur(vec![1e-60, 1e-60]), vecteur(vec![1e-60, 1e-60])],
            ),
        ];
        for (cas, rendus) in reponses {
            let rendu = embed_checked(Factice::dynamic(Ok(rendus)).as_ref(), &textes()).await;
            assert_eq!(
                rendu.map(|_| ()),
                Err(ProviderError::Unavailable),
                "la reponse « {cas} » doit valoir Unavailable"
            );
        }
    }

    /// Scenario « les erreurs du fournisseur traversent » : `Rejected` puis `Unavailable`
    /// ressortent identiques de `embed_checked`.
    #[tokio::test]
    async fn scenario_les_erreurs_du_fournisseur_traversent() {
        for erreur in [ProviderError::Rejected, ProviderError::Unavailable] {
            let rendu = embed_checked(Factice::dynamic(Err(erreur)).as_ref(), &textes()).await;
            assert_eq!(
                rendu.map(|_| ()),
                Err(erreur),
                "l'erreur du fournisseur traverse inchangee"
            );
        }
    }

    /// Scenario « la forme texte d'un vecteur » : `[1.0, -0.5, 1e-60, 0.0]` s'ecrit
    /// `[1,-0.5,0,0]` — composantes minuscules et nulles ecrites `0`, reste au format flottant
    /// court.
    #[test]
    fn scenario_la_forme_texte_d_un_vecteur() {
        assert_eq!(
            vector_literal(&[1.0, -0.5, 1e-60, 0.0]),
            "[1,-0.5,0,0]",
            "la forme texte est celle que PostgreSQL convertit en vector"
        );
    }

    /// Scenario « un Debug ne montre pas le vecteur » : le rendu `Debug` d'un `Embedding` porte
    /// sa longueur et `truncated`, jamais une composante.
    #[test]
    fn scenario_un_debug_ne_mountre_pas_le_vecteur() {
        let embedding = Embedding {
            vector: vec![0.123_456; 3],
            truncated: true,
        };
        let rendu = format!("{embedding:?}");
        assert!(
            !rendu.contains("0.123456"),
            "aucune composante ne doit paraitre : {rendu}"
        );
        assert!(rendu.contains('3'), "la longueur doit paraitre : {rendu}");
        assert!(rendu.contains("true"), "truncated doit paraitre : {rendu}");
    }
}
