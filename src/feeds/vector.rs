//! Les entrées de flux comme table vectorisée (features `feeds` et `embedding`) — contrat
//! porté par `./vector.sdd` (DSD `miryad-core/embedding`, `FR-8`, `DEC-12`).
//!
//! [`register_feed_entries`] déclare `miryad_feeds_entries` au service d'embedding par la
//! couture `register_target` de `../embedding/config.rs` : la cible [`FeedEntryTarget`] dit où
//! écrire (table, clé `id` en `i64`) et quoi vectoriser — le titre **tel quel**, puis le contenu
//! ou, à défaut, le résumé, balisage retiré ([`strip_markup`]). La lecture y est une lecture
//! système : aucun contrôle d'accès ici, la recherche porte le sien (`./search.sdd`).

use async_trait::async_trait;
use sea_orm::ColumnTrait;
use sea_orm::DatabaseConnection;
use sea_orm::DbErr;
use sea_orm::EntityTrait;
use sea_orm::QueryFilter;
use std::sync::Arc;

use super::entity::entry;
use crate::embedding::config::EmbeddingService;
use crate::embedding::error::EmbeddingError;
use crate::embedding::target::Target;

/// Table vectorisée des entrées (`./vector.sdd`, `Must`).
const TABLE: &str = "miryad_feeds_entries";

/// Fenêtre de recherche du `;` d'une référence : un nom de 32 octets au plus, et le `;`
/// (`./vector.sdd`, amendement 2026-11-30).
const FENETRE_REFERENCE_BYTES: usize = 33;

/// Cible de vectorisation des entrées de flux (`./vector.sdd`, `Exposes`) : vue type-érasée de
/// `miryad_feeds_entries` par le trait `Target` de l'embedding.
pub(crate) struct FeedEntryTarget {
    /// Colonnes sources, dans l'ordre où le texte est lu : `title`, `summary`, `content`.
    source_columns: Vec<String>,
}

impl FeedEntryTarget {
    /// Cible aux trois colonnes sources littérales du contrat.
    fn new() -> Self {
        Self {
            source_columns: vec!["title".to_string(), "summary".to_string(), "content".to_string()],
        }
    }
}

#[async_trait]
impl Target for FeedEntryTarget {
    fn table(&self) -> &str {
        TABLE
    }

    fn id_column(&self) -> &'static str {
        "id"
    }

    fn source_columns(&self) -> &[String] {
        &self.source_columns
    }

    async fn texts(&self, db: &DatabaseConnection, ids: &[i64]) -> Result<Vec<(i64, String)>, DbErr> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let rows = entry::Entity::find()
            .filter(entry::Column::Id.is_in(ids.iter().copied()))
            .all(db)
            .await?;
        Ok(rows
            .into_iter()
            .map(|row| {
                let id = row.id;
                (id, entry_text(&row))
            })
            .collect())
    }
}

/// Enregistre les entrées de flux sur le service d'embedding (`./vector.sdd`, `Exposes`) : la
/// cible `miryad_feeds_entries`, une fois par service.
///
/// # Errors
///
/// [`EmbeddingError::InvalidDeclaration`] nommant `table_registered` si la table l'est déjà.
pub fn register_feed_entries(service: EmbeddingService) -> Result<EmbeddingService, EmbeddingError> {
    service.register_target(Arc::new(FeedEntryTarget::new()))
}

/// Texte vectorisé d'une ligne (`./vector.sdd`, `Must`) : titre **tel quel** si non vide, puis
/// corps — contenu balisage retiré, ou résumé à défaut si le contenu est absent ou vide une
/// fois retiré — parties vides écartées, jointes par `"\n\n"`.
fn entry_text(row: &entry::Model) -> String {
    let mut parts: Vec<String> = Vec::new();
    if let Some(titre) = row.title.as_ref().filter(|titre| !titre.is_empty()) {
        parts.push(titre.clone());
    }
    let corps = row
        .content
        .as_deref()
        .map(strip_markup)
        .filter(|corps| !corps.is_empty())
        .or_else(|| {
            row.summary
                .as_deref()
                .map(strip_markup)
                .filter(|corps| !corps.is_empty())
        });
    parts.extend(corps);
    parts.join("\n\n")
}

/// Retire le balisage HTML et décode les références d'entité (`./vector.sdd`, `Must`) : une
/// balise est un `<` suivi d'une lettre, de `/` ou de `!`, jusqu'au `>` suivant, et vaut une
/// espace ; tout autre `<` reste du texte. Le décodage des entités — une seule passe, après le
/// retrait des balises — puis la réduction des suites d'espaces blancs et du bord. Linéaire en
/// la taille de l'entrée, sans panique sur une balise non fermée.
pub(crate) fn strip_markup(html: &str) -> String {
    let sans_balises = retirer_balises(html);
    let decode = decoder_entites(&sans_balises);
    decode.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Première passe : remplacer chaque balise par une espace, laisser tout autre `<` tel quel.
/// Une balise sans `>` court jusqu'à la fin. `split_once` consomme le préfixe à chaque passe :
/// chaque octet n'est parcouru qu'un nombre borné de fois.
fn retirer_balises(html: &str) -> String {
    let mut out = String::with_capacity(html.len());
    let mut reste = html;
    while let Some((avant, apres)) = reste.split_once('<') {
        out.push_str(avant);
        let ouvre = apres
            .chars()
            .next()
            .is_some_and(|c| matches!(c, '/' | '!') || c.is_ascii_alphabetic());
        if ouvre {
            out.push(' ');
            reste = apres.split_once('>').map_or("", |(_, suite)| suite);
        } else {
            out.push('<');
            reste = apres;
        }
    }
    out.push_str(reste);
    out
}

/// Seconde passe : décoder les références d'entité en une seule fois — une référence reconnue
/// est remplacée, toute autre esperluette reste du texte et n'est jamais relue.
fn decoder_entites(texte: &str) -> String {
    let mut out = String::with_capacity(texte.len());
    let mut reste = texte;
    while let Some((avant, apres)) = reste.split_once('&') {
        out.push_str(avant);
        if let Some((caractere, suite)) = reference(apres) {
            out.push(caractere);
            reste = suite;
        } else {
            out.push('&');
            reste = apres;
        }
    }
    out.push_str(reste);
    out
}

/// La référence posée après un `&` déjà consommé : nom, et sa valeur décodée plus la suite du
/// texte. Les six entités nommées du contrat et les références numériques `&#N;` et `&#xH;`
/// valides — jamais `U+0000` ; une référence inconnue, vide, débordante ou à un de ces cas
/// n'est pas une référence et reste telle quelle. Son nom fait au plus 32 octets : le `;` n'est
/// cherché que dans cette fenêtre, ce qui tient le décodage linéaire (`./vector.sdd`,
/// amendement 2026-11-30).
fn reference(corps: &str) -> Option<(char, &str)> {
    // Fenêtre reculée à une frontière de caractère : un caractère à cheval sur sa fin ne doit
    // pas faire perdre une référence qui le précède.
    let limite = corps.floor_char_boundary(FENETRE_REFERENCE_BYTES);
    let (nom, _) = corps.get(..limite)?.split_once(';')?;
    let suite = corps.get(nom.len().saturating_add(1)..)?;
    let valeur = match nom.strip_prefix('#') {
        Some(chiffres) => {
            let (base, nombre) = match chiffres.strip_prefix(['x', 'X']) {
                Some(hexadecimal) => (16, hexadecimal),
                None => (10, chiffres),
            };
            let point = u32::from_str_radix(nombre, base).ok()?;
            if point == 0 {
                return None;
            }
            char::from_u32(point)
        }
        None => match nom {
            "amp" => Some('&'),
            "lt" => Some('<'),
            "gt" => Some('>'),
            "quot" => Some('"'),
            "apos" => Some('\''),
            "nbsp" => Some(' '),
            _ => None,
        },
    }?;
    Some((valeur, suite))
}

#[cfg(test)]
mod tests {
    use super::{FeedEntryTarget, register_feed_entries, strip_markup};
    use crate::embedding::config::EmbeddingService;
    use crate::embedding::error::EmbeddingError;
    use crate::embedding::target::Target;
    use crate::feeds::entity::entry;
    use sea_orm::ActiveModelTrait as _;
    use sea_orm::ActiveValue::{NotSet, Set};
    use sea_orm::ConnectOptions;
    use sea_orm::Database;
    use sea_orm::DatabaseConnection;
    use sea_orm::DbBackend;
    use sea_orm::MockDatabase;
    use sea_orm_migration::MigratorTrait as _;

    /// Scenario « titre puis contenu, résumé à défaut » : quatre entrées en base SQLite — titre
    /// et contenu (avec résumé, jamais lu), contenu fait de balises vides avec résumé, résumé
    /// seul, rien du tout — `texts` rend titre + contenu sans balisage, titre + résumé, le
    /// résumé, puis la chaîne vide.
    #[tokio::test]
    async fn scenario_titre_puis_contenu_resume_a_defaut() {
        let db = base().await;
        let un = inserer_entree(
            &db,
            "un",
            Some("Titre un"),
            Some("<p>Résumé ignoré</p>"),
            Some("<p>Corps <b>gras</b></p>"),
        )
        .await
        .id;
        let deux = inserer_entree(
            &db,
            "deux",
            Some("Titre deux"),
            Some("<i>Résumé deux</i>"),
            Some("<p></p>"),
        )
        .await
        .id;
        let trois = inserer_entree(&db, "trois", None, Some("Résumé trois"), None)
            .await
            .id;
        let quatre = inserer_entree(&db, "quatre", None, None, None).await.id;
        let target = FeedEntryTarget::new();
        let mut got = target
            .texts(&db, &[un, deux, trois, quatre])
            .await
            .expect("texts lit les lignes présentes");
        got.sort();
        assert_eq!(
            got,
            vec![
                (un, "Titre un\n\nCorps gras".to_string()),
                (deux, "Titre deux\n\nRésumé deux".to_string()),
                (trois, "Résumé trois".to_string()),
                (quatre, String::new()),
            ],
            "titre et contenu sans résumé ; titre et résumé ; le résumé ; la chaîne vide"
        );
    }

    /// Scenario « le balisage disparaît et le texte reste » : balises, références nommées et
    /// numériques, esperluette double décodée une fois, `<` seul laissé tel quel.
    #[test]
    fn scenario_le_balisage_disparait_et_le_texte_reste() {
        let got = strip_markup(
            "<p>A &amp; B</p><ul><li>x &lt;y&gt;</li></ul> 3 < 4 &#233;&#x41; &amp;lt; <img src=\"z\">",
        );
        assert_eq!(got, "A & B x <y> 3 < 4 éA &lt;");
    }

    /// Scenario « les entrées malformées ne paniquent pas » : balise non fermée, référence
    /// vide, référence hors plage Unicode, référence nulle, un million de `<` — un texte est
    /// rendu pour chacun, sans panique.
    #[test]
    fn scenario_les_entrees_malformees_ne_paniquent_pas() {
        assert_eq!(strip_markup("<div"), "");
        assert_eq!(strip_markup("&#;"), "&#;");
        assert_eq!(strip_markup("&#x110000;"), "&#x110000;");
        assert_eq!(strip_markup("&#0;"), "&#0;");
        let million = strip_markup(&"<".repeat(1_000_000));
        assert_eq!(
            million,
            "<".repeat(1_000_000),
            "un million de < rendus sans panique"
        );
    }

    /// Scenario « des esperluettes en masse restent linéaires » : la durée verrouille la
    /// linéarité ; les références à zéros en tête de 32 et 33 octets verrouillent la borne des
    /// deux côtés ; le `é` posé à cheval sur la fin de la fenêtre verrouille la frontière.
    #[test]
    fn scenario_des_esperluettes_en_masse_restent_lineaires() {
        let masse = "&".repeat(1_000_000);
        let nom_de_32 = format!("&#x{}41;", "0".repeat(28));
        let nom_de_33 = format!("&#x{}41;", "0".repeat(29));
        // Après le `&` : `amp;` puis 28 octets, le `é` occupe les octets 32 et 33.
        let suite = format!("{}é", "c".repeat(28));
        let entree = format!("{masse} {nom_de_32} {nom_de_33} &amp;{suite} &#x41;");
        let attendu = format!("{masse} A {nom_de_33} &{suite} A");

        let debut = std::time::Instant::now();
        let obtenu = strip_markup(&entree);
        let duree = debut.elapsed();

        assert_eq!(obtenu, attendu);
        assert!(
            duree.as_secs() < 10,
            "moins de dix secondes en profil de test, mesuré {duree:?}"
        );
    }

    /// Scenario « les entrées ne s'enregistrent qu'une fois » : un service d'embedding (base
    /// PostgreSQL factice, aucune requête), la cible est présente avec son contrat de colonnes,
    /// puis la seconde inscription refuse par `InvalidDeclaration("table_registered")`.
    #[tokio::test]
    async fn scenario_les_entrees_ne_s_enregistrent_qu_une_fois() {
        let service =
            EmbeddingService::new(base_pg()).expect("le service d'embedding se monte sur PostgreSQL");
        let service = register_feed_entries(service).expect("la première inscription réussit");
        let target = service
            .target("miryad_feeds_entries")
            .expect("la cible des entrées est enregistrée");
        assert_eq!(target.table(), "miryad_feeds_entries");
        assert_eq!(target.id_column(), "id");
        assert_eq!(
            target.source_columns(),
            ["title".to_string(), "summary".to_string(), "content".to_string()],
            "les trois colonnes sources, dans l'ordre"
        );
        let err = register_feed_entries(service).expect_err("la seconde inscription doit échouer");
        assert_eq!(err, EmbeddingError::InvalidDeclaration("table_registered"));
    }

    /// Base SQLite en mémoire migrée, une seule connexion (patron de ./entries.rs). Sous
    /// `feeds` et `embedding`, la migration de vectorisation est un `no-op` SQLite, la table
    /// reste celle du contrat des flux.
    async fn base() -> DatabaseConnection {
        let mut opts = ConnectOptions::new("sqlite::memory:");
        opts.max_connections(1).min_connections(1);
        let db = Database::connect(opts)
            .await
            .expect("base SQLite mémoire ouverte");
        crate::migration::Migrator::up(&db, None)
            .await
            .expect("les migrations de la crate montent la base de test");
        db
    }

    /// Base PostgreSQL factice : `MockDatabase` à zéro attente, aucune requête possible (patron
    /// de `../embedding/config.rs`).
    fn base_pg() -> DatabaseConnection {
        MockDatabase::new(DbBackend::Postgres).into_connection()
    }

    /// Ligne d'entrée posée par l'entité (patron de ./entries.rs), rend son modèle.
    async fn inserer_entree(
        db: &DatabaseConnection,
        identite: &str,
        title: Option<&str>,
        summary: Option<&str>,
        content: Option<&str>,
    ) -> entry::Model {
        entry::ActiveModel {
            id: NotSet,
            feed_id: Set(1),
            identity: Set(identite.to_string()),
            title: Set(title.map(str::to_string)),
            link: Set(None),
            summary: Set(summary.map(str::to_string)),
            content: Set(content.map(str::to_string)),
            author: Set(None),
            published_at: Set(None),
            updated_at: Set(None),
            fetched_at: Set(chrono::Utc::now()),
        }
        .insert(db)
        .await
        .expect("l'entrée de fixture s'insère")
    }
}
