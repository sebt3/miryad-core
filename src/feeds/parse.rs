//! Analyse de documents Atom, RSS 2.0 et JSON Feed (`./parse.sdd`, DSD `miryad-core/feeds`
//! `FR-6`, `DEC-8`) : des octets bruts à un flux borné, assaini, dont chaque entrée porte une
//! identité stable d'une lecture à l'autre. Pur : aucune entrée-sortie, aucune trace de contenu.

use chrono::{DateTime, Utc};
use feed_rs::model::{Content, Entry, Link, Text};

use crate::feeds::error::FeedsError;

/// Titre de flux ou d'entrée : borné à 1024 octets sur une frontière de caractère
/// (`./parse.sdd`, `Must`).
const MAX_TITLE_BYTES: usize = 1024;

/// Nom d'auteur : borné à 512 octets sur une frontière de caractère (`./parse.sdd`, `Must`).
const MAX_AUTHOR_BYTES: usize = 512;

/// Lien retenu : gardé seulement s'il tient en 2048 octets (`./parse.sdd`, `Must`).
const MAX_LINK_BYTES: usize = 2048;

/// Un flux analysé : titre rendu et entrées bornées, dédoublonnées, dans l'ordre du document.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ParsedFeed {
    /// Titre du flux, rendu comme texte, borné à 1024 octets.
    pub(crate) title: Option<String>,
    /// Entrées : au plus `max_entries`, sans doublon d'identité, ordre du document conservé.
    pub(crate) entries: Vec<ParsedEntry>,
}

/// Une entrée analysée, prête à stocker. `identity` est un SHA-256 hexadécimal (64 caractères),
/// stable d'une lecture à l'autre (`./parse.sdd`, `Exposes`).
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ParsedEntry {
    /// Identité stable : `guid:<id>`, sinon `link:<lien retenu>`, sinon `content:` suivi du
    /// titre, du résumé, du contenu et de la date de publication séparés par un octet nul.
    pub(crate) identity: String,
    /// Titre rendu comme texte, jamais échappé, borné à 1024 octets (`OI-9`, `OI-12`).
    pub(crate) title: Option<String>,
    /// Lien retenu : le premier sans `rel` ou de `rel="alternate"`, sinon le premier ; `http`
    /// ou `https` seulement, 2048 octets au plus ; nuls retirés avant la garde (`OI-9`).
    pub(crate) link: Option<String>,
    /// Nom du premier auteur, borné à 512 octets, nuls retirés (`OI-9`).
    pub(crate) author: Option<String>,
    /// Résumé en HTML sûr : un texte `text/plain` est échappé, les autres types passent par
    /// `ammonia::clean` (réglage par défaut), nuls retirés (`OI-9`).
    pub(crate) summary: Option<String>,
    /// Contenu en HTML sûr : gardé seulement s'il est `text/html` ou `application/xhtml+xml`,
    /// assaini par `ammonia::clean` (réglage par défaut), nuls retirés (`OI-9`).
    pub(crate) content: Option<String>,
    /// Date de publication, si le document en porte une.
    pub(crate) published_at: Option<DateTime<Utc>>,
    /// Date de dernière modification, si le document en porte une.
    pub(crate) updated_at: Option<DateTime<Utc>>,
}

/// Analyse les octets bruts d'un document de flux (`./parse.sdd`, `Exposes`). L'URL du flux sert
/// de base à la résolution des liens relatifs ; l'assainissement est activé ; le générateur
/// d'identifiant de `feed-rs` est neutralisé (il rend la chaîne vide, sinon ses dérivés de lien,
/// titre ou UUID reproposeraient l'entrée à chaque lecture). Un document non reconnu rend
/// `FeedUnavailable` (`002`) ; un flux sans entrée est valide.
pub(crate) fn parse_feed(
    body: &[u8],
    url: &reqwest::Url,
    max_entries: usize,
) -> Result<ParsedFeed, FeedsError> {
    // `./parse.sdd`, `Must` : base = URL du flux (liens relatifs), assainissement activé,
    // générateur d'identifiant neutralisé (`DEC-8` : celui de `feed-rs` dérive du lien et du
    // titre ou tire un UUID, ce qui reproposerait l'entrée à chaque lecture).
    let analyseur = feed_rs::parser::Builder::new()
        .base_uri(Some(url.as_str()))
        .sanitize_content(true)
        .id_generator(|_liens, _titre, _base| String::new())
        .build();
    // Octets bruts tels quels : le jeu de caractères vient du prologue XML (`./parse.sdd`).
    let flux = analyseur
        .parse(std::io::Cursor::new(body))
        .map_err(|_| FeedsError::FeedUnavailable)?;
    let titre = flux
        .title
        .as_ref()
        .map(|t| borner(&rendu_titre(t), MAX_TITLE_BYTES));
    let mut vus: Vec<String> = Vec::new();
    let mut entrees: Vec<ParsedEntry> = Vec::new();
    for entree in &flux.entries {
        if entrees.len() >= max_entries {
            break;
        }
        let entree = convertir(entree);
        if vus.contains(&entree.identity) {
            continue;
        }
        vus.push(entree.identity.clone());
        entrees.push(entree);
    }
    Ok(ParsedFeed {
        title: titre,
        entries: entrees,
    })
}

/// Convertit une entrée `feed-rs` en entrée à stocker (`./parse.sdd`, `Must`) : rendu texte,
/// lien retenu, identité stable, HTML sûr, dates.
fn convertir(entree: &Entry) -> ParsedEntry {
    let title = entree
        .title
        .as_ref()
        .map(|t| borner(&rendu_titre(t), MAX_TITLE_BYTES));
    let link = lien_retenu(&entree.links);
    let author = entree
        .authors
        .first()
        .and_then(|p| p.name.as_ref())
        .map(|n| borner(&retirer_nuls(n), MAX_AUTHOR_BYTES));
    let summary = entree.summary.as_ref().map(rendu_texte);
    let content = entree.content.as_ref().and_then(contenu_sur);
    // Types `jiff` non nommés (passage par les méthodes seules : `feed-rs` ne ré-exporte pas) :
    // conversion par les secondes et nanosecondes depuis l'époque.
    let published_at = entree.published.as_ref().and_then(|instant| {
        let seconde = instant.timestamp().as_second();
        let nanosecondes = u32::try_from(instant.timestamp().subsec_nanosecond()).ok()?;
        DateTime::from_timestamp(seconde, nanosecondes)
    });
    let updated_at = entree.updated.as_ref().and_then(|instant| {
        let seconde = instant.timestamp().as_second();
        let nanosecondes = u32::try_from(instant.timestamp().subsec_nanosecond()).ok()?;
        DateTime::from_timestamp(seconde, nanosecondes)
    });
    let identity = identite(
        &entree.id,
        link.as_deref(),
        title.as_deref().unwrap_or(""),
        summary.as_deref().unwrap_or(""),
        content.as_deref().unwrap_or(""),
        published_at,
    );
    ParsedEntry {
        identity,
        title,
        link,
        author,
        summary,
        content,
        published_at,
        updated_at,
    }
}

/// Rendu d'un titre, de flux ou d'entrée : le texte tel que décodé par l'analyseur, **jamais
/// échappé** — il est destiné à être affiché comme texte (`./parse.sdd`, `Must`, amendement
/// 2026-11-29, DSD `feeds` `OI-12`) —, les caractères `U+0000` retirés (`OI-9`).
fn rendu_titre(texte: &Text) -> String {
    retirer_nuls(&texte.content)
}

/// Rendu d'un résumé : un texte `text/plain` est échappé (il sera affiché comme du HTML sûr) ;
/// les autres types passent par `ammonia::clean` (réglage par défaut), quoi que `feed-rs` ait
/// déjà assaini (`./parse.sdd`, `Must`, amendement 2026-11-30). Les caractères `U+0000` sont
/// retirés avant l'assainissement (`OI-9`).
fn rendu_texte(texte: &Text) -> String {
    let contenu = retirer_nuls(&texte.content);
    if est_texte_brut(texte.content_type.as_str()) {
        echapper(&contenu)
    } else {
        ammonia::clean(&contenu)
    }
}

/// Le type de contenu est-il `text/plain` ? (`./parse.sdd`, `Must`)
fn est_texte_brut(type_contenu: &str) -> bool {
    type_contenu.eq_ignore_ascii_case("text/plain")
}

/// Contenu gardé : `text/html` ou `application/xhtml+xml` seulement, assaini par
/// `ammonia::clean` (réglage par défaut), quoi que `feed-rs` ait déjà assaini (`./parse.sdd`,
/// `Must`, amendement 2026-11-30) ; tout autre type est écarté. Les caractères `U+0000` sont
/// retirés avant l'assainissement (`OI-9`).
fn contenu_sur(contenu: &Content) -> Option<String> {
    let type_contenu = contenu.content_type.as_str();
    let sur = est_contenu_html(type_contenu);
    if sur {
        contenu.body.as_ref().map(|b| ammonia::clean(&retirer_nuls(b)))
    } else {
        None
    }
}

/// Le type de contenu est-il `text/html` ou `application/xhtml+xml` ? (`./parse.sdd`, `Must`)
fn est_contenu_html(type_contenu: &str) -> bool {
    type_contenu.eq_ignore_ascii_case("text/html")
        || type_contenu.eq_ignore_ascii_case("application/xhtml+xml")
}

/// Lien d'une entrée : le premier sans `rel` ou de `rel="alternate"`, sinon le premier ; gardé
/// s'il est `http` ou `https` et tient en 2048 octets (`./parse.sdd`, `Must`). Les caractères
/// `U+0000` sont retirés **avant** la garde : `Url::parse` refuse un hôte portant un nul, et un
/// lien réduit à rien par le retrait ne rend aucune URL (`OI-9`).
fn lien_retenu(liens: &[Link]) -> Option<String> {
    let retenu = liens
        .iter()
        .find(|l| {
            l.rel
                .as_deref()
                .is_none_or(|rel| rel.eq_ignore_ascii_case("alternate"))
        })
        .or_else(|| liens.first())?;
    let retenu = reqwest::Url::parse(&retirer_nuls(&retenu.href)).ok()?;
    let scheme = retenu.scheme();
    if !(scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https")) {
        return None;
    }
    let retenu = retenu.as_str();
    if retenu.len() > MAX_LINK_BYTES {
        return None;
    }
    Some(retenu.to_string())
}

/// Identité stable d'une entrée : SHA-256 hexadécimal de `guid:<id>` si l'identifiant du document
/// est non vide, sinon de `link:<lien retenu>`, sinon de `content:` suivi du titre, du résumé,
/// du contenu et de la date de publication séparés par un octet nul (`./parse.sdd`, `Must`,
/// DSD `feeds` `FR-6`).
fn identite(
    guid: &str,
    link: Option<&str>,
    title: &str,
    summary: &str,
    content: &str,
    published_at: Option<DateTime<Utc>>,
) -> String {
    let source = if !guid.is_empty() {
        format!("guid:{guid}")
    } else if let Some(link) = link {
        format!("link:{link}")
    } else {
        let publie = published_at.map_or_else(String::new, |p| p.to_rfc3339());
        format!("content:{title}\0{summary}\0{content}\0{publie}")
    };
    let empreinte = <sha2::Sha256 as sha2::Digest>::digest(source.as_bytes());
    hex::encode(empreinte)
}

/// Retirer tout caractère `U+0000` d'un champ rendu (`./parse.sdd`, `Must`, amendement
/// 2026-11-29, DSD `feeds` `OI-9`) : PostgreSQL refuse ce caractère et un seul flux qui en
/// porterait couperait les cycles d'interrogation. Le retrait précède les bornes et le calcul
/// de l'identité ; le reste du texte est intact.
fn retirer_nuls(texte: &str) -> String {
    texte.replace('\u{0}', "")
}

/// Échappement HTML des cinq caractères sensibles d'un texte brut (`./parse.sdd`, `Must`).
fn echapper(texte: &str) -> String {
    let mut rendu = String::with_capacity(texte.len());
    for c in texte.chars() {
        match c {
            '&' => rendu.push_str("&amp;"),
            '<' => rendu.push_str("&lt;"),
            '>' => rendu.push_str("&gt;"),
            '"' => rendu.push_str("&quot;"),
            '\'' => rendu.push_str("&#39;"),
            other => rendu.push(other),
        }
    }
    rendu
}

/// Couper `texte` à `max` octets au plus, en reculant à la frontière de caractère précédente
/// (`./parse.sdd`, `Must` : bornes 1024 et 512 sur frontière de caractère).
fn borner(texte: &str, max: usize) -> String {
    if texte.len() <= max {
        return texte.to_string();
    }
    // Un caractère UTF-8 fait au plus 4 octets : la boucle recule d'au plus 3 octets.
    let mut fin = max;
    while !texte.is_char_boundary(fin) {
        fin = fin.saturating_sub(1);
    }
    match texte.get(..fin) {
        Some(coupe) => coupe.to_string(),
        None => String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::FeedsError;
    use super::parse_feed;

    /// URL de flux posée par les tests (`./parse.sdd`, `Exposes`).
    fn url_du_flux() -> reqwest::Url {
        reqwest::Url::parse("https://example.org/feed.xml").expect("URL de test bien formée")
    }

    /// Instant lus dans les documents des tests.
    fn horodatage(texte: &str) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::parse_from_rfc3339(texte)
            .unwrap_or_else(|erreur| panic!("horodatage RFC3339 valide en test : {erreur}"))
            .with_timezone(&chrono::Utc)
    }

    /// Un titre de 2000 octets multi-octets : 1000 fois « é » (deux octets chacun).
    fn titre_de_2000_octets() -> String {
        "é".repeat(1000)
    }

    /// Les six Scenarios vérifient des identités de 64 chiffres hexadécimaux.
    fn identite_est_hexagonante(identite: &str) -> bool {
        identite.len() == 64 && identite.chars().all(|c| c.is_ascii_hexdigit())
    }

    /// Scenario « les trois formats sont lus » : le même contenu rendu en Atom, RSS 2.0 et
    /// JSON Feed donne le même titre de flux, les mêmes titres, liens et dates d'entrée.
    #[test]
    fn scenario_les_trois_formats_sont_lus() {
        let atom = r#"<?xml version="1.0" encoding="utf-8"?>
<feed xmlns="http://www.w3.org/2005/Atom">
  <title>Flux des tests</title>
  <updated>2026-11-01T10:00:00Z</updated>
  <entry>
    <title>Entrée un</title>
    <id>atome-1</id>
    <link href="https://example.org/un"/>
    <updated>2026-11-01T10:00:00Z</updated>
    <published>2026-11-01T10:00:00Z</published>
  </entry>
  <entry>
    <title>Entrée deux</title>
    <id>atome-2</id>
    <link href="https://example.org/deux"/>
    <updated>2026-11-02T11:00:00Z</updated>
    <published>2026-11-02T11:00:00Z</published>
  </entry>
</feed>"#;
        let rss = r#"<?xml version="1.0" encoding="utf-8"?>
<rss version="2.0">
  <channel>
    <title>Flux des tests</title>
    <link>https://example.org</link>
    <description>Un flux de test</description>
    <item>
      <title>Entrée un</title>
      <link>https://example.org/un</link>
      <guid>rss-1</guid>
      <pubDate>Sun, 01 Nov 2026 10:00:00 GMT</pubDate>
    </item>
    <item>
      <title>Entrée deux</title>
      <link>https://example.org/deux</link>
      <guid>rss-2</guid>
      <pubDate>Mon, 02 Nov 2026 11:00:00 GMT</pubDate>
    </item>
  </channel>
</rss>"#;
        let json = r#"{"version":"https://jsonfeed.org/version/1",
 "title":"Flux des tests",
 "items":[
   {"id":"json-1","title":"Entrée un","url":"https://example.org/un","date_published":"2026-11-01T10:00:00Z"},
   {"id":"json-2","title":"Entrée deux","url":"https://example.org/deux","date_published":"2026-11-02T11:00:00Z"}
 ]}"#;
        for (format, corps) in [
            ("atom", atom.as_bytes()),
            ("rss", rss.as_bytes()),
            ("json", json.as_bytes()),
        ] {
            let flux = parse_feed(corps, &url_du_flux(), 10)
                .unwrap_or_else(|erreur| panic!("le {format} est un flux analysable : {erreur}"));
            assert_eq!(
                flux.title.as_deref(),
                Some("Flux des tests"),
                "titre du flux rendu en {format}"
            );
            assert_eq!(flux.entries.len(), 2, "deux entrées en {format}");
            assert_eq!(
                flux.entries[0].title.as_deref(),
                Some("Entrée un"),
                "titre de la première entrée en {format}"
            );
            assert_eq!(
                flux.entries[0].link.as_deref(),
                Some("https://example.org/un"),
                "lien de la première entrée en {format}"
            );
            assert_eq!(
                flux.entries[0].published_at,
                Some(horodatage("2026-11-01T10:00:00Z")),
                "date de la première entrée en {format}"
            );
            assert_eq!(
                flux.entries[1].title.as_deref(),
                Some("Entrée deux"),
                "titre de la seconde entrée en {format}"
            );
            assert_eq!(
                flux.entries[1].link.as_deref(),
                Some("https://example.org/deux"),
                "lien de la seconde entrée en {format}"
            );
            assert_eq!(
                flux.entries[1].published_at,
                Some(horodatage("2026-11-02T11:00:00Z")),
                "date de la seconde entrée en {format}"
            );
        }
    }

    /// Document du scenario « une identité est stable » : une entrée avec identifiant, une à
    /// lien seul, une sans l'un ni l'autre.
    fn document_trois_ancrages() -> &'static [u8] {
        br#"<?xml version="1.0" encoding="utf-8"?>
<feed xmlns="http://www.w3.org/2005/Atom">
  <title>Flux d'ancrage</title>
  <updated>2026-11-01T00:00:00Z</updated>
  <entry>
    <title>Sous identifiant</title>
    <id>guid-ancre</id>
    <link href="https://example.org/ancre"/>
    <updated>2026-11-01T00:00:00Z</updated>
  </entry>
  <entry>
    <title>Sous lien</title>
    <link href="https://example.org/lien-seul"/>
    <updated>2026-11-01T00:00:00Z</updated>
  </entry>
  <entry>
    <title>Sans ancrage</title>
    <summary>Corps fixe</summary>
    <updated>2026-11-01T00:00:00Z</updated>
  </entry>
</feed>"#
    }

    /// Scenario « une identité est stable » : le même document analysé deux fois rend les mêmes
    /// identités (aucun aléa, aucune horloge), et trois entrées distinctes ont trois identités
    /// distinctes de 64 chiffres hexadécimaux.
    #[test]
    fn scenario_une_identite_est_stable() {
        let premiere_lecture = parse_feed(document_trois_ancrages(), &url_du_flux(), 10)
            .expect("le document est un flux analysable");
        let seconde_lecture = parse_feed(document_trois_ancrages(), &url_du_flux(), 10)
            .expect("le document est un flux analysable");
        assert_eq!(premiere_lecture.entries.len(), 3, "trois entrées distinctes");
        for (index, entrees) in premiere_lecture.entries.iter().enumerate() {
            assert!(
                identite_est_hexagonante(&entrees.identity),
                "l'identité {index} est un SHA-256 hexadécimal de 64 caractères : {}",
                entrees.identity
            );
            assert_eq!(
                entrees.identity, seconde_lecture.entries[index].identity,
                "l'identité de l'entrée {index} est stable d'une lecture à l'autre"
            );
        }
        assert_ne!(
            premiere_lecture.entries[0].identity, premiere_lecture.entries[1].identity,
            "l'entrée à identifiant et l'entrée à lien seul ont des identités distinctes"
        );
        assert_ne!(
            premiere_lecture.entries[0].identity, premiere_lecture.entries[2].identity,
            "l'entrée à identifiant et l'entrée sans ancrage ont des identités distinctes"
        );
        assert_ne!(
            premiere_lecture.entries[1].identity, premiere_lecture.entries[2].identity,
            "l'entrée à lien seul et l'entrée sans ancrage ont des identités distinctes"
        );
    }

    /// Les deux versions du scenario « l'identifiant prime, puis le lien » : la version A pose
    /// les titres et liens d'origine, la version B change les titres partout, l'identifiant est
    /// conservé, le lien de la première entrée change et celui de la seconde reste.
    fn document_versions(version: &str, premier_lien: &str, second_lien: &str) -> String {
        format!(
            r#"<?xml version="1.0" encoding="utf-8"?>
<feed xmlns="http://www.w3.org/2005/Atom">
  <title>Flux de prime</title>
  <updated>2026-11-01T00:00:00Z</updated>
  <entry>
    <title>Version {version}</title>
    <id>guid-fixe</id>
    <link href="{premier_lien}"/>
    <updated>2026-11-01T00:00:00Z</updated>
  </entry>
  <entry>
    <title>Version {version}</title>
    <link href="{second_lien}"/>
    <updated>2026-11-01T00:00:00Z</updated>
  </entry>
  <entry>
    <title>Version {version}</title>
    <summary>Corps fixe</summary>
    <updated>2026-11-01T00:00:00Z</updated>
  </entry>
</feed>"#
        )
    }

    /// Scenario « l'identifiant prime, puis le lien » : l'entrée à identifiant dont titre et lien
    /// changent garde son identité ; l'entrée à lien seul dont le titre change garde la sienne ;
    /// l'entrée sans l'un ni l'autre dont le titre change en change.
    #[test]
    fn scenario_l_identifiant_prime_puis_le_lien() {
        let version_a = document_versions("A", "https://example.org/a", "https://example.org/b");
        let version_b = document_versions("B", "https://example.org/z", "https://example.org/b");
        let lecture_a = parse_feed(version_a.as_bytes(), &url_du_flux(), 10).expect("version A analysable");
        let lecture_b = parse_feed(version_b.as_bytes(), &url_du_flux(), 10).expect("version B analysable");
        assert_eq!(lecture_a.entries.len(), 3, "trois entrées par version");
        assert_eq!(
            lecture_a.entries[0].identity, lecture_b.entries[0].identity,
            "l'identifiant prime : changer titre et lien ne change pas l'identité"
        );
        assert_eq!(
            lecture_a.entries[1].identity, lecture_b.entries[1].identity,
            "à défaut d'identifiant le lien prime : changer le titre ne change pas l'identité"
        );
        assert_ne!(
            lecture_a.entries[2].identity, lecture_b.entries[2].identity,
            "sans identifiant ni lien, changer le titre change l'identité"
        );
    }

    /// Scenario « le HTML hostile est neutralisé » : un résumé HTML portant `<script>` et
    /// `onerror=` est assaini, un résumé texte portant `<b>` est échappé, un lien
    /// `javascript:alert(1)` n'est pas retenu.
    #[test]
    fn scenario_le_html_hostile_est_neutralise() {
        let document = r#"<?xml version="1.0" encoding="utf-8"?>
<feed xmlns="http://www.w3.org/2005/Atom">
  <title>Flux hostile</title>
  <updated>2026-11-01T00:00:00Z</updated>
  <entry>
    <title>Résumé hostile</title>
    <id>hostile-1</id>
    <link href="https://example.org/1"/>
    <updated>2026-11-01T00:00:00Z</updated>
    <summary type="html">&lt;script&gt;alert(1)&lt;/script&gt;&lt;img src="x" onerror="alert(1)"/&gt;texte</summary>
  </entry>
  <entry>
    <title>Résumé texte</title>
    <id>hostile-2</id>
    <link href="https://example.org/2"/>
    <updated>2026-11-01T00:00:00Z</updated>
    <summary type="text">&lt;b&gt;gras&lt;/b&gt;</summary>
  </entry>
  <entry>
    <title>Lien hostile</title>
    <id>hostile-3</id>
    <link href="javascript:alert(1)"/>
    <updated>2026-11-01T00:00:00Z</updated>
  </entry>
</feed>"#;
        let flux = parse_feed(document.as_bytes(), &url_du_flux(), 10).expect("le document est analysable");
        assert_eq!(flux.entries.len(), 3, "trois entrées");
        let resume_hostile = flux.entries[0]
            .summary
            .as_deref()
            .expect("le résumé HTML hostile est rendu");
        assert!(
            !resume_hostile.contains("<script"),
            "aucune balise <script> ne doit subsister : {resume_hostile}"
        );
        assert!(
            !resume_hostile.contains("onerror"),
            "aucun gestionnaire onerror= ne doit subsister : {resume_hostile}"
        );
        assert!(
            resume_hostile.contains("texte"),
            "le texte sain du résumé subsiste : {resume_hostile}"
        );
        assert_eq!(
            flux.entries[1].summary.as_deref(),
            Some("&lt;b&gt;gras&lt;/b&gt;"),
            "un résumé texte est échappé, jamais rendu comme du HTML"
        );
        assert_eq!(flux.entries[2].link, None, "un lien javascript: n'est pas retenu");
    }

    /// Scenario « les bornes sont tenues » : cinq entrées dont deux de même identifiant, un
    /// titre de 2000 octets multi-octets, `max_entries` 3 : au plus trois entrées sans doublon,
    /// les premières du document, et un titre valide d'au plus 1024 octets.
    #[test]
    fn scenario_les_bornes_sont_tenues() {
        let document = format!(
            r#"<?xml version="1.0" encoding="utf-8"?>
<rss version="2.0">
  <channel>
    <title>Flux borné</title>
    <item><title>Un</title><link>https://example.org/1</link><guid>dup</guid></item>
    <item><title>Deux</title><link>https://example.org/2</link><guid>deux</guid></item>
    <item><title>Trois</title><link>https://example.org/3</link><guid>dup</guid></item>
    <item><title>{}</title><link>https://example.org/4</link><guid>quatre</guid></item>
    <item><title>Cinq</title><link>https://example.org/5</link><guid>cinq</guid></item>
  </channel>
</rss>"#,
            titre_de_2000_octets()
        );
        let flux = parse_feed(document.as_bytes(), &url_du_flux(), 3).expect("le document est analysable");
        assert!(flux.entries.len() <= 3, "au plus max_entries entrées");
        assert_eq!(flux.entries.len(), 3, "les trois premières places sont tenues");
        assert_eq!(
            flux.entries[0].title.as_deref(),
            Some("Un"),
            "la première entrée du document est rendue première"
        );
        assert_eq!(
            flux.entries[1].title.as_deref(),
            Some("Deux"),
            "l'ordre du document est conservé"
        );
        let troisieme = &flux.entries[2];
        assert_eq!(
            troisieme.title.as_deref(),
            Some("é".repeat(512).as_str()),
            "le titre est coupé à 1024 octets sur une frontière de caractère"
        );
        assert!(troisieme.title.as_ref().is_some_and(|t| t.len() <= 1024));
        assert!(
            !flux.entries[1..]
                .iter()
                .any(|e| e.identity == flux.entries[0].identity),
            "l'identité répétée ne garde que sa première occurrence"
        );
        assert!(
            flux.entries.iter().all(|e| e.title.as_deref() != Some("Trois")),
            "la doublonne d'identifiant est écartée"
        );
    }

    /// Scenario « ce qui n'est pas un flux est refusé » : une page HTML, un JSON quelconque et
    /// des octets vides rendent `002` ; un flux sans entrée est un flux valide et vide.
    #[test]
    fn scenario_ce_qui_n_est_pas_un_flux_est_refuse() {
        let page_html = br#"<!DOCTYPE html>
<html lang="fr"><head><title>Page</title></head><body><p>bonjour</p></body></html>"#;
        let json_quelconque = br#"{"greeting":"hello","count":3}"#;
        let octets_vides: &[u8] = b"";
        for (cas, corps) in [
            ("page HTML", page_html.as_slice()),
            ("JSON quelconque", json_quelconque),
            ("octets vides", octets_vides),
        ] {
            let erreur = parse_feed(corps, &url_du_flux(), 10).expect_err("ce contenu n'est pas un flux");
            assert_eq!(
                erreur,
                FeedsError::FeedUnavailable,
                "le cas « {cas} » rend le code 002"
            );
            assert_eq!(erreur.code(), "MRD-FEEDS-002", "le code attendu est 002");
        }
        let flux_vide = br#"<?xml version="1.0" encoding="utf-8"?>
<feed xmlns="http://www.w3.org/2005/Atom">
  <title>Flux vide</title>
  <updated>2026-11-01T00:00:00Z</updated>
</feed>"#;
        let rendu =
            parse_feed(flux_vide, &url_du_flux(), 10).expect("un flux sans entrée est un flux valide");
        assert_eq!(rendu.title.as_deref(), Some("Flux vide"), "le titre est rendu");
        assert!(rendu.entries.is_empty(), "aucune entrée");
    }

    /// Aucun des champs rendus d'une entrée ne contient `U+0000`.
    fn entree_sans_nul(entree: &super::ParsedEntry, index: usize) {
        for (champ, valeur) in [
            ("titre", &entree.title),
            ("lien", &entree.link),
            ("auteur", &entree.author),
            ("résumé", &entree.summary),
            ("contenu", &entree.content),
        ] {
            assert!(
                valeur.as_ref().is_none_or(|v| !v.contains('\u{0}')),
                "le {champ} de l'entrée {index} ne doit porter aucun U+0000 : {valeur:?}"
            );
        }
    }

    /// Scenario « aucun octet nul ne sort de l'analyse » (amendement 2026-11-29 de
    /// `./parse.sdd`, DSD `feeds` `OI-9`) : un JSON Feed portant `\u0000` dans le titre du
    /// flux, le titre, l'auteur, le résumé, le contenu HTML et l'URL d'une entrée, puis un
    /// Atom portant un octet nul brut dans ses titres. Aucun champ rendu ne contient `U+0000`,
    /// le reste du texte est intact et une seconde analyse rend les mêmes identités.
    #[test]
    fn scenario_aucun_octet_nul_ne_sort_de_l_analyse() {
        // Le nul de l'URL est posé dans l'hôte : `Url::parse` refuse un hôte portant un nul
        // et `feed-rs` rend alors l'href brut, nul inclus — le retrait doit donc avoir lieu
        // avant la garde `http`/`https`, et un lien réduit à rien n'est pas retenu.
        let json = "{\"version\":\"https://jsonfeed.org/version/1\",\
                    \"title\":\"Flux\\u0000 des tests\",\
                    \"items\":[\
{\"id\":\"nul-1\",\"title\":\"Entrée\\u0000 une\",\"author\":{\"name\":\"Alice\\u0000 Martin\"},\
\"summary\":\"Un résumé\\u0000\",\"content_html\":\"<p>ab\\u0000cd</p>\",\
\"url\":\"https://exa\\u0000mple.org/nul\"},\
{\"id\":\"nul-2\",\"url\":\"\\u0000\"}\
                    ]}";
        let flux =
            parse_feed(json.as_bytes(), &url_du_flux(), 10).expect("le JSON Feed est un flux analysable");
        assert_eq!(
            flux.title.as_deref(),
            Some("Flux des tests"),
            "le nul du titre du flux est retiré, le reste est intact"
        );
        assert_eq!(flux.entries.len(), 2, "deux entrées");
        let entree = &flux.entries[0];
        assert_eq!(
            entree.title.as_deref(),
            Some("Entrée une"),
            "le nul du titre de l'entrée est retiré"
        );
        assert_eq!(
            entree.author.as_deref(),
            Some("Alice Martin"),
            "le nul de l'auteur est retiré"
        );
        assert_eq!(
            entree.summary.as_deref(),
            Some("Un résumé"),
            "le nul du résumé est retiré"
        );
        assert_eq!(
            entree.content.as_deref(),
            Some("<p>abcd</p>"),
            "le nul du contenu HTML est retiré, le texte et le balisage sains subsistent"
        );
        assert_eq!(
            entree.link.as_deref(),
            Some("https://example.org/nul"),
            "le nul du lien est retiré avant la garde http/https"
        );
        assert_eq!(
            flux.entries[1].link, None,
            "un lien réduit à rien par le retrait des nuls n'est pas retenu"
        );
        assert!(
            flux.title.as_ref().is_none_or(|t| !t.contains('\u{0}')),
            "le titre du flux ne doit porter aucun U+0000"
        );
        for (index, entree) in flux.entries.iter().enumerate() {
            entree_sans_nul(entree, index);
        }
        let seconde =
            parse_feed(json.as_bytes(), &url_du_flux(), 10).expect("la seconde analyse du JSON Feed aboutit");
        assert_eq!(flux, seconde, "une seconde analyse rend les mêmes identités");

        // Un octet nul brut dans les titres d'un Atom : le nul est retiré, le reste intact.
        let atom = "<?xml version=\"1.0\" encoding=\"utf-8\"?>\n\
                    <feed xmlns=\"http://www.w3.org/2005/Atom\">\n  \
                    <title>Flux\u{0} atome</title>\n  \
                    <updated>2026-11-01T00:00:00Z</updated>\n  \
                    <entry>\n    \
                    <title>Entrée\u{0} deux</title>\n    <id>atome-nul</id>\n    \
                    <updated>2026-11-01T00:00:00Z</updated>\n  </entry>\n</feed>";
        let flux = parse_feed(atom.as_bytes(), &url_du_flux(), 10).expect("l'Atom est un flux analysable");
        assert_eq!(
            flux.title.as_deref(),
            Some("Flux atome"),
            "le nul brut du titre du flux est retiré"
        );
        assert_eq!(
            flux.entries[0].title.as_deref(),
            Some("Entrée deux"),
            "le nul brut du titre de l'entrée est retiré"
        );
        assert!(
            flux.title.as_ref().is_none_or(|t| !t.contains('\u{0}')),
            "le titre du flux ne doit porter aucun U+0000"
        );
        for (index, entree) in flux.entries.iter().enumerate() {
            entree_sans_nul(entree, index);
        }
        let seconde =
            parse_feed(atom.as_bytes(), &url_du_flux(), 10).expect("la seconde analyse de l'Atom aboutit");
        assert_eq!(flux, seconde, "une seconde analyse rend les mêmes identités");
    }

    /// Scenario « un titre reste du texte » (amendement 2026-11-29 de `./parse.sdd`, DSD
    /// `feeds` `OI-12`) : un Atom et un RSS dont le titre du flux et d'une entrée valent
    /// `L'été & <la> "mer"` une fois décodés, et un résumé texte identique. Les titres valent
    /// exactement ce texte — jamais échappés —, le résumé est échappé.
    #[test]
    fn scenario_un_titre_reste_du_texte() {
        let titre_attendu = "L'été & <la> \"mer\"";
        let resume_attendu = "L&#39;été &amp; &lt;la&gt; &quot;mer&quot;";
        // En XML, `<` ne peut apparaître brut : le document écrit la valeur échappée, que
        // l'analyseur décode pour donner `L'été & <la> "mer"`.
        let titre_ecrit = "L'été &amp; &lt;la&gt; \"mer\"";
        let atom = format!(
            "<?xml version=\"1.0\" encoding=\"utf-8\"?>\n\
             <feed xmlns=\"http://www.w3.org/2005/Atom\">\n  <title>{titre_ecrit}</title>\n\
             \x20 <updated>2026-11-01T00:00:00Z</updated>\n  <entry>\n    \
             <title>{titre_ecrit}</title>\n    <id>texte-1</id>\n    \
             <updated>2026-11-01T00:00:00Z</updated>\n    \
             <summary type=\"text\">{titre_ecrit}</summary>\n  </entry>\n</feed>"
        );
        let flux = parse_feed(atom.as_bytes(), &url_du_flux(), 10).expect("l'Atom est un flux analysable");
        assert_eq!(
            flux.title.as_deref(),
            Some(titre_attendu),
            "le titre du flux est du texte, jamais échappé"
        );
        assert_eq!(
            flux.entries[0].title.as_deref(),
            Some(titre_attendu),
            "le titre de l'entrée est du texte, jamais échappé"
        );
        assert_eq!(
            flux.entries[0].summary.as_deref(),
            Some(resume_attendu),
            "un résumé text/plain reste échappé"
        );

        // RSS 1.0 : le `description` d'un item y est rendu comme un texte brut, la règle du
        // résumé échappé y a donc cours ; le titre y suit le même chemin texte que l'Atom.
        // (En RSS 2.0, `feed-rs` traite `description` comme du HTML — l'échappement d'un
        // résumé texte n'y est pas observable.)
        let rss = format!(
            "<?xml version=\"1.0\" encoding=\"utf-8\"?>\n\
             <rdf:RDF xmlns:rdf=\"http://www.w3.org/1999/02/22-rdf-syntax-ns#\"\n\
             \x20         xmlns=\"http://purl.org/rss/1.0/\">\n  \
             <channel rdf:about=\"https://example.org\">\n    <title>{titre_ecrit}</title>\n    \
             <link>https://example.org</link>\n    <description>Un flux de test</description>\n  \
             </channel>\n  \
             <item rdf:about=\"https://example.org/1\">\n    \
             <title>{titre_ecrit}</title>\n    <link>https://example.org/1</link>\n    \
             <description>{titre_ecrit}</description>\n  </item>\n</rdf:RDF>"
        );
        let flux = parse_feed(rss.as_bytes(), &url_du_flux(), 10).expect("le RSS est un flux analysable");
        assert_eq!(
            flux.title.as_deref(),
            Some(titre_attendu),
            "le titre du flux est du texte, jamais échappé"
        );
        assert_eq!(
            flux.entries[0].title.as_deref(),
            Some(titre_attendu),
            "le titre de l'entrée est du texte, jamais échappé"
        );
        assert_eq!(
            flux.entries[0].summary.as_deref(),
            Some(resume_attendu),
            "un résumé texte reste échappé"
        );
    }

    /// Scenario « un type écrit autrement n'échappe pas à l'assainissement » (amendement
    /// 2026-11-30 de `./parse.sdd`, DSD `feeds` `DEC-8`) : un Atom dont trois entrées déclarent
    /// leur contenu `TEXT/HTML`, `Text/Html` et `APPLICATION/XHTML+XML`, chacun portant,
    /// échappés, un paragraphe `<p>sain</p>`, un `<script>` et une image à `onerror=`. Chaque
    /// contenu est rendu, garde `<p>sain</p>` et ne porte ni `<script` ni `onerror`.
    #[test]
    fn scenario_un_type_ecrit_autrement_n_echappe_pas_a_l_assainissement() {
        let corps = "&lt;p&gt;sain&lt;/p&gt;&lt;script&gt;alert(1)&lt;/script&gt;&lt;img src=\"x\" onerror=\"alert(1)\"/&gt;";
        let document = format!(
            "<?xml version=\"1.0\" encoding=\"utf-8\"?>\n\
             <feed xmlns=\"http://www.w3.org/2005/Atom\">\n  \
             <title>Flux de types</title>\n  \
             <updated>2026-11-01T00:00:00Z</updated>\n  \
             <entry>\n    <title>Type majuscule</title>\n    <id>type-1</id>\n    \
             <updated>2026-11-01T00:00:00Z</updated>\n    \
             <content type=\"TEXT/HTML\">{corps}</content>\n  </entry>\n  \
             <entry>\n    <title>Type mixte</title>\n    <id>type-2</id>\n    \
             <updated>2026-11-01T00:00:00Z</updated>\n    \
             <content type=\"Text/Html\">{corps}</content>\n  </entry>\n  \
             <entry>\n    <title>Type xhtml</title>\n    <id>type-3</id>\n    \
             <updated>2026-11-01T00:00:00Z</updated>\n    \
             <content type=\"APPLICATION/XHTML+XML\">{corps}</content>\n  </entry>\n</feed>"
        );
        let flux = parse_feed(document.as_bytes(), &url_du_flux(), 10).expect("le document est analysable");
        assert_eq!(flux.entries.len(), 3, "trois entrées");
        for (index, entree) in flux.entries.iter().enumerate() {
            let contenu = entree
                .content
                .as_deref()
                .unwrap_or_else(|| panic!("le contenu de l'entrée {index} est rendu"));
            assert!(
                contenu.contains("<p>sain</p>"),
                "le contenu de l'entrée {index} garde <p>sain</p> : {contenu}"
            );
            assert!(
                !contenu.contains("<script"),
                "le contenu de l'entrée {index} ne porte ni <script : {contenu}"
            );
            assert!(
                !contenu.contains("onerror"),
                "le contenu de l'entrée {index} ne porte ni onerror : {contenu}"
            );
        }
    }
}
