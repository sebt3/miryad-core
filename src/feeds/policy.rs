//! Règles pures de la garde réseau des flux (`./policy.sdd`, DSD `miryad-core/feeds`
//! `FR-5`, `FR-10`, `DEC-2`, `DEC-6`) : URL acceptable, adresse joignable, plafonds, et ce que
//! l'environnement remplace. Aucune entrée-sortie ; `./fetch.rs` (case F6) les applique.

use std::collections::BTreeSet;
use std::ffi::OsString;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use crate::feeds::error::FeedsError;

/// Type des plages autorisées et refusées : ré-exporté pour que l'hôte construise ses listes
/// sans déclarer la dépendance `ipnet` lui-même (`./policy.sdd`, `Exposes`).
pub use ipnet::IpNet;

/// Variable d'environnement : plages dont une adresse autorise la connexion (`FR-10`).
const VAR_ALLOWED_CIDRS: &str = "MIRYAD_FEEDS_ALLOWED_CIDRS";
/// Variable d'environnement : hôtes dont l'adresse autorise la connexion (`FR-10`).
const VAR_ALLOWED_HOSTS: &str = "MIRYAD_FEEDS_ALLOWED_HOSTS";
/// Variable d'environnement : plages dont une adresse refuse la connexion (`FR-10`).
const VAR_DENIED_CIDRS: &str = "MIRYAD_FEEDS_DENIED_CIDRS";
/// Variable d'environnement : plafond de taille d'un corps en octets (`FR-10`).
const VAR_MAX_BYTES: &str = "MIRYAD_FEEDS_MAX_BYTES";
/// Variable d'environnement : échéance d'une récupération en secondes (`FR-10`).
const VAR_TIMEOUT_SECS: &str = "MIRYAD_FEEDS_TIMEOUT_SECS";
/// Variable d'environnement : nombre maximal de redirections suivies (`FR-10`).
const VAR_MAX_REDIRECTS: &str = "MIRYAD_FEEDS_MAX_REDIRECTS";

/// Adresses IPv4 **non publiques** (`./policy.sdd`, `Must`) : une adresse hors de ces quinze
/// plages est publique en IPv4. Chaque entrée est (adresse de base, longueur de préfixe) :
/// cette adresse · "this host on this network" · · `RFC 1918` privé · partage de contexte
/// opérateur (`RFC 6598`) · loopback · lien et métadonnées cloud · `RFC 1918` privé · ce réseau
/// et réseaux de transit IETF · documentation (`RFC 5737`) · relais 6to4 (`RFC 3068`) ·
/// `RFC 1918` privé · essais de débit (`RFC 2544`) · documentation · documentation · multicast ·
/// réservé et futur.
const NON_PUBLIC_V4: [(Ipv4Addr, u8); 15] = [
    (Ipv4Addr::UNSPECIFIED, 8),
    (Ipv4Addr::new(10, 0, 0, 0), 8),
    (Ipv4Addr::new(100, 64, 0, 0), 10),
    (Ipv4Addr::new(127, 0, 0, 0), 8),
    (Ipv4Addr::new(169, 254, 0, 0), 16),
    (Ipv4Addr::new(172, 16, 0, 0), 12),
    (Ipv4Addr::new(192, 0, 0, 0), 24),
    (Ipv4Addr::new(192, 0, 2, 0), 24),
    (Ipv4Addr::new(192, 88, 99, 0), 24),
    (Ipv4Addr::new(192, 168, 0, 0), 16),
    (Ipv4Addr::new(198, 18, 0, 0), 15),
    (Ipv4Addr::new(198, 51, 100, 0), 24),
    (Ipv4Addr::new(203, 0, 113, 0), 24),
    (Ipv4Addr::new(224, 0, 0, 0), 4),
    (Ipv4Addr::new(240, 0, 0, 0), 4),
];

/// Le `2000::/3` global, d'où sont retirés les préfixes ci-dessous (`./policy.sdd`, `Must`).
const PUBLIC_V6_BASE: (Ipv6Addr, u8) = (Ipv6Addr::new(0x2000, 0, 0, 0, 0, 0, 0, 0), 3);
/// Préfixes IPv6 retirés du global : `2001::/32` (attributions IETF), `2001:db8::/32`
/// (documentation) et `3fff::/20`.
const NON_PUBLIC_V6_IN_GLOBAL: [(Ipv6Addr, u8); 3] = [
    (Ipv6Addr::new(0x2001, 0, 0, 0, 0, 0, 0, 0), 32),
    (Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 0), 32),
    (Ipv6Addr::new(0x3fff, 0, 0, 0, 0, 0, 0, 0), 20),
];
/// Préfixe bien connu IPv6-vers-IPv4 (`RFC 6052`) : l'IPv4 embarquée est dans les quatre
/// derniers octets.
const WELL_KNOWN_V6: (Ipv6Addr, u8) = (Ipv6Addr::new(0x0064, 0xff9b, 0, 0, 0, 0, 0, 0), 96);
/// 6to4 (`RFC 3056`) : l'IPv4 embarquée est dans les octets 2..6.
const SIX_TO_FOUR: (Ipv6Addr, u8) = (Ipv6Addr::new(0x2002, 0, 0, 0, 0, 0, 0, 0), 16);

/// Politique réseau du module `feeds` : listes d'autorisation et d'interdiction, plafonds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedsNetPolicy {
    /// Plages dont une adresse autorise la connexion (étape 3 de `address_allowed`).
    pub allowed_cidrs: Vec<IpNet>,
    /// Hôtes dont l'adresse autorise la connexion (étape 2 de `address_allowed`).
    pub allowed_hosts: BTreeSet<String>,
    /// Plages dont une adresse refuse la connexion, avant toute autorisation (étape 1).
    pub denied_cidrs: Vec<IpNet>,
    /// Plafond de taille d'un corps, en octets.
    pub max_bytes: usize,
    /// Échéance d'une récupération, en secondes.
    pub timeout_secs: u64,
    /// Redirections suivies au plus par récupération.
    pub max_redirects: u8,
}

impl Default for FeedsNetPolicy {
    fn default() -> Self {
        Self {
            allowed_cidrs: Vec::new(),
            allowed_hosts: BTreeSet::new(),
            denied_cidrs: Vec::new(),
            max_bytes: 2_097_152,
            timeout_secs: 10,
            max_redirects: 3,
        }
    }
}

impl FeedsNetPolicy {
    /// Applique les variables `MIRYAD_FEEDS_{ALLOWED_CIDRS,ALLOWED_HOSTS,DENIED_CIDRS,MAX_BYTES,TIMEOUT_SECS,MAX_REDIRECTS}`
    /// au montage reçu, puis valide l'ensemble (`FR-10`, `DEC-6` : une variable posée
    /// **remplace** la valeur reçue ; absente, la valeur reçue reste ; une liste posée vide ou
    /// blanche vide la liste). `lookup` est le seul accès à l'environnement : la fonction ne
    /// lit jamais l'environnement du processus (`./policy.sdd`, `Must not`).
    ///
    /// # Errors
    ///
    /// Rend `FeedsError::InvalidConfig(<nom>)` — jamais la valeur — pour une variable non
    /// Unicode, un élément de liste vide ou illisible, un entier illisible, ou une valeur hors
    /// des bornes (`max_bytes` `1..=16_777_216`, `timeout_secs` `1..=300`, `max_redirects`
    /// au plus `10`, hôtes non vides sans `/` ni espace).
    pub fn with_env(mut self, lookup: impl Fn(&str) -> Option<OsString>) -> Result<Self, FeedsError> {
        if let Some(raw) = lookup(VAR_ALLOWED_CIDRS) {
            self.allowed_cidrs = parse_cidrs(&raw, VAR_ALLOWED_CIDRS)?;
        }
        if let Some(raw) = lookup(VAR_ALLOWED_HOSTS) {
            self.allowed_hosts = parse_hosts(&raw, VAR_ALLOWED_HOSTS)?;
        }
        if let Some(raw) = lookup(VAR_DENIED_CIDRS) {
            self.denied_cidrs = parse_cidrs(&raw, VAR_DENIED_CIDRS)?;
        }
        if let Some(raw) = lookup(VAR_MAX_BYTES) {
            self.max_bytes = parse_uint(&raw, VAR_MAX_BYTES)?;
        }
        if let Some(raw) = lookup(VAR_TIMEOUT_SECS) {
            self.timeout_secs = parse_uint(&raw, VAR_TIMEOUT_SECS)?;
        }
        if let Some(raw) = lookup(VAR_MAX_REDIRECTS) {
            self.max_redirects = parse_uint(&raw, VAR_MAX_REDIRECTS)?;
        }
        self.validate()?;
        Ok(self)
    }

    /// Bornes communes après application de l'environnement (`./policy.sdd`, `Must`).
    fn validate(&self) -> Result<(), FeedsError> {
        if !(1..=16_777_216).contains(&self.max_bytes) {
            return Err(FeedsError::InvalidConfig(VAR_MAX_BYTES));
        }
        if !(1..=300).contains(&self.timeout_secs) {
            return Err(FeedsError::InvalidConfig(VAR_TIMEOUT_SECS));
        }
        if self.max_redirects > 10 {
            return Err(FeedsError::InvalidConfig(VAR_MAX_REDIRECTS));
        }
        if self
            .allowed_hosts
            .iter()
            .any(|host| host.is_empty() || host.contains('/') || host.contains(' '))
        {
            return Err(FeedsError::InvalidConfig(VAR_ALLOWED_HOSTS));
        }
        Ok(())
    }
}

/// Liste de plages `CIDR` séparées par des virgules (espaces ignorés) ; posée vide ou blanche,
/// liste vide ; élément vide ou illisible, ou valeur non Unicode : `InvalidConfig(name)`.
fn parse_cidrs(raw: &OsString, name: &'static str) -> Result<Vec<IpNet>, FeedsError> {
    let items = parse_list(raw, name)?;
    items
        .iter()
        .map(|item| item.parse::<IpNet>().map_err(|_| FeedsError::InvalidConfig(name)))
        .collect()
}

/// Liste d'hôtes séparés par des virgules, stockée en minuscules ; posée vide ou blanche,
/// liste vide ; élément vide, avec `/` ou espace, ou valeur non Unicode : `InvalidConfig(name)`.
fn parse_hosts(raw: &OsString, name: &'static str) -> Result<BTreeSet<String>, FeedsError> {
    let items = parse_list(raw, name)?;
    items
        .iter()
        .map(|item| {
            if item.contains('/') || item.contains(' ') {
                return Err(FeedsError::InvalidConfig(name));
            }
            Ok(item.to_ascii_lowercase())
        })
        .collect()
}

/// Éléments d'une liste posée, vides retirés autour de la valeur comme des éléments ; la valeur
/// entière vide ou blanche rend une liste vide, un élément vide rend `InvalidConfig(name)`.
fn parse_list(raw: &OsString, name: &'static str) -> Result<Vec<String>, FeedsError> {
    let text = raw.to_str().ok_or(FeedsError::InvalidConfig(name))?.trim();
    if text.is_empty() {
        return Ok(Vec::new());
    }
    text.split(',')
        .map(|item| {
            let item = item.trim();
            if item.is_empty() {
                return Err(FeedsError::InvalidConfig(name));
            }
            Ok(item.to_string())
        })
        .collect()
}

/// Entier décimal posé ; non Unicode ou illisible : `InvalidConfig(name)`.
fn parse_uint<T: std::str::FromStr>(raw: &OsString, name: &'static str) -> Result<T, FeedsError> {
    raw.to_str()
        .ok_or(FeedsError::InvalidConfig(name))?
        .trim()
        .parse::<T>()
        .map_err(|_| FeedsError::InvalidConfig(name))
}

/// Normalise une URL de flux (`./policy.sdd`, `Must`) : schéma `http` ou `https`, hôte présent,
/// ni nom d'utilisateur ni mot de passe, forme normalisée de 2048 octets au plus ; le fragment
/// est retiré, le chemin et la requête intacts.
// allow(dead_code) — appelant : ./fetch.rs (case F6, ./fetch.sdd) ; sans appelant avant cette
// case.
#[allow(dead_code)]
pub(crate) fn normalize_url(raw: &str) -> Result<reqwest::Url, FeedsError> {
    let mut url = reqwest::Url::parse(raw).map_err(|_| FeedsError::InvalidUrl)?;
    let scheme = url.scheme();
    if scheme != "http" && scheme != "https" {
        return Err(FeedsError::InvalidUrl);
    }
    if url.host_str().is_none_or(str::is_empty) {
        return Err(FeedsError::InvalidUrl);
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(FeedsError::InvalidUrl);
    }
    url.set_fragment(None);
    if url.as_str().len() > 2048 {
        return Err(FeedsError::InvalidUrl);
    }
    Ok(url)
}

/// Juge une adresse résolue sous une politique (`./policy.sdd`, `Must`), dans l'ordre :
/// (1) dans `denied_cidrs` → faux ; (2) hôte (minuscules) dans `allowed_hosts` → vrai ;
/// (3) dans `allowed_cidrs` → vrai ; (4) sinon vrai si et seulement si l'adresse est publique.
/// Une adresse IPv4 portée par `::ffff:0:0/96` est d'abord ramenée à l'IPv4, pour les quatre
/// étapes. Les formes `64:ff9b::/96` et `2002::/16` ne sont **pas** ramenées aux étapes 1 à 3 :
/// leur IPv4 embarquée n'intervient qu'à l'étape 4, pour le seul verdict de publicité.
// allow(dead_code) — appelant : ./fetch.rs (case F6, ./fetch.sdd) ; sans appelant avant cette
// case.
#[allow(dead_code)]
pub(crate) fn address_allowed(policy: &FeedsNetPolicy, host: &str, address: IpAddr) -> bool {
    let address = collapse_mapped(address);
    // 1 — deny l'emporte sur toute autorisation.
    if policy.denied_cidrs.iter().any(|denied| denied.contains(&address)) {
        return false;
    }
    // 2 — l'hôte, comparé en minuscules.
    if policy
        .allowed_hosts
        .iter()
        .any(|allowed| allowed.eq_ignore_ascii_case(host))
    {
        return true;
    }
    // 3 — plage autorisée.
    if policy
        .allowed_cidrs
        .iter()
        .any(|allowed| allowed.contains(&address))
    {
        return true;
    }
    // 4 — publicité par défaut.
    match address {
        IpAddr::V4(v4) => is_public_v4(v4),
        IpAddr::V6(v6) => is_public_v6(v6),
    }
}

/// Ramène une adresse IPv4 portée par `::ffff:0:0/96` à sa forme IPv4 (`./policy.sdd`, `Must`,
/// pour les quatre étapes) ; les autres adresses restent telles quelles.
fn collapse_mapped(address: IpAddr) -> IpAddr {
    if let IpAddr::V6(v6) = address {
        return v6.to_ipv4_mapped().map_or(address, IpAddr::V4);
    }
    address
}

/// L'adresse est-elle dans le préfixe IPv4 ?
fn in_prefix_v4(address: Ipv4Addr, prefix: (Ipv4Addr, u8)) -> bool {
    let (base_addr, length) = prefix;
    let bits = u32::from(address);
    let base = u32::from(base_addr);
    match u32::BITS.checked_sub(u32::from(length)) {
        Some(shift) => (bits >> shift) == (base >> shift),
        None => false,
    }
}

/// L'adresse est-elle dans le préfixe IPv6 ?
fn in_prefix_v6(address: Ipv6Addr, prefix: (Ipv6Addr, u8)) -> bool {
    let (base_addr, length) = prefix;
    let bits = u128::from(address);
    let base = u128::from(base_addr);
    match u128::BITS.checked_sub(u32::from(length)) {
        Some(shift) => (bits >> shift) == (base >> shift),
        None => false,
    }
}

/// Publique en IPv4 : hors des quinze plages non publiques (`./policy.sdd`, `Must`).
fn is_public_v4(address: Ipv4Addr) -> bool {
    !NON_PUBLIC_V4.iter().any(|prefix| in_prefix_v4(address, *prefix))
}

/// Publique en IPv6 (`./policy.sdd`, `Must`) : dans le `2000::/3` hors de ses retraits ; une
/// adresse de `64:ff9b::/96` ou de `2002::/16` prend le verdict de l'IPv4 qu'elle embarque ;
/// tout le reste est non public.
fn is_public_v6(address: Ipv6Addr) -> bool {
    let octets = address.octets();
    if in_prefix_v6(address, WELL_KNOWN_V6) {
        return embedded_ipv4(&octets, 12).is_some_and(is_public_v4);
    }
    if in_prefix_v6(address, SIX_TO_FOUR) {
        return embedded_ipv4(&octets, 2).is_some_and(is_public_v4);
    }
    in_prefix_v6(address, PUBLIC_V6_BASE)
        && !NON_PUBLIC_V6_IN_GLOBAL
            .iter()
            .any(|prefix| in_prefix_v6(address, *prefix))
}

/// L'IPv4 embarquée à `start` dans les octets d'une adresse IPv6.
fn embedded_ipv4(octets: &[u8; 16], start: usize) -> Option<Ipv4Addr> {
    let end = start.checked_add(4)?;
    match octets.get(start..end)? {
        [a, b, c, d] => Some(Ipv4Addr::new(*a, *b, *c, *d)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::FeedsNetPolicy;
    use super::IpNet;
    use super::address_allowed;
    use super::normalize_url;
    use crate::feeds::error::FeedsError;
    use std::ffi::OsStr;
    use std::ffi::OsString;
    use std::net::IpAddr;
    use std::os::unix::ffi::OsStringExt;

    /// Une adresse `IpAddr` depuis sa texte ; panique uniquement sous `cfg(test)`, harnais
    /// exempté (`src/lib.rs`).
    fn ip(text: &str) -> IpAddr {
        text.parse::<IpAddr>()
            .unwrap_or_else(|_| panic!("{text} doit être une adresse IP valide"))
    }

    /// Une plage `IpNet` depuis sa texte (tests seulement).
    fn net(text: &str) -> IpNet {
        text.parse::<IpNet>()
            .unwrap_or_else(|_| panic!("{text} doit être une plage CIDR valide"))
    }

    /// Une fermeture de consultation d'environnement factice : rend `Some` pour les noms posés,
    /// `None` sinon. Jamais l'environnement du processus (`./policy.sdd`, `Must not`).
    fn env_of(pairs: &[(&'static str, &'static str)]) -> impl Fn(&str) -> Option<OsString> {
        move |name| {
            pairs
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| OsString::from(*value))
        }
    }

    /// Scenario « le défaut est strict » : `FeedsNetPolicy::default()` refuse une adresse de
    /// chacune des quinze plages non publiques IPv4 et des plages non publiques IPv6 (loopback,
    /// link-local, ULA, `2001::/32`, `2001:db8::/32`, `3fff::/20`), et accepte `93.184.215.14`
    /// et `2606:2800:21f:cb07::1`.
    #[test]
    fn scenario_le_defaut_est_strict() {
        let policy = FeedsNetPolicy::default();
        let refused: &[&str] = &[
            // Les quinze plages non publiques IPv4, une adresse chacune.
            "0.0.0.0",
            "10.0.0.1",
            "100.64.0.1",
            "127.0.0.1",
            "169.254.169.254",
            "172.16.5.5",
            "192.0.0.1",
            "192.0.2.1",
            "192.88.99.1",
            "192.168.5.5",
            "198.18.0.1",
            "198.51.100.1",
            "203.0.113.1",
            "224.0.0.1",
            "240.0.0.1",
            // IPv6 non public : loopback, link-local, ULA (`fc00::/7`), `2001::/32`,
            // `2001:db8::/32`, `3fff::/20` — hors du `2000::/3` public ou retirés de lui.
            "::1",
            "fe80::1",
            "fc00::1",
            "fd12:3456:7890:abcd::1",
            "2001::1",
            "2001:db8::1",
            "3fff:1::1",
        ];
        for text in refused {
            assert!(
                !address_allowed(&policy, "", ip(text)),
                "{text} (non publique) doit être refusée par le défaut"
            );
        }
        for text in ["93.184.215.14", "2606:2800:21f:cb07::1"] {
            assert!(
                address_allowed(&policy, "", ip(text)),
                "{text} (publique) doit être acceptée par le défaut"
            );
        }
    }

    /// Scenario « les formes IPv6 d'une IPv4 privée ne contournent rien » :
    /// `::ffff:127.0.0.1` (IPv4-mapped), `64:ff9b::a9fe:a9fe` (`169.254.169.254` dans le
    /// well-known prefix) et `2002:0a00:0001::` (`10.0.0.1` en 6to4) sont refusées ;
    /// `64:ff9b::5db8:d70e` (`93.184.215.14`) est acceptée.
    #[test]
    fn scenario_les_formes_ipv6_d_une_ipv4_privee_ne_contournent_rien() {
        let policy = FeedsNetPolicy::default();
        for text in ["::ffff:127.0.0.1", "64:ff9b::a9fe:a9fe", "2002:0a00:0001::"] {
            assert!(
                !address_allowed(&policy, "", ip(text)),
                "{text} embarque une IPv4 privée et doit être refusée"
            );
        }
        assert!(
            address_allowed(&policy, "", ip("64:ff9b::5db8:d70e")),
            "64:ff9b::5db8:d70e embarque 93.184.215.14, publique, et doit être acceptée"
        );
    }

    /// Scenario « autoriser et interdire ont un ordre » : avec `allowed_cidrs`
    /// `10.0.0.0/8`, `allowed_hosts` `intra.test` et `denied_cidrs` `10.9.0.0/16` et
    /// `93.184.215.0/24`, les verdicts sont vrai, vrai (`INTRA.test` comparé en minuscules),
    /// faux, faux (`10.9.0.1` refusé PAR deny malgré l'hôte), faux.
    #[test]
    fn scenario_autoriser_et_interdire_ont_un_ordre() {
        let policy = FeedsNetPolicy {
            allowed_cidrs: vec![net("10.0.0.0/8")],
            allowed_hosts: std::collections::BTreeSet::from(["intra.test".to_string()]),
            denied_cidrs: vec![net("10.9.0.0/16"), net("93.184.215.0/24")],
            ..Default::default()
        };
        // Étape 3 : dans allowed_cidrs → vrai.
        assert!(
            address_allowed(&policy, "", ip("10.1.2.3")),
            "10.1.2.3 est dans allowed_cidrs"
        );
        // Étape 2 : l'hôte, comparé en minuscules → vrai, même non listé côté plages.
        assert!(
            address_allowed(&policy, "INTRA.test", ip("192.168.1.1")),
            "INTRA.test comparé en minuscules doit matcher intra.test"
        );
        // Hors deny, hors host, hors cidr, non publique → faux.
        assert!(
            !address_allowed(&policy, "other.test", ip("192.168.1.1")),
            "192.168.1.1 pour un autre hôte est non publique"
        );
        // Étape 1 : deny l'emporte sur l'hôte autorisé.
        assert!(
            !address_allowed(&policy, "intra.test", ip("10.9.0.1")),
            "10.9.0.1 est refusé PAR deny malgré l'hôte autorisé"
        );
        // Étape 1 : deny l'emporte sur la publicité.
        assert!(
            !address_allowed(&policy, "", ip("93.184.215.14")),
            "93.184.215.14 est dans denied_cidrs"
        );
    }

    /// Scenario « l'environnement remplace le montage » : un montage autorisant
    /// `10.0.0.0/8` avec `max_bytes` 1000, puis `MIRYAD_FEEDS_ALLOWED_CIDRS=""` et
    /// `MIRYAD_FEEDS_TIMEOUT_SECS="30"` posés → liste autorisée vide, délai 30, `max_bytes`
    /// reste 1000 (variable absente : la valeur reçue garde).
    #[test]
    fn scenario_l_environnement_remplace_le_montage() {
        let mounted = FeedsNetPolicy {
            allowed_cidrs: vec![net("10.0.0.0/8")],
            max_bytes: 1000,
            ..Default::default()
        };
        let vars: &[(&'static str, &'static str)] = &[
            ("MIRYAD_FEEDS_ALLOWED_CIDRS", ""),
            ("MIRYAD_FEEDS_TIMEOUT_SECS", "30"),
        ];
        let policy = mounted
            .with_env(env_of(vars))
            .expect("ces variables sont lisibles");
        assert!(
            policy.allowed_cidrs.is_empty(),
            "une liste posée vide doit vider la liste reçue"
        );
        assert_eq!(
            policy.timeout_secs, 30,
            "une variable posée doit remplacer la valeur reçue"
        );
        assert_eq!(
            policy.max_bytes, 1000,
            "une variable absente doit laisser la valeur reçue"
        );
    }

    /// Une variable posée est refusée avec `InvalidConfig` nommant la variable, et sa valeur
    /// n'apparaît nulle part dans le message.
    fn refused(name: &'static str, value: &OsStr, leak: &str) {
        let value = value.to_os_string();
        let result =
            FeedsNetPolicy::default().with_env(|n| if n == name { Some(value.clone()) } else { None });
        match &result {
            Err(FeedsError::InvalidConfig(carried)) => {
                assert_eq!(*carried, name, "l'erreur doit nommer la variable fautive");
            }
            other => panic!("{name} doit rendre InvalidConfig, obtenu {other:?}"),
        }
        let rendered = result.unwrap_err().to_string();
        assert!(
            rendered.starts_with("MRD-FEEDS-004: "),
            "le code attendu est MRD-FEEDS-004 : {rendered}"
        );
        assert!(
            !rendered.contains(leak),
            "la valeur de la variable ne doit pas fuir dans le message : {rendered}"
        );
    }

    /// Scenario « une variable illisible est refusée » : `MAX_BYTES=abc`, `MAX_BYTES=0`,
    /// `ALLOWED_CIDRS="10.0.0.0/8,,"`, `DENIED_CIDRS=secret`, `ALLOWED_HOSTS=a/b` et une valeur
    /// non Unicode rendent chacun `InvalidConfig` nommant la variable, sans sa valeur.
    #[test]
    fn scenario_une_variable_illisible_est_refusee() {
        refused("MIRYAD_FEEDS_MAX_BYTES", OsStr::new("abc"), "abc");
        refused("MIRYAD_FEEDS_MAX_BYTES", OsStr::new("0"), "=0");
        refused(
            "MIRYAD_FEEDS_ALLOWED_CIDRS",
            OsStr::new("10.0.0.0/8,,"),
            "10.0.0.0",
        );
        refused("MIRYAD_FEEDS_DENIED_CIDRS", OsStr::new("secret"), "secret");
        refused("MIRYAD_FEEDS_ALLOWED_HOSTS", OsStr::new("a/b"), "a/b");
        // Valeur non Unicode : des octets invalides, jamais convertibles en texte.
        refused(
            "MIRYAD_FEEDS_TIMEOUT_SECS",
            &OsString::from_vec(vec![0xff, 0xfe, 0x00]),
            "\u{fffd}",
        );
    }

    /// Scenario « une URL est normalisée ou refusée » : `HTTPS://Example.COM:443/a?b=1#c` rend
    /// `https://example.com/a?b=1` (port par défaut et fragment retirés, requête conservée) ;
    /// `ftp://a/`, `file:///etc/passwd`, `http://user:pw@a/`, « pas une url » et une URL de plus
    /// de 2048 octets rendent `001 InvalidUrl`.
    #[test]
    fn scenario_une_url_est_normalisee_ou_refusee() {
        let normalized =
            normalize_url("HTTPS://Example.COM:443/a?b=1#c").expect("cette URL doit être acceptée");
        assert_eq!(
            normalized.as_str(),
            "https://example.com/a?b=1",
            "schéma et hôte en minuscules, port par défaut retiré, fragment retiré, requête conservée"
        );
        for raw in [
            "ftp://a/",
            "file:///etc/passwd",
            "http://user:pw@a/",
            "pas une url",
        ] {
            assert_eq!(
                normalize_url(raw).err(),
                Some(FeedsError::InvalidUrl),
                "{raw} doit être refusée par 001"
            );
        }
        let long = format!("https://example.com/{}", "a".repeat(2100));
        assert_eq!(
            normalize_url(&long).err(),
            Some(FeedsError::InvalidUrl),
            "une normalisée de plus de 2048 octets doit être refusée par 001"
        );
    }
}
