# Solution Design: Gestion des flux Atom et RSS

## Objective

Permettre à des utilisateurs de s'abonner à des flux Atom ou RSS (releases amont, changelogs), de les voir interrogés de façon durable et dédoublonnée par le serveur, de lire leurs entrées avec un état personnel (lu, aimé), et d'en faire une source de déclenchement et de recherche sémantique.

## Scope and Non-goals

- **Ouverte le 2026-11-24** (user instruction), arbitrages du 2026-11-27 inscrits, specs rédigées le même jour (`SpecDD Realization`) ; implémentée le 2026-11-29 (ses trois scénarios PostgreSQL verts au banc le même jour). Besoin de l'application `vanyline` : instrumenter les événements de release des composants amont.
- Couvre : le modèle de données (flux global, abonnements, entrées, état par utilisateur), la récupération sous garde-fous réseau, l'interrogation périodique, l'exposition REST/MCP, la rétention.
- **Non-goal :** les modules amont `prometheus` et `loki` ; le module Rhai de lecture par URL de `lymaille` (`miryad-core/lymaille#DEC-34`), qui reste distinct (`DEC-7`) ; la livraison d'un événement « nouvelle entrée » à un consommateur, qui relève de `miryad-core/events`, `miryad-core/triggers` et `miryad-core/notifications` ; l'émission est portée ici (`FR-9`).

## Applicable Domain Requirements

`miryad-core#CON-1`, `CON-3`, `CON-4` (feature dédiée), `CON-6` (tables `miryad_feeds_*`), `CON-7`, `FR-1` (parité REST/MCP).

## Current State and Target State

- **État :** `lymaille` 0.4.0 / `vynil-core` 0.10.0 offrent un module `feeds` (crate `feed-rs`) qui récupère un flux par URL pour un script ou un LLM ; rien ne stocke, ne planifie ni ne dédoublonne. La tâche L1 (`SpecDD /src/lymaille/upstream.sdd`) ne fait que relayer ce module en `AdminOnly`.
  Source : brief de reprise du 2026-11-24 (lu dans le code de `lymaille` le même jour).
- **Cible :** feature `feeds` (implique `db` et `workflow`, `DEC-3`), quatre tables, une récupération gardée, une interrogation par step de workflow planifié, une exposition REST/MCP.

## Functional Requirements

- **FR-1 - MUST:** Tout utilisateur authentifié peut s'abonner à un flux par URL. Un flux est unique dans la base (URL normalisée) : un second abonné rattache son abonnement au flux existant, sans second flux ni seconde récupération. L'URL est validée **avant** création : la réponse doit être un flux Atom ou RSS analysable.
    - **Source:** user instruction, 2026-11-24
    - **Verified by:** `AC-1`

- **FR-2 - MUST:** Le modèle comprend quatre tables : `miryad_feeds` (flux global : URL, titre, `ETag`, `Last-Modified`, dernière et prochaine récupération, état, compteur d'échecs), `miryad_feeds_subscriptions` (utilisateur ↔ flux), `miryad_feeds_entries` (entrées dédoublonnées par flux), `miryad_feeds_entry_states` (état par utilisateur et par entrée : lu, aimé).
    - **Source:** user instruction, 2026-11-24 (« tables Owner : ce à quoi l'utilisateur est syndiqué, ce qu'il a lu ou aimé »)
    - **Verified by:** `AC-2`

- **FR-3 - MUST:** Un utilisateur ne lit que les entrées des flux auxquels il est abonné, et n'écrit que son propre état. Cette règle est la politique d'accès des entrées, y compris pour la recherche sémantique (`miryad-core/embedding#FR-6`).
    - **Source:** user instruction, 2026-11-24
    - **Verified by:** `AC-3`

- **FR-4 - MUST:** Quand le dernier abonné d'un flux se désabonne, le flux, ses entrées et leurs états disparaissent. La désinscription et la vérification « dernier abonné » sont atomiques : un abonnement concurrent ne perd jamais son flux.
    - **Source:** user instruction, 2026-11-24 (« quand le dernier utilisateur se désyndique, le flux disparaît du global »)
    - **Verified by:** `AC-4`

- **FR-5 - MUST:** Toute récupération passe par une garde réseau, active par défaut : (1) refus des adresses non publiques (loopback, privées, link-local, métadonnées cloud) après résolution DNS, revérifié à chaque redirection (plafond 3) ; (2) plafonds de taille (2 MiB) et de durée (10 s) ; (3) erreur générique `MRD-FEEDS-*` sans corps ni détail réseau. L'hôte peut **assouplir ou durcir** chaque règle au montage et par variable d'environnement (plages autorisées, hôtes, plafonds), notamment en split-horizon. Les noms des variables : `OI-4`.
    - **Source:** user instruction, 2026-11-24 (défaut sain, reconfigurable par l'installeur)
    - **Verified by:** `AC-5`

- **FR-6 - MUST:** La récupération est conditionnelle (`ETag`, `Last-Modified`, `304`) ; une entrée est identifiée par `(flux, guid)` à défaut `(flux, lien)` à défaut un condensé du contenu, et n'est jamais dupliquée ni réécrite à l'identique. Un échec incrémente le compteur et espace la prochaine tentative (backoff borné) ; il n'efface rien.
    - **Source:** user instruction, 2026-11-24 ; **ASSUMPTION** sur l'ordre des clés d'identité (pratique de `feed-rs`)
    - **Verified by:** `AC-6`

- **FR-7 - MUST:** L'interrogation des flux dus est un step de workflow (kind fourni par la crate) lancé par un déclencheur temporel (`miryad-core/triggers`), idempotent : chaque flux échu est réservé de façon atomique avant sa lecture (`DEC-12`). Deux exécutions concurrentes ne traitent jamais le même flux.
    - **Source:** user instruction, 2026-11-24 (workflow comme chemin principal)
    - **Verified by:** `AC-7`

- **FR-8 - MUST:** Abonnements, entrées et états sont exposés à l'identique en REST et en MCP (`miryad-core#FR-1`) ; les entrées déclarent un champ vectorisable sous la feature `embedding` (`miryad-core/embedding#FR-1`).
    - **Source:** `miryad-core#FR-1` ; user instruction, 2026-11-24 (embedding attaché aux flux)
    - **Verified by:** `AC-3`

- **FR-9 - MUST:** Chaque entrée ajoutée à un flux déjà lu une fois émet un événement `feeds.entry.created` dans la transaction d'insertion : portée propre au flux (filtrée par segments, `miryad-core/triggers#DEC-8`), charge utile d'identifiants, audience = abonnés du flux. La première lecture d'un flux stocke ses entrées sans émettre.
    - **Source:** `miryad-core/events#FR-1` ; user instruction, 2026-11-27 (`DEC-4`)
    - **Verified by:** `AC-8`

- **FR-10 - MUST:** Une règle de la garde réseau posée par variable d'environnement `MIRYAD_FEEDS_*` l'emporte sur la configuration de montage ; une variable illisible fait échouer le démarrage.
    - **Source:** user instruction, 2026-11-27 (`DEC-6`)
    - **Verified by:** `AC-9`

- **FR-11 - MUST:** Sous les features `feeds` et `lymaille`, la crate fournit un module d'hôte (`miryad-core/scripts-hote#FR-1`) qui lit les abonnements et les entrées **stockées** de l'appelant, sous la règle de `FR-3`, sans écriture ni récupération réseau.
    - **Source:** user instruction, 2026-11-27 (`DEC-7`)
    - **Verified by:** `AC-10`

- **FR-12 - MUST:** Un utilisateur a un nombre d'abonnements borné, 200 par défaut, réglable par l'hôte ; le plafond tient sous des abonnements simultanés.
    - **Source:** user instruction, 2026-11-27 (`DEC-13`)
    - **Verified by:** `AC-11`

## Design Decisions

- **DEC-1 - Flux global dédoublonné, abonnements par utilisateur** (2026-11-24)
    - **Context:** des abonnements `OwnerOnly` multiplieraient récupérations, entrées et vecteurs par le nombre d'abonnés d'un même flux amont.
    - **Decision:** un flux par URL ; la visibilité d'une entrée est l'appartenance à un abonnement ; l'état lu/aimé est par utilisateur.
    - **Consequences:** la création d'abonnement ouvre une récupération sur URL fournie par n'importe quel utilisateur : la garde réseau (`FR-5`) est un prérequis, pas une option.
    - **Source:** user instruction, 2026-11-24

- **DEC-2 - La garde réseau est la défense, pas le test « est-ce un flux ? »** (2026-11-24)
    - **Context:** la validation du contenu se fait après la requête, qui a déjà atteint sa cible ; elle ne protège ni du GET à effet de bord, ni d'un oracle de scan par les erreurs, ni d'un téléchargement non borné.
    - **Decision:** les trois règles de `FR-5`, avec un défaut strict et une configuration par l'hôte.
    - **Consequences:** une installation en split-horizon doit autoriser explicitement ses plages internes.
    - **Source:** user instruction, 2026-11-24

- **DEC-3 - Interrogation par workflow, `feeds` implique `workflow`** (2026-11-24)
    - **Context:** les hôtes visés disposent tous de `workflow` ; un workflow est plus fiable qu'une boucle de fond. Le moteur n'a aujourd'hui aucun déclencheur temporel.
    - **Decision:** `feeds` implique `workflow`. L'exécution est un step planifié (`FR-7`) ; une boucle `tokio` pour un hôte sans `workflow` reste `TBD` (`OI-2`).
    - **Consequences:** `miryad-core/triggers` (déclencheur temporel) est un prérequis de `feeds` ; l'ordre de réalisation en découle.
    - **Source:** user instruction, 2026-11-24

- **DEC-4 - La première lecture d'un flux est silencieuse** (2026-11-27)
    - **Context:** à la première récupération, toutes les entrées sont nouvelles (souvent des dizaines) et seules les fins de run sont cadencées (`miryad-core/triggers#FR-8`).
    - **Decision:** `FR-9`.
    - **Alternatives:** émettre pour la plus récente seule, ou pour toutes.
    - **Consequences:** une chaîne neuve ne s'observe qu'à l'entrée suivante.
    - **Source:** user instruction, 2026-11-27

- **DEC-5 - Pas de purge des entrées en 0.5.0** (2026-11-27)
    - **Context:** une entrée purgée que le flux amont liste encore serait réinsérée comme neuve, avec notification et run.
    - **Decision:** aucune purge par âge ni par nombre ; seul le dernier désabonnement supprime des entrées (`FR-4`).
    - **Alternatives:** purger après 90 jours les seules entrées sorties du flux, en gardant ou non les aimées.
    - **Consequences:** la table des entrées croît sans borne ; la rétention reste ouverte (`OI-5`).
    - **Source:** user instruction, 2026-11-27

- **DEC-6 - L'environnement l'emporte sur la configuration de montage** (2026-11-27)
    - **Context:** l'installeur doit reconfigurer la garde sans recompiler (split-horizon).
    - **Decision:** `FR-10`.
    - **Alternatives:** un verrou de la configuration par l'hôte ; priorité au code.
    - **Consequences:** une application ne peut pas imposer un durcissement à son installeur.
    - **Source:** user instruction, 2026-11-27

- **DEC-7 - Les scripts lisent les entrées stockées par un module d'hôte** (2026-11-27, solde `OI-3`)
    - **Context:** le module `feeds` amont récupère une URL libre (`miryad-core/lymaille#DEC-34`).
    - **Decision:** `FR-11` ; le relais amont et sa politique ne changent pas, son report non plus.
    - **Alternatives:** n'offrir aux agents que les outils MCP.
    - **Consequences:** un croisement de features `feeds` et `lymaille` ; le nom du module ne doit pas être `feeds`, pris par le module amont.
    - **Source:** user instruction, 2026-11-27

- **DEC-8 - Identité d'entrée calculée par la crate, HTML assaini** (2026-11-27)
    - **Context:** `feed-rs` 3.0 remplit un identifiant absent par un condensé du lien et du titre, ou par un UUID aléatoire ; une entrée serait réinsérée à chaque lecture. Le contenu d'un flux est du HTML tiers.
    - **Decision:** générateur d'identifiant neutralisé, identité de `FR-6` calculée par la crate ; résumé et contenu stockés sous forme de HTML sûr. La crate assainit elle-même (`ammonia`) tout HTML qu'elle garde, quoi que `feed-rs` ait fait (feature `sanitize`, toujours activée).
    - **Alternatives:** s'en remettre au seul assainissement de `feed-rs`, en ne gardant que les types écrits exactement comme il les reconnaît (écarté le 2026-11-30 : la garantie dépendrait d'une règle interne de l'amont).
    - **Consequences:** dépendance directe `ammonia`, à tenir sur la majeure qu'exige `feed-rs` ; un titre se rend comme texte. Les entrées stockées avant l'assainissement par la crate ne sont pas reprises par une migration.
    - **Source:** user instruction, 2026-11-27 (approbation des specs) ; user instruction, 2026-11-30 (assainissement par la crate) ; Observed in: `feed-rs` 3.0.0 `src/parser/mod.rs`, `generate_id` ; Observed in: `feed-rs` 3.1.0 `src/model/mod.rs`, `Content::sanitize` (comparaison du type à la casse exacte, contournée par `type="TEXT/HTML"` en Atom, reproduit le 2026-11-30)

- **DEC-9 - Un seul code pour toute récupération en échec** (2026-11-27)
    - **Decision:** adresse refusée, panne, statut, dépassement et document qui n'est pas un flux rendent la même erreur ; seule une URL mal formée a la sienne.
    - **Consequences:** applique `DEC-2` ; l'utilisateur ne sait pas pourquoi son flux est refusé.
    - **Source:** user instruction, 2026-11-27

- **DEC-10 - La crate monte ses surfaces** (2026-11-27)
    - **Decision:** routeur sous `/api/v1/feeds` et outils MCP fournis par la crate, comme `miryad-core/notifications#DEC-3` ; aucune des quatre tables n'est une `MiryadResource`.
    - **Consequences:** le champ vectorisable de `FR-8` devra être raccordé hors du CRUD générique (`miryad-core/embedding`).
    - **Source:** user instruction, 2026-11-27 (approbation des specs)

- **DEC-11 - Un service explicite, des variables fixées** (2026-11-27, solde `OI-4`)
    - **Decision:** l'hôte construit un service passé aux surfaces, sans cellule globale ; la construction applique toujours `MIRYAD_FEEDS_{ALLOWED_CIDRS,ALLOWED_HOSTS,DENIED_CIDRS,MAX_BYTES,TIMEOUT_SECS,MAX_REDIRECTS}`, chacune remplaçant la valeur de montage.
    - **Consequences:** une interdiction l'emporte sur toute autorisation.
    - **Source:** `DEC-6` ; user instruction, 2026-11-27 (approbation des specs)

- **DEC-12 - Réservation par mise à jour conditionnelle** (2026-11-27)
    - **Context:** `FOR UPDATE SKIP LOCKED` garde un verrou pendant la requête réseau, ou exige une réservation à part, et SQLite ne l'offre pas.
    - **Decision:** l'échéance du flux est repoussée d'un bail par une mise à jour conditionnée à son échéance.
    - **Consequences:** un flux en cours lors d'une panne redevient dû à la fin du bail.
    - **Source:** user instruction, 2026-11-27

- **DEC-13 - Plafond d'abonnements par utilisateur** (2026-11-27, solde `OI-7`)
    - **Context:** chaque flux neuf ouvre des requêtes sortantes récurrentes et ses entrées ne sont pas purgées (`DEC-5`).
    - **Decision:** `FR-12`.
    - **Alternatives:** aucun plafond, entre utilisateurs de confiance.
    - **Source:** user instruction, 2026-11-27

- **DEC-14 - Les états survivent au désabonnement** (2026-11-27)
    - **Decision:** tant que le flux existe, les marques lu et aimé d'un désabonné sont conservées, invisibles, et resservent au réabonnement ; elles disparaissent avec le flux (`FR-4`).
    - **Alternatives:** les effacer au désabonnement.
    - **Source:** user instruction, 2026-11-27

## SpecDD Realization

- `SpecDD /src/feeds/mod.sdd` et ses enfants : le module.
- `SpecDD /src/migration/mod.sdd`, `SpecDD /src/lib.sdd`, `SpecDD /tooling.sdd` : assemblage et dépendances.

## Acceptance Criteria

- **AC-1:** Deux utilisateurs abonnés à la même URL partagent un seul flux ; une URL qui n'est pas un flux est refusée sans création.
- **AC-2:** Les migrations créent les quatre tables préfixées `miryad_feeds`, `down` cohérent.
- **AC-3:** Un utilisateur non abonné ne lit ni entrée ni résultat de recherche d'un flux ; REST et MCP rendent le même résultat.
- **AC-4:** Le dernier désabonnement supprime flux, entrées et états ; un abonnement concurrent à la même URL conserve le flux.
- **AC-5:** Une URL résolvant vers une adresse non publique, une redirection vers une telle adresse, une réponse au-delà des plafonds sont refusées par une erreur générique ; la même URL passe quand l'hôte a autorisé la plage.
- **AC-6:** Une seconde récupération identique n'ajoute aucune entrée et honore `304` ; un échec espace la tentative suivante.
- **AC-7:** Deux exécutions simultanées du step n'interrogent jamais le même flux.

- **AC-8:** La création d'un flux n'émet aucun événement ; une entrée apparue à la lecture suivante en émet un seul, même si la lecture est rejouée.
- **AC-9:** Une variable posée remplace la valeur de montage ; une variable illisible empêche le démarrage.
- **AC-10:** Le module d'hôte ne rend rien d'un flux auquel l'appelant n'est pas abonné.

- **AC-11:** Au plafond, un nouvel abonnement est refusé sans requête sortante ; un abonnement existant reste accepté.

## Open Issues

- **OI-2:** **Chemin sans `workflow`** (boucle `tokio` partageant le corps idempotent du step) : retiré de la 0.5.0 par l'arbitrage du 2026-11-24. **TBD :** à construire, ou à ne jamais construire si aucun hôte sans `workflow` n'apparaît.
- **OI-5:** **Rétention et volumétrie** (F6) : reportée après la 0.5.0 (`DEC-5`). **TBD :** règle sans réinsertion, plafond par flux, intervalle de récupération par flux.
- **OI-6:** **Soldé le 2026-11-29 (user instruction)** : texte vectorisé d'une entrée et surfaces de recherche, `miryad-core/embedding#FR-8`, `DEC-12`.
- **OI-8:** **Hôte IPv6 littéral** (revue du lot 2, 2026-11-29, reproduit avec `url` 2.5.8) : `host_str()` rend l'adresse entre crochets, qui n'est pas lue comme une adresse puis échoue à la résolution. Toute URL ou redirection IPv6 littérale est refusée et `allowed_cidrs` ne s'y applique pas, contre `SpecDD /src/feeds/fetch.sdd`. **Arbitré 2026-11-29 :** à corriger en tête du lot `embedding`.
- **OI-9:** **Octet nul dans un flux** (revue du lot 2, 2026-11-29) : `feed-rs` 3.1.0 le rend tel quel (JSON Feed, Atom en octet brut) et l'analyse ne le retire pas. PostgreSQL le refuse (`invalid byte sequence for encoding "UTF8": 0x00`, constaté sur 17.10 le 2026-11-29) ; le `DbErr` interrompt alors le cycle sans recul pour le flux fautif, repris à chaque fin de bail. **Arbitré 2026-11-29**, en tête du lot `embedding` : l'analyse retire les octets nuls **et** un `DbErr` de la transaction de succès espace le flux avant de remonter.
- **OI-10:** **Retouches de specs arbitrées le 2026-11-29**, en tête du lot `embedding` : le test MCP des flux vérifie qu'aucune variable `MIRYAD_FEEDS_*` n'est posée et échoue en les nommant (effacer une variable est `unsafe`, l'injecter élargirait l'API ; précisé le même jour) (`SpecDD /src/feeds/mcp.sdd`) ; le `Must` de comparaison des dates se lit « à la microseconde, les deux côtés tronqués » (`SpecDD /src/feeds/ingest.sdd`).
- **OI-11:** **`DbErr` porteur d'une URL :** une violation de contrainte peut faire remonter du texte SQL contenant une URL de flux ; le comportement est commun à toute la crate. **TBD :** masquage transverse.
- **OI-12:** **Titres échappés** (constaté à la rédaction du lot 3, 2026-11-29, par lecture) : l'analyse échappe en HTML les titres `text/plain` alors qu'ils sont destinés à être affichés comme texte, et `&`, `<`, les guillemets s'affichent alors en entités. **Arbitré 2026-11-29 :** corrigé en tête du lot `embedding` avec `OI-9` (`SpecDD /src/feeds/parse.sdd`).
