# Solution Design: Gestion des flux Atom et RSS

## Objective

Permettre à des utilisateurs de s'abonner à des flux Atom ou RSS (releases amont, changelogs), de les voir interrogés de façon durable et dédoublonnée par le serveur, de lire leurs entrées avec un état personnel (lu, aimé), et d'en faire une source de déclenchement et de recherche sémantique.

## Scope and Non-goals

- **Ouverte le 2026-11-24** (user instruction), conception en cours ; **rien n'est spécifié ni implémenté**. Besoin de l'application `vanyline` : instrumenter les événements de release des composants amont.
- Couvre : le modèle de données (flux global, abonnements, entrées, état par utilisateur), la récupération sous garde-fous réseau, l'interrogation périodique, l'exposition REST/MCP, la rétention.
- **Non-goal :** les modules amont `prometheus` et `loki` ; le module Rhai de lecture par URL de `lymaille` (`miryad-core/lymaille#DEC-34`), qui reste distinct (`OI-3`) ; la livraison d'un événement « nouvelle entrée » à un consommateur, qui relève de `miryad-core/events`, `miryad-core/triggers` et `miryad-core/notifications` (`OI-1`).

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

- **FR-7 - MUST:** L'interrogation des flux dus est un step de workflow (kind fourni par la crate) lancé par un déclencheur temporel (`miryad-core/triggers`), idempotent : il sélectionne les flux dont `next_fetch_at` est échu par `FOR UPDATE SKIP LOCKED`. Deux exécutions concurrentes ne traitent jamais le même flux.
    - **Source:** user instruction, 2026-11-24 (workflow comme chemin principal)
    - **Verified by:** `AC-7`

- **FR-8 - MUST:** Abonnements, entrées et états sont exposés à l'identique en REST et en MCP (`miryad-core#FR-1`) ; les entrées déclarent un champ vectorisable sous la feature `embedding` (`miryad-core/embedding#FR-1`).
    - **Source:** `miryad-core#FR-1` ; user instruction, 2026-11-24 (embedding attaché aux flux)
    - **Verified by:** `AC-3`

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

## Acceptance Criteria

- **AC-1:** Deux utilisateurs abonnés à la même URL partagent un seul flux ; une URL qui n'est pas un flux est refusée sans création.
- **AC-2:** Les migrations créent les quatre tables préfixées `miryad_feeds`, `down` cohérent.
- **AC-3:** Un utilisateur non abonné ne lit ni entrée ni résultat de recherche d'un flux ; REST et MCP rendent le même résultat.
- **AC-4:** Le dernier désabonnement supprime flux, entrées et états ; un abonnement concurrent à la même URL conserve le flux.
- **AC-5:** Une URL résolvant vers une adresse non publique, une redirection vers une telle adresse, une réponse au-delà des plafonds sont refusées par une erreur générique ; la même URL passe quand l'hôte a autorisé la plage.
- **AC-6:** Une seconde récupération identique n'ajoute aucune entrée et honore `304` ; un échec espace la tentative suivante.
- **AC-7:** Deux exécutions simultanées du step n'interrogent jamais le même flux.

## Open Issues

- **OI-1:** **Livraison d'une nouvelle entrée** (workflow, Matrix) : relève de `miryad-core/events` (type `feeds.entry.created`, émis dans la transaction d'insertion, charge utile = identifiants), consommé par `triggers` et `notifications` (un flux se coupe par la portée de ses événements, `miryad-core/notifications#DEC-2`). **TBD :** filtre d'une liaison sur un flux précis ou sur tous.
- **OI-2:** **Chemin sans `workflow`** (boucle `tokio` partageant le corps idempotent du step) : retiré de la 0.5.0 par l'arbitrage du 2026-11-24. **TBD :** à construire, ou à ne jamais construire si aucun hôte sans `workflow` n'apparaît.
- **OI-3:** **Rapport avec le module `feeds` de `lymaille`** (`miryad-core/lymaille#DEC-34`) : récupération directe d'une URL par un script, `AdminOnly`, sans stockage. **TBD :** garder tel quel, ou ajouter un module de lecture des entrées **stockées** (sous la politique d'accès de `FR-3`), plus sûr pour les agents.
- **OI-4:** **Configuration par l'environnement :** noms des variables, valeurs par défaut et priorité sur la configuration de montage. **TBD.**
- **OI-5:** **Rétention et volumétrie** (F6) : purge des entrées anciennes, plafond par flux (modèle de `SpecDD /src/store/purge.sdd`), intervalle de récupération par flux. **TBD.**
- **OI-6:** **Entrées sans vecteur utile :** longueur du contenu à vectoriser (résumé ou texte complet), voir `miryad-core/embedding#OI-1`. **TBD.**
