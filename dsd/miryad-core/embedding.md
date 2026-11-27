# Solution Design: Embedding des ressources

## Objective

Permettre à toute ressource `MiryadResource` de déclarer un champ texte vectorisé à l'écriture, de le retrouver par le sens (recherche k-NN) sous les mêmes règles de propriété et de RBAC que ses lectures ordinaires, sans que la crate construise ni héberge le fournisseur d'embedding.

## Scope and Non-goals

- **Ouverte le 2026-11-24** (user instruction), conception arbitrée sur le stockage, la déclaration, l'exécuteur et la dégradation ; **rien n'est spécifié ni implémenté**. Remplace le cadrage « mémoire sémantique de `lymaille` » du 2026-11-23 : l'embedding est un axe de `MiryadResource`, distinct de `lymaille` (moteur d'inférence). `miryad-core/memoire-semantique` en devient un consommateur.
- Couvre : la déclaration sur le trait de ressource, la colonne vecteur et ses colonnes de réconciliation, la fourniture de l'`Embedder` au montage, la tâche de fond de réconciliation, la recherche k-NN et sa dégradation.
- **Non-goal :** un fournisseur d'embedding (le port est `lymaille::Embedder` ou son équivalent fourni au montage, jamais construit par la crate, `miryad-core#CON-1`) ; une table de vecteurs centrale ; tout repli hors PostgreSQL.
- **Non-goal :** la recherche sémantique sur les `Memory` et les skills de `lymaille` (`miryad-core/memoire-semantique`) et sur les entrées de flux (Solution `feeds`, à ouvrir) : ce sont des consommateurs de cette Solution.

## Applicable Domain Requirements

`miryad-core#CON-1`, `CON-3`, `CON-4` (feature dédiée, hors `default`), `CON-6` (préfixe `miryad_` pour toute table interne : ici, aucune table nouvelle, seulement des colonnes sur la table de l'application), `CON-7` (helper de migration générique sur `ConnectionTrait`), `FR-1` (parité REST/MCP de la recherche).

## Current State and Target State

- **État :** aucun vecteur n'est stocké. `lymaille` 0.4.0 offre le port `Embedder` (`model_id`, `dimensions`, `embed`) et `SemanticIndex`, mais ne construit ni ne met à jour d'index. `sea-orm` supporte le type `PgVector` derrière sa feature `postgres-vector` (depuis 1.1) ; l'extension PostgreSQL `vector` se crée par `CREATE EXTENSION IF NOT EXISTS vector`.
  Source : `lymaille` 0.4.0, `src/modules/semantic.rs` (lu le 2026-11-23) ; notes de version `sea-orm` 1.1.6 (recherche du 2026-11-24, à confirmer sur docs.rs avant spec).
- **Cible :** feature Cargo `embedding` (implique `db`, `workflow` et `sea-orm/sqlx-postgres`, hors `default`). Une ressource déclare son champ vectorisable ; un helper de migration ajoute sa colonne ; une tâche de fond maintient les vecteurs ; la recherche k-NN et son filtre de propriété partagent une requête.

## Functional Requirements

- **FR-1 - MUST:** Une ressource déclare, par une méthode optionnelle de `MiryadResource`, le texte à vectoriser d'une ligne et la dimension du vecteur ; sans déclaration, la ressource n'a ni colonne ni tâche d'embedding. Forme exacte du trait : `OI-1`.
    - **Source:** user instruction, 2026-11-24 (« une feature de MiryadResources : un champ texte vectorisable à l'écriture »)
    - **Verified by:** `AC-1`

- **FR-2 - MUST:** La colonne vecteur vit sur la table de la ressource, ajoutée par un helper de migration fourni par la crate (générique sur `ConnectionTrait`, `miryad-core#CON-7`), avec un index vectoriel et deux colonnes compagnes : `embedding_model` (identifiant du modèle) et `embedded_at`. La crate lit et écrit ces colonnes en SQL brut ; l'entité SeaORM de l'application ne les déclare pas.
    - **Source:** user instruction, 2026-11-24 (option « colonne sur la table de la ressource, gérée par la crate »)
    - **Verified by:** `AC-2`

- **FR-3 - MUST:** L'`Embedder` est fourni par l'application au **montage** de la crate (comme `UpstreamModules`, `miryad-core/lymaille#DEC-34`), jamais par une méthode de `LymailleHost`. Sans `Embedder`, la feature est inerte : la recherche sémantique répond par la dégradation de `FR-6`, aucune tâche de fond ne démarre.
    - **Source:** user instruction, 2026-11-24 (harmonisation sur la configuration de montage ; amende `miryad-core/lymaille#OI-15`, arbitrage du 2026-11-22)
    - **Verified by:** `AC-3`

- **FR-4 - MUST:** L'écriture d'une ressource ne dépend jamais du fournisseur d'embedding : elle réussit, la ligne est laissée sans vecteur (ou avec un vecteur périmé), et la réconciliation (`FR-5`) la rattrape.
    - **Source:** user instruction, 2026-11-24 (« écriture réussit, vecteur différé »)
    - **Verified by:** `AC-4`

- **FR-5 - MUST:** Une réconciliation fournie par la crate, exécutée par un step de workflow planifié (`DEC-3`), sélectionne les lignes sans vecteur, ou dont `embedding_model` ou la dimension diffèrent de l'`Embedder` courant, ou dont le texte a changé depuis `embedded_at`, par `SELECT … FOR UPDATE SKIP LOCKED`, calcule le vecteur et l'écrit. Elle est idempotente, sûre en multi-réplique et reprend seule après un crash ; son corps est indépendant de l'exécuteur. Un changement de modèle déclenche la réindexation complète sans code dédié. Reprise d'une erreur du fournisseur : retentative avec backoff, jamais de perte.
    - **Source:** user instruction, 2026-11-24 (réconciliation idempotente ; tâche de fond sans Restate)
    - **Verified by:** `AC-4`, `AC-5`

- **FR-6 - MUST:** La recherche k-NN d'une ressource porte sur ses lignes vectorisées **et** applique la politique d'accès de la ressource (`OwnerOnly`, RBAC) dans la même requête SQL : un vecteur ne rend jamais une ligne que `GET` refuserait. Si l'`Embedder` est absent ou en erreur au moment de la requête, la recherche se replie sur un filtre par mot-clé et la réponse porte un indicateur explicite `degraded` ; elle signale aussi le nombre de lignes encore non indexées. Jamais de repli silencieux.
    - **Source:** user instruction, 2026-11-24 (dégradation signalée) ; `miryad-core/access-control` (politique de lecture)
    - **Verified by:** `AC-6`

- **FR-7 - MUST:** La recherche sémantique d'une ressource est exposée à l'identique en REST et en MCP (`miryad-core#FR-1`). Forme des routes, outils et paramètres : `OI-3`.
    - **Source:** `miryad-core#FR-1`
    - **Verified by:** `AC-6`

## Non-Functional Requirements

- **NFR-1 - MUST:** Sans la feature `embedding`, ni `pgvector`, ni `sea-orm/sqlx-postgres` n'entrent dans le graphe de dépendances normales issu de l'application consommatrice qui ne l'active pas ; la batterie de `tooling.sdd` gagne les combinaisons correspondantes et un `cargo tree -i` de non-fuite.
    - **Source:** `miryad-core#CON-4`, `AGENTS.md` (« Commandes »)
    - **Verified by:** `AC-7`

## Design Decisions

- **DEC-1 - Le vecteur suit la ligne, pas un index central** (2026-11-24)
    - **Context:** une table de vecteurs unique pour toutes les ressources centralise le stockage, force des jointures de propriété et passe mal à l'échelle ; elle rendait `OI-5` de `memoire-semantique` (cloisonnement) difficile.
    - **Decision:** le vecteur est une colonne de la table de la ressource (`FR-2`). Le filtre de propriété et la recherche k-NN sont une seule requête.
    - **Consequences:** le cloisonnement par niveau ou par propriétaire devient la politique d'accès existante, sans modèle dédié ; l'application doit appeler le helper de migration pour chaque ressource vectorisée.
    - **Source:** user instruction, 2026-11-24

- **DEC-2 - PostgreSQL et `pgvector` uniquement ; SQLite n'est pas un hôte supporté** (2026-11-24)
    - **Context:** le support de SQLite n'a jamais été un besoin ; la production de `vanyline` est PostgreSQL (CNPG). Un repli en `BLOB` avec force brute doublerait la surface testée pour un chemin qui n'existe pas en production.
    - **Decision:** l'embedding exige PostgreSQL avec l'extension `vector`. Les tests unitaires utilisent des mocks ; les tests d'intégration montent une instance PostgreSQL + `pgvector` temporaire (variable d'environnement, comme `MIRYAD_TEST_PG_URL` du store Matrix), y compris en CI. Le retrait de SQLite du reste de la crate est ouvert en `OI-4`.
    - **Consequences:** la migration crée l'extension (`CREATE EXTENSION IF NOT EXISTS vector`) et échoue par une erreur `MRD-EMBEDDING-*` explicite si l'extension est indisponible ; la distribution Kydah doit fournir une image PostgreSQL qui l'embarque (exigence du cluster, hors crate : « install = prêt à l'emploi »).
    - **Source:** user instruction, 2026-11-24

- **DEC-3 - La réconciliation est un step de workflow planifié ; `embedding` implique `workflow`** (2026-11-24, révisé le jour même)
    - **Context:** première décision du jour : boucle `tokio` sans Restate. Révisée : les hôtes visés ont tous `workflow`, plus fiable qu'une boucle de fond ; un hook asynchrone seul ne reprend ni après crash ni après changement de modèle. Un run par ligne serait lourd : le step traite un lot.
    - **Decision:** le step de réconciliation (`FOR UPDATE SKIP LOCKED`, lot borné) est lancé par un déclencheur temporel de `miryad-core/triggers`, déclaré par la crate au montage. `embedding` implique `workflow`. Une boucle `tokio` pour un hôte sans `workflow` reste `TBD` (`OI-7`).
    - **Consequences:** `miryad-core/triggers` est un prérequis ; même choix pour `miryad-core/feeds#DEC-3`.
    - **Source:** user instruction, 2026-11-24

## Acceptance Criteria

- **AC-1:** Une ressource sans déclaration d'embedding ne reçoit ni colonne ni tâche ; une ressource déclarée voit son texte lu par la méthode du trait.
- **AC-2:** Le helper de migration ajoute colonne, index et colonnes compagnes sur une table existante et la chaîne `down` les retire (contre un PostgreSQL + `pgvector` réel).
- **AC-3:** Sans `Embedder` fourni, aucune tâche ne démarre et la recherche répond avec `degraded` ; avec un `Embedder`, la tâche démarre.
- **AC-4:** Une écriture réussit avec un `Embedder` en erreur ; la ligne reçoit son vecteur après rétablissement, sans intervention.
- **AC-5:** Le changement de `model_id` ou de dimension de l'`Embedder` réindexe toutes les lignes ; deux réplicas ne traitent jamais la même ligne simultanément.
- **AC-6:** Un utilisateur ne retrouve jamais par recherche sémantique une ligne qu'il ne peut pas lire ; REST et MCP rendent le même résultat.
- **AC-7:** Les `cargo tree -i` de non-fuite de `AGENTS.md` pour `pgvector` et `sqlx-postgres` sans la feature `embedding` n'impriment rien sur stdout.

## Open Issues

- **OI-1:** **Forme de la déclaration sur `MiryadResource`.** Méthode du trait (`embedding_source(&Model) -> Option<String>` + dimension en constante associée ?) ou attribut du derive. **TBD :** à trancher à la spec de `src/resource.rs` ; plusieurs champs concaténés ou un seul ; ce qui arrive quand le texte dépasse la fenêtre du modèle (troncature, découpage en passages — impose alors plusieurs vecteurs par ligne).
- **OI-2:** **Index vectoriel et distance.** HNSW ou IVFFlat, métrique (cosinus par défaut ?), paramètres, effet du filtre de propriété sur la recherche approchée (le filtre post-index peut rendre moins de `k` résultats). **TBD :** mesurer sur un volume réaliste (ordre de grandeur 10⁴ lignes, notes de release).
- **OI-3:** **Surface de recherche.** Route REST et outil MCP génériques par ressource (paramètre `q` sémantique dans le filtre existant ou point d'entrée dédié), module Rhai pour scripts et LLM, seuil de pertinence, nombre de résultats. **TBD.**
- **OI-4:** **Retrait de SQLite du reste de la crate.** Décision de principe du 2026-11-24 : mocks pour les tests unitaires, PostgreSQL temporaire pour l'intégration. Reste à chiffrer (une quarantaine de fichiers `src/` et `src/migration/` mentionnent SQLite ; `sea-orm`/`sea-orm-migration` activent `sqlx-sqlite` en dev-deps) et à calendrier (avant ou après la 0.5.0). **TBD :** DSD ou Open Issue dédiée.
- **OI-5:** **Disponibilité de `pgvector` dans la distribution Kydah.** L'image PostgreSQL de CNPG doit embarquer l'extension ; exigence à porter côté distribution. **TBD :** vérifier l'image utilisée par `vanyline` et le droit de la migration à créer l'extension (rôle non super-utilisateur).
- **OI-7:** **Chemin sans `workflow`** (boucle `tokio` partageant le corps de `FR-5`) : retiré de la 0.5.0 par l'arbitrage du 2026-11-24. **TBD :** à construire ou jamais.
- **OI-6:** **Coût et débit du fournisseur.** Limites de débit, taille de lot, plafond de lignes réindexées par cycle lors d'un changement de modèle. **TBD.**
