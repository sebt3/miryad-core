# Solution Design: Mémoire sémantique de lymaille

## Objective

Permettre à un agent `lymaille` de retrouver ses `Memory` (et, plus tard, ses skills) par le sens plutôt que par le nom, en fournissant à la bibliothèque l'index sémantique qu'elle ne construit pas elle-même.

## Scope and Non-goals

- **Ouverte le 2026-11-23** (user instruction, arbitrage de `miryad-core/lymaille#OI-15`) ; **conception à faire, rien n'est spécifié ni implémenté**. Hors de la prochaine version de `miryad-core`.
- Couvre : la feature `lymaille-embedder` (relais de `lymaille/embedder`), la fourniture d'un `Embedder` par l'hôte, le stockage et la mise à jour d'un `SemanticIndex` par niveau de mémoire, la réindexation.
- **Non-goal :** un moteur de recherche vectorielle propre à la crate ; l'embedding lui-même (porté par le port `Embedder` de `lymaille`, adossé à `rig`).

## Applicable Domain Requirements

- `miryad-core#CON-4` (graphe de features : une feature n'entre pas dans le graphe de qui ne l'active pas) ; `miryad-core/lymaille#DEC-33` (relais des features amont).

## Current State and Target State

- **État :** `lymaille` 0.4.0 expose le port `Embedder` (`model_id`, `dimensions`, `embed`), `SemanticIndex` (enrobe un `VectorStoreIndex` de `rig`) et `MemoryScopes::with_index(niveau, index)` ; un niveau sans index répond à `search` par une erreur explicite. **La bibliothèque ne construit ni ne met à jour l'index** : après un `create`, `update` ou `delete` d'une `Memory`, une recherche ne reflète le changement qu'une fois l'hôte réindexé, l'événement `MemoryChanged` de la session le lui signalant (`lymaille` `agent-sessions#DEC-15`).
  Source : `lymaille` 0.4.0, `src/modules/semantic.rs`, lu le 2026-11-23.
- **Cible :** TBD (voir les Open Issues).

## Open Issues

- **OI-1:** **Stockage des vecteurs.** `pgvector` (extension PostgreSQL, absente de SQLite : `lymaille` tourne aussi sur SQLite en test et en mono-nœud), table de vecteurs en colonne `BLOB` avec recherche par force brute en mémoire, ou index en mémoire reconstruit au démarrage. **TBD :** choisir selon la volumétrie attendue de `Memory` et la contrainte « install = prêt à l'emploi » de Kydah (une extension PostgreSQL à installer n'est pas « prête à l'emploi »).
- **OI-2:** **Pipeline de réindexation.** Qui consomme `MemoryChanged` (le gestionnaire de sessions, une tâche de fond, un hook de sauvegarde) et avec quelle garantie en cas de crash entre l'écriture de la `Memory` et celle du vecteur. **TBD.**
- **OI-3:** **Coût et fournisseur d'embedding.** Un appel par `Memory` créée ou modifiée, plus l'embedding initial des `Memory` existantes ; fournisseur (`RigEmbedder`, local ou distant), limites de débit, erreurs (`EmbedderError`). **TBD :** qui paie, et ce que fait la crate quand le fournisseur est indisponible (dégradation vers la recherche par nom ?).
- **OI-4:** **Fourniture de l'`Embedder` à l'assemblage.** Méthode de `LymailleHost` à défaut `None` (arbitrage du 2026-11-22, `miryad-core/lymaille#OI-15`) ou configuration de montage (le choix du 2026-11-23 pour `prometheus` et `loki` : `DEC-34`). **TBD :** harmoniser les deux surfaces ou assumer la différence.
- **OI-5:** **Niveaux et isolation.** Un `SemanticIndex` par niveau de mémoire (utilisateur, partagé, session) : l'index partagé ne doit jamais renvoyer la mémoire d'un autre utilisateur. **TBD :** modèle de cloisonnement des vecteurs (`miryad-core/lymaille#DEC-7`).
