# Solution Design: Mémoire sémantique de lymaille

## Objective

Permettre à un agent `lymaille` de retrouver ses `Memory` (et, plus tard, ses skills) par le sens plutôt que par le nom, en adaptant à l'index que `lymaille` attend le service d'embedding des ressources de la crate.

## Scope and Non-goals

- **Ouverte le 2026-11-23, recadrée le 2026-11-24** (user instruction) : le stockage, la réindexation, la fourniture de l'`Embedder` et le cloisonnement ne sont plus propres à cette Solution ; ils relèvent de `miryad-core/embedding`. Celle-ci ne décrit que le **consommateur `lymaille`**. Conception à faire, rien n'est spécifié ni implémenté, hors de la prochaine version.
- Couvre : l'adaptateur entre la colonne vecteur de `miryad-core/embedding` et `SemanticIndex` / `MemoryScopes::with_index` de `lymaille`, et son câblage dans l'assemblage de session.
- **Non-goal :** stockage, réconciliation, `Embedder`, politique d'accès : `miryad-core/embedding#DEC-1`, `FR-3`, `FR-5`, `FR-6`.

## Applicable Domain Requirements

`miryad-core#CON-4` ; `miryad-core/lymaille#DEC-33` ; `miryad-core/embedding` (service consommé).

## Current State and Target State

- **État :** `lymaille` 0.4.0 expose le port `Embedder`, `SemanticIndex` (enrobe un `VectorStoreIndex` de `rig`) et `MemoryScopes::with_index(niveau, index)` ; un niveau sans index répond à `search` par une erreur explicite. La bibliothèque ne construit ni ne met à jour l'index : après `create`, `update` ou `delete`, la recherche ne reflète le changement qu'une fois l'hôte réindexé (`MemoryChanged`, `lymaille` `agent-sessions#DEC-15`).
  Source : `lymaille` 0.4.0, `src/modules/semantic.rs`, lu le 2026-11-23.
- **Cible :** les tables de `Memory` de l'hôte (`miryad_lymaille_*`) sont des ressources vectorisées au sens de `miryad-core/embedding` ; un adaptateur implémente `VectorStoreIndex` au-dessus de leur recherche k-NN, un par niveau (utilisateur, partagé, session), et le fournit à `MemoryScopes::with_index`. Le cloisonnement par niveau est la politique d'accès de la ressource (`miryad-core/embedding#DEC-1`).

## Open Issues

- **OI-1:** **Soldé le 2026-11-24 (user instruction)** : stockage des vecteurs = colonne `pgvector` sur la table de la ressource, PostgreSQL seul (`miryad-core/embedding#DEC-1`, `DEC-2`).
- **OI-2:** **Soldé le 2026-11-24 (user instruction)** : réindexation par tâche de fond idempotente, sans Restate, sans dépendre de `MemoryChanged` (`miryad-core/embedding#FR-5`, `DEC-3`).
- **OI-3:** **Soldé le 2026-11-24 (user instruction)** : l'écriture ne dépend pas du fournisseur ; recherche dégradée signalée (`miryad-core/embedding#FR-4`, `FR-6`). Reste à l'adaptateur : traduire `degraded` en erreur ou en repli de `search` du module Memory. **TBD.**
- **OI-4:** **Soldé le 2026-11-24 (user instruction)** : `Embedder` fourni au montage, pas par `LymailleHost` (`miryad-core/embedding#FR-3`) ; amende `miryad-core/lymaille#OI-15`.
- **OI-5:** **Soldé le 2026-11-24 (user instruction)** : cloisonnement = politique d'accès de la ressource (`miryad-core/embedding#DEC-1`). Reste à vérifier que le niveau « partagé » de `lymaille` se traduit en politique de lecture (`miryad-core/lymaille#DEC-7`). **TBD.**
- **OI-6:** **Les skills.** `skill_embedding_text` et l'argument `query` du tool `skill` : mêmes mécanismes, ressource à désigner. **TBD.**
