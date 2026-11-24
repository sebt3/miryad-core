# Solution Design: Notifications utilisateur

## Objective

Permettre à un utilisateur de savoir qu'un fait qui le concerne s'est produit (son flux a de nouvelles entrées, son workflow est terminé) : une liste consultable avec compteur de non-lus, en REST et en MCP.

## Scope and Non-goals

- **Ouverte le 2026-11-24** (user instruction), conception en cours ; **rien n'est spécifié ni implémenté**.
- Couvre : la table des notifications, le calcul d'audience, les préférences de blocage, l'exposition REST/MCP, la rétention.
- **Non-goal en v1 :** la poussée temps réel vers l'interface (SSE) ; le canal Matrix (message direct) et tout canal externe, en sink optionnel plus tard ; des règles composées par l'utilisateur.

## Applicable Domain Requirements

`miryad-core#CON-3`, `CON-4`, `CON-6` (`miryad_notifications`), `FR-1` (parité REST/MCP) ; `miryad-core/events` (source des faits).

## Functional Requirements

- **FR-1 - MUST:** Chaque événement remis crée une notification par utilisateur de son audience : événement, date, état lu/non lu. L'utilisateur la lit, la marque lue, obtient le compteur de non-lus.
    - **Source:** user instruction, 2026-11-24
    - **Verified by:** `AC-1`

- **FR-2 - MUST:** L'émetteur fixe l'audience par défaut de chaque type d'événement : nouvelle entrée de flux = abonnés du flux ; fin de run = l'utilisateur qui l'a déclenché (`subject` du run). L'audience est recalculée à la remise, sous les droits courants.
    - **Source:** user instruction, 2026-11-24 (« l'émetteur fixe l'audience par défaut »)
    - **Verified by:** `AC-2`

- **FR-3 - MUST:** L'utilisateur peut couper un type d'événement ou un flux précis ; un abonnement porte un indicateur `notify`, actif par défaut. Une préférence coupée supprime la création de la notification, pas l'événement.
    - **Source:** user instruction, 2026-11-24
    - **Verified by:** `AC-3`

- **FR-4 - MUST:** Un utilisateur ne lit que ses notifications ; leur contenu ne révèle que des références et un résumé (`miryad-core/events#FR-4`).
    - **Source:** `miryad-core/events#FR-4`
    - **Verified by:** `AC-4`

- **FR-5 - MUST:** Les notifications lues et anciennes sont purgées après une durée configurable par l'hôte (défaut : `OI-2`).
    - **Source:** user instruction, 2026-11-24 ; précédent `SpecDD /src/store/purge.sdd`
    - **Verified by:** `AC-5`

## Acceptance Criteria

- **AC-1:** Deux utilisateurs abonnés au même flux reçoivent chacun une notification, avec leur propre état lu.
- **AC-2:** Un utilisateur désabonné entre l'émission et la remise ne reçoit rien.
- **AC-3:** Un type coupé ne produit aucune notification pour cet utilisateur, les autres la reçoivent.
- **AC-4:** Un utilisateur ne voit jamais la notification d'un autre ; REST et MCP rendent le même résultat.
- **AC-5:** Une notification lue plus ancienne que la rétention est supprimée ; une non lue est conservée.

## Open Issues

- **OI-1:** **Canaux au-delà de la liste.** SSE vers l'interface (connexion longue, authentification, multi-réplique) et message direct Matrix (feature `matrix`). **TBD :** ordre et sinks.
- **OI-2:** **Rétention** par défaut. **TBD.**
- **OI-3:** **Regroupement** (« 12 nouvelles entrées » plutôt que 12 notifications) pour un flux bavard. **TBD.**
