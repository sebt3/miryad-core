# Solution Design: Notifications utilisateur

## Objective

Permettre à un utilisateur de savoir qu'un fait qui le concerne s'est produit (son flux a de nouvelles entrées, son workflow est terminé) : une liste consultable avec compteur de non-lus, en REST et en MCP.

## Scope and Non-goals

- **Ouverte le 2026-11-24** (user instruction), conception en cours ; **rien n'est spécifié ni implémenté**.
- Couvre : la table des notifications, la création par destinataire (audience définie par `miryad-core/events#FR-6`), les préférences de blocage, l'exposition REST/MCP, la rétention.
- **Non-goal en v1 :** la poussée temps réel vers l'interface (SSE) ; le canal Matrix (message direct) et tout canal externe, en sink optionnel plus tard ; des règles composées par l'utilisateur.

## Applicable Domain Requirements

`miryad-core#CON-3`, `CON-4`, `CON-6` (`miryad_notifications`), `FR-1` (parité REST/MCP) ; `miryad-core/events` (source des faits).

## Functional Requirements

- **FR-1 - MUST:** Chaque événement remis crée une notification par utilisateur de son audience : événement, date, état lu/non lu. L'utilisateur la lit, la marque lue, obtient le compteur de non-lus.
    - **Source:** user instruction, 2026-11-24
    - **Verified by:** `AC-1`

- **FR-2 - MUST:** Les destinataires d'une notification sont l'audience de l'événement (`miryad-core/events#FR-6`), moins les coupures de l'utilisateur (`FR-3`). Audiences attendues : nouvelle entrée de flux = abonnés du flux ; fin de run = l'utilisateur qui l'a déclenché (`subject` du run).
    - **Source:** user instruction, 2026-11-24 (« l'émetteur fixe l'audience par défaut ») ; user instruction, 2026-11-26 (`miryad-core/events#DEC-4`)
    - **Verified by:** `AC-2`

- **FR-3 - MUST:** L'utilisateur peut couper un type d'événement ou un flux précis ; un abonnement porte un indicateur `notify`, actif par défaut. Une préférence coupée supprime la création de la notification, pas l'événement.
    - **Source:** user instruction, 2026-11-24
    - **Verified by:** `AC-3`

- **FR-4 - MUST:** Un utilisateur ne lit que ses notifications ; leur contenu ne révèle que des références et un résumé (`miryad-core/events#FR-4`).
    - **Source:** `miryad-core/events#FR-4`
    - **Verified by:** `AC-4`

- **FR-5 - MUST:** Les notifications lues sont purgées après une durée configurable par l'hôte, 30 jours par défaut, comptés depuis leur création (**ASSUMPTION** sur le point de départ) ; les non lues sont conservées.
    - **Source:** user instruction, 2026-11-24 et 2026-11-26 ; précédent `SpecDD /src/store/purge.sdd`
    - **Verified by:** `AC-5`

- **FR-6 - MUST:** La liste regroupe les notifications non lues d'un utilisateur qui partagent une clé de regroupement et rend leur nombre ; marquer un groupe lu marque toutes ses notifications. REST et MCP rendent les mêmes groupes.
    - **Source:** user instruction, 2026-11-26 ; `miryad-core#FR-1`
    - **Verified by:** `AC-6`

## Design Decisions

- **DEC-1 - Une ligne par destinataire et par événement, regroupée à la lecture** (2026-11-26)
    - **Context:** le regroupement est voulu dès la v1 ; la remise est au moins une fois (`miryad-core/events#FR-3`).
    - **Decision:** la table porte une ligne unique par (utilisateur, événement) et une clé de regroupement, par défaut le type et la portée de l'événement (**ASSUMPTION**). Le nombre d'un groupe est calculé à la lecture.
    - **Alternatives:** un compteur stocké sur une ligne de groupe : une remise rejouée le compterait deux fois.
    - **Consequences:** la remise reste idempotente par contrainte d'unicité ; la forme de l'exposition groupée, hors du CRUD générique, est à contracter en spec.
    - **Source:** user instruction, 2026-11-26

## Acceptance Criteria

- **AC-1:** Deux utilisateurs abonnés au même flux reçoivent chacun une notification, avec leur propre état lu.
- **AC-2:** Un utilisateur désabonné entre l'émission et la remise ne reçoit rien.
- **AC-3:** Un type coupé ne produit aucune notification pour cet utilisateur, les autres la reçoivent.
- **AC-4:** Un utilisateur ne voit jamais la notification d'un autre ; REST et MCP rendent le même résultat.
- **AC-5:** Une notification lue plus ancienne que la rétention est supprimée ; une non lue est conservée.
- **AC-6:** Douze événements de même type et de même portée rendent un groupe de douze ; une remise rejouée ne change pas ce nombre.

## Open Issues

- **OI-1:** **Canaux au-delà de la liste.** SSE vers l'interface (connexion longue, authentification, multi-réplique) et message direct Matrix (feature `matrix`). **TBD :** ordre et sinks.
