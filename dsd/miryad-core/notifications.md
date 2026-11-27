# Solution Design: Notifications utilisateur

## Objective

Permettre à un utilisateur de savoir qu'un fait qui le concerne s'est produit (son flux a de nouvelles entrées, son workflow est terminé) : une liste consultable avec compteur de non-lus, en REST et en MCP.

## Scope and Non-goals

- **Ouverte le 2026-11-24** (user instruction), conception arbitrée le 2026-11-27.
- Couvre : la table des notifications, leur création par destinataire (audience définie par `miryad-core/events#FR-6`), les préférences de coupure, le catalogue des types notifiables, l'exposition REST/MCP, la rétention.
- **Non-goal en v1 :** la poussée temps réel vers l'interface (SSE) ; le canal Matrix (message direct) et tout canal externe, en sink optionnel plus tard ; des règles composées par l'utilisateur.

## Applicable Domain Requirements

`miryad-core#CON-1`, `CON-3`, `CON-4` (feature `notifications`), `CON-6` (tables `miryad_notification*`), `CON-7`, `FR-1` (parité REST/MCP) ; `miryad-core/events` (source des faits).

## Current State and Target State

- **État :** le journal d'événements et son audience sont livrés (`miryad-core/events`) ; `triggers` en est le seul consommateur. Aucune notification n'existe.
- **Cible :** feature `notifications` (implique `events`) ; un consommateur du journal, deux tables, un routeur REST et des outils MCP fournis par la crate, une purge périodique.

## Functional Requirements

- **FR-1 - MUST:** Chaque événement remis crée une notification par utilisateur de son audience, non lue. L'utilisateur la lit, la marque lue, marque lu un groupe ou toutes ses notifications, et obtient le nombre de non lues et de groupes non lus.
    - **Source:** user instruction, 2026-11-24 ; user instruction, 2026-11-27 (« tout marquer comme lu »)
    - **Verified by:** `AC-1`

- **FR-2 - MUST:** Les destinataires d'une notification sont l'audience de l'événement à la remise (`miryad-core/events#FR-6`), moins les coupures de l'utilisateur (`FR-3`). Audiences attendues : nouvelle entrée de flux = abonnés du flux ; fin de run = l'utilisateur qui l'a déclenché (`subject` du run).
    - **Source:** user instruction, 2026-11-24 (« l'émetteur fixe l'audience par défaut ») ; user instruction, 2026-11-26 (`miryad-core/events#DEC-4`)
    - **Verified by:** `AC-2`

- **FR-3 - MUST:** L'utilisateur peut couper un type d'événement, ou ce type sur une portée donnée et ses sous-chemins. Une coupure supprime la création de la notification, ni l'événement ni les notifications déjà créées, et ne change pas ce que reçoivent les autres consommateurs.
    - **Source:** user instruction, 2026-11-24 ; user instruction, 2026-11-27 (`DEC-2`)
    - **Verified by:** `AC-3`

- **FR-4 - MUST:** Un utilisateur ne lit et ne modifie que ses notifications et ses coupures ; leur contenu ne révèle que des références et un résumé (`miryad-core/events#FR-4`).
    - **Source:** `miryad-core/events#FR-4`
    - **Verified by:** `AC-4`

- **FR-5 - MUST:** Une notification lue est purgée après une durée configurable par l'hôte (30 jours par défaut), une non lue après une durée plus longue, configurable aussi (90 jours par défaut) ; les deux se comptent depuis la date de l'événement.
    - **Source:** user instruction, 2026-11-24, 2026-11-26 et 2026-11-27 (`DEC-4`) ; user instruction, 2026-11-27 (point de départ)
    - **Verified by:** `AC-5`

- **FR-6 - MUST:** La liste regroupe les notifications d'un utilisateur qui partagent une clé de regroupement et rend leur nombre ; elle ne montre par défaut que les non lues, les lues sur demande. Les notifications d'un groupe sont consultables une à une.
    - **Source:** user instruction, 2026-11-26 et 2026-11-27
    - **Verified by:** `AC-6`

- **FR-7 - MUST:** La crate fournit elle-même le routeur REST et les outils MCP des notifications ; les deux surfaces offrent les mêmes opérations et rendent les mêmes données.
    - **Source:** `miryad-core#FR-1` ; user instruction, 2026-11-27 (`DEC-3`)
    - **Verified by:** `AC-4`

- **FR-8 - MUST:** Les types d'événement notifiables, ceux qui ont une règle d'audience, sont listés avec leur description.
    - **Source:** user instruction, 2026-11-27
    - **Verified by:** `AC-7`

## Design Decisions

- **DEC-1 - Une ligne par destinataire et par événement, regroupée à la lecture** (2026-11-26)
    - **Context:** le regroupement est voulu dès la v1 ; la remise est au moins une fois (`miryad-core/events#FR-3`).
    - **Decision:** la table porte une ligne unique par (utilisateur, événement) ; la clé de regroupement est le couple (type, portée) de l'événement. Le nombre d'un groupe est calculé à la lecture. Marquer un groupe, ou tout, comme lu est borné à la dernière notification que le client a vue.
    - **Alternatives:** un compteur stocké sur une ligne de groupe : une remise rejouée le compterait deux fois.
    - **Consequences:** la remise reste idempotente par contrainte d'unicité ; la forme de l'exposition groupée est hors du CRUD générique ; une notification arrivée entre la lecture et le marquage reste non lue.
    - **Source:** user instruction, 2026-11-26 et 2026-11-27

- **DEC-2 - La coupure est une préférence de `notifications`, pas un filtre d'audience** (2026-11-27)
    - **Context:** l'audience est partagée avec `triggers` (`miryad-core/events#DEC-4`) ; en retirer les utilisateurs qui ont coupé les notifications couperait aussi leurs workflows.
    - **Decision:** une coupure porte un type et, en option, une portée ; elle couvre la portée exacte et ses sous-chemins (séparateur `/`).
    - **Alternatives:** un indicateur `notify` sur l'abonnement à un flux : spécifique à `feeds`, et à relire par `notifications`.
    - **Consequences:** `miryad-core/feeds` ne porte pas d'indicateur `notify` ; un flux se coupe par sa portée.
    - **Source:** user instruction, 2026-11-27

- **DEC-3 - La crate monte les surfaces** (2026-11-27)
    - **Decision:** un routeur REST que l'application fusionne et une fonction qui enregistre les outils MCP.
    - **Alternatives:** ne fournir que des fonctions, comme `miryad-core/dashboards#DEC-4` : chaque application réécrirait les routes et la parité ne serait plus vérifiée par la crate.
    - **Consequences:** le préfixe `/api/v1/notifications` est réservé quand l'application fusionne le routeur.
    - **Source:** user instruction, 2026-11-27

- **DEC-4 - La table est bornée dans le temps, lues ou non** (2026-11-27)
    - **Context:** un workflow planifié chaque minute adresse 1 440 fins de run par jour à son propriétaire ; conserver toute non lue laissait la table croître sans borne.
    - **Decision:** deux durées de rétention (`FR-5`) et une purge périodique.
    - **Alternatives:** tout conserver ; rendre muets par défaut les succès de run.
    - **Consequences:** une notification jamais lue finit par disparaître.
    - **Source:** user instruction, 2026-11-27

- **DEC-5 - La notification recopie le fait** (2026-11-27)
    - **Context:** le journal purge un événement soldé après sa rétention (`miryad-core/events#FR-5`), plus courte que celle d'une notification.
    - **Decision:** la notification porte sa copie du type, de la portée, de la charge utile et de la date de l'événement ; aucune référence au journal n'est suivie à la lecture.
    - **Consequences:** la charge utile est dupliquée par destinataire, bornée par la limite du journal.
    - **Source:** user instruction, 2026-11-27 (approbation des choix par défaut) ; `miryad-core/events#FR-5`

## SpecDD Realization

- `SpecDD /src/notifications/mod.sdd` et ses enfants : le module.
- `SpecDD /src/events/config.sdd` : le catalogue des types.
- `SpecDD /src/migration/mod.sdd`, `SpecDD /src/lib.sdd` : assemblage.

## Acceptance Criteria

- **AC-1:** Deux utilisateurs de l'audience d'un événement reçoivent chacun une notification, avec leur propre état lu ; les compteurs suivent chaque marquage.
- **AC-2:** Un utilisateur sorti de l'audience entre l'émission et la remise ne reçoit rien.
- **AC-3:** Un type coupé ne produit aucune notification pour cet utilisateur, les autres la reçoivent ; une coupure de portée laisse passer les autres portées.
- **AC-4:** Un utilisateur ne voit ni ne modifie jamais la notification d'un autre ; REST et MCP rendent le même résultat.
- **AC-5:** Une lue plus ancienne que sa rétention et une non lue plus ancienne que la sienne sont supprimées ; les plus récentes restent.
- **AC-6:** Douze événements de même type et de même portée rendent un groupe de douze ; une remise rejouée ne change pas ce nombre.
- **AC-7:** Un type sans règle d'audience n'apparaît pas au catalogue.

## Open Issues

- **OI-1:** **Canaux au-delà de la liste.** SSE vers l'interface (connexion longue, authentification, multi-réplique) et message direct Matrix (feature `matrix`). **TBD :** ordre et sinks.
