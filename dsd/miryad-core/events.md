# Solution Design: Journal d'événements

## Objective

Fournir un journal d'événements unique et fiable, écrit par les producteurs de la crate (flux, fin de run de workflow, Matrix, ressources) et remis par un dispatcher à deux sortes de consommateurs : les déclencheurs de workflow (`miryad-core/triggers`) et les notifications utilisateur (`miryad-core/notifications`).

## Scope and Non-goals

- **Ouverte le 2026-11-24** (user instruction), conception en cours ; **rien n'est spécifié ni implémenté**. Aujourd'hui la crate ne porte aucun système d'événements.
- Couvre : la table du journal, l'API d'émission, le dispatcher, la garantie de remise, la rétention, le catalogue des types d'événement.
- **Non-goal :** un broker externe ou un bus entre processus (`miryad-core#CON-1`, la crate est une bibliothèque) ; l'interprétation d'un événement par un consommateur (déclencheurs et notifications) ; la poussée temps réel vers l'interface (ajout ultérieur, `notifications#OI-1`).

## Applicable Domain Requirements

`miryad-core#CON-1`, `CON-3`, `CON-4`, `CON-6` (table `miryad_events`), `CON-7`.

## Current State and Target State

- **État :** aucun événement. Le moteur de workflow n'a ni déclencheur temporel ni événementiel ; seul `trigger_run` lance un run, à la demande (`miryad-core/workflow#FR-4`). Une notification d'utilisateur n'existe pas.
- **Cible :** feature `events` (implique `db` et `workflow`, hors `default`) ; une table, une API d'émission transactionnelle, un dispatcher durable. `feeds` en est le premier émetteur, la fin de run de workflow le second.

## Functional Requirements

- **FR-1 - MUST:** Un événement est un fait daté : identifiant, **type** (nom qualifié par l'émetteur, ex. `feeds.entry.created`, `workflow.run.finished`), portée (clé de la chose concernée), charge utile JSON et date. Un type est déclaré par son émetteur au montage ; la règle d'audience par type est enregistrée par `notifications` (`notifications#FR-2`), non par le registre des types d'événement.
    - **Source:** user instruction, 2026-11-24
    - **Verified by:** `AC-1`

- **FR-2 - MUST:** L'émission écrit l'événement **dans la transaction de l'émetteur** (boîte d'envoi) : l'événement existe si et seulement si la donnée qui l'a produit existe.
    - **Source:** user instruction, 2026-11-24 (« un journal unique », fiabilité)
    - **Verified by:** `AC-2`

- **FR-3 - MUST:** Un dispatcher durable remet chaque événement à chaque consommateur concerné **au moins une fois**, en retenant par consommateur l'état de remise ; il reprend seul après un crash, sans perte. Il est sûr en multi-réplique (`FOR UPDATE SKIP LOCKED`).
    - **Source:** user instruction, 2026-11-24
    - **Verified by:** `AC-3`

- **FR-4 - MUST:** La charge utile ne porte que des références et un résumé minimal ; un consommateur relit la donnée sous ses propres règles d'accès. Aucun secret, jeton ni contenu soumis à la politique d'accès d'une ressource n'y figure.
    - **Source:** `miryad-core#CON-2` (accès) ; **ASSUMPTION** : l'audience d'un événement est plus large que celle d'une donnée précise
    - **Verified by:** `AC-4`

- **FR-5 - MUST:** Les événements remis sont purgés après une durée configurable par l'hôte (défaut à fixer, `OI-2`) ; un événement non remis n'est jamais purgé.
    - **Source:** user instruction, 2026-11-24 ; précédent `SpecDD /src/store/purge.sdd`
    - **Verified by:** `AC-5`

## Design Decisions

- **DEC-1 - Un journal, deux consommateurs** (2026-11-24)
    - **Context:** workflow n'est pas le seul consommateur : un utilisateur doit savoir que son flux a bougé ou que son workflow est terminé. Deux mécanismes séparés dupliqueraient la reprise après crash.
    - **Decision:** une table `miryad_events` et un dispatcher ; `triggers` et `notifications` sont ses deux consommateurs.
    - **Consequences:** ajouter un consommateur (SSE, webhook) n'exige aucun changement chez les émetteurs.
    - **Source:** user instruction, 2026-11-24

- **DEC-2 - Le dispatcher est un objet Restate périodique** (2026-11-24, solde `OI-1`)
    - **Context:** un seul mécanisme d'horloge a été mesuré (`miryad-core/triggers#DEC-1`) ; une remise immédiate après commit doublerait les chemins pour gagner quelques secondes dont aucun besoin n'est exprimé.
    - **Decision:** un objet virtuel Restate (`SpecDD /src/workflow/periodic.sdd`, clé `events:dispatch`), démarré au montage de façon idempotente (`start_dispatcher`), lit la boîte d'envoi toutes les N secondes (défaut 5, réglable par l'hôte), remet les événements non remis par `SKIP LOCKED` et se replanifie **avant** de remettre (`triggers#DEC-1`).
    - **Consequences:** latence de remise de quelques secondes ; `events` implique `workflow` comme `feeds` et `embedding` ; un Restate injoignable suspend la remise sans perdre d'événement (`triggers#OI-1`).
    - **Source:** user instruction, 2026-11-24

## Acceptance Criteria

- **AC-1:** Un type d'événement non déclaré par son émetteur est refusé à l'émission.
- **AC-2:** Une transaction d'émission annulée ne laisse aucun événement.
- **AC-3:** Un crash entre l'écriture et la remise ne perd aucun événement ; deux réplicas ne remettent jamais le même événement au même consommateur deux fois en parallèle.
- **AC-4:** La charge utile d'un événement de flux ne contient pas le contenu de l'entrée, seulement ses identifiants.
- **AC-5:** Un événement remis et plus ancien que la rétention est supprimé ; un événement en attente est conservé.

## Open Issues

- **OI-2:** **Rétention** : le défaut de 7 jours (`SpecDD /src/events/config.sdd`) est une **ASSUMPTION** ; plafond de volume non fixé. **TBD :** confirmer la durée.
- **OI-3:** **Ordre** : la remise est ordonnée par `id` **pour un consommateur**, sans garantie entre consommateurs ni par portée ; un événement en échec est retenté sans bloquer les suivants (donc l'ordre n'est pas garanti en cas d'échec). **TBD :** un consommateur qui suppose l'ordre strict doit-il le déclarer, et une remise **morte** (dead letter) après N échecs.
