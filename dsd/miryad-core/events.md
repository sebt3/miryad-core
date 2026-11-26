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

- **FR-1 - MUST:** Un événement est un fait daté : identifiant, **type** (nom qualifié par l'émetteur, ex. `feeds.entry.created`, `workflow.run.finished`), portée (clé de la chose concernée), charge utile JSON et date. Un type est déclaré par son émetteur au montage, avec sa règle d'audience (`FR-6`).
    - **Source:** user instruction, 2026-11-24 ; user instruction, 2026-11-26 (`DEC-4`)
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

- **FR-5 - MUST:** Les événements soldés pour chaque consommateur (remis ou abandonnés, `FR-7`) sont purgés après une durée configurable par l'hôte (défaut à fixer, `OI-2`) ; un événement en attente n'est jamais purgé.
    - **Source:** user instruction, 2026-11-24 ; précédent `SpecDD /src/store/purge.sdd` ; **ASSUMPTION** : un abandon solde la remise, sans quoi les événements abandonnés s'accumulent sans borne
    - **Verified by:** `AC-5`

- **FR-6 - MUST:** Chaque type d'événement porte une règle d'audience déclarée par son émetteur : pour un événement donné, les utilisateurs qui peuvent le recevoir. Tout consommateur qui agit pour un utilisateur la consulte à la remise, sous les droits courants. Un type sans règle n'a pour audience personne.
    - **Source:** user instruction, 2026-11-26
    - **Verified by:** `AC-6`

- **FR-7 - MUST:** Une remise en échec est retentée à échéance croissante, puis abandonnée après un nombre maximal d'essais, avec une trace d'erreur. Un consommateur peut aussi différer une remise sans que cela compte comme un essai (`miryad-core/triggers#FR-8`). Ni un échec ni un report ne retarde la remise des autres événements, quel que soit leur nombre.
    - **Source:** user instruction, 2026-11-26
    - **Verified by:** `AC-7`

- **FR-8 - MUST:** La fin d'un run de workflow, en succès ou en échec, émet `workflow.run.finished` ; son audience est l'utilisateur qui a déclenché le run (`miryad-core/workflow#FR-10`). Un run sans utilisateur, tel un run interne, n'a pas d'audience. La perte de l'émission n'est pas admise et un rejeu n'écrit pas de second événement (clé de déduplication unique, celle du run). La portée vaut `workflow/{nom}/{succeeded|failed}`, le nom étant celui que le déclencheur donne au run (`-` sinon). Seuls les runs de premier niveau émettent.
    - **Source:** user instruction, 2026-11-26 (nom par une fonction nommée, clé unique) ; **ASSUMPTION** : les sous-workflows n'émettent pas
    - **Realized by:** SpecDD /src/events/run_finished.sdd, SpecDD /src/workflow/interpreter.sdd, SpecDD /src/workflow/client.sdd
    - **Verified by:** `AC-8`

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

- **DEC-3 - L'état de remise suit les essais en base** (2026-11-26)
    - **Context:** la revue du lot 1 a montré que la sélection des plus anciens événements non remis laisse un lot d'échecs permanents bloquer un consommateur pour tous les utilisateurs.
    - **Decision:** la ligne de `miryad_event_deliveries` porte, par (événement, consommateur), le nombre d'essais, l'échéance du prochain essai et l'état (en attente, remis, abandonné) ; la sélection écarte les lignes soldées ou non échues.
    - **Alternatives:** continuer le cycle au-delà des échecs sans changer le schéma : chaque échec permanent serait rejoué à vie et empêcherait la purge.
    - **Consequences:** la migration `m20261124_000002`, jamais publiée, est modifiée en place (exception à la règle des migrations committées, à consigner avec les précédentes). Défauts réglables par l'hôte : 48 essais, délai doublé à chaque échec et plafonné à une heure, soit environ un jour et demi avant abandon (**ASSUMPTION**).
    - **Source:** user instruction, 2026-11-26 ; revue du lot 1

- **DEC-4 - L'audience appartient au journal, pas à un consommateur** (2026-11-26)
    - **Context:** `triggers` remettait à toute liaison la charge utile de tout événement ; `notifications` prévoyait sa propre règle d'audience.
    - **Decision:** la règle d'audience est enregistrée avec le type (`FR-1`, `FR-6`) et partagée par `triggers` et `notifications`. Elle énumère des utilisateurs, ce que `notifications#FR-1` exige (**ASSUMPTION** sur la forme).
    - **Alternatives:** réserver les liaisons événementielles aux administrateurs : les utilisateurs perdaient la fonction et les deux règles restaient séparées.
    - **Consequences:** déclarer un type sans règle le rend muet pour les utilisateurs ; un administrateur n'a pas d'audience implicite (**ASSUMPTION**).
    - **Source:** user instruction, 2026-11-26

## Acceptance Criteria

- **AC-1:** Un type d'événement non déclaré par son émetteur est refusé à l'émission.
- **AC-2:** Une transaction d'émission annulée ne laisse aucun événement.
- **AC-3:** Un crash entre l'écriture et la remise ne perd aucun événement ; deux réplicas ne remettent jamais le même événement au même consommateur deux fois en parallèle.
- **AC-4:** La charge utile d'un événement de flux ne contient pas le contenu de l'entrée, seulement ses identifiants.
- **AC-5:** Un événement soldé pour chaque consommateur et plus ancien que la rétention est supprimé ; un événement en attente est conservé.
- **AC-6:** Un utilisateur hors de l'audience à la remise ne reçoit ni run ni notification ; un type sans règle n'en produit pour personne.
- **AC-7:** Avec plus d'échecs permanents que la taille d'un lot, un événement plus récent est remis ; un échec est abandonné au dernier essai.
- **AC-8:** Un run terminé en échec produit un événement dont seul son déclencheur est destinataire.

## Open Issues

- **OI-2:** **Rétention** : le défaut de 7 jours (`SpecDD /src/events/config.sdd`) est une **ASSUMPTION** ; plafond de volume non fixé. **TBD :** confirmer la durée.
- **OI-3:** **Ordre** : la remise est ordonnée par `id` **pour un consommateur**, sans garantie entre consommateurs ni par portée ; un événement en échec est retenté sans bloquer les suivants (`FR-7`), donc l'ordre n'est pas garanti en cas d'échec. La remise abandonnée après N essais est soldée par `DEC-3`. **TBD :** un consommateur qui suppose l'ordre strict doit-il le déclarer.
