# Solution Design: Déclencheurs de workflow

## Objective

Lancer un run de workflow sur un horaire ou sur un événement, par des liaisons déclaratives, avec la même garantie de remise que le journal d'événements, et sous une identité explicite.

## Scope and Non-goals

- **Ouverte le 2026-11-24** (user instruction), conception en cours ; **rien n'est spécifié ni implémenté**. Prérequis de `miryad-core/feeds#DEC-3` et de `miryad-core/embedding#DEC-3`.
- Couvre : le modèle d'une liaison, les deux sources (horaire, événement), les liaisons internes déclarées par la crate, la remise exactement-un-run, l'identité du run déclenché.
- **Non-goal :** les conditions, boucles et branches d'un workflow (`miryad-core/workflow`, `OI-5`) ; les notifications (`miryad-core/notifications`) ; le journal lui-même (`miryad-core/events`).

## Applicable Domain Requirements

`miryad-core#CON-3`, `CON-4`, `CON-6` (`miryad_workflow_triggers`) ; `miryad-core/workflow#FR-4` (clé de run fournie, `AC-4`), `FR-10` (identité du déclencheur) ; `miryad-core/events`.

## Functional Requirements

- **FR-1 - MUST:** Une liaison associe une source — `schedule` (intervalle en secondes, 10 s à 30 jours ; l'expression cron est reportée, `OI-7`) ou `event` (type et filtre sur la portée) — à une définition de workflow, avec la charge utile transmise comme variable de run (`vars`). Pas de gabarit de mappage en v1 (`OI-3`).
    - **Source:** user instruction, 2026-11-24
    - **Verified by:** `AC-1`

- **FR-2 - MUST:** Deux origines : des liaisons **internes**, déclarées par la crate au montage (réconciliation d'embedding, interrogation des flux), actives sans intervention et non supprimables par l'API ; des liaisons **de données**, lignes de `miryad_workflow_triggers` administrables en REST et MCP comme les définitions de workflow.
    - **Source:** user instruction, 2026-11-24 (« install = prêt à l'emploi ») ; reformulé et confirmé le jour même
    - **Verified by:** `AC-2`

- **FR-3 - MUST:** Un run déclenché reçoit un `run_key` **dérivé** de (liaison, identifiant d'événement ou créneau horaire) : un rejeu ne crée pas de second run, Restate n'exécutant `run` qu'une fois par clé (mesuré, `DEC-2`). Garantie : exactement un run par (liaison, événement) dans la fenêtre de rétention de Restate (1 jour par défaut) ; au-delà, l'état de remise en base (`miryad-core/events#FR-3`) est la garde. Cela exige une variante de `trigger_run` qui accepte une clé fournie : la règle « jamais de clé fournie par l'appelant » (`SpecDD /src/workflow/client.sdd`, `Must not`, et `workflow#AC-4`) vise l'appelant général et est amendée pour ce seul chemin (`DEC-4`).
    - **Source:** user instruction, 2026-11-24 ; mesure du 2026-11-24 (`DEC-2`) ; **correction** : la première rédaction citait `workflow#AC-4` comme acceptant une clé fournie, c'est l'inverse
    - **Verified by:** `AC-3`

- **FR-4 - MUST:** Un run déclenché porte un `subject` explicite (`miryad-core/workflow#FR-10`) : celui du propriétaire de la liaison pour une liaison de données ; un `subject` système pour une liaison interne. Une liaison ne peut lancer qu'une définition que son propriétaire peut lancer.
    - **Source:** `miryad-core/workflow#FR-10` ; `miryad-core/lymaille#FR-9`
    - **Verified by:** `AC-4`

## Design Decisions

- **DEC-1 - L'horloge est un objet virtuel Restate qui se replanifie** (2026-11-24)
    - **Context:** `workflow` n'avait aucun déclencheur temporel ; une boucle `tokio` par réplique ne vaut pas mieux que le chemin dégradé que le développeur principal a écarté.
    - **Decision:** une liaison `schedule` est un objet virtuel Restate (clé = identifiant de la liaison) : `start` idempotent par un drapeau d'état, `run` qui se replanifie par `send_after`. Patron fourni par l'exemple `cron.rs` du SDK. Mesuré le 2026-11-24 sur Restate 1.8.1 et `restate-sdk` 0.12.1 : `start` appelé deux fois ne crée qu'une chaîne ; deux clés donnent deux chaînes indépendantes ; la mort du service en plein cycle suspend la chaîne, qui reprend à la relance sans rafale de rattrapage.
    - **Consequences:** `start` est appelé au démarrage de chaque réplique pour chaque liaison interne (idempotent). Un échec terminal d'un tick ne doit pas rompre la chaîne : le tick **se replanifie d'abord**, puis lance le travail comme run distinct (`FR-3`). Voir `OI-1` pour la pause de Restate.
    - **Source:** mesure du 2026-11-24 ; `restate-sdk` 0.12.1, `examples/cron.rs`

- **DEC-2 - Une clé de workflow rejouée n'exécute rien de plus** (2026-11-24)
    - **Context:** la garantie « exactement un run » repose sur le comportement de Restate, pas sur celui de la crate.
    - **Decision:** mesuré le 2026-11-24 (Restate 1.8.1) : trois `POST /Wf/{clé}/run/send` identiques rendent `Accepted` puis `PreviouslyAccepted` avec le même `invocationId` et un seul run exécuté, y compris après la fin du run ; une autre clé exécute un run distinct.
    - **Consequences:** la rétention des clés terminées vaut 1 jour par défaut (`workflow_completion_retention`) ; au-delà, la même clé pourrait relancer un run (`FR-3`).
    - **Source:** mesure du 2026-11-24

- **DEC-3 - Un run interne porte le `subject` constant `system`, sans droit** (2026-11-24, solde `OI-2`)
    - **Context:** `miryad-core/workflow#FR-10` interdit tout `subject` par défaut implicite ; les steps des liaisons internes (interrogation des flux, réconciliation d'embedding) accèdent à la base directement et n'agissent pas par RBAC.
    - **Decision:** le `subject` d'un run de liaison interne vaut la constante réservée `users::user::SYSTEM_SUBJECT` (`"miryad:system"`), explicite et tracé ; les steps internes sont des kinds Rust de la crate.
    - **Consequences:** le refus est **central** : `Identity::resolve` (`SpecDD /src/lymaille/identity.sdd`) refuse ce `subject` avant toute requête et `resolve_user` (`SpecDD /src/users/user.sdd`) ne crée jamais d'utilisateur qui le porte, de sorte que le `subagent` de `lymaille` et les modules d'hôte, qui résolvent par `Identity`, le refusent sans amendement propre : un run interne ne peut ni emprunter les droits d'un utilisateur ni en posséder. Raison du préfixe `miryad:` : un `subject` de l'IdP est une chaîne opaque, un nom simple (`system`) pourrait être celui d'un utilisateur réel.
    - **Source:** user instruction, 2026-11-24

- **DEC-4 - Variante `pub(crate)` de `trigger_run` avec clé fournie** (2026-11-24, solde `OI-6`)
    - **Decision:** `trigger_run` reste inchangé (UUID neuf, clé refusée) ; une fonction `pub(crate)` `trigger_run_keyed(clé, …)` n'est appelable que dans la crate et rend `{handle, already_accepted}` selon la réponse de Restate (`Accepted` ou `PreviouslyAccepted`). Le refus de `SpecDD /src/workflow/client.sdd` (`Must not`) et `workflow#AC-4` vise l'API publique seulement.
    - **Consequences:** aucune rupture de la signature publique ; `client.sdd` et `workflow.md#AC-4` sont amendés.
    - **Source:** user instruction, 2026-11-24

- **DEC-5 - L'horloge est un composant unique du module `workflow`** (2026-11-24)
    - **Decision:** l'objet virtuel `Periodic` de `SpecDD /src/workflow/periodic.sdd` tient toutes les chaînes récurrentes de la crate (clé `préfixe:identifiant`) ; `events` (dispatcher, clé `events:dispatch`), `triggers` (liaisons horaires, clé `triggers:{id}` ou `triggers:internal-{nom}`) et plus tard `feeds` et `embedding` n'enregistrent qu'une `PeriodicJob`. Le tick se replanifie **d'abord**, un échec du travail est journalisé et ne rompt jamais la chaîne.
    - **Consequences:** un seul endroit à tester contre Restate ; `workflow` expose un service de plus que l'hôte lie à son endpoint.
    - **Source:** mesure du 2026-11-24 (`DEC-1`)

- **DEC-6 - Une tâche de synchronisation tient les chaînes en vie** (2026-11-24, solde en partie `OI-1`)
    - **Decision:** `triggers:sync` (intervalle 30 s par défaut) démarre de façon idempotente la chaîne de chaque liaison horaire (interne ou de données). `start` de `periodic` réarme une chaîne dont l'échéance a été dépassée de plus d'une minute (état `next_due_ms`) : une chaîne suspendue par Restate (70 tentatives puis `Pause`) est reprise au prochain passage de la synchronisation.
    - **Consequences:** une liaison créée après le démarrage commence à tirer au plus `sync_interval_secs` plus tard ; l'hôte n'appelle que `start_dispatcher` et `start_triggers` au démarrage.
    - **Source:** user instruction, 2026-11-24 ; mesure du 2026-11-24

## Acceptance Criteria

- **AC-1:** Une liaison `event` ne lance rien pour un événement d'un autre type ; une liaison `schedule` lance un run par échéance.
- **AC-2:** Les liaisons internes existent après le démarrage et un `DELETE` d'API est refusé.
- **AC-3:** Rejouer le dispatcher sur le même événement ne crée pas de second run.
- **AC-4:** Un propriétaire qui ne peut pas lancer la définition ne peut pas créer la liaison.

## Open Issues

- **OI-1:** **Chaîne suspendue par Restate.** La politique de reprise par défaut d'un service est de 70 tentatives puis `Pause` (mesuré : `on_max_attempts: Pause`) : un service injoignable plus d'environ une heure laisse un tick en pause. Le réarmement par `triggers:sync` est spécifié (`DEC-6`). **TBD :** réglage de la politique de reprise à l'enregistrement du déploiement, pour ne plus subir la pause.
- **OI-3:** **Mappage de la charge utile vers `vars`** : copie brute dans une variable `event`, ou gabarit par liaison. **TBD.**
- **OI-4:** **Rattrapage des échéances manquées** après un arrêt long. Mesuré : la chaîne `send_after` ne rattrape pas (reprise sans rafale), ce qui est un « intervalle » et non des « créneaux cron ». **TBD :** une liaison cron (créneaux) veut-elle un rattrapage ; expression cron calculée par le tick lui-même.
- **OI-5:** **`on_failure` (#26) et échecs de run déclenché** : un run déclenché qui échoue émet-il un événement `workflow.run.failed` ? Lien avec `miryad-core/workflow#OI-5`. **TBD.**
- **OI-7:** **Expression cron** : l'intervalle fixe suffit à la v1 (releases amont, réconciliation). Une liaison à créneaux cron (heure fixe du jour) demande un calcul de la prochaine échéance par le tick lui-même et un arbitrage de rattrapage (`OI-4`). **TBD :** à ouvrir au besoin.
- **OI-8:** **Liaison sur la définition d'un autre propriétaire** (administrateur, définition partagée) : en v1 une liaison ne vise que les définitions de son propriétaire (`SpecDD /src/triggers/entity.sdd`). **TBD :** à ouvrir au besoin.
