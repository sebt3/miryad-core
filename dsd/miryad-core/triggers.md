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

- **FR-5 - MUST:** Une liaison `event` ne tire que si son propriétaire est dans l'audience de l'événement à la remise (`miryad-core/events#FR-6`).
    - **Source:** user instruction, 2026-11-26
    - **Verified by:** `AC-5`

- **FR-6 - MUST:** Un intervalle modifié s'applique au plus un cycle de synchronisation plus tard, sans créer de seconde chaîne.
    - **Source:** revue du lot 1, 2026-11-26
    - **Verified by:** `AC-6`

- **FR-7 - MUST:** Une erreur de base passagère n'arrête pas une chaîne horaire et ne repousse pas son échéance d'un intervalle entier.
    - **Source:** revue du lot 1, 2026-11-26
    - **Verified by:** `AC-7`

- **FR-8 - MUST:** Une liaison `event` sur `workflow.run.finished` (`miryad-core/events#FR-8`) tire au plus une fois toutes les 10 secondes. Un tir arrivé trop tôt est retardé, jamais perdu.
    - **Source:** user instruction, 2026-11-26
    - **Verified by:** `AC-8`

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

- **DEC-6 - Les chaînes ne se mettent pas en pause ; la synchronisation les démarre** (2026-11-24, révisé le 2026-11-26)
    - **Context:** la rédaction initiale comptait sur `start` pour réarmer une chaîne passée en `Pause` après 70 essais. Une invocation en pause garde le verrou de son objet virtuel (annonce de Restate 1.5), donc le `start` suivant attendrait derrière elle (**ASSUMPTION**, non mesurée).
    - **Decision:** les handlers de `Periodic` réessaient sans fin en pratique (nombre d'essais très élevé, intervalle plafonné à environ 60 s, ramené à 10 s par `DEC-9`), par `invocation_retry_policy` déclaré dans la crate. `triggers:sync` (30 s par défaut) démarre de façon idempotente la chaîne de chaque liaison horaire ; `start` s'envoie sans attendre la fin du handler. Toute valeur qui décide d'une commande journalisée est lue dans le journal.
    - **Alternatives:** tuer l'invocation après N essais : `events:dispatch` et `triggers:sync` n'ont d'autre réarmement que le démarrage d'un réplica, et l'effet d'un `kill` sur l'envoi différé n'est pas vérifié.
    - **Consequences:** une chaîne repart seule au retour du service, sans action de l'hôte ; une liaison créée après le démarrage tire au plus `sync_interval_secs` plus tard ; l'hôte n'appelle que `start_dispatcher` et `start_triggers`.
    - **Source:** user instruction, 2026-11-24 et 2026-11-26 ; `restate-sdk-macros` 0.12.1, `struct_ast.rs`

- **DEC-7 - Les boucles sont permises et cadencées** (2026-11-26)
    - **Context:** l'enchaînement de workflows et la boucle voulue (relancer jusqu'au succès, traitement continu) sont des usages légitimes. La boucle accidentelle reste possible, surtout à deux liaisons sur le même événement, dont les runs doublent à chaque tour dans un dispatcher partagé.
    - **Decision:** aucune garde de profondeur ni d'appartenance. La cadence de `FR-8` vise les seules liaisons sur `workflow.run.finished`, unique source de boucle de la crate ; les autres événements ne sont pas bridés.
    - **Alternatives:** refuser ces liaisons ; interdire qu'une liaison tire deux fois dans une lignée ; une profondeur maximale par liaison ; ignorer les tirs en trop (garantie de `FR-3` rompue) ; cadencer tous les types (un flux bavard serait ralenti).
    - **Consequences:** une boucle qui double accumule un retard jusqu'à la désactivation de la liaison, qui solde les remises en attente. L'attente n'est pas un essai (`miryad-core/events#FR-7`). Les tirs sont tracés dans une table à part, `miryad_trigger_firings`, posée par une migration neuve : aucune exception de migration, et une remise reprise ne consomme pas deux fois la cadence.
    - **Source:** user instruction, 2026-11-26

- **DEC-8 - Le filtre de portée d'une liaison compare par segments** (2026-11-27)
    - **Context:** la comparaison de chaînes brutes fait couvrir `feeds/12` par `feeds/1`, et `workflow/deploy-prod` par `workflow/deploy`.
    - **Decision:** un filtre couvre la portée égale et ses sous-chemins, séparés par `/` ; même règle que les coupures de notifications (`miryad-core/notifications#DEC-2`).
    - **Alternatives:** un séparateur final dans les portées émises ; documenter le préfixe brut.
    - **Consequences:** plus de filtre sur un début de segment ; amende `SpecDD /src/triggers/consumer.sdd`, avant toute publication (0.5.0).
    - **Source:** user instruction, 2026-11-27

## Acceptance Criteria

- **DEC-9 - Plafond de reprise des chaînes à 10 s (2026-12-05, amende `DEC-6`)**
    - **Context:** premier passage du banc Restate des chaînes (`SpecDD /src/workflow/periodic.sdd`). Une coupure du service ne « suspend » pas la chaîne : le `run` en attente est rejoué par Restate, son intervalle d'essai doublant jusqu'au plafond `max_interval` (60 s), et il garde le verrou de l'objet — un `start` attend derrière lui. Mesuré : coupure de 15 s, premier tick ~10 s après la relance ; coupure de 75 s, aucun tick dans les 10 s qui suivent `start` (essai suivant ~36 s après la relance). Aucun doublon, aucune rafale : la reprise est seulement lente.
    - **Decision:** `max_interval = "10s"` sur les deux handlers de `Periodic` (au lieu d'environ 60 s) ; le reste de `DEC-6` est inchangé (essais sans fin en pratique, `Pause` jamais atteinte).
    - **Alternatives:** garder 60 s et amender le seul contrat (écartée : une liaison de 10 s perdrait jusqu'à six ticks après une panne) ; vérifier l'hypothèse par l'API d'administration avant de trancher (écartée : les mesures suivent la suite des essais à l'échelle près).
    - **Consequences:** reprise au plus 10 s plus un intervalle après la relance, sous `MIN_INTERVAL_SECS` (10 s) ; pendant une panne, un essai par chaîne toutes les 10 s au plus (coût négligeable) ; les `start` de `triggers:sync` (un par cycle de 30 s) attendent le `run` rejoué sans s'accumuler au-delà d'un ou deux. Solde `OI-1`.
    - **Source:** user instruction, 2026-12-05 ; banc `tests/workflow_periodic.rs` du 2026-12-05

- **AC-1:** Une liaison `event` ne lance rien pour un événement d'un autre type ; une liaison `schedule` lance un run par échéance.
- **AC-2:** Les liaisons internes existent après le démarrage et un `DELETE` d'API est refusé.
- **AC-3:** Rejouer le dispatcher sur le même événement ne crée pas de second run.
- **AC-4:** Un propriétaire qui ne peut pas lancer la définition ne peut pas créer la liaison.
- **AC-5:** Deux liaisons sur le même type, un seul propriétaire dans l'audience : un seul run.
- **AC-6:** Un intervalle ramené de 30 jours à une minute tire dans les minutes qui suivent, une fois par échéance.
- **AC-7:** Une erreur de base à l'échéance d'une liaison mensuelle ne fait pas sauter le mois.
- **AC-8:** Une liaison qui se relance sur sa propre fin de run produit au plus un run par tranche de 10 secondes ; deux fins de run simultanées donnent à terme deux runs.

## Open Issues

- **OI-1:** **Soldé le 2026-12-05** par `DEC-9` (banc : la chaîne n'est jamais suspendue, le `run` est rejoué sous le plafond `max_interval`, ramené à 10 s ; aucun plafond serveur atteint en 75 s de coupure). Énoncé d'origine : **Politique d'essais à prouver.** Arbitrée par `DEC-6` ; la politique par défaut mesurée est de 70 tentatives puis `Pause`. **TBD, au banc avant livraison :** plafond éventuel imposé par le serveur Restate au nombre d'essais, et reprise d'une chaîne après une coupure plus longue que la politique par défaut ; accumulation des `start` en file pendant qu'une chaîne rejoue un tick (un par cycle de synchronisation).
- **OI-3:** **Soldé le 2026-12-06 (user instruction)** : copie brute sous `event = {id, kind, scope, payload}` (`SpecDD /src/triggers/model.sdd`, `event_vars`) ; un gabarit par liaison viendrait en additif, sur besoin. Énoncé d'origine : **Mappage de la charge utile vers `vars`** : copie brute dans une variable `event`, ou gabarit par liaison.
- **OI-4:** **Rattrapage des échéances manquées** après un arrêt long. Mesuré : la chaîne `send_after` ne rattrape pas (reprise sans rafale), ce qui est un « intervalle » et non des « créneaux cron ». **TBD :** une liaison cron (créneaux) veut-elle un rattrapage ; expression cron calculée par le tick lui-même.
- **OI-5:** **Soldé le 2026-12-06 (user instruction)** par `miryad-core/events#FR-8` : la fin d'un run, en succès comme en échec, émet `workflow.run.finished` (`outcome`, portée `workflow/{nom}/{succeeded|failed}`) ; une liaison filtrée sur la portée `workflow/{nom}/failed` reçoit les échecs, aucun `workflow.run.failed` séparé n'existe. **Limite connue :** l'audience d'un run est l'utilisateur qui l'a déclenché ; un run interne (interrogation de flux, réconciliation) n'en a pas et son échec ne déclenche aucune liaison ; le message d'erreur n'est jamais dans la charge utile. Énoncé d'origine : `on_failure` (#26) et échecs de run déclenché ; lien avec `miryad-core/workflow#OI-5`.
- **OI-7:** **Expression cron** : l'intervalle fixe suffit à la v1 (releases amont, réconciliation). Une liaison à créneaux cron (heure fixe du jour) demande un calcul de la prochaine échéance par le tick lui-même et un arbitrage de rattrapage (`OI-4`). **TBD :** à ouvrir au besoin.
- **OI-8:** **Liaison sur la définition d'un autre propriétaire** (administrateur, définition partagée) : en v1 une liaison ne vise que les définitions de son propriétaire (`SpecDD /src/triggers/entity.sdd`). **TBD :** à ouvrir au besoin.
