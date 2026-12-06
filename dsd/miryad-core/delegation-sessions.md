# Solution Design: Délégation dans les sessions interactives

## Objective

Permettre à l'agent principal d'une session interactive `Work` de déléguer des tâches à des sous-agents batch et de se faire notifier par des watchers et des minuteurs, en montant dans l'hôte les mécanismes de `lymaille` (`agent-sessions/delegation`) que les sessions n'assemblent pas aujourd'hui.

## Scope and Non-goals

- **Ouverte le 2026-12-06** (user instruction), à la demande de l'hôte `vanyline` : des sessions interactives avec des LLM, hors Matrix, qui ne peuvent pas fonctionner sans délégation. Dans la 0.5.0 (`DEC-1`) ; **rien n'est spécifié ni implémenté**. Solde la part « délégation » de `miryad-core/memoire-semantique#OI-9`.
- Couvre : le module `delegate` de l'agent principal et le module `result` du sous-agent ; le lanceur de sous-agents de l'hôte ; le limiteur de requêtes simultanées par profil de modèle ; le registre des runs et sa persistance avec la session ; les watchers, les minuteurs et les sources d'événements fournies par `lymaille` ; l'avance périodique (`tick`) ; le relais des événements de délégation vers les flux de la session ; le module `todo` qui nourrit une source d'événements et que les sous-agents portent déjà ; l'épinglage d'une session armée et ses bornes ; le tour lancé par un watcher ; la pompe des notifications MCP.
- **Non-goal :** l'outil d'inspection `rhai_prod_inspect` pour les sessions `Work` (`DEC-4`). Les sessions `Config` le gardent, inchangé.
- **Non-goal :** un compteur de requêtes partagé entre réplicas (`DEC-3`, `CON-3`).
- **Non-goal :** le MessageBoard de `lymaille` (idée réservée sans cas d'usage) ; le montage de modules amont dans un script.
- Inclus (arbitré le 2026-12-06) : le lancement automatique d'un tour par un watcher (`FR-9`, `DEC-5`) et le relais des notifications des serveurs MCP du contexte vers les watchers (`FR-10`).

## Applicable Domain Requirements

`miryad-core#CON-1`, `CON-4`, `CON-5` ; `miryad-core/lymaille#FR-4`, `FR-9`, `FR-11`, `DEC-24` ; `miryad-core/workflow` (l'assemblage batch du pas `subagent`, réutilisé). Côté `lymaille` : `agent-sessions#BR-2`, `BR-6`, `BR-8`, `DEC-4`, `DEC-8` et `agent-sessions/delegation#FR-1` à `FR-15`.

## Current State and Target State

- **État :** les sessions interactives n'enregistrent ni `delegate`, ni watchers, ni minuteurs, ni `todo`. Seul le pas de workflow `subagent` exécute un sous-agent, en run batch autonome ; une session `Config` ne délègue pas (`agent-sessions#BR-8`).
  Observed in: `src/lymaille/interactive/assemble.sdd`, `src/workflow/subagent_step.sdd`, 2026-12-06.
- **`lymaille` 0.5.2 livre tout le domaine** : `delegate_module`, `result_module`, `RunRegistry` (handles, annulation propagée, restauration), `InferenceLimiter` (`tick`, compteur local ou trait `RequestCounter`), `EventHub`, `TimerSource`, `WatcherSet`, `run_batch`. Il n'exécute rien seul : l'hôte fournit le `SubagentLauncher`, appelle `tick`, persiste l'état de session (`set_watchers`, `set_run_handles`) et branche les sources.
  Source : `lymaille` 0.5.2, `src/delegation/*.rs`, `src/session/state.rs`, `dsd/agent-sessions/delegation.md`, lus le 2026-12-06. **Non vérifié :** la persistance des minuteurs (`TimerSource::restore`) ; à lire avant la spec.
- **Cible :** une session `Work` dont l'agent principal déclare des sous-agents délègue, attend ou lit un résultat, annule, arme un watcher ou un minuteur ; tout est persisté avec la session et repris à la restauration.

## Functional Requirements

- **FR-1 - MUST:** Une session `Work` monte `delegate` pour son agent principal quand la définition de l'agent déclare des sous-agents ; ce module n'existe jamais dans le moteur d'un sous-agent ni dans une session `Config`.
    - **Source:** `agent-sessions/delegation#FR-1`, `FR-2` ; `agent-sessions#BR-8` ; user instruction, 2026-12-06
    - **Verified by:** `AC-1`

- **FR-2 - MUST:** Un sous-agent lancé depuis une session s'exécute sous le **principal de la session** : il n'a jamais de droit que l'utilisateur n'a pas. Son assemblage réutilise celui du pas `subagent`, sans le dupliquer.
    - **Source:** `miryad-core#CON-4` ; `miryad-core/workflow` ; **ASSUMPTION** : l'assemblage batch est réutilisable tel quel par un lanceur, à confirmer à la spec
    - **Verified by:** `AC-2`

- **FR-3 - MUST:** Le nombre de requêtes simultanées vers un moteur d'inférence est limité par le profil de modèle de la session, avec un compteur **local au processus** ; l'agent principal reçoit la capacité réelle de sous-agents parallélisables. La limite est un plafond par processus, pas par déploiement (`CON-3`).
    - **Source:** `agent-sessions/delegation#FR-11`, `FR-13` ; user instruction, 2026-12-06 (`replicas = 1`)
    - **Verified by:** `AC-3`

- **FR-4 - MUST:** Les handles de runs en cours, les watchers et les minuteurs sont persistés avec la session. À la restauration, un run non terminé produit un événement de fin « interrompu » qui porte la référence de sa session, et une échéance manquée se déclenche une fois.
    - **Source:** `agent-sessions/delegation#FR-12`, `FR-14`
    - **Verified by:** `AC-4`

- **FR-5 - MUST:** Un watcher ou un minuteur arme une notification injectée dans le tour suivant de la session. Les sources fournies par `lymaille` (fin d'un sous-agent, changements de `todo` et de `Memory`, minuteurs ; les notifications des serveurs MCP si le montage les relaie) sont branchées ; le prédicat reste évalué dans le moteur isolé de `lymaille`.
    - **Source:** `agent-sessions/delegation#FR-8`, `FR-10` ; user instruction, 2026-12-06 (délégation complète)
    - **Verified by:** `AC-5`

- **FR-6 - MUST:** Une session qui porte un run de sous-agent en cours, un watcher ou un minuteur armé n'est pas déchargée par l'expiration d'inactivité (`idle_ttl`) tant que cet état dure ; ce délai ne fait jamais perdre un run actif. Le nombre de sessions épinglées par processus et la durée d'un épinglage sont bornés, par des valeurs que l'hôte règle (`DEC-2`) ; au-delà, la session retombe sur le rattrapage de `FR-4` et une trace le dit.
    - **Source:** user instruction, 2026-12-06 (`DEC-2`)
    - **Verified by:** `AC-6`

- **FR-7 - MUST:** Les événements de délégation (démarrage et fin de run, notification de watcher) sont relayés sur le flux de la session sous une forme **typée**, dans la limite de taille des événements de session ; la tâche confiée au sous-agent et son résultat n'y figurent jamais, comme dans `LaunchRequest`.
    - **Source:** `agent-sessions/delegation#FR-6` ; `src/lymaille/interactive/event.sdd` (aujourd'hui `SessionEventKind::Other { name }`)
    - **Verified by:** `AC-7`

- **FR-8 - MUST:** Le module `todo` est monté dans les sessions `Work` : les sous-agents en portent déjà un (`agent-sessions/delegation#FR-3`) et ses changements sont une source d'événements par défaut.
    - **Source:** `agent-sessions/delegation#FR-3`, `FR-10` ; **ASSUMPTION** : `todo` n'ajoute pas de surface hors de la session, à confirmer à la spec
    - **Verified by:** `AC-5`

- **FR-9 - MUST:** Un watcher dont l'action est `LaunchTurn` fait lancer un tour de l'agent principal de sa session avec le message fixe posé à sa création, **sous le `subject` de la session** (le principal est reconstruit, `CON-2`), par le même `SessionManager` que le tour d'un humain. Les garde-fous de `DEC-5` s'appliquent.
    - **Source:** `agent-sessions/delegation#FR-8` (« demander à l'hôte d'en lancer un ») ; user instruction, 2026-12-06
    - **Verified by:** `AC-8`

- **FR-10 - MUST:** Les notifications que les serveurs MCP du contexte de la session émettent alimentent la source d'événements des watchers de cette session : une pompe de l'hôte, qui ouvre ces clients à l'épinglage de la session (`DEC-6`), relit `next_notification` de chacun et notifie le concentrateur, sans que le contenu d'une notification entre dans une trace ou un événement de session.
    - **Source:** user instruction, 2026-12-06 ; `lymaille` 0.5.2, `src/modules/mcp.rs` (`McpNotification`), `src/modules/mcp_client.rs` (`NotificationRelay`)
    - **Verified by:** `AC-9`

## Design Decisions

- **DEC-1 - Dans la 0.5.0, avant le tag** (2026-12-06)
    - **Context:** monter la délégation ajoute des dépendances à `AssembleDeps` et à `SubagentDeps` ; or `miryad-core/lymaille#OI-15` (modules amont, tâche L1) casse déjà ces littéraux pour la 0.5.0 non publiée.
    - **Decision:** la délégation rejoint la 0.5.0, avec L1 et le pont Matrix (`miryad-core/matrix`). Les nouvelles dépendances forment **un seul** champ (`Option` ; `None` laisse le comportement actuel), pour que la suite n'en casse plus.
    - **Consequences:** rupture de littéral notée au CHANGELOG ; le tag attend ce lot ; la tâche R est rouverte.
    - **Source:** user instruction, 2026-12-06

- **DEC-2 - L'état armé épingle la session en mémoire, avec des bornes** (2026-12-06)
    - **Context:** un minuteur ou un run ne s'exécute que dans un processus qui a la session chargée ; `idle_ttl` (30 min) la déchargerait.
    - **Decision:** `FR-6`. Sans état armé, le déchargement reste inchangé ; avec, la session reste chargée et le rattrapage de `FR-4` ne sert qu'au redémarrage ou au dépassement d'une borne. Plafond de sessions épinglées par processus et durée maximale d'épinglage : valeurs par défaut conservatrices, réglées par l'hôte (valeurs fixées à la spec).
    - **Consequences:** la mémoire d'un processus croît avec le nombre de sessions armées, dans la limite du plafond ; au-delà, retour au rattrapage, sans perte (le run non terminé devient « interrompu »).
    - **Source:** user instruction, 2026-12-06

- **DEC-3 - Compteur local, un réplica** (2026-12-06)
    - **Decision:** `LocalCounter`, `replicas = 1` pour la prochaine livraison, documenté (`CON-3`) ; le trait `RequestCounter` de `lymaille` reste la couture d'un compteur partagé, additif.
    - **Source:** user instruction, 2026-12-06

- **DEC-5 - Garde-fous du tour lancé par un watcher** (2026-12-06)
    - **Context:** un tour automatique est un chemin d'exécution sans appelant humain : il consomme des jetons d'inférence, peut armer d'autres watchers (boucle) et se déclenche en rafale si la source émet vite.
    - **Decision:** (a) un tour déjà actif sur la session (`TurnGate`) ne s'interrompt pas : le lancement est **différé**, et les lancements en attente se **fusionnent** en un seul ; (b) un **intervalle minimal** entre deux tours automatiques d'une session et un **plafond horaire** par session, valeurs par défaut conservatrices réglées par l'hôte ; (c) un tour automatique est **marqué** comme tel dans les événements de session, avec le watcher qui l'a lancé ; (d) le plafond atteint désarme le watcher et émet un événement, sans retentative muette.
    - **Consequences:** un agent qui s'arme en boucle est borné par (b) ; l'utilisateur voit pourquoi un tour a eu lieu ; un watcher désarmé doit être réarmé par l'utilisateur ou l'agent.
    (e) **Rôles MCP en auth `forward` absents du tour automatique** : un tour sans humain n'a pas de jeton à transmettre ; seuls les rôles en auth `static` y sont montés, une trace dit les rôles retirés. Aucun jeton n'est conservé ni réutilisé hors de la présence de l'utilisateur.
    - **Source:** user instruction, 2026-12-06

- **DEC-6 - Les clients MCP s'ouvrent au chargement de la session épinglée** (2026-12-06)
    - **Context:** une notification MCP ne sort d'un client qu'une fois la connexion ouverte (premier appel ou listage) ; sans ouverture, un watcher sur la sandbox ne verrait rien avant le premier usage.
    - **Decision:** à l'épinglage d'une session, la pompe ouvre les clients MCP de ses rôles (`FR-10`). Pour un rôle en auth `forward`, l'ouverture exige le jeton d'un tour humain : elle se fait quand la session est chargée par un humain (ouverture, message) ; une session restaurée **sans** humain (redémarrage du processus) n'ouvre que les rôles `static`, et les rôles `forward` s'ouvrent au tour humain suivant. Aucun jeton n'est conservé (`DEC-5` (e)).
    - **Consequences:** une connexion MCP par rôle et par session épinglée, bornée par le plafond de `DEC-2` (20 par défaut) ; après un redémarrage, un watcher sur une source `forward` reste muet jusqu'au retour de l'utilisateur ; à documenter dans le CHANGELOG.
    - **Source:** user instruction, 2026-12-06, retenue contre la recommandation « au mieux, rôles déjà connectés » ; lecture `forward` (jeton d'un tour humain) de l'assistant, **à confirmer**

- **DEC-4 - L'inspection reste propre à la session `Config`** (2026-12-06, solde la part « inspection » d'`memoire-semantique#OI-9`)
    - **Decision:** `rhai_prod_inspect` n'est pas monté dans les sessions `Work` : leur action passe par le serveur MCP du contexte, et la séparation des rôles (`agent-sessions#BR-8`) tient.
    - **Source:** user instruction, 2026-12-06

## Constraints and Pitfalls

- **CON-1:** Le module de délégation n'existe pas dans le moteur d'un sous-agent : garanti par le type de session (`lymaille`), jamais par une vérification à l'exécution. Le lanceur ne doit pas l'y réintroduire.
- **CON-2:** Une session ne persiste que le `subject` de son utilisateur ; le principal est reconstruit à chaque appel (`miryad-core/lymaille#DEC-24`). Un run restauré et un watcher rejoué se relisent donc sous les **droits courants**, pas ceux d'avant.
- **CON-3:** `replicas = 1` : `lymaille` ne détecte aucun conflit entre processus (dernier `save` gagne) et le compteur de requêtes est local ; deux réplicas doubleraient la limite du profil et pourraient écraser l'état d'une session. À documenter dans le CHANGELOG et le README.
- **CON-4:** La tâche confiée à un sous-agent est une entrée : elle ne va dans aucun événement, erreur ni trace (`LaunchRequest`).

## Acceptance Criteria

- **AC-1:** Une session `Work` dont l'agent déclare des sous-agents expose `delegate` ; une session `Config` et un sous-agent ne l'exposent pas.
- **AC-2:** Un sous-agent lancé depuis une session ne lit que ce que le principal de la session lit.
- **AC-3:** Avec un profil à 8 requêtes dont 2 consommées au démarrage, l'agent principal annonce 5 sous-agents ; une neuvième requête simultanée est mise en file.
- **AC-4:** Une session sauvegardée avec un run en cours puis restaurée reçoit un événement « interrompu » ; une échéance de minuteur manquée se déclenche une fois, avec son retard.
- **AC-5:** Un watcher dont le filtre accepte un événement injecte une notification au tour suivant ; un filtre qui refuse n'injecte rien ; un changement de `todo` alimente la source correspondante.
- **AC-6:** Une session avec un run en cours n'est pas déchargée par l'inactivité ; sans état armé, elle l'est.
- **AC-7:** Les événements de délégation d'une session sont typés sur son flux ; ni la tâche ni le résultat n'y figurent.
- **AC-8:** Un watcher `LaunchTurn` lance un tour sous le `subject` de la session ; un tour déjà actif le diffère, des lancements en attente se fusionnent, et le plafond atteint désarme le watcher avec un événement.
- **AC-9:** Une notification émise par un serveur MCP du contexte atteint les watchers de la session ; son contenu n'apparaît dans aucune trace.

## Open Issues

- **OI-1:** **Soldé le 2026-12-06 (user instruction)** : garde-fous du tour automatique (`DEC-5`) par défaut à **10 s** d'intervalle minimal et **60 tours par heure** et par session, réglables par l'hôte. Risque connu : une boucle fait jusqu'à 60 appels d'inférence avant d'être coupée ; la valeur est celle du développeur principal, retenue contre la recommandation de 60 s et 10 tours par heure.
- **OI-2:** **Soldé le 2026-12-06 (user instruction)** : épinglage (`DEC-2`) par défaut à **20 sessions** par processus et **4 h** par épinglage, réglables par l'hôte. **TBD :** mesurer à la spec l'empreinte d'une session chargée avec ses connexions MCP (`DEC-6`) pour confirmer que 20 tient dans la mémoire du pod.
- **OI-3:** **Persistance des minuteurs** (relevé le 2026-12-06, `lymaille` 0.5.2) : `TimerSource::timers()` rend les minuteurs « pour les persister avec la session » et `restore(timers, now)` les relit, mais `SessionState` n'a un emplacement que pour les watchers (`set_watchers`), les handles de runs (`set_run_handles`) et la todo : **aucun pour les minuteurs**. **Arbitré le 2026-12-06 (user instruction) :** emplacement amont, demandé par `sebt3/lymaille#31` (additif, une 0.5.x) ; l'hôte ne persiste pas les minuteurs lui-même. **Dépendance :** la spec et le code de la persistance des minuteurs attendent cette version de `lymaille` ; le reste du lot n'en dépend pas. **TBD :** le numéro de version amont et la date.
- **OI-4:** **Soldé le 2026-12-06 (lu dans `lymaille` 0.5.2)** : `RmcpConnector::next_notification` attend indéfiniment quand le serveur n'envoie rien et ne rend `None` que si le canal est fermé ; la file est **bornée** et une notification est perdue quand elle est pleine ; la méthode par défaut du trait rend `None` aussitôt (connecteur sans notifications), donc la pompe sort sur `None` et ne boucle jamais. `mount_role` (`src/lymaille/mcp_mount.rs`) construit le connecteur avant de le donner à `mcp_module` : l'amendement de `src/lymaille/mcp_mount.sdd` fait garder un `Arc` du connecteur à la pompe. La connexion s'ouvre au premier appel ou listage, d'où `DEC-6`.
- **OI-6:** **Chemin de montage** (2026-12-06) : `lymaille` 0.5.2 offre une façade `SessionHost` qui monte `delegate` et `result` (`with_delegate`, `with_result`) mais ne couvre ni les watchers, ni les minuteurs, ni le `tick`, ni le tour automatique ; l'hôte miryad assemble à la main (`lymaille#29`, 0.6). **Arbitré le 2026-12-06 (user instruction) :** l'issue `sebt3/lymaille#32` demande à la façade de couvrir ces quatre points, pour la prochaine release amont. **TBD :** le chemin retenu (façade ou assemblage à la main) dépend de ce que cette release livre ; la spec de montage attend la réponse amont, et `OI-3` (`lymaille#31`) voyage avec elle.
- **OI-5:** **Forme typée des événements** (`FR-7`) : variantes du hub, export TypeScript pour l'hôte (`SessionEventKind::Other` perd aujourd'hui le contenu). **TBD :** à la spec ; amendement de `src/lymaille/interactive/event.sdd`.

## References

- `miryad-core/lymaille` ; `miryad-core/memoire-semantique#OI-9` ; `miryad-core/workflow` (pas `subagent`).
- `lymaille` 0.5.2, `dsd/agent-sessions/delegation.md`, `dsd/agent-sessions/session.md`.
- `vanyline`, `dsd/app/sessions.md` (hôte consommateur ; la délégation n'y est pas encore écrite).
