# SpecDD project specific overrides

## Flux de développement : SpecDD + test-first (TTD)

Unité de travail : une spec `.sdd`. Règle absolue : pas de code sans spec approuvée par
Sébastien, pas d'implémentation avant les tests dérivés de la spec.

1. **Spec** — la spec de la cible existe et est revue : rédigée en session avec l'agent
   `spec-dd`, ou produite en reverse-engineering par `spec-reverse` puis relue attentivement
   par Sébastien (le comportement accidentel du code existant ne devient un contrat qu'après
   cette relecture).
2. **Test d'abord** — l'agent `implementer` convertit d'abord chaque `Scenario` de la spec en
   test, et les fait compiler et échouer pour la bonne raison (comportement manquant, pas
   erreur de construction). Il ne touche pas encore au comportement de production.
3. **Implémentation** — le minimum de code qui fait passer les tests, strictement dans le
   périmètre `Owns` / `Can modify` de la spec.
4. **Validation** — l'agent `validator` relit spec ↔ code ↔ tests puis relance la batterie
   complète (tests et harnais sur chaque combinaison de features, fmt — voir `./tooling.sdd`)
   et produit une synthèse.
5. **Clôture** — les `Tasks` passent à `[x]` seulement après synthèse verte ; spec, code et
   tests avancent ensemble, sans `[x]` décoratif.

## Cycle d'implémentation

Un cycle traite **une tâche** (une case `Tasks` d'une spec) et se termine par **un commit**. Il s'enchaîne sans
interaction avec le développeur principal :

```
implémentation (tests rouges → code vert) → validation → case cochée + questions écrites dans la spec → commit
```

1. **Implémentation** — `implementer` : tests d'abord depuis les `Scenario`, puis le minimum de code (flux ci-dessus).
2. **Validation** — `validator` : spec ↔ code ↔ tests et batterie complète. Un FAIL renvoie à l'étape 1 (au plus deux reprises),
   puis la tâche reste `[ ]` et son écart est écrit comme `[!]` (voir 3).
3. **Clôture dans la spec** — sur synthèse PASS : la case passe à `[x]` avec une ligne « Validé AAAA-MM-JJ (synthèse) ». Les questions
   rencontrées pendant le cycle sont écrites **dans les `Tasks` de la spec concernée**, sous la case, et nulle part ailleurs :
   - `[?]` **question** : un choix qui n'altère pas le contrat observable (nommage interne, wording sans contrat, ordre de tests). Le cycle
     poursuit avec le choix le plus conservateur, écrit dans la ligne (« choix provisoire : … »), avec les options et une recommandation.
   - `[!]` **question bloquante** : elle change un `Must`, un `Scenario`, un code d'erreur, la sécurité, un schéma ou une décision
     d'architecture, ou bien un écart spec ↔ code ne se résout que par une décision. La tâche concernée n'est **pas** implémentée sur ce
     point (case `[ ]`) ; le cycle passe à une tâche indépendante ou s'arrête. En cas de doute sur la nature, c'est `[!]`.
4. **Commit** — un commit par case cochée (spec, code et tests ensemble). Le message cite les `[?]`/`[!]` laissés ouverts. Pas de `git push`.

Le développeur principal traite ensuite **toutes** les `[?]`/`[!]` d'un lot ensemble (`grep -rn "\[[?!]\]" src/`). Une réponse est recopiée
dans la spec avec la mention de qui l'a donnée ; tant qu'elle n'est pas donnée, rien ne s'écrit « arbitré par … ».

Pendant un cycle, on **n'ajoute que** des lignes `[?]`/`[!]` dans les `Tasks` : ni `Must`, ni `Scenario`, ni `dsd/`, ni `AGENTS.md`, ni
exception de migration ne sont modifiés (domaine du développeur principal). Une spec ne s'adapte pas au code pour faire passer une tâche :
l'écart est un `[!]`.

## Règle : une spec par fichier source

- Un fichier de `src/` = une spec `.sdd` du même basename dans le même répertoire
  (`src/foo.rs` ↔ `src/foo.sdd`), couvrant **tout** son comportement observable : `Purpose`,
  `Exposes`, `Accepts`, `Returns`, `Raises`, `Handles`, `Must`, `Must not`, `Depends on`,
  `Scenario`, `Done when`. Une description partielle n'est pas une spec.
- Un `mod.rs` a sa spec `mod.sdd` dans le répertoire du module : contrat d'agrégation
  (déclarations de sous-modules, gating `#[cfg(feature = ...)]`, ré-exports, erreurs et états
  partagés). Elle n'owne que son `mod.rs` — chaque enfant garde sa propre spec.
- Une spec par fichier de migration (`src/migration/m20260822_000001_*.sdd`, etc.) : une
  migration committée est un contrat de schéma immuable, corrigé par la migration suivante et
  jamais réécrit. Sa spec décrit `up`/`down`, les tables/colonnes/index posés, le préfixe
  `miryad_*` et le comportement en remontée partielle.
- Regrouper 2 à 3 fichiers dans une seule spec n'est admis que si ils forment **un seul
  contrat** (le fichier regroupé n'a pas de comportement indépendant de son hôte). La
  justification du regroupement va dans `Purpose` de la spec. Par défaut : une spec par fichier.
- Les tests `#[cfg(test)] mod tests` sont régis par la spec de leur fichier source. Ils vivent
  dans ce fichier tant qu'il reste lisible ; au-delà d'environ 2 000 lignes, le module sort dans
  son propre fichier (`src/foo.rs` → `mod tests;` → `src/foo/tests.rs` ; pour un `mod.rs`,
  `tests.rs` à côté). Un tel fichier de tests (ou de fixtures `#[cfg(test)]`) n'a **pas de spec
  propre** : la spec du fichier hôte le possède et en autorise l'édition.
- Un fichier de `tests/` (crate d'intégration séparée) n'a pas de spec propre : il est
  rattaché par `Owns` ou `Can modify` à la spec du contrat inter-surface qu'il exerce
  (`tests/resource.rs` est rattaché à `./src/resource.sdd`). **Un fichier de `tests/` a un seul
  propriétaire** (`Owns` ou `Can modify`, jamais deux specs) ; les autres specs qui y logent des
  tests le citent en `References`, sans autorité d'édition.
- Hors `src/` : spec racine `miryad-core.sdd`, harnais de toolchain `tooling.sdd` (rustfmt +
  `[lints]`), CI `.github/workflows/workflows.sdd`. Une spec sans fichier source
  correspondant est légitime pour ces artefacts de configuration ; l'inverse (source sans
  spec) est interdit : on écrit la spec d'abord, jamais le code d'abord.

## Où vit le contexte

- La spec `.sdd` est le **contrat** : ce qui est dû, ce qui est interdit, ce qui est prouvé
  par un test. C'est l'autorité pour implémenter et pour vérifier.
- `./dsd/` est la **bibliothèque DSD** (plugin SpecDD, règles dans `.specdd/plugins/**/dsd/plugin.md`) : le
  Domain `miryad-core` et une Solution par surface. Elle porte le pourquoi (exigences tracées, décisions `DEC-`,
  pièges de dépendances constatés dans le source des amont) et le reste à arbitrer (Open Issues, `TBD`). Flux d'une
  évolution : Domain, puis Solution, puis specs `.sdd`, puis code. Elle ne remplace jamais un contrat et ne se
  substitue pas à une spec : une exigence DSD se réalise par la conséquence locale d'une spec (`Realized by`).
- Un gap repéré par un agent n'entre pas dans les Open Issues d'une Solution sans décision explicite de Sébastien
  sur sa priorité.
- Il n'y a plus de design de feature dans `docs/features/` : le design se rédige dans la spec
  `.sdd` de la cible et dans ses `Tasks`.

## Contrats transverses (imposés à toute spec de `src/`)

- Erreurs : code unique `MRD-<DOMAINE>-NNN` (`MRD-AUTH-001`, `MRD-REST-012`, `MRD-MCP-004`, …),
  décliné dans la `Raises`/`Handles` de la spec du module. Exception de fond : @HookError est
  une erreur **applicative** de l'application consommatrice — elle ne porte jamais de code
  `MRD-*` et chaque surface la restitue sans lui imposer sa taxonomie.
  De même, un `DbErr` de passage n'est pas une erreur miryad : il traverse nu jusqu'à la surface
  qui le traduit (`MRD-AUTH-016`, `MRD-REST-003`, …) — un module de données (`users`, `rbac`) ne
  code pas ses `DbErr`.
- Logging : `tracing` uniquement. Jamais `println!` / `eprintln!` / `dbg!`.
- Gating de feature : chaque spec dit explicitement sous quelle(s) feature(s) son fichier
  compile (`static-frontend` et `db` — default, `swagger-ui`, `mcp`, `workflow`, `systemone`, `matrix` ; `mcp`, `workflow` et `matrix` impliquent `db`) et ce que
  ce gating impose à la batterie de vérification.
- Une entité déclarée par @MiryadResource est lue **à l'identique** par REST et MCP :
  tout comportement ajouté sur une surface doit être honoré sur l'autre. Un décalage
  fonctionnel entre surfaces est un no-go, pas une dette. Aucune exception nommée depuis la
  suppression de la surface GraphQL (2026-10-19).
  Exemption nommée (actée par Sébastien le 2026-09-29) : les routes de compte et de plateforme
  — `/auth/*`, `GET /api/v1/me`, `GET /api/v1/users`, `/api/v1/tokens` — ne sont pas des
  @MiryadResource et sont **REST-only par nature** ; la règle de parité ne les vise pas (`rest/me.sdd`,
  `rest/admin.sdd`, `rest/tokens.sdd`).
  Exemption nommée (arbitrée le 2026-11-16, issue #86) : les outils applicatifs enregistrés par l'hôte
  (`McpToolRegistry::register_tool`) ne sont pas des @MiryadResource et n'ont pas d'équivalent REST ; la
  règle de parité ne les vise pas (`mcp/app_tool.sdd`, DSD `mcp` `DEC-1`).
- Frontière de dépôt : miryad-core est une bibliothèque publiée sur crates.io, pas un
  déployable. Dockerfile, chart Helm, doc de déploiement CNPG/Authentik et générateur
  frontend TypeScript vivent dans `miryad` (le template), pas dans ce dépôt.

## Harnais clippy (guidage des agents)

- La source de vérité du harnais est la table `[lints]` de `Cargo.toml`, contractualisée par
  `./tooling.sdd` : `unsafe_code` interdit, `missing_docs` warn, `pedantic` et `cargo` en
  `deny`, famille stricte (`unwrap_used`, `expect_used`, `panic`, `unreachable`, `dbg_macro`,
  `todo`, `unimplemented`, `print_stdout`, `print_stderr`, `arithmetic_side_effects`,
  `indexing_slicing`, `unwrap_in_result`, `panic_in_result_fn`) en `deny`.
- Dans tout fichier touché par une tâche : **zéro warning** clippy (strict + pedantic + cargo)
  et `missing_docs` sur ce que la tâche expose. La dette préexistante ailleurs est tracée dans
  `./tooling.sdd`, ne doit pas grossir, et se purge module par module.
- Code de production : jamais `unwrap()` / `expect()` / `panic!` / `todo!` /
  `unimplemented!` / `dbg!` / `println!` — propager l'erreur du module ; indexation directe par
  `[]` → `get()` ou branche explicite ; arithmétique sans side-effect silencieux.
- `#[allow(...)]` des lints du harnais : uniquement sous `cfg(test)` (exemption portée par
  `src/lib.rs` pour la lib et par l'en-tête de chaque crate de `tests/`) ou avec commentaire
  de justification d'une ligne citant la spec concernée.

## Correction de bug

Un bug se traite par le contrat, pas par une rustine hors spec :

1. Qualifier le domaine : une spec existante est fausse/incomplète (le contrat n'a pas vu le cas),
   ou le code ne respecte pas sa spec (le contrat est bon).
2. Si le contrat est fautif : la spec est corrigée d'abord, avec le `Scenario` qui décrit le cas
   réel, et la correction est validée par Sébastien — une correction de bug change un contrat, elle
   n'esquive pas sa relecture.
3. Si le contrat est bon : l'`implementer` écrit d'abord le test du `Scenario` manquant, le voit
   échouer sur le code existant, puis corrige. Le test reste comme test de régression.
4. Le fix part sur une branche `fix/<description_courte>` depuis `origin/main` sauf s'il appartient
   à la feature en cours ; message de commit `fix: <description courte>` suivi de deux lignes,
   l'origine du bug puis le correctif.

## Rôle de Sébastien

Sébastien est la source de vérité sur l'intention. Toute ambiguïté de contrat, de sécurité, de
frontière, de priorité de roadmap ou de permission d'édition : on s'arrête et on demande, on ne
suppose pas. Un comportement de code existant qui ressemble à un bug est une question `[?]`,
jamais un contrat implicite.

Git : pas de `Co-Authored-By` dans les messages de commit, et `git push` uniquement sur demande
explicite — le push est une décision de Sébastien, pas une étape de clôture.
