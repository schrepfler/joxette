# Recipes in the Stream Editor's Menus — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A click in the stream editor's preview offers five useful recipes and the user's own, shows their effect before the query changes, and lets people save edits as recipes.

**Architecture:** The SOL engine gets `collapse x`, `before(Tag)` and an index or slice in replacements. The server's built-in recipes are replaced and `sol-groups` answers `remaining`. In the UI, pure functions in `solRecipes.ts` turn a recipe and a click into menu items and text edits; a form beside the Timing panel fills blanks; two dialogs save and manage recipes.

**Tech Stack:** Java 25 (`sol` without dependencies, `joxette-sol`, `joxette-service` on Spring Boot 4), JUnit 5; React 19, TypeScript, CodeMirror 6, TanStack Query, Radix, vitest, Playwright.

**Spec:** `docs/superpowers/specs/2026-12-22-sol-recipes-menu-design.md`

## Global Constraints

- Built-ins, UI texts, tests' example names and docs are generic: no concrete business entity such as fixtures.
- Every recipe is appended to the end of the query. The query changes only on a click of an item without blanks, or on Add.
- `sol/` gets no dependency. Anything named `collapse` (event, tag, field, parameter, `combine` dimension) keeps working wherever it does today.
- Placeholder types: `tag`, `event`, `field`, `operator`, `value`, `duration`, `number`, `string`. Operators: `=`, `!=`, `>`, `>=`, `<`, `<=`.
- Every line the UI can write is parsed by `joxette-sol`'s `EditorTemplatesTest`.
- Saving, renaming and deleting are ordinary writes (`X-API-Key` when configured); errors show in the dialog.
- Tests first. Prefer `@ParameterizedTest`. Awaitility, never `Thread.sleep`. One service test class at a time.
- Java: `export JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal; unset JDK_JAVA_OPTIONS; mvn -o …`. UI: `pnpm` only, from `ui/`.
- Stage files by name. Commit trailers: `Co-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>` and `Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4`. No push, no merge.

## Review Focus

1. The same event twice in a pattern (`match a >> * >> a`): a duration recipe names both steps in one edit, and the names must differ (Task 5).
2. A run of repeats that crosses the two stored parts of one split piece: `collapse` must see one run (Task 1).
3. An event or value with a quote, a dot, a space or a keyword as its name: every recipe must still write SOL that parses and matches it (Task 5).
4. The query is edited while the form is open: the form follows its step or closes, never edits an old position (Task 6).
5. Recipes can't be loaded, or a save is refused (401, 409): the rest of the menu works and the reason is visible (Tasks 5 and 7).

---

### Task 1: `collapse x` in the engine

**Files:**
- Modify: `sol/src/main/java/com/sol/engine/SolOperation.java`, `SolEngine.java`, `SolFieldRefs.java`; `sol/src/main/java/com/sol/parser/SolParser.java`, `ParamBinder.java`; `joxette-service/src/main/java/com/joxette/replay/SolGroups.java` (the `Shape.of` switch: no effect); `docs/sol-specification.md`
- Test: create `sol/src/test/java/com/sol/engine/SolCollapseTest.java`; extend `sol/src/test/java/com/sol/parser/SolParserTest.java`

**Interfaces:**
- Produces: `record CollapseOp(String eventName) implements SolOperation`; the statement `collapse <name | 'name'>`.

- [ ] **Step 1: Write the failing parser tests** in `SolParserTest`

  Parse to `CollapseOp("x")`: `collapse x`, `collapse 'x'`, `match a >> b\ncollapse x`, `match split E()\ncollapse x`, `combine\ncollapse x`, `combine n = 1\ncollapse x` (last operation each). `collapse 'orders.events'` → `orders.events`; `collapse 'it''s'` → `it's`; `collapse 'filter'` → `filter`.

  Still parse as today, without a `CollapseOp`: `match collapse`, `match A(collapse)`, `match a >> collapse`, `match collapse(a)`, `filter A[0].collapse = 1`, `set collapse = 1`, `param collapse = 1`, `match A(a)\nreplace A with collapse`, `match split a\ncombine collapse = 1`, `match split a\ncombine n = 1, collapse = 2`.

  `SolParseException` at the offending token: `collapse`, `collapse >> x`, `collapse filter MATCHED`, `collapse x y`.

- [ ] **Step 2: Write the failing engine tests** in `SolCollapseTest` (events one second apart unless said)

  | Test | Input and query | Expected |
  |---|---|---|
  | `keepsTheFirstOfEachRun` | `a x x x b x x`, `collapse x` | `a x b x`, and the kept `x` are the first of each run by `ts` |
  | `leavesOtherRepeats` | `a a x x`, `collapse x` | `a a x` |
  | `isCaseSensitive` | `x X`, `collapse x` | both stay |
  | `unknownOrEmpty` | `collapse z`; an empty sequence | unchanged |
  | `keepsTheClock` | `a x x x b`, `collapse x` | `b.dt` = 3 s |
  | `tagsShrink` | `match A(x)+ >> b\ncollapse x` on `a x x x b` | `A` is one event, `b` still tags `b`, `MATCHED` has 2 events, `matched()` true, `elementSpans` equal the tags' ranges |
  | `aTagThatLosesAllIsEmpty` | `match x >> B(x)\ncollapse x` on `x x` | `B` is present and empty |
  | `keepsMatched` | same query | `matched()` true |
  | `perPiece` | `match split B(b)\ncollapse x` on `x x b x x b` | `x b x b`, two pieces, each `matched`; occurrence spans still cover the `b` events |
  | `aRunAcrossOnePiecesParts` | `match split X(x)\nif X[0].n = 2\ncollapse x` on `x{n:1} x{n:2}` | one `x` (the piece's part before the match and the match are one run) |
  | `notAcrossPieces` | `match split X(x)\ncollapse x` on `x x` | both stay |
  | `afterCombine` | `match split X(x)\ncombine\ncollapse x` on `x x` | one `x` |

- [ ] **Step 3: Run both; expect failures** — `mvn -o -q -pl sol test -Dtest='SolCollapseTest,SolParserTest'` ("Unknown operation keyword: collapse", or a missing class).

- [ ] **Step 4: Implement**

  Parser: a new `case "collapse"` in `parseOperations`; the name is one quoted or identifier token, never an unquoted operation keyword. **Don't** add `collapse` to `OPERATION_KEYWORDS`, which ends patterns. In `parseCombine`'s loop only, `collapse` not followed by `=` ends the aggregations.

  Engine `applyCollapse(CollapseOp, State)`: per sequence, `kept(i)` = how many events before index `i` stay; every tag and span range `[from, to)` becomes `[kept(from), kept(to))`. This covers the tags of the state (hidden `#n` spans included) and the spans in `OCCURRENCE_SPANS_DIM`. The name of the last event is carried from one sequence to the next when both have the same non-null `PIECE_DIM`. With several sequences, remap the state's tags by the last one carrying `MATCHED_DIM`, since that is the one a `match` left its tags for. The engine recomputes `dt` after each operation already. Add the no-op cases to the other switches; let the compiler find them (`mvn -o -q -pl sol,joxette-sol,joxette-core,joxette-service -am test-compile`).

- [ ] **Step 5: Document** a `### COLLAPSE` section after REPLACE in `docs/sol-specification.md`: the spec's rules, one example, and "Joxette's own operation, not part of Motif's SOL".

- [ ] **Step 6: Run** `mvn -o -q -pl sol test` — all pass — and commit `feat(sol): collapse keeps the first of each run of an event`.

---

### Task 2: `before(Tag)` and an index in replacements

**Files:**
- Modify: `sol/src/main/java/com/sol/model/Tag.java`, `parser/SolParser.java`, `engine/SolOperation.java`, `engine/SolEngine.java`; `docs/sol-specification.md`
- Test: create `sol/src/test/java/com/sol/engine/SolBeforeTagTest.java` and `SolReplaceIndexTest.java`

**Interfaces:**
- Produces: derived tag `before(X)` in `Tag.resolve` / `Tag.isDerived`; `record CopyTag(String newTagName, String sourceTagName, Integer from, Integer to)` with the two-argument constructor kept (both null = whole tag). Bounds as `Expr.ArraySlice`: `[n]` = `n` to `n + 1`, `[-1]` = `-1` to null.

- [ ] **Step 1: Write the failing tests for `before`**, mirroring every case of `SolAfterTagTest`, plus:
  - `match M(m)\nreplace before(M) with null` on `a b m c` → `m c`; `M` still tags `m`; `m.dt` = 0 s and `c.dt` unchanged.
  - The tag's whole run stays: `match M(m)+` on `a m m c` → `m m c`.
  - At the start of the sequence it is empty: `m a` stays whole.
  - Missing tag, and `before(MATCHED)` of a failed match: nothing changes.
  - `match M(m)\nreplace before(M) with (n)` on `m a` → `n m a`, and `M` still tags only `m` (not `n`).
  - `set before(M).pace = 0s`, `filter length(before(M)) = 2`.
  - An event, tag or field named `before` still works: `match before(a)`, `match before`, `filter A[0].before = 1`.

- [ ] **Step 2: Write the failing tests for the index** (`match A(x)+` over `a x1 x2 x3 b`)

  `replace A with A[-1]` → `a x3 b`, `A` one event; `A[0]` → `x1`; `A[1:]` → `x2 x3`; `A[:-1]` → `x1 x2`; `A[0:2]` → `x1 x2`; `A[7]`, `A[-7]` → `a b`, `A` empty; `B(@A[0])` → `x1`; `A[-1] >> A[0]` → `x3 x1`; `A` and `B(@A)` unchanged. Parse errors: `A[]`, `A[x]`, `A[0`, `(e)[0]`.

- [ ] **Step 3: Run; expect failures** — `mvn -o -q -pl sol test -Dtest='SolBeforeTagTest,SolReplaceIndexTest'`.

- [ ] **Step 4: Implement.** Generalise `afterTagName` to `derivedTagName` for both words. `before(X)` is `[0, X.from())`, null under the same conditions as `after`. In `applyReplace`, an insertion for an empty `before(X)` must shift the non-empty tags that start there. Extract the bracket parsing of the expression parser into one helper and use it for replacements; clamp bounds like `parseSlice`.

- [ ] **Step 5: Document** `before(Tag)` beside `after(Tag)`, and the index form in the "Replace Pattern Elements" table.

- [ ] **Step 6: Run** `mvn -o -q -pl sol test` — all pass — and commit `feat(sol): before(Tag), and an index or slice in replacements`.

---

### Task 3: The editor's language, the dropdown and the specification's examples

**Files:**
- Modify: `ui/src/components/sol-language.ts`, `ui/src/components/sol-editor/solEdits.ts`, `ui/src/components/sol-recipes.ts`; `docs/sol-specification.md`
- Create: `ui/src/components/sol-recipes.json` (the dropdown's `{label, description, sol}` list, moved out of the `.ts`, which re-exports it as `SOL_RECIPES`)
- Test: `ui/src/components/sol-editor/solEdits.test.ts`, `ui/src/components/sol-language.test.ts`; create `joxette-sol/src/test/java/com/joxette/sol/DropdownRecipesTest.java`

**Interfaces:**
- Produces: `statements()` returns `collapse` statements; `collapseEventTokens(query: string): Tok[]` in `solEdits.ts`.

- [ ] **Step 1: Write the failing UI tests**
  - `statements`: `collapse x` on its own line is a statement; these are not: `match a >>\ncollapse >> b`, `match\ncollapse\nfilter MATCHED`, `match split a\ncombine\ncollapse = 1`. Rule: at a line start, followed on the same line by a name or string, and not after `>>`, `|`, `,` or `(`.
  - `renameTag('match X(a)\ncollapse X', 'X', 'Y')` changes only the pattern (the other is an event).
  - `renameTag` renames inside `before(X)` as inside `after(X)`.
  - Highlighting and completion: `collapse` is a keyword at a statement start; after `collapse ` the event types are offered, quoted when needed; `before(` is offered with its description "Events before the tag's first event".
  - The linter warns about an unknown event after `collapse` as it does in a pattern.

- [ ] **Step 2: Write the failing `DropdownRecipesTest`.** It reads `../ui/src/components/sol-recipes.json` with Jackson (a missing file fails the test) and checks each recipe by label over small sequences; a last test fails when a label has no check.

  | Label | Check |
  |---|---|
  | Define a funnel | matches `event_a z event_b`, not `event_b event_a` |
  | Funnel with time constraint | matches at 4 min, not at 6 min |
  | Filter to matched sequences | a sequence without `event_name` ends empty |
  | Compute duration between events | `time_between` = 3 s |
  | Find when something didn’t happen | `start`-to-`end` with `unwanted_event` in it ends empty, without it stays |
  | Explore before or after a specific event | `a event_name b` → `a event_name` |
  | Split sequences on time gap between events | gaps 1 min, 40 min, 1 min → 2 pieces, the second starting at the event after the gap |
  | Remove consecutive repeated events | `a event_name event_name b` → `a event_name b` |
  | Count occurrences of an event | three `event_name` → `count` = 3 |
  | Compute attribution | `LastTouch` is the last touch before `outcome_event` |

  If one of the seven not listed in the spec as broken fails, read what it does, make query and description agree, and record it in the ledger.

- [ ] **Step 3: Run; expect failures** — `pnpm vitest run src/components` and `mvn -o -q -pl joxette-sol -am test -Dtest=DropdownRecipesTest -Dsurefire.failIfNoSpecifiedTests=false`. Three recipes must fail for behaviour, not for loading.

- [ ] **Step 4: Implement.** Replace the three queries with `collapse event_name`; `match split E()\nif E[0].dt > 30min`; `match split E(event_name)\ncombine count = SEQ.split_count`. Fix the "sessionize" snippet in `RECIPE_SNIPPETS` the same way. Descriptions stay true.

- [ ] **Step 5: Correct the specification.** The time-gap, repeats and counting examples (each appears in its section and in "Quick Reference Examples"); `duration(tag1, tag2)` is `tag2[0].ts - tag1[0].ts`. Two COMBINE examples don't parse (`set Event.name = …` is read-only; `not in` isn't an operator): remove them. Add the corrected examples to `EditorTemplatesTest` as parse cases.

- [ ] **Step 6: Run both suites again, `pnpm tsc --noEmit`, and commit** `fix: the SOL dropdown's recipes do what they say; collapse and before in the editor`.

---

### Task 4: Server: built-ins, placeholder types and `remaining`

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/streams/recipes/{BuiltInRecipes,SolRecipe,SolRecipeController}.java`; `joxette-service/src/main/java/com/joxette/replay/{SolScanPartial,SolGroups,SolMatchService,CassetteController}.java`; `ui/src/api/client.ts`
- Test: `SolRecipeControllerTest`, `SolRecipeRepositoryTest`, `SolScanPartialTest`, `SolGroupsTest`, `SequencePageCacheTest` (constructor), `SolMatchServicePageTest`

**Interfaces:**
- Produces: `GET /sol-recipes` with the built-ins below; `SolScanPartial.remaining()`; `remaining: number` in `SolGroupsResult` (Java and TypeScript).

- [ ] **Step 1: Write the failing recipe tests.** The list starts with exactly these, in this order:

  | Id | Name | Template | `appliesTo` |
  |---|---|---|---|
  | `builtin-keep-where` | Keep only entities where… | `filter {{target:tag}}[0].{{field:field}} {{is:operator}} {{value:value}}` | `tag` |
  | `builtin-start-at` | Start at this step | `replace before({{target:tag}}) with null` | `tag` |
  | `builtin-stop-after` | Stop after this step | `replace after({{target:tag}}) with null` | `tag` |
  | `builtin-duration` | Keep only slow or fast matches… | `filter duration({{from:tag}}, {{target:tag}}) {{is:operator}} {{limit:duration}}` | `tag` |
  | `builtin-remove-repeats` | Remove repeats of this event | `collapse {{event:event}}` | `chip` |

  Every built-in passes `SolRecipe.validate`. The four old ids are 404. A saved recipe with each new type is accepted; `{{x:place}}` is `400 ERR_VALIDATION` and the message lists all eight types. Samples: `field`→`f`, `operator`→`=`, `value`→`'v'`.

- [ ] **Step 2: Write the failing `remaining` tests** over four sequences, two matching: `match A(a)\nfilter MATCHED` → 2; `match A(a)` → 4; `replace SEQ with null` → 0; `match split A(a)\nfilter MATCHED` counts entities, not pieces; two pages add up. With `unitsCut` the partial's `remaining` is still right. `scanned`, `empty` and `restored` don't change in any of them.

- [ ] **Step 3: Run each class; expect failures.**

- [ ] **Step 4: Implement.** `remaining` counts the scanned sequences whose result **of the program as written** has an event, before the `unitsCut` check. It is summed in `SolGroups.of`. Describe it in the OpenAPI text and in `client.ts`: "Scanned entities with an event left after the whole query."

- [ ] **Step 5: Run the six classes, one at a time, and commit** `feat: new built-in recipes, three placeholder types, and how many entities a query leaves`.

---

### Task 5: Recipes as menu items

**Files:**
- Create: `ui/src/components/sol-editor/solRecipes.ts` and `solRecipes.test.ts`
- Modify: `ui/src/api/client.ts`, `ui/src/components/sol-editor/{elementMenus.ts,ElementMenu.tsx,StreamEditor.tsx,solEdits.ts}`; `joxette-sol/src/test/java/com/joxette/sol/EditorTemplatesTest.java`
- Test: also `elementMenus.test.ts`, `ElementMenu.test.tsx`, `StreamEditor.test.tsx`

**Interfaces:**
- Consumes: Task 4's recipe list.
- Produces:

```ts
// client.ts
export type SolPlaceholderType = 'tag' | 'event' | 'field' | 'operator' | 'value' | 'duration' | 'number' | 'string'
export interface SolRecipe {
  id: string; name: string; template: string; appliesTo: string[]
  placeholders: { name: string; type: SolPlaceholderType }[]; builtIn: boolean
}
export const solRecipesApi: {
  list(): Promise<SolRecipe[]>
  create(body: { id: string; name: string; template: string; appliesTo: string[] }): Promise<SolRecipe>
  update(id: string, body: { name: string; template: string; appliesTo: string[] }): Promise<SolRecipe>
  remove(id: string): Promise<void>
}

// solRecipes.ts
/** What was clicked: the step (or PREFIX / SUFFIX), and the event of a chip. */
export interface RecipeClick { place: 'tag' | 'gap' | 'prefix' | 'suffix' | 'row'; target: ElementRef | 'PREFIX' | 'SUFFIX' | null; event: string | null }
/** A tag blank holds an element; every other blank holds SOL text, except `event`, which holds the event's name. */
export type Fill = Record<string, ElementRef | 'PREFIX' | 'SUFFIX' | string>
export function blanks(recipe: SolRecipe): SolRecipe['placeholders']            // all but `target` and event blanks
export function recipeLabel(recipe: SolRecipe, query: string, click: RecipeClick): string
export function stepsBefore(query: string, el: ElementRef): ElementRef[]        // named or bare events, no gaps or anchors
export function whyNot(recipe: SolRecipe, ctx: MenuContext, click: RecipeClick): string | null
export function fillRecipe(query: string, recipe: SolRecipe, click: RecipeClick, fill: Fill): SolEdit | Refusal
export function recipeItems(recipes: SolRecipe[] | 'loading' | 'failed', ctx: MenuContext, click: RecipeClick): MenuItem[]
```

  `MenuItem.group` gains `'recipe'`; `MenuItem.saved?: boolean`; `MenuAction` gains `{ type: 'recipe'; recipe: SolRecipe; click: RecipeClick }` and `{ type: 'manage-recipes' }`. `menuItems` gets a last optional parameter `recipes` (absent = no group).

- [ ] **Step 1: Write the failing tests for `fillRecipe`**
  - Start at, on `match A(a) >> * >> B(b)`, clicking B → appends `replace before(B) with null`. On a bare `b`, the same edit first names it (`B(b)`).
  - Duration on `match a >> * >> a` from the first to the second → two different names, and the appended line uses each on the right step.
  - Duration text → `filter duration(A, B) > 5s`; keep-where text → `filter B[0].plan = 'pro'`.
  - An event blank after `collapse` or in a pattern is written by `patternEvent` (`collapse x`, `collapse 'orders.events'`); anywhere else by `solString` (`filter 'x' in SEQ.name`).
  - The same blank twice gets the same text; a template with several lines is appended whole.
  - A target that is no longer in the query is the refusal other edits give.

- [ ] **Step 2: Write the failing tests for `whyNot` and `recipeItems`**
  - Offered where: a bar or fold → recipes for its kind; an event of a step → `tag` and `chip`; an event in a gap, prefix or suffix → `chip` recipes without a tag blank; a row → `row`; an event that a query removed → none.
  - Reasons, in this order: `STALE_REASON` and `NO_POSITION_REASON` for recipes with a tag blank; "No step before this one" for a tag blank other than `target`; "`match split` leaves no steps to use"; "A later `combine` removes this step" (or `match`, `match split`); "This recipe declares a parameter" when a line starts with `param`.
  - A recipe without a tag blank works on a stale preview.
  - Items without blanks carry their edit and preview; items with blanks carry the `recipe` action.
  - Order: built-ins as the server lists them, then saved ones by name with `saved: true`, then "Manage recipes…" (only when a saved one exists).
  - Labels of built-ins: "Start at B", "Stop after B", "Remove repeats of x". The step's name is its tag, or the event of a bare one.
  - `'loading'` and `'failed'` → one disabled item: "Loading recipes…", "Recipes couldn't be loaded".

- [ ] **Step 3: Write the failing component tests.** `ElementMenu` shows a "Recipes" group after SOL, with "saved" beside saved ones. `StreamEditor`: right-clicking an event and picking "Remove repeats of x" adds the line as one undo step; when `/sol-recipes` fails, the other items still work. Recipes are loaded once per editor under the query key `['sol-recipes']`, not per menu.

- [ ] **Step 4: Run; expect failures**, then implement. Share the placeholder pattern `\{\{\s*([A-Za-z_]\w*)\s*:\s*([A-Za-z]+)\s*\}\}` in one constant. Give names in one edit by naming the elements from last to first with the already chosen names taken: extend `nameElement(query, el, taken?: Iterable<string>)`. The Paths menu gets no recipes.

- [ ] **Step 5: Add every line the tests above expect to `EditorTemplatesTest`** as parse-and-run cases: start-at and stop-after keep a repeated step's run; keep-where and duration drop an entity whose optional step (`B(b)?`) took nothing.

- [ ] **Step 6: Run** `pnpm vitest run`, `pnpm tsc --noEmit` and `EditorTemplatesTest`; commit `feat(ui): recipes in the preview's menus`.

---

### Task 6: The form for blanks and its effect line

**Files:**
- Create: `ui/src/components/sol-editor/RecipePanel.tsx`, `useRemaining.ts`, and a test for each
- Modify: `ui/src/components/sol-hints.ts`, `ui/src/components/sol-editor/StreamEditor.tsx`
- Test: also `sol-hints.test.ts`, `StreamEditor.test.tsx`

**Interfaces:**
- Consumes: `fillRecipe`, `blanks`, `stepsBefore`, `parseDuration`, `DURATION_HINT`, `SolGroupsResult.remaining`.
- Produces:

```ts
// sol-hints.ts: `events` null = every event
export function fieldNames(hints: SolHints | undefined, events: string[] | null): string[]      // most present first, nested and ix_ included
export function fieldValues(hints: SolHints | undefined, events: string[] | null, field: string): string[]   // as typed, most common first
export function valueText(hints: SolHints | undefined, events: string[] | null, field: string, typed: string): string  // SOL text
// useRemaining.ts
export interface RemainingScan { entityType: string; params?: Record<string, ParamValue>; speed: number; from?: string; to?: string; messageTypes?: string[] }
export function useRemaining(scan: RemainingScan, query: string | null):
  { remaining: number; scanned: number; hasMore: boolean } | 'loading' | 'failed' | null
// RecipePanel.tsx
export interface RecipePanelProps {
  recipe: SolRecipe; click: RecipeClick; query: string; hints?: SolHints
  scan: RemainingScan   // the panel calls useRemaining with the query it would write
  onAdd(edit: SolEdit): void; onCancel(): void
}
```

- [ ] **Step 1: Write the failing tests**
  - `valueText`: number or boolean only when the hints say the field is one and the text reads as one, else quoted with quotes doubled; without hints quoted.
  - Panel: one labelled control per blank in template order; tag blanks are a choice of `stepsBefore`, starting at the first; `operator` starts as `=`, or `>` when the next blank is a duration; field and value are inputs with a suggestion list; changing the field changes the value suggestions.
  - The line it will add is shown. Add is off while a blank is empty or wrong, with the reason (`DURATION_HINT` for durations, "Use a field name such as address.city" for fields SOL can't write).
  - Enter adds, Escape and Cancel close without a change, and the first control has focus on open.
  - `useRemaining`: asks `sol-groups` with `maxSequences: 100` after `PREVIEW_DEBOUNCE_MS`, with the source's window and types and the tried parameter values; an older request is aborted; null asks nothing; a failure is `'failed'`.
  - Effect line: "53 of the first 100 entities stay", "53 of 80 entities stay" when all were scanned, "Counting…" while loading, "Couldn't count the entities" on failure. Add works in every case. `scanned` 0 shows nothing.
  - `StreamEditor`: the form replaces an open Timing panel and the reverse; when text above the step is edited it still targets that step; when the step is removed from the pattern it closes; what was typed survives a new preview.

- [ ] **Step 2: Run; expect failures**, then implement. `hasMore` decides between the two texts of the effect line. Move the target-following code of `setTiming` into one helper used by both panels.

- [ ] **Step 3: Run** `pnpm vitest run`, `pnpm tsc --noEmit`; commit `feat(ui): fill a recipe's blanks and see how many entities stay`.

---

### Task 7: Save as recipe, and managing recipes

**Files:**
- Create: `ui/src/components/sol-editor/recipeDraft.ts`, `SaveRecipeDialog.tsx`, `ManageRecipesDialog.tsx`, and a test for each
- Modify: `ui/src/components/sol-editor/StreamEditor.tsx`, `StreamEditor.test.tsx`

**Interfaces:**
- Consumes: `RecipeClick`, `solRecipesApi`, `ModalDialog`.
- Produces:

```ts
export interface DraftOption { key: string; text: string; type: 'event' | 'field' | 'value' | 'duration' | 'number' | 'string'; on: boolean }
export interface RecipeDraft { options: DraftOption[]; build(on: ReadonlySet<string>): { template: string; appliesTo: string[] } }
/** Null when the edit can't be a recipe. `before` is the query the edit was applied to. */
export function draftOf(before: string, edit: SolEdit, click: RecipeClick): RecipeDraft | null
export function recipeId(name: string, taken: ReadonlySet<string>): string
```

- [ ] **Step 1: Write the failing tests for `draftOf`**
  - Timing "cap at 2s" on step B → `set {{target:tag}}.pace = least({{target:tag}}.dt, 2s)`, `appliesTo: ['tag']`, one option `2s` (off); with it on, `{{duration:duration}}`.
  - "From here on" → `after({{target:tag}})`. On a gap → `['gap']`. On the prefix `PREFIX` stays as written → `['prefix']`.
  - A duration recipe → the other step is `{{from:tag}}`.
  - `filter 'x' in SEQ.name` on event x → `filter {{event:event}} in SEQ.name`, on by default, `['chip']`; with it off the text stays and `appliesTo` is the clicked place.
  - `filter B[0].plan = 'pro'` → options `plan` (`field`) and `'pro'` (`value`), both off. `dt`, `pace` and other built-in fields and the index are never options.
  - Null for: adding to or removing from the pattern, renaming, an edit that adds a `param` line, an edit without changes.
  - Each template, filled again by `fillRecipe` with the same click, gives the same line.
  - `recipeId`: "Keep pro plans" → `keep-pro-plans`; "9 lives" → `recipe-9-lives`; "Überprüfen!" → `uberprufen`; a name without Latin letters or digits → `recipe`; a taken id gets `-2`; `builtin-…` gets the prefix `my-`.

- [ ] **Step 2: Write the failing dialog and editor tests**
  - "Save as recipe…" appears under the query after a menu edit, a Timing edit or a recipe, and goes with the next change of the text, undo included. Not after an edit from the Paths menu.
  - The dialog has a name field (required), the options as checkboxes, the template, and "Saved recipes are shared by everyone who uses this installation". Saving posts, closes, and the recipe is in the next menu.
  - A 401 or 409 shows the server's text in the dialog, which stays open with what was typed.
  - Manage lists saved recipes only, with the same sentence. Rename sends the template and `appliesTo` unchanged. Delete asks inside the dialog first ("Delete "name"? This can't be undone."). Either reloads the list; errors show beside the row. A recipe another person already deleted (404) leaves the list.
  - Focus returns to the element that was clicked when a dialog closes.

- [ ] **Step 3: Run; expect failures**, then implement. Remember `{ text, before, edit, click }` where `text` is the query after the edit, and show the button while the query equals `text`.

- [ ] **Step 4: Run** `pnpm vitest run`, `pnpm tsc --noEmit`; commit `feat(ui): save an edit as a recipe, rename and delete saved ones`.

---

### Task 8: End-to-end tests, documentation and the check on the real service

**Files:**
- Modify: `ui/e2e/sol-stream-editor.e2e.ts`; `docs/stream-timeline.md`, `docs/sol-specification.md` ("Editor edits", "Recipe templates"), `CLAUDE.md` ("SOL recipes", the `sol-groups` row), `docs/superpowers/plans/2026-12-21-sol-replay-streams-followups.md`

- [ ] **Step 1: Write three e2e tests** with the mocked backend: "Keep only entities where…" picked, filled by keyboard, effect line shown, added, and the preview asked again with the line; "Remove repeats of x" added at once and undone with one undo; a Timing edit saved as a recipe, used on another step, then deleted.

- [ ] **Step 2: Run** `pnpm playwright test sol-stream-editor` — all pass, the existing 19 included.

- [ ] **Step 3: Update the docs.** `sol-specification.md`: the eight types with samples, the new built-ins, no "back-references" paragraph. `CLAUDE.md`: the types, built-in ids, and `remaining`. `stream-timeline.md`: the group, the form, saving and managing. Follow-ups: item 5.4 done, with anything deferred.

- [ ] **Step 4: Run every suite.** In parallel: `mvn -o test -pl sol,joxette-core,joxette-sol`, `pnpm vitest run`, `pnpm tsc --noEmit`. Then the service suite and `SpringDocIT`.

- [ ] **Step 5: Try all five built-ins on the running service** with recorded data in the browser (UI on port 5173 or 4173): each changes the preview as its label says, and the effect line equals the entities left in the preview. Save, use and delete one recipe, leaving none behind. Stop what was started.

- [ ] **Step 6: Commit** `docs: recipes in the stream editor's menus`.
