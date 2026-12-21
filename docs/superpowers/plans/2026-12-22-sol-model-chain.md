# Sequence model chain with drop-off — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The Sequence model panel shows, as a vertical chain, how many sequences got as far as each step, and clicking a step highlights it in Examples, Barcode and Paths.

**Architecture:** The `sol` matcher records the deepest pattern element any attempt satisfied and `SolResult` exposes it. `joxette-service` counts it per page (`SolScanPartial`) and adds `reached` and `optional` to `ModelRow`. The UI derives the chain rows in a pure function, and the editor's highlight state is widened to Prefix and Suffix and shared by the three tabs.

**Tech Stack:** Java 25 (`sol` zero-dependency library, `joxette-service`; JUnit 5, AssertJ), React 19 / TypeScript (canvas 2D, vitest + jsdom, Playwright), pnpm.

**Spec:** `docs/superpowers/specs/2026-12-22-sol-model-chain-design.md`

## Global Constraints

- Build: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal`, `unset JDK_JAVA_OPTIONS`, `mvn` (no mvnw); one service test class at a time. pnpm only. Prefer `@ParameterizedTest`.
- Matching and replay results must not change.
- Reach never rises down the chain. "Matched" equals `matchedSequences`. Percentages are of `totalSequences` (sequences scanned so far).
- Copy: `All`, `Prefix`, `Suffix`, `Matched`, `Unnamed`, `in N% of matches`, `(−N pts)` with U+2212.
- Steps whose quantifier allows zero events, Prefix and Suffix show no bar and no reach percentage. `in N% of matches` is omitted when nothing matched.
- Timings, ✂, ⏱, `Scale…`, `From here on…`, their aria-labels, disabled reasons and stale handling keep working as today.
- The highlight is not stored in the URL.
- Stage specific files. Never commit `claude-session.txt`, `claude_session.txt`, `ui/tsconfig.tsbuildinfo` or `.superpowers/`.
- Commit trailers on every commit:
  `Co-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>`
  `Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4`

## Review Focus

1. Nothing matched: model rows now exist with `count` 0 and null timings. The panel, element menus, Paths menus and timing panel must not throw or show `NaN%`. (Tasks 2, 3)
2. A sequence satisfies every step but fails `if` or the end anchor: full reach, not matched, and the Matched row explains it. (Tasks 1, 3)
3. The best attempt starts later in the sequence than the first one (`a x a b` for `a >> b >> c`): reach is the deepest over all starts. (Task 1)
4. More pages load while a step is highlighted: the highlight stays; a query edit clears it. (Task 4)
5. Highlighting Suffix in a split result: the runs between occurrences are not Suffix, and later occurrences of a highlighted step are not faded. (Task 4)

---

### Task 1: The engine reports how far a match got

**Files:**
- Modify: `sol/src/main/java/com/sol/engine/MatchEngine.java`, `SolEngine.java`, `SolResult.java`
- Test: `sol/src/test/java/com/sol/engine/SolReachTest.java` (new)

**Interfaces:**
- Produces: `int SolResult.reachedElements()`, a new last record component. It is the largest number of leading non-anchor elements of the last `match` / `match split` satisfied by any attempt; 0 when there is no match operation or no sequence is left.

- [ ] **Step 1: Write the failing test.** `reachIsTheDeepestSatisfiedElement(String query, String events, int reached, boolean matched)`, `@CsvSource(delimiter = '|')`, events split on spaces (empty string = no events), asserting `reachedElements()` and `matched()`:

```
match a >> b >> c              | x y       | 0 | false
match a >> b >> c              | a x       | 1 | false
match a >> b >> c              | a b x     | 2 | false
match a >> b >> c              | a b c     | 3 | true
match a >> b >> c              | a x a b   | 2 | false
match a >> * >> b              | a x y     | 2 | false
match a >> * >> b              | a x b     | 3 | true
match a >> b                   | ''        | 0 | false
match A(a) >> B(b) if false    | a b       | 2 | false
match split a >> b             | a x a     | 1 | false
match split a >> b             | a b a     | 2 | true
```

Add rows for a start anchor (`x a b`, anchored `a >> b`: 0, false) and an end anchor (`a b x`, `a >> b` then end: 2, false), using the anchor syntax in `docs/sol-specification.md`. If `if false` doesn't parse, use any condition that is false for `a b`. Add these `@Test`s:
- `reachAfterASplitIsTheDeepestPiece`: `match split a` then `match b >> c` over `a x a b` gives 1.
- `reachIsZeroWithoutAMatch`: `filter` only gives 0.

- [ ] **Step 2: Run it.** `mvn -q -pl sol test -Dtest=SolReachTest`. Expected: compile error, `reachedElements` undefined.
- [ ] **Step 3: Implement.** In `matchElements`, on entry with `elemIdx = k` the first `k` elements are satisfied: record `max(k)` in a mutable holder passed down from `findFirstMatch` / `findAll`. The holder covers all start positions and, for `findAll`, all searches. `applyMatch` keeps the maximum over its sequences, and each match operation resets it. The recursion's control flow must not change.
- [ ] **Step 4: Run the module.** `mvn -q -pl sol,joxette-sol test`. Expected: all pass, including the existing 297 + 36.
- [ ] **Step 5: Commit.** `feat(sol): report how far a match got`

### Task 2: The preview counts reach per step

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/replay/SolScanPartial.java`, `SolMatchService.java` (`buildModel`, `row`, `ModelRow`), `ui/src/api/client.ts` (`SolModelRow`), UI fixtures that build model rows, `docs/openapi.json` (regenerated by `SpringDocIT`)
- Test: `SolMatchServiceBatchTest`, `SolScanPartialTest`

**Interfaces:**
- Consumes: `SolResult.reachedElements()`.
- Produces: `ModelRow(..., Long medianOriginalMs, Long p90OriginalMs, int reached, boolean optional)`, and the same two fields in TS: `reached: number; optional: boolean`.
  - `reached` on an element row: scanned sequences whose reach includes that element. Prefix: total scanned. Suffix: matched.
  - `optional`: true for Prefix, Suffix and elements with `quantifier().min() == 0`.
  - `buildModel(pattern, total, matched, reachCounts, slotMs)` returns rows whenever the pattern is non-empty and `total > 0`.

- [ ] **Step 1: Write the failing tests** in `SolMatchServiceBatchTest`:

```java
@Test
void modelRowsCarryReach() {
    sequences.put("e1", List.of("a", "x", "b"));
    sequences.put("e2", List.of("a", "x"));
    sequences.put("e3", List.of("x"));
    stubEntities("e1", "e2", "e3");
    SolBatchResult r = run("match A(a) >> * >> B(b)", Map.of(), 1.0, 100, 25);
    assertThat(r.model()).extracting(SolMatchService.ModelRow::reached).containsExactly(3, 2, 2, 1, 1);
    assertThat(r.model()).extracting(SolMatchService.ModelRow::optional)
            .containsExactly(true, false, true, false, true);
}

@Test
void modelHasReachWhenNothingMatched() {
    sequences.put("e1", List.of("a", "x"));
    stubEntities("e1");
    SolBatchResult r = run("match A(a) >> B(b)", Map.of(), 1.0, 100, 25);
    assertThat(r.matchedSequences()).isZero();
    assertThat(r.model()).extracting(SolMatchService.ModelRow::reached).containsExactly(1, 1, 0, 0);
    assertThat(r.model()).allSatisfy(m -> {
        assertThat(m.count()).isZero();
        assertThat(m.medianOriginalMs()).isNull();
    });
}
```

Also `reachSkipsAnchors`: a start-anchored `a >> b` over `a b` and `a x` gives element rows 2 and 1. In `SolScanPartialTest.mergedPartialsEqualOneScan`, assert that `reached` never rises over the model rows; the existing `split.model()` equality covers merging.

- [ ] **Step 2: Run each class.** `mvn -q -pl joxette-service -am test -Dtest=SolMatchServiceBatchTest -Dsurefire.failIfNoSpecifiedTests=false`, then `SolScanPartialTest`. Expected: compile errors.
- [ ] **Step 3: Implement.** `SolScanPartial` gains `List<Integer> reachCounts`, where index = `reachedElements` and value = sequences; `merge` adds them by index. `buildModel` turns an element's pattern index into its non-anchor ordinal `o`, and `reached` is the sum of counts at indices greater than `o`. Update existing tests that expect an empty model when nothing matched.
- [ ] **Step 4: Update the TS type and fixtures**, then run both Java classes, regenerate the OpenAPI file with `SpringDocIT`, and run `cd ui && pnpm exec tsc -b --noEmit`. Expected: all pass.
- [ ] **Step 5: Commit.** `feat(streams): model rows carry how many sequences reached each step`

### Task 3: The panel draws the chain

**Files:**
- Create: `ui/src/components/sol-editor/modelChain.ts`, `modelChain.test.ts`
- Modify: `ui/src/components/sol-editor/SequenceModelPanel.tsx`, `SequenceModelPanel.test.tsx`

**Interfaces:**
- Consumes: `SolModelRow.reached`, `.optional`.
- Produces:

```ts
export interface ChainStep {
  kind: 'all' | 'prefix' | 'tag' | 'gap' | 'suffix' | 'matched'
  name: string
  /** The model row, null for All and Matched. */
  row: SolModelRow | null
  /** Rounded percentage of scanned sequences and the count; null when no sequence can drop out here. */
  reach: { percent: number; count: number } | null
  /** Rounded percentage of matched sequences with events here; null on steps with a reach, or when nothing matched. */
  inMatches: number | null
  /** Points lost since the previous shown reach, on the one step with the largest loss. */
  drop: number | null
}
export function modelChain(model: SolModelRow[], total: number, matched: number): ChainStep[]
```

- [ ] **Step 1: Write failing tests** for `modelChain`. Steps are All, then the model rows, then Matched.
  - `marksOnlyTheLargestDrop`: total 500, matched 120, A reached 355, `*` 355, B 130. Percentages are 100, 71, 26, 24. `drop` is 45 on B and null elsewhere.
  - `zeroEventStepsShowTheirShareOfMatches`: `*` count 74 of 120 matched gives `inMatches` 62 and `reach` null.
  - `nothingMatched`: `inMatches` null everywhere, Matched is 0 %.
  - `noDropWhenNothingIsLost`: every value 100 %, no `drop`.
  - `matchedCanBeTheLargestDrop`: last step 90, matched 10 of 100 gives `drop` 80 on Matched.
  - `aTieMarksTheEarlierStep`.
  - An untagged gap is named `Unnamed`; a tagged gap shows its tag name.
- [ ] **Step 2: Run.** `pnpm vitest run modelChain`. Expected: FAIL, module not found.
- [ ] **Step 3: Implement `modelChain`.** Choose the largest loss by count. `drop` is the difference of the two displayed percentages, so the arithmetic on screen adds up; when that rounds to 0, leave it null.
- [ ] **Step 4: Write failing panel tests.** Update the existing ones, whose list items now start with All and end with Matched.
  - B's item contains `26%`, `130` and `(−45 pts)`.
  - The `*` item contains `in 62% of matches` and no reach percentage.
  - With `matched` 0 the chain still renders, without `NaN` or `of matches`.
  - Matched below the last step's reach carries this text as `title` and as a visually hidden description: `These sequences had every step but failed the if condition, the end of the pattern or a later operation`.
  - An empty model shows `Add a match to the query to see its steps`.
- [ ] **Step 5: Implement the panel.** Keep `<ul aria-label="Sequence model">`. Arrows and bars are `aria-hidden`. Bar width is the percentage of a fixed track, in the step's tag colour. The row must stay usable at the left panel's 320 px minimum: the actions may wrap to a second line.
- [ ] **Step 6: Run.** `pnpm vitest run modelChain SequenceModelPanel elementMenus sunburstMenus TimingPanel` and tsc. Expected: PASS.
- [ ] **Step 7: Commit.** `feat(ui): sequence model as a chain with drop-off per step`

### Task 4: Clicking a step highlights it in every tab

**Files:**
- Modify: `ui/src/components/sol-editor/SequenceModelPanel.tsx`, `StreamEditor.tsx`, `ui/src/components/stream/SequenceCanvas.tsx`, `SunburstCanvas.tsx`, `sunburstLayout.ts`, their tests, `ui/e2e/sol-stream-editor.e2e.ts`
- Docs: `docs/stream-timeline.md`, the `sol-examples` entry in `CLAUDE.md`, the gap 5 entry in `docs/superpowers/plans/2026-12-21-sol-replay-streams-followups.md`

**Interfaces:**
- Consumes: `ChainStep`, `segmentAt`.
- Produces:
  - `export type StepHighlight = number | 'prefix' | 'suffix'`, in `sequenceLayout.ts`.
  - Panel props `highlight: StepHighlight | null` and `onHighlight(h: StepHighlight | null): void`.
  - `highlight?: StepHighlight | null` on both canvases, exposed as `data-highlight`.
  - `nodesOfStep(root: SolSunburstNode, h: StepHighlight): Set<number>` in `sunburstLayout.ts`. A number selects nodes with that `element`. Prefix is event nodes with no element node above them; Suffix is event nodes with one above them. The root is never in the set.

- [ ] **Step 1: Write failing tests.**
  - `nodesOfStep`: a tree with prefix, element and suffix nodes, for all three kinds.
  - Panel: a step's name is a button with `aria-pressed`; a click calls `onHighlight(1)`, clicking the pressed one calls `onHighlight(null)`, Escape inside the panel clears it. All and Matched have no button.
  - `SequenceCanvas`: with `'suffix'`, only the suffix segment of the first occurrence's layout keeps full alpha; the runs between split occurrences fade. A numeric highlight keeps later occurrences of that element at full alpha. No highlight draws as today.
  - `SunburstCanvas`: arcs outside `nodesOfStep` fade in both charts, and hovering still shows its own path.
  - `StreamEditor`: the highlight survives a tab switch, a Replayed/Recorded switch and an appended page. It clears on a new result. Barcode's "Show its events" presses the matching step in the panel.
- [ ] **Step 2: Run.** `pnpm vitest run sunburstLayout SequenceModelPanel SequenceCanvas SunburstCanvas StreamEditor`. Expected: the new tests FAIL.
- [ ] **Step 3: Implement.** Remove the `setHighlight(null)` calls on tab and view change, and pass `highlight` to both canvases in every tab. "Show its events" in Paths clears the highlight, as it does today, so the selected node isn't faded.
- [ ] **Step 4: Add the e2e test** `model: chain, drop-off and step highlight`. The mocked result gains `reached` and `optional`. Assert the drop text, click a step, and check `data-highlight` on Examples, Barcode and Paths.
- [ ] **Step 5: Update the docs.** `reached`, `optional`, rows without a match, the panel's behaviour, and gap 5 marked done.
- [ ] **Step 6: Run everything.** `pnpm exec tsc -b --noEmit && pnpm vitest run && pnpm exec playwright test e2e/sol-stream-editor.e2e.ts`. Expected: all pass (2043 unit tests and 12 e2e before this plan).
- [ ] **Step 7: Commit.** `feat(ui): highlight a model step in Examples, Barcode and Paths`
