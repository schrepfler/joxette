# SOL Table tab Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A Table result tab that groups the scanned sequences (or split pieces) by a field and shows counts, matched share, median times and one measure.

**Architecture:** The engine marks which pieces matched. Each cached `SolScanPartial` also keeps its units' fields and times; a pure `SolGroups` turns partials plus `groupBy`/`measure` into rows, served by `POST …/sol-groups`. The UI adds a tab with two pickers and its own status line.

**Tech Stack:** Java 25 (`sol`, `joxette-service`), JUnit 5/AssertJ, React 19/TypeScript, TanStack Query, vitest, Playwright.

**Spec:** `docs/superpowers/specs/2026-12-22-sol-table-tab-design.md`

## Global Constraints

- `sol` stays a zero-dependency library. `SolResult.matched()` keeps its meaning.
- Pages of 100 entities; the table starts at 500, steps by 500, at most 5000. At most 200 groups. Text values are cut to 500 characters plus `…`.
- `#matched` is the only reserved group name. Examples, Paths, Barcode, model panel and replay results don't change.
- Exact copy: `(none)`, `Other (N values)`, `Scan 500 more`, `limit reached`, `includes sequences removed by filter MATCHED`, `N left empty by the query`, `To group by an event field, add for example: set plan = SEQ[0].plan`.
- Java: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal`, `unset JDK_JAVA_OPTIONS`, `mvn` (no mvnw), one test class at a time in `joxette-service`; install `sol` first when it changed. Prefer `@ParameterizedTest`; never `Thread.sleep`. UI: `pnpm` only.
- Stage files by name. Never commit `claude-session.txt`, `claude_session.txt`, `ui/tsconfig.tsbuildinfo`, `.superpowers/`, `target/`, test reports.
- Commits end with the `Co-Authored-By` and `Claude-Session` trailers given in the dispatch.

## Review Focus

1. A field that is `NaN` or infinite → grouped as its text, ignored by Sum/Average; never an exception (Task 2).
2. A field holding numbers in some sequences and text in others → kind `text`, grouped by text, so `1` and `"1"` are one row (Task 2).
3. An integer above 2^53 as the group (an ID) → shown exactly, not rounded by the browser (Task 2).
4. "Scan 500 more" fails → the table stays, with Retry (Task 4).
5. A link with `group=` naming a field the query no longer sets → one `(none)` row and the name still in the picker (Task 4).

---

### Task 1: Engine marks matched pieces

**Files:**
- Modify: `sol/src/main/java/com/sol/engine/SolResult.java` (`Piece`), `sol/src/main/java/com/sol/engine/SolEngine.java`
- Test: `sol/src/test/java/com/sol/engine/SolSplitPiecesTest.java`

**Interfaces:**
- Produces: `record Piece(int from, int to, Map<String, Object> dims, boolean matched)`; keep a 3-argument constructor (`matched = false`) for callers that don't care.

- [ ] **Step 1: Write failing tests** using the class's existing helpers; events `x a b c b y` unless noted, asserting `pieces().stream().map(Piece::matched)`:
  - `match split b` → `[true, true, false]` (two run+match pieces, then the tail).
  - `match a >> b` → `[true]`; `match z` → `[false]`; no match operation (`set n = 1`) → `[false]`.
  - `match split b` then `match c` → `[false, true, false]` (piece 1 is `c b`): the last match decides, per piece.
  - `match split b` then `replace b with q` → `[true, true, false]`.
  - `match split b` then `combine` → one piece, `[true]`.
  - No piece's `dims()` holds a key starting with `#`.
- [ ] **Step 2: Run** `mvn -q -pl sol test -Dtest=SolSplitPiecesTest` — expect a compile failure or failures on `matched`.
- [ ] **Step 3: Implement.** A hidden dim `MATCHED_DIM = SPAN_PREFIX + "matched"`, set on each sequence that matches in `applyMatch(split=false)`; cleared where `OCCURRED_DIM` is cleared; ORed by `applyCombine` like `OCCURRED_DIM`. A piece's `matched` = its sequence had `MATCHED_DIM` or `OCCURRED_DIM`, read before `stripHiddenDims`, ORed when a run joins its match. Where no split survives, the single piece takes `SolResult.matched()`'s final value. Extend the `Piece` Javadoc.
- [ ] **Step 4: Run** `mvn -q -pl sol install` — all `sol` tests pass (314 before this task); then `mvn -q -pl joxette-sol test` — 36 pass.
- [ ] **Step 5: Commit** `feat(sol): say which split pieces matched`.

### Task 2: Units in the scan partial, and `SolGroups`

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/replay/SolGroups.java`, `joxette-service/src/test/java/com/joxette/replay/SolGroupsTest.java`
- Modify: `joxette-service/src/main/java/com/joxette/replay/SolScanPartial.java`, `SolMatchService.java` (`nearestRank` package-private), `joxette-service/src/main/java/com/joxette/streams/SequencePageCache.java` (`weightOf`)
- Test: `SolScanPartialTest.java`, `SequencePageCacheTest.java`

**Interfaces:**
- Consumes: `SolResult.Piece.matched()`.
- Produces:

```java
// SolScanPartial gains two last components
List<Unit> units, int emptied
/** Values are String, Boolean, Number, java.time.Duration or null. */
public record Unit(Map<String, Object> fields, boolean matched, long originalMs, long replayedMs) {}

public final class SolGroups {
  public static final String MATCHED = "#matched";
  static final int MAX_GROUPS = 200;
  /** What the program alone decides. */
  public record Shape(boolean hasMatch, boolean pieces, boolean matchedFilterSkipped,
                      List<SolOperation> unitOps, List<String> setFields) {
      public static Shape of(List<SolOperation> ops);
  }
  public record Field(String name, String kind) {}   // number | duration | boolean | text
  public record Row(Object value, int units, int matched, long medianOriginalMs, long medianReplayedMs,
                    int measureCount, Double sum, Double average) {}
  public record Result(String unit, boolean hasMatch, boolean matchedFilterSkipped, int scanned, int empty,
                       List<Field> fields, String groupBy, String measure, Row all, List<Row> groups,
                       Row other, int otherValues) {}
  public static Result of(List<SolScanPartial> partials, Shape shape, String groupBy, String measure);
}
```

- [ ] **Step 1: Write failing `Shape` tests** (parameterized over query → `matchedFilterSkipped`, `pieces`, `hasMatch`):

| Query | skipped | pieces | hasMatch |
|---|---|---|---|
| `match a >> b` ⏎ `filter MATCHED` | true | false | true |
| `match a` ⏎ `filter MATCHED` ⏎ `set p = SEQ[0].p` | true | false | true |
| `match a` ⏎ `filter MATCHED` ⏎ `match b` | false | false | true |
| `match split a` ⏎ `filter MATCHED` | false | true | true |
| `match a` ⏎ `filter not MATCHED` | false | false | true |
| `match a` ⏎ `filter MATCHED and length(SEQ) > 1` | false | false | true |
| `match split a` ⏎ `combine` | false | false | true |
| `set n = 1` | false | false | false |

  `setFields`: distinct `SetOp` targets without a `.`, in order, without `entity_id` and names starting with `#`.
- [ ] **Step 2: Write failing scan tests** in `SolScanPartialTest`:
  - `match home >> search` + `filter MATCHED`: units = scanned; matched units = `matched()`; an unmatched unit has the fields a later `set` gives it; `slots`, `matchedIds` and totals equal those before this change.
  - `filter length(SEQ) > 3` empties sequences: they give no unit and count in `emptied`; entities with no records count in neither.
  - A `sequence` unit's times equal the example's `originalTotalMs`/`replayedTotalMs`. A `piece` unit's recorded time is last − first record timestamp among its events that map to a record (0 with fewer than two), its replayed time `offsets[to-1] − offsets[from]`.
  - Fields: no `entity_id`, no `#` keys; a `Duration` stays a `Duration`; a list becomes its text; text of 501 characters becomes 500 + `…`.
- [ ] **Step 3: Write failing `SolGroups.of` tests** over hand-made units:
  - Groups by units descending, then value (numbers numerically, text by `compareTo`, null last); `null` and an absent field are one group with `value == null`, the string `"null"` another.
  - `1L` and `1.0` one group; numbers mixed with text → kind `text` and `1` with `"1"` one group; a field that is null everywhere has kind `text`.
  - `Double.NaN` groups as the text `NaN` and is not in `measureCount`, `sum` or `average`.
  - Integers outside ±(2^53 − 1) come out as text.
  - A duration group value and a duration measure are milliseconds. A `text` or unknown measure gives `measureCount 0`, null sum and average.
  - 203 values → 200 groups, `otherValues == 3`, `other` median equal to the median of those units computed directly; exactly 200 → `other == null`.
  - `groupBy` null → first of `setFields`; else `#matched` with a match; else null and only `all`. `#matched` without a match behaves as null. An unseen name → one `(null)` group and echoed back.
  - `fields` in `setFields` order, then by name; a `set` field no unit has is absent.
  - No units: `all.units == 0`, medians 0, no groups.
- [ ] **Step 4: Run** `mvn -q -pl joxette-service test -Dtest=SolGroupsTest` and `-Dtest=SolScanPartialTest` — expect failures.
- [ ] **Step 5: Implement.** In `scan`, reuse the first engine result for the units when no filter was skipped, or when the sequence matched and the program has no `match split`; otherwise run `shape.unitOps()` as well. Medians use `nearestRank(…, 0.5)`. Kinds are decided over all partials before keys are made.
- [ ] **Step 6: Weight.** Failing test in `SequencePageCacheTest`: a partial with units weighs more than without by at least 2 bytes per character of its field names and text values plus a fixed cost per unit and per field. Implement with named constants, like the ones there.
- [ ] **Step 7: Run** `SolGroupsTest`, `SolScanPartialTest`, `SequencePageCacheTest`, `SolMatchServiceBatchTest`, `SolMatchServicePageTest`, one at a time — all pass.
- [ ] **Step 8: Commit** `feat: group scanned sequences by a field`.

### Task 3: `POST /cassettes/entities/{type}/sol-groups`

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/replay/SolMatchService.java`, `CassetteController.java`, `docs/openapi.json`, `docs/stream-timeline.md`, `CLAUDE.md` (table row next to `sol-examples`)
- Test: `SolMatchServicePageTest.java`; the existing controller test that covers `sol-examples`

**Interfaces:**
- Consumes: `SolGroups.Shape.of`, `SolGroups.of`, `PageScan.page`.
- Produces:

```java
public SolGroupsResult groups(String entityType, String query, SolProgram program, Map<String, ?> params,
        LoadOptions options, double speed, int maxSequences, String groupBy, String measure) throws SQLException;
/** SolGroups.Result's fields plus entityTotal and hasMore, flat in the JSON. */
public record SolGroupsResult(String unit, boolean hasMatch, boolean matchedFilterSkipped, int scanned,
        long entityTotal, int empty, boolean hasMore, List<SolGroups.Field> fields, String groupBy, String measure,
        SolGroups.Row all, List<SolGroups.Row> groups, SolGroups.Row other, int otherValues) {}
// CassetteController
public record SolGroupsRequest(@NotBlank String query, Instant from, Instant to, List<String> messageTypes,
        Map<String, Object> params, Double speed, Integer maxSequences, String groupBy, String measure) {}
```

- [ ] **Step 1: Write failing service tests** with 250 entities:
  - `maxSequences` 150 → `scanned == 200`, `hasMore`; 5000 → 250, no more; 0 or negative → one page.
  - `scanned` equals count mode's `totalSequences`; for `QUERY` + `filter MATCHED`, `all.matched` equals `matchedSequences`.
  - A second call with another `groupBy` and `measure` calls `loader.loadPage` no further time; so does the first call after `previewPage` read the same pages with the same query.
  - `loader.loadEntities` is never called.
- [ ] **Step 2: Implement `groups`**: whole pages through `PageScan.page` until `ceil(maxSequences / 100)` pages (1–50) or the end. Run the page test class — passes.
- [ ] **Step 3: Write a failing controller test** beside the `sol-examples` ones: 200 with the flat JSON; `400 ERR_SOL_PARSE` for a bad query; `400` for `speed: 0`; a `requestId` goes through `timelineRequests.run`. Null `value`, `other`, `sum`, `average` and `groupBy` are present or omitted as the service's JSON settings do for other nulls; record which in the endpoint's description.
- [ ] **Step 4: Implement the endpoint** (operationId `solGroups`, default 500, cap 5000) with the same option building as `solExamples`; share a private helper instead of copying it. Run the controller test.
- [ ] **Step 5: Docs.** Update `docs/openapi.json` the way `SpringDocIT` expects and run that test; add the `CLAUDE.md` row and a "Table" paragraph in `docs/stream-timeline.md` (the unit, the skipped `filter MATCHED`, the extent, ID order).
- [ ] **Step 6: Commit** `feat: sol-groups endpoint for the stream editor's table`.

### Task 4: The Table tab

**Files:**
- Create in `ui/src/components/sol-editor/`: `useSolGroups.ts`, `GroupTable.tsx`, `groupTable.ts` (formatting and sorting), each with a test file
- Modify: `ui/src/api/client.ts`, `ResultTabs.tsx`, `editorUrlState.ts`, `PreviewFooter.tsx`, `SequenceModelPanel.tsx`, `StreamEditor.tsx` and their tests; `ui/e2e/sol-stream-editor.e2e.ts`

**Interfaces:**
- Consumes: Task 3's JSON.
- Produces:

```ts
// client.ts — cancellable through requestId like postSolExamples
cassettesApi.solGroups(entityType: string, body: SolGroupsBody, signal?: AbortSignal): Promise<SolGroupsResult>
// editorUrlState.ts: tab 'table'; `group?: string` and `measure?: string`, absent = default / none
// useSolGroups.ts
export const GROUPS_STEP = 500, GROUPS_MAX = 5000
useSolGroups(input: { entityType, query, speed, from?, to?, messageTypes?, groupBy?, measure?, enabled }):
  { result: SolGroupsResult | null; loading: boolean; error: PreviewError | null; canScanMore: boolean; scanMore(): void; retry(): void }
// groupTable.ts
type SortKey = 'value' | 'units' | 'share' | 'matched' | 'original' | 'replayed' | 'sum' | 'average'
sortGroups(rows: SolGroupRow[], key: SortKey, dir: 'ascending' | 'descending'): SolGroupRow[]
groupText(value: SolGroupRow['value'], kind: SolGroupFieldKind | 'matched'): string
```

- [ ] **Step 1: URL and tab, test first.** `tab=table&group=plan&measure=amount` round-trips; defaults are left out; other params survive. `ResultTabs` shows four tabs, arrow keys reach Table, and a `tools?: ReactNode` prop fills the space of the hidden controls.
- [ ] **Step 2: `useSolGroups`, test first.** Not called while disabled; asks for 500; `scanMore` asks for 1000 and stops at 5000 or when `hasMore` is false; a change of query, speed, window, types or entity type goes back to 500, a change of group or measure doesn't; the last good result stays while loading and after an error (TanStack drops placeholder data on error, so the hook keeps it itself); `retry` repeats the failed request; abort cancels.
- [ ] **Step 3: `groupTable` and `GroupTable`, test first.**
  - Text: `(none)` for null, `yes`/`no` for `#matched` and booleans, durations through `compactDuration`; numbers grouped by thousands with at most two decimals, except a numeric group value, which is shown as sent.
  - Percentages are whole numbers, `<1%` for a non-zero share below 1, `—` when a denominator is 0; `—` for a null sum or average.
  - Sorting is stable, nulls last in both directions, All first and `Other (N values)` last always; `aria-sort` on the sorted header, buttons in headers.
  - Column title `Pieces` for `unit: 'piece'`; no Matched column without `hasMatch`; Sum/Average only with a measure.
  - With `other`, the note `Sorting covers the 200 largest groups`.
- [ ] **Step 4: `StreamEditor` wiring, test first.** On Table:
  - The pickers: Group by lists `fields` plus Matched (when `hasMatch`) and the URL's name if missing, showing the server's `groupBy` when the URL has none; Measure lists `None` and the number and duration fields. The hint line shows when `fields` is empty.
  - The status line: `Scanned 500 of 12,340 sequences, in ID order`, then ` · N left empty by the query`, ` · includes sequences removed by filter MATCHED` and ` · limit reached` when they apply, and the `Scan 500 more` button; an error adds its message with Retry.
  - `PreviewFooter` shows only Speed (new prop `speedOnly`); the session panel is hidden.
  - The preview doesn't call `fetchMore` by itself; back on Examples a row-less page continues scanning.
  - The model panel's heading says `first N scanned`, and its highlight buttons are `aria-disabled` with the reason `The Table tab has no events to highlight`.
  - The table is dimmed while loading and while the text is newer than its result. It uses `preview.debouncedQuery`.
- [ ] **Step 5: e2e.** Mock `sol-groups`: open Table, see rows, change the group, sort by Matched, scan more, reload the page and find tab, group and measure restored; the page itself doesn't scroll.
- [ ] **Step 6: Run** `pnpm tsc --noEmit`, `pnpm vitest run`, `pnpm playwright test sol-stream-editor` in `ui/` — all pass.
- [ ] **Step 7: Commit** `feat(ui): Table tab, sequences grouped by a field`.

### Task 5: Timing and gap list

**Files:**
- Modify: `docs/benchmarks/2026-12-21-sol-preview-loading.md`, `docs/superpowers/plans/2026-12-21-sol-replay-streams-followups.md`

- [ ] **Step 1:** Repeat that benchmark's warm first-page measurement on `main` and on the branch with its data and method, and time one `sol-groups` request at 500 and one change of group. Record the numbers. If the data or service isn't available, write that it wasn't measured; never estimate.
- [ ] **Step 2:** If the first page is more than 10 % slower on the branch, stop and report before finishing.
- [ ] **Step 3:** Mark gap 7 done in the follow-ups doc and list clicking a group, two-field grouping and CSV as open. Commit `docs: Table tab timing and gap list`.
