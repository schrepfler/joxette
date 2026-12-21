# SOL row markers, headers and split pieces — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Examples/Barcode rows get Motif-style tag markers (a view option), a header row with field columns, and split pieces shown as Off | Dividers | Rows, with every `match split` occurrence tagged.

**Architecture:** The `sol` engine reports pieces and every occurrence's element spans in merged-sequence indices. `joxette-service` passes them to each example as `fields`, `pieces`, `piecesCut` and `occurrences` (additive JSON). The UI layout (`sequenceLayout.ts`) turns them into extra bars, dividers, per-piece rows and field cells. `SequenceCanvas` only paints. The editor wires two URL-backed view options.

**Tech Stack:**
- Java 25: the `sol` zero-dependency library and `joxette-service` (JUnit 5, `@ParameterizedTest`).
- React 19 / TypeScript UI: canvas 2D; vitest + jsdom; Playwright e2e; pnpm.

**Spec:** `docs/superpowers/specs/2026-12-21-sol-row-markers-design.md`

## Global Constraints

- Build: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal`, `unset JDK_JAVA_OPTIONS`, `mvn` (no mvnw); one service test class at a time. pnpm only.
- Hidden engine dims start with `#` and never reach the API. `entity_id` never gets a field column.
- Markers:
  - Tag line 2 px in the tag colour, with a small bold label "tab" in the tag colour above the line's start.
  - Prefix, suffix, gap and between runs get a 1 px hairline in `colors.grid` and no label.
  - Bars (today's drawing) stay unchanged.
  - Hit rectangles are identical in both modes.
- Label tab rule: a tag bar gets a tab unless it is contiguous with the previous tag bar in the row (no event between) **and** has the same label. In that case its line joins the previous one across the 2 px chip gap. Otherwise segments keep the 2 px break.
- View options:
  - `marks: 'bars' | 'markers'`, default `markers`, URL `marks=bars` only.
  - `split: 'off' | 'dividers' | 'rows'`, default `dividers`, URL `split=off|rows` only.
  - The Split group shows only when some shown example has `pieces.length > 1`. It is disabled with the tooltip "Split pieces show in the Replayed view" in the Recorded view, where it acts as `off`.
- Field columns: at most 4, each 72 px, then a `+N` header whose tooltip lists the rest.
- Count line in Rows mode: `N pieces of M entities` (shown entities).
- Every piece row keeps the entity's full row menu. Up/Down step through piece rows. `example=` scrolls to the entity's first piece.
- A divider's tooltip lists its piece's fields. Pieces the 80-event cap drops show `+k more pieces` on the last shown piece of that entity.
- Commit trailers on every commit:
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`
  `Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4`

## Review Focus

1. A `filter` after `match split` drops the first piece: tags must land on the right events in every remaining piece, and the model/sunburst first-occurrence spans must too.
2. A query without `match split` (or one ending in `combine`): no Split group, exactly one piece, `fields` only from the final dims. Bars mode draws exactly what it draws today.
3. Rows mode with `Fold`/`Align`/`Fold + align`: each piece folds and aligns on its own, and element keys stay unique across a row's pieces.
4. The 80-event cap cutting a piece in half or dropping later pieces: shown pieces are clipped, `+k more pieces` appears, nothing throws.
5. `split=rows` in the URL while the Recorded view is on: rows render as Off and the Split group is disabled. Switching back to Replayed restores Rows.

---

### Task 1: Engine reports pieces and every occurrence's spans

**Files:**
- Modify: `sol/src/main/java/com/sol/engine/SolResult.java`, `sol/src/main/java/com/sol/engine/SolEngine.java`
- Test: `sol/src/test/java/com/sol/engine/SolSplitPiecesTest.java` (new)

**Interfaces:**
- Produces:
  - `SolResult.Piece(int from, int to, Map<String,Object> dims)`: a contiguous range over `sequence().events()`.
    - In order, covering every event.
    - One `split_index` group per piece: the run before a match and the match together; the tail is its own piece.
    - `dims` excludes `#` keys.
  - `SolResult.pieces()` is `List<Piece>`: exactly one piece `[0, n)` with the final dims when no split survives.
  - `SolResult.occurrenceSpans()` is `List<List<ElementSpan>>`: per occurrence in order, merged-sequence indices.
    - Empty unless the last match operation was `match split`.
    - Occurrences whose piece a later `filter` dropped are absent.
  - In split mode, `elementSpans()` = `occurrenceSpans().get(0)` when non-empty. This fixes the shift after a `filter`.
  - The existing 4- and 6-argument constructors keep working, defaulting the new components to `List.of()`.

- [ ] **Step 1: Write the failing tests** (`@ParameterizedTest` where cases share a shape):
  - `splitPiecesGroupTheRunBeforeEachMatchWithIt`: sequence `x a b x a b x`, `match split A(a) B(b)`.
    - `pieces` = `[(0,3,{split_index:0,split_count:2}), (3,6,{1,2}), (6,7,{2,2})]` (dims compared on these two keys).
    - `occurrenceSpans` = `[[A:1-2, B:2-3], [A:4-5, B:5-6]]`, with each `ElementSpan`'s element index as the parser numbers it.
  - `filterDroppingTheFirstPieceKeepsSpansOnTheirEvents`: same query plus `filter SEQ.split_index > 0` (drops both index-0 pieces; if SOL reads sequence dims another way, use that and keep the intent: drop the first occurrence's pieces).
    - Expected: `elementSpans` index the first *remaining* match's `a`/`b` in the merged sequence.
    - Expected: `occurrenceSpans` has the surviving occurrences only.
  - `noSplitGivesOnePieceWithTheFinalDims`: `match A(a)` gives `pieces = [(0,n, dims)]` and `occurrenceSpans = []`.
  - `combineAfterSplitGivesOnePiece`: as in `SolEngineTest`'s combine cases.
  - `hiddenDimsNeverLeak`: no piece dims and no `sequence().dims()` key starts with `#`.
- [ ] **Step 2: Run them, expect FAIL** (compile errors on `pieces()` / `occurrenceSpans()`).
  `cd sol && mvn -q test -Dtest=SolSplitPiecesTest`
- [ ] **Step 3: Implement.**
  - In `applyMatch` (split branch), give each matched sub-sequence a hidden dim `#spans`: its occurrence's spans, relative to the sub-sequence start.
  - Before `mergeTo`, walk `state.sequences()` with a running offset:
    - group consecutive sub-sequences with equal `split_index` (a sequence with no `split_index` is its own group) into `Piece`s;
    - shift each `#spans` by its offset into `occurrenceSpans`;
    - strip `#` keys from all dims.
  - Spans are not remapped by a `replace` after a split. Note this in the `ElementSpan` javadoc, replacing its "first occurrence's" sentence.
- [ ] **Step 4: Run** `cd sol && mvn -q test`. Expected: all `sol` tests pass, existing ones unchanged.
- [ ] **Step 5: Commit** `feat(sol): report split pieces and every occurrence's spans`.

### Task 2: Examples carry fields, pieces and later occurrences

**Files:**
- Modify:
  - `joxette-service/src/main/java/com/joxette/replay/SolSegments.java`
  - `joxette-service/src/main/java/com/joxette/replay/SolMatchService.java` (`toExample`, `SolSequenceExample`)
  - `ui/src/api/client.ts`
- Test: `joxette-service/src/test/java/com/joxette/replay/SolSegmentsTest.java`, `SolMatchServicePageTest.java`

**Interfaces:**
- Consumes: Task 1's `pieces()` and `occurrenceSpans()`.
- Produces (Java, mirrored in TS):
  - `SolSegments.occurrences(SolResult, List<PatternElement>) -> List<Occurrence>`.
    - `record Occurrence(int occurrence, String kind /* tag|gap */, String label, int element, int from, int to)`.
    - Built for occurrences 1…k−1 only (occurrence 0 is `segments`). Same kind and label rule as `compute`. Anchors are skipped, as are empty spans.
  - `SolSequenceExample` adds:
    - `Map<String,Object> fields`: final dims minus `entity_id` and `#*`, plus `split_count` from `pieces.get(0).dims()` when `pieces.size() > 1`;
    - `List<PieceView> pieces` (`record PieceView(int from, int to, Map<String,Object> fields)`), each piece's dims minus `entity_id`, clipped to `MAX_EXAMPLE_EVENTS`;
    - `int piecesCut`: the number of pieces that start at or past the cap;
    - `List<Occurrence> occurrences`, clipped like `segments`.
  - TS:
    - `SolSequenceExample` gains `fields: Record<string, unknown>`, `pieces: { from: number; to: number; fields: Record<string, unknown> }[]`, `piecesCut: number` and `occurrences: SolOccurrence[]`.
    - `export interface SolOccurrence { occurrence: number; kind: 'tag' | 'gap'; label: string | null; element: number; from: number; to: number }`.
    - Test fixtures (`ui/src/components/sol-editor/testFixtures.ts`) default them to `{}`, a single full piece, `0` and `[]`.

- [ ] **Step 1: Failing tests.**
  - `SolSegmentsTest.occurrencesCoverEveryLaterMatch`: the Task 1 sequence gives `[Occurrence(1,"tag","A",…,4,5), Occurrence(1,"tag","B",…,5,6)]`.
  - `SolMatchServicePageTest` (or the nearest test building examples through `toExample`):
    - `exampleCarriesFieldsPiecesAndOccurrences`: a split query on two matches gives `fields` containing `split_count=2` and not `entity_id`, 3 `pieces`, and `piecesCut = 0`;
    - `piecesPastTheCapAreCounted`: more than 80 events with a third piece starting past 80 gives `piecesCut = 1` and the last shown piece's `to` = 80.
- [ ] **Step 2: Run, expect FAIL.**
  `cd joxette-service && mvn -q test -Dtest=SolSegmentsTest`, then `-Dtest=SolMatchServicePageTest`
- [ ] **Step 3: Implement** as in Interfaces. `SolScanPartial` and `SolSunburst` keep using `segments` (occurrence 0) unchanged.
- [ ] **Step 4: Run both test classes, then `-Dtest=SolScanPartialTest` and `-Dtest=SolSunburstTest`.** Expected PASS. Run `cd ui && pnpm exec tsc -b`; expected clean.
- [ ] **Step 5: Commit** `feat(sol): examples carry fields, split pieces and later occurrences`.

### Task 3: Layout — occurrence bars, tabs, pieces and field columns

**Files:**
- Modify: `ui/src/components/stream/sequenceLayout.ts`
- Test: `ui/src/components/stream/sequenceLayout.test.ts`

**Interfaces:**
- Consumes: Task 2's TS types.
- Produces:
  - `export type SplitView = 'off' | 'dividers' | 'rows'`; `LayoutOptions.split?: SplitView` (default `'dividers'`). The caller passes `'off'` for the Recorded view.
  - `LayoutOptions.fields?: string[]`: the field columns, in order. `export function fieldColumns(examples: SolSequenceExample[], split: SplitView): { shown: string[]; more: string[] }`.
    - Names are the union of `fields`, plus piece fields in rows mode, sorted.
    - `split_index` comes first in rows mode, then `split_count`.
    - `shown` holds at most 4 names.
  - `SeqMetrics` adds `fieldW: 72`. The header area width becomes `headerW + shown.length * fieldW`, and every x that used `headerW` uses `rowHeaderW(layout)`. `export function rowHeaderW(l: SequenceLayout): number`.
  - `SeqElement` `bar` and `chip` gain `occurrence?: number`; `elementKey` appends `:o<k>`.
    - Cells inside occurrence k ≥ 1 spans are laid as bars and chips whose `segment` is the index of the occurrence-0 segment with the same `element`, so menus and highlight work.
    - The suffix (or between) bar they sit in is split around them, using `piece` as for removed records.
  - `LaidBar` gains `tag: boolean`, `tab: boolean` and `joinPrev: boolean`, following the label tab rule in Global Constraints.
  - `LaidRow` gains:
    - `piece: number | null`: the piece index in rows mode, else null;
    - `fields: Record<string, unknown>`: the example's fields, or in rows mode the piece's fields merged over the example's;
    - `dividers: { x: number; label: string; tip: string }[]`: dividers mode only, one at the start of each piece after the first, labelled with that piece's `split_index`;
    - `more: number`: `piecesCut`, set on the entity's last laid row only.
  - In rows mode, each piece of each example is its own `LaidRow` (same `example`), laid from that piece's events only. Folding and aligning apply per laid row. `SeqElement.row` stays the **laid row index**: check every `row:` use and convert it where it means the example. `LaidRow.example` stays the example index.
  - `SeqElement` `row` element keeps its kind, and its menu uses `LaidRow.example`.
  - `moveFocus` Up/Down moves between laid rows (pieces). Add `export function firstRowOf(l: SequenceLayout, example: number): number`, used for `example=`.

- [ ] **Step 1: Failing tests** (`it.each` for the mode × split grid):
  - `laysLaterOccurrencesAsBarsOfTheirElement`: the Task 2 shape. Bars for elements A and B with `occurrence: 1` sit at events 4–5 and 5–6; their `segment` equals occurrence 0's; the suffix bar is split around them.
  - `tabRule`: `Cov Fix` contiguous gives two tabs; `Cov Cov` contiguous (two occurrences) gives the second `tab: false, joinPrev: true`; `Cov x Cov` gives two tabs.
  - `dividersAtPieceStarts`: 3 pieces give 2 dividers whose x is the first chip x of pieces 2 and 3, with labels `'1'` and `'2'`, and the tip listing `split_index=1, split_count=2`.
  - `rowsModeLaysOnePieceRowEach`: 3 laid rows with `example` 0, `piece` 0/1/2 and events sliced by piece; keys are unique across them; Down from piece 0 goes to piece 1.
  - `rowsModeFoldsEachPiece`: a long prefix inside piece 1 folds within that row only.
  - `offIgnoresPieces`: one row, no dividers.
  - `fieldColumnsCapAtFour`: 6 field names give 4 `shown`, 2 `more`, and `split_index` first in rows mode.
  - `moreMarksTheLastPieceRow`: `piecesCut: 2` gives `more: 2` on the last laid row of that example only.
- [ ] **Step 2: Run, expect FAIL.** `cd ui && pnpm vitest run src/components/stream/sequenceLayout.test.ts`
- [ ] **Step 3: Implement** as in Interfaces.
- [ ] **Step 4: Run** `pnpm vitest run src/components/stream src/components/sol-editor`. Expected PASS; existing tests change only where `row` now means the laid row.
- [ ] **Step 5: Commit** `feat(ui): lay out occurrence bars, label tabs and split pieces`.

### Task 4: Canvas — markers, header row, field cells, dividers

**Files:**
- Modify: `ui/src/components/stream/SequenceCanvas.tsx`, `ui/src/components/stream/stream.css`
- Test: `ui/src/components/stream/SequenceCanvas.test.tsx`

**Interfaces:**
- Consumes: Task 3's layout.
- Produces: `SequenceCanvas` props `marks?: 'bars' | 'markers'` (default `'markers'`) and `split?: SplitView`.

**What it draws:**
- Header row: a DOM row `role="row"` `data-testid="seq-header"` above the stage. It holds `Entity`, the field names, `+N` (title = the rest, comma-separated) and `Sequence`. It stays fixed vertically and keeps its widths aligned with `rowHeaderW`.
- Each row's field cells: the value as text, truncated with `…` to `fieldW − 8`.
- Dividers: dashed (`[3, 2]`) 2 px lines in `colors.muted` through the row, with the label above (Examples only; Barcode has no label).
- `+k more pieces`: in `colors.muted`, after the last chip of the row that carries `more`.
- Markers mode: lines and tabs as in Global Constraints.
- The hidden list:
  - a row's label = `entity <id>, piece <i+1> of <n>` in rows mode, plus `, <name> <value>` for each shown field;
  - a divider is not a list item.

- [ ] **Step 1: Failing tests:**
  - `headerRowNamesTheColumns` (`Entity`, `split_count`, `Sequence` for a split example in dividers mode; `+2` titled with the rest for 6 fields);
  - `rowsModeLabelsPieces` (`entity e1, piece 2 of 3, split_index 1, split_count 2`);
  - `marksDoNotMoveHitAreas`: in each mode, clicking the centre of a prefix bar's rect opens the same menu (`onMenu` called with the same element), via `it.each(['bars', 'markers'])`;
  - `markersCountTabs`: expose `data-tab-count` on the canvas, as `data-suffix-count` was in the Paths work; `Cov Cov` contiguous gives `1`, in markers mode only.
- [ ] **Step 2: Run, expect FAIL.** `pnpm vitest run src/components/stream/SequenceCanvas.test.tsx`
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `pnpm vitest run src/components/stream`. Expected PASS.
- [ ] **Step 5: Commit** `feat(ui): markers, header row, field cells and piece dividers`.

### Task 5: Editor — view options, URL, count line, docs, e2e

**Files:**
- Modify:
  - `ui/src/components/sol-editor/editorUrlState.ts`
  - `ui/src/components/sol-editor/ResultTabs.tsx`
  - `ui/src/components/sol-editor/StreamEditor.tsx`
  - `ui/src/components/sol-editor/PreviewFooter.tsx`
  - `docs/stream-timeline.md`
- Test:
  - `editorUrlState.test.ts`, `useEditorUrlState.test.tsx`, `ResultTabs.test.tsx`, `StreamEditor.test.tsx`
  - `ui/e2e/sol-stream-editor.e2e.ts`

**Interfaces:**
- Consumes: Tasks 3–4.
- Produces:
  - URL state `marks` and `split` (in `KEYS`).
  - `ResultTabs` toolbar groups, next to Layout, with the same `btnActive` buttons:
    - `role="group" aria-label="Marks"` with buttons `Bars` and `Markers`;
    - `aria-label="Split"` with buttons `Off`, `Dividers` and `Rows`.
  - `previewStatus(result, rowCount, atEnd, speed, pieces?: { pieces: number; entities: number })` prefixes `N pieces of M entities · ` when given.
  - The editor passes it in rows mode. `example=` uses `firstRowOf`.
  - The Barcode tab's canvas gets the same `marks` and `split` (it has no divider labels).

- [ ] **Step 1: Failing tests:**
  - URL round-trip: `marks=bars` and `split=rows` parse and write; the defaults are omitted; unknown values fall back to the defaults.
  - `splitGroupOnlyWhenSomeExampleHasPieces` (hidden with one piece, shown with three).
  - `splitDisabledInRecordedView`: disabled, with the title "Split pieces show in the Replayed view"; the canvas gets `split='off'`.
  - `rowsModeCountLine`: `3 pieces of 1 entities · …`.
  - e2e `rows: marks, header and split pieces`: a mocked split response.
    - Default markers: the `seq-header` contains `split_count`.
    - Clicking `Rows` puts `split=rows` in the URL and the footer shows `pieces of`.
    - Clicking `Bars` puts `marks=bars` in the URL.
- [ ] **Step 2: Run, expect FAIL.** `pnpm vitest run src/components/sol-editor`
- [ ] **Step 3: Implement**, and update `docs/stream-timeline.md`:
  - the URL keys list (`marks`, `split`);
  - an Examples paragraph on Markers/Bars, the tab rule, the header row, field columns and Split Off/Dividers/Rows (including the Recorded-view rule and `+k more pieces`).
- [ ] **Step 4: Run**:
  - `pnpm exec tsc -b`; expected clean;
  - `pnpm vitest run`; expected all pass;
  - `pnpm exec playwright test e2e/sol-stream-editor.e2e.ts`; expected all pass.
- [ ] **Step 5: Commit** `feat(ui): marks and split view options in the SOL editor`.
