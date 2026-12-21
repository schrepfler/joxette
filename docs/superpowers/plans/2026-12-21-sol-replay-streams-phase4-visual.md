# SOL replay-stream editor — phase 4 (visual tabs) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The stream editor's preview gets tabs (Examples, Sunburst, Barcode), a Replayed/Recorded toggle, and a session panel with the scrubber (recorded vs replayed tracks, playhead, dry-run log) and the segment table. Sunburst arcs carry the same kind of action menu as the rows, including "Keep only this path", which writes SOL.

**Architecture:** The server adds to each example the recorded (pre-SOL) sequence, a source index and a schedule offset per reshaped event, and to the batch result two prefix trees (replayed and recorded), built in a new pure `SolSunburst`. The UI keeps logic in pure modules: `sequenceLayout.ts` gains a recorded view, a barcode density and a row subset; `sunburstLayout.ts` (partition, hit-testing, colours, keyboard moves); `scrubber.ts` (warp bands, playhead mapping, merged schedule, dry-run log); `sunburstMenus.ts`; `keepOnlyPath` in `solEdits.ts`. Thin components draw them: `SequenceCanvas` (extended), `SunburstCanvas`, `SessionPanel`, `ResultTabs`.

**Tech Stack:** Java 25 (records, JUnit 5, AssertJ, Mockito), React 19, Canvas 2D, `d3-hierarchy` + `d3-interpolate` (already dependencies), Vitest + Testing Library (jsdom), Playwright (mocked API).

**Spec:** `docs/superpowers/specs/2026-12-21-sol-replay-stream-editor-design.md` — §4 "Sunburst tab", "Original vs reshaped", "Actions on canvas elements", "Element menus" (the *Show in …* items), §5.5 "Scrubber", Non-goals ("only the selected row's replay bars and its segment table show time to scale"). Earlier phases: `docs/superpowers/plans/2026-12-21-sol-replay-streams-phase3-editor.md`, rulings in `docs/superpowers/plans/2026-12-21-sol-replay-streams-followups.md`. Mockup boards "Sunburst tab", "Editing on a timeline" (section 5), "Replay-stream editor" (tab bar, toggle, "how it replays" panel).

## Global Constraints

- UI: pnpm only (never npm); design-system tokens (`var(--ink-*)`, `var(--rule)`, `var(--surface-*)`, `var(--signal-*)`, `var(--font-mono)`); no new hard-coded hex colours outside `sol-colors.ts`.
- Files adapted from the stream renderer keep the streamview licence header (`// Adapted from event-catalog/streamview (server/ui/index.html at 959269664357cc957e9755136abe45b34ce01737),` / `// Copyright 2026 EventCatalog Ltd, Apache License 2.0 — see ./LICENSE and ./NOTICE.` plus a `// Modified for Joxette: …` line). `SunburstCanvas.tsx` reuses `SequenceCanvas`'s resize/DPR/tooltip code, so it carries the header too.
- Order matters, proportions do not, in the Examples and Barcode tabs (x = slot × cell width). Time is drawn to scale only in the session panel.
- Every action that changes behaviour edits the SOL text; View items change only the view. Range-based SOL items are disabled with `STALE_REASON` while the preview is stale (`isStale(ctx)`, `elementMenus.ts`).
- Canvas views (Examples, Barcode, Sunburst) are hit-tested on the canvas and mirrored by a visually hidden, focusable list for the keyboard and screen readers, as `SequenceCanvas` does.
- Durations shown with `compactDuration` (`streamDraw.ts`).
- Java: `export JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal; unset JDK_JAVA_OPTIONS`; `mvn` (no mvnw); service tests one class at a time: `mvn -q -pl joxette-service test -Dtest=<Class>`. Prefer `@ParameterizedTest` for tables of cases.
- Error responses stay RFC 7807 via typed exceptions (no new endpoints in this phase).
- Commit trailers on every commit:
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`
  `Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4`
- Stage files by name. Never stage `ui/tsconfig.tsbuildinfo`, `package-lock.json`, `test-results`, `playwright-report`, `claude-session.txt`, `claude_session.txt`, `.superpowers/`.

## Scope decisions (rulings made while planning)

- **No "Top sequences" tab.** It is on the mockup but not in the spec. Cost: one fewer view; it can come later from the same trees.
- **"Drop this path" is deferred to phase 5.** SOL has no direct "not this prefix" form. Expressing it needs a second `match`, which would move the sequence model off the editor's pattern. Cost: the sunburst menu lacks one spec item until then.
- **Sunburst nodes.** Each pattern-element segment (tag or unnamed gap) is one node, named by its label. A gap's name is `⋯`. Prefix and suffix events are one node each. In the recorded tree, a run of consecutive recorded events that map into the same element segment folds into that element's node. Every other recorded event (including removed ones) is its own node. Trees count matched sequences only (the ones that replay) and stop at depth **12**.
- **"Chance of reaching" a tag** counts sequences whose path has that tag at or after the node.
- **"Keep only this path"** is offered in the Replayed view only, on queries with exactly one `match` line. It writes `start >> <prefix events> >>` before the first pattern element, plus ` >> <suffix events>` after the last. A path that ends inside the prefix gets `start >> e1 >> … >> * >> ` instead. It is refused when the path's element nodes are not consecutive in pattern order (reordered by `replace`), or when an event name can't be written as a pattern event (`isPatternEvent`).
- **Recorded view chips** carry the reshaped index of the first reshaped copy of that record. A removed event has no reshaped copy (`index: -1`): it is drawn faded with a strike line, and its menu offers only "Open message".
- **Scrubber dry-run target.** The log shows each event's source position (`topic p<partition> #<offset>`) and identity routing (`→ <topic>`). The replay dialog's mappings and partition strategy are not applied there. Synthetic events show "not sent". Cost: when a replay uses other routing, the log names the source topic, not the target.
- **Scrubber bands.** Segments are laid end to end on both tracks: a segment's recorded width is its `originalMs` and its replayed width is its `replayedMs`. A cut segment narrows to a point. An unmatched example (no segments) is one band. The playhead inside a cut band maps to the band's recorded end.
- **Playback** runs 1:1 in wall time over the replayed schedule (the schedule already includes `speed`). The playhead is an `<input type="range">` laid over the replayed track (accessible; dragging seeks).
- **Show in Examples** (from the sunburst) filters the Examples and Barcode tabs to the example rows whose path passes through the node, with a banner `<k> of <n> examples pass through <name> · Show all`. It cannot show sessions outside the 25 examples.
- **Segment table** columns: Segment, Events, Recorded, Replayed, plus a Total row. No Rule column.

## Review Focus

1. **Truncated examples:** more than 80 events. `events`, `sources` and `offsetsMs` are capped at 80. `recorded` is capped separately (`recordedTruncated`), and a `sources` value can point past the cap. Recorded rows and the scrubber log must skip those, not throw. Pinned in Task 1 (server caps), Task 3 (layout) and Task 9 (log).
2. **Synthetic and duplicated events:** `replace X with N(new_event)` gives `sources[i] = null`. `replace X with X >> X` maps two reshaped events to one record. The recorded view shows that record once; the scrubber log shows the synthetic event as "not sent"; the merged schedule leaves it out. Pinned in Tasks 1, 3 and 9.
3. **Nothing matched:** zero matched sequences (the sunburst root has `count: 0` and no children, empty `pathNodes`), or an example without segments. The sunburst shows its empty text, the session panel draws one band, and nothing divides by zero. Pinned in Tasks 2, 6, 7 and 9.
4. **All time cut:** every segment has `pace = 0` (replayed total 0). Replayed bands have zero width, the range input has max 0, and Play is disabled with "Nothing to play: the replay takes 0s". Pinned in Task 9 (pure) and Task 10.
5. **Stale preview acting from the sunburst:** the query changes while the shown trees are from older text. "Keep only this path" and "Timing…" are disabled with `STALE_REASON`. A new result clears the sunburst selection and zoom when the node no longer exists. Pinned in Tasks 8 and 7.

---

### Task 1: Recorded sequence, sources and offsets per example (server + types)

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/replay/SolMatchService.java` (`toExample`, `SolSequenceExample`, new `RecordedEvent`)
- Test: `joxette-service/src/test/java/com/joxette/replay/SolMatchServiceBatchTest.java`
- Modify: `ui/src/api/client.ts` (`SolSequenceExample`, new `SolRecordedEvent`)
- Create: `ui/src/components/sol-editor/testFixtures.ts`; modify the fixtures listed in Step 6

**Interfaces:**
- Produces (Java):
  ```java
  public record RecordedEvent(String event, Instant ts, String topic, int partition, long offset) {}
  public record SolSequenceExample(String entityId, List<String> events, Map<String, TagSpan> tags, boolean matched,
      boolean truncated, List<SolSegments.Segment> segments, List<Instant> timestamps, long originalTotalMs,
      long replayedTotalMs, List<RecordedEvent> recorded, boolean recordedTruncated,
      List<Integer> sources, List<Long> offsetsMs, List<Integer> pathNodes, List<Integer> recordedPathNodes) {}
  ```
  `recorded` = the records the loader returned, in order. `event` is the name SOL sees (`EntityRecordAdapter.toSequence(...).events().get(j).name()`). Capped at `MAX_EXAMPLE_EVENTS`, with `recordedTruncated`. `sources[i]` = the index in the **full** recorded list of the record whose `(topic, partition, offset)` equals reshaped event `i`'s dims; `null` for synthetic events. `offsetsMs[i]` = `Schedule.of(events, speed).offsets().get(i).toMillis()`. `sources` and `offsetsMs` are capped like `events`. `pathNodes`/`recordedPathNodes` are `List.of()` here; Task 2 fills them.
- Produces (TS, `client.ts`):
  ```ts
  export interface SolRecordedEvent { event: string; ts: string; topic: string; partition: number; offset: number }
  // SolSequenceExample gains (all required):
  recorded: SolRecordedEvent[]; recordedTruncated: boolean; sources: (number | null)[]; offsetsMs: number[]
  pathNodes: number[]; recordedPathNodes: number[]
  ```
- Produces (`testFixtures.ts`): `export const EXAMPLE_EXTRAS: Pick<SolSequenceExample, 'recorded' | 'recordedTruncated' | 'sources' | 'offsetsMs' | 'pathNodes' | 'recordedPathNodes'>` (all empty / false), and `export function recordedOf(names: string[], t0 = '2026-01-01T00:00:00Z', stepMs = 1000): SolRecordedEvent[]` (topic `t`, partition 0, offset = index).

- [ ] **Step 1: Write the failing tests** in `SolMatchServiceBatchTest` (records are 1 s apart, topic `t`, partition 0, offset = index; see `record(...)`):
  - `examplesCarryRecordedSequenceAndIdentitySources`: `[home, click, search]`, `match home >> * >> search` → `recorded` names `[home, click, search]`, `recorded.get(1).offset() == 1`, `sources == [0, 1, 2]`, `offsetsMs == [0, 1000, 2000]`, `recordedTruncated` false.
  - `removedEventsLeaveGapsInSources`: `[home, click, click, search]`, `match home >> C(click)* >> search\nreplace C with null` → `events == [home, search]`, `sources == [0, 3]`, `recorded` size 4.
  - `syntheticEventsHaveNullSource`: `[home, search]`, `match H(home) >> search\nreplace H with H >> N(new_event)` → `events == [home, new_event, search]`, `sources == [0, null, 1]`.
  - `copiedEventsShareASource`: `[home, search]`, `match H(home) >> search\nreplace H with H >> H` → `sources == [0, 0, 1]`.
  - `offsetsFollowSpeed`: as the first test with speed 2.0 → `offsetsMs == [0, 500, 1000]`.
  - `recordedIsCappedSeparately`: 100 `click` events then `search`, `match click >> * >> search` → `recorded` size 80, `recordedTruncated` true, `events`/`sources`/`offsetsMs` size 80, `sources.get(79) == 79`.

  If the engine rejects one of these `replace` texts, use the spec's equivalent form (`docs/sol-specification.md` §REPLACE), keep the expected values, and ledger `Ruling: test query <old> → <new>`.
- [ ] **Step 2: Run, expect FAIL** (no such accessors): `mvn -q -pl joxette-service test -Dtest=SolMatchServiceBatchTest`.
- [ ] **Step 3: Implement** in `SolMatchService`. `toExample` gains the loaded `records`, the original `Sequence` and the `Schedule`. Use `SolSegments.compute`'s schedule: add `Schedule schedule` to `SolSegments.Timed` (record component, last) rather than computing it twice. Build a `(topic, partition, offset) → first index` map over the records, as `SolResultMapper.index` does.
- [ ] **Step 4: Run, expect PASS**, then the whole class and `SolSegmentsTest`.
- [ ] **Step 5: TS types.** Update `client.ts` as above. Run `cd ui && pnpm tsc --noEmit`; expected: errors in the fixtures listed next.
- [ ] **Step 6: Fixtures.** Create `testFixtures.ts`. Spread `...EXAMPLE_EXTRAS` into every `SolSequenceExample` literal in `SolExamplesPane.colorcheck.test.tsx`, `stream/SequenceCanvas.test.tsx`, `stream/sequenceLayout.test.ts`, `sol-editor/StreamEditor.test.tsx`, `sol-editor/elementMenus.test.ts`, `sol-editor/PreviewFooter.test.tsx`, and add the same fields to the examples in `ui/e2e/sol-stream-editor.e2e.ts` (inline literal; e2e doesn't import from `src`). `pnpm tsc --noEmit` and `pnpm vitest run` pass.
- [ ] **Step 7: Commit** `feat(sol): examples carry the recorded sequence, sources and schedule offsets`.

### Task 2: Sunburst trees and example paths (server + types)

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/replay/SolSunburst.java`
- Test: `joxette-service/src/test/java/com/joxette/replay/SolSunburstTest.java`, `SolMatchServiceBatchTest.java`
- Modify: `SolMatchService.java` (`SolBatchResult.sunburst`, path ids on examples), `ui/src/api/client.ts`, `testFixtures.ts`

**Interfaces:**
- Consumes: Task 1's `RecordedEvent`, `sources`, `offsetsMs`; `SolSegments.Segment`.
- Produces (Java, pure, no I/O):
  ```java
  public final class SolSunburst {
    public static final int MAX_DEPTH = 12;
    public record Step(String name, String kind /* event|tag|gap */, Integer element, String tag /* label when kind=tag */,
                       long originalMs, Long replayedMs) {}
    public record Node(int id, String name, String kind /* root|event|tag|gap */, Integer element, int count,
                       long originalMsSum, Long replayedMsSum, Map<String, Integer> reaches, List<Node> children) {}
    public record Trees(Node replayed, Node recorded) {}
    public static List<Step> replayedSteps(List<String> events, List<Instant> timestamps, List<SolSegments.Segment> segments,
                                           List<Long> offsetsMs, Instant sessionStart);
    public static List<Step> recordedSteps(List<RecordedEvent> recorded, List<Integer> sources, List<SolSegments.Segment> segments);
    public static final class Builder {
      public List<Integer> addReplayed(List<Step> steps);   // node ids along the path, root excluded, ≤ MAX_DEPTH
      public List<Integer> addRecorded(List<Step> steps);
      public Trees build();
    }
  }
  ```
  Steps: prefix and suffix events become one `event` step each. Each tag/gap segment becomes one step (`name` = label, or `⋯` for a gap). Recorded steps fold runs as in the scope decision. Steps use the full (uncapped) lists. A step's `originalMs` = its last event's ts − `sessionStart` (the first recorded ts), clamped ≥ 0. A replayed step's `replayedMs` = `offsetsMs` of its last event; recorded steps have `null`. A child is identified by `(kind, name, element)`. Ids come in creation order: root 0 in each tree, children from 1, unique per tree. Each node on a path gets `count += 1`, `originalMsSum += step.originalMs` and, when non-null, `replayedMsSum += step.replayedMs`. Roots carry the session totals: count = sequences added. `reaches[tag]` += 1 for each tag label among the path's steps at or after the node (the root counts the whole path).
- Produces (Java): `SolBatchResult` gains `SolSunburst.Trees sunburst` (last component). `matchAcrossEntities` adds each matched sequence to one builder and sets the example's `pathNodes`/`recordedPathNodes` to the ids returned (empty for unmatched).
- Produces (TS):
  ```ts
  export interface SolSunburstNode { id: number; name: string; kind: 'root' | 'event' | 'tag' | 'gap'; element: number | null
    count: number; originalMsSum: number; replayedMsSum: number | null; reaches: Record<string, number>; children: SolSunburstNode[] }
  // SolBatchResult gains: sunburst: { replayed: SolSunburstNode; recorded: SolSunburstNode }
  ```
  `testFixtures.ts` gains `export const EMPTY_SUNBURST` (two roots, count 0, no children) and `export function sunburstNode(partial): SolSunburstNode`.

- [ ] **Step 1: Write the failing tests** in `SolSunburstTest` (pure; build steps by hand):
  - `prefixAndSuffixEventsAreNodesElementsAreOne`: segments prefix[intro], tag `home`(0), gap(1) over 3 events, tag `search`(2), suffix[tail] → replayed steps' names `[intro, home, ⋯, search, tail]`, kinds `[event, tag, gap, tag, event]`.
  - `sharedPrefixesMergeAndCount`: two paths `[home, ⋯, search]` and `[home, search]` → root count 2; `home` count 2 with children `⋯`(1) and `search`(1); ids unique; `addReplayed` returns the ids along each path.
  - `reachesCountsTagsAtOrAfter`: path `[home(tag), ⋯, search(tag)]` → `home.reaches == {home:1, search:1}`, `⋯.reaches == {search:1}`.
  - `recordedRunsFoldIntoTheirElement`: recorded `[home, click, click, search]`, sources `[0, 1, 2, 3]`, gap segment over reshaped 1..3 → recorded steps `[home, ⋯, search]`; with sources `[0, 3]` (clicks removed), steps `[home, click, click, search]` with the clicks as `event`.
  - `depthStopsAt12`: a 20-step path → 12 ids.
  - `timesSumOverSequences`: two paths with step `originalMs` 1000 and 3000 → node `originalMsSum == 4000`; recorded nodes have `replayedMsSum == null`.
  - In `SolMatchServiceBatchTest`, `sunburstCoversMatchedSequencesOnly`: e1 `[home, click, search]`, e2 `[click]` (unmatched) → `sunburst.replayed.count == 1`, e1's `pathNodes` size 3, e2's empty.
- [ ] **Step 2: Run, expect FAIL** (class missing).
- [ ] **Step 3: Implement** `SolSunburst` and the wiring. Keep children in insertion order with a `LinkedHashMap` keyed by `kind|name|element`, and build the immutable records in `build()`.
- [ ] **Step 4: Run, expect PASS** (both classes); then `SolSegmentsTest`.
- [ ] **Step 5: TS** types and fixtures. Add `sunburst: EMPTY_SUNBURST` wherever a `SolBatchResult` literal is built, including the e2e mock. `pnpm tsc --noEmit` and `pnpm vitest run` pass.
- [ ] **Step 6: Docs.** In CLAUDE.md's `sol-examples` row, append: "Each example also carries `recorded` (pre-SOL events with topic/partition/offset, ≤ 80, `recordedTruncated`), `sources` (recorded index per event, null = synthetic), `offsetsMs` (schedule offsets) and `pathNodes`/`recordedPathNodes`; the result adds `sunburst` `{replayed, recorded}` prefix trees over matched sequences (depth ≤ 12, `count`, `originalMsSum`, `replayedMsSum`, `reaches`)".
- [ ] **Step 7: Commit** `feat(sol): sunburst prefix trees and example paths in the batch preview`.

### Task 3: Layout: row subset, recorded view, barcode density (`sequenceLayout.ts`)

**Files:**
- Modify: `ui/src/components/stream/sequenceLayout.ts`, test `sequenceLayout.test.ts`

**Interfaces:**
- Consumes: Task 1's example fields.
- Produces:
  ```ts
  export interface SeqMetrics { chipW: number; chipGap: number; chipH: number; barH: number; barTop: number; chipTop: number
    rowH: number; headerW: number; foldW: number; labels: boolean }
  export const CHIP_METRICS: SeqMetrics    // today's constants: 64, 2, 22, 14, 2, 18, 44, 120, 2*64+2, true
  export const BARCODE_METRICS: SeqMetrics // chipW 6, chipGap 1, chipH 8, barH 3, barTop 1, chipTop 5, rowH 14, headerW 120, foldW 13, labels false
  export type SeqView = 'replayed' | 'recorded'
  export interface LayoutOptions { view?: SeqView; metrics?: SeqMetrics; rows?: number[] }
  // SeqElement 'chip' gains `recorded?: number` (recorded index; set in the recorded view, index = first reshaped copy or -1)
  // LaidChip gains `removed: boolean`; LaidRow gains `example: number`; SequenceLayout gains `metrics: SeqMetrics`
  export function layoutSequences(examples, tagColors, folded, opts?: LayoutOptions): SequenceLayout
  ```
  `rows` lists example indices to lay out, in order (default: all). Every `SeqElement.row` is the **example index**. A row's y is its position × `metrics.rowH`. `hitTest`, `rectOf`, `elementOrder` and `moveFocus` resolve rows through `LaidRow.example`, and `moveFocus` Up/Down moves by position. The existing exports keep their names; `CHIP_W`, `ROW_H` etc. stay exported as the `CHIP_METRICS` values.

  Recorded view: the chips are `recorded` (capped list). A record's segment = the segment holding its first reshaped copy (smallest `i` with `sources[i] === j`), else none (`removed: true`, `index: -1`, neutral colour). Folding and bars work on runs of the same segment, as in the replayed view. Tooltips use the recorded ts. A chip's aria label adds ", removed by the query" when removed.

- [ ] **Step 1: Write the failing tests:**
  - `layoutsOnlyTheGivenRowsKeepingExampleIndices`: 3 examples, `rows: [2, 0]` → `rows.map(r => r.example) == [2, 0]`; `hitTest` at y = 0.5 × rowH (header) → `{ kind: 'row', row: 2 }`; `moveFocus({kind:'row', row: 2}, 'ArrowDown') == {kind:'row', row: 0}`.
  - `recordedViewShowsRemovedEvents`: recorded `[home, click, click, search]`, sources `[0, 3]`, segments tag home 0..1, tag search 1..2 → 4 chips; chips 1–2 `removed`, `el.index == -1`, `el.recorded == 1` / `2`; chip 3 `el.index == 1`, colour = `tagColors.search`.
  - `recordedViewShowsACopiedRecordOnce`: sources `[0, 0, 1]` → 2 recorded chips; chip 0 `el.index == 0`.
  - `recordedViewSkipsSourcesPastTheCap`: `recorded` 80 entries, a source of 95 → no chip for it and no throw.
  - `barcodeMetricsDrawNoLabelsAndNarrowCells`: `metrics: BARCODE_METRICS` → chip `w == 6`, second chip `x == headerW + 7`, `layout.metrics.labels === false`; `hitTest` uses the barcode row height.
  - Existing tests stay green unchanged (default options = today's layout).
- [ ] **Step 2: Run, expect FAIL:** `cd ui && pnpm vitest run src/components/stream/sequenceLayout.test.ts`.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run, expect PASS**, then `pnpm vitest run src/components/stream src/components/sol-editor` (callers compile and pass with defaults).
- [ ] **Step 5: Commit** `feat(ui): sequence layout row subsets, recorded view and barcode density`.

### Task 4: `SequenceCanvas` draws the new layouts

**Files:**
- Modify: `ui/src/components/stream/SequenceCanvas.tsx`, test `SequenceCanvas.test.tsx`

**Interfaces:**
- Consumes: Task 3.
- Produces: new props on `SequenceCanvasProps`: `view?: SeqView` (default `'replayed'`), `density?: 'chips' | 'barcode'` (default `'chips'`), `rows?: number[]`, `highlight?: number | null` (a pattern element: chips and bars of other segments are drawn at `FADED_ALPHA`, exposed as `data-highlight`). Removed chips are drawn at `FADED_ALPHA` with a 1 px strike line through the chip's middle, in `colors.muted`. In barcode density nothing is labelled, bars are 3 px colour strips, and the hidden list's items keep full aria labels.

- [ ] **Step 1: Write the failing tests** (jsdom, canvas mocked as in the existing file):
  - `recordedViewListsRemovedEvents`: the hidden list holds an item labelled `click, step 2 of 4, entity e1, removed by the query`.
  - `rowsPropShowsOnlyThoseRows`: `rows: [1]` → the list holds only entity `e2`'s items; picking its row header calls `onSelect({ kind: 'row', row: 1 })`.
  - `barcodeDensityKeepsKeyboardNavigation`: `density: 'barcode'`, ArrowRight from the row header focuses the first bar.
  - `highlightIsExposed`: `highlight: 1` → the canvas root has `data-highlight="1"`.
- [ ] **Step 2: Run, expect FAIL.**
- [ ] **Step 3: Implement.** Pass `{ view, metrics, rows }` into `layoutSequences`. Drawing reads `layout.metrics`.
- [ ] **Step 4: Run, expect PASS** (whole file).
- [ ] **Step 5: Commit** `feat(ui): sequence canvas recorded view, barcode density, row subset and highlight`.

### Task 5: Result tabs, Replayed/Recorded toggle, Barcode tab

**Files:**
- Create: `ui/src/components/sol-editor/ResultTabs.tsx`, test `ResultTabs.test.tsx`
- Modify: `ui/src/components/sol-editor/elementMenus.ts` (+ test), `StreamEditor.tsx` (+ test)

**Interfaces:**
- Consumes: Tasks 3–4.
- Produces:
  ```ts
  export type ResultTab = 'examples' | 'sunburst' | 'barcode'
  export function ResultTabs(props: { tab: ResultTab; onTab(t: ResultTab): void; view: SeqView; onView(v: SeqView): void
    children: React.ReactNode }): JSX.Element
  // MenuAction gains: | { type: 'show-in'; tab: 'barcode' | 'sunburst'; element: number | null; row: number; segment: number }
  ```
  `ResultTabs` renders a `role="tablist"` (Examples, Sunburst, Barcode, in that order; arrow keys move between tabs; `aria-selected`) and a two-button toggle `Replayed` / `Recorded` (`aria-pressed`), then the active panel (`role="tabpanel"`). `menuItems` adds, in the view group: on a tag bar "Show in sunburst"; on a folded or unfolded gap "Show its events in Barcode" (both carry `show-in`). On a recorded chip with `index === -1`, it returns only "Open message". Otherwise a recorded chip gets the items of the reshaped chip at `index`.
  `StreamEditor` holds `tab` and `view` state, renders `SequenceCanvas` in the Examples panel (chips) and the Barcode panel (`density: 'barcode'`), and passes `view` to both. `show-in` to `barcode` switches the tab and sets `highlight` to the element (cleared by switching tabs or by a new result). `show-in` to `sunburst` is wired in Task 8 (here it only switches the tab).

- [ ] **Step 1: Write the failing tests:**
  - `ResultTabs.test.tsx`: `tabsAreArrowNavigable` (ArrowRight from Examples calls `onTab('sunburst')`); `toggleReportsView` (clicking Recorded calls `onView('recorded')`, Replayed has `aria-pressed="true"` initially).
  - `elementMenus.test.ts`: `tagBarOffersShowInSunburst`; `gapOffersShowInBarcode` (action `{ type: 'show-in', tab: 'barcode', element: 1, … }`); `removedRecordedChipOnlyOpensMessage`.
  - `StreamEditor.test.tsx`: `barcodeTabShowsTheSameExamples` (switch to Barcode → its hidden list holds the first example's entity id); `recordedToggleRedrawsRows` (with a removed event in the fixture, Recorded shows its list item); `showInBarcodeHighlightsTheGap` (pick the menu item on a gap bar → Barcode tab active, canvas `data-highlight` = the gap's element).
- [ ] **Step 2: Run, expect FAIL.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run, expect PASS:** `pnpm vitest run src/components/sol-editor src/components/stream`.
- [ ] **Step 5: Commit** `feat(ui): stream editor result tabs, recorded view toggle and barcode tab`.

### Task 6: Sunburst layout (`sunburstLayout.ts`)

**Files:**
- Create: `ui/src/components/stream/sunburstLayout.ts`, test `sunburstLayout.test.ts`

**Interfaces:**
- Consumes: Task 2's `SolSunburstNode`.
- Produces (pure, no DOM):
  ```ts
  export interface SunArc { node: SolSunburstNode; path: SolSunburstNode[] /* root excluded, ends with node */
    depth: number /* 1 = first ring */; a0: number; a1: number; r0: number; r1: number }
  export interface SunburstLayout { centre: SolSunburstNode; arcs: SunArc[]; radius: number }
  export const CENTRE_FRACTION = 0.16, MAX_RINGS = 8, MIN_ARC_RAD = 0.5 * Math.PI / 180
  export function findPath(root: SolSunburstNode, id: number): SolSunburstNode[] | null   // root excluded; [] for the root
  export function layoutSunburst(root: SolSunburstNode, focusId: number, radius: number): SunburstLayout
  export function hitArc(layout: SunburstLayout, x: number, y: number): SunArc | 'centre' | null  // x, y from the centre
  export type SunColourMode = 'tag' | 'event' | 'reach'
  export function arcFill(arc: SunArc, mode: SunColourMode, tagColors: Record<string, SolTagColor>,
    palette: string[], target: string | null): string
  export function moveArc(layout: SunburstLayout, currentId: number,
    key: 'ArrowLeft' | 'ArrowRight' | 'ArrowUp' | 'ArrowDown' | 'Home' | 'End'): number
  export function nodeLabel(node: SolSunburstNode, total: number): string  // "home_page · 45 sequences · 28%", "b · 1 sequence · 25%"
  ```
  Angles start at 12 o'clock and go clockwise. The focus node spans 2π. A child's span = parent span × child.count / parent.count; the rest of the parent's span (sequences that end there) stays empty. Ring width = (radius − CENTRE_FRACTION × radius) / min(MAX_RINGS, the focus subtree's depth). Arcs deeper than `MAX_RINGS` below the focus, or narrower than `MIN_ARC_RAD`, are left out of `arcs`, along with their descendants. `arcs` are in depth-first order.

  Colours:
  - `tag` mode: tag nodes use `tagColors[name].strong` (else `SOL_NEUTRAL.strong`), gap nodes `SOL_NEUTRAL.wash`, event nodes `SOL_NEUTRAL.strong`.
  - `event` mode: `palette[colourIndex(name, palette.length)]`.
  - `reach` mode: `interpolateRgb(SOL_NEUTRAL.wash, tagColors[target].strong)(reaches[target] / count)`; with no target, it falls back to `tag` mode.

  `moveArc`:
  - Right → first child shown;
  - Left → parent (the focus's own children go to the centre: return `layout.centre.id`);
  - Up / Down → previous / next sibling shown;
  - Home → first arc;
  - End → last arc.

- [ ] **Step 1: Write the failing tests:**
  - `childSpansFollowCounts`: root 4 → a(3), b(1) → a spans 3π/2 from 0, b from 3π/2 to 2π.
  - `endedSequencesLeaveEmptyAngle`: a(4) with child c(2) → c spans half of a.
  - `focusRerootsAtTheNode`: focus = a → a's children fill 2π; `layout.centre === a`.
  - `tinyArcsAreDropped`: a child of count 1 under a root of 10000 → not in `arcs`, and neither are its children.
  - `hitArcFindsByAngleAndRadius`: a point at angle π/4 inside ring 1 → arc a; inside the centre circle → `'centre'`; beyond the radius → null.
  - `fillModes`: tag/gap/event fills in `tag` mode; `event` mode uses `palette[colourIndex(...)]`; `reach` with share 1 returns the target colour as `rgb(...)`.
  - `keyboardMoves`: Right from a → its first child; Left from a child → a; Down from a → b; Left from a (depth 1) → the centre id.
  - `emptyTree`: root count 0, no children → `arcs` empty, no throw.
- [ ] **Step 2: Run, expect FAIL.**
- [ ] **Step 3: Implement** with `d3-hierarchy`'s `hierarchy` + `partition` or by hand (either is fine; the tests pin the geometry).
- [ ] **Step 4: Run, expect PASS.**
- [ ] **Step 5: Commit** `feat(ui): sunburst layout, hit-testing and colour modes`.

### Task 7: `SunburstCanvas`

**Files:**
- Create: `ui/src/components/stream/SunburstCanvas.tsx`, test `SunburstCanvas.test.tsx`
- Modify: `ui/src/components/stream/stream.css` (breadcrumb, legend)

**Interfaces:**
- Consumes: Task 6.
- Produces:
  ```ts
  export interface SunburstCanvasProps {
    root: SolSunburstNode; tagColors: Record<string, SolTagColor>; dimmed: boolean
    selected: number | null; onSelect(id: number | null): void
    focus: number; onFocus(id: number): void           // zoom: the node drawn at the centre
    onMenu(nodeId: number, anchor: DOMRect): void
    emptyText: string; handleRef?: Ref<{ focusNode(id: number | null): void }>
  }
  export function SunburstCanvas(props: SunburstCanvasProps): JSX.Element
  ```
  It draws a square canvas, diameter = min(container width, height, 640). Toolbar:
  - "Colour by" select: Tag / Event / Chance of reaching…; the third reveals a select of the tag names in `tagColors`.

  Pointer:
  - hover highlights the hovered arc's path (other arcs at `FADED_ALPHA`) and shows the breadcrumb;
  - click selects;
  - double-click zooms (`onFocus`);
  - a click on the centre zooms out to the parent of the focus;
  - right-click opens the menu (`preventDefault`).

  Breadcrumb (above the canvas, `aria-live="polite"`): the hovered or selected path as chips, then `<count> sequences · <share>% of <root count>`, then `recorded <compactDuration(originalMsSum/count)> → replayed <compactDuration(replayedMsSum/count)>` (the replayed part only when non-null).

  Hidden list (`role="tree"`):
  - one `treeitem` per laid arc, with `aria-level` = depth and an `aria-label` from `nodeLabel`;
  - arrow keys follow `moveArc`;
  - Enter, Shift+F10 or the ContextMenu key opens the menu at the arc's centroid;
  - `+` zooms in, `-` zooms out.

  Legend: tag names with their colours; in reach mode, a neutral→target ramp.

  Ids that no longer exist in a new `root` are dropped: if `selected` is gone it becomes `null`, and if `focus` is gone it becomes `0`.
- [ ] **Step 1: Write the failing tests:**
  - `listMirrorsArcs`: a tree root → a(3), b(1) → two tree items labelled `a · 3 sequences · 75%` and `b · 1 sequence · 25%`.
  - `enterOpensMenuAtTheArc`: focus item a, press Enter → `onMenu(aId, rect)`.
  - `doubleClickZooms`: dispatch dblclick at a's centroid (canvas `getBoundingClientRect` mocked) → `onFocus(aId)`.
  - `breadcrumbShowsTimes`: select a with `originalMsSum` 6000, `replayedMsSum` 3000, count 3 → text contains `recorded 2s → replayed 1s`.
  - `emptyTreeShowsEmptyText`.
  - `vanishedSelectionIsDropped`: rerender with a root lacking the selected id → `onSelect(null)`.
- [ ] **Step 2: Run, expect FAIL.**
- [ ] **Step 3: Implement.** Reuse `SequenceCanvas`'s resize/DPR effect and `readStreamColors`. Add the licence header.
- [ ] **Step 4: Run, expect PASS.**
- [ ] **Step 5: Commit** `feat(ui): sunburst canvas with breadcrumb, zoom and an accessible tree`.

### Task 8: Sunburst tab, menus and "Keep only this path"

**Files:**
- Modify: `ui/src/components/sol-editor/solEdits.ts` (+ test): `keepOnlyPath`
- Create: `ui/src/components/sol-editor/sunburstMenus.ts`, test `sunburstMenus.test.ts`
- Modify: `StreamEditor.tsx` (+ test), `elementMenus.ts` (`nodeForSegment`)

**Interfaces:**
- Consumes: Tasks 2, 5, 6, 7; `elementRefFor`, `isStale`, `STALE_REASON`, `previewOf` from `elementMenus.ts`.
- Produces:
  ```ts
  // solEdits.ts
  export interface PathStep { name: string; kind: 'event' | 'tag' | 'gap'; element: number | null }
  export function keepOnlyPath(query: string, path: PathStep[], pattern: { firstStart: number; lastEnd: number;
    elements: number[] /* pattern element numbers in order, anchors excluded */ }): SolEdit | Refusal
  // sunburstMenus.ts
  export type SunMenuAction = MenuAction | { type: 'zoom'; id: number } | { type: 'filter-examples'; id: number }
  export interface SunMenuItem extends Omit<MenuItem, 'action'> { action: SunMenuAction }
  export function sunburstMenuItems(nodeId: number, ctx: MenuContext, view: SeqView, focus: number): SunMenuItem[]
  // elementMenus.ts
  export function nodeForSegment(example: SolSequenceExample, segment: number, view: SeqView): number | null
  ```
  `keepOnlyPath` follows the scope decision. Refusals, verbatim:
  - `"Only for queries with one match"`;
  - `"This path's order differs from the pattern"`;
  - `` `"${name}" can't be written as a pattern event` ``.

  If the text right before `firstStart` already ends with `start >>` (whitespace-insensitive), no second `start` is written.

  `sunburstMenuItems`, in order:
  - "Timing for `<name>`…": tag/gap nodes via `elementRefFor`; event nodes in the replayed tree get `PREFIX` when no element node precedes them on the path, else `SUFFIX`; no item for recorded-tree event nodes;
  - "Show these `<k>` in Examples", where `k` = examples whose path holds the node; disabled with "None of the shown examples pass through here" when `k` is 0;
  - "Keep only this path" (SOL, range-based; in the recorded view disabled with "Switch to Replayed to keep a path");
  - "Zoom in", or "Zoom out" when the node is the focus.

  `nodeForSegment` = the path id at position (prefix events count + element segments before `segment`) for element segments, the id of the segment's first event for prefix/suffix, `null` past the path or when the path is empty.

  `StreamEditor`:
  - renders the Sunburst panel with the tree for `view`, and holds `sunSelected` and `sunFocus` (reset to null / 0 when a new result lacks them);
  - `show-in` to sunburst switches the tab and selects `nodeForSegment(...)`;
  - `filter-examples` sets `pathFilter` and switches to Examples, which passes `rows` = the example indices whose (view's) path contains the node and shows the banner from the scope decision with a "Show all" button that clears the filter;
  - the filter is cleared by a new result or a view switch.
- [ ] **Step 1: Write the failing tests:**
  - `solEdits.test.ts` (`keepOnlyPath`, parameterised with `it.each`), query `match search_page >> Wander()* >> checkout`. In each case, `first` is the position of `search_page` and `last` is the end of `checkout`:
    - path `[home, product_view, search_page(tag 0), ⋯ Wander(tag 1)]` → `match start >> home >> product_view >> search_page >> Wander()* >> checkout`;
    - path `[home]` → `match start >> home >> * >> search_page >> Wander()* >> checkout`;
    - path `[search_page, Wander, checkout, payment]` → `match start >> search_page >> Wander()* >> checkout >> payment`;
    - path with elements `[1, 0]` → refusal "This path's order differs from the pattern";
    - query with two `match` lines → refusal "Only for queries with one match";
    - an event named `urn:order` → refusal `"urn:order" can't be written as a pattern event`;
    - query `match start >> search_page >> checkout` with path `[search_page]` → no change written twice (`start` appears once).
  - `sunburstMenus.test.ts`: `elementNodeOffersTiming`; `prefixEventNodeTimesThePrefix`; `staleDisablesKeepOnlyPath` (resultQuery ≠ query → `disabledReason === STALE_REASON`); `recordedViewDisablesKeepOnlyPath`; `showInExamplesCountsShownExamples` (2 of 3 examples' `pathNodes` contain the id → label `Show these 2 in Examples`); `focusNodeOffersZoomOut`.
  - `elementMenus.test.ts`: `nodeForSegmentSkipsPrefixEvents` (prefix of 2 events, then tag segment → `pathNodes[2]`).
  - `StreamEditor.test.tsx`: `keepOnlyPathWritesTheMatch` (open the sunburst, open the menu on a node through the tree item with Enter, pick "Keep only this path" → the editor text equals the expected line); `showInExamplesFiltersRowsWithBanner` (banner `1 of 2 examples pass through home · Show all`; clicking "Show all" restores both rows); `showInSunburstSelectsTheNode` (pick it on a tag bar → Sunburst tab, the node's tree item is `aria-selected`).
- [ ] **Step 2: Run, expect FAIL.**
- [ ] **Step 3: Implement.** Model rows give `firstStart`/`lastEnd`/`elements`: rows with non-null `sourceStart`, in model order. Reuse `ElementMenu` for the sunburst menu (it takes `MenuItem`s; widen its prop type to `SunMenuItem`).
- [ ] **Step 4: Run, expect PASS:** `pnpm vitest run src/components/sol-editor src/components/stream`.
- [ ] **Step 5: Commit** `feat(ui): sunburst tab with path menus, keep-only-this-path and example filter`.

### Task 9: Scrubber model (`scrubber.ts`)

**Files:**
- Create: `ui/src/components/sol-editor/scrubber.ts`, test `scrubber.test.ts`

**Interfaces:**
- Consumes: Task 1's example fields.
- Produces (pure):
  ```ts
  export interface WarpBand { segment: number | null; label: string; colour: SolTagColor
    rec0: number; rec1: number; rep0: number; rep1: number }          // ms from the session's start, per track
  export function warpBands(ex: SolSequenceExample, tagColors: Record<string, SolTagColor>): WarpBand[]
  export function recordedAt(bands: WarpBand[], replayedMs: number): number
  export interface ScheduledEvent { entityId: string; index: number; atMs: number; event: string
    source: SolRecordedEvent | null }
  export function sessionSchedule(ex: SolSequenceExample): ScheduledEvent[]          // all events, synthetic included
  export function mergedSchedule(examples: SolSequenceExample[], speed: number): ScheduledEvent[]
  export interface LogRow { atMs: number; event: string; where: string; status: 'sent' | 'next' | 'not-sent'; note: string }
  export function dryRunLog(schedule: ScheduledEvent[], playheadMs: number, before = 3): LogRow[]
  export const NOTHING_TO_PLAY = 'Nothing to play: the replay takes 0s'
  ```
  `warpBands`: one band per segment, in order (label = segment label, or `Prefix`/`Suffix`/`⋯`). Bands are laid end to end: `rec1 − rec0 = originalMs` and `rep1 − rep0 = replayedMs`. An example without segments gets one band labelled `Session` (`rec1 = originalTotalMs`, `rep1 = replayedTotalMs`, neutral colour).

  `recordedAt`: linear inside a band; a zero-width replayed band maps to its `rec1`; clamped to the ends.

  `sessionSchedule`: `atMs = offsetsMs[i]`, `source = recorded[sources[i]] ?? null` (`null` also when the source is past the capped `recorded`).

  `mergedSchedule`:
  - only examples with at least one non-null `sources` entry;
  - each session is shifted by `(Date.parse(recorded[0].ts) − earliest such first ts) / speed`;
  - only events with a non-null `sources` entry are kept;
  - sorted by `(atMs, entityId, index)`.

  `dryRunLog` returns, in time order:
  - the last `before` events with `atMs ≤ playheadMs`: status `sent` (`not-sent` when `source` is null, note "synthetic — not sent"), `where` = `` `${topic} p${partition} #${offset} → ${topic}` `` (`''` without a source);
  - then the first event after the playhead: status `next`, note `` `in ${compactDuration(atMs − playheadMs)}` ``.

- [ ] **Step 1: Write the failing tests:**
  - `bandsLayEndToEnd`: segments prefix (orig 2000, rep 2000), gap (orig 60000, rep 0), tag (orig 1000, rep 1000) → `rec` edges `[0, 2000, 62000, 63000]` and `rep` edges `[0, 2000, 2000, 3000]`.
  - `cutBandMapsToItsEnd`: `recordedAt(bands, 2000) === 62000`.
  - `unmatchedExampleIsOneBand`.
  - `mergedShiftsByFirstRecordedTsOverSpeed`: e1 starts at T, e2 at T+10 s, speed 2 → e2's first `atMs = 5000 + offsetsMs[0]`.
  - `mergedDropsSyntheticAndSourcelessExamples`: an example whose sources are all null contributes nothing.
  - `mergedTiesBreakByEntityThenIndex`.
  - `logMarksSentNextAndSynthetic`: schedule at 0, 1000 (synthetic), 2000; playhead 1500 → rows `[0 sent, 1000 not-sent, 2000 next "in 0.5s"]`.
  - `logSkipsSourcesPastTheCap` (`where === ''`, status `not-sent`).
  - `allCutGivesZeroLengthReplay`: every `replayedMs` 0 → last band `rep1 === 0` and `recordedAt(bands, 0)` is finite.
- [ ] **Step 2: Run, expect FAIL.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run, expect PASS.**
- [ ] **Step 5: Commit** `feat(ui): scrubber model — warp bands, merged schedule and dry-run log`.

### Task 10: Session panel (scrubber + segment table)

**Files:**
- Create: `ui/src/components/sol-editor/SessionPanel.tsx`, test `SessionPanel.test.tsx`
- Modify: `StreamEditor.tsx` (+ test), `ui/src/components/stream/stream.css`

**Interfaces:**
- Consumes: Task 9; `SeqElement` selection from `SequenceCanvas`.
- Produces:
  ```ts
  export function SessionPanel(props: { examples: SolSequenceExample[]; row: number | 'merged'; onRow(r: number | 'merged'): void
    tagColors: Record<string, SolTagColor>; speed: number; dimmed: boolean }): JSX.Element
  ```
  Title: `` `${entityId} · how it replays` `` (merged: `All <n>, merged`).

  Controls:
  - a session select (example entity ids, then `All <n>, merged`);
  - Play/Pause (`aria-label` "Play preview" / "Pause preview"; disabled with `NOTHING_TO_PLAY` as its title when the replayed total is 0);
  - the time `mm:ss / mm:ss` (`font-variant-numeric: tabular-nums`).

  SVG, full width:
  - the recorded track (label `Recorded · <compactDuration(total)>`), bands coloured `colour.strong`;
  - joining polygons at 0.18 opacity;
  - the replayed track; the dashed recorded-time line at `recordedAt(playhead)`;
  - an `<input type="range" aria-label="Playhead" min=0 max=<replayed total> step=100>` over the replayed track.

  Merged mode draws only the replayed track over the merged schedule (ticks per event) and the log.

  Playback:
  - `requestAnimationFrame` advances the playhead by elapsed wall ms and stops at the end;
  - Pause keeps the position;
  - changing the session resets to 0.

  Below: the dry-run log (`role="log"`, title `At the playhead (dry run, nothing reaches Kafka)`). For a single session, a table with columns Segment, Events, Recorded, Replayed and a Total row (`compactDuration`).

  `StreamEditor` renders it under the tabs. `row` follows the selection: any selected element sets its row. The default is the first example with a non-null source.
- [ ] **Step 1: Write the failing tests:**
  - `segmentTableShowsTotals`: an example with the three bands of Task 9 → rows `Prefix 2s 2s`, `⋯ 1m 0s`, a tag row, `Total … 1m03s 3s`.
  - `rangeSeeksAndMovesTheRecordedLine`: change the range to 2000 → the dashed line's `x1` corresponds to 62000 of 63000 recorded ms (assert the attribute ratio within 0.5 %).
  - `playAdvancesWithFakeTimers`: mock `requestAnimationFrame` and `performance.now`; Play, advance 1000 ms → the range value is 1000; the log shows the event at 0 as sent.
  - `zeroLengthDisablesPlay`: all `replayedMs` 0 → Play disabled, title `NOTHING_TO_PLAY`.
  - `mergedModeListsEveryEntity`: `row: 'merged'` → the log rows name events from two entities in time order.
  - `StreamEditor.test.tsx`: `selectingARowShowsItsSession` (pick row 2's header → panel title `e2 · how it replays`).
- [ ] **Step 2: Run, expect FAIL.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run, expect PASS:** `pnpm vitest run src/components/sol-editor`.
- [ ] **Step 5: Commit** `feat(ui): session panel with recorded/replayed scrubber and segment table`.

### Task 11: End-to-end and docs

**Files:**
- Modify: `ui/e2e/sol-stream-editor.e2e.ts`, `docs/stream-timeline.md` (editor section)

- [ ] **Step 1: Extend the e2e mock** so the `sol-examples` response carries two examples (one with a removed event), a `sunburst.replayed` tree `home → ⋯ → search` and matching `pathNodes`.
- [ ] **Step 2: Write the tests:**
  - `sunburstKeepOnlyPathWritesSol`: open Sunburst, focus the `home` tree item, Enter, pick "Keep only this path" → the editor contains `match start >> home`; the next `sol-examples` request body's `query` contains it.
  - `recordedToggleAndBarcode`: Recorded shows the removed event's list item; Barcode lists both entities.
  - `scrubberSeeks`: select row 1's header, set the Playhead range to the end → the log's last row is `sent`.
- [ ] **Step 3: Run:** `cd ui && pnpm exec playwright test e2e/sol-stream-editor.e2e.ts`. Expected: PASS (all tests in the file).
- [ ] **Step 4: Docs.** In `docs/stream-timeline.md`'s stream editor section, add short paragraphs on:
  - the tabs and the Replayed/Recorded toggle;
  - the sunburst (node rules, colour modes, menu items, "Keep only this path" and its refusals);
  - the Barcode density;
  - the session panel (bands, playhead mapping, dry-run log and its identity-routing limit).

  State the deferred "Drop this path".
- [ ] **Step 5: Full checks:** `pnpm tsc --noEmit`, `pnpm vitest run`, the e2e file; `mvn -q -pl joxette-service test -Dtest=SolMatchServiceBatchTest`, then `-Dtest=SolSunburstTest`. All pass.
- [ ] **Step 6: Commit** `test(ui): stream editor visual tabs end to end; docs`.
