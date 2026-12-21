# SOL replay-stream editor — phase 3 (editor core) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** An Autoquery-style stream editor in the UI: live SOL preview while typing, ordinal canvas rows with hit-testing and an accessible mirror, a sequence model panel and static element menus that write SOL, a Timing panel, a footer with replay totals, save, and replay to Kafka through the phase 2 endpoints. It replaces the entity-type SOL explorer.

**Architecture:** Pure modules carry the logic: `solEdits.ts` (text edits for SOL), `sequenceLayout.ts` (geometry, folding, hit-testing), `elementMenus.ts` (menu items per element). Thin React components draw them: `SequenceCanvas` (a sibling of `StreamCanvas`, reusing `streamDraw` helpers), `SequenceModelPanel`, `ElementMenu`, `TimingPanel`, `StreamReplayDialog`. The route `streams/new` / `streams/$streamId_.edit` composes them around `useAutoquery`. Every editor action becomes one CodeMirror transaction on the SOL text, so undo/redo is the editor history.

**Tech Stack:** React 19, TanStack Router/Query, CodeMirror 6, Canvas 2D, `radix-ui`, Vitest + Testing Library (jsdom), Playwright (mocked API). JUnit 5 in `joxette-sol` for the SOL templates.

**Spec:** `docs/superpowers/specs/2026-12-21-sol-replay-stream-editor-design.md` (§4 Editor, §5.4 recipes table already served; phase 3 in "Phases"). Server shapes: CLAUDE.md "SOL & Sequence Matching", "Replay to Kafka" (named stream replay), "SOL recipes".

## Global Constraints

- UI: pnpm only (never npm); design-system tokens (`var(--ink-*)`, `var(--rule)`, `var(--surface-*)`, `var(--signal-*)`, `var(--font-mono)`) — no new hard-coded hex colours outside `sol-colors.ts`.
- Files adapted from the stream renderer keep the streamview licence header: `// Adapted from event-catalog/streamview (server/ui/index.html at 959269664357cc957e9755136abe45b34ce01737),` / `// Copyright 2026 EventCatalog Ltd, Apache License 2.0 — see ./LICENSE and ./NOTICE.` plus a `// Modified for Joxette: …` line.
- Order matters, proportions do not: x = event index × chip width, never `xAt(time)`.
- Every action that changes behaviour edits the SOL text the user sees; View items change only the view.
- Autoquery: debounce **300 ms**, abort the in-flight request with `AbortSignal`, dim results while pending, a parse error keeps the last good result dimmed plus the error.
- Defaults: **500** sequences scanned, **25** example rows (server caps 5000 / 200); speed choices `0.5, 1, 2, 5, 10` (default 1).
- A new stream's SOL contains `filter MATCHED` (visible, removable).
- SOL duration literals: `d`, `h`, `min`, `s` (decimals allowed, e.g. `0.5s`); the editor writes the largest exact unit: 86400000 → `1d`, 7200000 → `2h`, 120000 → `2min`, 2000 → `2s`, 1500 → `1.5s`, 0 → `0s`.
- Tests: Vitest files `*.test.ts(x)` (jsdom via `// @vitest-environment jsdom`), Playwright `*.e2e.ts` with `page.route` mocks; Java `@ParameterizedTest` for the template table; Awaitility, never `Thread.sleep`.
- Java: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal`, `unset JDK_JAVA_OPTIONS`, `mvn` (no mvnw).
- Commit trailers on every commit:
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`
  `Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4`
- Never stage `ui/tsconfig.tsbuildinfo`, `package-lock.json`, `test-results`, `playwright-report`, `claude-session.txt`, `claude_session.txt`; stage files by name.

## Scope decisions (rulings made while planning)

- **Deferred to phase 4:** the original-vs-reshaped toggle (the preview returns only post-pipeline events; the recorded sequence per example needs a server addition), the Barcode and Sunburst tabs and every "Show in Barcode/Sunburst" item.
- **Deferred to phase 5:** the shift-click run menu, "Pin as example", parameters in the replay dialog (a stream with `param` lines replays with its defaults), recipes in menus.
- **Naming before timing:** the engine only tags named elements (`SolParser`: a bare `search_page` has `tagName == null`), so an action that targets an unnamed element first names it (`*` → `Gap1()*`, `search_page` → `Search_page(search_page)`) in the same transaction.
- **"Remove `<event>` events"** is offered only on a chip whose segment is a single-event pattern element (writes `replace <Tag> with null`); elsewhere it is disabled ("SOL removes pattern elements, not single events").
- The existing "+ New Stream" modal stays (pull/state streams); a "New replay stream" button opens the editor.

## Review Focus

1. **Stale positions:** the query changes while a preview is in flight, or the shown result came from an older query text. Every element action that rewrites at a `sourceStart/sourceEnd` must be disabled ("Preview is for an earlier query — wait for it to refresh"), never written at a shifted offset. Pinned in Task 6 (`menuItems` stale case) and Task 7 (model panel disabled).
2. **Values SOL cannot quote:** an event name or entity id with `'`, `\`, or a `:` (phase 2 left `:` as its own SOL token). The item that would write it is disabled with a reason, not written. Pinned in Task 1.
3. **Empty and error states:** zero sequences scanned, zero matched (empty `model`), a parse error before any good result, a `400 ERR_SOL_PARAM`. The editor shows a message, the canvas shows its empty text, nothing throws. Pinned in Task 4 (Autoquery), Task 5 (empty canvas) and Task 8 (route).
4. **Large previews:** 200 rows × 80 chips. The canvas draws only the viewport. Keyboard focus moving to an element off-screen scrolls it into view. Pinned in Task 5.
5. **Replaying what isn't saved:** the dialog runs the *saved* stream. When the editor text differs from the saved SOL (or the stream is new), Replay is disabled: "Save the stream to replay it". A mid-stream `event: error` ends the dialog as failed with the problem's detail. Pinned in Tasks 2 and 8.

---

### Task 1: SOL text edits (`solEdits.ts`) and engine-verified templates

**Files:**
- Create: `ui/src/components/sol-editor/solEdits.ts`, `ui/src/components/sol-editor/solEdits.test.ts`
- Create: `joxette-sol/src/test/java/com/joxette/sol/EditorTemplatesTest.java`

**Interfaces:**
- Produces (TS, all pure):
  ```ts
  export interface TextChange { from: number; to: number; insert: string }
  export interface SolEdit { changes: TextChange[]; tag?: string }          // tag = the name the target now has
  export type Refusal = { refused: string }                                  // human-readable reason
  export interface ElementRef { kind: 'tag' | 'gap'; label: string | null; sourceStart: number; sourceEnd: number }
  export type TimingRule = { kind: 'cut' } | { kind: 'cap'; ms: number } | { kind: 'fixed'; ms: number } | { kind: 'scale'; factor: number }
  export type TimingScope = 'this' | 'from-here'
  export function formatSolDuration(ms: number): string
  export function solString(value: string): string | Refusal                 // 'value' or refusal for ' \ :
  export function patternTags(query: string): string[]                        // explicit Name(…) tags in the text
  export function nameElement(query: string, el: ElementRef): SolEdit | Refusal
  export function timingEdit(query: string, target: ElementRef | 'PREFIX' | 'SUFFIX', scope: TimingScope, rule: TimingRule): SolEdit | Refusal
  export function timingLine(target: string, rule: TimingRule): string        // target = Tag | after(Tag) | PREFIX | SUFFIX
  export function appendLine(query: string, line: string): TextChange
  export function renameTag(query: string, from: string, to: string): SolEdit | Refusal
  export function removeFromPattern(query: string, el: ElementRef): SolEdit | Refusal
  export function addToPattern(query: string, where: { kind: 'prefix' | 'suffix' | 'gap'; el?: ElementRef; firstStart?: number; lastEnd?: number }, event: string): SolEdit | Refusal
  export function onlySessionsWith(query: string, event: string): SolEdit | Refusal   // appends filter any(SEQ.name == 'e')
  export function excludeEntity(query: string, entityId: string): SolEdit | Refusal  // appends filter SEQ.entity_id != 'id'
  export function dropPrefix(query: string): SolEdit                                   // appends replace PREFIX with null
  export function removeElementEvents(query: string, el: ElementRef): SolEdit | Refusal // names if needed, appends replace <Tag> with null
  export const isRefusal: (x: unknown) => x is Refusal
  ```
  `changes` are offsets into the *original* `query`, non-overlapping, sorted ascending (CodeMirror applies them as one transaction).

- [ ] **Step 1: Write the Java template test first** (`EditorTemplatesTest`, `@ParameterizedTest @MethodSource`). It pins the exact SOL lines the UI writes, run through `SolParser.parseProgram(...).bind(Map.of())` and the engine over the sequence `home, click, search_page, idle, idle, checkout` with 1 s between events (build records the way `SolResultMapperTest` / `EntityRecordAdapterTest` do; entity id `e1`). Cases and assertions:
  - `match home >> Gap1()* >> checkout\nset Gap1.pace = 0s` → every event of `Gap1` has `pace` 0 ms.
  - `match home >> Gap1()* >> checkout\nset Gap1.pace = least(Gap1.dt, 0.5s)` → `Gap1` paces are 500 ms.
  - `match home >> Gap1()* >> checkout\nset Gap1.pace = Gap1.dt / 4` → 250 ms.
  - `match home >> Gap1()* >> checkout\nset after(Gap1).pace = 2s` → `checkout` pace 2000 ms.
  - `match Search_page(search_page) >> *\nreplace Search_page with null` → no `search_page` event remains.
  - `match home >> *\nreplace PREFIX with null` → sequence unchanged length (empty prefix) and parses.
  - `match * \nfilter any(SEQ.name == 'checkout')` → matched; same with `'nope'` → sequence filtered out.
  - `match *\nfilter SEQ.entity_id != 'e1'` → filtered out; `!= 'e2'` → kept.
  - `match home >> *\nfilter MATCHED` → kept.
- [ ] **Step 2: Run it.** `cd joxette-sol && JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q test -Dtest=EditorTemplatesTest` (unset `JDK_JAVA_OPTIONS`). Expected: PASS. A case that fails here is a template defect, not an engine task: change the template to a form the engine accepts with the same meaning, ledger `Ruling: template <old> → <new>`, and use the new form in Step 3's table. (This step verifies existing engine behaviour, so it may pass first time; that is expected.)
- [ ] **Step 3: Write the failing TS tests** (`solEdits.test.ts`), using `it.each` tables. Apply changes with a helper `apply(query, edit)` (applies `changes` back to front).
  - `formatSolDuration`: `0→'0s'`, `1500→'1.5s'`, `2000→'2s'`, `120000→'2min'`, `7200000→'2h'`, `86400000→'1d'`, `90000→'90s'`.
  - `solString`: `checkout→"'checkout'"`; `o'neil`, `a\\b`, `urn:order` → refusal.
  - `nameElement`: on `match home >> * >> checkout` with the `*` ref (start 14, end 15) → `match home >> Gap1()* >> checkout`, `tag: 'Gap1'`; second gap when `Gap1` exists → `Gap2`; on bare `search_page` → `Search_page(search_page)`; on `search_page+` → `Search_page(search_page)+`; on `Wander()*` → no changes, `tag: 'Wander'`; on `Browse(home|click)` → `tag: 'Browse'`. The generated name never equals a keyword, `PREFIX`/`SUFFIX`/`MATCHED`/`SEQ`, or an existing tag.
  - `timingEdit` on the gap, scope `this`, `{kind:'cut'}` → `match home >> Gap1()* >> checkout\nset Gap1.pace = 0s`; `cap 2000` → `…set Gap1.pace = least(Gap1.dt, 2s)`; `fixed 500` → `set Gap1.pace = 0.5s`; `scale 10` → `set Gap1.pace = Gap1.dt / 10`; scope `from-here` → `set after(Gap1).pace = …` with `after(Gap1).dt` inside `least`; target `'SUFFIX'` cap → `set SUFFIX.pace = least(SUFFIX.dt, 2s)`; `scale` with factor ≤ 0 → refusal; a ref whose `query.slice(sourceStart, sourceEnd)` is not an element → refusal `"The query changed — run the preview again"`.
  - `appendLine` adds `\n` + line after the text with trailing whitespace trimmed (one change at `query.trimEnd().length`).
  - `renameTag('match A(x) >> *\nset A.pace = 0s\nset after(A).pace = 1s', 'A', 'Step')` renames all three; a string literal `'A'` is untouched; renaming to an existing tag or a name that equals an event in the pattern → refusal.
  - `removeFromPattern` replaces the element text with `*`; refused when other lines reference the tag (`"Remove the lines using A first"`); `home >> A(x) >> *` collapses to `home >> *` (no `* >> *`).
  - `addToPattern`: gap `*` → `* >> pay >> *`; prefix inserts `pay >> * >> ` at `firstStart`; suffix inserts ` >> * >> pay` at `lastEnd`; refused for a named gap.
  - `onlySessionsWith(q, 'checkout')` appends `filter any(SEQ.name == 'checkout')`; `excludeEntity(q, "o'1")` → refusal.
- [ ] **Step 4: Run** `cd ui && pnpm vitest run src/components/sol-editor/solEdits.test.ts`. Expected: FAIL (module missing).
- [ ] **Step 5: Implement `solEdits.ts`.** Identify tokens with a small scanner that skips string literals (`'…'`) and comments (`//…` to end of line) — never regex over raw text for renames. A name candidate from an event is its first letter upper-cased (`search_page` → `Search_page`); a collision appends 2, 3, …; gaps use `Gap1`, `Gap2`, ….
- [ ] **Step 6: Run** the Vitest file. Expected: PASS.
- [ ] **Step 7: Commit** `feat(ui): SOL text edits for the stream editor` (stage the three files by name).

---

### Task 2: API client for the editor (preview, estimate, stream replay)

**Files:**
- Modify: `ui/src/api/client.ts` (types near `SolModelRow`; `cassettesApi.solExamples`; `streamsApi`; a new `streamStreamReplay` beside `streamEntityReplay`)
- Modify: `ui/src/api/problem.ts` (`ProblemBody` gains `position?: number`, `param?: string`; `ApiProblem` gains `get position(): number | null`)
- Test: `ui/src/api/solEditorApi.test.ts`

**Interfaces:**
- Produces:
  ```ts
  export interface SolSegment { kind: 'prefix' | 'tag' | 'gap' | 'suffix'; label: string | null; element: number | null; from: number; to: number; count: number; firstTs: string | null; lastTs: string | null; originalMs: number; replayedMs: number }
  export interface SolModelRow { label: string | null; gap: boolean; count: number; kind: 'prefix' | 'tag' | 'gap' | 'suffix'; element: number | null; sourceStart: number | null; sourceEnd: number | null; medianOriginalMs: number | null; p90OriginalMs: number | null }
  export interface SolShare { event: string; count: number; share: number }
  export interface SolNextEvents { element: number; event: string; next: SolShare[] }
  // SolSequenceExample gains: segments: SolSegment[]; timestamps: string[]; originalTotalMs: number; replayedTotalMs: number
  // SolBatchResult gains: originalTotalMs: number; replayedTotalMs: number; matchOperation: number; next: SolNextEvents[]
  export interface SolExamplesOptions { from?: string; to?: string; maxSequences?: number; exampleLimit?: number; params?: Record<string, unknown>; speed?: number; messageTypes?: string[]; signal?: AbortSignal }
  cassettesApi.solExamples(entityType: string, query: string, opts?: SolExamplesOptions): Promise<SolBatchResult>   // non-2xx → throws ApiProblem (problemFrom)
  export interface StreamReplayRequest { targetTopic?: string; topicMappings?: Record<string, string>; partitionStrategy?: PartitionStrategy; transforms?: ReplayTransformConfig; from?: string; to?: string; entityId?: string; params?: Record<string, unknown> }
  export interface ReplayEstimate { entities: number; messages: number; sampledEntities: number; sampledMatched: number; replayedMs: number; sampled: boolean }
  streamsApi.estimate(id: string, body: StreamReplayRequest, speed: number, signal?: AbortSignal): Promise<ReplayEstimate>  // POST /streams/{id}/replay-estimate?speed=; non-2xx → ApiProblem
  export function streamStreamReplay(id: string, speed: number, body: StreamReplayRequest, cb: { onProgress: (p: ReplayProgress) => void; onDone: () => void; onError: (e: Error) => void }): AbortController
  ```
  Use the existing `ReplayTransformConfig` / `PartitionStrategy` / `ReplayProgress` types if `client.ts` already declares them (search first); otherwise declare them beside `StreamReplayRequest`.

- [ ] **Step 1: Write failing tests** (`vi.stubGlobal('fetch', …)`):
  - `solExamples` posts `{query, maxSequences: 500, speed: 2, messageTypes: ['a'], params: {cap: '2s'}}` to `/cassettes/entities/order/sol-examples` and passes `signal` through to `fetch`.
  - A `400` body `{"errorCode":"ERR_SOL_PARSE","detail":"Expected '>>'","position":12}` rejects with an `ApiProblem` whose `position === 12` and `errorCode === 'ERR_SOL_PARSE'`; `ERR_SOL_PARAM` with `param: 'cap'` keeps `body.param`.
  - `streamsApi.estimate('s1', {from, to}, 2)` posts to `/streams/s1/replay-estimate?speed=2`.
  - `streamStreamReplay`: an SSE body of two `data:` progress frames then end → two `onProgress` calls, then `onDone`. A body with `event: error\ndata: {"detail":"boom","errorCode":"ERR_X"}\n\n` → `onError` with message `boom`, and the frame is **not** passed to `onProgress`. `:heartbeat` comment lines are ignored.
- [ ] **Step 2: Run** `cd ui && pnpm vitest run src/api/solEditorApi.test.ts`. Expected: FAIL.
- [ ] **Step 3: Implement.** `solExamples` and `estimate` use a local `fetch` + `throw await problemFrom(res)` (as `client.ts:559` does); `request()` stays unchanged for other callers. `streamStreamReplay` uses `streamLines` with the SSE accept header and tracks the current frame's `event:` line (reset on a blank line).
- [ ] **Step 4: Run** the test file, then `pnpm vitest run src/api`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(ui): client for SOL preview timing, stream replay and estimate`.

---

### Task 3: SOL editor — timing vocabulary, server diagnostics, programmatic edits

**Files:**
- Modify: `ui/src/components/sol-language.ts`, `ui/src/components/sol-language.test.ts`
- Modify: `ui/src/components/SolEditor.tsx`
- Test: `ui/src/components/SolEditor.edits.test.tsx`

**Interfaces:**
- Consumes: `TextChange` (Task 1).
- Produces:
  ```ts
  // SolEditor new props
  editorRef?: React.MutableRefObject<SolEditorHandle | null>
  serverError?: { message: string; position: number | null } | null
  export interface SolEditorHandle { apply(changes: TextChange[]): void; focus(): void }   // one transaction, joins undo history as one step
  ```
- [ ] **Step 1: Failing tests.**
  - `sol-language.test.ts`: keyword completion offers `param`; function completion offers `least`, `greatest`, `after`; after `Tag.` the field completion offers `dt` and `pace`; `detectContext` handles `$` (a `$` prefix completes declared `param` names from the document: `param cap = 2s\nset X.pace = $c` → `cap`).
  - `SolEditor.edits.test.tsx` (jsdom): rendering with `editorRef`, then `ref.current.apply([{from: 14, to: 15, insert: 'Gap1()*'}, {from: 27, to: 27, insert: '\nset Gap1.pace = 0s'}])` on `match home >> * >> checkout` calls `onChange` once with the combined text; `undo` (via `@codemirror/commands` `undo(view)`, reached through a test-only `data-testid` on the editor root and `EditorView.findFromDOM`) restores the original in one step. `serverError={{message: 'Expected >>', position: 6}}` produces one error diagnostic at 6 (read with `forEachDiagnostic` from `@codemirror/lint`); `position: null` puts it at 0–0; clearing `serverError` clears it.
- [ ] **Step 2: Run** `cd ui && pnpm vitest run src/components/sol-language.test.ts src/components/SolEditor.edits.test.tsx`. Expected: FAIL.
- [ ] **Step 3: Implement.** Add `param` to `KEYWORDS`; `least`, `greatest`, `after` to `FUNCTION_SIGS` (`least(a, b)`: "Smaller of two values, element-wise"; `after(Tag)`: "Events after the tag's last event"); `dt` (read-only, "time since the previous event") and `pace` ("replay wait before this event") as dim completions after `<Tag>.`. Server diagnostics use `setDiagnostics` in an effect keyed on `serverError`, merged with the local linter (a `Compartment` is not needed; `setDiagnostics` replaces the set, so the local linter's results stay its own source).
- [ ] **Step 4: Run** both files and `pnpm vitest run src/components/Sol*`. Expected: PASS (existing SOL panels unchanged).
- [ ] **Step 5: Commit** `feat(ui): SOL editor knows dt/pace/param, shows server parse errors, applies edits`.

---

### Task 4: `useAutoquery` — debounced, abortable live preview

**Files:**
- Create: `ui/src/components/sol-editor/useAutoquery.ts`, `ui/src/components/sol-editor/useAutoquery.test.tsx`

**Interfaces:**
- Consumes: `cassettesApi.solExamples`, `ApiProblem` (Task 2).
- Produces:
  ```ts
  export interface AutoqueryInput { entityType: string; query: string; maxSequences: number; exampleLimit: number; speed: number; messageTypes?: string[]; from?: string; to?: string }
  export interface AutoqueryState {
    result: SolBatchResult | null      // last good result
    resultQuery: string | null         // the exact query text `result` was computed for
    pending: boolean                   // a run is scheduled or in flight
    error: { message: string; position: number | null; code: string | null } | null
    runNow(): void                     // Ctrl/Cmd-Enter: skip the debounce
  }
  export const AUTOQUERY_DEBOUNCE_MS = 300
  export function useAutoquery(input: AutoqueryInput): AutoqueryState
  ```
- [ ] **Step 1: Failing tests** (`vi.useFakeTimers()`, mocked `cassettesApi.solExamples`):
  - Typing three queries 100 ms apart produces one call, 300 ms after the last, with the last text.
  - A new query while a request is in flight aborts the previous `signal` (`signal.aborted === true`) and the stale response never becomes `result`.
  - `pending` is true from the first change until the response settles.
  - An `ApiProblem` `ERR_SOL_PARSE` with `position: 7` sets `error = {message, position: 7, code: 'ERR_SOL_PARSE'}` and keeps the previous `result` and `resultQuery`.
  - A blank query does not call the server and clears `error`.
  - An `AbortError` is never reported as `error`.
  - Changing `speed` (query unchanged) re-runs.
  - `runNow()` calls immediately.
- [ ] **Step 2: Run** `cd ui && pnpm vitest run src/components/sol-editor/useAutoquery.test.tsx`. Expected: FAIL.
- [ ] **Step 3: Implement** with `setTimeout` + `AbortController` in refs (no React Query: the hook owns cancellation). The input key is the JSON of the input fields.
- [ ] **Step 4: Run** the test. Expected: PASS.
- [ ] **Step 5: Commit** `feat(ui): debounced, abortable SOL autoquery hook`.

---

### Task 5: Ordinal sequence canvas — layout, folding, hit-testing, accessible mirror

**Files:**
- Create: `ui/src/components/stream/sequenceLayout.ts`, `ui/src/components/stream/sequenceLayout.test.ts`
- Create: `ui/src/components/stream/SequenceCanvas.tsx`, `ui/src/components/stream/SequenceCanvas.test.tsx`
- Modify: `ui/src/components/stream/stream.css` (`.sv-visually-hidden`, `.sq-*` styles)

**Interfaces:**
- Consumes: `SolSequenceExample`, `SolSegment` (Task 2); `SolTagColor`, `SOL_NEUTRAL` (`sol-colors.ts`); `readStreamColors`, `snap`, `duration` (`streamDraw.ts`).
- Produces:
  ```ts
  export const CHIP_W = 64, CHIP_GAP = 2, CHIP_H = 22, BAR_H = 14, ROW_H = 44, HEADER_W = 120
  export type SeqElement =
    | { kind: 'row'; row: number }
    | { kind: 'bar'; row: number; segment: number }                     // tag/prefix/suffix header bar, or an expanded gap's grey bar
    | { kind: 'chip'; row: number; segment: number; index: number }     // index into example.events
    | { kind: 'fold'; row: number; segment: number }                    // a folded gap drawn as one chip
  export interface LaidChip { x: number; w: number; label: string; colour: SolTagColor; el: SeqElement; tip: string }
  export interface LaidRow { y: number; entityId: string; bars: { x: number; w: number; label: string; colour: SolTagColor; el: SeqElement }[]; chips: LaidChip[] }
  export interface SequenceLayout { rows: LaidRow[]; width: number; height: number }
  export function layoutSequences(examples: SolSequenceExample[], tagColors: Record<string, SolTagColor>, folded: ReadonlySet<number>): SequenceLayout   // folded = pattern element numbers
  export function hitTest(layout: SequenceLayout, x: number, y: number): SeqElement | null   // content coordinates
  export function elementOrder(layout: SequenceLayout, row: number): SeqElement[]           // row header, then bars and chips left to right
  export function moveFocus(layout: SequenceLayout, current: SeqElement, key: 'ArrowLeft' | 'ArrowRight' | 'ArrowUp' | 'ArrowDown' | 'Home' | 'End'): SeqElement
  export function elementKey(e: SeqElement): string
  export function rectOf(layout: SequenceLayout, e: SeqElement): { x: number; y: number; w: number; h: number }

  export interface SequenceCanvasProps {
    examples: SolSequenceExample[]
    tagColors: Record<string, SolTagColor>
    folded: ReadonlySet<number>
    dimmed: boolean                    // pending autoquery / stale error
    selected: SeqElement | null
    onSelect(e: SeqElement | null): void
    onMenu(e: SeqElement, anchor: DOMRect): void   // right-click, Enter, Shift+F10, ContextMenu key
    emptyText: string
  }
  export function SequenceCanvas(props: SequenceCanvasProps): JSX.Element
  ```
  Fold chip label: `⋯ N events · <original> → <replayed>` with `duration()` from `streamDraw`; a folded gap is one chip of width `2 * CHIP_W + CHIP_GAP`. Chip colour: the covering segment's label colour; gap and unlabelled segments `SOL_NEUTRAL`. Chip tooltip `tip`: event name, timestamp (`timestamps[index]`), and `dt` from the previous timestamp.
- [ ] **Step 1: Failing layout tests.**
  - One example with 6 events and segments prefix[0,1) / tag `search_page`(element 0)[1,2) / gap(element 1)[2,5) / tag `checkout`(element 2)[5,6): six chips at `x = HEADER_W + i * (CHIP_W + CHIP_GAP)`; four bars; `width = HEADER_W + 6 * (CHIP_W + CHIP_GAP)`.
  - The same with `folded = {1}`: five chips, the fold chip labelled `⋯ 3 events · 2s → 0s` when the gap's `originalMs = 2000`, `replayedMs = 0`; the following chip shifts left accordingly; folding applies to every row with that element.
  - A truncated example (events cut at 80) lays out only the returned events.
  - `hitTest` on a chip centre → that chip; on a bar → the bar; on the header column → `{kind:'row'}`; between rows → null.
  - `moveFocus`: Right from the last chip stays; Down keeps the nearest x in the next row; Home → the row header.
  - Zero examples → `rows: []`, `height: 0`.
- [ ] **Step 2: Run** `cd ui && pnpm vitest run src/components/stream/sequenceLayout.test.ts`. Expected: FAIL.
- [ ] **Step 3: Implement `sequenceLayout.ts`** (pure, no DOM).
- [ ] **Step 4: Run** it. Expected: PASS.
- [ ] **Step 5: Failing component tests** (`SequenceCanvas.test.tsx`, jsdom; stub `ResizeObserver` and `getBoundingClientRect` as `StreamCanvas.test.tsx` does; `HTMLCanvasElement.prototype.getContext` returns null in jsdom, so drawing is skipped and tests go through the hidden list and pointer events):
  - The hidden list (`role="list"`, `aria-label="Sequence elements"`, class `sv-visually-hidden`) has one `button` per element of the *visible* rows, labelled like `search_page, step 2 of 6, entity 12363` / `gap, 3 events, 2s → 0s` / `entity 12363`.
  - ArrowRight on a focused item moves focus to the next item (`document.activeElement`); Enter and Shift+F10 call `onMenu` with that element.
  - A `contextmenu` event on the canvas at a chip's coordinates calls `onMenu` with the chip element and does not open the browser menu (`defaultPrevented`); a `click` calls `onSelect`.
  - With 200 examples and a 400 px viewport, at most `ceil(400 / ROW_H) + 2` rows are in the hidden list; focusing the last item of the last visible row and pressing ArrowDown scrolls the container (`scrollTop` grows) so the next row's item is rendered and focused.
  - `examples=[]` renders `emptyText`; `dimmed` sets `data-dimmed="true"`.
- [ ] **Step 6: Run** `pnpm vitest run src/components/stream/SequenceCanvas.test.tsx`. Expected: FAIL.
- [ ] **Step 7: Implement `SequenceCanvas.tsx`** with the streamview licence header (it adapts `StreamCanvas`'s resize/DPR handling, hover and tooltip). Layout: a scroll container with a spacer div sized to `layout.width × layout.height`. A `position: sticky` canvas the size of the viewport draws only the rows and chips intersecting `scrollLeft/scrollTop`. An overlay canvas draws hover, selection and the focus ring. Dimmed draws at alpha `FADED_ALPHA`. `readStreamColors` supplies the ink and rule colours.
- [ ] **Step 8: Run** both test files and `pnpm vitest run src/components/stream`. Expected: PASS.
- [ ] **Step 9: Commit** `feat(ui): ordinal sequence canvas with folding, hit-testing and an accessible element list`.

---

### Task 6: Element menus and the Timing panel

**Files:**
- Create: `ui/src/components/sol-editor/elementMenus.ts`, `ui/src/components/sol-editor/elementMenus.test.ts`
- Create: `ui/src/components/sol-editor/ElementMenu.tsx`, `ui/src/components/sol-editor/TimingPanel.tsx`, `ui/src/components/sol-editor/TimingPanel.test.tsx`

**Interfaces:**
- Consumes: Task 1 edits; `SeqElement` (Task 5); `SolBatchResult`, `SolModelRow` (Task 2).
- Produces:
  ```ts
  export interface MenuContext { query: string; resultQuery: string | null; result: SolBatchResult; entityType: string }
  export type MenuAction =
    | { type: 'edit'; edit: SolEdit }                                  // apply to the editor
    | { type: 'timing'; target: ElementRef | 'PREFIX' | 'SUFFIX'; scope: TimingScope }   // open TimingPanel
    | { type: 'rename'; el: ElementRef }                               // prompt for a name, then renameTag
    | { type: 'fold'; element: number; folded: boolean }               // view only
    | { type: 'open-message'; entityId: string; index: number }
    | { type: 'open-entity'; entityId: string }
    | { type: 'replay-entity'; entityId: string }
  export interface MenuItem { id: string; label: string; group: 'view' | 'sol'; preview?: string; disabledReason?: string; action: MenuAction }
  export function menuItems(el: SeqElement, ctx: MenuContext, folded: ReadonlySet<number>): MenuItem[]
  export function elementRefFor(ctx: MenuContext, element: number): ElementRef | null   // from the model row with that element
  export function ElementMenu(props: { items: MenuItem[]; anchor: DOMRect; onPick(item: MenuItem): void; onClose(): void }): JSX.Element
  export function TimingPanel(props: { target: ElementRef | 'PREFIX' | 'SUFFIX'; scope: TimingScope; query: string; row: SolModelRow | null; onApply(edit: SolEdit): void; onCancel(): void }): JSX.Element
  ```
  Items by element (labels verbatim; `preview` = the SOL line the item writes):
  - *chip*: Open message · Add to pattern here · Only sessions with `<event>` · Remove `<event>` events · Timing for `<event>`….
  - *bar* (tag): Timing for this tag… · Timing from here on… · Rename tag · Remove from pattern.
  - *bar* (prefix / suffix): Timing… · Don't replay the prefix (prefix only).
  - *fold* or an expanded gap bar: Expand in every row / Fold in every row · Timing for this gap… · Name this gap.
  - *row*: Open entity · Replay just this entity… · Exclude this entity.
- [ ] **Step 1: Failing `elementMenus` tests** (fixture: the Task 5 example plus model rows with source ranges for `match search_page >> * >> checkout`):
  - A gap fold yields the items above in order; "Name this gap" previews `match search_page >> Gap1()* >> checkout`.
  - A chip inside the gap: "Add to pattern here" is enabled and its edit writes `* >> click >> *`. "Remove click events" is disabled with "SOL removes pattern elements, not single events". "Only sessions with click" previews `filter any(SEQ.name == 'click')`.
  - A `search_page` chip: "Remove search_page events" previews `replace Search_page with null`, and its edit also names the element.
  - **Stale:** with `resultQuery !== query`, every `sol` item that uses a source range has `disabledReason = 'Preview is for an earlier query — wait for it to refresh'`; `view` items stay enabled.
  - Row for entity `o'1`: "Exclude this entity" is disabled with the `solString` refusal.
  - A model row with `sourceStart: null` → its element's range-based items are disabled with "This element has no position in the query".
- [ ] **Step 2: Run** `cd ui && pnpm vitest run src/components/sol-editor/elementMenus.test.ts`. Expected: FAIL.
- [ ] **Step 3: Implement `elementMenus.ts`.**
- [ ] **Step 4: Failing `TimingPanel` tests:**
  - Rule radios Cut / Cap at / Fixed wait / Scale by, with the scope shown as "This element" or "From here on".
  - Choosing "Cap at" with `2s` shows the preview `set Gap1.pace = least(Gap1.dt, 2s)`. It also shows the row's median and p90 as hints ("median 3s · p90 2min").
  - Apply calls `onApply` with the Task 1 `timingEdit`.
  - An unparsable duration (`2 hours`) disables Apply with "Use a duration like 2s, 5min, 1h".
  - Escape calls `onCancel`.
- [ ] **Step 5: Run** `pnpm vitest run src/components/sol-editor/TimingPanel.test.tsx`. Expected: FAIL.
- [ ] **Step 6: Implement** `TimingPanel.tsx` and `ElementMenu.tsx`. `ElementMenu` uses `radix-ui`'s `DropdownMenu`, controlled `open`, with a 1×1 transparent trigger absolutely positioned at `anchor`. It has View and SOL groups, the preview line in mono under each SOL item, and disabled items with their reason as `title` plus visible secondary text. The duration input parses `<number>(ms|s|min|h|d)` to ms.
- [ ] **Step 7: Run** both test files. Expected: PASS.
- [ ] **Step 8: Commit** `feat(ui): element menus and timing panel that write SOL`.

---

### Task 7: Sequence model panel and footer

**Files:**
- Create: `ui/src/components/sol-editor/SequenceModelPanel.tsx`, `ui/src/components/sol-editor/SequenceModelPanel.test.tsx`
- Create: `ui/src/components/sol-editor/PreviewFooter.tsx`, `ui/src/components/sol-editor/PreviewFooter.test.tsx`

**Interfaces:**
- Consumes: `SolModelRow`, `SolBatchResult` (Task 2); `MenuContext`, `menuItems`-style stale rule, `timingEdit` (Tasks 1, 6).
- Produces:
  ```ts
  export function SequenceModelPanel(props: { ctx: MenuContext; tagColors: Record<string, SolTagColor>; onEdit(edit: SolEdit): void; onTiming(target: ElementRef | 'PREFIX' | 'SUFFIX', scope: TimingScope, rule?: TimingRule['kind']): void }): JSX.Element
  export function PreviewFooter(props: { result: SolBatchResult | null; speed: number; onSpeed(s: number): void; pending: boolean }): JSX.Element
  ```
- [ ] **Step 1: Failing tests.**
  - Model panel lists rows in order (Prefix, tags/gaps, Suffix). A gap row is labelled `(gap)` and a tag row by its label. Each row shows its share as `~32%` (`count / totalSequences`, rounded) and `median 3s · p90 2min` when present.
  - A gap row has buttons "Cut" (✂, aria-label `Cut gap 2`) and "Cap…" (⏱) and "Scale…". "Cut" applies `timingEdit(…, 'this', {kind:'cut'})` through `onEdit`; "Cap…" calls `onTiming(ref, 'this', 'cap')`. A tag row also has "From here on…" (`onTiming(ref, 'from-here')`).
  - Stale ctx disables the buttons with the stale reason as `title`.
  - An empty model shows "No sequence matched — the model appears once one does".
  - Footer for `{totalSequences: 500, matchedSequences: 160, originalTotalMs: 11_400_000, replayedTotalMs: 1_320_000}` at speed 1 reads `500 sequences · 160 matched (would replay) · 3h10m → 22m (×1)`. The speed select offers 0.5, 1, 2, 5, 10 and calls `onSpeed`. `pending` sets `aria-busy`.
- [ ] **Step 2: Run** `cd ui && pnpm vitest run src/components/sol-editor/SequenceModelPanel.test.tsx src/components/sol-editor/PreviewFooter.test.tsx`. Expected: FAIL.
- [ ] **Step 3: Implement** both (duration text with `duration()` from `streamDraw.ts`; if it doesn't produce `3h10m` / `22m`, add a `compactDuration(ms)` beside it with that format and test it here).
- [ ] **Step 4: Run.** Expected: PASS.
- [ ] **Step 5: Commit** `feat(ui): sequence model panel with timing actions and replay totals footer`.

---

### Task 8: Stream editor route, save, and the stream replay dialog

**Files:**
- Create: `ui/src/routes/streams/new.tsx` (search `entityType: string`), `ui/src/routes/streams/$streamId_.edit.tsx`
- Create: `ui/src/components/sol-editor/StreamEditor.tsx`, `ui/src/components/sol-editor/StreamEditor.test.tsx`
- Create: `ui/src/components/sol-editor/StreamReplayDialog.tsx`, `ui/src/components/sol-editor/StreamReplayDialog.test.tsx`
- Modify: `ui/src/routeTree.gen.ts` (regenerated by the router plugin: run `pnpm build` or the dev server once and stage the result)

**Interfaces:**
- Consumes: everything above; `streamsApi.create/update/get`, `cassettesApi.getEntityMessageTypes/getEntityFields`; `streamStreamReplay`, `streamsApi.estimate` (Task 2); `ModalDialog`.
- Produces:
  ```ts
  export function StreamEditor(props: { entityType: string; stream: StreamDefinition | null }): JSX.Element
  export function defaultStreamSol(messageTypes: string[]): string   // 'match <a> >> * >> <b>\nfilter MATCHED' (event_a/event_b when < 2 types; names SOL can't quote are skipped)
  export function StreamReplayDialog(props: { stream: StreamDefinition; entityId?: string; onClose(): void }): JSX.Element
  ```
  Layout: left column editor + `SequenceModelPanel`; right column `SequenceCanvas` (Examples) + `PreviewFooter`; header row with name, id (new only), scan size (100/500/2000), Save, Replay to topic. Error banner under the editor shows `error.message` (with "line:col" computed from `position`) while the last good result stays, dimmed.
- [ ] **Step 1: Failing `StreamEditor` tests** (mock the API module; fake timers):
  - New stream for `order` with message types `['created','paid']` starts with `match created >> * >> paid\nfilter MATCHED` and runs the preview 300 ms later with `maxSequences: 500, exampleLimit: 25, speed: 1`.
  - A `400 ERR_SOL_PARSE` keeps the previous examples with `data-dimmed="true"` and shows the error with its line and column.
  - Picking the gap fold's "Cut" in the model panel changes the editor text to contain `Gap1()*` and `set Gap1.pace = 0s`, and triggers a new preview.
  - Save on a new stream posts `{id, name, entityType: 'order', sol: <text>, solOutput: 'events', output: 'events'}`. Save on an existing stream puts the same without `id`. An invalid id (`^[a-z0-9][a-z0-9._-]*$` fails) disables Save with "Use lowercase letters, digits, . _ -".
  - "Replay to topic" is disabled with "Save the stream to replay it" while the text differs from `stream.sol` or the stream is new.
  - "Exclude this entity" from the row menu appends `filter SEQ.entity_id != '<id>'`.
  - The preview answering with zero sequences shows the canvas empty text "No sequences in this window".
- [ ] **Step 2: Failing `StreamReplayDialog` tests:**
  - The fields are target topic, partition strategy (Default / Preserve / Modulo), speed, from / to (`datetime-local`), restamp checkbox, and entity id (prefilled and read-only when passed).
  - A type-wide replay without both from/to, or a span over 31 days, disables Start with "Pick a window of at most 31 days".
  - Valid fields call `estimate` (debounced 300 ms, aborting the previous one). The dialog then shows `≈ 1,240 entities · 18,300 messages · replays in ~22m` (`sampled` adds "estimated from 500 sessions").
  - Start calls `streamStreamReplay` with `{targetTopic, partitionStrategy, from, to, entityId, transforms: {restamp: true}}` when restamp is checked, and shows `sentCount` from progress. Stop aborts. `onError` shows the message and a failed state.
- [ ] **Step 3: Run** `cd ui && pnpm vitest run src/components/sol-editor/StreamEditor.test.tsx src/components/sol-editor/StreamReplayDialog.test.tsx`. Expected: FAIL.
- [ ] **Step 4: Implement** `StreamEditor`, `StreamReplayDialog`, and the two routes. `$streamId_.edit.tsx` loads the stream with `streamsApi.get` and passes `stream.entityType`; `new.tsx` reads `entityType` from search and shows an entity-type picker when absent. Check `ReplayTransformConfig` for the restamp field name before writing the body.
- [ ] **Step 5: Run** both test files, then `pnpm vitest run` (whole UI suite) and `pnpm exec tsc --noEmit`. Expected: PASS, no type errors.
- [ ] **Step 6: Commit** `feat(ui): stream editor route with live preview, save and replay to topic` (include the regenerated `routeTree.gen.ts`).

---

### Task 9: Replace the entity-type explorer; entry points; e2e; docs

**Files:**
- Modify: `ui/src/routes/entities/$entityType/index.tsx` (the `sol` view → a card with "New replay stream" linking to `/streams/new?entityType=<type>` and the streams of this type linking to their editors)
- Modify: `ui/src/routes/streams/index.tsx` (button "New replay stream" → `/streams/new`), `ui/src/routes/streams/$streamId.tsx` ("Open in editor" → `/streams/$streamId/edit`, shown when the stream has `sol`)
- Delete (after `grep` shows no other importers): `ui/src/components/SolExplorerPanel.tsx`, `SolExamplesPane.tsx`, `SolExamplesPane.colorcheck.test.tsx`, `SolModelPanel.tsx`. Keep `SolToolbar`, `sol-recipes.ts`, `SolResultSequence`, `sol-sequence-segments.ts` if `SolQueryPanel` still uses them.
- Create: `ui/e2e/sol-stream-editor.e2e.ts`
- Modify: `docs/stream-timeline.md` (section "Sequence mode (stream editor)"), `docs/sol-specification.md` (one paragraph "Editor edits": the lines the editor writes, from the Task 1 table)

- [ ] **Step 1: Write the e2e test** (`page.route` mocks for `/v1/cassettes/entities/order/message-types`, `/fields`, `/sol-examples`, `/v1/streams`, `/v1/streams/s1`, the estimate, the replay SSE):
  - Open `/streams/new?entityType=order`. Expect one `sol-examples` request ≥ 300 ms after load, with the default query.
  - Type ` >> paid` at the end of the match line quickly. Expect exactly one further request, carrying the final text.
  - Right-click the canvas at the fold chip's position (from the mocked segments: row 0, element 1). The menu shows "Timing for this gap…". Choosing "Cap at" `2s` and Apply puts `set Gap1.pace = least(Gap1.dt, 2s)` in the editor.
  - Keyboard: Tab into the element list, ArrowRight twice, Enter opens the menu on the third element.
  - Save posts to `/v1/streams`. After save, "Replay to topic" opens the dialog. Filling topic and window shows the estimate. Start receives progress frames and then shows "completed".
  - The entity-type page's SOL view links to `/streams/new?entityType=order`.
- [ ] **Step 2: Run** `cd ui && pnpm e2e e2e/sol-stream-editor.e2e.ts`. Expected: FAIL (entry points not wired yet). Before the entry-point edits, the editor steps should already pass; if they don't, fix the cause in the owning task's component, test first.
- [ ] **Step 3: Implement** the entry points and the deletions; update the docs.
- [ ] **Step 4: Run** `pnpm e2e e2e/sol-stream-editor.e2e.ts`, then `pnpm vitest run`, `pnpm exec tsc --noEmit`, and `pnpm build`. Expected: all pass.
- [ ] **Step 5: Commit** `feat(ui): stream editor replaces the entity-type SOL explorer` (stage the modified routes, the deleted files with `git rm`, the e2e test and both docs by name).
