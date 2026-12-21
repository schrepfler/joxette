# SOL preview cursor scroll Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The stream editor's preview scrolls through entities page by page with signed cursors, keeps exact running totals, and is driven by the URL through the TanStack Query cache.

**Architecture:** The server splits today's scan loop into per-page partials (raw contributions) that are cached and merged in page order, so page mode and count mode produce identical totals; `sol-examples` gains a page mode with a signed entity-id cursor. The UI replaces `useAutoquery` with a `useInfiniteQuery` keyed by the URL's query object, loads the next page when the rows scroller nears its end, and keeps the query object in search params.

**Tech Stack:** Java 25 / Spring Boot 4, Caffeine; React 19, TanStack Query 5, TanStack Router, vitest, Playwright; pnpm.

**Spec:** `docs/superpowers/specs/2026-12-21-sol-preview-cursor-scroll-design.md`

## Global Constraints

- Page size 100 entities, entity-id ascending; an entity is never split across pages.
- Page mode: merged totals over pages 1..n equal count mode over the same first n×100 entities, field for field.
- One page request scans until it has ≥ 1 row, has scanned 10 pages, or reaches the end; reports `pagesScanned`, `nextCursor` (null at the end).
- Cursor: HMAC via `CursorSignature`, prefix `sp1|`, payload = last entity id + fingerprint of (entity type, from, to, message types); mismatch/tamper/foreign → `400 ERR_INVALID_CURSOR` (`InvalidCursorException`).
- Page mode ignores `maxSequences`/`exampleLimit`; count mode unchanged (cap 5000).
- Partials are cached and expire/invalidate exactly like pages (same max age, same erasure invalidation).
- URL keys: `sol`, `speed`, `unmatched`, `tab`, `example`, `pages`; every write is a `replace`; `sol` omitted above 6000 URL characters; `pages` capped at 20 when restoring; `pages` is not in the query key.
- Loads stay on `solQueryExecutor`; RFC 7807 via typed exceptions; no `synchronized(duckDB)`.
- Build: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal`, `unset JDK_JAVA_OPTIONS`, `mvn`, one service test class at a time; UI `pnpm` only; `@ParameterizedTest` for same-shape cases; Awaitility, never `Thread.sleep`; never `git stash`.

## Review Focus

1. The SOL text changes while a next-page fetch is in flight: the late page must not be appended to the new query's rows — pinned in Task 5.
2. Every entity in the window is unmatched (rows off): scrolling ends cleanly with "no matches in N entities scanned", no request loop — pinned in Task 3 and Task 6.
3. A shared link with `pages=50`: restores at most 20 pages — pinned in Task 6.
4. A cursor from another entity type, window or message-type set, or a timeline cursor: `400`, and the UI restarts at page 1 — pinned in Task 2 and Task 5.
5. Count-mode callers (API) see no change — existing `SolMatchServiceBatchTest`/`SolMatchIT` stay green in Task 1 and Task 3.

---

### Task 1: Per-page scan partials (service)

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/replay/SolScanPartial.java`
- Modify: `joxette-service/src/main/java/com/joxette/replay/SolMatchService.java` (count mode uses partials)
- Test: `joxette-service/src/test/java/com/joxette/replay/SolScanPartialTest.java`

**Interfaces:**
- Produces: `public record SolScanPartial(int scanned, int matched, long originalMs, long replayedMs, int matchOperation, List<PatternElement> pattern, List<SlotDuration> slots, List<NextCount> next, List<SunburstAdd> sunburst, List<String> matchedIds, List<String> unmatchedIds)` — raw contributions in scan order (`SunburstAdd(List<Step> replayed, List<Step> recorded, long originalMs, long replayedMs)`). `static SolScanPartial scan(List<LoadedSequence> sequences, List<SolOperation> ops, double speed)`; `static Merged merge(List<SolScanPartial> pagesInOrder)` → `record Merged(int total, int matched, long originalMs, long replayedMs, int matchOperation, List<PatternElement> pattern, List<ModelRow> model, List<NextEvents> next, SolSunburst.Builder sunburst)` (sunburst built by replaying the adds in order, so node ids match a single scan; `matchOperation`/`pattern` = last partial's non-empty one).

- [ ] **Step 1: Failing test** `mergedPartialsEqualOneScan` (`@MethodSource` over splits 1×300, 3×100, 100+150+50 of a 300-sequence fixture with matched/unmatched/zero-match pages): `merge(split partials)` equals `merge(List.of(scan(all)))` in every field (trees compared via `build()`), and equals today's `matchAcrossEntities` output for `maxSequences=300` (model, next, sunburst, sums, counts).
- [ ] **Step 2:** `mvn -q -pl joxette-service test -Dtest=SolScanPartialTest` → FAIL (class missing).
- [ ] **Step 3:** Implement by moving the loop body of `matchAcrossEntities` into `scan`; `matchAcrossEntities` scans each page into a partial and merges.
- [ ] **Step 4:** Run `SolScanPartialTest`, `SolMatchServiceBatchTest`, `SolSunburstTest` → PASS.
- [ ] **Step 5:** Commit `refactor(sol): scan the preview in per-page partials`.

### Task 2: Preview cursor (service)

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/replay/PreviewCursor.java`
- Test: `joxette-service/src/test/java/com/joxette/replay/PreviewCursorTest.java`

**Interfaces:**
- Produces: `public record PreviewCursor(String lastEntityId, String fingerprint)`; `static String fingerprint(String entityType, Instant from, Instant to, List<String> messageTypes)` (null bounds as `null`, message types sorted); `String encode()`; `static PreviewCursor decode(String encoded, String expectedFingerprint)` throwing `InvalidCursorException`.

- [ ] **Step 1: Failing tests** (`@ParameterizedTest`): round trip keeps the id (ids containing `|`, unicode); decode with another fingerprint (type, from, to, types each changed) → `InvalidCursorException`; a tampered signature, a `StreamCursor` string, garbage, empty → `InvalidCursorException`; message-type order doesn't change the fingerprint.
- [ ] **Step 2:** Run → FAIL. **Step 3:** Implement on `CursorSignature.sign/verify` with prefix `sp1|` (look at `timeline/StreamCursor` for the pattern). **Step 4:** PASS. **Step 5:** Commit `feat(sol): signed preview cursor`.

### Task 3: Page mode for `sol-examples` (service)

**Files:**
- Modify: `SolMatchService.java` (new `previewPage`), `streams/SequencePageCache.java` (partials), `replay/CassetteController.java` (`SolExamplesRequest` + response)
- Test: `SolMatchServicePageTest.java`, `SequencePageCacheTest.java` (extend), `CassetteControllerSolExamplesPageTest.java`

**Interfaces:**
- Consumes: Tasks 1–2; `SequencePageCache.page(PageKey, …)`; `StreamSequenceLoader.loadEntities`.
- Produces:
  - `SolBatchResult` gains `String nextCursor, Integer pagesScanned` (last components; null in count mode).
  - `public SolBatchResult previewPage(String entityType, SolProgram program, Map<String, ?> params, LoadOptions options, double speed, String cursor, boolean includeUnmatched)`; examples = this request's rows only, totals = merged up to the last scanned page.
  - `SequencePageCache.partial(PartialKey key, Supplier<SolScanPartial> scan)` with `record PartialKey(PageKey page, String programFingerprint)`; same weigher rules, max age and `invalidate(entityType)` as pages. Program fingerprint = `ops.toString()` after bind + `"|" + speed`.
  - `SolExamplesRequest` gains `Boolean paged, String cursor, Boolean includeUnmatched`.

- [ ] **Step 1: Failing tests:**
  - `pagesMatchCountMode`: 250 entities, three page requests (cursor chained) → after request k, `totalSequences`/`matchedSequences`/`model`/`next`/`sunburst`/sums equal count mode with `maxSequences = min(100k, 250)`; last `nextCursor` null; rows across the three = the matched entities in id order with no duplicates.
  - `emptyPagesAreSkipped`: matches only in entities 501–600 → first request returns `pagesScanned` 6 and those rows; with no matches at all in 1200 entities → `pagesScanned` 10, no rows, a cursor; the next request scans the remaining 2 and returns `nextCursor` null.
  - `includeUnmatched` → every entity of the page is a row, matched ones first.
  - `aQueryEditKeepsTheCursorValid`: a cursor from program A continues under program B (different refs) with B's totals.
  - Controller: `paged:true` with a cursor of another window → `400` `ERR_INVALID_CURSOR`; count mode request unchanged (existing tests).
  - Cache: `invalidate(type)` drops that type's partials; a partial reload after max age (fake ticker).
- [ ] **Step 2:** Run the new classes → FAIL. **Step 3:** Implement. **Step 4:** Run them plus `SolMatchServiceBatchTest`, `SequencePageCacheTest`, `SolMatchIT`, `SolErrorsIT`, `SpringDocIT` (regenerates `docs/openapi.json`) → PASS.
- [ ] **Step 5:** Update CLAUDE.md's `sol-examples` row and `docs/stream-timeline.md` (page mode). Commit `feat(sol): cursor pages for the SOL preview`.

### Task 4: Client API and URL state (UI)

**Files:**
- Modify: `ui/src/api/client.ts` (`solExamplesPage`, types), `ui/src/routes/streams/new.tsx`, the `/streams/$streamId/edit` route (validateSearch)
- Create: `ui/src/components/sol-editor/editorUrlState.ts` (+ test)

**Interfaces:**
- Produces: `solExamplesPage(entityType, body: SolExamplesPageBody, signal?): Promise<SolBatchResult>` (`requestId` + cancel as `solExamples` does); `SolBatchResult.nextCursor: string | null`, `pagesScanned: number | null`; `type EditorUrlState = { sol?: string; speed: number; unmatched: boolean; tab: ResultTab; example?: string; pages: number }`; `parseEditorSearch(search: string): EditorUrlState`, `applyEditorSearch(search: string, s: EditorUrlState): string` (drops defaults; omits `sol` when the result would exceed 6000 characters and returns `{ search, solOmitted: true }`); `useEditorUrlState(): [EditorUrlState, (u: (s) => s) => void, { solOmitted: boolean }]` writing with `replace` (pattern: `hooks/useStreamUrlState.ts`).

- [ ] **Step 1: Failing tests:** round trip of every key (multi-line SOL with `>>`, `'`, unicode); defaults produce an empty search; `pages` parsed capped at 20 and minimum 1; a 7000-char SOL → `sol` absent and `solOmitted` true; unknown params kept; `/streams/new?entityType=x` still parses.
- [ ] **Step 2:** `pnpm vitest run src/components/sol-editor/editorUrlState.test.ts` → FAIL. **Step 3:** Implement. **Step 4:** PASS + `pnpm tsc --noEmit -p .`. **Step 5:** Commit `feat(ui): editor query object in the URL`.

### Task 5: `useStreamPreview` with `useInfiniteQuery` (UI)

**Files:**
- Create: `ui/src/components/sol-editor/useStreamPreview.ts` (+ test); remove `useAutoquery.ts` once unused (Task 6)

**Interfaces:**
- Consumes: Task 4.
- Produces: `useStreamPreview({ entityType, query, speed, includeUnmatched, from, to, messageTypes, enabled }): { rows: SolSequenceExample[]; result: SolBatchResult | null /* last page */; pending; error; errorQuery; resultQuery; hasMore: boolean; fetchMore(): void; pagesLoaded: number; restore(pages: number): Promise<void> }`. Query key `['sol-preview', entityType, { query, speed, includeUnmatched, from, to, messageTypes }]` with the query text debounced 300 ms; `initialPageParam: null`; `getNextPageParam: p => p.nextCursor ?? undefined`; `placeholderData: keepPreviousData`; `gcTime` 30 min; a `400 ERR_INVALID_CURSOR` resets the query to page 1.

- [ ] **Step 1: Failing tests** (msw or fetch mock, as existing hook tests do): first page then `fetchMore` → rows concatenated, `result` = second page; a query change while page 2 is in flight → page 2's rows never appear under the new key; a cursor `400` → refetch from page 1; `restore(30)` fetches 20 pages sequentially; a cached key renders synchronously on remount (second `renderHook` with the same client has rows at first render).
- [ ] **Step 2:** Run → FAIL. **Step 3:** Implement. **Step 4:** PASS. **Step 5:** Commit `feat(ui): preview through useInfiniteQuery`.

### Task 6: Scrolling editor (UI)

**Files:**
- Modify: `ui/src/components/stream/SequenceCanvas.tsx` (`onReachEnd`, `data-scroll-restoration-id`), `ui/src/components/sol-editor/StreamEditor.tsx`, `PreviewFooter.tsx`
- Test: `SequenceCanvas.test.tsx`, `StreamEditor.test.tsx`, `PreviewFooter.test.tsx`, `ui/e2e/sol-stream-editor.e2e.ts`

**Interfaces:**
- Consumes: Tasks 4–5.
- Produces: `SequenceCanvas` prop `onReachEnd?: () => void` (fires once per approach when the scroller is within one viewport height of the bottom); footer `N of M entities scanned · K matched` and at the end `all M entities scanned`, or `no matches in N entities scanned` when rows are empty at the end; an "Include unmatched" toggle bound to `unmatched`; the "Load next 100" button and `scan` state removed; the URL's `sol` wins over the saved query with an "unsaved changes" marker, Save clears `sol`; a `solOmitted` notice "Query too long to keep in the link — a refresh reverts to the saved query"; `example` cleared when the query object changes or the entity isn't in the rows; after a refresh with `pages > 1` the editor calls `restore(pages)` then reapplies the saved scroll offset (sessionStorage key `sol-preview-scroll:<pathname+search>`).

- [ ] **Step 1: Failing tests:** scrolling the canvas near the end calls `onReachEnd` once; editor: reaching the end calls `fetchMore` and writes `pages=2`; footer strings for the three end states; toggling "Include unmatched" sends `includeUnmatched: true` and resets to page 1; a URL with `sol` shows "unsaved changes" and Save removes `sol`; `pages=50` restores 20. E2E (mocked routes): scroll loads page 2; navigate away and Back → rows and scroll offset restored without a new `sol-examples` request; a pasted URL with `sol=` renders that query.
- [ ] **Step 2:** Run → FAIL. **Step 3:** Implement; delete `useAutoquery.ts` and its test if nothing imports them. **Step 4:** `pnpm tsc --noEmit -p .`; `pnpm vitest run src/components/sol-editor src/components/stream`; `pnpm playwright test e2e/sol-stream-editor.e2e.ts` → PASS.
- [ ] **Step 5:** Docs: `docs/stream-timeline.md` editor section (scrolling, URL keys, privacy note: SOL text in links reaches history and access logs), CLAUDE.md if it mentions the button. Commit `feat(ui): scroll the SOL preview, query in the URL`.
