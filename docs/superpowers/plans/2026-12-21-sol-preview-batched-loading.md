# SOL preview batched loading — implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make the stream editor's SOL preview load in well under a second per 100 entities, with "Load next 100" paging, and make indexed fields readable from SOL as `ix_<field>` (with autocomplete).

**Architecture:** `StreamSequenceLoader` gains batched, page-at-a-time loading on its own `duplicate()` connection: one query per page of 100 entity ids, ordered and deduplicated exactly like today's per-entity query, reading only the payload keys and index fields the bound SOL program references (a `SolFieldPlan`). `SolMatchService` caches loaded pages (Caffeine, keyed by the lake snapshot id) so an edit to the SOL text re-runs only the engine, and fetches full records only for the shown examples. Index fields come from `metadata.fields` on rows whose stamp carries today's field definition and from `FieldExtractor` on every other row, so results never depend on the index.

**Tech Stack:** Java 25, Spring Boot 4, DuckDB/DuckLake (duckdb_jdbc 2.0.1.0), Caffeine, SOL engine (`sol`, `joxette-sol`), React 19 + CodeMirror 6, vitest, pnpm.

**Spec:** `docs/superpowers/specs/2026-12-21-sol-preview-batched-loading-design.md` (decisions section is binding), plus the user's ruling of 2026-12-21: index fields are exposed to SOL under an `ix_` prefix and offered in autocomplete.

## Global Constraints

- Preview and replay load through `StreamSequenceLoader` only; for the same entity, window, message types and plan they return the same events in the same order as today's `EntityReplayService.queryEntityEvents` ASC path (dedup `OFFSET`).
- Results never depend on the index: with `joxette.index.read-enabled=false`, a table without VARIANT `metadata`, or rows with an older stamp, `ix_` values are computed by `com.joxette.index.FieldExtractor` from the record and equal what the index path returns.
- SOL loads never use the shared connection or `synchronized (duckDB)`: they run on a `StreamQueryExecutor` over `streamsDuckDbConnection` (new bean `solQueryExecutor`, timeout 30 s including queue wait, 2 concurrent, `503` on timeout as for the timeline).
- Page size is 100 entities, ordered by `entity_id` ascending; an entity is never split across pages.
- Index fields appear in SOL as `ix_<name>` where `<name>` is the `IndexedFieldConfig.name`; precedence of dims on an event: engine/record reserved dims (`Event.RESERVED_DIMS`) > `ix_` dims > payload top-level keys.
- A referenced `ix_` name that no source topic defines is an absent dim (null), never an error.
- Build: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal`, `unset JDK_JAVA_OPTIONS`, `mvn` (no wrapper), one service test class at a time (`mvn -q -pl joxette-service test -Dtest=<Class>`); `sol`/`joxette-sol` tests with `-pl sol` / `-pl joxette-sol`. UI: `pnpm` only.
- Tests: `@ParameterizedTest` for same-shape cases; Awaitility, never `Thread.sleep`, for anything asynchronous.
- Docs and CLAUDE.md are updated in the task that changes the behaviour they describe (Task 10 collects the rest).

## Review Focus

1. Re-routed or duplicated positions: the same `(topic, partition, offset)` stored under two entity ids must stay one event per entity (dedup partitions by `entity_id` too), exactly as the per-entity query did — pinned in Task 4.
2. A window or message-type filter that leaves an entity with no events: it is not counted and not on any page (today's `records.isEmpty() → continue`) — pinned in Task 4 and Task 6.
3. Payload values that are not a JSON object (arrays, scalars, invalid UTF-8, empty): a query that references a payload key sees the same dims as today (`value_raw` and nothing else) — pinned in Task 4.
4. A field with an issue on one row (index `skipped`) and a stale stamp on another: `ix_` dims match `FieldExtractor` row by row with reads on and off — pinned in Task 5.
5. The SOL text changes while the field plan stays the same: no reload; a change that adds a referenced payload key or `ix_` field: reload with the new plan — pinned in Task 6.

---

### Task 1: Referenced dims of a SOL program (`sol`)

**Files:**
- Create: `sol/src/main/java/com/sol/engine/SolFieldRefs.java`
- Test: `sol/src/test/java/com/sol/engine/SolFieldRefsTest.java`

**Interfaces:**
- Produces: `public final class SolFieldRefs { public record Refs(Set<String> dims, boolean wholeEvents) {} public static Refs of(List<SolOperation> ops) }`

- [ ] **Step 1: Write the failing test** — `@ParameterizedTest @CsvSource` over `(query, expectedDims, wholeEvents)`:
  - `match a >> b` → `[]`, false
  - `match A(a) >> B(b) if A.amount > 5` → `[amount]`, false
  - `match A(a)* \n filter any(SEQ.status == 'x')` → `[status]`, false
  - `match A(a) \n set A.pace = least(A.dt, 2s)` → `[pace, dt]`, false (target dim included)
  - `match A(a) \n replace A with X(x) \n set X.y = A[0].z` → contains `z`, `y`
  - `match A(a) if count(A) > 2` → `[]`, false (TagRef is not a dim)
  - `match A(a) if A[0] != null` → wholeEvents true (`DimRef` with `dimName == null`)
  - `match A(a) if A.ix_sportId == 1` → `[ix_sportId]`
- [ ] **Step 2:** `mvn -q -pl sol test -Dtest=SolFieldRefsTest` → FAIL (class missing).
- [ ] **Step 3:** Implement by walking every `Expr` reachable from `MatchOp`/`MatchSplitOp` conditions, `FilterOp`, `SetOp` (expression, and the dim part of `target`), `ReplaceOp.dimAssignments` (keys' dim part and values), `CombineOp.aggregations`. A `switch` over the sealed `Expr` hierarchy; `DimRef.dimName == null` sets `wholeEvents`.
- [ ] **Step 4:** Run the test → PASS.
- [ ] **Step 5:** Commit `feat(sol): list the dimensions a program references`.

### Task 2: Extra dims on adapted events (`joxette-sol`)

**Files:**
- Modify: `joxette-sol/src/main/java/com/joxette/sol/EntityRecordAdapter.java`
- Test: `joxette-sol/src/test/java/com/joxette/sol/EntityRecordAdapterTest.java`

**Interfaces:**
- Produces: `public static Sequence toSequence(String entityId, List<EntityRecord> records, List<Map<String, Object>> extraDims)` (`extraDims` parallel to `records`, `null` or empty map = none); the existing two-argument overload delegates with `null`.

- [ ] **Step 1: Failing tests:** an extra dim `ix_x` appears on the event; an extra dim `topic` is ignored (reserved wins); a payload key `ix_x` is overridden by the extra dim `ix_x`; mismatched list sizes throw `IllegalArgumentException`.
- [ ] **Step 2:** `mvn -q -pl joxette-sol test -Dtest=EntityRecordAdapterTest` → FAIL.
- [ ] **Step 3:** Implement: payload first, then extra dims (skipping `Event.RESERVED_DIMS`), then reserved dims as today.
- [ ] **Step 4:** Run → PASS. **Step 5:** Commit `feat(sol): extra dimensions on adapted events`.

### Task 3: Field plan and index fields of an entity type (service)

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/streams/SolFieldPlan.java`
- Create: `joxette-service/src/main/java/com/joxette/streams/SolIndexFields.java` (`@Component`)
- Test: `joxette-service/src/test/java/com/joxette/streams/SolFieldPlanTest.java`, `.../SolIndexFieldsTest.java`

**Interfaces:**
- Consumes: `SolFieldRefs.Refs` (Task 1); `StampRegistry.current().currentFields()`; `ConfigRepository.listSources(entityType)`.
- Produces:
  - `public record SolFieldPlan(boolean fullPayload, List<String> payloadKeys, Map<String, Map<String, IndexedFieldConfig>> ixByTopic)` — `ixByTopic`: topic → (SOL name `ix_<name>` → field). Factories `static SolFieldPlan forPreview(Refs refs, Map<String, List<IndexedFieldConfig>> fieldsByTopic)`, `static SolFieldPlan forReplay(Refs refs, Map<String, List<IndexedFieldConfig>> fieldsByTopic)` (always `fullPayload`), `static final SolFieldPlan FULL` (full payload, no `ix_`), `String key()` (stable, for the cache), `Set<String> ixNames()`.
  - `SolIndexFields`: `Map<String, List<IndexedFieldConfig>> fieldsByTopic(String entityType)` (source topics of the type that have fields today) and `List<SolIndexField> describe(String entityType)` with `public record SolIndexField(String name, String type, String source, String expression, List<String> topics)` (`name` already prefixed, `type` = `IndexedFieldType` wire name, sorted by name; one entry per name, topics merged when the definitions agree, one entry per distinct definition otherwise).

- [ ] **Step 1: Failing tests** (`SolFieldPlanTest`, parameterized): payload keys = referenced dims minus `Event.RESERVED_DIMS`, minus `value_raw`, minus `ix_*`; `fullPayload` when `wholeEvents` or `value_raw` referenced; `ix_` names resolve per topic (topic A defines `sportId`, B doesn't → only A in `ixByTopic`); unknown `ix_nope` → not in `ixByTopic`, no error; `key()` equal for plans from two queries with the same refs. `SolIndexFieldsTest`: two topics with the same field → one entry with both topics; different expressions → two entries.
- [ ] **Step 2:** `mvn -q -pl joxette-service test -Dtest=SolFieldPlanTest` (and `SolIndexFieldsTest`) → FAIL.
- [ ] **Step 3:** Implement both.
- [ ] **Step 4:** Run → PASS. **Step 5:** Commit `feat(streams): field plan for SOL loads`.

### Task 4: Batched page loading in `StreamSequenceLoader`

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/streams/StreamSequenceLoader.java`
- Modify: `joxette-service/src/main/java/com/joxette/timeline/StreamTimelineConfig.java` (bean `solQueryExecutor`)
- Test: `joxette-service/src/test/java/com/joxette/streams/StreamSequenceLoaderTest.java` (extend), `.../StreamSequenceLoaderBatchTest.java`

**Interfaces:**
- Consumes: `SolFieldPlan` (Task 3); `StreamQueryExecutor` (`query(SqlQuery, RowMapper)`); `EntityReplayService.computeBucket`-equivalent bucket rule (reuse the method `bucketPruningCondition` uses).
- Produces:
  - `public record LoadedSequence(String entityId, List<EntityRecord> records, List<Map<String, Object>> ixDims)` (`ixDims` parallel to `records`; empty maps when the plan has no `ix_`).
  - `public record SequencePage(List<LoadedSequence> sequences, String lastEntityId, boolean hasMore)`.
  - `public SequencePage loadPage(String entityType, LoadOptions o, SolFieldPlan plan, String afterEntityId, int pageSize)`.
  - `public List<LoadedSequence> loadEntities(String entityType, List<String> entityIds, LoadOptions o, SolFieldPlan plan)` (result in `entityIds` order, entities without events omitted).
  - `public long countEntities(String entityType, LoadOptions o)` (distinct entities with at least one event in the window/types).
  - `public long snapshotId()` (`SELECT id FROM lake.current_snapshot()`).
  - `load(entityType, entityId, o)` keeps its signature and becomes `loadEntities(…, List.of(entityId), o, SolFieldPlan.FULL)`'s records.

- [ ] **Step 1: Failing equivalence tests** (`StreamSequenceLoaderBatchTest`, real DuckLake via `DuckDBTestSupport.createEntityTable`/`insertEntityRow`): for a fixture of 7 entities spread over buckets, `loadEntities(FULL)` equals, entity by entity, the records `EntityReplayService.streamEntityEvents(..., Order.ASC, …, messageTypes)` returns, for `@MethodSource` cases: no window; window `[from, to]` inclusive at both ends; `messageTypes` filter; at-least-once duplicate rows (same position twice → one); the same position stored under two entity ids (each entity keeps it); equal `kafka_timestamp` ties across topics (order `recorded_at, topic, partition, offset`). Page tests: 250 entities, `pageSize` 100 → pages of 100, 100, 50 with `hasMore` true, true, false and no entity on two pages; an entity whose events are all outside the window appears on no page and isn't counted by `countEntities`.
- [ ] **Step 2: Failing narrow tests:** with `payloadKeys = [status]`, each record's decoded value is exactly `{"status": …}` when the payload is a JSON object (a JSON `null` stays a present null; a missing key stays missing); for payloads that are an array, a scalar, invalid UTF-8 or empty, the record keeps the full raw value, so `EntityRecordAdapter` yields the same dims as with `FULL` (`@MethodSource` over the five payloads, comparing the adapted events of narrow and full loads).
- [ ] **Step 3:** `mvn -q -pl joxette-service test -Dtest=StreamSequenceLoaderBatchTest` → FAIL.
- [ ] **Step 4: Implement.** Page = two statements on `solQueryExecutor`: ids (`SELECT DISTINCT entity_id … WHERE <window/types> AND entity_id > ? ORDER BY entity_id LIMIT pageSize + 1`), then rows `WHERE entity_id IN (…) AND bucket IN (…)` (buckets of those ids) with `QUALIFY row_number() OVER (PARTITION BY entity_id, topic, kafka_partition::BIGINT, kafka_offset ORDER BY recorded_at DESC) = 1`, `ORDER BY entity_id, kafka_timestamp, recorded_at, topic, kafka_partition, kafka_offset`. Narrow payload columns: `json_extract(TRY(decode(kafka_value))::JSON, [<'$."key"' per payload key>])` and `CASE WHEN json_type(TRY(decode(kafka_value))::JSON) = 'OBJECT' THEN NULL ELSE kafka_value END`; Java rebuilds a JSON object from the non-NULL picks (SQL NULL = key missing) or keeps the raw value. Bean: `new StreamQueryExecutor(streamsDuckDbConnection, Duration.ofSeconds(30), 2)` named `solQueryExecutor`.
- [ ] **Step 5:** Run `StreamSequenceLoaderBatchTest` and `StreamSequenceLoaderTest` → PASS. **Step 6:** Commit `feat(streams): batched, narrow sequence pages`.

### Task 5: `ix_` dims from the index or the extractor

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/streams/IndexFieldColumns.java` (SQL fragments + row → dims)
- Modify: `StreamSequenceLoader.java`
- Test: `joxette-service/src/test/java/com/joxette/streams/SolIndexFieldExactnessTest.java`

**Interfaces:**
- Consumes: `SolFieldPlan.ixByTopic`; `StampRegistry.current()` (`variantTables()`), `IndexCompatibility.fieldStamps(snapshot, topic, field)`; `FieldExtractor.extract(IndexedFieldConfig, KafkaMessage, ParsedValue)`; `JoxetteProperties.Index` read switch (`read-enabled`).
- Produces: `LoadedSequence.ixDims` filled for plans with `ix_` names.

- [ ] **Step 1: Failing exactness test** (pattern of `MetadataIndexReadExactnessTest`): one entity table, two topics; fields `sportId` (value, long, `$.fixture.sportId`) on A, `region` (header, string) on A and B; rows: compatible stamp; older stamp without the field; stamp with `skipped`; NULL `metadata`; a value where extraction gives an issue. Assert, `@ParameterizedTest` over reads on / reads off / table without VARIANT metadata, that each record's `ix_sportId`/`ix_region` equals `FieldExtractor.extract(...)` on that row (absent when `skipped()` or `absent`), and that the three runs agree.
- [ ] **Step 2:** `mvn -q -pl joxette-service test -Dtest=SolIndexFieldExactnessTest` → FAIL.
- [ ] **Step 3: Implement.** Per query: `arm_i` = `(metadata IS NOT NULL AND metadata.skipped IS NULL AND (topic = ? AND metadata.stamp::VARCHAR IN (…) OR …))`, the stamp list per topic being the intersection of `fieldStamps` over that topic's referenced fields; `FALSE` when reads are off or the table isn't in `variantTables()`. Columns: per field `CASE WHEN arm_i THEN metadata.fields."<name>" END` cast to the field's type so Java gets the same class `FieldExtractor` returns; plus key, headers and `kafka_value` only `WHEN NOT arm_i` (with a full-payload plan the value is already there). Java: arm I → cast values; else build the `KafkaMessage` the way ingest does and run `FieldExtractor`.
- [ ] **Step 4:** Run → PASS; rerun `StreamSequenceLoaderBatchTest`. **Step 5:** Commit `feat(streams): ix_ fields from the index, exact`.

### Task 6: Paged, cached preview in `SolMatchService`

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/streams/SequencePageCache.java` (`@Component`, Caffeine)
- Modify: `joxette-service/src/main/java/com/joxette/replay/SolMatchService.java`, `CassetteController.java` (sol-examples)
- Test: `joxette-service/src/test/java/com/joxette/replay/SolMatchServiceBatchTest.java` (move mocks to `loadPage`/`loadEntities`), `.../streams/SequencePageCacheTest.java`

**Interfaces:**
- Consumes: Tasks 1, 3, 4, 5.
- Produces:
  - `SequencePageCache.page(PageKey key, Supplier<SequencePage> load)` with `public record PageKey(String entityType, Instant from, Instant to, List<String> messageTypes, String planKey, long snapshotId, String afterEntityId)`; and `long entityTotal(TotalKey key, LongSupplier count)` with `TotalKey(entityType, from, to, messageTypes, snapshotId)`. Bounded by weight (estimated bytes: sum of value lengths + 200 per record), max 256 MB, `expireAfterAccess` 10 min.
  - `SolBatchResult` gains `long entityTotal` (last component).
  - `matchAcrossEntities` signature unchanged; it walks pages of 100 through the cache until `maxSequences` entities are scanned, then, for the chosen example entities only, `loadEntities(…, forReplay plan)` and builds examples from those full records.

- [ ] **Step 1: Failing tests:** `maxSequences` 250 → three page loads, `totalSequences` 250; the same request again → no loader call; `maxSequences` 200 after a 100 request → exactly one new page load (`afterEntityId` = last id of page 1); a different `snapshotId` → reload; a query edit that keeps the refs → no reload, one that adds `ix_sportId` → reload; examples carry full values (`recorded[*]` from the full load) while counts come from the narrow pages; `entityTotal` from `countEntities`; matched-first order of examples unchanged (existing test `matchedSequencesFillTheExamplesBeforeUnmatchedOnes` still passes). `SequencePageCacheTest`: weight eviction and expiry with a fake ticker.
- [ ] **Step 2:** `mvn -q -pl joxette-service test -Dtest=SolMatchServiceBatchTest` → FAIL.
- [ ] **Step 3:** Implement; controller keeps the 5000 cap.
- [ ] **Step 4:** Run `SolMatchServiceBatchTest`, `SequencePageCacheTest` → PASS.
- [ ] **Step 5:** Update the `sol-examples` row in `CLAUDE.md` and the editor section of `docs/stream-timeline.md` (pages of 100, `entityTotal`, cache by snapshot). Commit `feat(streams): paged, cached SOL preview`.

### Task 7: Replay sees the same `ix_` fields

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/streams/replay/StreamReplayService.java` (both `loader.load` calls)
- Test: `joxette-service/src/test/java/com/joxette/streams/replay/StreamReplayServiceTest.java` (or the existing replay test class that covers SOL filtering)

**Interfaces:**
- Consumes: `SolFieldPlan.forReplay`, `StreamSequenceLoader.loadEntities`, `EntityRecordAdapter.toSequence(id, records, ixDims)`.

- [ ] **Step 1: Failing test:** a stream whose SOL is `match A(a) \n filter any(SEQ.ix_sportId == 1)` replays only the entity whose events carry `sportId` 1, and the preview (`matchAcrossEntities`) reports the same entity as matched.
- [ ] **Step 2:** Run the test class → FAIL. **Step 3:** Load through `loadEntities(type, List.of(id), options, SolFieldPlan.forReplay(refs, fields))` and adapt with the `ixDims`. **Step 4:** PASS, plus `StreamReplayServiceTest` suites already present. **Step 5:** Commit `feat(streams): replay reads ix_ fields like the preview`.

### Task 8: Index fields for autocomplete (API)

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/replay/CassetteController.java`
- Test: the controller test class that covers `/entities/{entityType}/fields`

**Interfaces:**
- Produces: `GET /v1/cassettes/entities/{entityType}/sol-fields` → `200 {"indexFields": [SolIndexField…]}` (Task 3 record); unknown entity type → `404` as the neighbouring endpoints; no `X-API-Key` (a read).

- [ ] **Step 1: Failing MockMvc test:** two topics, one field each → two entries with `name` `ix_…`, `type`, `source`, `expression`, `topics`; empty list when no fields; `404` for an unknown type.
- [ ] **Step 2:** FAIL. **Step 3:** Implement (with `@Operation` docs like its neighbours). **Step 4:** PASS. **Step 5:** Add the row to the entity-cassette table in `CLAUDE.md`. Commit `feat(api): SOL index fields of an entity type`.

### Task 9: Editor: paging footer and `ix_` completion (UI)

**Files:**
- Modify: `ui/src/api/client.ts` (`getEntitySolFields`), `ui/src/api/client` types (`SolBatchResult.entityTotal`, `SolIndexField`)
- Modify: `ui/src/components/SolEditor.tsx`, `ui/src/components/sol-language.ts` (completion)
- Modify: `ui/src/components/sol-editor/StreamEditor.tsx` (drop `SCAN_SIZES` select; `scan` state starts at 100, resets to 100 when entity type, window or message types change), `ui/src/components/sol-editor/PreviewFooter.tsx`
- Test: `sol-language.test.ts`, `PreviewFooter.test.tsx`, `StreamEditor.test.tsx`

**Interfaces:**
- Consumes: Task 6 `entityTotal`; Task 8 endpoint.
- Produces: `SolEditor` prop `indexFields?: SolIndexField[]`; `makeCompletionProvider(messageTypes, fieldPaths, indexFields = [])`.

- [ ] **Step 1: Failing tests:**
  - completion after `A.` offers `ix_marketSetFixtureId` with `type: 'property'` and `detail: 'indexed long · $.marketSet.fixtureId'`, boost above bare field paths; it is also offered without a dot prefix.
  - footer: `{totalSequences: 100, entityTotal: 5364, matchedSequences: 24}` renders `100 of 5364 entities · 24 matched (would replay) · …` and a button `Load next 100`; clicking calls `onLoadMore`; disabled (with `title` "All entities loaded") when `totalSequences >= entityTotal`, and while pending.
  - editor: clicking `Load next 100` sends `maxSequences: 200`; changing the message types sends `maxSequences: 100` again.
- [ ] **Step 2:** `pnpm vitest run src/components/sol-language.test.ts src/components/sol-editor` → FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** `pnpm tsc --noEmit -p .` clean; `pnpm vitest run src/components/sol-editor src/components/stream src/components/sol-language.test.ts` → PASS; `pnpm playwright test` (the stream editor e2e) → PASS after updating its mocked `sol-examples` body with `entityTotal`.
- [ ] **Step 5:** Commit `feat(ui): load next 100 and ix_ completion in the stream editor`.

### Task 10: Docs and a measured run

**Files:**
- Modify: `docs/sol-specification.md` (new "Index fields" subsection: `ix_<name>`, precedence, absent when undefined, exactness), `docs/metadata-index.md` (readers list: SOL preview/replay), `docs/superpowers/plans/2026-12-21-sol-replay-streams-followups.md` (gap 1: done, with the numbers), `docs/benchmarks/2026-12-21-sol-preview-loading.md` (new)

- [ ] **Step 1:** With the local profile and `joxette-rustfs` running, time `POST /v1/cassettes/entities/fixture/sol-examples` for the query `match Cov(coverage) >> Mid()* >> Fix(fixture)\nfilter MATCHED` at `maxSequences` 100, 200 (after 100), 500, cold and warm; and one query using `ix_marketSetFixtureId`. Expected: warm 100 < 1 s, 200-after-100 loads one page.
- [ ] **Step 2:** Write the benchmark doc (environment, numbers, before/after) and the doc updates.
- [ ] **Step 3:** Commit `docs: SOL index fields and preview loading`.

## Not in this plan

- The pattern prefilter (design "Prefilter", optional step 3): deferred; it helps the replay's session scan more than the preview.
- Shuffle / random sampling: later (design "Paging").
