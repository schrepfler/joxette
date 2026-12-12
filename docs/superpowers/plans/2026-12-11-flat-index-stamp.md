# Flat `ix_stamp` Column and Per-Query Index Routing Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make metadata-index reads pay off. General cassette tables get a flat `ix_stamp VARCHAR` column, so an index read can tell usable rows from the rest without touching the `metadata` VARIANT. Only density and values (and with them the filter-chip value lists) use the index; events and entity filters keep today's path.

**Architecture:**
- **Write.** The general writer fills `ix_stamp` in the same INSERT as the row. It holds the row's stamp when the row has metadata and nothing in it was skipped; otherwise it is NULL. Every statement that NULLs a general row's `metadata` also NULLs `ix_stamp`.
- **Read.** Arm I/F for general tables is decided on `g.ix_stamp`. Entity tables keep the `metadata.stamp` predicates. Members are still read from `metadata.fields`.
- **Routing.** `IndexReadResolver` no longer arms events. Density and values no longer read `metadata.entities` for entity filters, so entity filters keep the bucket-pruned entity-table probes.
- **Density lane cut-off (Task 8, independent of the index).** Each density chunk ranks its own top 50 lanes, so a lane near the cut-off can be a lane in one chunk and part of `other` in the next (a false gap at the chunk boundary, and a total that is too low). A new `keep=` parameter lets the browser make every chunk of a view split lanes the same way.
- **Where request time goes (Task 9, independent of the index).** An optional `Server-Timing` header on timeline responses splits server time into pool wait, query, response building and JSON. Browser devtools then show it next to the request's total, which settles whether transport (the WebSocket idea) is worth pursuing. It replaces Task 10 of the benchmark plan; that plan's HTTP pass (its Task 11) stays deferred.
- **Cancel abandoned timeline queries (Task 10, independent of the index).** Today a timeline query keeps its pool thread (one of 8) until it finishes or hits the 10 s timeout, even after the browser has aborted the request (pan, zoom, unmount). On 2026-12-12 the local service showed 17 density requests finishing after the client had gone (4.6 s on average) and several 503s from the queue. A sync servlet does not notice a closed connection until it writes, so the browser tells the server: each timeline request carries an id (`requestId`), and aborting it posts a cancel for that id.

**Tech Stack:** Java 25, Spring Boot 4, DuckDB 2.0 + DuckLake, JUnit 5, Testcontainers (rustfs) for the benchmark.

**Spec:** the benchmark design `docs/superpowers/specs/2026-12-11-index-read-benchmark-design.md` (layout L2, §6.1; decision rules, §9). The results that decided this plan are in `docs/benchmarks/2026-12-11-index-read-cost.md`. The read-path contract (arms, exactness, stamps) is `docs/metadata-index.md`.

**Branch:** `flat-index-stamp`, created from `index-read-benchmark` (it reuses that branch's `IndexArmPredicates`/`ArmSql` seam, the writer seams and the benchmark harness). Tasks 10–12 of the benchmark plan stay deferred.

## Benchmark findings this plan acts on

The run measured S1 (1M messages over 1 day, fixture-shaped), on local rustfs with no added latency (P0), fresh state. It was stopped after L0 (no index), L1 (today's VARIANT index) and about 75 % of L2 (flat `ix_stamp`). Not measured: L2P, L3, the compacted state, P1/P2. The ratios below are warm medians against L0; the P1 column is an estimate (cold time + 20 ms × requests), not a measurement.

| Query kind (filtered) | L1 | L2 | L2, P1 estimate |
|---|---|---|---|
| density | ×0.56, 106 % bytes | ×0.22, 0.9 % bytes | ×0.04 |
| values | ×0.35, 20 % bytes | ×0.19, 0.9 % bytes | ×0.05 |
| events, first page | ×1.06, 200 % bytes | ×0.99, 100 % bytes | ×1.01 |

- **Entity filters through the index are 2–22× slower on density** (L1 and L2). L0 answers them from the bucket-pruned entity table in about 15 ms. Hence: entity filters keep the entity tables.
- **Events don't benefit.** Matching rows are spread across every row group, so every `kafka_value` chunk is read anyway. L1 also reads the metadata twice (200 % bytes). Hence: events keep the decode path.
- **Unfiltered values are ×0.2 on L2:** the value list comes from the member, not from decoding JSON.
- **Unfiltered density and events were 11–20 % slower on L2 at about the same bytes.** Cause unknown. Task 6 re-measures this before reads can default on (spec §9: no unfiltered query may be more than 10 % slower).
- **L4 (Parquet bloom filters) is not an option.** DuckLake writes the filters but does not use them to skip row groups, and shredded VARIANT INT64 leaves get none.

## Global Constraints

- JDK 25 via `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal`; `mvn` (no mvnw); run one test class at a time: `cd joxette-service && mvn -q test -Dtest=<Class>`. Benchmark tests are `@Tag("benchmark")` and run with `-Pbench`.
- Index results must never depend on the index: every row lands in exactly one arm, and `MetadataIndexReadExactnessTest` stays green.
- Column name exactly `ix_stamp`, type `VARCHAR`, placed right after `metadata` in the general DDL. No column on entity tables.
- `ix_stamp` = the stored metadata's stamp when the row's metadata is non-NULL and `issues()` is empty; otherwise NULL (index off, NULL-metadata retry, skipped fields).
- Switches unchanged: `joxette.index.enabled` (writes) and `joxette.index.read-enabled` (reads, default false unless Task 7's gate passes).
- No backfill of rows written before this change: they have `ix_stamp` NULL and are decoded through arm F.
- Tests use Awaitility (never `Thread.sleep`); prefer `@ParameterizedTest`.
- Benchmark data only under `target/bench-data/`; never commit data, `target/`, `.superpowers/`, `application-local.yml`.
- Commit trailers exactly:
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`
  `Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4`

## Review Focus

1. **Rows indexed before the upgrade** (metadata set, `ix_stamp` NULL) must be answered exactly, through arm F. Test: Task 4, `preUpgradeRowsAreDecoded`.
2. **Rows whose metadata a GDPR delete, retention or truncate NULLed** must not stay in arm I with NULL members. Test: Task 3, scrub cases, plus an exactness case after a GDPR delete.
3. **A general table without `ix_stamp`** (failed migration, or an older lake snapshot restored) must make the request decode, not fail with a binder error. Test: Task 5, `tableWithoutIxStampReadsNothingFromTheIndex`.
4. **Sources that mix general and entity tables** (entity lanes, `entity=`/`entityType=` sources): entity tables keep the `metadata.stamp` arms. Test: Task 4, `entityTablesKeepMetadataArms`.
5. **Topics with index writes off** write `ix_stamp` NULL and read exactly as today. Test: Task 2, `indexOffWritesNull`.
6. **Sources with more than 50 lane values** (lanes by a value field, key, matcher label, or partition on wide topics): a lane must not show a gap at a chunk boundary while its events sit in `other`, and the browser must not refetch in a loop. Tests: Task 8, `keptLanesWinOverBusierOnes` and `refetchesOnceWithKeepWhenAChunkFolds`.
7. **`Server-Timing` off** (the default) must leave timeline responses byte-identical and on the same code path; **on**, a failing or timed-out request still returns its ProblemDetail, and NDJSON/SSE streams are untouched. Tests: Task 9, `flagOffIsUnchanged` and `errorsKeepTheirBody`.
8. **Cancel races** (the cancel arrives before the request registered, while it waits for a pool thread, after it finished, or twice) must never cancel another request, leak a registry entry, or turn a finished response into an error. Tests: Task 10, `cancelBeforeStartSkipsTheStatement`, `lateCancelIsANoOp`, `registryIsEmptyAfterEveryOutcome`.

---

### Task 1: `ix_stamp` in the general table schema

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/db/SchemaManager.java` (`generalCassetteDdl`, `migrateGeneralCassetteTables` ~1120)
- Modify: `joxette-service/src/main/java/com/joxette/index/StampRegistry.java` (`Snapshot`), `joxette-service/src/main/java/com/joxette/timeline/StampRegistryLoader.java`
- Test: the existing SchemaManager test class for general tables (find it with `grep -l generalCassetteDdl src/test`), `StampRegistryLoader`'s test

**Interfaces:**
- Produces: `SchemaManager.IX_STAMP_COLUMN = "ix_stamp"` (public static final String); `StampRegistry.Snapshot.ixStampTables()` → `Set<String>`, the bare table names whose columns include `ix_stamp`, loaded alongside `variantTables`. Existing constructors default it to `Set.of()`.

- [ ] **Step 1: Write failing tests.**
  - `newGeneralTableHasIxStampAfterMetadata`: create a general table and read `duckdb_columns()`. `ix_stamp` has type VARCHAR, and its position is metadata's + 1.
  - `migrationAddsIxStampToExistingGeneralTables`: create a general table with the pre-change DDL (DDL minus the column), run initialize, and the column exists. Running it twice does not fail.
  - `entityTablesGetNoIxStamp`.
  - Loader: `snapshotListsTablesWithIxStamp`, for one general table with the column and one created without it.
- [ ] **Step 2: Run them and check they fail.**
- [ ] **Step 3: Implement.**
  - Add `ix_stamp VARCHAR` after `metadata` in `generalCassetteDdl`, for any flex type.
  - In `migrateGeneralCassetteTables`, run `ALTER TABLE … ADD COLUMN IF NOT EXISTS ix_stamp VARCHAR` in the same try as `message_type`.
  - Have the loader read the column list from `duckdb_columns()` in the same query or pass as `variantTables`.
- [ ] **Step 4: Run the tests and check they pass.** Also run `StreamSqlGoldenTest` and `CassetteBatchWriterTest`; they must still pass.
- [ ] **Step 5: Commit:** "Schema: ix_stamp column on general cassette tables".

### Task 2: The writer fills `ix_stamp`

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/recording/CassetteBatchWriter.java` (the `ExtraColumn` seam ~52–100, INSERT building ~180–230)
- Modify: `joxette-service/src/test/java/com/joxette/recording/BenchWriterAccess.java` (drop the extra-column parameters; keep `AroundInsert` for L3)
- Test: `joxette-service/src/test/java/com/joxette/recording/CassetteBatchWriterTest.java`, `CassetteBatchWriterMetadataFallbackTest.java`

**Interfaces:**
- Consumes: `SchemaManager.IX_STAMP_COLUMN`.
- Produces: `static String CassetteBatchWriter.ixStampOf(IndexedMetadata stored)`, which returns `stored.stamp()` when `stored != null && stored.issues().isEmpty()`, else null. The `ExtraColumn` record and its constructor are removed; the INSERT always lists `ix_stamp`.

- [ ] **Step 1: Write failing tests**, one `@ParameterizedTest` over the stored metadata cases:
  - `indexedRowWritesItsStamp`: `ix_stamp` = stamp.
  - `skippedFieldsWriteNull`.
  - `indexOffWritesNull`: metadata NULL.
  - `nullMetadataRetryWritesNull`: the `MetadataFallbackTest` path.
- [ ] **Step 2: Run and check they fail.**
- [ ] **Step 3: Implement.** Bind `ix_stamp` as one more VARCHAR in the same VALUES row; the NULL-metadata retry binds NULL.
- [ ] **Step 4: Run** `CassetteBatchWriterTest`, `CassetteBatchWriterMetadataFallbackTest`, `EntityCassetteBatchWriterTest` and `MetadataIndexReadExactnessTest`.
- [ ] **Step 5: Commit:** "Writer: ix_stamp in the general INSERT".

### Task 3: Scrubs clear `ix_stamp` with `metadata`

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/index/EntityIndexScrubService.java` (~239, ~254), `joxette-service/src/main/java/com/joxette/compaction/RetentionService.java` (~610), and every other statement that sets a general table's `metadata = NULL` (`grep -rn "metadata = NULL" src/main` — exclude comments)
- Test: the existing scrub/retention test classes for those statements; `MetadataIndexReadExactnessTest`

- [ ] **Step 1: Write failing tests.**
  - For each scrub (GDPR delete, entity truncate, entity-type delete, entity retention), `scrubClearsIxStamp`: the scrubbed rows have `ix_stamp` NULL, and unscrubbed rows keep theirs.
  - `exactAfterGdprDelete` in `MetadataIndexReadExactnessTest`: answers with reads on equal reads off after a GDPR delete.
- [ ] **Step 2: Run and check they fail.**
- [ ] **Step 3: Implement.** Change each statement to `SET metadata = NULL, ix_stamp = NULL`. Only general tables have the column.
- [ ] **Step 4: Run** the touched test classes.
- [ ] **Step 5: Commit:** "Scrubs: clear ix_stamp with metadata".

### Task 4: `ix_stamp` arm predicates in production SQL

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/timeline/IndexArmPredicates.java`, `joxette-service/src/main/java/com/joxette/timeline/StreamSql.java` (`armCondition`/`armF` ~681–687, `select` ~505–540, entity-lane arm F ~489, default predicates ~39–59 and ~1031)
- Modify (test tree): `joxette-service/src/test/java/com/joxette/bench/query/LookupRestriction.java` and any other `IndexArmPredicates` implementation, for the new signature. Delete `bench/query/IxStampPredicates.java`.
- Test: `StreamSqlGoldenTest` (pin to METADATA), new `StreamSqlIxStampTest`, `MetadataIndexReadExactnessTest`

**Interfaces:**
- Produces:
  - `IndexArmPredicates.armI(ArmSql s, List<String> stamps, String topic)` and `armF(ArmSql s, List<String> stamps, String topic)`. `topic` is the general table's literal topic, null for an entity table or a statement with no table. This replaces the two-argument forms; StreamSql passes the `topic` it already has in `select`, and null at the entity-lane arm F.
  - `IndexArmPredicates.IX_STAMP`. With topic ≠ null it writes `(g.ix_stamp IN (?, …))` and ` AND (g.ix_stamp NOT IN (?, …) OR g.ix_stamp IS NULL)`, each stamp bound as `CAST(? AS VARCHAR)`. With topic = null it delegates to `METADATA`.
  - `new StreamSql()` uses `IX_STAMP`. `StreamSql.withArmPredicates(METADATA)` still gives today's text.

- [ ] **Step 1: Write failing tests.**
  - `StreamSqlGoldenTest`: build with `withArmPredicates(true, IndexArmPredicates.METADATA)`; all 289 hashes unchanged.
  - `StreamSqlIxStampTest`, `@ParameterizedTest` over density, values and events with an active read on a topics source:
    - Arm I contains `g.ix_stamp IN (` and arm F contains `g.ix_stamp NOT IN (` … `OR g.ix_stamp IS NULL`.
    - Neither contains `metadata.stamp`.
    - Parameter count equals the METADATA build's.
  - `entityTablesKeepMetadataArms`: an `entity=`/`entityType=` source still produces `metadata.stamp`.
  - `preUpgradeRowsAreDecoded` in `MetadataIndexReadExactnessTest`: rows with metadata and `ix_stamp` set to NULL by an UPDATE give the same answers with reads on as off.
- [ ] **Step 2: Run and check they fail.**
- [ ] **Step 3: Implement.** Pass `topic` through `armCondition`/`armF`; leave `baseRestriction` as it is (L3 uses it).
- [ ] **Step 4: Run** `StreamSqlGoldenTest`, `StreamSqlIxStampTest`, `StreamSqlArmPredicatesTest`, `StreamSqlIndexArmsTest`, `StreamSqlIndexEntityTest`, `StreamSqlIndexLanesTest`, `StreamSqlMatcherTest`, `MetadataIndexReadExactnessTest`, and under `-Pbench`, `CaseRunnerTest`.
- [ ] **Step 5: Commit:** "Timeline: arms on ix_stamp for general tables".

### Task 5: Route the index per query kind

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/timeline/IndexReadResolver.java` (`density`, `values`, `events`, and the table gate next to the `variantTables` check)
- Test: `IndexReadResolverTest`, `IndexReadResolverMatcherTest`, `MetadataIndexReadExactnessTest`

**Interfaces:**
- Consumes: `StampRegistry.Snapshot.ixStampTables()`.
- Produces:
  - `density` and `values` pass no entity types to `resolve`. Entity hide/only filters then use the entity-table probes.
  - `events` returns a read with no stamps and no members, keeping `withMetadata` (attribution) and the matcher map.
  - Every resolver method returns `IndexRead.NONE` (attribution and matchers as today) when a general table of the source is missing from `ixStampTables`.

- [ ] **Step 1: Write failing tests.**
  - `densityEntityFilterIsNotIndexed` and `valuesEntityFilterIsNotIndexed`: `entityTypes()` is empty and json substitution is unchanged.
  - `eventsAreNeverArmed`: `stamps()` and `members()` are empty and `withMetadata()` is unchanged, for lanes/colour/only on indexed paths and for `find=json:`.
  - `tableWithoutIxStampReadsNothingFromTheIndex`.
  - Matcher dimensions are still served on events (`IndexReadResolverMatcherTest` unchanged).
- [ ] **Step 2: Run and check they fail.**
- [ ] **Step 3: Implement.** Update the class javadoc's bullet list to match.
- [ ] **Step 4: Run** `IndexReadResolverTest`, `IndexReadResolverMatcherTest`, `MetadataIndexReadExactnessTest`, and the stream timeline controller tests that use reads on (`grep -l read-enabled src/test`).
- [ ] **Step 5: Commit:** "Timeline: index reads for density and values only".

### Task 6: Benchmark on the production layout, and the routing check

**Files:**
- Modify (test tree): `bench/lake/LakeBuilder.java`, `bench/lake/BuiltLake.java`, `bench/lake/Layout.java` (as needed), `bench/IndexReadBenchmark.java` (`BUILT`, `Matrix.of`), `bench/query/QueryFactory.java`
- Delete: `bench/lake/IxStampWriter.java`
- Test: `LakeBuilderTest`, `PrototypeLayoutsTest`, `CaseRunnerTest` (all `-Pbench`)

**Interfaces:**
- Produces:
  - The production writer's lake serves L0 (reads off), L1 (`withArmPredicates(METADATA)` and today's routing) and L2 (production `StreamSql` and resolver).
  - `BUILT` becomes `List.of(Layout.L3, Layout.L1)`, with L1's lake also serving L2 and L2P.
  - New `bench.mode=routing` matrix:
    - layouts L0, L1, L2;
    - all query kinds;
    - filters NONE, ONLY_ENTITY RARE, ONLY_STRING RARE, HIDE_STRING RARE;
    - windows H6, D7.
    In this mode only the L1 lake is built.
- [ ] **Step 1: Update the bench tests for the single lake.** `PrototypeLayoutsTest`: L2 on the shared lake gives L0's answers.
- [ ] **Step 2: Run them under `-Pbench`;** they pass.
- [ ] **Step 3: Run the check.** First check `df -h` shows at least 20 GB free; if not, stop and report. Then:
  `mvn -pl joxette-service -Pbench test -Dtest=IndexReadBenchmark -Dbench.tier=S1 -Dbench.profiles=P0 -Dbench.mode=routing -Dbench.seed=$(git rev-parse --show-toplevel)/target/bench-data/fixture-seed.ndjson` (the seed exported in the benchmark plan's Task 3; if it is missing, re-export it with `BenchTools` first)
  Record in the task report, for each query kind:
  - L2's median warm ratio to L0, unfiltered and filtered;
  - L2 against L1 for entity-filtered density.
- [ ] **Step 4: Commit** the code (not the results): "Bench: production ix_stamp layout, routing mode".

### Task 7: Docs, and the read default

**Files:**
- Modify: `docs/metadata-index.md` (read path: the `ix_stamp` arms, the per-query routing, no backfill; replace the "not yet a read-cost win" and C10 follow-up text with a link to `docs/benchmarks/2026-12-11-index-read-cost.md` and Task 6's numbers), `CLAUDE.md` (Metadata Index paragraph and the general table DDL), `docs/benchmarks/2026-12-11-index-read-cost.md` (append Task 6's results as "Routing check"), `joxette-service/src/main/resources/application.yml` and `JoxetteProperties.Index` (only if the gate passes)

- [ ] **Step 1: Apply the gate to Task 6's numbers** (spec §9 on P0, the only profile measured).
  - Pass:
    - every unfiltered L2 query kind is at most ×1.10 of L0;
    - filtered density and values are at least 30 % faster;
    - no filtered events case is slower than ×1.10.
  - On a pass, set `joxette.index.read-enabled` to default true in `JoxetteProperties.Index` and `application.yml`, and say so in the docs.
  - On a fail, leave it false and write the failing numbers into the docs.
- [ ] **Step 2: Update the docs.**
- [ ] **Step 3: Run** `JoxettePropertiesIndexTest`, plus the controller/config tests that read the default.
- [ ] **Step 4: Commit:** "Docs: flat ix_stamp read path, benchmark results".

### Task 8: Density `keep=`, so every chunk of a view cuts lanes the same way

Independent of Tasks 1–7 (it touches the density statement's ranking, not its arms); it can run any time after Task 4.

**The defect.** `/density` ranks lanes by their total inside the requested window, and the browser requests a view as several 500-bucket chunks. `mergeDensity` (`ui/src/hooks/useStreamData.ts`) unions the chunks' lanes, so a lane ranked about 50th can be a lane in one chunk and folded into `other` in another: the lane shows a gap over that chunk and its total is low. Only sources with more than 50 lane values in a chunk are affected.

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/timeline/StreamQuery.java` (`keep`, parsed and validated like `pinned`), `StreamSql.java` (`density`: the `ranked`/`kept` CTEs), `StreamTimelineController.java` (the `keep` request param on `/density`, with its OpenAPI description), `StreamLimits.java` (if a constant is needed)
- Modify: `ui/src/api/streamTimeline.ts` (`keep` on the density call and in the density query id), `ui/src/hooks/useStreamData.ts` (the keep set and the refetch)
- Modify: `docs/stream-timeline.md` (`/density` row and the param list), `docs/openapi.json` (regenerate the way `SpringDocIT` expects)
- Test: `StreamQueryTest`, `StreamSqlTest`, `StreamServiceTest`, `StreamTimelineControllerTest`, `SpringDocIT`, `ui/src/hooks/useStreamData.test.tsx`, `ui/src/api/streamTimeline.test.ts`

**Interfaces:**
- Produces:
  - `GET /v1/timeline/density?keep=<value>` (repeatable; `/density` only). Same per-value checks as `pinned` (non-null, at most `StreamLimits.MAX_LANE_VALUE_CHARS`). Distinct `pinned` ∪ `keep` at most `StreamLimits.MAX_LANES` (50), else 400 on field `keep`.
  - `StreamQuery.keep(): List<String>` (copied, never null; the existing constructors and `of(...)` overloads pass `List.of()`).
  - Ranking: pinned lanes first (taking a slot even with no events, as today); then kept lanes **that have events in the window**; then the rest by `total DESC, lane`. A kept lane with no events takes no slot and is not returned. The response shape is unchanged (`DensityLane.pinned` stays false for kept lanes).
  - Browser: a per-(density query id, step) keep set. When no chunk of the view has returned `other`, no `keep` is sent (requests and cache keys as today). When a loaded chunk of the view returns a non-null `other`, the keep set becomes the lanes shown after `capLanes`, minus pinned ones, from the merged chunks, and every chunk of the view is refetched once with it; chunks loaded later (pans) use the same set. The set is not recomputed from the refetched results; it resets when the query or step changes. The keep values are part of the density cache key (sorted).

- [ ] **Step 1: Write failing server tests.**
  - `StreamQueryTest`: `keep` round-trips; null value, over-long value and `pinned` + `keep` > 50 are 400 on `keep` (`@ParameterizedTest`).
  - `StreamSqlTest`/`StreamServiceTest` (DuckLake, 60 lane values): `keptLanesWinOverBusierOnes` (a kept lane ranked 55th is returned as a lane, the 50th busiest folds into `other`); `keptLaneWithoutEventsTakesNoSlot` (50 lanes still returned); `pinnedStillTakeSlotsWithKeep`; without `keep` the statement and answers equal today's (`StreamSqlGoldenTest` unchanged).
  - `StreamTimelineControllerTest`: `keep` reaches the query; `keep` on `/events` is ignored like `pinned`.
- [ ] **Step 2: Run and check they fail.**
- [ ] **Step 3: Implement the server side.** In `density`, add an `is_kept` column to `totals` (bound `CAST(? AS VARCHAR)` list, like `is_pinned`) and order the non-pinned partition by `is_kept DESC, total DESC, lane`. Kept lanes only exist in `totals` when they have events, which gives "no slot without events".
- [ ] **Step 4: Run** the four server classes, `StreamSqlGoldenTest`, `StreamSqlIndexLanesTest`, then `SpringDocIT` after regenerating `docs/openapi.json`.
- [ ] **Step 5: Write failing UI tests** (`useStreamData.test.tsx`, mocked API, 60 lane values over two chunks where lane `L` is 48th in chunk A and 53rd in chunk B):
  - `refetchesOnceWithKeepWhenAChunkFolds`: after both chunks load, each chunk is requested once more with `keep` containing `L`, and no further density requests follow.
  - `laneHasNoGapAfterKeep`: `L` has buckets in both chunks and its total is the sum.
  - `noKeepWithoutOther`: a source with ≤ 50 values sends no `keep`, one request per chunk.
  - `panUsesTheSameKeep` and `stepChangeResetsKeep`.
  - `streamTimeline.test.ts`: `keep` appears in the density URL and the density query id, sorted; never in `/events`.
- [ ] **Step 6: Run and check they fail:** `cd ui && pnpm vitest run src/hooks/useStreamData.test.tsx src/api/streamTimeline.test.ts`.
- [ ] **Step 7: Implement the UI side** per the Interfaces block. Keep showing the first pass's density until the refetched chunks answer (the same rule as a step change, P3), so the lanes don't flicker.
- [ ] **Step 8: Run** the two UI test files, then `cd ui && pnpm vitest run src/components/stream` and `pnpm tsc --noEmit`.
- [ ] **Step 9: Update `docs/stream-timeline.md`:** the `/density` row (lanes: pinned, then kept lanes with events, then by count) and a `keep` entry next to `pinned`, saying why the UI sends it.
- [ ] **Step 10: Commit:** "Timeline: density keep= so chunks cut lanes the same way".

### Task 9: `Server-Timing` on timeline responses

Independent of Tasks 1–8; it can run first. It answers the open question from the benchmark spec (§1, goal 3; §9 "Transport"): is HTTP transport a meaningful part of a timeline request, or is it the query and JSON work? The SQL-only run says queries that decode values take 0.3–1.6 s warm and 4–6 s cold, so transport is probably small, but that was never measured. This header lets anyone read the split in browser devtools (Network → a request → Timing) on real data, with no benchmark run. Browser-side queueing (devtools "Queueing"/"Stalled", e.g. the 6-connection limit of HTTP/1.1) shows there too, apart from the server's numbers.

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/config/JoxetteProperties.java` (`timeline.serverTiming`, `boolean`, default `false`; property `joxette.timeline.server-timing`)
- Modify: `joxette-service/src/main/java/com/joxette/timeline/StreamQueryExecutor.java` (report pool wait and on-thread time per query to an optional recorder), `StreamService.java` (density, values, events, range, fields, header-keys: open and close a timing scope), `StreamTimelineController.java` (write the header; serialize the body itself only when the flag is on)
- Create: `joxette-service/src/main/java/com/joxette/timeline/RequestTiming.java`
- Modify: `docs/stream-timeline.md` (one paragraph: what each metric covers, how to switch it on, how to read it in devtools), `joxette-service/src/main/resources/application.yml` (commented default), `CLAUDE.md` (one clause in the stream timeline paragraph)
- Test: `joxette-service/src/test/java/com/joxette/timeline/StreamTimelineServerTimingTest.java`, `RequestTimingTest.java`

**Interfaces:**
- Produces:
  - Header `Server-Timing: wait;dur=<ms>, query;dur=<ms>, build;dur=<ms>, serialize;dur=<ms>` (milliseconds, one decimal) on JSON responses of `/v1/timeline/density`, `/events`, `/values`, `/range`, `/fields`, `/header-keys` when the flag is on. Not on `/follow` (SSE) or `/record`.
    - `wait`: summed time the request's statements waited for a pool thread.
    - `query`: summed on-thread time of its statements: execution plus fetching and mapping rows. The `RowMapper` runs while rows are fetched, so decode is inside `query`; the benchmark spec's separate `decode` is not measurable without changing the read loop, and is dropped.
    - `build`: the service's work after the statements (lanes, `other`, cursors), i.e. service time minus `wait` minus `query`, floored at 0.
    - `serialize`: writing the response DTO to bytes with the application `JsonMapper`.
  - `RequestTiming`: a per-request accumulator (`addWait(Duration)`, `addQuery(Duration)`, `header(): String`), carried in a `ScopedValue` bound by the service for the duration of the call, so no method signature changes. A `ScopedValue` binding does not reach executor tasks, so `StreamQueryExecutor` reads it on the calling thread at `submit` and passes the instance into the task, which adds to it from the pool thread (`RequestTiming` is thread-safe: `LongAdder`s). Absent binding → the executor records nothing.
  - Flag off: no `ScopedValue` binding, no header, and the controller returns the DTO exactly as today (Spring serializes it). Flag on: the controller serializes to `byte[]` itself, times it, and returns `ResponseEntity<byte[]>` with `Content-Type: application/json`, byte-identical to the flag-off body.
  - Errors keep today's path: an exception propagates to `GlobalExceptionHandler` unchanged, and no header is promised on errors.

- [ ] **Step 1: Write failing tests.**
  - `RequestTimingTest`: sums across several statements and threads; `header()` format and rounding; `build` floored at 0.
  - `StreamTimelineServerTimingTest` (`@ParameterizedTest` over the six endpoints, against a DuckLake with a few hundred rows):
    - `flagOffIsUnchanged`: no `Server-Timing` header; the body equals today's.
    - `flagOnAddsTheHeader`: exactly `wait`, `query`, `build`, `serialize`, each `dur` ≥ 0; the body is byte-identical to the flag-off body.
    - `errorsKeepTheirBody`: with the flag on, a 400 (bad `step`) and a 503 (executor timeout, e.g. a 1 ms timeout) return their ProblemDetail as today.
    - `followIsUntouched`: `/follow` has no header with the flag on.
- [ ] **Step 2: Run and check they fail.**
- [ ] **Step 3: Implement** per the Interfaces block. Time with `System.nanoTime()`; `wait` is from `submit` to the task starting on its pool thread.
- [ ] **Step 4: Run** `RequestTimingTest`, `StreamTimelineServerTimingTest`, `StreamQueryExecutorTest`, `StreamTimelineControllerTest`, `StreamServiceTest`.
- [ ] **Step 5: Update the docs** listed above. In `docs/stream-timeline.md`, include the reading rule from the benchmark spec: if server time (`wait` + `query` + `build` + `serialize`) is at least 90 % of the request's total in devtools on a realistic deployment, a WebSocket transport would not help.
- [ ] **Step 6: Mark Task 10 of `docs/superpowers/plans/2026-12-11-index-read-benchmark.md` as moved here** (one line under its heading).
- [ ] **Step 7: Commit:** "Timeline: optional Server-Timing header (wait, query, build, serialize)".

### Task 10: Cancel timeline queries the browser abandoned

Independent of the index tasks. Builds on Task 9's controller binding (`RequestTiming.measure` in `StreamTimelineController.respond`); run it after Task 9.

**Why this mechanism.** The six JSON timeline endpoints are synchronous; Tomcat only notices a closed connection when the response is written, i.e. after the query. The browser already aborts superseded requests (TanStack Query passes an `AbortSignal`; the service's counters show `IOException` completions). So the browser tells the server explicitly. This also works through proxies, which may keep their upstream connection open after the browser's closes. Not covered (accepted): non-browser clients that just drop the connection still run to the 10 s timeout.

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/timeline/TimelineRequests.java` (registry: request id → `CancelToken`)
- Modify: `StreamQueryExecutor.java` (`query(SqlQuery, RowMapper)` uses the bound token instead of `new CancelToken()`), `StreamTimelineController.java` (read the id header, register, bind, unregister; the cancel endpoint), `joxette-service/src/main/java/com/joxette/metrics/JoxetteMetrics.java` or the timeline's existing meter place (one counter)
- Modify: `ui/src/api/streamTimeline.ts` (`getJson`: id header, cancel on abort)
- Modify: `joxette-service/src/main/java/com/joxette/config/SecurityConfig.java` (the one exempt path), `docs/security.md` (why), `docs/stream-timeline.md` (endpoint row + one paragraph), `docs/openapi.json` (regenerate as `SpringDocIT` expects), `CLAUDE.md` (stream timeline paragraph: one clause; remove "timeline queries keep running after the client disconnects" wherever it is listed as open, e.g. the benchmark spec's non-goals stay as history)
- Test: `TimelineRequestsTest`, `StreamQueryExecutorTest`, `StreamTimelineCancelTest` (new, MockMvc + a DuckLake with enough rows for a slow statement, or a blocked pool), `ui/src/api/streamTimeline.test.ts`

**Interfaces:**
- Produces:
  - Query parameter `requestId` on `/v1/timeline/density`, `/events`, `/values`, `/range`, `/fields`, `/header-keys`. Optional: without it, behaviour is exactly today's. Value: a UUID (`UUID.fromString` round-trips); anything else → 400 on field `requestId`. A query parameter, not a header: the UI calls the service cross-origin, and a custom header would add a CORS preflight to every timeline GET (the preflight cache is per URL). Never part of a TanStack Query key.
  - `POST /v1/timeline/requests/{id}/cancel` (no body: a CORS-simple request, so no preflight and `keepalive` works) → always `204` (found, unknown, already finished, malformed id: no oracle, no 400). Exempt from `X-API-Key` (exactly this path, in `SecurityConfig`): the id is an unguessable UUID known only to its requester, and cancelling only aborts a read; the UI sends no key. Cancels the token of a running request with that id.
  - `TimelineRequests`: `Registration register(UUID id)` (returns an `AutoCloseable` that removes exactly this registration; a duplicate live id → 409 `ConflictException`, so one request can never cancel another), `void cancel(UUID id)`, `int size()`. At most 1024 live entries; past that, `register` returns an unregistered token (the request runs uncancellable, as today) and logs one WARN per minute.
  - Binding: the controller binds the request's `CancelToken` in a `ScopedValue` (same pattern and same place as Task 9's `RequestTiming`, independent of the Server-Timing flag). `StreamQueryExecutor.query(SqlQuery, RowMapper)` reads it on the calling thread; no binding → `new CancelToken()` as today. A cancel before the statement starts skips it (the existing `Run.cancelled` path); during it, `Statement.cancel()` via the existing `abort`.
  - A cancelled request ends with `QueryCancelledException`, rendered by `GlobalExceptionHandler` with status `503` (Joxette has no 499), `errorCode` `ERR_REQUEST_CANCELLED` (add it to the catalogue in `docs/error-handling.md`), logged at DEBUG, never WARN. The client has gone, so the body is best effort.
  - Counter `joxette.timeline.requests.cancelled{endpoint}` (endpoint = the path's last segment; no ids as tags).
  - UI `getJson` in `streamTimeline.ts`: when called with a `signal`, adds `requestId=crypto.randomUUID()`; on `signal` abort before the response completes, sends `fetch(POST …/timeline/requests/<id>/cancel, {keepalive: true})` with no body and no Content-Type, ignoring its result and errors. Without a signal: no header, no cancel. Never sends a cancel after the response arrived.

- [ ] **Step 1: Write failing server tests.**
  - `TimelineRequestsTest` (`@ParameterizedTest` where cases repeat): register/cancel/close; duplicate live id → 409; close removes only its own registration; cancel of an unknown id is a no-op; the 1024 cap; `registryIsEmptyAfterEveryOutcome` (success, error, cancel, timeout).
  - `StreamQueryExecutorTest`: `boundTokenCancelsTheRunningStatement` (Awaitility until the statement has started, cancel, then `QueryCancelledException` well before the timeout); `cancelBeforeStartSkipsTheStatement` (pool of 1 held busy, cancel the queued request, the statement never runs); no binding → unchanged behaviour.
  - `StreamTimelineCancelTest`: a density request with an id and a slow statement, then `POST /v1/timeline/requests/<id>/cancel` → 204, the request ends with 503 `ERR_REQUEST_CANCELLED` and the counter is +1; `lateCancelIsANoOp` (cancel after the 200 → 204, nothing else changes); malformed `requestId` → 400; malformed or unknown id on cancel → 204; with an API key set, cancel works without the key and another POST still gets 401; no header → no registration.
- [ ] **Step 2: Run and check they fail.**
- [ ] **Step 3: Implement the server side** per the Interfaces block.
- [ ] **Step 4: Run** `TimelineRequestsTest`, `StreamQueryExecutorTest`, `StreamTimelineCancelTest`, `StreamTimelineServerTimingTest`, `StreamTimelineControllerTest`, then `SpringDocIT` after regenerating `docs/openapi.json`.
- [ ] **Step 5: Write failing UI tests** (`streamTimeline.test.ts`, mocked `fetch`): `sendsARequestIdWithASignal`; `abortSendsOneKeepaliveCancel` (method POST, path `/timeline/requests/<same id>/cancel`, `keepalive: true`, no body); `noCancelAfterTheResponse`; `noRequestIdWithoutASignal`; a failing cancel is swallowed.
- [ ] **Step 6: Run and check they fail:** `cd ui && pnpm vitest run src/api/streamTimeline.test.ts`.
- [ ] **Step 7: Implement the UI side.**
- [ ] **Step 8: Run** `cd ui && pnpm vitest run src/api src/hooks/useStreamData.test.tsx` and `pnpm tsc --noEmit`.
- [ ] **Step 9: Update the docs** listed above.
- [ ] **Step 10: Commit:** "Timeline: cancel queries the browser abandoned".

