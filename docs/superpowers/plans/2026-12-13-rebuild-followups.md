# Rebuild follow-ups Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Close the open items of the rebuild's final review: lock-free flushes (S1), slow known_entities deltas (S8), job rows left inlined (S7), and the small items. Then re-measure.

**Architecture:** Every inlined-data flush takes the table's compaction lock and skips a table someone else holds. Whole-topic jobs skip the per-chunk deltas their final rebuild replaces; window jobs write them set-based. A job flushes its own tables as a write-channel maintenance task, under its locks, so no append can conflict with the flush.

**Tech Stack:** Java 25, Spring Boot 4, DuckDB 2.0.1 + DuckLake (embedded catalog), JUnit 5, Awaitility; UI React + TanStack Query, vitest, pnpm.

**Spec:** `docs/superpowers/followups/2026-12-13-rebuild-deferred.md` (sections S1, S7, S8, "Re-review of the fix wave", D7, the Task 11 minor on `complete_from`), arguing from `docs/superpowers/specs/2026-12-12-rebuild-single-process-design.md`.

## Global Constraints

- `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal`, `unset JDK_JAVA_OPTIONS`, `mvn` (no mvnw), one test class at a time (`mvn -pl joxette-service test -Dtest=<Class>`).
- Every JDBC call on the shared `Connection duckDB` runs inside `synchronized(duckDB)`; a `duplicate()` connection is synchronized on itself. Never hold the shared monitor across object-storage work that could take seconds when a per-batch hold works.
- After a failed statement on any connection, `DuckDbSession.rollbackQuietly(conn, "<what>")` before the next statement.
- Never log entity ids (erasure privacy). Counts only.
- Awaitility, never `Thread.sleep` before an assertion. Prefer `@ParameterizedTest` for repeated shapes.
- Problem responses follow `docs/error-handling.md` (RFC 7807, typed exceptions, `GlobalExceptionHandler`).
- pnpm only for the UI.
- Commit trailers on every commit:
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`
  `Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4`
- Never commit `target/`, `.superpowers/`, `application-local.yml`, `ui/tsconfig.tsbuildinfo`, `package-lock.json`.

## Review Focus

- A table whose lock is held must keep its inlined rows through every flush path (cron, manual, topic compact, both rebuilds), while the other tables still flush.
- A window job's known_entities after the batched deltas must equal what the per-id code produced, including ids that reach 0 with and without rows left, and across the batch-size boundary.
- A whole-topic job must still write deltas for any type its final rebuild does not cover.
- A job flush that loses its lock wait or fails must not fail the job; the rows stay inlined and readable.
- The flush pause must respect `pause-min-gap` like a chunk apply does.

---

### Task 1: S1, every inlined flush takes the table's lock

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/compaction/InlinedFlusher.java`
- Modify: `compaction/CompactionService.java` (`checkpoint`, `flushAllInlinedData`, `flushInlinedData(List)`, `flushInlinedData(String)`), `replay/CassetteLifecycleService.java` (`compactTopicCassette` ~:261, per-type rebuild flush ~:1492, full rebuild flush ~:1624)
- Test: `joxette-service/src/test/java/com/joxette/compaction/InlinedFlusherTest.java`, plus a case in the existing `CassetteLifecycleService` / compaction test that covers `compactTopicCassette`

**Interfaces:**
- Produces: `@Component InlinedFlusher(CompactionLockManager locks)` with
  - `FlushResult flush(Connection conn, Collection<String> lakeTables)`: for each table (names like `entity_order`, `general_my_topic`), `CompactionLockManager.targetForLakeTable(table)`; if there is a target and `tryAcquireExclusive` returns false, skip it with an INFO log; otherwise run `CALL ducklake_flush_inlined_data('lake', table_name => '<table>')` inside `synchronized(conn)`, summing `rows_flushed`, and release the lock in a `finally`. A failing table is logged at WARN, rolled back and skipped.
  - `record FlushResult(long rowsFlushed, List<String> skippedLocked, List<String> failed)`
  - `static List<String> lakeMainTables(Connection conn)`: the `lake.main` table names (synchronized on `conn`).
- Task 3 uses neither of these: its flush runs on the drain while it holds the job's locks.

- [ ] **Step 1: Write the failing tests.** In `InlinedFlusherTest` (embedded DuckLake fixture as the other compaction tests use), insert ≤ 2000 rows into two tables so they stay inlined, hold the lock of table A with another `CompactionLockManager` instance id (or `tryAcquireExclusive` on the same manager from another thread, whichever the existing tests use), call `flush(conn, [A, B])`, and assert `CassetteCatalogStats.inlinedRowCount(conn, A) > 0`, `inlinedRowCount(conn, B) == 0`, `skippedLocked == [A]`. Add `compactTopicCassette(topic)` asserting it flushes only `general_<topic>` and skips it while `general:<topic>` is held. Add a test that `checkpoint(true)` (the cron/manual path, reached through the public run method the existing tests use) leaves a locked table's rows inlined.
- [ ] **Step 2: Run them, expect FAIL.**
- [ ] **Step 3: Implement.** `CompactionService`: `checkpoint(true)` calls `flusher.flush(duckDB, lakeMainTables(duckDB))` first, then the existing commit + `CHECKPOINT` under `synchronized(duckDB)`; delete `flushAllInlinedData`; `flushInlinedData(List)` delegates to the flusher. `compactTopicCassette(topic)` flushes just its general table (sanitize the topic the way the writers do, find the existing helper), then `CHECKPOINT`. Per-type rebuild: flush through the flusher on `rerouteConn` (skipping a held lock is fine, the scan reads inlined rows). Full rebuild: `flusher.flush(duckDB, lakeMainTables(duckDB))` before its `CHECKPOINT`. Update the javadocs that describe the flushes.
- [ ] **Step 4: Run the new tests, then `CompactionServiceTest`, `CassetteLifecycleServiceTest` (or whatever covers these classes), `RerouteRunnerTest`: expect PASS.**
- [ ] **Step 5: Commit** `Flushes: every inlined-data flush takes the table's compaction lock`.

### Task 2: S8, cheaper known_entities deltas

**Files:**
- Modify: `reroute/KnownEntityDeltas.java`, `reroute/ChunkStep.java` (`applied`), `reroute/RerouteJobRun.java` (expose the set of types the final rebuild will cover)
- Test: `reroute/KnownEntityDeltasTest.java`, `reroute/RerouteRunnerTest.java`

**Interfaces:**
- Consumes: `ChunkChanges` (`inserts`, `deletes`, `deltas`), `ErasureLedger.erasedAmong`.
- Produces: `DeltaResult apply(String topic, ChunkChanges changes, Instant since, Connection rerouteConn)` (unchanged signature); `ChunkChanges ChunkChanges.onlyTypes(Set<String> keep)` or an equivalent filter (name it in the commit); `Set<String> RerouteJobRun.rebuildTypes()` = the types the end-of-job rebuild covers (empty for window jobs).

- [ ] **Step 1: Write the failing tests.**
  - `KnownEntityDeltasTest`: a chunk of 1,201 ids of one type (crosses a 500-row batch twice) mixing new ids, existing ids gaining rows, ids reaching 0 with rows left (settle at 1, approximate) and without rows (deleted). Assert the registry rows equal what the current per-id code gives for the same input (compute expectations explicitly in the test: counts, `first_seen`/`last_seen`, `source_topics`, `last_message_type`). Keep every existing test passing unchanged, including the `afterExists` and `beforeWrites` seams and the erasure (M1) test.
  - `RerouteRunnerTest`: a whole-topic job whose rebuild covers every touched type writes no per-chunk delta (a counting wrapper or the `beforeWrites` seam never fires) and ends with correct `known_entities`; a whole-topic `entity_only` job with a `sourceTypes` type that is not routed still gets deltas for that type.
- [ ] **Step 2: Run them, expect FAIL** (the whole-topic tests fail; the batching test may already pass on correctness: then assert the statement count through a wrapping connection or a package-private counter, at most `ceil(ids/500)` upsert statements per type).
- [ ] **Step 3: Implement.**
  - `ChunkStep.applied`: when `job.base.wholeTopic()`, drop the changes of types in `job.rebuildTypes()` before calling `deltas().apply`; the rest goes through as before. Mark the job `approximate` for whole-topic jobs as today (the rebuild settles it).
  - `KnownEntityDeltas`: per type, inserted ids in batches of 500 through one `INSERT … VALUES (…),(…) … ON CONFLICT … DO UPDATE … RETURNING entity_id, message_count` (same SET clauses as `UPSERT`); delta-only ids in batches of 500 through one `UPDATE known_entities SET message_count = coalesce(message_count,0) + v.d FROM (VALUES …) v(id, d) WHERE entity_type = ? AND entity_id = v.id RETURNING entity_id, message_count`. Each batch under its own `synchronized(duckDB)` hold, rollback on failure, mark stale and continue with the next batch. Ids at ≤ 0: one `SELECT DISTINCT entity_id FROM lake.main.entity_<type> WHERE entity_id IN (…)` per batch on `rerouteConn`, run `afterExists`, then one conditional `UPDATE … SET message_count = 1 … AND entity_id IN (…) AND message_count <= 0` for those with rows and one conditional `DELETE … RETURNING entity_id` for the others (an id not deleted → approximate). Keep `dropErased` and `overlappingRebuild` as they are. Update the class javadoc.
- [ ] **Step 4: Run `KnownEntityDeltasTest`, `RerouteRunnerTest`, `RerouteEquivalenceIT` (`mvn -pl joxette-service verify -Dit.test=RerouteEquivalenceIT -Dtest=none` or the way the repo runs it): expect PASS.**
- [ ] **Step 5: Commit** `Reroute: batch known_entities deltas, skip those the final rebuild replaces`.

### Task 3: S7, the job flushes its own tables on the drain

**Files:**
- Modify: `config/JoxetteProperties.java` (`Reroute.flushRows`, default `20000`), `reroute/ChunkStep.java`, `reroute/RerouteJobRun.java` (segment end), `reroute/RerouteTimings.java` (`Phase.FLUSH`), `reroute/RerouteMetrics.java` (`pause{topic, phase=flush}`), `reroute/RerouteServices.java` if the channel is not already reachable
- Create: `reroute/JobFlush.java`
- Test: `reroute/RerouteRunnerTest.java`

**Interfaces:**
- Consumes: `DuckLakeWriteChannel.submitMaintenance(String, SqlQuery<T>)`, `job.locks` (`tryAcquireAll`, `releaseAll`), `job.awaitGap()`, the job's touched tables (general table + `entity_<type>` for routed / `sourceTypes` types).
- Produces: `final class JobFlush` with `void rowsWritten(ChunkDiff.Counts n)` (per lake table, rows the apply inserted, general rewrites included) and `void flushIfDue(boolean segmentEnd)`.

- [ ] **Step 1: Write the failing tests** in `RerouteRunnerTest`:
  - with `flush-rows` = 10 and a chunk size that inserts more, after the job the entity and general tables hold 0 inlined rows (`CassetteCatalogStats.inlinedRowCount`), and a `pause{phase=flush}` timer has count ≥ 1;
  - with a recorder writing to the same general table throughout the job (existing recorder fixture), every job flush succeeds (no WARN of a failed flush; inlined rows of the job's entity table are 0 at the end);
  - with another holder keeping one table's lock past `lock-wait` set short, the job still ends `SUCCEEDED` and that table keeps its rows inlined (a skipped flush never fails or interrupts the job).
- [ ] **Step 2: Run them, expect FAIL.**
- [ ] **Step 3: Implement.** After each `Applied` chunk (after the deltas), `JobFlush.rowsWritten`; then `flushIfDue(false)`, and `flushIfDue(true)` at each segment end before the compaction request. Due = any table at ≥ `flush-rows` since its last flush, or segment end with any rows since the last flush. A due flush: `job.awaitGap()`, take the job's locks with one bounded `tryAcquireAll` loop up to `lock-wait` (on timeout log WARN and skip, keeping the counters), submit one maintenance task per due table running `CALL ducklake_flush_inlined_data('lake', table_name => '<table>')` on the drain's connection, wait up to `apply-end-wait`, release the locks, record the pause (`RerouteMetrics`, `Phase.FLUSH`, and whatever `awaitGap` reads as the last pause end), reset that table's counter. A failed flush or a full maintenance queue logs WARN and continues. Document `joxette.reroute.flush-rows` next to the other `reroute` properties.
- [ ] **Step 4: Run `RerouteRunnerTest`, `ChunkApplyTest`: expect PASS.**
- [ ] **Step 5: Commit** `Reroute: flush the job's rewritten rows on the write channel`.

### Task 4: Small items

**Files:**
- Modify: `reroute/ChunkStep.java` (`onConflict`), `reroute/RerouteJobRepository.java` (`markRunningInterrupted`), `reroute/RerouteJobService.java` (`checkPreLedger`), `reroute/ReroutePlanner.java` (`applyTempSettings`), `ui/src/components/rules/RerouteDialog.tsx`, `ui/src/lib/rerouteJobs.ts` if the error type needs the field
- Test: `RerouteRunnerTest` or `ChunkApplyTest`, `RerouteJobRepositoryTest`, `RerouteJobControllerTest`, `ReroutePlannerTest`, `RerouteDialog.test.tsx`

- [ ] **Step 1: Write the failing tests.**
  - `markRunningInterrupted` sets `known_entities_stale = true` on every job it moves to `INTERRUPTED` that has `chunks_done > 0` or was `REBUILDING_KNOWN_ENTITIES`, and leaves it false otherwise (`@ParameterizedTest` over the statuses).
  - The pre-ledger 400 carries a ProblemDetail extension `completeFrom` (ISO-8601 instant of `installed_at`; absent when no ledger is installed). Keep the field error on `confirmPreLedgerErasures` and its message text.
  - `RerouteDialog` reads `completeFrom` from the problem body; the test's mocked 400 carries it and the dialog shows that date. Remove the regex on the message.
  - `applyTempSettings` keeps an operator-set `temp_directory` (one that is not the default) and never lowers a `max_temp_directory_size` already larger than `temp-max`.
- [ ] **Step 2: Run them, expect FAIL.**
- [ ] **Step 3: Implement.** `onConflict` logs each conflict at INFO with job id, attempt number and `Conflict.message()` (the conflict text names files, never entity ids). The rest as the tests say. For `completeFrom`, add the extension through the existing typed-exception mechanism (`docs/error-handling.md` "adding a new typed exception" or an extension map on `ValidationException` if one exists) and document it in `docs/error-handling.md`.
- [ ] **Step 4: Run the touched test classes and `pnpm exec vitest run src/components/rules` plus `pnpm exec tsc -b` in `ui/`: expect PASS.**
- [ ] **Step 5: Commit** `Reroute: conflict log, stale on restart, completeFrom extension, temp settings`.

### Task 5: Re-measure and update the docs

**Files:**
- Modify: `docs/benchmarks/2026-12-12-rebuild.md`, `CLAUDE.md` (rebuild paragraph: flush-rows, whole-topic deltas, new measurement), `docs/metadata-index.md` "Rebuild (re-route jobs)", `docs/superpowers/followups/2026-12-13-rebuild-deferred.md` (status preface)

- [ ] **Step 1: Run the benchmark, local storage only, with the live recorder,** capped so it finishes in about 30 minutes: `mvn -pl joxette-service -Pbench test -Dtest=RerouteBenchmark -Dbench.tier=W7 -Dbench.storage=local -Dbench.days=1 -Dbench.probe=false` (adjust `bench.rows` down if the job would run longer than ~25 minutes; record the settings used). The fixture seed is optional; do not copy it into the repo.
- [ ] **Step 2: Record** throughput (msg/min over time, start vs end), time split by phase (`DELTAS`, `FLUSH`, `APPLY`), recording stall, inlined rows at the end, and compare with the 2026-12-12 numbers in a new dated section. State what was not measured (rustfs, full W7).
- [ ] **Step 3: Update the docs** listed above to match the code; mark S1, S7, S8 and the small items fixed in the follow-ups doc, leaving the rest open.
- [ ] **Step 4: Commit** `Docs: rebuild follow-ups measured and documented`.
