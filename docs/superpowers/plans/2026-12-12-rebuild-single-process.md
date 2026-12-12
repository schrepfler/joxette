# Rebuild Recorded Data Under Today's Rules (P3-S, phase 1) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A background job (`/v1/reroute-jobs`) that rewrites one topic's recorded rows (a window or the whole topic)
in place so they equal what recording would write under the rules saved now. It runs on a single process with the
embedded DuckDB catalog only.

**Architecture:** New package `com.joxette.reroute`. A runner plans the job in segments, then processes chunks of
positions. For each chunk it reads the source messages, computes the desired rows D with the router's own snapshot
evaluation, diffs D against the stored rows S, and applies the diff as one `DuckLakeWriteChannel.submitMaintenance`
task. That task is the pause: no append of this process can commit while it runs. `known_entities` gets count deltas
after each chunk. A whole-topic job ends with a known-entities rebuild of its types.

**Tech Stack:** Java 25, Spring Boot 4, DuckDB 2.0.1 + DuckLake (JDBC), JUnit 5 + Awaitility, React + TanStack Query
(UI), pnpm.

**Spec:** `docs/superpowers/specs/2026-12-12-rebuild-single-process-design.md`. It is a delta on §11 of
`docs/superpowers/specs/2026-12-09-matcher-editor-design.md`. Read both: every §11 rule the delta doesn't change holds.
Phase 2 (generated SQL, spec §6) is out of scope for this plan.

## Global Constraints

- **Build:** JDK 25 via `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal`, `mvn` (no mvnw). Run one test class at
  a time: `cd joxette-service && mvn -q test -Dtest=<Class>`. Benchmarks are `@Tag("benchmark")`, run with `-Pbench`.
- **Tests:** Awaitility (`await().atMost(..).untilAsserted(..)`), never `Thread.sleep` before an assertion. Prefer
  `@ParameterizedTest` (`@CsvSource` for scalars, `@MethodSource` for objects) over repeated `@Test`s.
- **UI:** pnpm only, never npm or `package-lock.json`. Run `cd ui && pnpm vitest run <file>`. Type check with
  `pnpm exec tsc -b`, then delete `ui/tsconfig.tsbuildinfo`.
- **Never commit:** `claude-session.txt`, `claude_session.txt`,
  `docs/superpowers/plans/2026-12-06-otel-telemetry-deploy.md`, `test-results`, `playwright-report`,
  `package-lock.json`, `ui/tsconfig.tsbuildinfo`, `target/`, `.superpowers/`, `application-local.yml`.
- **Commit trailers, exactly:**
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>` and
  `Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4`.
- **Connections:**
  - Lake work never runs on the shared connection's monitor. Planning, reading and D run on the new
    `rerouteDuckDbConnection`, a `duplicate()` with `http_timeout=30`, synchronized on itself.
  - The apply runs inside `submitMaintenance`, on the drain's connection.
  - Plain config-table writes (`reroute_jobs`, `known_entities`) use the shared connection inside
    `synchronized(duckDB)`.
- **Errors:** throw typed `com.joxette.api.error.JoxetteException` subclasses. Controllers never catch and translate.
  Add new error reasons to `docs/error-handling.md`.
- **Metrics:** never use ids, offsets or job ids as meter tags. Supplier gauges are retained in
  `JoxetteMetrics.retainedGaugeState`.
- **Single process means the embedded catalog:** `CatalogBackend.detect(catalog path) == EMBEDDED_DUCKDB`.
  Otherwise `409 ERR_CONFLICT` with `reason: "multi-process-catalog"`.
- **Properties `joxette.reroute.*` and their defaults:**

  | Property | Default |
  |---|---|
  | `max-window` | 31 days (explicit windows only) |
  | `max-window-messages` | 10 000 000 (segment size) |
  | `temp-max` | 4 GiB |
  | `chunk-messages` | 50 000 (upper bound; chunks start at 2 000) |
  | `pause-max` | 2 s |
  | `pause-min-gap` | 5 × `pause-max` |
  | `lock-wait` | 10 min |
  | `apply-end-wait` | 10 min |
  | `config-sync-timeout` | 2 min |
  | `max-chunk-attempts` | 20 |
  | `max-enqueue-failures` | 10 consecutive |
  | `max-concurrent` | 1 |
  | `history-days` | 90 |

- **Statuses:** `PENDING`, `WAITING_CONFIG`, `RUNNING`, `WAITING_LOCK`, `WAITING_SINK`, `REBUILDING_KNOWN_ENTITIES`,
  `CANCELLING`, `CANCELLED`, `SUCCEEDED`, `FAILED`, `SUPERSEDED`, `INTERRUPTED`.
- **Lock order:** `entity:<type>` for the routed types sorted by name, then
  `CompactionLockManager.targetForLakeTable(general table)`. All or nothing, through `tryAcquireExclusive`. Locks are
  released only after the apply's outcome is known (spec §11.5, "Lock lifetime").

## Review Focus

1. **A rebuild under unchanged rules changes nothing.** Every count is 0 except `messagesRead`, and no table gets a
   new snapshot that writes rows. This covers byte-exact keys, headers stored as text, NULL or empty values and
   redelivered copies (Task 6 test `noOpRebuildWritesNothing`).
2. **Recording stays correct while a chunk applies.** A recorder appending to the same topic and to an entity table
   the job writes loses no batch and hits no commit conflict, and its `known_entities` upsert still counts (Task 6
   test `recorderDuringApplyLosesNothing`).
3. **Restart mid-job.** The job ends `INTERRUPTED`. Resume re-plans, and re-running a finished chunk writes nothing
   (Task 8 test `restartThenResumeIsIdempotent`).
4. **`entity_only` message the new rules no longer match.** It is kept, as `keptUnmatched`, not deleted (Task 5 test
   `entityOnlyUnmatchedIsKept`).
5. **Rules saved while a job runs.** The job ends `SUPERSEDED` after the current chunk, and finished chunks equal the
   pinned rules' output (Task 8 test `saveDuringJobSupersedes`).

---

### Task 1: Routing generation and in-flight batch accounting

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/replay/MessageRouter.java`. `reload()` increments a generation;
  `RoutingSnapshot.generation()` returns it.
- Modify: `joxette-service/src/main/java/com/joxette/recording/WriteBatch.java`. Add component
  `long routingGeneration`.
- Create: `joxette-service/src/main/java/com/joxette/recording/InFlightBatches.java`.
- Modify: `joxette-service/src/main/java/com/joxette/recording/TopicRecorder.java`, in `buildWriteBatch` and
  `submitWriteBatch`.
- Test: `joxette-service/src/test/java/com/joxette/recording/InFlightBatchesTest.java`.

**Interfaces:**
- Produces:
  - `long MessageRouter.generation()`
  - `long MessageRouter.RoutingSnapshot.generation()`
  - Spring bean `InFlightBatches` with:
    - `void enter(String topic, long generation)`
    - `void exit(String topic, long generation)`
    - `boolean noneOlderThan(String topic, long generation)`
    - `long count(String topic, long generation)`

- [ ] **Step 1: Write the failing tests.**
  - `enterExitBalances`: after enter and exit, `count(t, g) == 0`.
  - `noneOlderThan`:
    - true when only generation ≥ g is in flight;
    - false while a batch of g−1 is in flight.
  - `recorderCountsUntilKnownEntitiesUpsertEnds`: a `TopicRecorder` with a `KnownEntitiesRepository` stub that blocks
    in `upsertBatch`. The count stays 1 until the stub returns, then becomes 0 (Awaitility).
  - `recorderReleasesOnWriteFailure`: `writeChannel.submit` throws, and the count still returns to 0.
- [ ] **Step 2: Run and see them fail.** `cd joxette-service && mvn -q test -Dtest=InFlightBatchesTest` fails with
  compilation errors.
- [ ] **Step 3: Implement.**
  - `enter` happens right after `router.snapshot()` in `buildWriteBatch`.
  - `exit` happens in a `finally` at the end of `submitWriteBatch`, after the `known_entities` upsert, so it covers
    the commit, a drop, and a batch blocked in `writeChannel.submit`.
  - A batch that `buildWriteBatch` abandons before submit also exits.
  - Counters are a `ConcurrentHashMap<String, ConcurrentHashMap<Long, LongAdder>>`, and zero entries are removed.
- [ ] **Step 4: Run the tests, then `RecordingCoordinator*` and `TopicRecorder*` tests.** Everything passes.
- [ ] **Step 5: Commit** with message `Reroute: routing generation and in-flight batch accounting`.

### Task 2: `reroute_jobs` table, job model and repository

**Files:**
- Create in `joxette-service/src/main/java/com/joxette/reroute/`:
  - `RerouteJob.java`
  - `RerouteStatus.java`
  - `RerouteCounts.java`
  - `RerouteProgress.java`
  - `RerouteJobRepository.java`
- Modify: `joxette-service/src/main/java/com/joxette/db/SchemaManager.java`, for the DDL.
- Modify: `joxette-service/src/main/java/com/joxette/config/JoxetteProperties.java`. Add a nested `Reroute` with the
  defaults from Global Constraints.
- Test: `joxette-service/src/test/java/com/joxette/reroute/RerouteJobRepositoryTest.java`.

**Interfaces:**
- Produces:
  - `RerouteStatus` enum, with the statuses from Global Constraints and `boolean terminal()`.
  - `RerouteJob`, a record with these fields:
    - identity and scope: `String id` (UUID), `String topic`, `Instant from`, `Instant to`, `boolean wholeTopic`,
      `Set<String> scope`, `List<String> sourceTypes`
    - state: `RerouteStatus status`, `String node`, `Instant createdAt`, `Instant startedAt`, `Instant finishedAt`
    - `PinnedRules pinned` (JSON; the type is defined in Task 4, store it as an opaque `String pinnedJson` until then)
    - `RerouteProgress progress`, `RerouteCounts counts`
    - flags: `boolean knownEntitiesApproximate`, `boolean knownEntitiesStale`, `boolean confirmPreLedgerErasures`,
      `boolean cancelRequested`
    - `RerouteError error`, a record `{reason, message}`
  - `RerouteCounts` has the §11.12 counts plus `noSource`. `RerouteProgress` is
    `{chunksDone, messagesTotal, messagesDone, currentChunk {from, to}, segment {index, count, from, to}, etaSeconds}`.
  - `RerouteJobRepository` methods:
    - `insert(RerouteJob)`
    - `Optional<RerouteJob> find(String id)`
    - `List<RerouteJob> list(String topicOrNull, int limit)`, newest first
    - `Optional<RerouteJob> activeFor(String topic)`
    - `void update(RerouteJob)`
    - `void requestCancel(String id)`
    - `int markRunningInterrupted()`, for startup
    - `int deleteTerminalOlderThan(Instant)`
- Table `reroute_jobs` in the `main` schema. Columns as the record; `scope`, `pinned`, `progress`, `counts` and
  `error` are JSON. `PRIMARY KEY (id)`.
- Startup: set `entity_erasure_ledger_info.installed_at` if it is unset. Spec 5.1 makes `complete_from` equal
  `installed_at` on a single process.

- [ ] **Step 1: Write the failing tests.** Parameterize over `RerouteStatus`:
  - insert, then find, round-trips every field;
  - `activeFor` sees only non-terminal jobs;
  - `markRunningInterrupted` moves `RUNNING`, `WAITING_*`, `REBUILDING_KNOWN_ENTITIES` and `CANCELLING` to
    `INTERRUPTED` (`CANCELLING` goes to `CANCELLED`) and leaves the others alone;
  - `deleteTerminalOlderThan` keeps active jobs.
- [ ] **Step 2: Run** `mvn -q test -Dtest=RerouteJobRepositoryTest`. Expected: FAIL.
- [ ] **Step 3: Implement** the DDL in `SchemaManager` (`CREATE TABLE IF NOT EXISTS`), the repository on the shared
  connection inside `synchronized(duckDB)`, and the properties.
- [ ] **Step 4: Run** the test, then `SchemaManager*` tests. Everything passes.
- [ ] **Step 5: Commit** with message `Reroute: job table, model and repository`.

### Task 3: API and request validation

**Files:**
- Create in `joxette-service/src/main/java/com/joxette/reroute/`:
  - `RerouteJobController.java`, `@RequestMapping("/reroute-jobs")`
  - `RerouteJobService.java`
  - `RerouteRequest.java`
- Modify: `docs/error-handling.md`, `docs/openapi.json`, and the CLAUDE.md REST tables (a "Rebuild / re-route" table).
- Test: `joxette-service/src/test/java/com/joxette/reroute/RerouteJobControllerTest.java`, as a Spring MVC slice
  with the service's collaborators mocked.

**Interfaces:**
- Consumes: Task 2's repository and `RerouteJob`.
- Produces:
  - `RerouteRequest(String topic, Instant from, Instant to, boolean wholeTopic, Set<String> scope,
    List<String> sourceTypes, Expected expected, boolean confirmPreLedgerErasures)`, where `Expected` is
    `{matchersVersions: Map<String,String>, rulesVersion, fieldsVersion}`.
  - `RerouteJobService.submit(RerouteRequest) -> RerouteJob`. It stores the job as `PENDING` and calls
    `RerouteRunner.start(id)`. This task creates the interface `RerouteRunner { void start(String jobId); }` in
    `com.joxette.reroute` with a no-op bean; Task 8 replaces the bean with `LocalRerouteRunner`.
  - `RerouteJobService.cancel(id)` and `RerouteJobService.resume(id)`.

Responses, per spec §11.12 and the 5.1/5.2/5.7 deltas:

| Status | When |
|---|---|
| `202` | The job is accepted. |
| `400 ERR_VALIDATION` | - `wholeTopic` together with `from`, `to` or `scope`<br>- an explicit window that is invalid or longer than `max-window`<br>- unknown topic<br>- `index` on a topic with neither entity rules nor indexed fields<br>- `sourceTypes` on a topic that isn't `entity_only`<br>- the window starts before `installed_at` without `confirmPreLedgerErasures` (field name `confirmPreLedgerErasures`) |
| `409` | `reason` is one of:<br>- `multi-process-catalog`<br>- `active-job` (names the job)<br>- `erasure-ledger-key-unset`<br>- `erasure-ledger-key-missing` |
| `412` | The `expected` versions differ from the current ones. |
| `503` | No compaction role. |
| `DELETE` | Sets `cancelRequested`. `PENDING` and `WAITING_CONFIG` go straight to `CANCELLED`. A terminal job is a `409`. |
| `POST /{id}/resume` | `INTERRUPTED` goes back to `PENDING`. A `409` when the pinned generation is no longer current. |
| `GET` | `GET /?topic=&limit=` (default 20) and `GET /{id}`. |

`wholeTopic` sets `scope` to both scopes the topic supports.

- [ ] **Step 1: Write the failing tests.**
  - A `@ParameterizedTest` `@MethodSource("rejections")` with one case per 400/409/412 row above. Each asserts status,
    `errorCode`, and `reason` or field.
  - `acceptsWholeTopic` asserts `202`, a `PENDING` job, and both scopes.
  - `cancelPendingIsImmediate`.
  - `resumeOnlyInterrupted`.
- [ ] **Step 2: Run** `mvn -q test -Dtest=RerouteJobControllerTest`. Expected: FAIL.
- [ ] **Step 3: Implement** the controller, service and validation. Writes require `X-API-Key`, like other mutations.
- [ ] **Step 4: Run** the test, then `OpenApi*`/docs tests if present. Everything passes.
- [ ] **Step 5: Commit** with message `Reroute: REST API and validation`.

### Task 4: Pinned rules and waiting for this node to apply them

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/reroute/PinnedRules.java` and `RulesGate.java`.
- Test: `joxette-service/src/test/java/com/joxette/reroute/RulesGateTest.java`.

**Interfaces:**
- Consumes:
  - `MessageRouter.generation()` and `InFlightBatches.noneOlderThan` (Task 1)
  - the rule-list versions (`RuleListVersion`)
- Produces:
  - `PinnedRules(long generation, String mode, String stamp, Map<String,Integer> bucketCounts,
    Map<String,String> versions)`, with `static PinnedRules capture(MessageRouter, ConfigRepository, String topic)`.
  - `RulesGate.awaitApplied(PinnedRules, Duration timeout)`, which returns when
    `router.generation() == pinned.generation()` and `noneOlderThan(topic, pinned.generation())`. Otherwise it throws
    `RerouteFailure("config-not-applied")`.
  - `boolean PinnedRules.stillCurrent(MessageRouter)`: false after a reload that changed the topic's versions or
    mode. That ends the job as `SUPERSEDED`.

Ruling: the router has no "pinned snapshot" of its own. D is computed with `router.snapshot()` only while
`snapshot.generation() == pinned.generation()`. Any other generation means the rules changed, and the job is
`SUPERSEDED` before the chunk is applied.

- [ ] **Step 1: Write the failing tests.**
  - `waitsForOlderBatches`: in-flight count at generation g−1, so `awaitApplied` is still pending. After the exit it
    returns.
  - `timesOutAsConfigNotApplied`.
  - `stillCurrent` is false after a matcher save and true after an unrelated topic's save.
- [ ] **Step 2: Run** `mvn -q test -Dtest=RulesGateTest`. Expected: FAIL.
- [ ] **Step 3: Implement.** Poll every 200 ms; Awaitility is only for tests.
- [ ] **Step 4: Run** the test. It passes.
- [ ] **Step 5: Commit** with message `Reroute: pinned rules and local apply gate`.

### Task 5: Planner (segments, positions, stored rows) and desired rows D

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/config/DuckDBConfig.java`, adding the
  `rerouteDuckDbConnection` bean.
- Create in `joxette-service/src/main/java/com/joxette/reroute/`:
  - `ReroutePlanner.java`
  - `Segment.java`
  - `ChunkSource.java`, which reads one chunk's source messages
  - `DesiredRows.java`
- Test: `joxette-service/src/test/java/com/joxette/reroute/ReroutePlannerTest.java` and `DesiredRowsTest.java`.

**Interfaces:**
- Consumes: Task 4's `PinnedRules`; `MessageRouter.RoutingSnapshot.route(KafkaMessage)`.
- Produces:
  - `List<Segment> ReroutePlanner.segments(String topic, Instant from, Instant to, long maxMessages)`
  - `PlanHandle ReroutePlanner.plan(Segment, List<String> routedTypes, List<String> sourceTypes)`. It fills
    `rr_positions` and `rr_stored_<type>` (spec §11.4 steps 1–3) on the reroute connection and returns the
    `planSnapshot` and position count.
  - `Iterator<Chunk> PlanHandle.chunks(int size)`.
  - `List<SourceMessage> ChunkSource.read(Chunk)`, where
    `SourceMessage(Position pos, KafkaMessage msg, Instant recordedAt, String storedMessageType, String storedMetadata)`.
    For `entity_only` sources it takes distinct positions across the routed types and `sourceTypes`, with the payload
    from any copy.
  - `Desired DesiredRows.compute(RoutingSnapshot, String topic, List<SourceMessage>, StoredRows)`, where `Desired`
    holds:
    - `List<DesiredEntityRow>`, each `{type, pos, entityId, bucket, messageType, metadataJson, recordedAt}`
    - `List<DesiredGeneralRow>`, each `{pos, messageType, metadataJson, ixStamp}`
    - counts `keptUnmatched` and `noSource`

Details:

- **Segment boundaries** come from `count(*) GROUP BY epoch_day(kafka_timestamp)`. Consecutive days are packed up
  to `maxMessages`. A day above the cap is split on its position order.
- **Temporary storage:** set `temp_directory` (default `<data dir>/duckdb-tmp`) and `max_temp_directory_size` to
  `temp-max`. The job refuses with `FAILED`, reason `temp-too-small`, when positions × 200 B × (routed types + 1) is
  more than that.
- **Rebuilding messages from stored rows:**
  - Convert the stored row the way `PreviewSampler.fetchBatch` does: key from the `KEY_TEXT` expression, header
    values as their stored UTF-8 text.
  - `recorded_at` of an inserted entity row is the oldest stored entity `recorded_at` at that position, otherwise the
    oldest general copy's.

- [ ] **Step 1: Write the failing tests.**
  - `segmentsPackDaysUnderCap`: 3 days of 4/5/6 rows and cap 9 give segments [d1], [d2], [d3]. Cap 10 gives
    [d1, d2], [d3].
  - `segmentSplitsOversizedDay`: one day of 25 rows and cap 10 give 3 segments in position order.
  - `chunksCoverEveryPositionOnce`: parameterized over chunk sizes 1, 7 and 1000.
  - `desiredMatchesIngest`: for a fixture topic in each mode (`general`, `both`, `entity_only`), D equals the rows a
    real `TopicRecorder` writes for the same messages under the same rules. Compare every column except
    `recorded_at`.
  - `entityOnlyUnmatchedIsKept` (Review Focus 4).
  - `noSourceCountsEntityRowsWithoutGeneralRow`.
  - `tempTooSmallRefuses`.
- [ ] **Step 2: Run** `mvn -q test -Dtest=ReroutePlannerTest`, then `-Dtest=DesiredRowsTest`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** both. They pass.
- [ ] **Step 5: Commit** with message `Reroute: segment planning, chunk sources and desired rows`.

### Task 6: Chunk diff and the apply as a maintenance task

**Files:**
- Create in `joxette-service/src/main/java/com/joxette/reroute/`:
  - `ChunkDiff.java`, pure Java
  - `ChunkApply.java`
  - `ChangeCheck.java`
- Test:
  - `ChunkDiffTest.java`, a unit test
  - `ChangeCheckProbeTest.java`, which pins the DuckLake change kinds on DuckDB 2.0.1
  - `ChunkApplyTest.java`, an integration test on a real lake

**Interfaces:**
- Consumes:
  - Task 5's `Desired`, `StoredRows` and `planSnapshot`
  - `ErasureLedger.isErased` (batch it per chunk, see below)
  - `ErasureLedger.latestTruncation`
  - entity retention cutoffs (`RetentionService`'s cutoff for a type)
  - `DuckLakeWriteChannel.submitMaintenance`
- Produces:
  - `ChunkDiff.of(Desired, StoredRows, Skips) -> ChunkChanges`, where `ChunkChanges` holds:
    - `deletes` (S \ D, exact row identity)
    - `inserts` (D \ S, sorted by `(bucket, entity_id, kafka_timestamp, recorded_at)`)
    - `updates` (S ∩ D with a different `message_type` or `metadata`)
    - `generalUpdates`
    - per-(type, id) `+n/−n` deltas
    - the counts
  - `ApplyOutcome ChunkApply.apply(ChunkChanges, Chunk, Deadline)`, where `ApplyOutcome` is one of
    `APPLIED(counts)`, `CHANGED` (re-plan), `TOO_SLOW` (halve) or `CONFLICT` (retry).
  - `boolean ChangeCheck.changedSince(Connection, long planSnapshot, Set<String> tables)`.

Rules (spec §11.5 step 4, §11.6, §11.7, §11.8, delta 5.3):

- `ChunkApply` submits **one** maintenance task. Inside it, on the drain connection:
  1. `BEGIN`.
  2. Run `ChangeCheck`. Only deletes and updates since the plan snapshot count, and a missing snapshot counts as
     changed. On a change, roll back and return `CHANGED`.
  3. Read the ledger, truncation watermarks and retention cutoffs. Drop skipped rows.
  4. Delete, then insert (one `INSERT` per type per chunk, sorted), then update, then the general rows. Metadata is
     bound through `MetadataColumn`, exactly as the writers do.
  5. `COMMIT`.
- The task checks the `Deadline` after each statement. If the rest can't fit, it rolls back and returns `TOO_SLOW`.
  The budget is `pause-max`.
- A DuckLake commit conflict returns `CONFLICT`.
- **Watchdog (delta 5.3 step 6):** if one statement outlives the budget plus 1 s, a watchdog on the job thread
  cancels it through the drain connection's cancel handle, and the task returns `TOO_SLOW` after the rollback. If the
  probe test shows cancelling on the drain connection is unsafe, drop the watchdog and issue the deletes, inserts and
  updates per bucket, so each statement stays small. Record the choice in the commit message.
- `RejectedExecutionException` from `submitMaintenance` is an enqueue failure for the caller (Task 9).
- **Erasure checks** are batched: compute digests in Java for the chunk's distinct (type, id), then run one
  `SELECT … WHERE entity_type = ? AND (key_id, id_digest) IN (…)` per type inside the task. Add
  `ErasureLedger.erasedAmong(Connection, String type, Set<String> ids) -> Set<String>` for it.

- [ ] **Step 1: Write the failing tests.**
  - `ChunkDiffTest`, `@MethodSource` cases:
    - identical → empty diff;
    - id changed → one delete and one insert;
    - message type changed → update;
    - duplicate copies that match → all kept;
    - erased id → skipped, and its general row gets NULL metadata;
    - expired;
    - truncated.
  - `ChangeCheckProbeTest`:
    - an append, a flush and a merge after the snapshot → false;
    - a delete or an update → true;
    - an expired snapshot → true.
  - `ChunkApplyTest`:
    - `appliesDiff`;
    - `noOpRebuildWritesNothing` (Review Focus 1: rows recorded under R, rebuilt under R, give a zero diff and no new
      data or delete files);
    - `tooSlowRollsBack`, with a 1 ms budget, leaves the table unchanged;
    - `watchdogCancelsLongStatement`: the drain connection stays usable and the next recorder batch commits;
    - `recorderDuringApplyLosesNothing` (Review Focus 2: a recorder submits batches while the task runs; all are
      committed afterwards, there is no conflict, and `known_entities` counts include them).
- [ ] **Step 2: Run** each class with `mvn -q test -Dtest=<Class>`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** all three classes and `ErasureLedger*` tests. Everything passes.
- [ ] **Step 5: Commit** with message `Reroute: chunk diff and apply through the write channel`.

### Task 7: `known_entities` deltas and the whole-topic rebuild

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/reroute/KnownEntityDeltas.java`.
- Modify: `joxette-service/src/main/java/com/joxette/replay/CassetteLifecycleService.java`. Add
  `long rebuildKnownEntities(Set<String> entityTypes)`, which limits the existing scan to those types' tables and
  keeps `known_entities_rebuilds` recording.
- Test: `joxette-service/src/test/java/com/joxette/reroute/KnownEntityDeltasTest.java`.

**Interfaces:**
- Consumes: Task 6's per-(type, id) deltas and the inserted rows' `recorded_at`/`message_type`/topic.
- Produces: `DeltaResult KnownEntityDeltas.apply(ChunkChanges, Connection rerouteConn)`, returning
  `{approximate, stale}`.

Spec §11.9 as amended by delta 5.3:

- Write on the shared connection inside `synchronized(duckDB)`. Each delta is one statement:
  `message_count = message_count + ?`.
- An id whose count reaches ≤ 0 is deleted only when an unpruned `EXISTS` on the reroute connection finds no row.
  Otherwise its count is set to 1 and the result is `approximate`.
- Bounds are only widened.
- An overlapping `known_entities_rebuilds` row makes the result `approximate`.

- [ ] **Step 1: Write the failing tests.**
  - `countsCommuteWithIngest`: deltas and concurrent `upsertBatch` calls on the same ids (2 virtual threads) give the
    exact final `message_count`.
  - `zeroWithRowsLeftIsApproximate`.
  - `zeroWithoutRowsDeletes`.
  - `rebuildForTypesTouchesOnlyThem`.
- [ ] **Step 2: Run** `mvn -q test -Dtest=KnownEntityDeltasTest`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** it and `CassetteLifecycleService*` tests. Everything passes.
- [ ] **Step 5: Commit** with message `Reroute: known_entities deltas and per-type rebuild`.

### Task 8: Runner orchestration, lifecycle and observability

**Files:**
- Create in `joxette-service/src/main/java/com/joxette/reroute/`:
  - `RerouteRunner.java`, with an interface plus a `LocalRerouteRunner` implementation
  - `RerouteMetrics.java`
  - `RerouteCleanup.java`, the daily cleanup of terminal jobs older than `history-days`
- Modify:
  - `RerouteJobService` (replace the Task 3 no-op)
  - startup wiring: `markRunningInterrupted()` when the application is ready
  - the compaction trigger use (`SingletonThresholdCompactionTrigger` targets `<type>` and `general:<topic>`)
- Test: `joxette-service/src/test/java/com/joxette/reroute/RerouteRunnerTest.java`, an integration test on a real
  lake with a recorder running.

**Interfaces:**
- Consumes: Tasks 1–7.
- Produces:
  - `void RerouteRunner.start(String jobId)`. It runs on a `BackgroundTaskRegistry` virtual thread, at most
    `max-concurrent` at once.
  - Metrics, per spec §11.13 minus the cross-node pause meters:
    - `joxette.reroute.rows{topic,outcome}`
    - `joxette.reroute.chunk{topic}`
    - `joxette.reroute.pause{topic,phase=apply}`
    - `joxette.reroute.conflicts{topic}`
    - gauge `joxette.reroute.active`
  - Span `joxette.reroute` with `joxette.maintenance=true`.

Loop: capture the pin, then `WAITING_CONFIG` (`RulesGate`), then for each segment: plan, then for each chunk:

1. If cancel was requested, stop.
2. If `stillCurrent` is false, end `SUPERSEDED`.
3. If the write sink is not HEALTHY, wait in `WAITING_SINK`.
4. Read the chunk and compute D.
5. Lock, waiting in `WAITING_LOCK`, up to `lock-wait`.
6. `ChunkApply`.
7. Release the locks after the outcome is known.
8. Apply the deltas.
9. Update progress.
10. Wait `pause-min-gap`.

After each segment, trigger compaction. Whole-topic jobs then go to `REBUILDING_KNOWN_ENTITIES`, then `SUCCEEDED`.

Outcomes:

| Outcome | Action |
|---|---|
| `CHANGED` | Re-plan the rest of the segment. |
| `TOO_SLOW` | Halve the chunk. A single message that is still too slow fails the job with reason `chunk-too-slow`. |
| `CONFLICT` | Retry 5× with backoff from 200 ms, doubling, then halve. After `max-chunk-attempts` the job is `INTERRUPTED`. |
| Enqueue failure | After `max-enqueue-failures` in a row the job is `INTERRUPTED`. |

Chunk size starts at 2 000 and is resized after each apply to about half the budget, capped at `chunk-messages`.
Logs follow spec §11.13: INFO at start, every 10 chunks and at the end; WARN on `INTERRUPTED`, `SUPERSEDED` and stale
counts.

- [ ] **Step 1: Write the failing tests.**
  - `wholeTopicSucceeds`.
  - `cancelBetweenChunks`.
  - `restartThenResumeIsIdempotent` (Review Focus 3).
  - `saveDuringJobSupersedes` (Review Focus 5).
  - `lockBusyWaitsThenProceeds`: a held `entity:<type>` lock gives `WAITING_LOCK`; after release the job completes.
  - `sinkDegradedWaits`.
  - `chunkResizesTowardHalfBudget`.
  - `compactionRequestedPerSegment`.
- [ ] **Step 2: Run** `mvn -q test -Dtest=RerouteRunnerTest`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** it, then Tasks 3–7's classes again. Everything passes.
- [ ] **Step 5: Commit** with message `Reroute: runner, lifecycle and metrics`.

### Task 9: End-to-end equivalence and safety

**Files:**
- Test: `joxette-service/src/test/java/com/joxette/it/RerouteEquivalenceIT.java`. Testcontainers Kafka, real
  recorders, embedded catalog.

These are the spec §8 tests that span the whole pipeline:

- `equalsFreshIngest`: `@ParameterizedTest` over modes `general`, `both`, `entity_only`.
  1. Record the fixture under R1.
  2. Save R2 (a reordered matcher, a changed path, a new tagging rule, a new indexed field).
  3. Run a `wholeTopic` job.
  4. Record the same messages into a second, fresh topic under R2.
  5. Compare general rows, entity rows and `known_entities`, order-insensitive. Exclude `recorded_at` and
     `first_seen`/`last_seen`. Compare `message_count`, `source_topics` and `last_message_type` exactly.
- `erasedIdIsNotRecreated`: erase an id under R1, rebuild under R2 → the id is absent, and its general rows have NULL
  metadata.
- `truncatedRowsStayGone` and `expiredRowsAreNotRestored`.
- `segmentsWithLoweredCap`: `max-window-messages=500` on a 2 000-message fixture → several segments, `SUCCEEDED`, and
  equal to fresh ingest.
- `refusedOnQuackCatalog` (`409 multi-process-catalog`).

Steps:

- [ ] **Step 1: Write the tests.**
- [ ] **Step 2: Run** `mvn -q test -Dtest=RerouteEquivalenceIT`. Fix the defects it finds in the task that owns the
  code (separate commits).
- [ ] **Step 3: Commit** with message `Reroute: end-to-end equivalence and safety tests`.

### Task 10: Benchmark on W7 and defaults

**Files:**
- Create: `joxette-service/src/test/java/com/joxette/bench/RerouteBenchmark.java` (`@Tag("benchmark")`).
- Create: `docs/benchmarks/2026-12-12-rebuild.md`.
- Modify: the `JoxetteProperties.Reroute` defaults, only if the measurements require it.

Measure a whole-topic job on the W7 tier (7 days, about 1.4 M rows) of the fixture seed, local disk and rustfs, with
a recorder running:

- messages per hour;
- the time split between planning, reading + D, the apply task, deltas and compaction;
- the longest recording stall per chunk;
- entity-table file count and average size before, after the job, and after its compactions.

Run: `mvn -pl joxette-service -Pbench test -Dtest=RerouteBenchmark -Dbench.tier=W7
-Dbench.seed=<repo>/.claude/worktrees/index-bench/target/bench-data/fixture-seed.ndjson`. The seed stays out of the
repo.

- [ ] **Step 1: Write the benchmark.**
- [ ] **Step 2: Run** it on both storages and record the results in the doc.
- [ ] **Step 3: Decide two things in the doc.**
  - The `chunk-messages` default: keep 50 000 unless the apply can't fit `pause-max` at half budget.
  - Phase 2: worth planning when reading + D is more than half the job time. State the number.
- [ ] **Step 4: Commit** with message `Reroute: W7 benchmark and defaults`.

### Task 11: UI: dialog, progress, history

**Files:**
- Create: `ui/src/lib/rerouteJobs.ts`, holding the types mirroring `RerouteJob` and TanStack Query hooks
  `useRerouteJobs(topic)`, `useRerouteJob(id)` and `useStartReroute()`.
- Create: `ui/src/components/rules/RerouteDialog.tsx` and `RerouteProgress.tsx`.
- Modify:
  - `ui/src/components/rules/SaveSummaryDialog.tsx`: "Save, then re-route a window…"
  - `ui/src/components/rules/RuleEditor.tsx`: header action "Re-route a window…"
  - the topic settings route: progress panel and the last 20 jobs
- Test: `ui/src/components/rules/RerouteDialog.test.tsx` and `RerouteProgress.test.tsx`.

The dialog follows spec §11.14 with the delta 5.6 changes:

- **Range choice:** From/To, or "All recorded history (from <oldest> to now)". The oldest comes from
  `/v1/timeline/range`.
- **Whole topic:** hides the scope checkboxes and sends `wholeTopic: true`.
- **Pre-ledger warning:** the checkbox shows when the start is before `installed_at`, using the §11.7 text.
- **Recording pause text:** "While the job runs, recording pauses for up to 2 s at a time, at most every 10 s." It
  covers all topics, since the pause is the write channel.
- **Single process:** Start is disabled, with "Rebuilds run only with the embedded catalog for now", when
  `/config/runtime` reports a non-embedded catalog backend. Add the backend there if it is absent.
- **Errors:** a `409`/`412` shows its reason.
- **Progress:** segment line "segment 3 of 12, <from> – <to>", message counts, a progress bar with `aria-valuenow`,
  the waiting reason, and Cancel. Poll every 2 s while not terminal.
- **After the job:** summary counts and `knownEntitiesApproximate`/`Stale` → "Rebuild known entities". `INTERRUPTED`
  offers Resume.
- **Older servers:** hide the actions when `GET /v1/reroute-jobs` is a `404`.

- [ ] **Step 1: Write the failing tests.**
  - `wholeTopicHidesScopeAndSendsFlag`.
  - `preLedgerCheckboxRequired`.
  - `disabledOnNonEmbeddedCatalog`.
  - `progressShowsSegmentAndPolls`, with fake timers.
  - `interruptedOffersResume`.
- [ ] **Step 2: Run** `cd ui && pnpm vitest run src/components/rules/RerouteDialog.test.tsx`, then the progress test.
  Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Check and clean up.** Run both tests, `pnpm exec tsc -b`, `rm -f tsconfig.tsbuildinfo`, then
  `pnpm vitest run src/components/rules`. Everything passes.
- [ ] **Step 5: Commit** with message `Reroute UI: dialog, progress and history`.

### Task 12: Docs

**Files:**
- Modify:
  - `docs/metadata-index.md`: replace "No backfill" with the rebuild. Add the job as the fifth path that removes
    entity rows while general rows stay (§11.6), and note that `written_from` is a flag, not a time bound.
  - `CLAUDE.md`: the REST table, a short "Rebuild (re-route jobs)" paragraph under the Metadata Index notes, and the
    `joxette.reroute.*` properties.
  - `docs/superpowers/specs/2026-12-09-matcher-editor-design.md` §11: a status line saying "single-process build
    shipped per 2026-12-12 delta; cluster still blocked on §19".

- [ ] **Step 1: Write the docs.**
- [ ] **Step 2: Check the docs.** `grep -n "No backfill" docs/metadata-index.md` returns nothing. Every
  `joxette.reroute.*` property in `JoxetteProperties.Reroute` appears in CLAUDE.md.
- [ ] **Step 3: Commit** with message `Docs: rebuild (re-route jobs), single process`.
