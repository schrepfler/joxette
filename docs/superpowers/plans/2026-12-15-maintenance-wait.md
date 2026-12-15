# Waiting Behind Write-Channel Maintenance Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A GDPR erase from the UI rides out busy maintenance for up to 3 minutes without any request exceeding 45 s; retention waits 3 minutes for the drain; paused flushes log how many data files had pending deletes.

**Architecture:** The server gives each GDPR request one deadline (`joxette.erasure.request-wait`, 45 s) shared by its drain pieces and tags the "busy" answers with stable `reason`s and `Retry-After`. The UI repeats the `DELETE` on those reasons for up to 3 min. Retention's drain-start wait goes to 3 min. A catalog count of data files with pending inlined deletions is read before each paused flush and added to its log line.

**Tech Stack:** Java 25, Spring Boot 4, DuckDB 2.0.1 / DuckLake, JUnit 5 + AssertJ + Awaitility; React + TanStack Query, Vitest.

**Spec:** `docs/superpowers/specs/2026-12-15-maintenance-wait-design.md`

## Global Constraints

- Work in worktree `.claude/worktrees/maintenance-wait`, branch `maintenance-wait`. Never commit on `main`; never push.
- Maven: `export JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal; unset JDK_JAVA_OPTIONS`; `mvn` (no `mvnw`); one test class per run: `mvn -q -pl joxette-service -Dtest=<Class> test` (add `-am -Dsurefire.failIfNoSpecifiedTests=false` if `joxette-core` changed). Results in `joxette-service/target/surefire-reports/`.
- UI: `pnpm` only (never npm). Tests: `pnpm --dir ui exec vitest run <path>`.
- Tests: Awaitility, never `Thread.sleep` before an assertion; prefer `@ParameterizedTest` for same-shape cases.
- Request budget default **45 s**, property **`joxette.erasure.request-wait`** (Duration).
- Reasons, exactly: **`maintenance-busy`** (503), **`erasure-running`** (503), **`table-locked`** (409). Header **`Retry-After: 5`** on those three answers only.
- UI retry window **3 minutes** from the first attempt; wait = `Retry-After` seconds, default 5.
- Retention `DRAIN_START_TIMEOUT` = **3 min**.
- An erasure must never be logged with its entity id.
- Commit messages end with:
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`
  `Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4`
- Never commit: `claude-session.txt`, `claude_session.txt`, `ui/tsconfig.tsbuildinfo`, `package-lock.json`, `target/`, `test-results`, `playwright-report`, `.superpowers/`, `application-local.yml`.

## Review Focus

1. A second attempt while the first attempt's drain work is still running finds the compaction lock held → must be `409 table-locked` (retryable), not a bare 409 the UI shows as an error. (Task 2 test `aRetryWhileThePreviousErasureStillRuns_isTableLocked`.)
2. Time spent before the drain (ledger write, lock acquisition, the off-drain first step) counts toward the 45 s, so the request never exceeds the budget. (Task 2 test `twoDrainPiecesShareOneRequestDeadline`.)
3. `503 erasure-not-recorded` and commit-conflict `409` must not be retried by the UI. (Task 3 parameterized test.)
4. The user leaves the entity page mid-retry: retries stop, no toast/navigation fires on an unmounted page. (Task 3 test `stopsWhenAborted`.)
5. A table with no inlined deletions (no `ducklake_inlined_delete_<id>` table) or a non-embedded catalog: the pending-delete count is 0 / unknown and the flush still runs. (Task 5 tests.)

---

### Task 1: `Retry-After` on problem responses

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/api/error/JoxetteException.java`
- Modify: `joxette-service/src/main/java/com/joxette/api/error/GlobalExceptionHandler.java` (`handleJoxette`)
- Test: `joxette-service/src/test/java/com/joxette/api/error/GlobalExceptionHandlerTest.java`

**Interfaces:**
- Produces: `JoxetteException withRetryAfter(java.time.Duration after)` (returns `this`, like `withReason`; subclasses may narrow); `java.time.Duration retryAfter()` (null when unset). The handler sets `Retry-After: <whole seconds, rounded up, min 1>` when set.

- [ ] **Step 1: Write the failing tests** in `GlobalExceptionHandlerTest`:
  - `retryAfterIsSentAsWholeSeconds`: `new UpstreamUnavailableException("busy").withRetryAfter(Duration.ofSeconds(5))` → response header `Retry-After` = `"5"`, status 503, body `reason` unchanged.
  - `noRetryAfterHeaderByDefault`: an exception without it → no `Retry-After` header.
- [ ] **Step 2: Run** `-Dtest=GlobalExceptionHandlerTest` → the two new tests fail (method missing / header absent).
- [ ] **Step 3: Implement** the two methods and the header in `handleJoxette` (`ResponseEntity.status(..).header(HttpHeaders.RETRY_AFTER, ..)`).
- [ ] **Step 4: Run** `GlobalExceptionHandlerTest` and `ProblemReasonExtensionTest` → PASS.
- [ ] **Step 5: Commit** `Problem responses: optional Retry-After header`.

### Task 2: GDPR erase — one request deadline and stable reasons

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/config/JoxetteProperties.java` (new nested `Erasure` class + `getErasure()`)
- Modify: `joxette-service/src/main/java/com/joxette/replay/CassetteLifecycleService.java` (`ERASE_TIMEOUT`, `setEraseTimeout`, `deleteEntityFromCassette`, `onDrain`, the queue-full and lock `throw`s in this method only)
- Modify: `joxette-service/src/main/java/com/joxette/replay/CassetteController.java` (OpenAPI `@ApiResponse`s of `DELETE /cassettes/entities/{entity_type}/{entity_id}`), regenerated OpenAPI file via `SpringDocIT`
- Modify: `joxette-service/src/main/resources/application.yml` (commented `erasure.request-wait: 45s` line with a one-line explanation)
- Test: `joxette-service/src/test/java/com/joxette/replay/CassetteLifecycleServiceScrubTest.java`

**Interfaces:**
- Consumes: Task 1 `withRetryAfter(Duration)`.
- Produces: `JoxetteProperties.Erasure#getRequestWait(): Duration` (default `Duration.ofSeconds(45)`), bound at `joxette.erasure.request-wait`. `CassetteLifecycleService.setEraseTimeout(Duration)` stays as the test seam but now sets the whole-request budget (rename the field/constant to `requestWait` / `DEFAULT_REQUEST_WAIT`; keep the setter name so existing tests compile, Javadoc updated).

Behaviour (spec §1): the deadline is taken when `deleteEntityFromCassette` starts; each `onDrain` waits `max(0, deadline - now)`. Map:
- not started at the deadline / queue full → `UpstreamUnavailableException` `.withReason("maintenance-busy").withRetryAfter(5 s)`; detail text as today.
- still running at the deadline → `.withReason("erasure-running").withRetryAfter(5 s)`; locks released when the task ends, as today.
- `compactionLocks.tryAcquireExclusive` false (both sites in this method) → `ConflictException.compactionInProgress(target).withReason("table-locked").withRetryAfter(5 s)`.
- Interrupted waits keep today's messages and get `erasure-running` / `maintenance-busy` by the same started/not-started split.

- [ ] **Step 1: Write the failing tests** in `CassetteLifecycleServiceScrubTest` (reuse `open`, `fixture`, `writeChannel`, `setDrainWorkHook`, `awaitQuietly`):
  - Extend the existing "did not start" test (around line 546): also assert `((JoxetteException) e).reason()` = `"maintenance-busy"` and `retryAfter()` = `Duration.ofSeconds(5)`.
  - Extend `anInterruptedWaitForRunningErasureWork_keepsTheLocksUntilItEnds`: reason `"erasure-running"`.
  - New `aRunningErasurePastTheDeadline_isErasureRunning`: drain hook blocks on a latch, `setEraseTimeout(300 ms)` → 503 reason `erasure-running`; after release the rows are gone (Awaitility).
  - New `aRetryWhileThePreviousErasureStillRuns_isTableLocked`: first request ends `erasure-running` (as above, hook still blocking); a second `deleteEntityFromCassette("order","o-1")` → `ConflictException` reason `table-locked`, `retryAfter()` 5 s; after release a third call succeeds.
  - New `twoDrainPiecesShareOneRequestDeadline`: force the path that uses both drain pieces (the indexed fixture already does: general-tables lookup + scrub/delete), drain hook delays each piece ~200 ms, `setEraseTimeout(300 ms)` → fails `erasure-running` or `maintenance-busy`, and the call returns in < 1 s measured with `System.nanoTime()` (with per-piece waits it would take ≥ 600 ms + work).
  - New `aMergeHoldingTheEntityLock_isTableLocked`: hold `CompactionLockManager.targetForEntityType("order")` → 409 reason `table-locked`.
- [ ] **Step 2: Run** `-Dtest=CassetteLifecycleServiceScrubTest` → new assertions fail.
- [ ] **Step 3: Implement** the property class, deadline and reasons. The service reads `properties.getErasure().getRequestWait()` at construction (null-safe default 45 s).
- [ ] **Step 4: Run** `CassetteLifecycleServiceScrubTest`, then `CassetteLifecycleServiceLedgerTest`, `CassetteLifecycleServiceCompactionExclusionTest`, `CassetteControllerProblemDetailTest` one at a time → PASS.
- [ ] **Step 5: OpenAPI:** document the three reasons and `Retry-After` on the endpoint's 503/409 `@ApiResponse`s; run `SpringDocIT` (as for `87861bee`) and include the regenerated spec file it writes.
- [ ] **Step 6: Commit** `GDPR erase: one request deadline (joxette.erasure.request-wait, 45 s), retryable reasons and Retry-After`.

### Task 3: UI — retry the erase while maintenance is busy

**Files:**
- Modify: `ui/src/api/client.ts` (`cassettesApi.deleteEntity` throws `ApiProblem`, carrying `Retry-After`)
- Modify: `ui/src/api/ruleEditor.ts` (`ApiProblem` gains `readonly retryAfterSeconds: number | null`, optional 3rd constructor arg)
- Create: `ui/src/api/eraseRetry.ts`
- Create: `ui/src/api/eraseRetry.test.ts`
- Modify: `ui/src/routes/entities/$entityType/$entityId.tsx` (`deleteMutation` and the "Delete All Data (GDPR)" button, around lines 206 and 377)

**Interfaces:**
- Produces, in `eraseRetry.ts`:
  - `export const RETRYABLE_ERASE: ReadonlyArray<{ status: number; reason: string }>` = 503 `maintenance-busy`, 503 `erasure-running`, 409 `table-locked`.
  - `export const ERASE_RETRY_WINDOW_MS = 180_000`
  - `export async function eraseWithRetry<T>(attempt: () => Promise<T>, opts: { signal?: AbortSignal; onWaiting?: (e: ApiProblem, attemptNo: number) => void; now?: () => number; sleep?: (ms: number, signal?: AbortSignal) => Promise<void> }): Promise<T>` — calls `attempt`; on a retryable `ApiProblem` calls `onWaiting`, sleeps `(retryAfterSeconds ?? 5) * 1000`, repeats while `now() - start < ERASE_RETRY_WINDOW_MS`; then rethrows the last error wrapped as `EraseGaveUp`. Any other error is rethrown at once. An aborted signal rejects with the abort reason and stops.
  - `export class EraseGaveUp extends Error { readonly last: ApiProblem }`.

- [ ] **Step 1: Write the failing tests** in `eraseRetry.test.ts` (fake `now`/`sleep`, no real timers):
  - `retriesEachRetryableReasonThenSucceeds` (`it.each` over the 3 reasons): attempt fails once with that problem, then resolves → result returned, `onWaiting` called once, sleep called with 5000.
  - `honoursRetryAfter`: problem with `retryAfterSeconds: 2` → sleep(2000).
  - `doesNotRetryOtherErrors` (`it.each`): 503 `erasure-not-recorded`, 409 with no reason, 500, a plain `Error` → rejected after one attempt.
  - `givesUpAfterThreeMinutes`: always busy; `now` advances 5000 per sleep → rejects with `EraseGaveUp` whose `last.reason` is `maintenance-busy`; attempts = 37 (at 0, 5, …, 180 s). Rule: after a retryable failure, give up when `now() - start >= ERASE_RETRY_WINDOW_MS`, otherwise sleep and try again.
  - `stopsWhenAborted`: abort during the sleep → rejects, no further attempt.
- [ ] **Step 2: Run** `pnpm --dir ui exec vitest run src/api/eraseRetry.test.ts` → FAIL (module missing).
- [ ] **Step 3: Implement** `eraseRetry.ts`, the `ApiProblem` field and `deleteEntity` throwing `ApiProblem` (parse the problem JSON when the body is JSON; `Retry-After` header as integer seconds).
- [ ] **Step 4: Wire the page:** `deleteMutation.mutationFn` = `eraseWithRetry(() => cassettesApi.deleteEntity(..), { signal, onWaiting })` with an `AbortController` aborted on unmount. While waiting: button disabled, label **"Waiting for maintenance…"**, and below it: **"Joxette is finishing a flush or rebuild step before it can erase this entity. Leaving this page is safe: the erase is recorded and can be repeated."** On `EraseGaveUp`: error toast **"The erase could not finish within 3 minutes because maintenance kept the database busy. Try again later; repeating it is safe."**, or when `last.reason === 'erasure-running'`: **"The erase is still running and will finish; repeat it later to confirm."** Abort → no toast.
- [ ] **Step 5: Run** the new test, then `pnpm --dir ui exec vitest run src/components/rules` (other `ApiProblem` users) and `pnpm --dir ui exec tsc --noEmit -p ui` → PASS / no errors.
- [ ] **Step 6: Commit** `UI: retry a GDPR erase for up to 3 minutes while maintenance is busy` (do not add `ui/tsconfig.tsbuildinfo`).

### Task 4: Retention waits 3 minutes for the drain

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/compaction/RetentionService.java:531-537`
- Test: `joxette-service/src/test/java/com/joxette/compaction/RetentionScrubTest.java` (or the retention test that covers `onTheDrain`; find with `grep -l setDrainTaskHook`)

- [ ] **Step 1: Write the failing test** `drainStartWaitIsThreeMinutes`: `assertThat(RetentionService.DRAIN_START_TIMEOUT).isEqualTo(Duration.ofMinutes(3))`.
- [ ] **Step 2: Run** → FAIL (60 s).
- [ ] **Step 3: Implement:** the constant and its Javadoc ("not started within 3 min …").
- [ ] **Step 4: Run** the retention test class → PASS.
- [ ] **Step 5: Commit** `Retention: wait up to 3 min for the drain before skipping a type`.

### Task 5: Paused flushes log pending delete files

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/compaction/CassetteCatalogStats.java`
- Modify: `joxette-service/src/main/java/com/joxette/compaction/InlinedFlusher.java` (`flush` loop, `flushPaused`)
- Modify: `joxette-service/src/main/java/com/joxette/reroute/JobFlush.java` (`flush(String table)`)
- Test: `joxette-service/src/test/java/com/joxette/compaction/CassetteCatalogStatsTest.java` (create if absent), `InlinedFlusherTest.java`

**Interfaces:**
- Produces: `public static long CassetteCatalogStats.pendingDeleteFiles(Connection conn, String tableName)` — `count(DISTINCT file_id)` from `__ducklake_metadata_lake.ducklake_inlined_delete_<table_id>` (flushed deletions are deleted from that table by DuckLake, so every row is pending), `table_id` from `__ducklake_metadata_lake.ducklake_table` (`table_name = ?`, `end_snapshot IS NULL`, schema `main`). Returns **0** when the table has no inlined-delete table, **-1** when the read fails (DEBUG log, never throws).

Log format (both paths), appended to the existing result line: `(… data files had pending deletes)`, e.g. `Flushed 18000 inlined rows of entity_order with recording paused for 12840 ms (256 data files had pending deletes)`; omit the parenthesis when the count is -1. The count is read on the caller's connection **before** the task is queued (never inside the pause): `InlinedFlusher` passes its `conn` into `flushPaused`; `JobFlush` uses the job's own connection. `JobFlush`'s success line moves from DEBUG to INFO when the pause took ≥ 2000 ms (same threshold as `InlinedFlusher.RETRY_IF_ATTEMPT_UNDER_MS`), else stays DEBUG.

- [ ] **Step 1: Write the failing tests** in `CassetteCatalogStatsTest` (real DuckLake via `DuckDBTestSupport.newDuckLakeConnection`, a table partitioned into 8 buckets, flushed to Parquet):
  - `noInlinedDeletes_isZero`.
  - `countsDataFilesWithPendingDeletes`: delete one row in each of 3 buckets → 3; after `ducklake_flush_inlined_data` → 0.
  - `unknownTable_isZero`; `brokenConnection_isMinusOne` (closed connection).
- [ ] **Step 2: Write the failing log test** in `InlinedFlusherTest`: with an `ListAppender` (Logback) on `InlinedFlusher`, a paused flush of a table with pending deletes whose `PausedFlush` stub takes ≥ 2 s worth of fake `nanoTime` (the class already has a `nanoTime` seam) → the INFO line contains `data files had pending deletes`.
- [ ] **Step 3: Run** both classes → FAIL.
- [ ] **Step 4: Implement** `pendingDeleteFiles`, the `flushPaused(conn, …)` change and the `JobFlush` change.
- [ ] **Step 5: Run** `CassetteCatalogStatsTest`, `InlinedFlusherTest`, then `RerouteRunnerTest` → PASS.
- [ ] **Step 6: Commit** `Paused flushes log how many data files had pending deletes`.

### Task 6: Docs

**Files:**
- Modify: `CLAUDE.md` (Compaction → "What Gets Compacted" sentence "a GDPR erase queued behind it can time out (30 s, `503`, nothing deleted)"; REST → Cassette Lifecycle `DELETE` row; "Deletion ledger" paragraph), `docs/error-handling.md` (reason catalog), `docs/superpowers/followups/2026-12-13-rebuild-deferred.md` (mark the two items done, link #2038 and the spec)

- [ ] **Step 1:** CLAUDE.md: the GDPR delete waits up to `joxette.erasure.request-wait` (45 s) per request, then `503 maintenance-busy` / `503 erasure-running` / `409 table-locked` with `Retry-After: 5`; the UI repeats for up to 3 min; retention waits 3 min; paused-flush log line names pending delete files; flushes with pending deletes are slow on object storage because DuckLake writes delete files one at a time (duckdb/ducklake#2038), insert-only flushes ~1 s.
- [ ] **Step 2:** `docs/error-handling.md`: add the three reasons with status and meaning.
- [ ] **Step 3:** follow-ups doc: status of both items.
- [ ] **Step 4: Run** `FlushProgressCanaryTest` once more (sanity) → PASS.
- [ ] **Step 5: Commit** `Docs: waiting behind maintenance (GDPR retries, retention, paused-flush log)`.
