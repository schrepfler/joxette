# Rebuild follow-ups 2 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Close the rebuild's remaining open items: background flushes that lose commit conflicts to the recorder, the dialog's missing duration estimate, and the two unmeasured numbers (job flush pause with object-storage latency, the `chunk-messages` default).

**Architecture:** `InlinedFlusher` retries a flush that lost a DuckLake commit conflict, with a short doubling backoff. A new read-only `GET /v1/reroute-jobs/estimate` counts the source messages of a window (or the whole topic) and turns them into a duration at a configured rate; the dialog shows it. The benchmark gains a latency-profile switch; runs with it decide `flush-rows` guidance and `chunk-messages`.

**Tech Stack:** Java 25, Spring Boot 4, DuckDB 2.0.1 + DuckLake (embedded catalog), JUnit 5, Awaitility, Testcontainers (rustfs + Toxiproxy); UI React + TanStack Query, vitest, pnpm.

**Spec:** `docs/superpowers/followups/2026-12-13-rebuild-deferred.md` (open items: F12 remainder, F10 estimate line, benchmark), `docs/superpowers/specs/2026-12-12-rebuild-single-process-design.md` §5.6 ("The duration estimate uses phase 1's measured rate"), `docs/superpowers/specs/2026-12-09-matcher-editor-design.md` §11.14 (dialog).

## Global Constraints

- `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal`, `unset JDK_JAVA_OPTIONS`, `mvn` (no mvnw), one test class at a time (`mvn -pl joxette-service test -Dtest=<Class>`).
- Every JDBC call on the shared `Connection duckDB` runs inside `synchronized(duckDB)`; a `duplicate()` connection is synchronized on itself. After a failed statement, `DuckDbSession.rollbackQuietly(conn, "<what>")`.
- Never log entity ids. Awaitility, never `Thread.sleep` before an assertion. Prefer `@ParameterizedTest`.
- Problem responses follow `docs/error-handling.md`. Writes need `X-API-Key`; the estimate is a read.
- pnpm only for the UI.
- Commit trailers on every commit:
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`
  `Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4`
- Never commit `target/`, `.superpowers/`, `ui/tsconfig.tsbuildinfo`, `package-lock.json`, bench data.

## Review Focus

- A flush that keeps losing conflicts must stop after its attempts and leave the rows inlined (never loop, never fail the caller).
- A retry must not run while the table's compaction lock is released between attempts by another holder (retries stay inside the one lock hold).
- The estimate for an empty window or empty topic must be 0 messages / 0 s, not an error; a window over a missing table must not 500.
- The estimate must use the same source the job reads (general table for `general`/`both`, routed + `sourceTypes` entity tables for `entity_only`).
- The dialog must keep working when the estimate request fails (no estimate line, Start still enabled).

---

### Task 1: InlinedFlusher retries commit conflicts

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/compaction/InlinedFlusher.java`
- Test: `joxette-service/src/test/java/com/joxette/compaction/InlinedFlusherTest.java`

**Interfaces:**
- Produces: `InlinedFlusher.flush(...)` unchanged signature; `FlushResult` gains `int conflictRetries`. Constants `MAX_ATTEMPTS = 4`, first backoff `100 ms`, doubling.

- [ ] **Step 1: Write the failing tests.** Add a package-private seam on `InlinedFlusher` (e.g. a `FlushCall` functional interface defaulting to the real `CALL`) so a test can make the first N attempts throw an `SQLException` whose message contains `Transaction conflict`. Tests (`@ParameterizedTest` over N = 1, 3): the flush succeeds on attempt N+1, `conflictRetries == N`, the lock is acquired once and released once. N = 4: the table lands in `failed`, rows stay inlined, lock released, no exception escapes. A non-conflict `SQLException` is not retried (one attempt, in `failed`).
- [ ] **Step 2: Run, expect FAIL.**
- [ ] **Step 3: Implement.** Inside the one lock hold, retry the flush on `DuckDbErrors.isCommitConflict` up to `MAX_ATTEMPTS` with `rollbackQuietly` after each failure and a sleep of 100 ms doubling between attempts (the monitor is NOT held while sleeping). Log each retry at DEBUG, the give-up at WARN with the table name.
- [ ] **Step 4: Run `InlinedFlusherTest`, `CompactionServiceTest`: expect PASS.**
- [ ] **Step 5: Commit** `Flushes: retry an inlined flush that lost a commit conflict`.

### Task 2: Duration estimate (backend + dialog)

**Files:**
- Modify: `reroute/RerouteJobController.java`, `reroute/RerouteJobService.java` (or a new `reroute/RerouteEstimator.java`), `config/JoxetteProperties.java` (`Reroute.estimateMessagesPerHour`, default `350000`), `ui/src/lib/rerouteJobs.ts`, `ui/src/components/rules/RerouteDialog.tsx`
- Test: `RerouteJobControllerTest` (or a new `RerouteEstimatorTest`), `RerouteDialog.test.tsx`

**Interfaces:**
- Produces: `GET /v1/reroute-jobs/estimate?topic=<t>&from=<iso>&to=<iso>` or `?topic=<t>&wholeTopic=true` [`&sourceTypes=a,b`] → `200 {"messages": long, "estimatedSeconds": long, "messagesPerHour": long}`. `400` for an invalid window/topic (same validation as `POST /reroute-jobs`, without the scope/expected/pre-ledger checks). No `X-API-Key` needed.
- UI: `useRerouteEstimate(topic, range)` (TanStack Query, enabled once the range is valid) and the dialog line `About {messages} messages, about {duration} at the measured rate.` with duration formatted as minutes under 2 h, else hours with one decimal.

- [ ] **Step 1: Write the failing tests.** Backend: estimate over a window on a general topic counts exactly the rows with `kafka_timestamp` in `[from, to)`; `wholeTopic` counts all rows; `entity_only` counts rows of the routed + `sourceTypes` entity tables for the topic; an empty window → `{0, 0, rate}`; a topic with no table yet → `{0, 0, rate}`; `estimatedSeconds = ceil(messages * 3600 / messagesPerHour)`; invalid window → 400. UI: the dialog shows the line from a mocked response; a failing estimate request shows no line and Start stays enabled.
- [ ] **Step 2: Run, expect FAIL.**
- [ ] **Step 3: Implement.** Count on a per-request `duplicate()` (reuse the connection the timeline range query uses, or the reroute connection, synchronized on itself; never the shared one), with the same relation the planner uses for the source (reuse `ReroutePlanner`'s relation building or the timeline range query helper `RerouteJobService.oldestRow` already uses). Document the endpoint in CLAUDE.md's REST table and `joxette.reroute.estimate-messages-per-hour` with the other reroute knobs.
- [ ] **Step 4: Run the touched backend classes, `pnpm exec vitest run src/components/rules`, `pnpm exec tsc -b`: expect PASS.**
- [ ] **Step 5: Commit** `Reroute: duration estimate endpoint and dialog line`.

### Task 3: Measure with latency and decide the defaults

**Files:**
- Modify: `joxette-service/src/test/java/com/joxette/bench/RerouteBenchmark.java` (`-Dbench.latency=P0|P1|P2`, default `P0`, recorded in `environment.latency`; per-flush durations recorded as `flush.maxMillis` / `flush.p50Millis` if not already derivable), `docs/benchmarks/2026-12-12-rebuild.md`, `CLAUDE.md`, `docs/metadata-index.md`, `docs/superpowers/followups/2026-12-13-rebuild-deferred.md`; possibly `JoxetteProperties` defaults for `flush-rows` / `chunk-messages` / `estimate-messages-per-hour`

- [ ] **Step 1: Add the latency switch** (apply the chosen `LatencyProfile` instead of the hard-coded `P0`; local storage ignores it) and the per-flush stats. Compile with `mvn -pl joxette-service -Pbench test-compile`.
- [ ] **Step 2: Run** (each in the background, log to the scratchpad):
  - (a) rustfs P1, 150 k rows, 1 day, no probe, default `flush-rows`;
  - (b) only if (a)'s longest flush is > 3 s: rustfs P1 with `-Djoxette.reroute.flush-rows=50000` (or the system-property route the harness supports) to see whether fewer, larger flushes cut the stall;
  - (c) local, 150 k rows, 1 day, with the probe (`-Dbench.probe=true`, defaults) to measure the apply budget per message for `chunk-messages`.
- [ ] **Step 3: Decide and record** in a dated benchmark section: job flush pause at P1 (max, p50), recording stall, throughput; the `flush-rows` guidance (change the default only if (b) shows a clear win with acceptable stalls); `chunk-messages` (keep 50 000 if the probe shows chunks never reach it at `pause-max` 2 s, else set it from the probe's messages-per-second × `pause-max`); `estimate-messages-per-hour` (set to the measured local rate with a recorder, rounded down to 10 k). Update CLAUDE.md, metadata-index.md and the follow-ups doc status.
- [ ] **Step 4: Commit** `Bench: latency profiles; rebuild defaults measured`.
