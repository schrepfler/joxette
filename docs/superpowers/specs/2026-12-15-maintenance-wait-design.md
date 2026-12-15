# Waiting behind write-channel maintenance: GDPR erase, retention, paused-flush logging

Date: 2026-12-15. Status: proposed. Follows the paused-flush fallback (merged 2026-12-14, `08a1cb72`) and the open
items in `docs/superpowers/followups/2026-12-13-rebuild-deferred.md`.

## Why

Maintenance tasks run one at a time on the write channel's drain thread: GDPR scrub + delete, retention's fallback,
re-route chunk applies, job flushes and, since 2026-12-14, paused flushes. A flush whose table has pending deletes takes
6–13 s at 20 ms storage latency (more on real S3), because DuckLake writes delete files one at a time
([duckdb/ducklake#2038](https://github.com/duckdb/ducklake/issues/2038)). Work queued behind such flushes waits:

- **GDPR erase.** Each drain piece is awaited 30 s, then the request fails `503`. The deletion-ledger row is already
  written and the request is idempotent, but the only caller, the UI's "Delete All Data (GDPR)" button, makes one
  attempt and shows the raw error. The user sees a failure for an erase that would have gone through a little later.
- **Retention.** Its drain fallback waits 60 s to start, then skips the entity type until the next daily run.
- **Paused flushes.** When one is slow, the logs only show how long it took, not why.

## Goals

- A GDPR erase from the UI succeeds when the drain is busy with ordinary maintenance for up to about 3 minutes, and the
  user sees that it is waiting rather than an error.
- No single HTTP request runs past 60 s of silence. Joxette's Helm chart ships no ingress; common proxies (nginx
  ingress, AWS load balancers) cut idle requests at 60 s, which would turn a long server-side wait into a `504` while
  the erase carries on.
- Retention rides out the same busy periods instead of skipping a type for a day.
- A slow paused flush can be explained from its log lines.

## Non-goals

- Shortening the flushes themselves. That is DuckLake's fix (#2038); nothing here depends on it or works around it.
- Live progress of a running flush. `getQueryProgress()` can't provide it: progress tracking is off unless
  `enable_progress_bar` is set, DuckLake writes the delete files while the statement is bound (before execution
  starts), and for the insert part it counts rows read, reaching 100 % before most uploads finish. Counting requests in
  DuckDB's HTTP log would work but needs database-wide logging; revisit only if #2038 stays unfixed and real S3 shows
  long pauses. `FlushProgressCanaryTest` pins this: it fails, with a "revisit" message pointing here, if
  `getQueryProgress()` ever reports anything but -1 during a flush with Joxette's settings, if `enable_progress_bar`
  becomes on by default, or if DuckLake stops writing the delete files while the flush is prepared.
- Other callers. A script or MCP tool could later use the same `reason` codes; an asynchronous erase API (`202` +
  status) is not built now.
- Changing the order of the maintenance queue (for example letting an erase jump ahead of a flush).

## Anti-goals

- An erase reported as failed in the UI when it actually completed, or reported as done when it didn't.
- A retry that weakens the erase: every attempt still runs the full scrub + delete and the `known_entities` delete.
- Raising the drain connection's `http_timeout` or any wait in a way that lets a wedged object-store call hold the
  drain longer than today.

## Approaches considered

| | Approach | Trade-off |
|---|---|---|
| **A (chosen)** | Server waits at most 45 s in total per request, then answers with a stable `reason`. The UI repeats the request for up to 3 min and shows that it is waiting. | Small server change; works behind 60 s proxies. A withdrawn attempt rejoins the back of the queue, so busy rebuilds can push it back a few times; the queue always drains. |
| B | `DELETE` answers `202` with an erase id; the erase runs in the background; the UI polls. | Works for any caller, but needs erase-job state that survives restarts. More code than the problem warrants while the UI is the only caller. |
| C | Server waits up to 3 min in one request. | Simplest, but breaks behind proxies with a 60 s idle timeout. |

The user chose A (2026-12-15), web UI being the only caller for now.

## Design

### 1. GDPR erase: one request budget, stable reasons (server)

`CassetteLifecycleService.deleteEntityFromCassette`:

- **One deadline per request**, not per drain piece. Today each piece (`onDrain`) is awaited `ERASE_TIMEOUT` (30 s);
  with two pieces a request can already run 60 s. Replace it with a request deadline set when the request starts,
  default **45 s**, from property `joxette.erasure.request-wait` (Duration). Each `onDrain` waits for what is left of it.
  Operators behind a proxy with a shorter idle timeout lower it.
- **Reasons** on the existing errors, so a client can tell "busy, try again" from real failures:

  | Situation | Status | `reason` (new) | Detail, as today |
  |---|---|---|---|
  | A drain piece didn't start before the deadline (withdrawn, nothing changed) | 503 | `maintenance-busy` | "did not start within …" |
  | A drain piece is still running at the deadline (it will complete) | 503 | `erasure-running` | "is still running …, repeat the request to confirm" |
  | A compaction lock the erase needs is held (a merge, or the previous attempt's still-running task) | 409 | `table-locked` | "Compaction is in progress for …" |
  | Maintenance queue full | 503 | `maintenance-busy` | as today |

  Existing reasons (`erasure-not-recorded`, commit-conflict `409`) are unchanged and are not retried by the UI.
- **`Retry-After: 5`** on the three retryable answers.
- The `409` for a held lock gets its reason only on the GDPR path (`ConflictException.compactionInProgress(..)
  .withReason("table-locked")` at the two `tryAcquireExclusive` sites in this method); other callers of
  `compactionInProgress` stay as they are.
- OpenAPI (`CassetteController` `DELETE /cassettes/entities/{type}/{id}`): document the reasons; regenerate the spec
  through `SpringDocIT` as before.
- CLAUDE.md "Deletion ledger" / REST table and `docs/error-handling.md`: list the reasons.

### 2. GDPR erase: the UI waits and retries

`ui/src/routes/entities/$entityType/$entityId.tsx` (`deleteMutation`) and `cassettesApi.deleteEntity`:

- `deleteEntity` throws `ApiProblem` (status + problem body, as `api/ruleEditor.ts` already does) instead of a plain
  `Error`, so the caller can read `reason`.
- The mutation repeats the `DELETE` while the answer is `503 maintenance-busy`, `503 erasure-running` or
  `409 table-locked`, waiting `Retry-After` seconds (default 5) between attempts, until **3 minutes** after the first
  attempt. Any other answer ends it: success → today's toast and navigation; other errors → error toast as today.
- While retrying, the button is disabled and reads "Waiting for maintenance…", with a line under it: "Joxette is
  finishing a flush or rebuild step before it can erase this entity. Leaving this page is safe: the erase is recorded
  and can be repeated." No cancel button: leaving the page stops the retries, and that is safe.
- After 3 minutes: error toast "The erase could not finish within 3 minutes because maintenance kept the database
  busy. Try again later; repeating it is safe." For `erasure-running` the toast says the erase is still running and will
  finish.
- Tests (Vitest, mocked fetch): retries on each retryable reason and stops on success; stops on a non-retryable error;
  gives up at 3 min with fake timers; honours `Retry-After`.

### 3. Retention waits longer

`RetentionService.DRAIN_START_TIMEOUT`: 60 s → **3 min**. Retention runs on its own scheduler thread, so no request
or proxy is involved. Behaviour after the wait is unchanged (withdrawn, type skipped this run, nothing changed). Update
the Javadoc and the CLAUDE.md sentence that mentions the 60 s.

### 4. Paused flushes say what they are about to write

Before a paused flush is queued, on the caller's own connection (never inside the pause), read from the catalog:

- inlined rows pending for the table (already available through `CassetteCatalogStats`), and
- **data files with pending inlined deletions**: `count(DISTINCT file_id)` in
  `__ducklake_metadata_lake.ducklake_inlined_delete_<table_id>` for deletions not yet flushed. Each such file costs one
  delete-file write, plus a read when it already has a delete file; this is the number that predicts a slow flush.

Log it with the existing result line, e.g. `Flushed 18000 inlined rows of entity_order with recording paused for
12840 ms (256 data files had pending deletes)`. Both paused-flush paths do this: `InlinedFlusher.flushPaused` and the
re-route `JobFlush`. A failed read of these numbers is logged at DEBUG and never stops the flush. Tag the existing
`joxette.compaction.flush.pause` timer with nothing new (no unbounded tags).

## Left to the builder

- Exact filter for "not yet flushed" inlined deletions (check how `MarkInlinedFileDeletionsFlushed` marks them in
  ducklake `08089b16dc`), and whether `CassetteCatalogStats` is the right home for the count.
- Whether the request deadline is threaded through `onDrain` as a parameter or as a field of a small per-request object.
- UI wording may be adjusted to the page's existing style; the behaviour above is what matters.
- Tests on the server follow the existing GDPR tests (`setEraseTimeout`, `setDrainWorkHook` seams): one per reason in
  the table, and one showing that two drain pieces together never exceed the request deadline.

## Risks

- The 45 s bounds the waits for the drain only (and no drain work is queued once it is used up). Two steps run on the
  request thread outside it: the off-drain first step (`eraseUnlessIndexed`, up to 5 attempts, each scanning the entity
  table) and the final `known_entities` delete on the shared connection. On slow object storage they can still push a
  request past a proxy's idle timeout; the erase then completes anyway and repeating it confirms it. (Final review I2.)

- A wedged object-store call on the drain (bounded by `http_timeout=30`) still makes the UI wait; within 3 minutes it
  either clears or the user gets the "try again later" message, as before but later.
- Under a long rebuild with back-to-back chunk applies, each withdrawn attempt rejoins the end of the queue. A rebuild
  spaces its applies `pause-min-gap` (10 s) apart, so an attempt normally gets in within one or two gaps.
