# Rebuild (re-route jobs): deferred items

This is the follow-up list from the final review of branch `rebuild-single-process`, merged to main on 2026-12-13 as `c89d9f90`.

## Status

**Fixed before the merge:**
- M1: the deltas re-inserted erased ids.
- S2: a late-committing apply now marks known_entities stale.
- S3: the watchdog can no longer cancel COMMIT.
- S4: the truncate writes its watermark while it holds the locks.
- S5: snapshot restore leaves `reroute_jobs` alone.
- S6: the runner uses the job's stored scope.

**Fixed on rebuild-followups:**
- S1: every inlined-data flush (threshold, cron/manual, topic compact, both `known_entities` rebuilds) goes through
  `InlinedFlusher`, which takes each table's compaction lock and skips a held table.
- S7: the job flushes its own rewritten rows per table on the write channel (`joxette.reroute.flush-rows`, phase `flush`).
- S8: whole-topic jobs write no deltas for the types their final rebuild covers (and are marked stale when they end
  early); window jobs write deltas set-based in batches of 500.
- Small items: conflict messages logged at INFO; startup recovery marks stale interrupted/cancelled jobs with applied
  chunks or that were rebuilding; the pre-ledger `400` carries a `completeFrom` extension; temp settings keep an
  operator-set `temp_directory` and never lower a larger `max_temp_directory_size`.
- F12 (threshold flushes losing commit conflicts to a live recorder) is fixed only for the job's own tables (they flush
  on the drain). Threshold and cron flushes of recorder-written tables still run off the drain: that part stays open.

**Fixed on rebuild-followups-2 (2026-12-13):**
- An inlined flush that loses a commit conflict is retried (`ee871956`); see the new open item below for why it does
  not help against a live recorder on latency storage.
- The dialog now has a duration estimate line (`dc4db10e`, `b6b4fa59`). Known limits: aborting the request in the UI
  does not stop the server query (bounded to 10 s and 2 slots), and a whole-topic estimate of an `entity_only` topic on
  large tables may hit the 10 s limit: 503, no line.
- `chunk-messages` validated (kept at 50 000), `flush-rows` (kept at 20 000) and `estimate-messages-per-hour` (kept at
  350 000) decided from measurements, including P1 latency (docs/benchmarks/2026-12-12-rebuild.md, "Latency profile P1").
- The chunk sizer collapsed at P1 (fixed per-apply cost); it now learns the floor (`c5a63a92`, `c16d53cd`).
- Real-S3 latency is partly closed: P1 (20 ms) is measured; P2 and real S3 are not.

- Non-pausing flushes losing to a live recorder on latency storage: closed (branch `flush-pause-fallback`). A flush
  in `InlinedFlusher` that still loses its commit conflict after the bounded retry now runs once more as a
  write-channel maintenance task (recording paused for that flush), and a table whose paused flush took ≥ 2 s is
  flushed paused straight away next time. Switch `joxette.compaction.paused-flush-enabled` (default true), timer
  `joxette.compaction.flush.pause`. Not re-measured at P1 yet.

**Open:**
- Job flush stall on object storage: 7–24 s per entity flush at P1. Spike 2026-12-15: a flush of appended rows takes
  ~1 s at P1 (uploads in parallel); the stall is the delete files, written one at a time with a read of any existing
  one first (6–13 s for 256 partitions). A split flush would not help. Filed upstream as duckdb/ducklake#2038; paused
  flushes now log how many data files had pending deletes; `FlushProgressCanaryTest` flags a DuckDB/DuckLake change.

**Done 2026-12-15** (spec `docs/superpowers/specs/2026-12-15-maintenance-wait-design.md`):
- GDPR erase behind paused flushes: one request deadline (`joxette.erasure.request-wait`, 45 s), retryable
  `503 maintenance-busy` / `503 erasure-running` / `409 table-locked` with `Retry-After: 5`, repeated by the UI for up
  to 3 min. Retention's drain fallback waits 3 min (was 60 s).
- Predictive TooSlow aborts about 27 % of local attempts with the new sizer (29 of 106; the projection comes from
  early, heavier statements). A TooSlow ceiling in the sizer (do not regrow past about 0.9 × the last TooSlow size,
  decaying slowly) could recover up to about 25 % throughput. No stall-safety issue.
- Real S3 is unmeasured, as are a P2 rebuild job and a P1 job without a recorder. Measured at P2 (80 ms ± 20, rustfs
  through Toxiproxy, 2026-12-18): the #2038 flush repro (256 partitions) takes 0.7 s for appended rows, 23 s for the
  first delete flush and 45 s for the second (256 GETs + 256 PUTs, one at a time); a GDPR delete of one entity of 1M
  rows takes 0.3–0.4 s (0.1–0.2 s direct, 0.2–0.3 s at 20 ms), because its deletions stay inlined. So at P2 one
  pending-delete flush of a wide table can take the whole 45 s erase budget: the erase answers a retryable 503 and
  the UI repeats it.
- Phase 2 is formally undecided, though the 20k runs measured read + evaluate at about 2 % of job time.
- New minors from the follow-up branch:
  - `InlinedFlusher` is constructed inside its callers, not injectable, so tests can't substitute it.
  - The stuck-queue stop and the late flush pause have no tests.
  - The temp-directory check ("is it ours") is a `.tmp` name heuristic.
  - `withExtension` on a problem detail can overwrite reserved keys.
  - The temp size is read outside the try/catch.
- Everything else below stays open as written.

The final review text follows, unchanged. The sections for the fixed items are kept for context.

---

## Issues

### Critical (Must Fix)

**M1. known_entities deltas run after the chunk's locks are released: a GDPR delete in between re-registers the
erased id.**

- Where: `ChunkStep.apply` (`ChunkStep.java:183-209`) releases the locks in its `finally` once the outcome is known.
  Only after that does `ChunkStep.applied` (`:211-224`) call `KnownEntityDeltas.apply`. For an id that received
  inserted rows, `KnownEntityDeltas.write` (`:209-236`) runs the `UPSERT` (`:56-70`), which **inserts** a
  `known_entities` row when none exists.
- Failure scenario:
  1. A chunk commits inserted rows for id X; the job releases its locks.
  2. `DELETE /cassettes/entities/{type}/X` runs. It records the ledger row, takes the now-free entity lock, deletes X's
     lake rows (the re-routed ones included), deletes X's `known_entities` row and returns 200.
  3. The job's deltas loop reaches X and the `UPSERT` re-creates `known_entities(type, X, count = n, source_topics …)`.
  4. The erased id is listed again by `/cassettes/entities/{type}` and search, with no rows behind it.
- Likelihood: the window is the whole deltas phase. Task 10 measured it at 2–5 s per chunk, up to 58 s, out of a
  ~12 s chunk cycle. It is not a rare interleaving.
- Spec: this breaks goal 5 and the anti-goal ("never re-creates an erased entity"). Base §11.5 step 5 releases the
  locks only after the deltas, and delta 5.3 does not change that ordering; §11.9 says "Erased ids … are never
  re-added".
- Smallest fix, preferred: at the end of `KnownEntityDeltas.apply`, inside one `synchronized(duckDB)` block, run
  `ledger.erasedAmong(duckDB, type, insertedIdsOfType)` for each type and
  `DELETE FROM known_entities WHERE entity_type = ? AND entity_id = ?` for every hit.
  - Why this is correct: an erasure writes its ledger row on the shared connection before its locks and lake delete.
    Any erasure that finished between the commit and this check is therefore seen. One that starts after the check
    deletes the registry row itself, after our upsert.
  - Why no time filter is needed: `ChunkDiff` already refused to insert rows for any erased id, so a hit can only be an
    erasure made after the apply.
  - Cost: one HMAC per inserted id per key, plus one query per 1,000 ids.
- Alternative: keep the locks until the deltas end (move `releaseAll()` after `applied()` for `Applied`). This matches
  §11.5 step 5 literally, but it holds the locks for up to ~58 s per chunk. GDPR deletes and truncates would mostly
  get 409, and threshold flushes (which now skip a locked table) would almost never run, which makes S7 worse.
- Add a test with the `afterExists` / `afterChunk` seams: erase an id between the apply and the deltas, then assert it
  is absent from `known_entities`.
- The same race exists in ingest (`TopicRecorder.submitAndRegister` upserts after the write commits). It is
  pre-existing with a millisecond window: see D11.

### Important (Should Fix)

**S1. Lock-free flushes interrupt a running chunk apply, GDPR delete or truncate (FINAL REVIEW MUST TRIAGE item,
verified).**

- Lock-free sites:
  - `CompactionService.checkpoint(true)` (`CompactionService.java:866-873`, `flushAllInlinedData` at `:889-892`) on
    every cron and manual run;
  - `CassetteLifecycleService.compactTopicCassette` (`:261-264`);
  - the full rebuild's flush (`:1616`);
  - the per-type rebuild's flush (`:1484`, on the job connection).

  None takes the table's compaction lock. Commit 613d67c4 fixed only the threshold flush.
- Failure: the flush rewrites delete files while the apply's transaction reads its older snapshot. The apply fails
  with "Cannot open file …-delete.parquet". That is not `DuckDbErrors.isCommitConflict`, so `ChunkApply.body`
  rethrows it and the job ends `INTERRUPTED` with reason `error`.
- Data: it rolls back cleanly and resume works, so nothing is lost.
- Likelihood: a whole-topic job runs for hours (~350 k msg/h measured), so it will cross the 03:00 cron. With an apply
  every ~12 s and a global flush that can take minutes, an interruption is likely, and someone has to notice and
  resume.
- Smallest fix, two lines of defence:
  1. In `ChunkApply.body`'s catch, classify a `SQLException` whose message contains `Cannot open file` and
     `-delete.parquet` as `ApplyOutcome.Conflict`. The existing backoff and halving retry it. `ChangeCheck` already
     ignores flushes and confirms flushed deletes, so a retry is safe.
  2. Make `checkpoint(true)` flush per table under each table's lock, reusing `flushInlinedData(List)` over
     `lake.main`'s tables. Do the same for `compactTopicCassette`.

**S2. An `Unfinished` apply that later commits never writes its known_entities deltas and doesn't mark them stale
(FINAL REVIEW MUST TRIAGE, verified).**

- `ChunkStep.java:197-203` only arranges `releaseWhen(u.ended())` and throws `Stop(INTERRUPTED, "apply-unfinished")`.
- If `u.ended()` completes with `Applied`, the rows are rewritten but no delta is applied. On resume the chunk re-plans
  to D = S, so no delta is ever applied.
- Effect: a window job (no rebuild at the end) leaves `message_count`/registry rows wrong, with neither
  `knownEntitiesStale` nor `knownEntitiesApproximate` set. Rare: it needs a statement that ignores the cancel for
  `apply-end-wait` (10 min).
- Smallest fix: call `job.markStale("a chunk apply outlived its watchdog; its known_entities deltas were not written")`
  before throwing the `Stop`. `end()` persists `stale`, and the UI already offers "Rebuild known entities".
- Same class, also worth covering: a crash between COMMIT and the deltas. `markRunningInterrupted` could set
  `known_entities_stale = true` on the jobs it interrupts. That is conservative and cheap.

**S3. The watchdog can cancel COMMIT (FINAL REVIEW MUST TRIAGE, verified).**

- `ChunkApply.java:334` runs `COMMIT` through the watched connection, and `run.ending = true` is set only after it
  returns (`:335`). A cancel that lands during COMMIT surfaces as an exception, then `rollback` ("no transaction is
  active" → ok), then `TooSlow(true)`.
- If the commit was durable, the chunk is rewritten but its deltas are skipped. The next apply then sees its own
  deletes, returns `Changed`, re-plans, and D = S, so the counts drift silently (as in S2).
- Smallest fix: set `run.ending = true` and execute `COMMIT` on `raw` (unwatched). A COMMIT whose work is already
  written should not be interrupted. The `fits` check before it already bounds the expected commit time.

**S4. Entity truncate writes its watermark after releasing its locks: a narrow window lets a chunk re-insert truncated
rows.**

- Where: `CassetteLifecycleService.truncateEntityCassette` (`:322-343`) calls
  `indexScrub.truncateEntityCassette`, which releases the locks in `EntityIndexScrubService.run` (`:179`). Only then
  does it call `recordTruncation` on the shared connection.
- A chunk that acquires the locks in that gap reads no new watermark in `readSkips` (`ChunkApply.java:414`).
  `D \ S` then re-inserts the truncated rows (their sources are still in the general table).
- Why it is narrow:
  - The first apply after the truncate sees the deletes and returns `Changed`.
  - The re-plan plus `pause-min-gap` (10 s) then pass before the next apply.
  - So the watermark write must stall more than ~10 s on the shared monitor. That happens during a cron
    `checkpoint(true)`, a full rebuild, a restore, or this job's own per-type swap.
- Spec: this breaks goal 5 (truncations never undone).
- Smallest fix: write the watermark while the locks are still held, by passing a callback into
  `EntityIndexScrubService.run` or by taking the entity lock around both steps in `CassetteLifecycleService`.

**S5. `reroute_jobs` is not excluded from snapshot restore (Task 2 note, verified).**

- `SchemaManager.DELETION_LEDGER_TABLES` (`:199-201`) is what the restore strips. `reroute_jobs` is not in it, so a
  restore replaces job history with the snapshot's.
- Effects:
  - Jobs that ran after the snapshot vanish from history.
  - A row that was active in the snapshot comes back as `RUNNING`/`PENDING` with no runner. `activeFor` then blocks
    every new job on that topic with 409 `active-job`.
  - Cancel moves such a row to `CANCELLING`, and it stays there until the next restart (`markRunningInterrupted`).
  - A live job whose row disappears stops at its next `persist` (`Stop.alreadyFinal`) without recording anything.
- Smallest fix: add `reroute_jobs` to the preserved set (rename it, or add a second `RESTORE_PRESERVED_TABLES`). Ideally
  also refuse a restore while any job is non-terminal: 409, the same pattern as the lock acquisition.

**S6. A whole-topic job runs both scopes even where `index` isn't allowed (FINAL item: resolved in the service, not in
the runner).**

- Service side, confirmed: `RerouteJobService:82,187-190` stores `scope = [index, messageTypes]` only when the topic
  has routed types or indexed fields, else `[messageTypes]`.
- Runner side: `RerouteJobRun.claim` (`RerouteJobRun.java:162`) ignores the stored scope and uses
  `base.wholeTopic() ? RerouteScope.BOTH : …`.
- So on a non-indexable topic, the job rewrites general `metadata`/`ix_stamp` (to NULL) although its row says
  `messageTypes` only, contrary to delta 5.7 ("of those the topic supports").
- Effect: benign for reads, since NULL metadata decodes. But the job's reported scope is not what ran, and NULLing
  leftover metadata is arguably right yet unspecified.
- Smallest fix: `scope = RerouteScope.of(base.scope())`, since the service already stored the resolved set. If NULLing
  leftover metadata is wanted, store `index` in the service instead and amend 5.7.

**S7. Rewritten rows stay inlined, and flushes lose commit conflicts to a live recorder (Task 10 concern 1).**

- Each chunk inserts fewer rows per type than the 2,000-row inlining limit, so rewritten rows accumulate in the
  catalog.
- Task 10 measured a sawtooth: ~9.3 k msg/min falling to ~3 k. With a recorder running, the threshold and
  post-segment flushes lose DuckLake commit conflicts, the rows are never flushed, and the job fell to ~2 k msg/min
  within 13 min.
- This is the normal production setup (recording continues during a job). The catalog file grows by the job's
  volume, and every read of those tables pays for the inlined scan.
- Smallest fix: flush the job's own tables as a write-channel maintenance task, which no append can conflict with.
  Run it every N chunks, or when a table's inlined rows pass `threshold.inlined-flush-rows`, and at each segment end.
  It costs one recording pause of the flush's duration, and it is the same pattern the apply uses.

**S8. known_entities deltas cost 2–58 s per chunk (Task 10 concern 3).**

- There is one statement per id under the shared monitor, plus an unpruned `EXISTS` for each id that reaches zero.
  This dominates job time (the apply takes ~1 s).
- For whole-topic jobs the deltas are thrown away at the end by the per-type rebuild.
- Fix options:
  - skip the deltas for `wholeTopic` jobs (they end with the rebuild anyway; this also removes M1's window for them);
  - for window jobs, batch them into one set-based `INSERT … SELECT … ON CONFLICT` per chunk from a VALUES list, and
    batch the EXISTS into one `SELECT entity_id … WHERE entity_id IN (…)`.

### Minor (Nice to Have)

- `ChunkStep.applied`: `job.chunkDone` persists after the deltas, so a crash between them double-counts nothing but
  loses the delta silently. Covered by the conservative-stale suggestion in S2.
- The `RerouteLocks.releaseWhen` log line is WARN even on the normal path of an `Unfinished` apply. Acceptable.

## Verdicts on the ledger's deferred / FINAL items

| # | Item | Verdict | Reason / where |
|---|---|---|---|
| F1 | Lock-free flushes interrupt chunk apply / GDPR / truncate | **SHOULD FIX** | S1. Resumable, no data loss, but whole-topic jobs crossing 03:00 will likely stop |
| F2 | Unfinished apply commits later, no deltas, not stale | **SHOULD FIX** | S2. One line (`markStale`) |
| F3 | Watchdog can cancel COMMIT | **SHOULD FIX** | S3. One line (unwatched COMMIT, `ending` first) |
| F4 | `MaintenanceTask.runOn` rollback failure leaves an open txn (pre-existing) | OK TO DEFER | Only the maintenance connection is affected; later tasks fail loudly, ingest writers are separate connections. Follow-up: replace the maintenance connection after a failed rollback |
| F5 | `deleteEntityFromCassette` 503 then drain commits → registry row stays (pre-existing) | OK TO DEFER | The 503 says "repeat the request to confirm"; a repeat deletes the row |
| F6 | `deleteEntityFromCassette` deletes the registry row after the lake commit on another connection | OK TO DEFER | The per-type swap handles both orders (in registry → GDPR's delete runs after; gone → candidate ledger check). Ingest variant: D11 |
| F7 | `dropErased` cost under the shared monitor when the registry is lost | OK TO DEFER | Only when the registry was wiped (the deltas register ids during the job). Follow-up: pre-filter candidates on the job connection, re-check the remainder under the monitor |
| F8 | `reroute_jobs` not excluded from snapshot restore | **SHOULD FIX** | S5 |
| F9 | Whole-topic runs both scopes where `index` isn't allowed | **SHOULD FIX** (small) | S6. The service is resolved (`RerouteJobService:82,188` confirmed); the runner still forces BOTH |
| F10 | Task 11 estimate/duration line | OK TO DEFER | Ruled; needs a backend estimate source; the ETA in progress covers running jobs |
| F11 | Task 10: rewritten rows stay inlined | **SHOULD FIX** | S7 |
| F12 | Task 10: threshold flush commit conflicts with a live recorder | **SHOULD FIX** (with F11) | S7: a flush on the drain can't conflict with appends |
| F13 | Task 10: known_entities deltas 2–58 s per chunk | **SHOULD FIX** | S8 |
| F14 | Task 8: recorder-during-apply test doesn't guarantee overlap; check Task 9 covers it | OK TO DEFER | Structurally guaranteed: the apply is one maintenance task on the drain, and recorder writes go through the same drain |
| F15 | Task 9: post-segment compaction may silently no-op | OK TO DEFER | `trigger` returns busy while a run is in progress; the file-count monitor catches up. Log it at INFO |

Minor (deferred) lines, by task. All are **OK TO DEFER** unless marked.

- **Task 1:**
  - delegating overloads with a private `InFlightBatches`: production never uses them (verified call sites); mark them
    test-only;
  - Error leak on post-build exit: buildWriteBatch now catches `RuntimeException | Error`;
  - no sink-abandon test;
  - stress test churns the wrong generation.
- **Task 2:** properties under the "Replay" banner; null `sourceTypes` → `[]`; scope null guard; `withStatus`.
  Cosmetic.
- **Task 3:**
  - `runner.start` throwing leaves PENDING: now INTERRUPTED `runner-unavailable`, resolved;
  - no concurrent-submit test;
  - `entity_only` oldest-row over whole tables: conservative;
  - a range-query 503 fails a `wholeTopic` submit without the flag: acceptable, retryable.
- **Task 4:**
  - interrupt reported as config-not-applied: the runner checks `Thread.interrupted()` (`RerouteJobRun:248`),
    resolved;
  - `buildPin` has no per-topic try/catch: one bad topic fails the reload, which fails loudly as before;
  - spurious SUPERSEDED after a failed-then-successful stamp registration: rare, safe direction.
- **Task 5:**
  - temp estimate ignores `sourceTypes`; `chunks(1)` materializes positions; planner size; `ixStampOf` public;
  - `temp_directory` overridden even when set: see D7.
- **Task 6:**
  - no apply-level Changed/Conflict tests: worth adding with S1;
  - entity metadata from the first desired row;
  - `timeline.Deadline` coupling; FQNs.
- **Task 7:**
  - `recordRebuildEnd` failure makes later jobs approximate: safe direction;
  - retention deletes undone by the swap: stale bounds only, no data;
  - truncate in flight at scan start;
  - erased-then-re-recorded aggregates.
- **Task 8:**
  - chunk timer includes the gap; `applyTook` includes queue wait; counters reset only on APPLIED;
  - `alreadyFinal` logs nothing; `claim()` SQL failure leaves PENDING (restart re-starts it);
  - CANCELLED row may carry an INTERRUPTED reason: `end()` nulls the reason when converting, resolved;
  - CLAUDE.md:47 wording: fixed in Task 12.
- **Task 9:** single-partition fixtures; temp dir leak; no duplicates in fixture; `flushInlinedData` SQLException branch
  untested. Test-quality items. Add a multi-partition equivalence case before relying on `last_message_type` across
  partitions.
- **Task 10:** doc consistency minors. Docs only.
- **Task 11:**
  - pre-ledger checkbox reactive; `completeFrom` from free-text 400 (make it a ProblemDetail extension);
  - `activeJob` relies on newest-first ordering; tests.
  - UI polish.
- **Task 12:** duplicate CLAUDE.md paragraph; `metadata-index.md` erasure bullet incomplete; benchmark naming. Docs
  only.

## Additional observations (OK TO DEFER)

- **D7, instance-wide temp settings:** `ReroutePlanner.applyTempSettings` (`:270-282`) sets `temp_directory` and
  `max_temp_directory_size = 4 GiB` for the whole DuckDB instance and never restores them. Base §11.4 accepts this.
  - Operational effect: after the first job, a compaction merge or a timeline query that spills more than what the
    job's temp tables leave of 4 GiB fails with an out-of-temp error until restart.
  - Document it in the ops docs. Consider not lowering a larger value already in force, and honour an
    operator-set `temp_directory` (Task 5 minor).
- **D8, future Kafka timestamps:** rows recorded before the pin whose `kafka_timestamp` is at or after the claim time
  (producer clock ahead) are outside the window and keep the old rules. This edge comes from §7 "rows appended after
  the claim are outside the window". Note it in the docs.
- **D9, removed source mapping:** when a topic's source mapping to a type is removed, that type is not routed, so its
  rows from this topic stay (and `known_entities` keeps them). This holds for `general`/`both` topics; `sourceTypes`
  is `entity_only`-only. The whole-topic equivalence promise doesn't cover this rule change. Document it, or allow
  `sourceTypes`-style cleanup for all modes later.
- **D10, lock-wait vs the job's own compaction:** the job requests a threshold merge after each segment, then needs the
  same tables' locks for the next segment. A merge longer than `lock-wait` (10 min) on a large entity table on object
  storage ends the job `INTERRUPTED lock-wait`. Measure it during the rustfs benchmark, then wait for the requested run
  or raise `lock-wait` for that phase.
- **D11, ingest race (pre-existing):** ingest upserts `known_entities` after its write commits, outside any lock, so a
  GDPR delete in between re-registers the id. The window is milliseconds. M1's fix pattern (re-check the ledger after
  the upsert) would cover it too.


---

## Re-review of the fix wave: new findings

- Minor: ChunkStep drops the conflict's error message. A delete file really lost from object storage ends the job INTERRUPTED max-chunk-attempts with no file path anywhere. Log the message on each conflict.
- Observation: a GDPR delete that writes its ledger row and then returns 409/503 leaves the lake rows in place. M1's check may remove the registry row in the meantime, so the id stays unlisted until the delete is repeated. That is the safe direction.

## Per-task deferred minors (from the ledger)

- Task 1: minor (deferred): delegating overloads with private InFlightBatches/generation 0 are a latent hazard (remove or mark test-only).
- Task 1: minor (deferred): post-build exit catches RuntimeException only; an Error leaks a count (catch RuntimeException | Error).
- Task 1: minor (deferred): no test for the sink-wait abandon path.
- Task 1: minor (deferred): no RED run / no test output captured in report.
- Task 1: minor (deferred): concurrentEnterExit stress test holds gen 1 and churns gen 5, so it wouldn't catch the topic-removal race; churn the generation noneOlderThan checks.
- Task 2: minor (deferred): Reroute properties sit under the "Replay" banner; null sourceTypes round-trips as []; scope has no null guard; activeFor relies on the service to enforce one active job; withStatus unrequested wither.
- Task 4: minor (deferred, relevant to Task 8): RulesGate reports an interrupt as config-not-applied; runner must distinguish cancel/interrupt.
- Task 4: minor (deferred): per-type queries in stillCurrent (moot after C1 fix); timesOutAsConfigNotApplied AtomicReference dance.
- Task 4: minor (deferred): buildPin has no per-topic try/catch (a throw would leave all topics on the old snapshot); stamp null→X after a failed-then-successful registration gives a spurious SUPERSEDED.
- Task 3: minor (deferred): runner.start throwing leaves a PENDING row blocking the topic; no concurrent-submit test; checkExpected outside submitLock comment; submitLock relies on single process (comment).
- Task 3: minor (deferred): entity_only oldest-row uses whole entity tables (other topics' rows can only make it earlier → conservative confirmation)
- Task 3: minor (deferred): a range-query failure (503) fails a wholeTopic submit without the flag; redundant test fields.
- Task 5: minor (deferred): temp estimate ignores sourceTypes tables; temp_directory overridden when set to another dir; chunks(1) materializes all positions; DesiredRows doesn't filter routes to stored.routedTypes(); ReroutePlanner 515 lines mixing concerns (RerouteSql helper); ixStampOf made public on a writer.
- Task 5: minor (deferred → Task 12): docs bullet should say rows already recorded with id "" keep it until re-routed, and that the stamp ALGO is unchanged.
- Task 6: minor (deferred, FINAL REVIEW MUST TRIAGE): watchdog can cancel COMMIT → a durable commit reported TooSlow skips that chunk's known_entities deltas.
- Task 6: minor (deferred): no apply-level tests for Changed/Conflict; statement size/prepare cost at 50k (Task 10); entity row metadata taken from first desired entity row, not the general row's text; ChunkApply depends on timeline.Deadline; FQN nits.
- Task 7: minor (deferred): recordRebuildEnd failure makes later jobs approximate until restart; flush failure swallowed in test.
- Task 7: minor (deferred): retention deletes of known_entities in the scan window are undone by the swap (stale bounds, no privacy impact).
- Task 7: minor (deferred): truncate in flight at scanStart missed (no worse than untouched; truncate never deletes known_entities); erased id re-recorded before swap keeps erased rows' aggregates (approximate).
- Task 8: minor (deferred): chunk timer includes gap; applyTook includes queue wait (inflates pause metric, shrinks chunks under load); recorder-during-apply test doesn't guarantee overlap (use afterChangeCheck hook — FINAL REVIEW: check Task 9 covers it); "in a row" counters reset only on APPLIED; alreadyFinal paths log nothing; claim() SQL failure leaves PENDING; test-output noise.
- Task 8: minor (deferred → Task 12 / final): CLAUDE.md:47 recovery wording stale; orphaned javadocs (MessageRouter TopicPin, DesiredEntityRow); CANCELLED row may carry an INTERRUPTED error reason; apply-unfinished under cancel shows CANCELLED while apply still running; resume segment index display.
- Task 9: minor (deferred): single-partition fixtures (no multi-partition equivalence); cross-partition last_message_type caveat into docs (Task 12); post-segment compaction may silently no-op (check in Task 10); temp dir leak; no at-least-once duplicates in fixture; flushInlinedData SQLException branch untested; shared beans mutated in tests.
- Task 11: minor (deferred): pre-ledger checkbox reactive only (expose installedAt in /config/runtime); ticking shows stale 400 alert; needsConfirm not reset on range change; scopes always offered; rebuild button stays enabled, state type string; no client-side ISO parse check; history never refetches during a run; useRerouteJobs runs with topic=''; call() duplicates send(); catalogBackend read via cast; FQNs in ConfigController:38-39; progressbar/section share a name, "Cancel" vs "Cancel job"; missing tests (404 hiding, SaveSummary/RuleEditor wiring, whole-topic pre-ledger), no vi.unstubAllGlobals.
- Task 11: minor (deferred): complete_from parsed from free-text 400 (make it a ProblemDetail extension, e.g. completeFrom, at P3; value today is installed_at); activeJob = first non-terminal (relies on newest-first list); 412 test covers only matchersVersions branch.
- Task 12: minor (deferred): metadata-index.md "Erasures are not undone" bullet omits wholeTopic (oldest source row) and no-installed_at case; CLAUDE.md new paragraph duplicates existing "Rebuild / re-route jobs" section and omits pre-ledger confirm; benchmark doc names the 2,345 run two ways (line 98 vs 115).
