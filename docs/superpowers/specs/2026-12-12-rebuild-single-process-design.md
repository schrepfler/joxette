# Rebuild recorded data under today's rules, single process (P3-S): design

Date: 2026-12-12. Status: design, awaiting approval.
Builds on: `docs/superpowers/specs/2026-12-09-matcher-editor-design.md` §11 ("Re-route a window", P3, blocked on
shared coordination state). This document lists only what changes against §11; every rule of §11 not changed here
holds as written there (§11.3 sources, §11.6 metadata invariant, §11.7 erasure ledger, §11.8 retention and
truncation, §11.9 `known_entities` deltas, §11.12 API and statuses, §11.13 observability, §11.14 UI).

## 1. Intent

Matcher, tagging and indexed-field rules change while data is already recorded. Today a rule change applies only to
messages recorded after the save ("No backfill", `docs/metadata-index.md`): older rows keep old entity ids, old
`message_type`s, or no metadata index at all (`matcher:<type>` shows `(none)`, fields decode on every read). The only
way to redo them is deleting the lake and re-reading Kafka, which reaches back only as far as Kafka retains.

The user wants a way to **rebuild everything from scratch**: make all recorded rows of a topic what recording would
write for them under the rules saved now, including the entity cassettes and the entity list.

Decided in conversation (2026-12-12):

- **Source of truth.** Topics with a raw stream (`general`, `both`) rebuild from the general table. `entity_only`
  topics rebuild from what was matched into the entity tables (§11.3 as written, including `keptUnmatched`).
- **In place.** Readers may see a mix of old and new rules while a rebuild runs. No shadow tables, no swap.
- **Single process now.** P3 ships for single-process deployments without waiting for the shared coordination state
  (§11 Background, §19). It is allowed only with the embedded DuckDB catalog, which guarantees one process (5.1).
- **Whole topic.** Besides a window, a job can cover the topic's whole recorded history.
- **No extra local disk buffer at ingest.** DuckLake inlining already is that buffer; measured on the local lake the
  general table's Parquet files average 98 MB (20 files), the entity table's 0.35 MB (4,159 files). The rebuild must
  not make the entity side worse: it writes large sorted inserts per chunk and triggers compaction at the end.

## 2. Goals

1. `POST /v1/reroute-jobs` with `wholeTopic: true` (or a window) rebuilds one topic in place under the pinned rules.
2. It works on a single-process deployment of either clustering mode, and is refused with a clear error otherwise.
3. Recording of other topics is never paused for longer than one chunk apply (bounded, default 2 s).
4. The result equals what ingest would write for the same messages under the pinned rules, by row content, for every
   rule kind the editors can save (exactness tests, §8).
5. Erasures, truncations and retention are never undone (§11.7, §11.8 unchanged).

## 3. Non-goals and anti-goals

- **Not cluster-safe.** No leases, acknowledgements, rule reports or runner fencing across nodes. A catalog backend
  that allows several processes (Quack, PostgreSQL) is a refusal, not a degraded mode.
- **No consistent snapshot for readers** during a job (user's choice).
- **No change to ingest** apart from the pause and generation accounting needed here. Flushing inlined data by size
  instead of row count was discussed and is a separate follow-up.
- **No DuckDB extension and no WASM.** Rule evaluation stays in Java (phase 1) or generated SQL (phase 2, §6).
- **Anti-goal:** a rebuild that re-creates an erased entity, extends a row's life, or leaves the entity tables more
  fragmented than before compaction catches up.

## 4. Approaches considered

| | What | Trade-off | Outcome |
|---|---|---|---|
| A | Shadow tables, build, then switch over | Consistent reads; doubles storage, needs a catch-up of what arrived during the build, swap across catalog + config tables | Rejected by the user: mixed state is fine |
| **B** | **In place, chunked, §11's algorithm with a local pause** | Readers see a mix while it runs; small, reuses §11 and the write channel | **Chosen** |
| C | Delete everything and re-read Kafka | No code; loses everything older than Kafka retention, loses `entity_only` history | Rejected |

Rule evaluation inside B:

| | What | Trade-off | Outcome |
|---|---|---|---|
| 1 | Java: chunk rows read from DuckDB, desired rows computed by `MessageRouter` snapshot evaluation | Exact by construction (same code as ingest); every value crosses the JVM | **Phase 1** |
| 2 | Generated SQL: simple-path rules compiled to `CASE`/`json_extract`, bucket from Java over distinct ids | No value leaves DuckDB, set-based; must match Java exactly, covers simple paths only | **Phase 2, only if phase 1's benchmark shows the compute step dominates** |
| 3 | DuckDB extension (C++/Rust) or WASM | Per-platform builds, unsigned loading, DuckDB version coupling; DuckDB has no WASM UDFs | Rejected |

Measurement behind the phase order: live metrics since the last restart show routing 16 s vs writing 471 s in total
(a trickle, so not a per-message cost, but routing is the small part). The likely cost of a rebuild is the apply
(delete, insert, update in DuckLake), not rule evaluation.

## 5. Changes against §11

### 5.1 Single-process gate (replaces the "blocked" status of §11)

- **Definition of single process (decision, builder check):** the **embedded DuckDB catalog** (`DuckLakeManager`
  attaches a local `.ducklake` file). DuckDB's file lock then guarantees one process, whatever the clustering mode.
  `joxette_instances` can't serve as the test: it lives in each process's own config database, so with a Quack or
  PostgreSQL catalog every process sees only itself. Any other catalog backend is refused, even with one node
  running, until the shared coordination state (§19) exists.
- `POST` with a non-embedded catalog: `409 ERR_CONFLICT`, `reason: "multi-process-catalog"`. The catalog backend can't
  change while the process runs, so there is no mid-job check.
- Because an embedded catalog has never had a second process, every erasure and truncation it saw is in this
  process's ledger: `complete_from` below needs no multi-node caveat.
- All §19 tables stay in the `main` schema of the process's config database. New tables: `reroute_jobs` only.
  `recording_pauses`, `recording_pause_acks` and `node_rule_reports` are **not created** (5.3, 5.4).
- `complete_from` (§11.7): on a single-process deployment it is `entity_erasure_ledger_info.installed_at`, set by P3's
  first start if unset. Windows starting before it still need `confirmPreLedgerErasures: true` (§11.7 as written),
  since erasures made before P1 are not in the ledger. A `wholeTopic` job almost always starts before it, so the
  dialog shows the checkbox for it.
- Placement (§11.10): runs on this node; the `compaction` role check stays (single process has every role by default).
  No claim polling: `POST` hands the job to a local runner; the row is still written first (`PENDING`) so status,
  cancel and history work as in §11.12.

### 5.2 Whole topic (extends §11.2, §11.4, §11.12)

- `POST /v1/reroute-jobs` body gains `wholeTopic: boolean`. With `true`, `from`/`to` must be absent; the job's window
  is `[oldest kafka_timestamp of the source, claim time)`, using `/timeline/range`'s query on the source (general table,
  or the routed and `sourceTypes` entity tables for `entity_only`). `joxette.reroute.max-window` (31 days) does not
  apply to it.
- **Segments:** §11.4's temporary tables are bounded by `max-window-messages` (10 M). A whole-topic job (and any window
  above that cap) is planned in **segments** of consecutive `kafka_timestamp` ranges each holding at most
  `max-window-messages` positions, oldest first. Each segment is planned (§11.4 steps 1–3), applied chunk by chunk,
  and its temporary tables dropped before the next. The segment boundaries come from one narrow count query
  (`count(*)` per `epoch_day(kafka_timestamp)`); a single day above the cap is split by its position order.
- Progress (`progress`) gains `segment: {index, count, from, to}`. Resume continues at the first unfinished chunk of
  the first unfinished segment.
- §11.12's `400` for a window above `max-window-messages` is dropped: explicit windows above the cap are segmented
  too. `max-window` (31 days) still bounds explicit windows, so "everything" is always an explicit choice.

### 5.3 Pause: the write channel instead of cluster leases (replaces §11.5 step 3 and the pause parts of steps 4–7)

A single process has one write path: every append, ingest's `known_entities` upsert included, runs on the write
channel's drain VT. `DuckLakeWriteChannel.submitMaintenance` already runs work between two batch writes "so no append
of this process can commit while it runs". The chunk apply uses it:

1. Compute D (§11.5 step 1) and take the locks (§11.5 step 2) outside the channel, as written.
2. Submit the apply (§11.5 step 4: change check, ledger and cutoffs read, delete S \ D, insert D \ S, update S ∩ D,
   general rows per §11.6, commit, then the `known_entities` deltas) as one maintenance task.
   - The task runs on the drain's own connection: the apply moves from the job connection to the drain connection.
     The planning scans, `rr_*` temporary tables and D computation stay on the job connection; D \ S and S \ D are
     handed to the task as Java collections or a scratch table both connections can read (builder's choice; a
     `duplicate()` shares the database instance, so a non-temporary scratch table in `main` works).
   - The `known_entities` deltas run **after** the task, on the shared connection inside `synchronized(duckDB)`, as
     ingest does: `TopicRecorder.submitWriteBatch` calls `KnownEntitiesRepository.upsertBatch` on the recorder's thread
     after `writeChannel.submit` returns, so the drain pause does not cover ingest upserts. Count deltas
     (`message_count += n`) are single statements and commute with ingest's own increments, so interleaving keeps
     `message_count` exact. The delete-at-zero check of §11.9 is unchanged. A whole-topic job ends with
     `rebuild-known-entities` for its routed types (5.7), which settles bounds, `source_topics` and
     `last_message_type` that §11.9's deltas never shrink.
3. While the task runs every topic's recording waits (the channel fills, Kafka consumption backs off). That is the
   pause. It is not limited to the affected topics, unlike §11.5, so the apply budget matters more: `pause-max`
   (default 2 s) bounds the task; §11.5 step 6's adaptive chunk sizing and halving apply unchanged. `pause-min-gap`
   applies between tasks (default 5 × `pause-max`); `pause-notice`, `pause-poll`, `pause-ack-max`,
   `max-pause-failures`, `max-paused-topics` and `WAITING_SINK`'s cross-node part are dropped. A non-HEALTHY write
   sink on this node still holds the job in `WAITING_SINK`.
4. The maintenance queue's fail-fast enqueue (`RejectedExecutionException`) counts as a pause failure: release locks,
   wait the gap, retry; after 10 consecutive ones, `INTERRUPTED`.
5. Lock lifetime (§11.5) holds: a started maintenance task always runs to completion, and the locks are released only
   after its result (committed or rolled back) is known.
6. **Budget overrun inside the task:** the task can't be cancelled from outside once started. The task itself enforces
   the budget: it checks the elapsed time after each statement and rolls back when the remaining statements can't fit,
   returning "too slow" so the job halves the chunk. A single statement that runs long is bounded by DuckDB's own
   interrupt from a watchdog on the job thread (`DuckDBConnection` cancel of the drain connection's running statement);
   the builder verifies the cancel is safe on the drain connection, otherwise the task's statements are split smaller.

### 5.4 Rules applied before the first chunk (replaces §11.11's node rule reports)

- Pinning (§11.11 first part) is unchanged, including `SUPERSEDED` on a later save and `412` on stale `expected`.
- "Every node has applied the pinned rules" becomes local: the job waits (`WAITING_CONFIG`) until this node's router
  snapshot equals the pin and no batch routed with an older snapshot generation is in flight. That needs §11.5's
  in-flight accounting: `WriteBatch.routingGeneration` and a per-(topic, generation) counter incremented before routing
  and decremented once the batch is committed or dropped and its `known_entities` upsert has ended. No pause gate is
  needed for this, only the counter.
- `config-sync-timeout` (2 min) and `FAILED`/`config-not-applied` stay.

### 5.5 Writes sized for the lake (adds to §11.5 step 4 and §11.10)

- Inserts into an entity table are issued **once per chunk per type**, ordered by `(bucket, entity_id,
  kafka_timestamp, recorded_at)`, so each chunk writes one sorted run per bucket it touches rather than one per
  message.
- Chunk sizing (§11.5 step 6) targets half the budget; on a single process the upper bound
  `joxette.reroute.chunk-messages` defaults to 50 000 as in §11, measured in phase 1's benchmark (§8) and adjusted
  before release.
- After each **segment** (not only at the end) the job requests the threshold-style compaction run of §11.10 for its
  targets, so a whole-topic job doesn't accumulate a segment's worth of small files per bucket before compaction.
- The general table: §11.6 notes an `index` job rewrites nearly every general row's metadata. In place, that is one
  `UPDATE` per chunk; DuckLake writes it as delete files plus new data files. The post-segment compaction merges them.

### 5.6 UI (changes §11.14)

- The dialog gets a third range choice: "All recorded history (from <oldest> to now)" next to From/To, which sends
  `wholeTopic: true` and shows the pre-ledger checkbox when `complete_from` is later than the oldest row.
- With a non-embedded catalog the dialog's Start is disabled with "Rebuilds run only with the embedded catalog for
  now" (from the catalog backend reported by `/config/runtime` or `/health`; builder's choice).
- Progress shows the segment ("segment 3 of 12, 2026-11-01 – 2026-11-08") next to the message counts.
- The duration estimate uses phase 1's measured rate, not §11.5's 1.5 M messages/hour cluster figure.

### 5.7 What "whole topic" fixes (decisions, builder check)

- **Scope:** `wholeTopic: true` always means both scopes, `index` and `messageTypes`, of those the topic supports
  (§11.2). A request that also sends `scope` is a `400`. The dialog hides the scope checkboxes for "All recorded
  history". Without `messageTypes`, an unnamed winner's entity rows would keep the old stored label, which is not
  "what recording would write".
- **`known_entities`:** after the last segment the job runs the existing `rebuild-known-entities` for its routed types
  (status `REBUILDING_KNOWN_ENTITIES`, a non-terminal state between `RUNNING` and `SUCCEEDED`). Its failure sets
  `knownEntitiesStale` and still ends `SUCCEEDED`, as §11.9 handles a failed delta.

## 6. Phase 2: generated SQL for rule evaluation (only if needed)

Entered only when phase 1's benchmark (§8) shows computing D (reading the chunk's payloads into Java and routing them)
takes more than half the job's time on the W7 fixture. Then:

- A compiler turns a pinned plan into SQL when every rule is expressible: value paths matching `SIMPLE_PATH`
  (`EntityIdExtractor`) via `json_extract`/`json_extract_string` on `TRY(decode(kafka_value))::JSON` with `json_type`
  checks mirroring the Java fast path's accepted result types (string, boolean, integer, long; anything else → no
  match, as the Java fallback would yield for those types — to be pinned by the exactness test), key and header sources,
  ordered first-match as `CASE`, tagging labels (literal, extracted value, first object key), typed indexed fields as
  `TRY_CAST`, and the metadata VARIANT built with `from_json(…, '<schema>')::VARIANT` as the writers bind it.
- The bucket comes from Java (`MessageRouter.computeBucket`, Java `String.hashCode`) over the chunk's distinct
  `(type, id)` pairs, joined back as a small table; the erasure check uses the same distinct-id pass.
- A plan with any non-expressible rule (filters, wildcards, deep scans, functions) runs phase 1 for the whole job.
- Exactness: a differential test runs the W7 fixture plus generated edge cases (numbers as ids, floats, nulls,
  duplicate keys, deep nesting > 400, invalid JSON, empty values, non-BMP characters) through both engines and requires
  equal D. Any difference keeps the rule on the Java engine.

## 7. Errors and edge cases (additions to §11.12)

- `409 multi-process-catalog` (5.1); `400` for `wholeTopic` together with `from`/`to` or `scope` (5.7).
- A whole-topic job on an empty source: `SUCCEEDED` at once with zero counts.
- Recording continues during the job: rows appended after the claim are outside the window (`to` = claim time) and
  were routed with the pinned rules (5.4), so they need no rebuild.
- A restart mid-job: `INTERRUPTED` (§11.12), resume re-plans the current segment from its first unfinished chunk.

## 8. Testing (additions to §11's §16)

- **Single-process gate:** a non-embedded catalog configuration → `409 multi-process-catalog` at `POST`.
- **Pause via the write channel:** a recorder submitting batches while a chunk applies never commits between the
  apply's statements (no commit conflict, no interleaved `known_entities` upsert); recording resumes after the task.
- **Whole topic and segments:** a fixture with more positions than a lowered `max-window-messages` is planned in
  several segments, ends `SUCCEEDED`, and equals a fresh ingest of the same messages under the pinned rules.
- **Equivalence (the core test):** record the fixture under rule set R1, change to R2, run a whole-topic job; the
  general and entity tables and `known_entities` equal those of a fresh lake that recorded the same messages under R2
  (row content compared, order-insensitive, duplicates as recorded), for each topic mode. Left out of the comparison:
  `recorded_at` (kept from the original recording) and `known_entities.first_seen`/`last_seen` (ingest stamps them
  from the wall clock). Compared exactly: every other column, and `known_entities`' set of ids, `message_count`,
  `source_topics` and `last_message_type`.
- **Erasure, truncation, retention:** §11's tests, run under the single-process pause.
- **Benchmark (gates phase 2 and the defaults):** W7 (7 days, 1.4 M rows) on local disk and on rustfs: messages per
  hour, time split between planning, computing D, the apply task, and compaction; the longest recording stall per
  chunk; entity-table file count and average size before and after the job plus its compactions.

## 9. Left to the builder

- How D \ S and S \ D reach the maintenance task (Java collections vs a scratch table), 5.3.
- Whether ingest's `known_entities` upsert runs on the drain connection or the shared one, and the matching choice for
  the deltas, 5.3.
- Whether cancelling a statement on the drain connection is safe, 5.3 step 6.
- How the UI learns the catalog backend, 5.6.
- Segment boundary query details, 5.2.
