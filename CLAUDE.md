# Joxette — Kafka Topic Cassette Recorder

## Overview

Joxette is a service that records Kafka topics into "cassettes" — replayable archives stored in DuckLake backed by object storage. Cassettes can be **general** (raw topic stream in order) or **entity-specific** (messages grouped by a business entity like an order, user, or device across multiple topics).

The service leverages DuckLake's **data inlining** feature to buffer small writes in the catalog database before flushing to Parquet on object storage, reducing S3 PUT costs and avoiding the small files problem.

---

## Tech Stack

| Component | Technology | Version |
|---|---|---|
| Language | Java (pure, no Kotlin) | JDK 25 |
| Framework | Spring Boot | 4.0.5 |
| Build | Maven | latest |
| Concurrency/Flows | Jox (softwaremill) | latest |
| Kafka | Jox Kafka module | latest |
| Structured concurrency | Jox structured concurrency | latest |
| Database | DuckDB JDBC | org.duckdb:duckdb_jdbc:2.0.1.0 |
| Storage format | DuckLake (ducklake extension) | latest |
| Object storage | Delegated entirely to DuckDB/DuckLake layer |
| Testing | Testcontainers (Kafka + DuckDB) | latest |

### Key library documentation
- Jox flows, concurrency, backpressure: https://jox.softwaremill.com/latest/
- Jox structured concurrency: https://jox.softwaremill.com/latest/structured.html
- Jox Kafka module: https://jox.softwaremill.com/latest/kafka.html

---

## Core Concepts

### Cassettes

A **cassette** is a replayable recording of Kafka messages. Two types:

- **General cassette**: raw topic stream, one DuckLake table per topic, messages in original order.
- **Entity cassette**: messages for a specific business entity aggregated across multiple topics, one DuckLake table per entity type.

### Data Inlining

DuckLake buffers small writes in the catalog database (DuckDB file) before flushing to Parquet on object storage. This means:
- Sub-millisecond writes for small batches
- Fewer Parquet files on S3 = fewer PUT requests = lower cost
- Queries transparently read from both inlined data and Parquet files — no application-level UNION needed
- Replay cursors must be logical (timestamp, partition, offset), not physical (file path, row number), because the same row may move from inlined to Parquet between queries

Configuration (single source of truth): `joxette.catalog.inlining-row-limit` (default **2000**), applied by `DuckLakeManager` as `CALL lake.set_option('data_inlining_row_limit', N)` (persisted in the catalog, global scope; `0` disables inlining, `null` keeps the catalog's value). An insert of ≤ N rows stays inlined; a larger one is written to Parquet directly. Without it DuckLake's default of 10 applies, and every write batch fans out into one tiny file per `(bucket, month)` partition it touches (a 140-row batch → ~75 one-row files). Inlined rows reach Parquet via `ducklake_flush_inlined_data` — per table in a threshold run once a table holds more than `joxette.compaction.threshold.inlined-flush-rows` (default 50000), and for every table at the end of each cron/manual compaction run. Every flush path goes through `com.joxette.compaction.InlinedFlusher`, which takes each table's compaction lock and skips a table whose lock is held (a flush that loses a short commit conflict is retried inside the same lock hold: at most 4 attempts, only while each lost attempt took < 2 s and 10 s in all; a long one is not retried; a skipped or failed table's rows stay inlined and readable until a later flush). `joxette.inline.threshold-mb/-records` were never wired and have been removed (properties, `/config/runtime`, UI); `DeprecatedConfigWarner` logs a WARN if either is still set.

### DuckDB as Catalog

DuckDB is used as the DuckLake catalog database (not PostgreSQL). This means:
- Single process only — no multi-process writes
- All Kafka consumer threads share one DuckDB JDBC connection; DuckDB serializes writes internally
- All JDBC operations on the shared `Connection` must be serialized via `synchronized(duckDB)` — reads included. The JDBC driver wraps a single native `duckdb_connection` C handle; concurrent Statement executions on that handle are not safe regardless of whether they are reads or writes.
- Work that reaches object storage or must never wait on the shared monitor runs on its own `DuckDBConnection#duplicate()` (same instance, separate native handle), each synchronized on itself: compaction, retention, reconciliation, health/metrics probes, stream timeline queries, SOL preview loads (`solQueryExecutor` over `streamsDuckDbConnection`: 30 s including the queue wait, 2 slots, `503` on timeout; page scans and counts don't retry, entity loads incl. the examples' reload retry transient object-store errors) and stream-replay entity loads (their own `solReplayQueryExecutor`, 2 slots, 5 min per attempt, up to 4 attempts on transient object-store errors, so previews never delay a replay), SOL field hints (their own `solHintsQueryExecutor`, 2 slots, 10 s including the queue wait, so slow hints never take the timeline's threads) and follow-stream catalog probes (beans in `DuckDBConfig`; follow events themselves come from the in-memory recording bus), plus per-writer and per-export connections, the write channel's maintenance connection (drain VT: GDPR scrub + delete, retention fallback; `http_timeout=30`) and `EntityIndexScrubService`'s per-request one (entity truncate, type delete, GDPR delete without a scrub). A wedged httpfs call can then only hold its own connection's monitor. `SET` settings such as `http_timeout` are per-connection.
- If multi-process writes are needed later, there is a **three-stage scaling path** (see `docs/catalog-scaling.md`):
  1. **Embedded DuckDB** (current) — single process, zero ops overhead
  2. **Quack server** (DuckDB 1.5.3+, beta) — DuckDB semantics, multi-process, no PostgreSQL needed; evaluate at DuckDB 2.0 GA
  3. **PostgreSQL** — if Quack becomes a bottleneck; DuckLake schema is identical across all backends, only the connection string changes

---

## Schema

### General Cassette Table (one per topic, in DuckLake)

Table name: `lake.main.general_{sanitized_topic}` (dots → underscores, lowercased — e.g. `my.topic.name` → `lake.main.general_my_topic_name`)

```sql
CREATE TABLE IF NOT EXISTS lake.main.general_{sanitized_topic} (
    recorded_at       TIMESTAMPTZ NOT NULL,
    kafka_offset      BIGINT NOT NULL,
    kafka_partition   INTEGER NOT NULL,
    kafka_timestamp   TIMESTAMPTZ NOT NULL,
    kafka_key         BLOB,
    kafka_value       BLOB,
    kafka_value_str   VARCHAR,
    metadata          VARIANT,  -- metadata index {entities, matched, fields, stamp, skipped}; NULL unless joxette.index.enabled (docs/metadata-index.md)
    ix_stamp          VARCHAR,  -- metadata's stamp when metadata is non-NULL and nothing skipped, else NULL; read arms split on it
    headers           STRUCT(key VARCHAR, value VARCHAR)[],
    message_type      VARCHAR
);
```

Partitioned in DuckLake by `epoch_day(recorded_at)` and sorted by `(kafka_timestamp, kafka_partition, kafka_offset)`, both declared in the `CREATE TABLE`. Stats are skipped for `kafka_value` and `headers`.

Note: `kafka_value_str` has been dropped by a SchemaManager migration; JSON is read with `TRY(decode(kafka_value))`.

### Entity Cassette Table (one per entity type, in DuckLake)

Table name: `lake.main.entity_{sanitized_type}`

```sql
CREATE TABLE IF NOT EXISTS lake.main.entity_{sanitized_type} (
    recorded_at       TIMESTAMPTZ NOT NULL,
    entity_id         VARCHAR NOT NULL,
    bucket            INTEGER NOT NULL,
    message_type      VARCHAR,
    topic             VARCHAR NOT NULL,
    kafka_offset      BIGINT NOT NULL,
    kafka_partition   INTEGER NOT NULL,
    kafka_timestamp   TIMESTAMPTZ NOT NULL,
    kafka_key         BLOB,
    kafka_value       BLOB,
    kafka_value_str   VARCHAR,
    metadata          VARIANT,  -- metadata index {entities, matched, fields, stamp, skipped}; NULL unless joxette.index.enabled (docs/metadata-index.md)
    headers           STRUCT(key VARCHAR, value VARCHAR)[]
);
```

Partitioned in DuckLake by `(bucket, epoch_month(recorded_at))` and sorted by `(entity_id, kafka_timestamp, recorded_at)`, both declared in the `CREATE TABLE`. Entity bucket = `hash(entity_type, entity_id) % configured_bucket_count`. Time partitions follow `recorded_at` because retention deletes on it: partitions wholly past the cutoff are retired without delete files.

### Known Entities Registry (in DuckLake)

```sql
CREATE TABLE IF NOT EXISTS lake.known_entities (
    entity_type     VARCHAR NOT NULL,
    entity_id       VARCHAR NOT NULL,
    first_seen      TIMESTAMPTZ NOT NULL,
    last_seen       TIMESTAMPTZ NOT NULL,
    message_count   BIGINT NOT NULL,
    source_topics   VARCHAR[] NOT NULL,
    PRIMARY KEY (entity_type, entity_id)
);
```

Maintained during ingest: upsert per entity per batch. Powers entity listing, search, and stats endpoints.

### Configuration Tables (plain DuckDB, NOT DuckLake)

These live in the same DuckDB database file but outside DuckLake — they are operational config, not lakehouse data.

```sql
CREATE TABLE IF NOT EXISTS topic_configs (
    topic           VARCHAR PRIMARY KEY,
    mode            VARCHAR NOT NULL,        -- 'general', 'entity_only', 'both'
    max_file_size_mb INTEGER DEFAULT 256,
    max_records_per_file INTEGER DEFAULT 1000000,
    retention_days  INTEGER DEFAULT 90,
    consumer_group  VARCHAR,
    start_from      VARCHAR DEFAULT 'latest',
    paused          BOOLEAN DEFAULT FALSE,
    created_at      TIMESTAMPTZ NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS entity_type_configs (
    entity_type     VARCHAR PRIMARY KEY,
    buckets         INTEGER DEFAULT 256,
    retention_days  INTEGER DEFAULT 365,
    created_at      TIMESTAMPTZ NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS entity_source_mappings (
    entity_type     VARCHAR NOT NULL,
    topic           VARCHAR NOT NULL,
    entity_id_source    VARCHAR NOT NULL,     -- 'key', 'value', 'header'
    entity_id_expression VARCHAR NOT NULL,    -- JSONPath or literal
    entity_type_source   VARCHAR,            -- null means literal in entity_type_configs
    entity_type_expression VARCHAR,
    PRIMARY KEY (entity_type, topic)
);

CREATE TABLE IF NOT EXISTS compaction_history (
    id              BIGINT PRIMARY KEY,
    target          VARCHAR NOT NULL,
    started_at      TIMESTAMPTZ NOT NULL,
    completed_at    TIMESTAMPTZ,
    status          VARCHAR NOT NULL,
    files_before    INTEGER,
    files_after     INTEGER,
    bytes_reclaimed BIGINT
);
```

### Headers

Kafka headers allow duplicate keys and binary values. We store as `LIST(STRUCT(key VARCHAR, value BLOB))`.

Provide helper functions (registered as DuckDB macros at startup):
- `headers_get(headers, 'key')` → first value for that key
- `headers_get_all(headers, 'key')` → all values for that key as a list
- `headers_put(headers, 'key', value)` → appends a key-value pair
- `headers_to_map(headers)` → lossy conversion to `MAP(VARCHAR, VARCHAR)`, last-write-wins on dupes

### VARIANT vs JSON

**Decision: use VARIANT (confirmed, duckdb_jdbc 1.5.3.0).**

DuckDB 1.5 introduced the VARIANT type (JSON shredded to binary, up to 100× faster analytical queries). We ran a full round-trip probe through DuckLake's Parquet serialisation path — inlining disabled to force the Parquet code path — using 18 test cases spanning four payload classes:

| Test class | What it covers |
|---|---|
| `RoundTripTests` | Core probe + four JSON payload shapes (object, string, nested, array) |
| `DecimalParquetTests` | Small decimal Parquet encoding fix in 1.5.3 (`0.01`, `99.50`, `1234567.89`, `0.001`) |
| `SelectionVectorTests` | Selection-vector indexing fix in 1.5.3 (5 rows read back in order; filtered SELECT returns correct rows) |
| `CleanupTests`, `InliningRestoreTests`, `SchemaManagerInitializeTests` | Lifecycle correctness |

All 18 tests pass. VARIANT is therefore the column type for the `value` / `metadata` column in both general and entity cassette tables. `SchemaManager.probeVariant()` still runs at startup as a safety net — if a future DuckLake build regresses, it falls back to JSON automatically with no schema change needed.

---

## Entity Routing

### Configuration Model

Entity routing is entity-centric, not topic-centric. One entity type can have messages in multiple topics.

```yaml
entities:
  - type: "order"
    buckets: 256
    sources:
      - topic: "orders.events"
        entity_id:
          source: value              # 'key', 'value', or 'header'
          expression: "$.order_id"   # JSONPath
      - topic: "payments.events"
        entity_id:
          source: value
          expression: "$.payment.order_id"
```

Both `entity_type` and `entity_id` can be:
- **literal**: a static string (e.g., entity type is always "order")
- **expression**: extracted from the message via JSONPath on key, value, or header

### Topic Recording Modes

Each topic has a mode:
- `general` — record raw topic stream only, no entity extraction
- `entity_only` — extract entities and write only to entity cassettes, discard unmatched messages
- `both` — record general stream AND route to entity cassettes

### Cross-Topic Entity Ordering

Entity cassettes aggregate messages from multiple topics. Ordering is by `timestamp` (Kafka producer timestamp) as primary, `recorded_at` (service ingestion time) as tiebreaker. Cross-topic ordering is best-effort based on producer timestamps (clock skew is possible). See [`docs/entity-ordering.md`](docs/entity-ordering.md) for the full caveat and guidance on when to use `recorded_at`-primary ordering instead.

### Bucketed Entities

Entity IDs are hashed into a configurable number of buckets (e.g., 256). Parquet files are partitioned by `(bucket, epoch_month(recorded_at))`. Replaying one entity scans only its bucket's files. File layout:

```
main/entity_{type}/bucket={n}/epoch_month={months_since_epoch}/ducklake-{uuid}.parquet
main/general_{topic}/epoch_day={days_since_epoch}/ducklake-{uuid}.parquet
```

---

## Recording Pipeline (Jox)

```
Jox KafkaSource (per topic)
    │
    ▼
Flow<KafkaMessage>
    │
    ├── .grouped(batchSize, batchTimeout)   ── batching for throughput
    │
    ▼
Flow<List<KafkaMessage>>
    │
    ├── .map(batch -> route(batch))         ── entity extraction + routing
    │
    ▼
Flow<RoutedBatch>
    │
    ├── .map(batch -> write(batch))         ── DuckLake bulk insert
    │
    ▼
Flow<WriteResult>
    │
    ├── .map(result -> commit(result))      ── Kafka offset commit
    │
    ▼
    drain
```

### Structured Concurrency

Each topic recorder runs in a Jox supervised scope. If DuckLake writer fails → scope cancels Kafka source. If Kafka source disconnects → everything shuts down cleanly. `RecordingCoordinator` manages these scopes and can start/stop them dynamically via REST API.

### Backpressure

Flows naturally: DuckLake writes slow down → batching buffer fills → Kafka consumption slows → consumer lag increases. Lag is the pressure valve.

### At-Least-Once Semantics

Kafka delivers at-least-once. Deduplication on read (not write): the `(topic, partition, offset)` tuple is unique, replay queries can use `QUALIFY` or `DISTINCT ON` to filter duplicates. Duplicates in storage are harmless.

### Batching Config

```yaml
joxette:
  recording:
    batch-size: 10000
    batch-timeout-ms: 1000
```

---

## Threading Model

### Virtual Threads (Java 25)

Spring Boot 4 runs on a virtual thread executor by default. Every HTTP request, scheduled task, and Jox-managed fiber runs on a virtual thread. Platform thread pool sizing (`corePoolSize`, `maxPoolSize`) is irrelevant — the JVM schedules virtual threads onto carrier threads automatically. The only tuning knob is the number of carrier threads, which defaults to `Runtime.availableProcessors()` and rarely needs changing.

Virtual threads make blocking I/O cheap. Kafka poll, DuckDB JDBC calls, and object storage reads all block without consuming carrier threads. No reactive programming or async callbacks are required.

### DuckDB Write Serialization

DuckDB enforces single-writer semantics. Rather than relying on JDBC-level synchronization, all write paths funnel through a single bounded `Channel<WriteBatch>` (Jox). One dedicated virtual thread drains this channel and executes every INSERT/UPSERT sequentially.

This mirrors the Akka pinned-dispatcher pattern for blocking I/O: one logical thread owns the resource. The difference is that here no explicit thread pinning is needed — the drain loop is a tight virtual-thread loop that never yields voluntarily between dequeue and execute, so the JVM keeps it on the same carrier for the duration of each write.

```
Kafka VT 1 ──┐
Kafka VT 2 ──┼──▶  Channel<WriteBatch> (bounded, capacity N)  ──▶  drain VT  ──▶  DuckDB
Kafka VT N ──┘
```

Reads (replay API) bypass the *write channel* (they never enqueue onto `Channel<WriteBatch>`), but each request's `Statement` execution on the shared `Connection` is still wrapped in `synchronized(duckDB)`, exactly like the write path. DuckDB's native `duckdb_connection` handle does not permit concurrent `Statement` execution regardless of read/write.

### Thread and Scope Responsibilities

| Subsystem | Concurrency unit | Parallelism | Notes |
|---|---|---|---|
| Kafka consumers | One `TopicLifecycleActor` + VT per topic | Dynamic (one VT per source by default) | Supervised by `RecordingCoordinatorActor`; exponential-backoff restart |
| DuckDB writes | Single VT draining `Channel<WriteBatch>` | 1 always | Serializes all INSERTs; natural backpressure via channel capacity. Between batches it also runs queued maintenance tasks (`submitMaintenance`), ahead of the next batch |
| DuckDB reads (replay) | Virtual thread per HTTP request | Unbounded (VT) | Separate `Statement` per request; serialized via `synchronized(duckDB)` alongside writes — concurrent reads are NOT safe on DuckDB's shared native handle |
| Replay-to-topic (SSE) | One `ReplayActor` + VT per request | Unbounded (one per active replay) | Supervised by `ReplayCoordinatorActor`; `FlowReplayEngine` runs in Jox supervised scope; cancelled on client disconnect |
| Compaction | Dedicated Jox scope, cron-triggered | 1 (isolated lifecycle) | Reads and writes; holds write channel slot during merge |
| REST API | Spring Boot 4 virtual thread executor | Unbounded (VT) | Default; no configuration needed |

### Dynamic Topology

`RecordingCoordinator` owns a `Map<String, RecorderScope>` keyed by topic name.

- **Add topic**: fork a new child Jox scope under the coordinator's root scope; the scope starts the Kafka source and wires it to the shared write channel.
- **Remove topic**: cancel the scope for that topic; the Kafka source stops, in-flight batches already enqueued on the write channel drain normally before the scope exits.
- **Write channel**: created once at startup, lives for the service lifetime. Adding or removing topics does not recreate or resize it.

### Backpressure

The write channel capacity (`N × batchSize` slots) is the primary backpressure valve. When DuckDB writes are slow, the channel fills, Jox `send` blocks the producing virtual thread, the Kafka poll loop stalls, and consumer lag rises. Lag is the observable downstream indicator of write pressure.

No explicit flow-control protocol is needed — Jox channel semantics provide it for free.

### Per-Topic Write Isolation Tradeoff

The default design uses a single global write channel shared across all topics.

| Approach | Pros | Cons |
|---|---|---|
| Single global channel (default) | Simple; one drain loop; no per-table coordination | A slow table (large entity merge) can delay writes for unrelated topics |
| Per-table channels | Noisy-neighbor isolation; each topic drains independently | N drain loops; N-way coordination on `known_entities` upserts; more complex lifecycle |

Start with the single channel. If noisy-neighbor latency becomes measurable, promote to per-table channels by adding a `Map<String, Channel<WriteBatch>>` in `CassetteBatchWriter` and a drain VT per channel.

### Configuration

```yaml
joxette:
  threading:
    write-channel-capacity: 128     # slots in the global write channel (default 128)
    compaction-thread-type: virtual # virtual | platform (default virtual)
```

| Property | Default | Effect |
|---|---|---|
| `write-channel-capacity` | `128` | Bounded channel size; raise if write bursts cause unnecessary consumer lag |
| `compaction-thread-type` | `virtual` | Set to `platform` if a compaction library holds a monitor across I/O and triggers virtual-thread pinning warnings |

---

## Compaction

### What Gets Compacted

- **Inlined data flush** — `ducklake_flush_inlined_data`: per table in threshold runs (inlined rows > `threshold.inlined-flush-rows`, flush only), for all tables at the end of cron/manual runs; all go through `InlinedFlusher` (per-table compaction lock, a held table is skipped; a flush losing a short commit conflict is retried within the same hold, ≤ 4 attempts, only while each lost attempt took < 2 s and ≤ 10 s in all; a flush that still loses its conflict runs once more as a write-channel maintenance task, which pauses recording of every topic for that flush so it can't lose to this process's recorders, and a table whose paused flush took ≥ 2 s is flushed paused straight away next time, one whose paused flush was shorter goes back to unpaused flushes; on object storage a flush of appended rows takes about 1 s, but one with pending deletes takes seconds to tens of seconds per table, because DuckLake writes their delete files one at a time and reads any existing one first (measured 6–13 s for 256 partitions at 20 ms latency and 23–45 s at 80 ms, against 0.4–0.7 s for appended rows; duckdb/ducklake#2038), one table after another in a cron run; each paused flush logs "(N data files had pending deletes)" next to its duration (`CassetteCatalogStats.pendingDeleteFiles`, read before the pause), and `FlushProgressCanaryTest` fails if DuckDB starts reporting flush progress, so live progress can be revisited; a GDPR erase queued behind such flushes answers a retryable `503`/`409` (below) and retention waits up to 3 min for the drain; switch `joxette.compaction.paused-flush-enabled` (default true), timer `joxette.compaction.flush.pause`; one shared `InlinedFlusher` bean), as do `POST /cassettes/topics/{topic}/compact` (flushes only that topic's general table) and the per-type and full `known_entities` rebuilds
- **General cassette compaction** — off by default, only needed if service restarts leave undersized files
- **Entity cassette compaction** — most important; merges small files per bucket into larger ones

### Entity Compaction Strategy

1. Scan buckets where file count exceeds threshold (e.g., >10 files per bucket per time window)
2. Read all files in that bucket, merge, re-sort by `(entity_id, timestamp, recorded_at)`
3. Write back as fewer, larger files
4. DuckLake catalog updated to point to new files, old files marked for deletion

### Triggering

- **Cron** — configurable schedule (default: daily at 3am)
- **REST** — `POST /compaction/trigger` with optional body to scope to specific targets
- **Lookback** — only merge files that entered the lake more than N days ago (default: 1), via `ducklake_merge_adjacent_files(older_than => …)`, so files still being added to are left alone
- **File-count threshold** — `CassetteFileCountMonitor` checks the catalog every `threshold.check-interval` (default 5 min) on its own thread (never the shared `compactionTaskScheduler`), reading `healthDuckDbConnection` (a `duplicate()`, metadata only: `ducklake_table_info` + the inlined-data tables, via `CassetteCatalogStats`). It requests one `triggered_by=threshold` run through the compaction singleton (`SingletonThresholdCompactionTrigger`; busy while any run is in progress → retried next tick):
  - tables over `entity.max-files` / `general.max-files` (default 20000) live data files are flushed and merged (targets `order`, `general:<topic>`) with `threshold.lookback-minutes` (default 0 = files of any age). `ducklake_merge_adjacent_files` rewrites a partition's existing sub-target-size files together with the new ones, so a hot partition is rewritten on every such merge — hence merges only for the file-count limit, plus back-off: once a merge was requested at N files and the count hasn't dropped below N, the table isn't merged again until it reaches N + `threshold.retrigger-growth-files` (default 5000). Named general topics are merged even when `general.enabled=false`. Snapshot expiry/cleanup runs only when something was merged.
  - tables only over `threshold.inlined-flush-rows` inlined rows are just flushed (`flush:<target>`, no merge).
  - a threshold run flushes each target table under its compaction lock and skips it while the lock is held (a flush rewrites delete files in place and removes the old ones, which breaks a lock holder's open transaction, e.g. a re-route chunk apply).
  - INFO logs give before/after live file counts; gauge `joxette.cassette.data.files{table_type, entity_type|topic}`.
  - Inlined-row counting reads `__ducklake_metadata_lake.*` directly, i.e. the embedded-catalog naming; on another catalog backend it reports 0 inlined rows (so only the file-count trigger works there).
- **Exclusivity** — `CompactionSingletonActor` is the only owner of the cron (there is no `@Scheduled` compaction job) and runs one compaction at a time: per process in `clustering.mode: catalog`, cluster-wide in `pekko-management`. Across processes in catalog mode, per-table `compaction_locks` keep two merges off the same table. A cron slot that fires during a threshold run runs as soon as that run finishes; one that fires during a cron/manual run is skipped. `compaction.enabled=false` stops this node's singleton from scheduling cron runs and the monitor from starting.
- **Placement (`compaction` role)** — `joxette.roles` (env `JOXETTE_ROLES`, comma-separated; unset/empty/`all` = every role) is bound in `JoxetteProperties` and passed to Pekko as `pekko.cluster.roles`. Only `compaction` is enforced: the singleton is created with `ClusterSingletonSettings.withRole("compaction")` (`PekkoConfig.compactionSingletonActor`), and `CassetteFileCountMonitor` / `RetentionScheduler` carry `@ConditionalOnCompactionRole`. So in catalog mode a node without the role runs no compaction cron, threshold check or retention cron; in pekko-management mode the singleton lands on the oldest Up `compaction` member. `POST /compaction/trigger`: pekko-management → the singleton, or 503 when no reachable Up member has the role. Catalog mode → a role node runs it locally; a node without the role forwards it (`CompactionTriggerForwarder`, RestClient, body + `X-API-Key`/`Authorization` passed through, `X-Joxette-Forwarded: 1` loop guard, status/body relayed, failure → 503) to `<joxette.compaction.trigger-endpoint>/v1/compaction/trigger`, which Helm/operator set to the `<fullname>-compaction` Service; with no endpoint, 503. `CompactionNodeAvailability.available()` is cluster-level: pekko-management = membership; catalog = this node or a live `joxette_instances` row (`node_roles` column; null = legacy, every role). WARN at most every 5 min when none (catalog: after 3 consecutive missing heartbeats and a 2 min startup grace; snapshot read on the health duplicate(), failed read keeps the last snapshot). `compactionEnabled` (health, registry, cluster UI) = `compaction.enabled && role`. `trigger-retention` / `trigger-reconciliation` and `ReconciliationScheduler` are not gated. `recorder`/`entity-router`/`replay` are labels only. See `docs/clustering-deployment.md` §3.

### Configuration

```yaml
joxette:
  compaction:
    schedule: "0 3 * * *"
    paused-flush-enabled: true   # a flush losing to the recorders retries with recording paused
    threshold:
      enabled: true
      check-interval: PT5M
      lookback-minutes: 0
      retrigger-growth-files: 5000
      inlined-flush-rows: 50000
    entity:
      max-files: 20000
      min-files-per-bucket: 10
      target-file-size-mb: 256
      lookback-days: 1
    general:
      enabled: false        # cron only; threshold runs compact a fragmented general table anyway
      max-files: 20000
      min-files-per-partition: 20
      target-file-size-mb: 256
```

---

## REST API

### Topic Recording Management

| Method | Path | Description |
|---|---|---|
| GET | `/topics` | List all configured topic recordings with mode and status |
| POST | `/topics` | Register a new topic for recording |
| GET | `/topics/{topic}` | Get config and stats for a topic |
| PUT | `/topics/{topic}` | Update topic config |
| DELETE | `/topics/{topic}` | Stop recording (doesn't delete data) |
| POST | `/topics/{topic}/pause` | Pause consumption |
| POST | `/topics/{topic}/resume` | Resume consumption |
| GET/PUT | `/topics/{topic}/matchers` | Ordered tagging rules (`id`, `ordinal`, `labelFrom` literal/value/firstKey); version as `ETag`, `PUT` replaces/reorders with `If-Match` (412 on a stale version) |
| POST | `/topics/{topic}/matchers` | Insert a tagging rule at `position` (an existing literal label: deprecated in-place update) |
| PATCH/DELETE | `/topics/{topic}/matchers/{id}` | Change or delete one tagging rule by id (a `DELETE` segment that is no rule id: deprecated label delete) |

### Entity Type Management

| Method | Path | Description |
|---|---|---|
| GET | `/entities` | List all registered entity types with stats |
| POST | `/entities` | Register a new entity type |
| GET | `/entities/{entity_type}` | Get config, source mappings, stats |
| PUT | `/entities/{entity_type}` | Update entity config |
| DELETE | `/entities/{entity_type}` | Remove entity type (doesn't delete data) |
| GET | `/entities/{entity_type}/sources` | List topic→entity mappings |
| POST | `/entities/{entity_type}/sources` | Add a source topic mapping |
| DELETE | `/entities/{entity_type}/sources/{topic}` | Remove a source mapping |
| GET | `/entities/{entity_type}/sources/{topic}/matchers` | Ordered matchers with their list `version` (`ETag`); `PUT` takes `If-Match` (412 on a stale version) |

### Cassette Replay

All replay endpoints support three response formats via `Accept` header:
- `application/json` — paginated response (default)
- `text/event-stream` — SSE streaming
- `application/x-ndjson` — NDJSON streaming

All read endpoints also accept `order=asc|desc`, `follow=true` (live-tail after
history drain; SSE/NDJSON; incompatible with `to`/`offset_to`),
`transform`/`transform_preset` (apply a transform pipeline on read), and
`start_at`/`start_delay_ms` (delayed start).

Streams (SSE/NDJSON) have no server-side time limit by default: they run until the
replay ends or the client disconnects (a disconnect is noticed at the next write —
record or follow heartbeat — and cancels the query). `joxette.replay.stream-timeout`
(Duration, default `0s` = none; `JoxetteProperties.Replay`) caps NDJSON
(`StreamingResponseBody`) streams, measured from the request start (a scheduled replay's
`start_delay_ms`/`start_at` wait counts toward it); it
replaces the container's async default (Tomcat 30 s), which used to cut long NDJSON
replays mid-body. `StreamingResponseInterceptor` (registered in `WebConfig`) applies it
and binds the response so each NDJSON line is flushed (Spring 7 hands
`StreamingResponseBody` a non-flushing stream; see `StreamingResponseContext`). An NDJSON
stream the server ends early (failure, stream timeout, interrupt of its thread) ends, best
effort (a call stuck > 5 s past the timeout gets none), with a `{"_error":{…}}` line
(`ERR_STREAM_INTERRUPTED`, 503, for the timeout/interrupt). Timeout and client-gone are
signalled through `StreamCancellation`, checked before every record/heartbeat, not the
thread interrupt (Spring's async response lock swallows it). The interceptor applies to
every `Callable`/`WebAsyncTask`, not only NDJSON. A failing SSE stream ends with `event: error`. SSE emitters are created with
`new SseEmitter(0L)` (no timeout). Test: `StreamingReplayTimeoutTest` (real Tomcat).

**General cassettes:**

| Method | Path | Query Params | Description |
|---|---|---|---|
| GET | `/cassettes/topics/{topic}` | `from`, `to`, `partition`, `offset_from`, `offset_to`, `limit`, `cursor`, `order`, `follow` | Replay general cassette |

**Entity cassettes:**

| Method | Path | Query Params | Description |
|---|---|---|---|
| GET | `/cassettes/entities/{entity_type}` | `prefix`, `limit`, `cursor`, `active_since` | List known entity IDs |
| GET | `/cassettes/entities/{entity_type}/{entity_id}` | `from`, `to`, `limit`, `cursor`, `order`, `follow`, `last_n`, `dedup`, `message_types`, `output`, `state_fold`, `response_format`, `timeline_bucket`, `sol`, `sol_output` | Replay entity cassette |
| GET | `/cassettes/entities/{entity_type}/{entity_id}/stats` | — | Message count, time range, source topics |
| GET | `/cassettes/entities/{entity_type}/search` | `from`, `to`, `source_topic`, `min_messages`, `limit` | Find entities matching criteria |
| GET | `/cassettes/entities/{entity_type}/sol-fields` | — | Metadata-index fields of the type's source topics as SOL names `{indexFields:[{name (`ix_<name>`), type, source, expression, topics}]}`, sorted by name, for editor autocomplete; `404` for an unknown type; no `X-API-Key` |
| GET | `/cassettes/entities/{entity_type}/sol-hints` | `from`, `to` (inclusive), `requestId` | Field hints for the SOL editor from the newest 200 messages of each of the 50 events with the newest messages (`com.joxette.streams.hints`): `{sampledPerEvent, events:[{name, sampled, fields:[{name, kind, indexed, present, distinct, values, example?, min?, max?}]}], eventsCut}`, names as SOL reads them after `A[0].`; a sample, never a rule. One row per (topic, partition, offset), the latest copy; messages over 256 KiB are neither fetched nor counted; ≤ 100 fields per event, depth ≤ 6, `[0]` of lists, 10 values when ≤ 50 distinct, texts > 128 chars never returned; `ix_` fields via `FieldExtractor` with their declared kind (header/key ones: name and kind only). Reads at most `joxette.sol.hints-max-files` data files (default 1000, `0` = no limit, embedded catalog only): the most recently recorded ones whose Kafka-time range touches the window, by a `recorded_at` cutoff from the catalog's file statistics (`HintsCutoff`); fewer than 200 messages found that way = every file of the window is read after all; with more files, the answer has `recordedFrom` and the editor flags no unknown events. On its own `solHintsQueryExecutor` (2 slots), one 10 s deadline, queue wait included, for all its statements (values in batches of ≤ 32 MB), not cached. `404` unknown type, `503` timeout or `ERR_REQUEST_CANCELLED`; no `X-API-Key` |
| POST | `/cassettes/entities/{entity_type}/batch` | body: `{ids[≤100], from, to, messageTypes, lastN, dedup, output, stateFold, responseFormat, timelineBucket}` | Replay up to 100 entity IDs as one NDJSON stream, grouped by entity |

**Stream timeline** (`com.joxette.timeline`, see [`docs/stream-timeline.md`](docs/stream-timeline.md)):

| Method | Path | Description |
|---|---|---|
| GET | `/timeline/density` | Counts per (lane, colour, bucket); top 50 lanes + pinned + `other` |
| GET | `/timeline/events` | Events in time order, ≤ 2000 per page, signed cursor, `find`; `dim=<key>:<value>` chips mark each event `dimmed` (judged on the full record) |
| GET | `/timeline/follow` | Multiplexed SSE: `event`, `lane-status`, `unavailable`, `available`; takes `dim` chips like `/events` |
| GET | `/timeline/fields` | JSON paths detected in recent values, routed entity types, whether message types exist |
| GET | `/timeline/values` | Top values of one dimension (prefix, limit <= 200) |
| GET | `/timeline/header-keys` | Header keys by rows carrying them: top `limit` (≤ 50, default 20) of the newest 2000 rows, or every row of the window matching `q` (case-insensitive, literal) |
| GET | `/timeline/range` | The source's recorded span `{from, to}` (first/last kafka_timestamp; null/null when empty), used by Fit |
| GET | `/timeline/record` | One event's value and headers by (topic, partition, offset) within 1 s of `at`; 404 if missing |

Source: `topics=a,b`, `entity=<type>:<id>` or `entityType=<type>` (every entity of one type, whole `entity_<type>` table, lanes default `entity:<type>`, follow via `CassetteRecordingBus.subscribeEntityType`).

Filters: repeatable `filter=<dim|hide|only>:<key>:<value>` on density, events, values and follow. `hide` drops and `only` keeps matching events on the server (`only` values of one key OR-ed, keys AND-ed, hide on top; entity keys via `EXISTS` pruned by bucket); `dim` is the browser's.

All of them run on per-query `duplicate()`s of `streamsDuckDbConnection` (10 s timeout including queue wait, 503 on timeout), never on the shared connection: density, events, `/fields`, `/values`, `/range` and follow probes share 8 platform threads; `/record` has its own 2. A read sent with `requestId=<uuid>` (a query param, kept out of query keys; the UI adds it whenever it passes an `AbortSignal`) is stopped by `POST /timeline/requests/{id}/cancel` (no body, always 204, the one mutation exempt from `X-API-Key`; the read ends 503 `ERR_REQUEST_CANCELLED`; `TimelineRequests`, a ScopedValue read by `StreamQueryExecutor`).

With `joxette.timeline.server-timing=true` (default off) the JSON reads (density, events, values, range, fields, header-keys; not follow/record) add `Server-Timing: wait, query, build, serialize` (`RequestTiming`, see the docs).

Entity replay shaping params:
- `output` = `events` (default) \| `state` (fold to current-state JSON; `state_fold` = `merge_patch` \| `last_value` \| `last_per_topic`) \| `diff` (per-event field deltas)
- `response_format` = `events` (default) \| `timeline` (bucketed by `timeline_bucket` = `MINUTE`/`HOUR`/`DAY`, auto) \| `portrait` (compact summary) — JSON only
- `dedup` = `offset` (default) \| `value` \| `none`
- `sol` = SOL query over the full sequence; `sol_output` = `events` \| `annotated` \| `summary`

### Replay to Kafka

| Method | Path | Description |
|---|---|---|
| POST | `/cassettes/topics/{topic}/replay-to-topic` | Immediate general-cassette replay into Kafka |
| POST | `/cassettes/entities/{entity_type}/{entity_id}/replay-to-topic` | Immediate entity-cassette replay into Kafka |
| POST | `/cassettes/{...}/replay` | Same, but schedulable via `start_at`/`start_delay_ms` → `202` + replay id |
| GET | `/cassettes/scheduled` | List pending/running scheduled replays |
| DELETE | `/cassettes/scheduled/{id}` | Cancel a pending scheduled replay |
| POST | `/streams/{id}/replay-to-topic` | Replay a named stream into Kafka on its SOL schedule (SSE of `ReplayProgress`) |
| POST | `/streams/{id}/replay-estimate` | Entities/messages a stream replay covers and how long it takes (`ReplayEstimate`) |

`?speed=` is a real-time multiplier (1.0 = real-time). The `ReplayToTopicRequest` body:
- `targetTopic` — destination; omit (with no `topicMappings`) for **identity routing** (each record → its original topic)
- `topicMappings` — `{sourceTopic: targetTopic}` per-source overrides; absent topics fall back to `targetTopic` then to the original name
- `partitionStrategy` — `DEFAULT` (Kafka partitioner) \| `PRESERVE` (verbatim source partition; requires equal counts) \| `MODULO` (`source % target_count`)
- `from`/`to`/`partition`/`offsetFrom`/`offsetTo` — record filters (offset/partition filters apply to topic replay only)
- `transforms` — `restamp` + JSONPath `fieldSubstitutions`

`GET /streams` and `GET /streams/{id}` (and the `POST`/`PUT` answers) add `solParams` to each definition: the `param` declarations of its `sol` in order, shaped like `sol-examples`' `params`, computed when read, left out when it has no SOL or the SOL doesn't parse, ignored when sent.

**Named stream replay** (`POST /streams/{id}/replay-to-topic?speed=`, `com.joxette.streams.replay`): body `StreamReplayRequest {targetTopic, topicMappings, partitionStrategy, transforms, from, to, entityId, params}` (routing/partitioning as above). The entity is the request's `entityId`, else the stream's; null = type-wide, which needs a window (request `from`/`to`, each overriding the stream's `source.from/to`, `[from, to]` inclusive) of at most 31 days. Each session loads through `StreamSequenceLoader`, runs the bound SOL program (`params` → `SolProgram.bind`), is timed with `Schedule.of` over all final events, synthetic ones included (each event waits its `pace`, else recorded gap / `speed`) — the preview's steps — and sends only the events that map back to a record (`SolResultMapper.survivors`), each at its offset in that schedule. `StreamReplayService` merges sessions lazily (`ScheduledMerge`, pages of 10000 session starts by `(firstTs, entityId)`, each page one GROUP BY over the window under the shared lock; a type-wide session starts at `(firstTs − earliest firstTs in the window) / speed`, a single entity at once; session starts and counts keep only `source.messageTypes`, like the loader) and `FlowReplayEngine.sendScheduled` sends each message at replay start + its offset: the stream's stored `transform` steps first (with provenance headers; a fan-out copy keeps its offset), then the request's field substitutions, then restamp (timestamp = wall-clock replay start + scheduled offset). Runs through `ReplaySseLauncher` (the `ReplayCoordinatorActor` path; client disconnect cancels; the send loop checks the interrupt before every message). `400 ERR_VALIDATION` (field named): stream `output` not `events`, `solOutput` not `events`, `source.lastN`, `source.dedup` other than `offset`, a missing or > 31-day type-wide window (`from`/`to`), `speed ≤ 0`, an `entityId` other than the one the stream binds; `400 ERR_SOL_PARAM` bad `params`; `404` unknown stream. All checks run before the stream opens. `POST /streams/{id}/replay-estimate?speed=` (same body, target fields ignored; validates through the same `StreamReplayService.prepare`) returns `ReplayEstimate {entities, messages, sampledEntities, sampledMatched, replayedMs, sampled}`: `entities`/`messages` are `EntityReplayService.countWindow` (exact; messages = rows of `source.messageTypes` before SOL), the schedule comes from the same `SessionSource` + `ScheduledMerge` over the first `min(entities, 500)` sessions by start (`replayedMs` = last sent offset, `sampledMatched` = examined sessions that would send, `sampled` = entities > 500); a single entity gives `entities=1`, `sampled=false`.

Both SSE replays go through `ReplaySseLauncher`: a replay that fails after the stream
opened ends it with `event: error` (ProblemDetail payload); a named-stream replay
(`/streams/{id}/replay-to-topic`) writes a `:heartbeat` comment every 15 s while it waits
(`ReplayClock.withHeartbeat`), and a failed write cancels it; its `PRESERVE` mismatch on a
configured source topic is a 400 before the stream opens (`ReplayTargetTopics.checkPreserve`).

Routing and partition resolution are pure functions on `ReplayEngine`
(`resolveTargetTopic`, `resolvePartition`) and the partition count is supplied
via an injected `Function<String,Integer>` lookup, so `joxette-core` stays free
of Spring/Kafka. See [`docs/replay-pipeline.puml`](docs/replay-pipeline.puml).

### SOL & Sequence Matching

SOL is specified in `docs/sol-specification.md`. Beyond Motif's operations Joxette has `collapse x` (of every run of consecutive `x` events keeps the first) and, beside `after(Tag)`, `before(Tag)` (the events before the tag's first one).

| Method | Path | Description |
|---|---|---|
| POST | `/cassettes/topics/{topic}/match-sequences` | NFA-style sequence match over a topic; returns stats + example matches |
| POST | `/cassettes/entities/{entity_type}/match-sequences` | Sequence match over an entity (`entityId` param) |
| POST | `/cassettes/topics/{topic}/sol-match` | Run a SOL query over a topic's messages, matched as one sequence: at most the window's first 20,000 (`searchedUntil` = the last one searched when it holds more, else null), loaded in one statement on `solQueryExecutor` (30 s incl. queue wait, `503` on timeout), never the shared connection; optional `requestId` as on `sol-examples` |
| POST | `/cassettes/entities/{entity_type}/{entity_id}/sol-match` | Run a SOL query over an entity's event sequence |
| POST | `/cassettes/entities/{entity_type}/sol-examples` | Batch preview over up to `maxSequences` entities (≤ 5000), walked in pages of 100 by `entity_id` (only entities with events in the window/types) through `StreamSequenceLoader.loadPage` with only the fields the query references (`SolFieldPlan.forPreview`), each page cached in `SequencePageCache` (Caffeine, by type, window, types, plan key and page start, not the lake snapshot; reused while younger than `joxette.sol.preview-cache-max-age` (default 60 s) from its load, 10 min after last access at most; every entry of a type dropped in-process by `EntityRowsRemoved`, published when a GDPR delete, entity truncate, entity-type delete or entity retention run ends; bound min(`joxette.sol.preview-cache-max-bytes` 256 MB, 10 % of max heap) of estimated heap: 2 bytes/char of value, key, headers, ids, `ix_` dims + 300 bytes/record), so an edit that keeps the referenced fields or a larger `maxSequences` reloads nothing already scanned; counts, model, `next` and `sunburst` come from those pages, examples from a second run on their entities' full records (`loadEntities`, `forReplay` plan); the result adds `entityTotal` (`countEntities`, cached the same way). Body `{query, from, to, maxSequences, exampleLimit, params, speed (default 1, >0 else 400), messageTypes}`; `params` bind the query's `param` declarations; the answer's `params` lists the declarations in order (`[{name, type (duration \| integer \| number \| string \| boolean), default}]`, defaults as declared, not the values sent, a duration's as SOL text; `[]` without any), and a `400 ERR_SOL_PARAM` carries the same `params` next to `param`. Optional `requestId` query param as on the timeline reads (bound via `TimelineRequests`): `POST /timeline/requests/{id}/cancel` stops it (`503 ERR_REQUEST_CANCELLED`); the editor cancels each preview a newer keystroke supersedes, and loads page mode a page at a time as its rows are scrolled (no scan limit; query object in the URL: `sol`, `speed`, `unmatched`, `tab`, `example`, `pages`, see `docs/stream-timeline.md`). Examples list matched sequences first (unmatched ones fill the remaining `exampleLimit` slots). Each example carries per-pattern-element `segments` (`kind` prefix/tag/gap/suffix, `element`, post-pipeline `from`/`to`, `originalMs` recorded time, `replayedMs` via `Schedule.of` at `speed`), `timestamps`, `originalTotalMs`, `replayedTotalMs`; the result adds the sums and `matchOperation`; model rows add `kind`, `element`, `sourceStart`/`sourceEnd`, `medianOriginalMs`/`p90OriginalMs` (nearest-rank), `reached` (scanned sequences that got at least to that step; the scanned total for prefix, the matched total for suffix) and `optional` (the step allows zero events), and are returned when nothing matched too (count 0, no timings); each example also carries `recorded` (pre-SOL events with topic/partition/offset, ≤ 80, `recordedTruncated`), `sources` (recorded index per event, null = synthetic), `offsetsMs` (schedule offsets), `recordedKept` (per shown record: any reshaped event, uncapped, replays it), `pathNodes`/`recordedPathNodes` (cut at the last kept node), `fields` (the final sequence's dims without `entity_id`, plus `split_count` when split; non-primitive values as text), `pieces` `{from, to, fields}` (the last surviving `match split`'s pieces: the run before a match with the match, the tail its own piece; one `[0, n)` piece when unsplit; pieces starting past the event cut dropped), `piecesCut` (how many were dropped) and `occurrences` (`{occurrence ≥ 1, kind, label, element, from, to}`: tag/gap spans of every later split occurrence, cut like `segments`; occurrence 0 is `segments`); `matched` for a `match split` means an occurrence survives every later operation (a `replace` that rewrites one keeps it matched but drops its spans); the result adds `sunburst` `{replayed, recorded}` prefix trees over matched sequences (depth ≤ 12, `count`, `originalMsSum`, `replayedMsSum`, `reaches`; children with `count < max(1, ceil(root × 0.5/360))` pruned with their subtrees, matching the UI's `MIN_ARC_RAD`). **Page mode** (`paged: true`, then `cursor` = the previous `nextCursor`; `includeUnmatched`): one request scans pages after the cursor until one has a row (matched entity, or any with `includeUnmatched`, matched first), 10 pages or the end; `examples` = that page's rows, totals/model/`next`/`sunburst` over every entity from the start through the last scanned page (equal to count mode over them; per-page `SolScanPartial`s cached in `SequencePageCache` by `PartialKey(page, SHA-256 of query text + params sorted with value types + speed)` with each page's `PageLink`, same weight bound and invalidation as pages but no max age: dropped only after 10 min without access), adds `pagesScanned` and `nextCursor` (omitted after the last page; both absent in count mode); `maxSequences`/`exampleLimit` ignored. **`sample`** (int, both modes and `sol-groups`): scans the entities in the order of a hash of their id and this number, repeatable, instead of by `entity_id`; it is part of the page cache key and of the cursor's fingerprint. **`entityIds`** (≤ 20, else 400): only these entities, matched or not, in this order as `examples`, totals over them alone; the scan and page fields are ignored (the editor's pinned rows). Cursor `PreviewCursor` (`sp1|`, `CursorSignature`, last entity id + fingerprint of type, window, message types, not the program); a foreign or tampered one is `400 ERR_INVALID_CURSOR` |
| POST | `/cassettes/entities/{entity_type}/sol-groups` | The preview's scanned sequences grouped by a field. Body `{query, from, to, messageTypes, params, speed, maxSequences (default 500, rounded up to pages of 100, ≤ 5000), groupBy (field, `#matched`, absent/blank = first non-duration field the query sets that some unit has, else `#matched`, else the first such duration, else only `all`), measure, refresh (default false; true rescans pages scanned at least `joxette.sol.preview-cache-max-age` ago), sample (as `sol-examples`)}`, optional `requestId`; errors as `sol-examples` (`ERR_SOL_PARAM` with the declared `params`; the answer itself has none). Scans whole pages by `entity_id` through the same page and partial caches as `sol-examples` page mode (`SolMatchService.groups` → `SolGroups`; no example rows), so a new group or measure reads nothing again while the scans are cached. Returns `{unit (sequence \| piece), hasMatch, matchedFilterSkipped, restored (units the skipped filter would have removed), unitLimitReached (stopped before the page that would pass 200,000 units, or that has over 50,000 itself), scanned, entityTotal, empty, remaining (scanned entities with an event left after the whole query, every filter applied, the skipped one included), hasMore, fields [{name, kind}], groupBy, measure, all, groups (≤ 200), other, otherValues}`, rows `{value, units, matched, medianOriginalMs, medianReplayedMs, measureCount, sum, average}`; nulls are present. A `filter MATCHED` after a last plain `match` is not applied. A sequence emptied by a `replace` but not removed by a filter is a unit without times (null medians when no unit has one). In a `number` field NaN, infinities and integers beyond 2^53 − 1 are strings. See `docs/stream-timeline.md` "Table" |

### Cassette Lifecycle Management

| Method | Path | Description |
|---|---|---|
| GET | `/cassettes/topics/{topic}/stats` | Storage stats: file count, size, inlined vs flushed |
| GET | `/cassettes/entities/{entity_type}/storage` | Storage stats per entity type by bucket |
| POST | `/cassettes/topics/{topic}/compact` | Trigger general cassette compaction |
| POST | `/cassettes/entities/{entity_type}/compact` | Trigger entity cassette compaction (optional body: `{"buckets": [12,45], "before": "2025-01-01"}`) |
| POST | `/cassettes/topics/{topic}/truncate` | Delete data before timestamp |
| POST | `/cassettes/entities/{entity_type}/truncate` | Delete entity data before timestamp |
| DELETE | `/cassettes/entities/{entity_type}/{entity_id}` | Delete all data for specific entity (GDPR). Waits for its write-channel work at most `joxette.erasure.request-wait` (45 s) in all, counted from the request's start, and queues none once that is used up (the off-drain first step and the final `known_entities` delete run on the request thread and aren't bounded by it), then `503 reason maintenance-busy` (not started, nothing changed) or `503 erasure-running` (will complete; repeat to confirm); a held compaction lock (a merge, or a previous attempt still running) is `409 table-locked`; all three carry `Retry-After: 5`, and the UI repeats the request on them, and on a 502/503/504 without a problem body (a proxy's answer) or a network failure, starting no attempt after 3 min (`ui/src/api/eraseRetry.ts`). The delete itself is cheap on object storage (0.1–0.4 s for one entity of 1M rows at 0–80 ms latency: its deletions stay inlined); the cost comes with the next flush of those tables |
| GET | `/cassettes/snapshots` | List DuckLake snapshots |
| POST | `/cassettes/snapshots/{snapshot_id}/restore` | Restore a snapshot |

### Rebuild / re-route jobs

Rebuild a topic's entity rows, message types and metadata under today's rules (`com.joxette.reroute`; single process only, embedded catalog). Writes need `X-API-Key`.

| Method | Path | Description |
|---|---|---|
| POST | `/reroute-jobs` | Body `{topic, from, to \| wholeTopic, scope: [index, messageTypes], sourceTypes?, expected?, confirmPreLedgerErasures?}` → `202` + a `PENDING` job (rules are pinned when the runner claims it). `wholeTopic` means every scope the topic supports (`index` only when the topic has entity rules or indexed fields) and needs `confirmPreLedgerErasures: true` when the source's oldest row is older than the erasure ledger's `installed_at` (or the ledger has none), as does a window starting before it. `400` invalid window/scope/topic or missing confirmation (the pre-ledger one carries a `completeFrom` extension, the ledger's `installed_at`); `409` `reason` `multi-process-catalog`, `active-job`, `erasure-ledger-key-unset`, `erasure-ledger-key-missing`; `412` stale `expected` versions; `503` no compaction role |
| GET | `/reroute-jobs/estimate?topic=&from=&to=` or `&wholeTopic=true` (`&sourceTypes=a,b`) | `{messages, estimatedSeconds, messagesPerHour}`: the messages the job would read (same source relation as the planner; general table, or the routed + `sourceTypes` entity tables of an `entity_only` topic; a missing table counts 0), counted through a small own `StreamQueryExecutor` (per-query `duplicate()` of `rerouteDuckDbConnection`, `http_timeout` set, 2 slots, 10 s including the queue wait, `503` on timeout); `entity_only` counts distinct positions across the entity tables, a general/both topic a plain `count(*)` (at-least-once duplicates count); `estimatedSeconds = ceil(messages x 3600 / joxette.reroute.estimate-messages-per-hour)` (default 350000, measured). `400` as for a submit's window/topic. A read: no `X-API-Key` |
| GET | `/reroute-jobs?topic=&limit=` | Jobs newest first (default 20) |
| GET | `/reroute-jobs/{id}` | One job |
| DELETE | `/reroute-jobs/{id}` | Cancel: `PENDING`/`WAITING_CONFIG`/`INTERRUPTED` → `CANCELLED` at once, a running job → `CANCELLING` (+ `cancelRequested`; the runner ends it `CANCELLED` between chunks, `SUCCEEDED` if every chunk was already applied); terminal job `409` |
| POST | `/reroute-jobs/{id}/resume` | `INTERRUPTED` → `PENDING`; `409` if not interrupted or the pinned rules are no longer current (`superseded-rules`) |

Runner (`LocalRerouteRunner` → `RerouteJobRun` / `ChunkStep`): a `BackgroundTaskRegistry` VT per job, ≤ `max-concurrent`, each on its own `duplicate()` of `rerouteDuckDbConnection`. Claim `PENDING` → `WAITING_CONFIG` (conditional; a pending cancel wins), pin once the router routes the stored rules, `RulesGate`, then per segment plan + chunks (gap `pause-min-gap`, cancel, `SUPERSEDED` check, `WAITING_SINK`, D, locks/`WAITING_LOCK`, `ChunkApply` (`COMMIT` runs unwatched, after the task marks itself ending, so the watchdog never cancels it; a commit conflict or a delete file a concurrent flush removed, "Cannot open file …-delete.parquet", is a retried `Conflict`, its message logged at INFO), locks released once the outcome is known, `known_entities` deltas (set-based, batches of 500; then ids erased meanwhile lose their registry row again; a whole-topic job writes none for the types its final rebuild covers, so the registry lags until that rebuild), progress, and `JobFlush`: a table the job wrote `joxette.reroute.flush-rows` (20000) rows to since its last flush, and every written table at each segment's end, is flushed as a write-channel maintenance task under the job's locks, each table its own pause spaced by `pause-min-gap`. A flush pause is not bounded by `pause-max`: it typically grows with the table's total inlined rows (the recorder's included), and a flush of an entity table writes up to one Parquet file per `(bucket, month)` partition it touches (20000 rewritten rows can fan out to a few hundred small files), so raise `joxette.reroute.flush-rows` for high bucket counts or object storage, but keep it below `joxette.compaction.threshold.inlined-flush-rows` (above it the threshold monitor's flushes take the locks and lose to the recorder); its lock wait neither shows `WAITING_LOCK` nor reacts to cancel; a flush that can't take its locks, can't be queued or fails is skipped with a WARN and never fails the job) and a threshold compaction request (`<type>`, `general:<topic>`); whole-topic jobs end with the per-type `known_entities` rebuild (`REBUILDING_KNOWN_ENTITIES`; one that applied chunks and ends any other way than `SUCCEEDED` before it is persisted `knownEntitiesStale`, cleared by a successful rebuild on resume). Job `error.reason`: `FAILED` `config-not-applied`, `missing-table`, `chunk-too-slow`, `temp-too-small`; `SUPERSEDED` `superseded-rules`; `INTERRUPTED` `lock-wait`, `max-chunk-attempts`, `enqueue-failures`, `apply-unfinished` (also sets `knownEntitiesStale`: the apply may commit later without its deltas), `shutdown`, `error`, `runner-unavailable`. At startup `LocalRerouteRunner.recoverInterrupted` (`@PostConstruct`, before the application is ready) turns jobs left in `WAITING_CONFIG`/`RUNNING`/`WAITING_LOCK`/`WAITING_SINK`/`REBUILDING_KNOWN_ENTITIES` into `INTERRUPTED` and `CANCELLING` ones into `CANCELLED`, marking `knownEntitiesStale` any of them with applied chunks or that was rebuilding; at `ApplicationReadyEvent` `PENDING` jobs start, and an `INTERRUPTED` one waits for `POST /reroute-jobs/{id}/resume` (re-plans from its first unfinished chunk); `RerouteCleanup` (compaction role, `joxette.reroute.cleanup-schedule`, default 04:30) deletes terminal jobs older than `history-days`. Waiting knobs: `joxette.reroute.poll-interval` (200 ms), `conflict-backoff` (200 ms, doubling). Meters `joxette.reroute.rows{topic,outcome}`, `.chunk{topic}`, `.pause{topic,phase=apply|flush}` (timing phase `FLUSH`), `.conflicts{topic}`, gauge `.active`; span `joxette.reroute` (`joxette.maintenance=true`).

### SOL recipes

Reusable SOL snippet templates (`com.joxette.streams.recipes`), instance-wide; the stream editor's element menus offer them (`docs/stream-timeline.md` "Recipes"). Placeholders are `{{name:type}}` (double braces because SOL uses `{n,m}`), `type` with the sample validation substitutes: `tag` (`X`), `event` (`x`), `field` (`f`), `operator` (`=`), `value` (`'v'`), `duration` (`1s`), `number` (`1`), `string` (`'s'`). Built-ins (`builtin-keep-where`, `builtin-start-at`, `builtin-stop-after`, `builtin-duration`, `builtin-remove-repeats`) are code and read-only; user recipes live in the plain-DuckDB `sol_recipes` table (`id`, `name`, `template`, `applies_to VARCHAR[]` ⊆ `chip, tag, gap, prefix, suffix, row, run`, `created_at`, `updated_at`), restored with snapshots like `stream_definitions`. A template is validated by substituting the samples and parsing it with `SolParser.parseProgram` (`400 ERR_SOL_PARSE`, position relative to the substituted text; unknown placeholder type or `appliesTo` → `400 ERR_VALIDATION`). Writes need `X-API-Key` (the UI sends none).

| Method | Path | Description |
|---|---|---|
| GET | `/sol-recipes` | Built-ins first, then saved recipes by name; each carries parsed `placeholders` |
| GET | `/sol-recipes/{id}` | One recipe (`404`) |
| POST | `/sol-recipes` | Body `{id, name, template, appliesTo}` → `201`; `409` on an existing or `builtin-` id |
| PUT | `/sol-recipes/{id}` | Replace a saved recipe (`404`; `409` for a built-in) |
| DELETE | `/sol-recipes/{id}` | `204` (`404`; `409` for a built-in) |

### Compaction & Operations

| Method | Path | Description |
|---|---|---|
| GET | `/compaction/status` | Running/idle, last run, next scheduled, stats |
| POST | `/compaction/trigger` | Trigger compaction (optional body: `{"targets": ["order", "payment"]}` — bare entity type names, or the literal `"general"` to also compact general cassettes; omit/null targets to compact everything). **Not** `"entity:"`-prefixed — that's the internal compaction-lock naming convention only, and is rejected as an invalid entity type. 503 when no compaction node is available (see Compaction → Placement). |
| GET | `/compaction/history` | Past compaction runs with stats |
| GET | `/health` | Liveness, consumer lag, catalog size, inlined data size, effective `roles`, `compactionNodeAvailable` (informational, never unhealthy) |
| GET | `/metrics` | Prometheus-compatible metrics |

### Pagination

Cursor-based pagination. Cursor encodes last message's logical position, stable across physical storage changes.

```json
{
  "messages": [...],
  "cursor": "base64-encoded-position",
  "has_more": true
}
```

General cassette cursor: `(timestamp, partition, offset)`
Entity cassette cursor: `(timestamp, recorded_at, source_topic, source_partition, source_offset)`

### Replay Message Format

```json
{
  "topic": "orders.events",
  "headers": [
    {"key": "correlation-id", "value": "abc-123"},
    {"key": "event-type", "value": "OrderCreated"}
  ],
  "timestamp": "2025-01-15T10:30:00.123Z",
  "partition": 3,
  "offset": 4567,
  "key": "order-789",
  "value": {"order_id": "789", "status": "created", "amount": 99.50},
  "recorded_at": "2025-01-15T10:30:00.456Z"
}
```

Headers with binary values are base64-encoded in JSON responses.

---

## Error Handling

All REST endpoints return errors as **RFC 7807 `application/problem+json`**
bodies with a stable set of extension fields (`errorCode`, `timestamp`,
`path`, and optional `traceId`). Validation failures also carry a per-field
`errors` extension. Streaming responses (SSE, NDJSON) that fail mid-stream
emit a terminal error frame mirroring the same payload shape — an SSE
`event: error` or an NDJSON `{"_error":{…}}` line.

Domain code throws typed subclasses of
`com.joxette.api.error.JoxetteException` (e.g. `ResourceNotFoundException`,
`ConflictException`, `UpstreamUnavailableException`,
`InvalidCursorException`). `com.joxette.api.error.GlobalExceptionHandler`
renders them into ProblemDetail bodies, so controllers never catch and
translate.

For the full contract, the error code catalog, the streaming error format,
and instructions for adding a new typed exception, see
[`docs/error-handling.md`](docs/error-handling.md).

---

## Service Architecture

```
┌─────────────────────────────────────────────────┐
│                  Joxette Service                 │
│                                                  │
│  ┌──────────┐   ┌───────────┐   ┌────────────┐  │
│  │  Kafka    │──▶│  Router   │──▶│  DuckLake  │  │
│  │ Consumer  │   │  (entity  │   │  Writer    │  │
│  │ (per      │   │  extract  │   │  (inline   │  │
│  │  topic)   │   │  + route) │   │  + flush)  │  │
│  └──────────┘   └───────────┘   └─────┬──────┘  │
│                                       │         │
│  ┌──────────┐                   ┌─────▼──────┐  │
│  │  REST    │                   │  DuckDB +  │  │
│  │  API     │──────────────────▶│  DuckLake  │  │
│  │ (replay, │                   │  (catalog  │  │
│  │ manage,  │                   │   + inline │  │
│  │ compact) │                   │   storage) │  │
│  └──────────┘                   └─────┬──────┘  │
│                                       │         │
│  ┌──────────┐                         │         │
│  │  Cron    │─── compact trigger ─────┘         │
│  │ Scheduler│                                   │
│  └──────────┘                                   │
└─────────────────────────────────────────────────┘
          │                          │
          ▼                          ▼
   ┌────────────┐           ┌──────────────┐
   │  DuckDB    │           │   Object     │
   │  Catalog   │           │   Storage    │
   │  (.ducklake)│          │   (S3/GCS/   │
   │            │           │    Azure)    │
   └────────────┘           └──────────────┘
```

Single process. DuckDB embedded. Kafka consumer threads write through router into DuckLake. REST API shares same DuckDB instance. Cron triggers compaction on same instance.

### DuckDB Connection Model

One JDBC connection shared across the application. All JDBC operations (reads and writes) must be serialized via `synchronized(duckDB)` — the driver wraps a single native `duckdb_connection` handle that is not thread-safe for concurrent Statement execution. Spring manages connection lifecycle.

---

## Bootstrap Configuration

```yaml
joxette:
  catalog:
    path: "./data/joxette.ducklake"
    object-storage-path: "s3://my-bucket/joxette/data"
    inlining-row-limit: 2000   # DuckLake data_inlining_row_limit
  
  compaction:
    schedule: "0 3 * * *"
    entity:
      min-files-per-bucket: 10
      target-file-size-mb: 256
      lookback-days: 1
    general:
      enabled: false
  
  kafka:
    bootstrap-servers: "localhost:9092"
  
  recording:
    batch-size: 10000
    batch-timeout-ms: 1000

  bootstrap:
    topics:
      - topic: "orders.events"
        mode: "both"
      - topic: "audit.log"
        mode: "general"
    
    entities:
      - type: "order"
        buckets: 256
        sources:
          - topic: "orders.events"
            entity-id:
              source: value
              expression: "$.order_id"
          - topic: "payments.events"
            entity-id:
              source: value
              expression: "$.payment.order_id"
```

After first start, the REST API is the source of truth for configuration. Bootstrap config is only loaded if the config tables are empty.

---

## Project Structure

```
joxette/
├── pom.xml
├── CLAUDE.md
├── src/
│   ├── main/
│   │   ├── java/
│   │   │   └── com/joxette/
│   │   │       ├── JoxetteApplication.java
│   │   │       ├── config/
│   │   │       │   ├── JoxetteProperties.java
│   │   │       │   ├── DuckDBConfig.java
│   │   │       │   ├── KafkaConfig.java
│   │   │       │   └── SchedulingConfig.java
│   │   │       ├── catalog/
│   │   │       │   ├── CatalogManager.java
│   │   │       │   ├── ConfigRepository.java
│   │   │       │   ├── TopicConfig.java
│   │   │       │   ├── EntityTypeConfig.java
│   │   │       │   ├── EntitySourceMapping.java
│   │   │       │   └── KnownEntitiesRepository.java
│   │   │       ├── recording/
│   │   │       │   ├── RecordingCoordinator.java
│   │   │       │   ├── TopicRecorder.java
│   │   │       │   ├── MessageRouter.java
│   │   │       │   ├── EntityIdExtractor.java
│   │   │       │   ├── CassetteBatchWriter.java
│   │   │       │   └── DeduplicationStrategy.java
│   │   │       ├── replay/
│   │   │       │   ├── TopicReplayService.java
│   │   │       │   ├── EntityReplayService.java
│   │   │       │   ├── ReplayCursor.java
│   │   │       │   └── HeadersHelper.java
│   │   │       ├── compaction/
│   │   │       │   ├── CompactionService.java
│   │   │       │   ├── CompactionSingletonActor.java
│   │   │       │   ├── CompactionStrategy.java
│   │   │       │   └── CompactionHistory.java
│   │   │       ├── api/
│   │   │       │   ├── TopicController.java
│   │   │       │   ├── EntityController.java
│   │   │       │   ├── CassetteController.java
│   │   │       │   ├── CompactionController.java
│   │   │       │   ├── HealthController.java
│   │   │       │   ├── dto/
│   │   │       │   │   ├── MessageResponse.java
│   │   │       │   │   ├── PagedResponse.java
│   │   │       │   │   ├── TopicConfigRequest.java
│   │   │       │   │   ├── EntityTypeRequest.java
│   │   │       │   │   ├── CompactionStatusResponse.java
│   │   │       │   │   └── ...
│   │   │       │   └── sse/
│   │   │       │       └── SseReplayHandler.java
│   │   │       └── storage/
│   │   │           ├── DuckLakeManager.java
│   │   │           └── SchemaManager.java
│   │   └── resources/
│   │       ├── application.yml
│   │       └── db/
│   │           └── init.sql
│   └── test/
│       └── java/
│           └── com/joxette/
│               ├── JoxetteApplicationTests.java
│               ├── recording/
│               │   ├── TopicRecorderTest.java
│               │   ├── MessageRouterTest.java
│               │   └── EntityIdExtractorTest.java
│               ├── replay/
│               │   ├── TopicReplayServiceTest.java
│               │   └── EntityReplayServiceTest.java
│               ├── compaction/
│               │   └── CompactionServiceTest.java
│               ├── api/
│               │   └── ...integration tests...
│               └── testutil/
│                   ├── KafkaTestSupport.java
│                   └── DuckDBTestSupport.java
```

---

## Implementation Order

1. **Project skeleton** — pom.xml, JoxetteApplication.java, config binding
2. **DuckDB + DuckLake setup** — connection management, schema creation, VARIANT confirmed through DuckLake (see `SchemaManager.probeVariant()`)
3. **Config repository** — CRUD for topic/entity configs in plain DuckDB tables
4. **Headers helper** — multimap utility functions registered as DuckDB macros
5. **Recording pipeline** — Jox Kafka source → batching → DuckLake writer, single topic, general cassette only
6. **Entity routing** — expression evaluation, entity cassette writes, known entities registry
7. **Replay API** — paginated + SSE/NDJSON for both general and entity cassettes
8. **Management API** — topic/entity CRUD endpoints, dynamic start/stop of recorders
9. **Compaction** — background job, cron scheduling, REST trigger
10. **Tests** — testcontainers for Kafka + DuckDB integration tests throughout

---

## Important Design Notes

### Unified Read Path
DuckLake transparently reads from both inlined data (in catalog DB) and Parquet files (on object storage) in a single query. No application-level UNION needed. Replay queries "just work" across all storage tiers.

### Metadata Index
`metadata VARIANT` holds `{entities, matched, fields, stamp, skipped}` built at ingest (`com.joxette.index`): the router takes one snapshot per batch, parses each value once, runs entity matchers in `ordinal` order (first id wins, its matcher's stable id goes to `matched`), extracts typed indexed fields per topic (`/v1/topics/{topic}/index`), and writers bind `from_json(?, '<schema>')::VARIANT` (never `'{…}'::VARIANT`). Stamps are content hashes of a topic's index config, registered in `metadata_index_stamps` before any row carries them. Timeline reads split each source into arm I (stamp compatible, nothing skipped: read the members) and arm F (everything else, decoded as before), so results never depend on the index (`MetadataIndexReadExactnessTest`). On general tables the arms split on the flat `ix_stamp VARCHAR` column (after `metadata`; none on entity tables, which split on `metadata`): the writer sets it when metadata is non-NULL with nothing skipped, adds it to a table that lacks it (or writes without it → arm F), every scrub clears it with `metadata`, and older rows aren't backfilled (NULL → arm F). `IndexReadResolver` routes per query: only density and values arm; entity filters stay entity-table probes; events never arm and take attribution columns except under an `only` filter (reads-off statement). Routing check (`docs/benchmarks/2026-12-11-index-read-cost.md`, P0/H6, D7 and P1/P2 not measured): filtered density/values ×0.2 warm at ~1 % of the bytes, nothing measured > ×1.10 slower after the `only` fix (only-filtered events run the reads-off statement), so reads default on. Entity lanes/`unattributed` still read entity tables (lanes-from-general deferred). Attribution trusts a row's `metadata.entities` only when its stamp's entity types equal `MessageRouter.routedEntityTypes(topic)` (history and follow). GDPR delete, entity retention, entity truncate and entity-type delete NULL the general rows' metadata, only for topics with a written stamp (`metadata_index_stamps.written_from`, set by reloads while `joxette.index.enabled`; `IndexedTopics`): other topics are neither locked nor scanned. At startup `IxStampRepair` (background, own `duplicate()`) clears `ix_stamp` on general rows whose metadata is NULL (left by an older node's scrub during a rolling upgrade). Accepted divergences: per-copy answers for duplicates routed to different ids; partial writes (entity row quarantined). Switches: `joxette.index.enabled` (write; reads need it too), `joxette.index.read-enabled` (read, default true; inert while writes are off). Docs: `docs/metadata-index.md`. The rule editors (`/topics/{topic}/matchers/{type}`, `/topics/{topic}/tagging`, `/topics/{topic}/index-fields`) preview a draft on POST …/index/preview (sampleId, compare, suggestions, messageTypes) and save with If-Match; docs/metadata-index.md "Matcher editor".

### Deletion ledger
GDPR deletes write `entity_erasures` (keyed HMAC digest, never the id; `joxette.security.erasure-ledger-key`, unset → guessable `derived` key with a startup WARN) on the shared connection before taking locks (`503 reason erasure-not-recorded`, nothing deleted, on failure); entity truncates write `entity_truncations` after the delete, still holding the truncate's locks (`503 reason truncation-not-recorded` on failure); entity-type delete writes no watermark; rebuilds mark `known_entities_rebuilds`; each heartbeat writes `node_capabilities`; `/health.erasureLedger` lists key ids only. Plain tables of the process's config database: single-process guarantee, best-effort per node in clusters. Docs: `docs/metadata-index.md` "Deletion ledger", `docs/security.md`.

### Rebuild (re-route jobs)
`POST /v1/reroute-jobs` (and `GET`, `GET /{id}`, `DELETE /{id}` = cancel, `POST /{id}/resume`; table under REST API → "Rebuild / re-route jobs") re-routes a topic's recorded rows under the rules saved now: entity rows' ids, buckets and `message_type`, the general rows' `metadata`/`ix_stamp`/`message_type`, and `known_entities`. Single process only: the embedded DuckDB catalog (`CatalogBackend.detect`) guarantees it; any other backend is `409 multi-process-catalog`, and the cluster version stays blocked on the shared coordination state (matcher-editor spec §19). `/config/runtime` reports `deployment.catalogBackend` (`embedded` | `quack` | `postgresql`), which the UI uses to disable Start. Each chunk's apply runs as a maintenance task on the write channel's drain VT, so it **pauses recording of every topic**: up to `pause-max` (2 s) at a time, at most every `pause-min-gap` (default 5 × `pause-max` = 10 s); `ChunkSizer` starts at 2000 messages and aims at half the budget left after the fixed per-apply cost, the fastest writing apply so far, and never grows past the proportional fit to that time (`chunk-messages`, 50000, is only the upper bound), halving a chunk that overruns the budget (`chunk-too-slow` fails the job when it can't shrink further). Scope: a window (`from`/`to`, ≤ `max-window` 31 d, explicit `scope` of `index`/`messageTypes`) or `wholeTopic` (no window, no `scope`; every scope the topic supports; planned in segments of ≤ `max-window-messages` 10 M positions, temp tables capped by `temp-max` 4 GB); the source is the general table for `general`/`both` topics, the routed entity tables for `entity_only`. Erasures, truncations and retention are never undone (deletion ledger, key required). A snapshot restore leaves `reroute_jobs` alone, like the ledger tables (`SchemaManager.RESTORE_PRESERVED_TABLES`). A job is `INTERRUPTED` by a restart, lock or enqueue trouble and resumes from its first unfinished chunk; cancel takes effect between chunks. A whole-topic job ends with the `known_entities` rebuild (`REBUILDING_KNOWN_ENTITIES`); deltas and rebuild are approximate (`knownEntitiesApproximate`, `knownEntitiesStale` when it failed or a chunk apply outlived its watchdog), and `last_message_type` ties break on `recorded_at, topic, partition, offset` (best-effort across partitions). `POST /cassettes/entities/rebuild-known-entities` now also sets `message_count`, `source_topics` and `last_message_type` (always approximate). Other knobs under `joxette.reroute.*`: `estimate-messages-per-hour` (350000, the dialog's duration estimate), `lock-wait` (10 min), `apply-end-wait` (10 min), `config-sync-timeout` (2 min), `max-chunk-attempts` (20), `max-enqueue-failures` (10), `max-concurrent` (1), `history-days` (90), `conflict-backoff`, `poll-interval`. Measured (local disk, 2026-12-12, no recorder, 400k-message slice): about 350k messages/h, bounded by `pause-min-gap` x a chunk size near 2000; after the follow-ups (2026-12-13, local disk, live recorder, 150k messages, completed): 381k messages/h, the rate saw-toothed (9.5k → 5.8k msgs/min) instead of falling to about 2k, inlined rows peaked near 25k, 16 job flushes took 11.8 s of 1422 s, `known_entities` deltas 0.01 s, the gap wait 89 %, longest recording stall 2.0 s; reading + rule evaluation was about 2 % of job time in the 20k-message runs, so generated-SQL rule evaluation (phase 2) is unlikely to pay. On rustfs (no added latency) the same run did 350k messages/h, job flushes ~1.3 s each, longest stall 2.4 s; with 20 ms storage latency (rustfs P1, 2026-12-13, 150k messages) the job did 291k messages/h with the latency-aware chunk sizer, entity job flushes took 7–24 s each and paused recording that long, and threshold flushes never win against a live recorder there; local with the new sizer: 401k messages/h, longest stall 1.36 s; P2 and real S3 were not measured: `docs/benchmarks/2026-12-12-rebuild.md`. Design: `docs/superpowers/specs/2026-12-12-rebuild-single-process-design.md`, `docs/metadata-index.md` "Rebuild (re-route jobs)".

### Deduplication
At-least-once from Kafka means possible duplicates. Deduplicate on read, not write. `(topic, partition, offset)` is the unique key. Use `QUALIFY` or `DISTINCT ON` in replay queries. Dedup over the key columns only and read the bodies late, for the page's rows (`TopicReplayService.pageSelect`, `StreamSql.events`): a window that carries `kafka_value` holds every body after the cursor in memory, per page.

### Entity Ordering Across Topics
Order by `timestamp` (Kafka producer timestamp) primary, `recorded_at` (service ingestion time) tiebreaker. Cross-topic ordering is best-effort due to possible clock skew. See [`docs/entity-ordering.md`](docs/entity-ordering.md) for the full caveat, tradeoff table, and workarounds.

### Config Lifecycle
YAML bootstrap config is loaded only on first start (when config tables are empty). After that, the REST API is the source of truth. Config lives in plain DuckDB tables, not DuckLake.

### Telemetry (OpenTelemetry)
Traces and OTLP metrics come from the Micrometer Observation API (`spring-boot-starter-opentelemetry`), exported only when `joxette.telemetry.otlp.enabled=true` (endpoint `joxette.telemetry.otlp.endpoint`, default `http://localhost:4318`). On `/actuator/prometheus` the existing meters are unchanged; the observation timers `joxette_batch_seconds`, `joxette_route_seconds`, `joxette_write_seconds` and `joxette_compaction|retention|reconciliation_seconds` (plus their `*_active_seconds`) are added, and the cardinality guard below applies to all meters.

- **Pipeline:** one trace per coalesced batch — `joxette.batch` (links to producer `traceparent`, max 32) → `joxette.route` → `joxette.write` on the drain VT, parented via `WriteBatch.parent()`. Polls and offset commits are metrics only.
- **Maintenance:** `joxette.compaction` / `joxette.retention` / `joxette.reconciliation`, one root span per run, `joxette.maintenance=true`, attributes mirror the history-table columns.
- **Cardinality:** never use `entity_id`, offsets or keys as meter tags; `CardinalityGuardMeterFilter` strips them and caps each meter at 1000 tag sets, logging one WARN per meter name when it starts dropping. The alert meters `joxette.consumer.lag`, `joxette.write.channel.depth` and `joxette.sink.state` are exempt from the cap (tags are still stripped). Seen tag sets are never pruned, so topic churn counts toward the cap.
- **Shutdown:** `PekkoConfig.shutdown()` flushes spans (`TelemetryShutdownFlush.flush()`, 5 s bound) as its last step, after recorders, the write channel and Pekko stop; Spring keeps the `SdkTracerProvider` open until then via bean dependencies. Quarantined writes carry `quarantined=true` on `joxette.write`.
- New cross-thread work must carry its parent explicitly: in-process queues carry the `Observation` (see `WriteBatch.parent`); Pekko messages carry a W3C `traceparent` string, because they may cross nodes (see `TraceParent`, `CompactionSingletonActor.TriggerCompaction.traceparent`). Lifecycle commands for long-lived recorders don't carry one.
- Design: `docs/superpowers/specs/2026-12-03-otel-telemetry-design.md`.
- **Pipeline (sub-project 2):** `joxette-telemetry` (plain-Java module: `otlp_serve` + `quack_serve` over its own DuckLake `tlake`, hourly retention 30d spans / 90d metrics / 365d maintenance spans / 14d logs) behind the OTel Collector (`deploy/otel-collector/collector.yaml`: tail sampling, WARN-or-traced log filter, file-backed queue). Local: `docker compose --profile telemetry up`; runbook `docs/telemetry.md`. Optional logs export: `joxette.telemetry.otlp.logs.enabled`.
- **Read side (sub-project 3a):** `com.joxette.telemetry.read` — `TelemetryQueryClient` (own in-memory DuckDB, `ATTACH 'quack:…' AS tel`, one query at a time per attachment, params via `SET VARIABLE`/`getvariable()` because Quack rejects JDBC `?`, 5 s timeout, any failure → `UpstreamUnavailableException`; a running timeout or SQL error drops the attachment), `/v1/telemetry/{metrics/series,traces,traces/{id},flow}` and SSE `/metrics/stream` (multiplexed: repeated `series=<name>|<tags>|<step>[|<agg>]`, ≤32; `agg` = sum|avg(default)|max combines matching gauge series, ignored for counters/histograms and also a `agg` query param on `/metrics/series`, buckets tagged with `series`), `/flow/stream`, each connection through a non-blocking per-connection SSE writer (256-event queue, slow client closed), fed by `TelemetryLiveHub` (one poller per key, 5 s tick, snapshot-id change detection, 30 s idle stop). Reads are disabled unless `joxette.telemetry.query.enabled=true` (GETs 503, streams send `unavailable`). `joxette.write` spans carry a span-only `tables` attribute for the flow map. History endpoints still read the history tables until sub-project 5.

### Catalog Migration Path
Three-stage scaling path — see [`docs/catalog-scaling.md`](docs/catalog-scaling.md) for the full runbook.

| Stage | Catalog backend | When to use |
|---|---|---|
| 1 (current) | Embedded DuckDB | Single Joxette process; zero ops overhead |
| 2 | Quack server (DuckDB 1.5.3+, **beta**) | Multi-process needed; want DuckDB semantics without PostgreSQL; evaluate at DuckDB 2.0 GA |
| 3 | PostgreSQL | Quack throughput or HA not sufficient |

DuckLake catalog schema is **identical across all three backends** — only the JDBC connection string and DuckLake `catalog_connection` property change. No data migration, no schema rewrite.

### Storage Delegation
All object storage interaction (S3, GCS, Azure) is delegated to DuckDB/DuckLake via the httpfs extension and DuckLake's built-in storage management. No direct S3 SDK usage from Java.
