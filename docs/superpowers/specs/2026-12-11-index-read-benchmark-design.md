# Index read-cost benchmark — design

Status: draft for review (2026-12-11). Supersedes the measurement half of plan task C10
(`docs/superpowers/plans/2026-12-08-metadata-index.md`); C10's build half (flat `ix_stamp` column, connection settings)
is decided by this benchmark's results.

## 1. Why

Index reads (`joxette.index.read-enabled`) are off because the only measurements we have are bytes read on a
20-row-group synthetic table: the VARIANT `metadata` index read 107–287 % of the plain decode (`docs/metadata-index.md`,
"Why reads are off by default"). We don't know:

- **wall time**, cold or warm, for density, values and events;
- **files opened and object-store requests**, which dominate once storage is remote;
- how any of this behaves on **real data** at a **realistic size**, on **fresh vs compacted** files;
- whether a different layout (flat stamp column, lookup table, bloom filters) would pay where the VARIANT index doesn't.

We also don't know which object store or region deployments will use. The local setup (rustfs on `localhost:9000`)
makes every request nearly free, and recent rows are inlined in the catalog file, so local timings hide most of the
cost a remote store adds. The benchmark therefore runs every layout under **emulated latency profiles** instead of one
guessed environment.

A second question rides along: is the timeline's HTTP transport a meaningful part of the cost (the WebSocket idea), or
is it the query, decode and JSON work?

## 2. Goals

1. Decide, with numbers, whether to turn index reads on by default, and if so with which layout.
2. Show where each layout starts paying: by query, filter, window length, storage state and latency profile.
3. Split an HTTP timeline request into query, decode and JSON time, to settle the transport question.
4. Be re-runnable: the same command reproduces the tables after a DuckDB/DuckLake upgrade.

## 3. Non-goals

- No product behaviour changes. The prototype layouts (flat column, lookup table) are written by benchmark code only;
  building one into the product is a follow-up decided by the results.
- No CI gate. The full run is long and manual; a smoke mode keeps the code compiling and working in the normal build.
- No WebSocket prototype, no query cancellation fix (tracked separately: timeline queries keep running after the client
  disconnects).
- No real cloud bucket in this round (an optional calibration run is described in §10).

## 4. Anti-goals (a run that "works" but fails us)

- **Measuring a cache instead of storage.** A "cold" number that hits DuckDB's object cache, the external file cache or
  the OS page cache for rustfs's disk is wrong. Cold must mean a new DuckDB instance with caches empty (§7.4).
- **Comparing layouts on different data.** Every layout is built from the same source rows, in the same order, with the
  same file boundaries where the layout allows it.
- **Inlined rows hiding storage.** Unless a case is explicitly about inlined data, all rows are flushed to Parquet before
  measuring, otherwise the remote profiles measure the catalog file.
- **Answers that differ.** A layout that returns different results is a bug, not a speedup. Every measured query's
  result is checked against the baseline's (row count plus an order-independent hash).

## 5. Approaches considered

| | Approach | Trade-off |
|---|---|---|
| A | SQL-level harness: build each layout with the real writer, run the timeline's generated SQL on DuckDB directly | Precise, repeatable, fair across layouts; no HTTP/JSON time |
| B | End-to-end HTTP benchmark against the running service per layout | What users feel; noisy, slow, and unbuilt layouts would need full product code |
| C | A as the main tool plus a small HTTP pass with a per-phase breakdown | Both answers; the HTTP pass stays small |

**Picked: C** (the user's choice). Toxiproxy emulates average latencies (the user's choice).

## 6. What is measured

### 6.1 Layouts

| Id | Layout | How it's built |
|---|---|---|
| L0 | Baseline: `metadata` NULL, every read decodes | writer with `joxette.index.enabled=false` |
| L1 | VARIANT `metadata`, reads on (today's arms I/F) | writer with index enabled; `StreamSql` with the index read |
| L2 | L1 + flat `ix_stamp VARCHAR` column; arms use `ix_stamp IN (S)` / `ix_stamp NOT IN (S) OR ix_stamp IS NULL` | the table is created with the extra column; a benchmark write path fills it in the same INSERT as the row (stamp when metadata non-NULL and nothing skipped, else NULL), so batches and file boundaries match L1; arm SQL via the `StreamSql` arm hook (below) |
| L2p | L2 with `disable_parquet_prefetching=true` (local) / `external_file_cache_remote_max_block_size=262144` (remote profiles) on the read connection | connection settings only |
| L3 | L0 + lookup table `lake.main.ix_lookup(topic, member, value, epoch_day, kafka_partition, min_offset, max_offset, row_count)`, one row per distinct (member, value) per partition per day; filtered queries first read the lookup, then restrict the main scan to the matching days (and, when cheap, `(partition, offset)` ranges) | benchmark writer computes it from the same index plan; a benchmark query rewriter adds the restriction |
| L4 | L1 + Parquet bloom filters on the indexed members | only if DuckDB/DuckLake write them for VARIANT sub-columns and use them to skip row groups; the first harness step probes both and records "not supported" (with the evidence) instead of a number otherwise. A shadow-column workaround is out of scope (my call) |

**Write path for L2/L3 (my call):** no post-load `UPDATE` (it would add delete files and change file layout). The
benchmark writer is a test-only subclass of, or wrapper around, `CassetteBatchWriter` that receives the same batches in
the same order and adds `ix_stamp` to the same INSERT (L2), or inserts the batch's `ix_lookup` rows right after the main
INSERT in the same transaction (L3). Batch size, inlining limit and flush points are identical across layouts.

**Query construction (my call):** all SQL comes from production `StreamSql`. For L2 it gains a small, package-private arm
hook (an `IndexArmPredicates` strategy whose default produces today's `metadata.stamp` predicates; the benchmark passes
the `ix_stamp` one). Default output is byte-for-byte unchanged, asserted by the existing golden-SQL tests. For L3 the
benchmark wraps the production statement: it first reads `ix_lookup` for the filter's (member, value) in the window, then
adds `epoch_day(recorded_at) IN (…)` and, when the lookup gives at most 64 ranges, `(kafka_partition, kafka_offset)`
range predicates to the base scan through the same hook. Events cursor paging is unchanged (the restriction only removes
rows that can't match). These hooks, with the `Server-Timing` flag, are the only product code changes; neither changes
behaviour.

L2/L2p/L3 are prototypes: correct for the benchmark's data and queries, not for every product path (scrubs, retention,
compaction rewrites). Their answers are still checked against L0 (§4).

### 6.2 Queries

Built by `StreamSql` exactly as the timeline issues them (same parameters, same aligned windows):

- `density` (step chosen as the UI would for the window), `values` (top 50 of one dimension), `events` (first page of
  2000, and the page after it via the cursor).
- Filters: none; `only` an entity id (`entity:fixture`); `only` an indexed string field; `only` an indexed long field;
  `hide` the same string value (the control). Values are picked from the data at three frequencies: rare (one entity's
  messages, ~0.01 %), medium (~1 %), common (~20 %).
- Windows: 15 min, 6 h, 7 days, each ending at the dataset's newest timestamp.

### 6.3 Datasets

- **Index plan (all datasets):** the 7 `fixture` matchers (topic `feed.betgenius.fixture.v1`), copied from the
  gitignored local profile into the committed `joxette-service/src/test/resources/bench/fixture-index.yml`, plus two indexed
  fields, picked by the builder from the topic's paths with these criteria (my call): one `string` field with 10–1000
  distinct values a day (a status-like field), one `long` field with high cardinality (an id-like field other than the
  fixture id). The manifest records the paths and their measured cardinalities.
- **R (real, optional):** `feed.betgenius.fixture.v1` rows exported from a local catalog (value, key, headers,
  timestamps, partitions, offsets) to a Parquet seed under `target/bench-data/` (gitignored, never committed, never
  uploaded), via `-Dbench.seed=<path to an exported Parquet file>`. When no seed is given, R is skipped and the
  synthetic tiers use the committed shape profile below.
- **Shape profile (committed):** `joxette-service/src/test/resources/bench/fixture-shape.json`, derived once from R by a
  harness command: per message type its share, its JSON skeleton (paths and value types, no values), value-size
  distribution and per-entity burst statistics. It contains no message values or ids. The synthetic generator needs only
  this file, so anyone can run S1–S3. (My call.)
- **Value frequencies:** rare / medium / common filter values are chosen after generation by measured frequency (closest
  to 0.01 %, 1 %, 20 % of the window's rows), not assumed; the report prints the actual shares.
- **S (synthetic, scaled):** generated from R's message shapes: ids, timestamps and offsets remapped to reach the
  target volume while keeping R's per-message-type mix and per-entity burstiness. Tiers:
  - **S1** 1 M messages over 1 day (default run)
  - **S2** 10 M over 7 days (full run)
  - **S3** 50 M over 30 days (optional, `-Dbench.tier=S3`)
- Every dataset is written through `CassetteBatchWriter` with the production batch size and inlining limit, then
  flushed to Parquet: this is **fresh**. **Compacted** is the same lake after `ducklake_merge_adjacent_files` with the
  default target file size. Both states are measured.

### 6.4 Latency profiles (Toxiproxy)

DuckDB's S3 endpoint points at a Toxiproxy listener in front of rustfs (Testcontainers `toxiproxy` module; rustfs in a
container too, so the harness doesn't depend on `docker compose`). Toxics on the downstream (response) direction:

| Profile | `latency` toxic | `jitter` | `bandwidth` toxic | Stands in for |
|---|---|---|---|---|
| P0 local | none | — | none | same-host MinIO / disk |
| P1 same-region | 20 ms | 5 ms | 100 MB/s (102400 KB/s) | S3/GCS in the region |
| P2 cross-region | 80 ms | 20 ms | 25 MB/s (25600 KB/s) | a distant bucket |

The latency is per request on new data, so it models an average first-byte time, not S3 throttling or tail latency
(stated in the report). Bandwidth caps apply per proxied connection.

### 6.5 Metrics per (layout, dataset, state, profile, query, filter, frequency, window)

- **Wall time:** cold (one run on a fresh DuckDB instance, §7.4) and warm (median and p90 per the noise rule below, after 1 warm-up, same
  instance).
- **Bytes read** and **read requests** from DuckDB's `FileSystem` log (`CALL enable_logging('FileSystem', storage =
  'memory')`), split into Parquet data, Parquet footers/metadata and catalog-file reads.
- **Files opened** (distinct paths in the log) and **row groups touched** (reads mapped to column chunks, as
  `MetadataIndexReadExactnessTest` does).
- **HTTP requests to the store** (GET/HEAD), from the FileSystem log's httpfs entries; cross-checked once against rustfs's
  access count for one query.
- **Result check:** row count and hash equal to L0's.
- **Noise rule (my call):** warm runs repeat until the median's 95 % bootstrap interval is within ±5 % of it (at least
  5, at most 25 runs). A difference counts only if the two layouts' intervals don't overlap; the report marks the rest
  "no clear difference".

## 7. How it runs

### 7.1 Where the code lives

`joxette-service/src/test/java/com/joxette/bench/`, tagged `@Tag("benchmark")`, excluded from the default Surefire run
and run with `mvn -pl joxette-service -Pbench verify` (my call: it needs the writer, `StreamSql` and the index plan,
which live in this module, and a separate module would need the service's internals exported). A `smoke` mode
(`-Dbench.mode=smoke`: R only, P0 only, one query per kind) runs in the normal test build so the harness can't rot.

### 7.2 Steps

1. Start rustfs and Toxiproxy (Testcontainers); create one bucket per (dataset, layout, state).
2. Build each layout from the dataset (§6.1, §6.3), flush, then copy to a compacted twin.
3. Probe bloom-filter support (L4) once; record the outcome.
4. For each profile: set the toxics, then for each case run cold, then warm, collecting §6.5.
5. HTTP pass (§7.5).
6. Write results (§8).

### 7.3 Lake configuration

Production defaults (my call): tables created by `SchemaManager`'s DDL (partitioning, sort order, stats exclusions),
`data_inlining_row_limit` 2000, batch size 10000, DuckLake's default row-group size and target file size, compaction
with the production `ducklake_merge_adjacent_files` call. The manifest records every setting. Storage budget: S1 and S2
across all layouts and states must fit in about 50 GB; the harness prints the bucket sizes and skips S3 by default.

### 7.4 Cold means cold

A cold run opens a new in-process DuckDB instance attached to a copy of the catalog file (a plain file copy, made once
per layout and state and reused read-only), with
`enable_external_file_cache=false` for that instance, and sets a fresh `s3` secret. rustfs serves from its container's
disk, so its page cache can be warm: the remote profiles' latency toxic dominates that difference, and the P0 numbers
are labelled "store page cache not controlled".

### 7.5 HTTP pass

On dataset S1, fresh and compacted, profiles P0 and P1, layouts L0 and L1:

- start the full service (Spring Boot test, random port, `server.http2.enabled=true` for h2c) against the bench catalog
  and the proxied store, with recording, compaction, retention and reconciliation schedules switched off by
  properties (my call: the timeline path is then the one production runs, and nothing else competes for the store);
- request `/v1/timeline/density`, `/values` and `/events` (15 min and 6 h, no filter and an entity filter), cold and
  warm as in §6.5, over HTTP/1.1 keep-alive and HTTP/2 (h2c);
- read a per-phase breakdown from a `Server-Timing` response header (`query`, `decode`, `serialize`), added behind
  `joxette.timeline.server-timing` (default false). With the `StreamSql` arm hook (§6.1), the only product change: a few timers in the timeline
  service, no behaviour change.

The report states transport overhead = client-observed time minus the sum of the server phases.

## 8. Output

- Raw rows: `target/bench-results/<run-id>/results.csv` (one row per case and metric) plus `environment.json` (DuckDB
  and DuckLake versions, JVM, OS, CPU, toxic settings, dataset manifest, git commit).
- Report: `docs/benchmarks/<date>-index-read-cost.md`, generated from the CSV by the harness and then annotated by hand:
  one table per query kind, rows = filter × frequency × window, columns = layouts, cells = warm median (cold, bytes %,
  files), a section per profile, and a short findings section.
- Charts are optional (the CSV is the source of truth).

## 9. Decision rules (proposed, my call: confirm or change)

After the full run (S2, all profiles):

- **Turn reads on by default** with a layout if, at P1, filtered density/values/events are at least 30 % faster (warm
  median) than L0 for rare and medium values, and no unfiltered query is more than 10 % slower.
- **Build the flat column (L2) into the product** if L2 meets that and L1 doesn't.
- **Pursue the lookup table (L3)** if it beats L2 by at least 30 % on rare values at P1/P2 for the 7-day window.
- Otherwise reads stay off, and the report says which layout came closest and why.
- **Transport:** if transport overhead is under 10 % of client time for events at P1, the WebSocket idea is shelved.

## 10. Optional calibration

One run of the L0/L1 S1 subset against a real S3 bucket (configured by the person running it, credentials from their
environment, never committed) to compare with P1. Not part of this round's deliverables.

## 11. Left to the builder

- Toxiproxy and rustfs image versions; how the harness copies a lake for the compacted twin.
- The exact synthetic remapping, as long as §6.3's properties hold and the generator is seeded.
- Report formatting details.
- Run time budget: the full run may take hours; the builder should report the measured duration and propose cuts if it
  exceeds about 4 hours on a laptop.
