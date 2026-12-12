# Index Read-Cost Benchmark Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A re-runnable benchmark that measures the timeline's read cost (wall time, bytes, files, store requests) for six
index layouts under emulated object-store latency, plus a small HTTP pass with a per-phase breakdown, and a docker-compose
Toxiproxy so a local Joxette can run against emulated remote storage.

**Architecture:** A test-scope harness in `joxette-service` (`com.joxette.bench`, JUnit `@Tag("benchmark")`, run with
`-Pbench`) builds each layout from the same record stream through the production writers into rustfs behind Toxiproxy
(Testcontainers), then runs the timeline's production SQL (`StreamSql`) cold and warm while DuckDB's FileSystem log
records I/O. Two small product hooks (an arm-predicate strategy on `StreamSql`, an off-by-default `Server-Timing` header)
are the only product changes.

**Tech Stack:** Java 25, Spring Boot 4, DuckDB JDBC + DuckLake, JUnit 5, Testcontainers (rustfs, `testcontainers-toxiproxy`),
Toxiproxy, Jackson 3 (`tools.jackson`), Maven.

**Spec:** `docs/superpowers/specs/2026-12-11-index-read-benchmark-design.md`

## Global Constraints

- Layouts: L0 baseline (metadata NULL), L1 VARIANT metadata + reads, L2 flat `ix_stamp VARCHAR`, L2p L2 with
  `disable_parquet_prefetching=true` (P0) / `external_file_cache_remote_max_block_size=262144` (P1, P2), L3 lookup table
  `lake.main.ix_lookup(topic, member, value, epoch_day, kafka_partition, min_offset, max_offset, row_count)`, L4 bloom
  filters or "not supported" with evidence.
- Profiles (downstream toxics): P0 none; P1 latency 20 ms, jitter 5 ms, bandwidth 102400 KB/s; P2 latency 80 ms, jitter
  20 ms, bandwidth 25600 KB/s.
- Tiers: S1 1 M messages / 1 day (default), S2 10 M / 7 days (full), S3 50 M / 30 days (only with `-Dbench.tier=S3`).
- Queries: density, values (top 50), events (page of 2000 and the next page via cursor). Filters: none, `only`
  `entity:fixture`, `only` indexed string, `only` indexed long, `hide` the string value. Frequencies: closest to 0.01 %,
  1 %, 20 % of the window's rows. Windows: 15 min, 6 h, 7 days ending at the dataset's newest timestamp.
- Index plan: the 7 `fixture` matchers, committed in `joxette-service/src/test/resources/bench/fixture-index.yml` (copied from the gitignored `application-local.yml`; topic `feed.betgenius.fixture.v1`, entity type `fixture`); one `string`
  field with 10–1000 distinct values a day; one high-cardinality `long` field (not the fixture id).
- Production lake settings: `SchemaManager` DDL, `data_inlining_row_limit` 2000, batch size 10000, default row-group
  and target file size, production `ducklake_merge_adjacent_files` for compacted twins. Everything flushed before measuring.
- Cold = new in-process DuckDB on a plain copy of the catalog file, `enable_external_file_cache=false`, fresh S3 secret.
- Noise rule: warm runs repeat until the median's 95 % bootstrap interval is within ±5 % (min 5, max 25 runs, after 1
  warm-up). Non-overlapping intervals only count as a difference.
- Every measured result's row count and order-independent hash must equal L0's; a mismatch is recorded, never timed as a win.
- Real data (`-Dbench.seed`) lives only under `target/bench-data/`; never committed or uploaded. The committed shape
  profile contains no message values or ids.
- `StreamSql` default output stays byte-for-byte unchanged; `joxette.timeline.server-timing` defaults to false.
- Output: `target/bench-results/<run-id>/results.csv` + `environment.json`; report `docs/benchmarks/<date>-index-read-cost.md`.
- Storage budget about 50 GB for S1+S2; S3 skipped by default.
- Build: `export JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal`; `mvn` (no mvnw); run one test class at a time
  (`mvn -pl joxette-service test -Dtest=<Class>`). Awaitility, never `Thread.sleep` before an assertion; prefer
  `@ParameterizedTest`. Commit trailers on every commit:
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>` and
  `Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4`.

## Review Focus

1. **Inlined rows left behind**: a layout measured with rows still inlined in the catalog file reads local disk, not the
   store. Expect zero inlined rows in every table before measuring (test in Task 4).
2. **"Cold" that is warm**: a second cold run of the same query must make the same store reads as the first (test in Task 7).
3. **Toxics leaking between profiles or after an abort**: switching to P0 must leave no toxics; closing the store resets
   them (test in Task 2).
4. **A frequency with no value in a short window** (rare value absent from 15 min): the case is recorded as `skipped:
   no value at <share>`, not run with a value from another window (test in Task 7).
5. **Mismatched answers**: a layout whose answer differs from L0 is recorded `mismatch` with both hashes, and the run goes
   on (test in Task 7).

---

### Task 1: Toxiproxy for local development

**Files:**
- Modify: `docker-compose.yml` (add `toxiproxy` service)
- Create: `deploy/toxiproxy/toxiproxy.json`, `joxette-service/src/main/resources/application-local-remote.yml`,
  `scripts/storage-latency.sh`
- Modify: `docs/telemetry.md` is unrelated; document in `README.md` under local development (one short section)

**Interfaces:**
- Produces: proxy listener `localhost:9100` → `rustfs:9000`, proxy name `rustfs`; admin API `localhost:8474`;
  `scripts/storage-latency.sh p0|p1|p2|status` (profile values from Global Constraints); Spring profile `local-remote`
  setting `joxette.s3.endpoint: "http://localhost:9100"`, used as `-Dspring-boot.run.profiles=local,local-remote`.

- [ ] **Step 1:** Add service `toxiproxy` (image `ghcr.io/shopify/toxiproxy:2.12.0`, ports `8474:8474`, `9100:9100`,
  `-config /config/toxiproxy.json`, depends on rustfs healthy). `toxiproxy.json` declares
  `{"name":"rustfs","listen":"0.0.0.0:9100","upstream":"rustfs:9000","enabled":true}`.
- [ ] **Step 2:** Write `scripts/storage-latency.sh`: removes existing toxics on proxy `rustfs` via the admin API, then for
  p1/p2 adds `latency` (with `jitter`) and `bandwidth` toxics on `downstream`; `status` prints the toxics. Uses `curl`
  only; exits non-zero with a message if the admin API is unreachable.
- [ ] **Step 3: Verify:** `docker compose up -d rustfs rustfs-init toxiproxy`; `scripts/storage-latency.sh p1`; then
  `curl -s -o /dev/null -w '%{time_starttransfer}\n' http://localhost:9100/minio/health/live` (or `/`), run 3 times.
  Expected: every value ≥ 0.015 s. `scripts/storage-latency.sh p0` then the same; expected < 0.010 s.
- [ ] **Step 4:** README section "Emulating remote object storage": the compose command, the profile flag, the script,
  and a note that switching profiles applies to new requests immediately and that DuckDB's caches make warm reads
  look faster than a cold remote read.
- [ ] **Step 5: Commit** `Local dev: Toxiproxy in front of rustfs and a local-remote profile`.

### Task 2: Bench build wiring and the proxied store

**Files:**
- Modify: `joxette-service/pom.xml` (test dep `org.testcontainers:testcontainers-toxiproxy`; surefire
  `excludedGroups=benchmark` by default; profile `bench` with `groups=benchmark` and `excludedGroups` empty)
- Create: `joxette-service/src/test/java/com/joxette/bench/LatencyProfile.java`, `BenchStore.java`, `BenchConfig.java`
- Test: `joxette-service/src/test/java/com/joxette/bench/BenchStoreTest.java` (untagged: runs in the normal build, needs Docker like the other Testcontainers tests)

**Interfaces:**
- Produces:
  - `enum LatencyProfile { P0, P1, P2; int latencyMs(); int jitterMs(); Integer bandwidthKbps(); }` (null = unlimited)
  - `final class BenchStore implements AutoCloseable { static BenchStore start(); String s3Endpoint(); void apply(LatencyProfile p); String createBucket(String name); long bucketBytes(String name); void close(); }`
  - `record BenchConfig(String tier, String mode, Optional<Path> seed, List<LatencyProfile> profiles, Path resultsDir) { static BenchConfig fromSystemProperties(); }`
    reading `bench.tier` (default `S1`), `bench.mode` (`full` | `smoke`, default `full`), `bench.seed`, `bench.profiles`
    (default `P0,P1,P2`), results dir `target/bench-results/<yyyyMMdd-HHmmss>`.

- [ ] **Step 1: Write failing tests** in `BenchStoreTest`:
  - `appliesTheProfileLatency` (`@ParameterizedTest` over P0/P1/P2): after `apply(p)`, the median of 5 timed `HEAD`s of
    an object through `s3Endpoint()` is `>= p.latencyMs() * 0.8` ms, and for P0 `< 10` ms.
  - `switchingToP0RemovesEveryToxic`: `apply(P2); apply(P0)` → the proxy lists no toxics.
  - `closeResetsToxics`: a second `BenchStore.start()` after `close()` starts with no toxics.
- [ ] **Step 2: Run** `mvn -pl joxette-service test -Dtest=BenchStoreTest` → fails (classes missing).
- [ ] **Step 3: Implement** the three classes. rustfs container with the compose credentials (`joxettedev` /
  `joxettedev123`, region `us-east-1`) on a shared Testcontainers network; Toxiproxy container proxying it; `apply`
  removes all toxics, then adds `latency`+`jitter` and `bandwidth` on DOWNSTREAM.
- [ ] **Step 4: Run** the test → passes. Also run `mvn -pl joxette-service test -Dtest=MetadataIndexReadExactnessTest`
  to show the surefire change didn't exclude normal tests.
- [ ] **Step 5: Commit** `Bench: build profile, rustfs behind Toxiproxy, latency profiles`.

### Task 3: Shape profile, seed export and the synthetic generator

**Files:**
- Create: `joxette-service/src/test/java/com/joxette/bench/data/ShapeProfile.java`, `ShapeProfiler.java`,
  `SeedExporter.java`, `SyntheticGenerator.java`, `Tier.java`
- Create (generated by the exporter + profiler, then committed): `joxette-service/src/test/resources/bench/fixture-shape.json`
- Create: `joxette-service/src/test/resources/bench/fixture-index.yml` — the 7 `fixture` matcher rules (message-type label, source, expression) for `feed.betgenius.fixture.v1`, copied by hand from the main checkout's gitignored `joxette-service/src/main/resources/application-local.yml` (only the matcher list: no endpoints, keys or other settings); Task 3 also records the two chosen indexed fields here
- Test: `joxette-service/src/test/java/com/joxette/bench/data/SyntheticGeneratorTest.java`, `ShapeProfilerTest.java`

**Interfaces:**
- Produces:
  - `enum Tier { S0(10_000, 1h), S1(1_000_000, 1d), S2(10_000_000, 7d), S3(50_000_000, 30d); long messages(); Duration span(); }`
    (S0 is the smoke tier, my addition: the spec's smoke used R, which is optional.)
  - `record ShapeProfile(List<TypeShape> types, int partitions, double entityBurstMean, double entityBurstStdDev, int entitiesPerDay) { static ShapeProfile load(Path); void save(Path); }`
    with `record TypeShape(String messageType, double share, JsonNode skeleton, int[] valueSizePercentiles)`; a
    skeleton holds paths and type names only (`"string"`, `"long"`, `"double"`, `"bool"`, objects, arrays).
  - `final class ShapeProfiler { static ShapeProfile derive(Path seedNdjson, String entityType); }`
  - `final class SeedExporter { static Path export(URI joxetteBase, String topic, Instant from, Instant to, Path out); }`
    reads the general replay as NDJSON (`GET /v1/cassettes/topics/{topic}`, `Accept: application/x-ndjson`) so a
    running local Joxette's catalog is never opened directly (it is locked by that process); `X-API-Key` from env
    `JOXETTE_API_KEY` if set. Output under `target/bench-data/` only.
  - `final class SeedReader { static Stream<ConsumerRecord<String, byte[]>> records(Path seedNdjson); }` — dataset R's
    record stream (original partitions, offsets, timestamps, headers).
  - `final class SyntheticGenerator { SyntheticGenerator(ShapeProfile, long seed, Instant end); Stream<ConsumerRecord<String, byte[]>> generate(Tier); }`
    fills skeletons with seeded values; the fixture id paths get ids drawn per entity with the profile's burstiness;
    the chosen string field gets 10–1000 distinct values a day, the long field high cardinality.

- [ ] **Step 1: Write failing tests:**
  - `sameSeedSameStream`: two generators with seed 42 produce identical first 10 000 records (key, value, timestamp, partition, offset).
  - `typeSharesFollowTheProfile`: on S0, each type's share is within ±1 percentage point of the profile.
  - `timestampsSpanTheTierEndingAtEnd`: min ≥ `end - span`, max ≤ `end`, offsets increase per partition.
  - `profileHoldsNoValues` (`ShapeProfilerTest`): deriving from a small NDJSON with known values (`"secret-team"`,
    `987654`) → the saved JSON contains neither string nor number, only type names and statistics.
- [ ] **Step 2: Run** the two test classes → fail.
- [ ] **Step 3: Implement.** For the committed profile: with local Joxette running, run
  `SeedExporter` for `feed.betgenius.fixture.v1` over the last 24 h, then `ShapeProfiler.derive`, and save to
  `src/test/resources/bench/fixture-shape.json` (expose both as a `main` in `BenchTools.java` taking args). Pick the two
  indexed field paths by measured cardinality per the Global Constraints and record them in the profile
  (`indexedString`, `indexedLong`).
- [ ] **Step 4: Run** the tests → pass. Inspect the committed JSON by eye for values.
- [ ] **Step 5: Commit** `Bench: shape profile, NDJSON seed export, seeded synthetic generator` (never add `target/`).

### Task 4: Layout builder for L0 and L1, flush, compacted twin

**Files:**
- Create: `joxette-service/src/test/java/com/joxette/bench/lake/Layout.java`, `LakeBuilder.java`, `BuiltLake.java`,
  `BenchRouting.java`
- Test: `joxette-service/src/test/java/com/joxette/bench/lake/LakeBuilderTest.java`

**Interfaces:**
- Consumes: `BenchStore` (Task 2), `SyntheticGenerator`/`Tier`/`ShapeProfile` (Task 3).
- Produces:
  - `enum Layout { L0, L1, L2, L2P, L3, L4 }`
  - `record BuiltLake(Layout layout, String dataset, String state, Path catalogFile, String dataPath, String topic, List<String> stamps, TopicIndexPlan plan, Instant newest)`
  - `final class LakeBuilder { LakeBuilder(BenchStore store); BuiltLake build(Layout, String dataset, Supplier<Stream<ConsumerRecord<String, byte[]>>> records); BuiltLake compactedTwin(BuiltLake fresh); }`
  - `final class BenchRouting { static MessageRouter router(Connection conn, boolean indexEnabled, ShapeProfile profile); }`
    — the 7 fixture matchers from `bench/fixture-index.yml` (created in Task 3) and the two indexed fields, as in `MetadataIndexReadExactnessTest.Lake`.
- Write path: route each batch of 10 000 through one `router.snapshot()` exactly like `MetadataIndexReadExactnessTest.Lake.write`
  (general rows via `CassetteBatchWriter.writeBatch(batch, types, metadata, schema)`; entity rows via
  `EntityCassetteBatchWriter`), inlining limit 2000, then `ducklake_flush_inlined_data` for every table. The data path is
  `s3://<bucket>/` through `store.s3Endpoint()` with P0 applied while building.
- `compactedTwin` copies the catalog file and the bucket objects to a new bucket, re-points the copy's data path, and runs
  the production merge call.

- [ ] **Step 1: Write failing tests** (S0 data):
  - `sameRowsInEveryLayout`: L0 and L1 hold the same `(kafka_partition, kafka_offset)` set in the general table.
  - `nothingInlinedAfterBuild` (Review Focus 1): for each built lake, the inlined-row count read like
    `CassetteCatalogStats` does is 0 for every table, fresh and compacted.
  - `l1RowsCarryTheStamp`: every L1 general row has non-NULL metadata whose stamp is in `BuiltLake.stamps()`; L0 rows have NULL.
  - `compactedTwinHasFewerFilesSameRows`: file count of the twin < fresh, row set equal.
- [ ] **Step 2: Run** → fail. **Step 3: Implement.** **Step 4: Run** → pass.
- [ ] **Step 5: Commit** `Bench: build L0/L1 lakes through the production writers; flush and compacted twins`.

### Task 5: L2 and L3 prototype write paths

**Files:**
- Create: `joxette-service/src/test/java/com/joxette/bench/lake/IxStampWriter.java`, `IxLookupWriter.java`
- Modify: `LakeBuilder.java` (L2, L2P share one lake; L3 = L0 data + lookup)
- Test: `joxette-service/src/test/java/com/joxette/bench/lake/PrototypeLayoutsTest.java`

**Interfaces:**
- Produces:
  - `final class IxStampWriter` — a test-only `CassetteBatchWriter` subclass or wrapper (whichever avoids copying the
    insert: add a protected extension point in the test source set only if the class allows it; otherwise wrap and issue
    the same INSERT text with one extra bound column). Creates the general table with `ix_stamp VARCHAR` added to the
    `SchemaManager` DDL. Value: the stamp when metadata is non-NULL and `skipped` is NULL, else NULL. Same INSERT as the row.
  - `final class IxLookupWriter { void write(Connection, String topic, List<ConsumerRecord<…>> batch, List<IndexedMetadata> md, TopicIndexPlan plan); }`
    — after the main INSERT, in the same transaction, upserts one row per (member, value, epoch_day, partition) with
    min/max offset and row count; members are `entity:fixture` and the two indexed fields.

- [ ] **Step 1: Write failing tests:**
  - `l2FileBoundariesMatchL1`: L2 and L1 have the same number of data files per partition.
  - `ixStampFollowsTheRule` (`@ParameterizedTest`: metadata present + not skipped → stamp; skipped → NULL; no metadata → NULL).
  - `lookupCoversEveryIndexedValue`: for 20 random (member, value) pairs from L1's metadata, the L3 lookup rows' day and
    offset ranges contain every matching general row, and `row_count` sums to the true count.
- [ ] **Step 2–4:** run → fail, implement, run → pass.
- [ ] **Step 5: Commit** `Bench: ix_stamp and ix_lookup prototype write paths`.

### Task 6: `StreamSql` arm-predicate hook (product code)

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/timeline/IndexArmPredicates.java`, `ArmSql.java`
- Modify: `joxette-service/src/main/java/com/joxette/timeline/StreamSql.java` (`armCondition` at ~664 and the two
  `NOT COALESCE(` sites at ~476 and ~522 go through the strategy; the base scan gets an optional restriction)
- Test: `joxette-service/src/test/java/com/joxette/timeline/StreamSqlArmPredicatesTest.java`; existing golden-SQL tests unchanged

**Interfaces:**
- Produces:
  - `public interface ArmSql { void text(String sql); void param(String placeholder, Object value); }`
  - `public interface IndexArmPredicates { void armI(ArmSql s, List<String> stamps); void armF(ArmSql s, List<String> stamps); default void baseRestriction(ArmSql s, String topic) {} IndexArmPredicates METADATA = …; }`
    `METADATA` reproduces today's text exactly: arm I `(CAST(metadata.stamp AS VARCHAR) IN (CAST(? AS VARCHAR), …) AND metadata.skipped IS NULL)`,
    arm F ` AND NOT COALESCE(<arm I>, FALSE)` as now.
  - `public StreamSql withArmPredicates(IndexArmPredicates p)` returning a new instance (Javadoc: benchmarks only; production uses `new StreamSql()`).
  - Benchmark implementations (in `com.joxette.bench.query`, Task 7): `IxStampPredicates` (arm I `ix_stamp IN (…)`,
    arm F `(ix_stamp NOT IN (…) OR ix_stamp IS NULL)`), `LookupRestriction` (base restriction from L3 lookup results).

- [ ] **Step 1: Write failing tests** in `StreamSqlArmPredicatesTest`:
  - `defaultOutputUnchanged` (`@ParameterizedTest` over density/values/events with an index read and an `only`
    filter): `new StreamSql()` and `new StreamSql().withArmPredicates(IndexArmPredicates.METADATA)` give identical SQL and params.
  - `customPredicatesReplaceBothArms`: a test strategy emitting `X_I`/`X_F` markers → the density SQL contains both and
    no `metadata.stamp`.
  - `baseRestrictionIsAndedToEveryBaseScan`: a restriction emitting `AND R_TEST` appears once per base select.
- [ ] **Step 2: Run** → fail. **Step 3: Implement.** **Step 4: Run** the new test plus every existing `StreamSql*Test`
  and `MetadataIndexReadExactnessTest` → pass with no golden changes.
- [ ] **Step 5: Commit** `Timeline SQL: arm predicates as a strategy (default output unchanged)`.

### Task 7: Query matrix, value picking, I/O capture, noise rule, result check

**Files:**
- Create in `joxette-service/src/test/java/com/joxette/bench/query/`: `BenchCase.java`, `QueryFactory.java`,
  `ValuePicker.java`, `IoCapture.java`, `NoiseRule.java`, `ResultCheck.java`, `CaseRunner.java`,
  `IxStampPredicates.java`, `LookupRestriction.java`
- Test: same package `…Test.java` per class with logic (`NoiseRuleTest`, `IoCaptureTest`, `ValuePickerTest`,
  `ResultCheckTest`, `CaseRunnerTest`)

**Interfaces:**
- Consumes: `BuiltLake`, `Layout` (Task 4), `IndexArmPredicates` (Task 6), `BenchStore`/`LatencyProfile` (Task 2).
- Produces:
  - `enum QueryKind { DENSITY, VALUES, EVENTS_FIRST, EVENTS_NEXT }`, `enum FilterKind { NONE, ONLY_ENTITY, ONLY_STRING, ONLY_LONG, HIDE_STRING }`,
    `enum Frequency { RARE(0.0001), MEDIUM(0.01), COMMON(0.20) }`, `enum Window { M15, H6, D7 }`
  - `record BenchCase(Layout layout, String dataset, String state, LatencyProfile profile, QueryKind kind, FilterKind filter, Frequency frequency, Window window)`
  - `final class QueryFactory { SqlQuery build(BenchCase c, BuiltLake lake, Map<FilterKind, String> values); }` — uses
    `StreamQuery.of`, `ResolvedSource.ofTopics(...)` and the `IndexRead` built from `lake.stamps()` and the plan's members
    (as `MetadataIndexReadExactnessTest` line ~733 does); `IndexRead.NONE` for L0/L3; step for density = what the UI
    picks for the window at 1200 px (reuse the server's step rule if one exists, else `ceil(span / 600)` aligned to
    1, 2, 5, 10, 15, 30, 60, … s).
  - `final class ValuePicker { Optional<PickedValue> pick(Connection, BuiltLake, FilterKind, Frequency, Window); }`,
    `record PickedValue(String value, double share)` — from L0's decoded rows in that window; empty when no value is
    within a factor of 3 of the target share.
  - `final class IoCapture { static Io read(Connection afterQuery); }`, `record Io(long dataBytes, long footerBytes, long catalogBytes, int readRequests, int filesOpened, int httpGets, int httpHeads)` — parses `duckdb_logs` `FileSystem` (and httpfs entries).
  - `final class NoiseRule { static Outcome evaluate(List<Double> samplesMs); record Outcome(boolean stable, double median, double lo, double hi, double p90) }`
    (bootstrap 2000 resamples, seeded; stable when `(hi - lo) / 2 <= 0.05 * median`); `static boolean differ(Outcome a, Outcome b)` = intervals don't overlap.
  - `final class ResultCheck { static Fingerprint of(ResultSet); record Fingerprint(long rows, String hash) }` — order-independent (sum of per-row 64-bit hashes mod 2^64, hex).
  - `final class CaseRunner { CaseResult cold(BenchCase, BuiltLake, SqlQuery); CaseResult warm(BenchCase, BuiltLake, SqlQuery); }`,
    `record CaseResult(BenchCase c, String phase, NoiseRule.Outcome time, Io io, Fingerprint fp, String status)` with
    status `ok` | `mismatch:<l0hash>/<hash>` | `skipped:<reason>`. Cold: new DuckDB, attach a copy of `lake.catalogFile()`,
    `SET enable_external_file_cache=false`, S3 secret to `store.s3Endpoint()`, logging on, one execution. Warm: one
    connection, 1 warm-up, then runs until `NoiseRule` is stable or 25 runs. L2P sets its connection setting per profile.

- [ ] **Step 1: Write failing tests:**
  - `NoiseRuleTest` (`@ParameterizedTest`): constant samples → stable, lo = hi = median; samples spread ±30 % → not
    stable after 5; `differ` false for overlapping intervals, true for disjoint ones.
  - `IoCaptureTest`: canned `FileSystem` log JSON lines (a footer read, two data reads, a catalog read, two GETs, one
    HEAD) → the expected `Io` fields.
  - `ValuePickerTest` (S0 lake): picks values whose share is within ×3 of target; for `RARE` in `M15` with no such
    value → `Optional.empty()` (Review Focus 4).
  - `ResultCheckTest`: same rows in two orders → equal fingerprints; one changed cell → different.
  - `CaseRunnerTest` (S0, P0): two cold runs of one events case report the same `readRequests` and `filesOpened`
    (Review Focus 2); an L1 case whose query is tampered (an extra `AND false`) is reported `mismatch:…` and the runner
    returns normally (Review Focus 5).
- [ ] **Step 2–4:** run each test class → fail, implement, run → pass.
- [ ] **Step 5: Commit** `Bench: cases, value picking, I/O capture, noise rule, result check, runner`.

### Task 8: Bloom-filter probe (L4)

**Files:**
- Create: `joxette-service/src/test/java/com/joxette/bench/lake/BloomProbe.java`
- Test: `joxette-service/src/test/java/com/joxette/bench/lake/BloomProbeTest.java`

**Interfaces:**
- Produces: `final class BloomProbe { static Outcome run(BenchStore store); record Outcome(boolean written, boolean usedForSkipping, String evidence) }`.
  Written: a DuckLake table with a VARIANT column whose shredded member has a bloom filter in the Parquet metadata
  (`parquet_metadata()` / `parquet_bloom_probe()` on the data file). Used: an equality filter on a value absent from a
  row group reads fewer row groups than one present, per the FileSystem log.

- [ ] **Step 1: Write failing test** `reportsAnOutcomeWithEvidence`: `run` returns an `Outcome` whose `evidence` names
  the DuckDB version and the function results it based `written`/`usedForSkipping` on; if `usedForSkipping` is true then
  `written` is true.
- [ ] **Step 2–4:** run → fail, implement, run → pass. If both are true, `LakeBuilder` builds L4 as L1 plus whatever
  setting enabled them (record it in the manifest); otherwise the orchestrator records L4 rows as `skipped:not supported`.
- [ ] **Step 5: Commit** `Bench: probe Parquet bloom filters on VARIANT members`.

### Task 9: Orchestrator, results and report

**Files:**
- Create: `joxette-service/src/test/java/com/joxette/bench/IndexReadBenchmark.java` (`@Tag("benchmark")`),
  `IndexReadBenchmarkSmokeTest.java` (untagged), `ResultsWriter.java`, `ReportWriter.java`
- Create: `docs/benchmarks/README.md` (how to run, tiers, profiles, what each column means, storage and time budget)

**Interfaces:**
- Consumes: everything above.
- Produces: `results.csv` columns `run_id,layout,dataset,state,profile,kind,filter,frequency,window,phase,median_ms,lo_ms,hi_ms,p90_ms,runs,data_bytes,footer_bytes,catalog_bytes,read_requests,files_opened,http_gets,http_heads,rows,hash,status,value_share`;
  `environment.json` (DuckDB and DuckLake versions, JVM, OS, CPU, toxics, profile, tier, field paths and cardinalities,
  bucket sizes, git commit, duration); `ReportWriter.write(Path csv, Path out)` producing the spec §8 tables (one per
  query kind; rows filter × frequency × window; columns layouts; cell `warm median (cold · bytes % of L0 · files)`,
  `≈` where `NoiseRule.differ` is false; one section per profile).

- [ ] **Step 1: Write failing test** `IndexReadBenchmarkSmokeTest`: runs the orchestrator with `mode=smoke` (S0, P0,
  layouts L0/L1/L2/L3, one case per query kind, no filter and `ONLY_ENTITY`) and asserts: the CSV has one row per
  (case, phase); every status is `ok` or `skipped:…`; `environment.json` has the DuckDB version; the report has a table
  per query kind.
- [ ] **Step 2: Run** → fail. **Step 3: Implement** the orchestrator loop (datasets: R when `bench.seed` is set, then the
  tier from `bench.tier` (S1 also runs before S2 in a full run); build all layouts per dataset and state once,
  then per profile `store.apply(p)` and run every case cold then warm), the writers and the README. Print the measured
  duration and bucket sizes at the end; abort before building S2 if free disk < 60 GB.
- [ ] **Step 4: Run** the smoke test → pass; then run `mvn -pl joxette-service -Pbench verify -Dbench.tier=S1
  -Dbench.profiles=P0` once and check the report renders.
- [ ] **Step 5: Commit** `Bench: orchestrator, CSV/environment output, report and README`.

### Task 10: `Server-Timing` on timeline responses (product code)

> Moved: implemented as Task 9 of the flat-index-stamp plan (docs/superpowers/plans/2026-12-11-flat-index-stamp.md).

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/config/JoxetteProperties.java` (`timeline.serverTiming`, default false),
  `joxette-service/src/main/java/com/joxette/timeline/StreamTimelineController.java` and the service methods behind
  density/values/events (time `query` = statement execution until the last row is fetched; `decode` = row → DTO work)
- Test: `joxette-service/src/test/java/com/joxette/timeline/StreamTimelineServerTimingTest.java`
- Modify: `docs/stream-timeline.md` (one paragraph), `joxette-service/src/main/resources/application.yml` (commented default)

**Interfaces:**
- Produces: header `Server-Timing: query;dur=<ms>, decode;dur=<ms>, serialize;dur=<ms>` on JSON `/v1/timeline/density`,
  `/values` and `/events` when `joxette.timeline.server-timing=true`. To time serialization before headers are sent, the
  controller serializes the body to `byte[]` with the application `JsonMapper` only when the flag is on; with it off the
  code path is unchanged.

- [ ] **Step 1: Write failing tests** (`@ParameterizedTest` over the three endpoints): flag off → no `Server-Timing`
  header and the body equals today's; flag on → header has exactly `query`, `decode`, `serialize` with non-negative
  `dur`, and the body is byte-identical to the flag-off body.
- [ ] **Step 2–4:** run → fail, implement, run → pass (also the existing `StreamTimelineController*` tests).
- [ ] **Step 5: Commit** `Timeline: optional Server-Timing header (query, decode, serialize)`.

### Task 11: HTTP pass

**Files:**
- Create: `joxette-service/src/test/java/com/joxette/bench/http/HttpPassBenchmark.java` (`@Tag("benchmark")`),
  `HttpPassRunner.java`
- Test: `joxette-service/src/test/java/com/joxette/bench/http/HttpPassRunnerTest.java` (untagged; S0, P0, one request)

**Interfaces:**
- Consumes: `LakeBuilder`/`BuiltLake` (S1 fresh + compacted, L0 and L1), `BenchStore`, `Server-Timing` (Task 10),
  `ResultsWriter` (Task 9; rows with `kind=http_<endpoint>` and extra columns `protocol,client_ms,query_ms,decode_ms,serialize_ms,transport_ms`).
- `HttpPassRunner` starts the full app (`@SpringBootTest(webEnvironment = RANDOM_PORT)` equivalent via
  `SpringApplication` so it can be started per lake) with: `joxette.catalog.path` = a copy of the lake's catalog,
  `joxette.catalog.object-storage-path` = its data path, `joxette.s3.endpoint` = `store.s3Endpoint()`,
  `joxette.timeline.server-timing=true`, `server.http2.enabled=true`, index reads per layout, and recording, compaction
  (cron and threshold), retention and reconciliation schedules off, no bootstrap topics. Clients: `java.net.http.HttpClient`
  with `HTTP_1_1` and `HTTP_2` (h2c upgrade); a check that the HTTP/2 client actually negotiated h2 (`response.version()`),
  else the row is `skipped:h2c not negotiated`.
- Requests: density, values, events for 15 min and 6 h, no filter and `ONLY_ENTITY`, cold (fresh app) and warm (noise
  rule). `transport_ms = client_ms - (query + decode + serialize)`.

- [ ] **Step 1: Write failing test** `HttpPassRunnerTest.oneRequestHasAllPhases`: on S0/P0/L1, one events request
  returns 200, a row with all five timings ≥ 0, and `transport_ms` ≤ `client_ms`.
- [ ] **Step 2–4:** run → fail, implement, run → pass.
- [ ] **Step 5: Commit** `Bench: HTTP pass with per-phase timings over HTTP/1.1 and h2c`.

### Task 12: Docs and pointers

**Files:**
- Modify: `docs/metadata-index.md` ("Why reads are off by default": point C10's measurement at this benchmark),
  `docs/superpowers/plans/2026-12-08-metadata-index.md` (C10: note the measurement moved here), `CLAUDE.md` (Metadata
  Index paragraph: one sentence naming `-Pbench` and `docs/benchmarks/README.md`)

- [ ] **Step 1:** Make the three edits; check every path named in them exists.
- [ ] **Step 2: Verify** the whole untagged suite still passes for the touched areas:
  `mvn -pl joxette-service test -Dtest='StreamSql*Test,MetadataIndexReadExactnessTest,BenchStoreTest,IndexReadBenchmarkSmokeTest,StreamTimelineServerTimingTest'`.
- [ ] **Step 3: Commit** `Docs: index read-cost benchmark`.

Running the full benchmark (S2, all profiles) and writing `docs/benchmarks/<date>-index-read-cost.md` with findings is
an operation after this plan, not a task: it takes hours and its decisions follow spec §9.
