# Index read-cost benchmark

This benchmark measures what the metadata index (`joxette.index.read-enabled`) and three alternative layouts cost and save on
timeline reads: density, values and events. It measures wall time cold and warm, bytes, files, row groups and HTTP requests,
and it runs over fresh and compacted lakes and three emulated store latencies. It is the tool behind the decision in spec
§9 (`docs/superpowers/specs/2026-12-11-index-read-benchmark-design.md`).

The code lives in `joxette-service/src/test/java/com/joxette/bench/`. Every test there that needs Docker is tagged
`benchmark`, so the default build skips it.

## Running it

Docker must be running: rustfs and Toxiproxy start as Testcontainers. Use JDK 25.

```bash
export JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal

# Smoke: S0, P0, L0–L3, one case per query kind (no filter, a rare entity), fresh + compacted. About 1.5 min.
mvn -pl joxette-service -Pbench test -Dtest=IndexReadBenchmarkSmokeTest

# Default run: S1 under every profile
mvn -pl joxette-service -Pbench test -Dtest=IndexReadBenchmark -Dbench.tier=S1

# One profile only
mvn -pl joxette-service -Pbench test -Dtest=IndexReadBenchmark -Dbench.tier=S1 -Dbench.profiles=P0

# Full run (spec §9 decides on this one): S1, then S2, every profile
mvn -pl joxette-service -Pbench test -Dtest=IndexReadBenchmark -Dbench.tier=S2

# With the real seed (exported with BenchTools, kept under target/bench-data/): R first, then the tiers
mvn -pl joxette-service -Pbench test -Dtest=IndexReadBenchmark -Dbench.seed=$PWD/target/bench-data/fixture-seed.ndjson
```

Use `test -Dtest=IndexReadBenchmark`, not `verify`. With `-Pbench`, `verify` also runs every other `benchmark`-tagged
test and the failsafe integration tests.

| Property | Values | Default |
|---|---|---|
| `bench.tier` | `S0`, `S1`, `S2`, `S3` | `S1` |
| `bench.profiles` | comma list of `P0`, `P1`, `P2` | `P0,P1,P2` |
| `bench.seed` | path to an exported NDJSON seed | none (R skipped) |
| `bench.mode` | `full`, `smoke` | `full` |

## What it runs

**Datasets.** R runs first, when `bench.seed` is given. Then come the synthetic tiers up to `bench.tier`: S2 runs S1 first,
and S3 runs S1 and S2 first. The synthetic data comes from the committed shape profile, with generator seed 42, and ends at
2026-12-01T00:00Z.

| Tier | Messages | Span |
|---|---|---|
| S0 | 10 000 | 1 h (smoke only) |
| S1 | 1 M | 1 day |
| S2 | 10 M | 7 days |
| S3 | 50 M | 30 days |

**Lakes.** Each dataset gets three lakes, and each is measured as more than one layout:

| Lake | Measured as | How it's built |
|---|---|---|
| L3 | L0 and L3 | L0 is the baseline: metadata is NULL and every read decodes. L3 adds the `ix_lookup` table, which L0's queries never read. |
| L1 | L1 | VARIANT metadata, read through today's arms. |
| L2 | L2 and L2P | L2 adds a flat `ix_stamp VARCHAR`. L2P changes the read connection's settings only: `disable_parquet_prefetching` at P0 and `external_file_cache_remote_max_block_size=262144` at P1/P2. |

All three lakes are written by the production writers, with inlining limit 2000, write batches of 2000 and the production
flush threshold. Everything is flushed before measuring. Each lake is measured **fresh**, then compacted in place with
the production `ducklake_merge_adjacent_files`, then measured again as **compacted**. A dataset's buckets and work
directory are deleted before the next dataset is built.

**L4** (Parquet bloom filters on the indexed members) isn't built. `BloomProbe` runs once per run, and its outcome and
evidence go into `environment.json` and the report. L4 cases are recorded as `skipped:not supported`, because the
DuckLake scan doesn't use the bloom filters on a VARIANT member (see the probe evidence).

**Cases.** Each (dataset, state, profile) runs:
- **Query kinds:** `DENSITY`, `VALUES`, `EVENTS_FIRST` and `EVENTS_NEXT` (the second page, read through the first
  page's cursor).
- **Filters:** `NONE`, plus `ONLY_ENTITY`, `ONLY_STRING`, `ONLY_LONG` and `HIDE_STRING`, each at three frequencies.
  `RARE`, `MEDIUM` and `COMMON` target 0.01 %, 1 % and 20 % of the window's rows.
- **Windows:** `M15`, `H6` and `D7`, each ending at the dataset's newest message.

Filter values are picked once per dataset on the fresh L0 data. Every layout and state uses the same values. A frequency
gets no value when nothing in the window is within ×3 of its target, and its cases are recorded as `skipped:no value at …`.

Within a (dataset, state, profile), every L0 case runs before the other layouts' cases. L0's answers are the references:
every other result must have the same row count and order-independent hash.

**Profiles.** These are Toxiproxy toxics on the response direction:

| Profile | Latency | Jitter | Bandwidth |
|---|---|---|---|
| P0 | none | none | none |
| P1 | 20 ms | 5 ms | 102 400 KB/s |
| P2 | 80 ms | 20 ms | 25 600 KB/s |

**Cold and warm runs.**
- **Cold:** one run on a new in-memory DuckDB attached to a read-only copy of the catalog file, with
  `enable_external_file_cache=false` and a fresh S3 secret.
- **Warm:** one warm-up on a single instance, then more runs until the median's 95 % bootstrap interval is within ±5 %.
  That takes at least 5 runs and at most 25.

## Output

`joxette-service/target/bench-results/<run-id>/` holds three files:

- `results.csv`: one row per (case, phase). Rows are flushed as they're written, so an aborted run keeps what it measured.
- `environment.json`: run id, mode, tier, start and duration, the DuckDB, DuckLake and httpfs versions, JVM, OS, CPU,
  memory and git commit. It also has:
  - the profiles' toxics;
  - the lake settings and the index plan: fixture matchers, indexed fields with their paths, and the seed's cardinality;
  - per dataset: messages, rows, entities and the measured distinct values of each field;
  - per lake and state: bucket bytes, catalog bytes and build or compaction seconds;
  - the picked values' **shares** (never the values) and skip reasons;
  - the bloom probe's outcome and evidence;
  - `bucketBytes`, and `aborted` (why the run stopped early, if it did).
- `report.md`: generated from the CSV by `ReportWriter`. A full (non-smoke) run also writes it to
  `docs/benchmarks/<date>-index-read-cost.md`, which is then annotated by hand.

At the end, the console shows the measured duration and every bucket's size.

### `results.csv` columns

| Column | Meaning |
|---|---|
| `run_id` | the results directory's name |
| `layout`, `dataset`, `state`, `profile` | the case's layout (`L0`…`L4`), dataset (`R`, `S0`…`S3`), `fresh` or `compacted`, and `P0`…`P2` |
| `kind`, `filter`, `frequency`, `window` | the query; `frequency` is empty for `NONE` |
| `phase` | `cold` or `warm` |
| `median_ms`, `lo_ms`, `hi_ms`, `p90_ms` | Warm: the median of the warm runs, its 95 % bootstrap interval and the p90. Cold: the one run, in all four columns. The time covers resolving the statement (for L3, the lookup read), executing it and reading every row. |
| `runs` | measured runs (cold 1; warm 5–25, without the warm-up) |
| `data_bytes`, `footer_bytes` | Parquet data and footer bytes read from the store. Cold: the run. Warm: the last run. |
| `catalog_bytes` | bytes read from the catalog file copy |
| `read_requests` | store read calls in DuckDB's FileSystem log |
| `files_opened` | distinct store files opened or read |
| `row_groups` | distinct (file, row group) pairs that data reads start in; `-1` means not measured |
| `http_gets`, `http_heads` | HTTP requests to the store, from DuckDB's HTTP log |
| `rows`, `hash` | the result's row count and order-independent hash, for the check against L0 |
| `status` | One of: `ok`; `mismatch:<l0hash>/<hash>` (the answer differs from L0's); `skipped:<reason>` (`no value at …`, `no second page`, `not supported`); `unchecked:no L0 reference`; `error:<exception class>` (the details are on the console only). |
| `value_share` | the picked filter value's share of the window's rows; empty without a filter |

The report and comparisons use only `ok` rows. Other rows show their status, and their numbers are never compared.

### Report cells

Each cell reads `warm median (cold · bytes % of L0 · files)`:
- bytes % compares the cold run's data and footer bytes with L0's for the same case;
- files are the cold run's files opened;
- `≈` means the warm interval overlaps L0's, so there is no clear difference;
- `†` means the noise rule wasn't met within 25 runs.

## Storage and time budget

- **Per lake:** an S1 lake takes about 6.8 GB on the store, fresh or compacted, because compaction happens in place. It
  takes about 12 min to build and about 1.5 min to compact. S2 is about ten times that.
- **Disk check:** before building a dataset, the run estimates its storage as bytes per message × messages × 3 lakes ×
  1.1. Bytes per message are measured on the smaller tier built earlier in the same run, or taken as 6900 if no tier has
  been built yet.
  - S2 and S3 need at least 60 GB.
  - Free disk is the smaller of two values: the work directory's volume, and rustfs's `/data` in its container.
  - If free disk is below the estimate, the run writes what it has and fails with the reason. It doesn't build the
    dataset.
- **Expected needs:** S1 needs about 23 GB. S2 needs about 230 GB, so on a laptop with less free disk the full run
  stops after S1.
- **Time:** an S1 run under one profile takes several hours. Most of that is the warm runs of the 6 h and 7 d windows
  on L0 and L1, which decode every value in the window. The measured durations are in `environment.json`.

## Data handling

The real seed and every lake built from it stay under `target/bench-data/`. They are never committed or uploaded, and
the store is a local container that is removed at the end of the run. Neither the CSV nor the report contains a message
value or id. Filter values appear only as their share, and `IndexReadBenchmarkSmokeTest` checks that no picked value
appears in the CSV, the environment or the report.
