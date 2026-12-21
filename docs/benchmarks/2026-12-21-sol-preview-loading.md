# SOL preview loading benchmark

Measures `POST /v1/cassettes/entities/fixture/sol-examples` after the batched, paged loader
(`docs/superpowers/specs/2026-12-21-sol-preview-batched-loading-design.md`) against the per-entity loader it replaced.

## Setup

- Joxette on the `local` profile, one process, embedded DuckDB catalog, object storage `joxette-rustfs` (docker, no
  added latency), one request at a time, timed with curl (`time_total`) on the same machine. A live recorder was
  configured but could not reach Kafka (DNS), so nothing committed to the lake during the runs: warm requests were served
  from the page cache. (The cache was keyed by lake snapshot then; it is now reused up to
  `joxette.sol.preview-cache-max-age`, 60 s by default, whatever commits, so a live recorder no longer turns warm
  requests cold.)
- Data: entity type `fixture`, 5364 entities (`entityTotal`), no window, no message-type filter.
- Query: `match Cov(coverage) >> Mid()* >> Fix(fixture)` + `filter MATCHED`, `exampleLimit` 3, speed 1.
  The index-field query adds `and Cov.ix_marketSetFixtureId > 0` (field `ix_marketSetFixtureId`, long,
  `$.marketSet.fixtureId`, topic `feed.betgenius.fixture.v1`; listed by `GET .../sol-fields`). Whether the stored rows carry
  index members was not checked; the answer is the same either way.
- Cold = first request of a query (new cache key); warm = the same request again, three runs, median reported.

## Results

| Case | maxSequences | Cold | Warm (3 runs) | totalSequences / matched |
|---|---|---|---|---|
| Plain query | 100 | 0.26 s | 0.21 s (0.208, 0.209, 0.215) | 100 / 24 |
| Plain query, after the 100 run | 200 | 1.11 s (one new page) | 0.24 s (0.239, 0.241, 0.245) | 200 / 30 |
| Plain query, after the 200 run | 500 | 2.64 s (three new pages) | 0.34 s (0.337, 0.338, 0.340) | 500 / 53 |
| Index-field query | 100 | 0.78 s | 0.24 s (0.241, 0.243, 0.251) | 100 / 24 |
| Index-field query | 500 | 3.36 s | 0.37 s (0.367, 0.369, 0.371) | 500 / 53 |

`entityTotal` was 5364 in every response. The index-field query matched the same sequences as the plain one because every
fixture has `ix_marketSetFixtureId > 0`.

The cold 100 of the plain query (0.26 s) is lower than the cold 100 of the index-field query (0.78 s); the plain query's
field plan may already have been cached by earlier requests to the service, so treat it as a lower bound. A shorter query
(`Cov >> Fix`, 100/200/500 cold: 0.14, 0.16, 0.24 s) loads fewer fields and matches almost nothing.

## Before and after

| | Before (per-entity, shared connection) | After |
|---|---|---|
| 100 sequences | ~12 s | 0.21 s warm, 0.26–0.78 s cold |
| 500 sequences | 78 s – 2.5 min | 0.34 s warm, 2.6–3.4 s cold |
| JDBC prototype (design spec) | 0.21 s / 100, 0.37 s / 500 warm | matches |

A keystroke that changes the query but not the fields it reads, or a larger `maxSequences` whose pages are loaded, runs
only the engine and the example reload (0.2–0.4 s). Cold cost is 0.5–1.1 s per 100 entities loaded.

## Log

The service log for the run window shows no WARN or ERROR from the SOL path or `StreamQueryExecutor`. The only
WARN/ERROR lines are the unrelated Kafka bootstrap DNS failures of the recorder and failed OTLP metric exports.

## Not measured

Real S3 or added latency, a live recorder committing during a scan (snapshot churn), concurrent previews contending for
the 2 slots, and replay-sized loads.
