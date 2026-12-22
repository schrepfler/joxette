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

## Table tab (2026-12-22)

Does keeping each sequence's fields for the Table tab slow the preview down? `main` (47abdf7d) twice, the branch before
(4c35bcf7) and after (21ffa6f9) its review fixes once each; same fixture data on local rustfs, 5364 entities, no Kafka,
`match Cov(coverage) >> Mid()* >> Fix(fixture)` + `filter MATCHED`. Medians of 20 requests (count mode 10); cold and
`sol-groups` first requests are single requests.

| | main, run 1 / run 2 | branch, before / after fixes |
|---|---|---|
| First page, cold | 5034 / 5376 ms | 4075 / 5544 ms |
| First page, same query | 599 / 570 ms | 581 / 597 ms |
| First page, edited query | 631 / 576 ms | 590 / 606 ms |
| Count mode 500, cold | 2942 / 3493 ms | 3102 / 2854 ms |
| Count mode 500 | 220 / 228 ms | 247 / 217 ms |
| `sol-groups` 500, already read | – | 126 / 113 ms |
| `sol-groups`, other group or measure | – | 4 / 5 ms |
| `sol-groups` 1000 (500 new) | – | 2642 / 2600 ms |

No measurable slowdown: the warm first-page medians lie between the two `main` runs, and count mode was slower in one
branch run (247 ms) and faster in the other. The cold numbers are single requests and vary too much to compare.
UI tests overlapped `main`'s second run. A third round was lost to the
laptop sleeping (the storage container's clock fell behind and requests got 403). Memory use wasn't measured.

## Field hints (2026-12-22)

Which messages should `sol-hints` sample? Measured before it was built, with the duckdb CLI 2.0.1 on a copy of the fixture
catalog and the objects in the local rustfs container (no added latency). Each cold run was a new process, so only the
OS and container page cache were warm. A UI build ran on the same machine. Data: `entity_fixture`, 738,791 messages in
2,737 files (2,672 in the window), 7 events from 2.2k (`coverage`) to 615k messages (`marketSet`); the window is the last
7 days of the data.

- *Per event:* rank the messages of each event on the narrow columns, keep the newest 200 of the 50 events with the newest
  messages, then join back for `kafka_value`.
- *Newest 5000:* the newest 5000 messages of the window, plus the list of event names.

| Strategy | Window | Cold (first + second query) | Warm |
|---|---|---|---|
| Per event | 7 days | 2.35–2.42 + 0.44–0.50 s, about 2.8 s (5 runs) | 0.34 s |
| Per event | none | 2.38 + 0.45 = 2.8 s | 0.35 s |
| Newest 5000 + names | 7 days | 2.45–2.47 + 0.13–0.14 s, about 2.6 s (5 runs) | 0.38 s |
| Newest 5000 + names | none | 2.47 + 0.12 = 2.6 s | 0.36 s |

Nearly all the cold time is reading 2,700 small files (about 2,690 GETs and 683 MiB for the per-event ranking), which both
have to do. Per event samples 200 messages of all 7 events (21 MB of values, 19 MB of them `footballMatchDetails`). Newest
5000 samples 4 of the 7 (4291 `marketSet`, 619 `resultSet`, 84 `fixture`, 6 `coverage`; 30 MB) and none of the three
football events.

**Choice: per event, with no fallback.** The plan's rule was to take newest 5000 if per event needed over 2 s cold. It was
not followed: the fallback was meant to be faster and saves only 0.2 s, still misses 2 s, and leaves three of seven events
without fields. The request runs in the background, never blocks typing, and stays far under its 10 s limit.

The endpoint does a little more than the timed statements: it reduces copies of a message to one, and reads the sizes
first so that no statement returns more than 32 MB of values. On 1.5M synthetic rows in local files the first of these took
the picking statement from 48 to 76 ms, warm.

The endpoint through the service (90a5e75c, `local` profile, same fixture data): 7 events of 200 messages each, answer 63 KB.

| Window | First request after a start (3 fresh starts) | Warm |
|---|---|---|
| 7 days | 3.27, 3.35, 3.34 s | median 0.66 s (n = 8, 0.64–0.74 s) |
| none | not measured | 0.65 s |

### At most 1000 files (2026-12-22)

The time follows the number of files opened, and a window hardly helps (2,672 of the 2,737 files fall in the 7 days). So
only the most recently recorded files are read (`joxette.sol.hints-max-files`). The picking statement alone, duckdb CLI,
new process per run, 3 runs each; same fixture data and local rustfs as above:

| Files | Time | Events found |
|---|---|---|
| 250 | 0.20–0.23 s | 4 of 7 |
| 500 | 0.36–0.37 s | 7 of 7 |
| 1000 | 0.77–0.81 s | 7 of 7 |
| 2000 | 1.65–1.69 s | 7 of 7 |
| all | 2.38–2.69 s | 7 of 7 |

A generated lake (1M messages, 5,120 local files, 40 common and 10 rare event types recorded throughout, 5 only in the first
hours): 1000 files take 0.08 s and find the 50, all files take 0.35 s and find 55. An event no longer recorded is what the
limit leaves out.

Through the service, no limit (85e9cc4c) and limit 1000 in turn, two fresh starts each. The request without a window ran after the 7-day request,
so its files were partly cached:

| | First request, 7 days | First request, no window | Warm median, 7 days | Warm median, no window |
|---|---|---|---|---|
| no limit | 4.86, 3.54 s | 0.99, 0.81 s | 0.73, 0.68 s | 0.81, 0.67 s |
| 1000 files | 1.77, 1.62 s | 0.64, 0.61 s | 0.55, 0.55 s | 0.54, 0.53 s |

Both find the 7 events with 200 messages each. Remote storage with real latency was not measured.

## Preview with nested fields and parameters (2026-12-22)

Do nested fields, number equality by value and `params` in the answer slow the preview down? `main` (134bd93d) and the branch
(8ed9cd58; later commits change only the UI, tests, docs and API descriptions) in turn, two runs each; `local` profile, same
fixture data, local rustfs. ms, median of 20 requests (count mode 10); cold is one request. Runs 1 and 2 overlapped with a
UI build and tests on the same machine.

| Run | First page, cold | First page, same query | First page, edited query | Count mode 500, cold | Count mode 500 |
|---|---|---|---|---|---|
| main 1 | 3939 | 575 | 582 | 2432 | 210 |
| branch 1 | 4152 | 598 | 603 | 2472 | 214 |
| main 2 | 3804 | 565 | 570 | 2409 | 210 |
| branch 2 | 3803 | 560 | 570 | 2396 | 209 |

No difference beyond noise. The matches are the same in every run (24 of 100, 53 of 500).
