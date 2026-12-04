# OpenTelemetry Telemetry — Design

**Status:** approved design (umbrella spec). Each sub-project in [Rollout](#rollout) gets its own plan; sub-projects 0 and 1 are planned first.
**Date:** 2026-12-03

## Goal

Replace Joxette's custom metrics and event bookkeeping with OpenTelemetry metrics and traces, stored in a **separate** telemetry system. This gives:

- metric history, not just current values;
- real traces of pipeline and maintenance work across components;
- a cluster flow map derived from observed spans instead of hand-maintained counters.

## Scope

**Replaced by OTel**

- *Group 1 — live metrics.*
  - `JoxetteMetrics` counters and timers.
  - The live-metrics SSE stream (`GET /v1/instances/live-metrics`).
  - The UI `/metrics` page, which parses Prometheus text.
- *Group 2 — run history.*
  - The `compaction_history`, `retention_history` and `reconciliation_history` tables.
  - The endpoints that read them (`GET /v1/compaction/history`, `/v1/compaction/retention-history`, `/v1/compaction/reconciliation-history`).

**Kept as control-plane state (not telemetry)**

- `joxette_instances` heartbeats, `compaction_locks`, `export_jobs`, snapshots.
- `ActiveReplayTracker` and scheduled replays.
- In-process `CompactionStatus` ("running now" and the last result).

Control-plane state drives behaviour and must be strongly consistent. Telemetry is observational and eventually consistent.

**Kept: `/actuator/prometheus`, on by default.** It is fed as a second Micrometer registry from the same instruments. The Helm `ServiceMonitor` and the four `PrometheusRule` alerts keep working unchanged:

- `JoxetteConsumerLagHigh`
- `JoxetteWriteChannelNearCapacity`
- `JoxetteSinkNotHealthy`
- `JoxetteSinkFailed`

The UI stops reading the Prometheus endpoint.

## Decisions

| Topic | Decision |
|---|---|
| Instrumentation API | Micrometer Observation API via `spring-boot-starter-opentelemetry` (Boot 4); OTLP export through the OTel SDK |
| Transport | Nodes → OTel Collector (persistent queue, tail sampling) → joxette-telemetry, over OTLP/HTTP |
| Store | Separate `joxette-telemetry` process: DuckDB + `otlp` community extension writing its **own** DuckLake (own catalog file, own object-storage prefix) |
| Read path | Joxette queries telemetry over Quack from a dedicated in-memory DuckDB; never through the recording catalog connection |
| Prometheus | Kept, on by default; alert metric names unchanged |
| History API | URLs unchanged; `id` (BIGINT) becomes `traceId` (string). This is a breaking change |
| Live flow map and charts | Pushed over SSE from Joxette, fed by a shared per-node poller over the lake; ~10–15s latency (10s metric step + 5s seal). The old `live-metrics` SSE stream is removed |
| Time navigation | One shared time window for every telemetry view, synced to the URL; financial-chart wheel zoom and drag pan via TradingView `lightweight-charts` |
| Existing history rows | Clean cutover: tables dropped, no backfill |

## Architecture

```
 Joxette node(s)                       OTel Collector                 joxette-telemetry
 ─────────────────                     ──────────────                 ─────────────────────────
 Micrometer Observation API            otlp receiver                  DuckDB 2.0.x process
   ├─ OtlpMeterRegistry ──OTLP/HTTP──▶ memory_limiter                   otlp_serve(catalog:='tlake')
   ├─ PrometheusMeterRegistry          tail_sampling (traces only)      tlake = DuckLake
   │   (/actuator/prometheus, kept)    batch                              catalog: own .ducklake file
   └─ Micrometer Tracing ─OTLP/HTTP──▶ otlphttp exporter ──OTLP──▶      data:    s3://…/telemetry/
        → OTel SDK                       persistent queue (file_storage)  quack_serve (read side)
                                         + retry on 503                          ▲
 TelemetryQueryClient ─────────────── ATTACH 'quack:telemetry:9494' ─────────────┘
   (own in-memory DuckDB)
   → history endpoints, /v1/telemetry/*, UI
```

**Resource attributes on every node**

- `service.name=joxette`
- `service.instance.id` = the existing `hostname:pid` instance id, which joins with `joxette_instances`
- `joxette.roles`

**Isolation guarantee:** recording never depends on telemetry. No telemetry failure can block the write channel, the shared catalog connection, or Kafka consumption.

## Instrumentation model

### Pipeline: one span per batch, never one per message

The trace unit is the **coalesced batch**: what `TopicRecorder` hands to the write channel after `batchWeighted` has merged consecutive polls.

| Observation | Where | Low-cardinality tags (metric dimensions) | Span-only attributes |
|---|---|---|---|
| `joxette.batch` (root) | `TopicRecorder` downstream stage, per coalesced batch | `topic`, `outcome` | `records`, `partitions` |
| `joxette.route` (child) | Entity extraction (`buildWriteBatch`) | `topic` | `general.records`, `entity.items` |
| `joxette.write` (child) | Drain VT, per `WriteBatch` | `topic`, `outcome` | `rows` |

**Polls and offset commits are metrics only, not spans.**

- The poll loop runs about 10 times a second even when idle.
- Offset commits run later, on the poll thread, for an earlier batch.

Their existing timers (`joxette.poll.duration`) cover them.

**Context propagation**

- `WriteBatch` carries the parent `Observation` from `joxette.batch`. The drain VT opens `joxette.write` as a child of it.
- `mergeWith` keeps the first batch's parent.
- Pekko commands that start a bounded, traced run carry the caller's W3C `traceparent` as a `String` field, never a live `Observation`/`ContextSnapshot`: `CompactionSingletonActor` is a cluster singleton, so the message may cross nodes and must be serializable. The receiving actor attaches it (`TraceParent.attach`) on the VT that does the work, so the run's span becomes a child of the caller's span on any node.
  - Sub-project 1: `TriggerCompaction`, so a REST-triggered compaction is a child of its HTTP request span. Scheduled runs pass `null` and are root traces.
  - Replay sub-project: `ReplayCoordinatorActor.StartReplay` gets the same field, making `joxette.replay` a child of the request that started it.
  - Deliberately **not** propagated: `StartTopic`/`StopTopic`/`RestartTopic`/`ReconcileTopics` (they start recorders that live for days; each batch stays its own root trace), internal completion messages (`RunCompleted`, `ChildStopped`, `SinkFailed`, …; they end or fail spans already open), and query asks (`GetStatus`, `ListRunning`, …; the HTTP span already times them).
  - No generic mailbox-level propagation: there is no OTel instrumentation for Pekko typed without the Java agent, and explicit fields keep it to messages where a parent is meaningful.
- Producer `traceparent` headers become **span links** on `joxette.batch`, capped at 32 per batch.

### Maintenance and admin: one root span per run (replaces the history tables)

| Span | Replaces | Attributes |
|---|---|---|
| `joxette.compaction` | `compaction_history` | `joxette.run.id`, `targets`, `entity_buckets_compacted`, `general_partitions_compacted`, `files_processed`, `files_created`, `error_message` |
| `joxette.retention` | `retention_history` | `joxette.run.id`, `entity_rows_deleted`, `general_rows_deleted`, `known_entities_deleted`, `error_message` |
| `joxette.reconciliation` | `reconciliation_history` | `joxette.run.id`, `targets`, `tables_scanned`, `orphaned_files`, `orphaned_bytes`, `missing_files`, `missing_bytes`, `recovered_files`, `recovery_requested`, `error_message` |
| `joxette.replay`, `joxette.export` | new (later sub-project) | `source`, `target_topic`, `speed`, `rows` |

- Attribute names copy the existing run-record columns one for one. A history entry can then be rebuilt from a span with the same JSON fields, except `id`, which becomes `traceId`.
- Per-target child spans are deferred. The run-level totals match today's history rows.
- Low-cardinality tags on all three spans: `trigger` (`TriggerSource`) and `outcome` (`completed`/`failed`).
- Each of these spans carries `joxette.maintenance=true`, which tail sampling always keeps.
- Run status is the span status plus the `outcome` tag.
- Start and end times are the span start and end.
- `joxette.run.id` keeps the history-table id while both stores exist (until sub-project 5).

### Metrics

- Timers and counters come from the Observations (for example, `joxette.write` → write-duration histogram plus count by `outcome`).
- The gauges the alerts depend on keep their exact current names: consumer lag, write-channel depth, sink state.
  - They move into a small `PipelineGauges` class.
  - That class keeps the strong-reference retention that prevents the gauge weak-ref NaN trap.
- Everything else in `JoxetteMetrics` is deleted.
- Temporality is **cumulative**, so a failed export loses resolution, not counts.
- **Cardinality rule:** `entity_id`, offsets, keys and message content are never metric tags. Enforcement:
  - a `MeterFilter` denies those tag keys;
  - it caps each meter at 1000 distinct tag sets.

## joxette-telemetry service

New Maven module `joxette-telemetry`: a plain-Java `main`, with no Spring.

**Startup**

1. Open an in-memory DuckDB.
2. `INSTALL otlp FROM community; LOAD otlp;` plus `ducklake` and `httpfs`.
3. `ATTACH 'ducklake:<telemetry catalog>' AS tlake (DATA_PATH 's3://…/telemetry/')`.
4. `otlp_serve(catalog := 'tlake', token := <ingest token>)` on `:4318` (HTTP).
5. `quack_serve(token := <query token>)` on `:9494`.

**Hourly housekeeping**

- Retention:
  - ordinary spans: 30 days;
  - metrics: 90 days;
  - `joxette.maintenance=true` spans: 365 days.
  - logs (when the optional logs pipeline is on): 14 days.
  - All of these are configurable.
- Lake upkeep: `ducklake_merge_adjacent_files` and `ducklake_expire_snapshots`. The 5s sealing creates many small files.

**Self-observation:** the telemetry process exposes its own Prometheus metrics and logs only. It never sends OTLP into its own receiver.

**Spike gate (sub-project 0).** Before sub-project 2, a jbang spike must confirm:

1. `otlp_serve` and `quack_serve` run as background servers in one process.
2. The exact `ATTACH 'quack:…'` token syntax from a client DuckDB.
3. Whether gRPC ingest works. OTLP/HTTP is the plan regardless.
4. Whether the extension creates a logs table, and its columns (needed for the optional logs pipeline).

Fallback if (1) fails: the standalone `duckdb-otlp` receiver plus a separate Quack process on the same lake.

## Collector

**Pipelines**

- **Traces:** `otlp → memory_limiter → tail_sampling → batch → otlphttp(telemetry)`.
- **Metrics:** `otlp → memory_limiter → batch → otlphttp(telemetry)`, with no sampling.
- **Logs (optional, see below):** `otlp → memory_limiter → filter(severity ≥ WARN, or has trace_id) → batch → otlphttp(telemetry)`.

**Tail sampling policies** (any match keeps the trace)

- `joxette.maintenance=true`
- `status_code=ERROR`
- latency > 2s
- otherwise 5% probabilistic

**Exporters:** `sending_queue` with `file_storage` (PVC, 2 GiB cap), plus `retry_on_failure`, which also retries the receiver's 503 backpressure.

**Single replica.** Tail sampling needs all spans of a trace on one Collector. Scaling out later means a `loadbalancing` exporter tier, which is out of scope.

## Optional logs pipeline (sub-project 2)

Shipped in sub-project 2 behind its own flag, off by default. Console/file logging is unchanged either way.

**Joxette side**
- Add `io.opentelemetry.instrumentation:opentelemetry-logback-appender-1.0` and an `OpenTelemetryAppender` in `logback-spring.xml` (alongside, not replacing, the console appender).
- Install it against the Boot-managed `OpenTelemetry` bean at startup (`OpenTelemetryAppender.install(openTelemetry)`), gated by `joxette.telemetry.otlp.logs.enabled` (default `false`).
- Export via Boot 4.2's `management.opentelemetry.logging.export.otlp.*` to the same Collector endpoint.
- Each record carries `trace_id`/`span_id` from the open Observation scope, so a log line inside `joxette.write` joins to that span. No `ContextSnapshot` needed unless custom MDC keys are added later.

**Collector side**
- The logs pipeline above. The filter drops INFO/DEBUG lines that have no trace context, so routine poll-loop chatter never reaches storage.
- No tail sampling for logs: a log whose trace was sampled out is still kept if it is WARN+.

**Telemetry side**
- The `otlp` extension's logs table in the same `tlake` DuckLake, with its own retention (14 days).
- Read side (sub-project 3) can then show a span's logs: `otlp_logs JOIN otlp_traces USING (trace_id)`. The UI work for that is optional in sub-project 3.

**Gate:** spike Q4 confirms the extension ingests logs. If it doesn't, this pipeline is dropped from sub-project 2 rather than worked around.

## Read side in Joxette

**`TelemetryQueryClient`**

- A dedicated in-memory DuckDB that attaches `quack:telemetry:9494`.
- Parameterised, read-only queries with a 5s timeout.
- Any failure becomes `UpstreamUnavailableException` (503 ProblemDetail).
- It never touches the shared catalog connection or its `synchronized(duckDB)` monitor.

**Endpoints**

| Endpoint | Source |
|---|---|
| `GET /v1/compaction/history` | `otlp_traces` where `name = 'joxette.compaction'` (root spans) |
| `GET /v1/compaction/retention-history` | `name = 'joxette.retention'` |
| `GET /v1/compaction/reconciliation-history` | `name = 'joxette.reconciliation'` |
| `GET /v1/telemetry/metrics/series?name&tags&from&to&step` | `otlp_metrics_*` tables; time series for the `/metrics` UI charts |
| `GET /v1/telemetry/traces/{traceId}` | Span tree, for a trace waterfall view |
| `GET /v1/telemetry/flow?from&to` | Spans give nodes and edges (node → topic → table); write counters give rates |
| `GET /v1/telemetry/metrics/stream?name&tags&step` (SSE) | Live edge of a series: new or changed buckets |
| `GET /v1/telemetry/flow/stream` (SSE) | Live flow map, last minute |

Every history entry carries `traceId` and links to its trace view.

### Live push

The lake is the only source of truth for both history and the live edge, so a live point and the same point after scrolling back are always identical.

- **`TelemetryLiveHub`, one per node.** It holds one poller per distinct subscription key: `(name, tags, step)` for series, plus one for the flow map. Every SSE client connected to that node and subscribed to the same key shares that poller. A poller stops 30 s after its last subscriber leaves.
- **Change detection.** Each tick, which runs every 5 s to match the seal window, reads the telemetry lake's latest snapshot id. That query is cheap. The poller runs the series query only when the snapshot id has changed, and only over the trailing two buckets.
- **What gets pushed.** It pushes only the buckets that are new or changed. The last bucket is re-sent while it is still filling.
  - Each SSE event has the form `event: bucket` with `{t, value, min, max}`.
  - On reconnect, the client refetches the gap with the GET endpoint and does not rely on `Last-Event-ID`.
- **Failure.** When the lake is unreachable the stream sends `event: unavailable` and keeps retrying. The UI shows the telemetry-unavailable banner and resumes once the lake is back. Recording is never affected.
- **Threads.** Pollers run on virtual threads under `BackgroundTaskRegistry`. Queries go through `TelemetryQueryClient`, never through the shared catalog connection.

### Time navigation (UI)

- **Shared window.**
  - `useTimeWindow()` is a TanStack Store holding `{from, to, live}`, synced to the URL as `?from=…&to=…`. Without those params the page is live.
  - The flow map, the `/metrics` charts, and the trace and history lists all read from it.
- **Charts.**
  - The `/metrics` charts use TradingView `lightweight-charts` 5.x. The required TradingView attribution logo stays on. Recharts stays for the non-telemetry charts.
  - Mouse wheel zooms around the cursor, drag pans, and pinch zooms. The time axis relabels to suit the zoom level.
  - All `/metrics` charts share their visible range through `subscribeVisibleTimeRangeChange` and share the crosshair.
- **Live mode.**
  - The right edge is pinned to now, and pushed buckets are applied with `series.update()` without changing the zoom.
  - Scrolling back unpins the live edge; a "Live" button (`scrollToRealTime`) pins it again.
- **Step.**
  - The UI picks the step: about one point per 2 px of chart width, rounded up to 10s, 30s, 1m, 5m, 15m, 1h, 6h or 1d.
  - The server enforces a minimum of 10 s and a maximum of 2,000 points per request.
  - Zooming out is limited to metrics retention (90 days).
- **Aggregation.** Each bucket is aggregated at query time with `time_bucket`, so there are no rollup tables.
  - Counters are returned as a per-second rate.
  - Gauges are returned as average, min and max, so a spike survives zooming out.
  - Rollup tables would be added only if a 90-day query takes more than about 1 s at p95.
- **Lazy loading.**
  - When the view nears the edge of the loaded data, the UI fetches the adjacent chunk, one viewport wide, at the same step.
  - TanStack Query caches chunks per `(series, step, chunkStart)`, so panning back is instant. A zoom that changes the step uses new cache keys.
- **Gaps.** A bucket with no data is left empty and drawn as a gap, never as zero. That keeps a Collector outage visually distinct from zero traffic.
- **Flow map.**
  - In live mode it shows the last minute, from `/flow/stream`.
  - When the window is in the past it shows aggregated rates for the visible range, with no particles, under a banner: "Showing <from>–<to> · back to live".
- **Traces and history** filter to the visible window. An entry opens the trace waterfall.

## Failure handling and durability

| Failure | Recording | Telemetry | Handling |
|---|---|---|---|
| Collector down | unaffected | SDK span queue (2048) fills, then drops the oldest; metrics lose resolution only (cumulative) | Export failures logged (rate-limiting to once a minute is deferred to sub-project 2, the Collector; today the SDK exporter's own logging applies); Prometheus still complete |
| joxette-telemetry down or object store slow | unaffected | Collector queues to disk and retries 503s | Reads return 503; UI shows a "telemetry unavailable" banner, everything else works |
| Receiver crash | unaffected | Up to ~5s of acknowledged, unsealed data lost | Accepted and documented; the only real loss window |
| Joxette shutdown | n/a | In-flight spans at risk | `PekkoConfig.shutdown()` stops recorders, cancels replays, drains the write channel and runs Pekko coordinated shutdown (which ends compaction), then calls `TelemetryShutdownFlush.flush()` (`forceFlush()`, 5 s bound, failures logged at WARN) as its last step. The flush bean depends on the `SdkTracerProvider` and `PekkoConfig` depends on the flush bean, so the provider is closed only after the flush |
| Cardinality explosion | unaffected | Lake bloat | `MeterFilter` deny list plus the per-meter cap |

**Accepted trade-offs**

- **History is best-effort and eventually consistent.** A run that ends while the Collector is down *and* the SDK queue overflows loses its history entry. "Running now" and the last result still come from `CompactionStatus`, so the UI never misreports current state.
- **Node clocks stamp spans.** Cross-node ordering in the flow map is approximate, the same caveat as entity ordering.
- **The Quack query token is an admin credential**: Quack does not scope tokens. Mitigations:
  - it is stored only in the Joxette and telemetry Secrets;
  - the telemetry Service is ClusterIP-only;
  - a NetworkPolicy limits ingress to Joxette pods (`:9494`) and the Collector (`:4318`).

## Testing

| Layer | Approach |
|---|---|
| Observation model | `TestObservationRegistry` unit tests for names, tags and attributes of each pipeline and maintenance observation (`@ParameterizedTest` over span types) |
| Context propagation | `InMemorySpanExporter`: `joxette.write` on the drain VT has the batch's `joxette.batch` span as parent across `Channel<WriteBatch>`; a REST-triggered compaction is a child of the HTTP request span through the Pekko singleton |
| Cardinality guard | `MeterFilter` denies `entity_id`-tagged meters and enforces the cap |
| Prometheus compatibility | IT scrapes `/actuator/prometheus` and asserts every metric used by the four alerts exists; `promtool test rules` in CI |
| joxette-telemetry | In-JVM IT against `RustFSContainer`: export via the OTel SDK, then use Awaitility to poll over Quack until visible. Housekeeping IT: seeded old rows are removed, maintenance spans retained |
| End-to-end | Joxette → `otel/opentelemetry-collector-contrib` container → telemetry; trigger compaction, await the run with `traceId` in `/v1/compaction/history`; `otelcol validate` on the Collector config in CI |
| API contract | `SpringDocIT` regenerates `docs/openapi.json`; the operator `OpenApiContractTest` tracks the history shape change |
| Live push | `TelemetryLiveHub` unit tests: pollers are shared per key, a poller stops after its last subscriber leaves plus 30 s, no query runs while the snapshot id is unchanged, and `unavailable` is sent then recovered from. An IT subscribes over SSE and receives a bucket after an export |
| UI | Vitest for `useTimeWindow` (URL sync, live pin and unpin), step selection, chunk cache keys and the series, flow and trace hooks with a mocked API and SSE. Playwright smoke test: wheel zoom changes the step, panning loads the adjacent chunk, Live re-pins, and the unavailable banner shows |

## Rollout

Each step leaves `main` shippable and can be reverted on its own. Removal comes last.

0. **Spike** (half a day): the spike gate above. It decides the final shape of joxette-telemetry.
1. **Instrumentation (additive)**
   - Observations, context propagation, `MeterFilter`, OTLP export, shutdown flush.
   - `JoxetteMetrics` stays as is. Shrinking it to `PipelineGauges` happens in sub-project 5.
   - Behind `joxette.telemetry.otlp.enabled` (default `false`).
   - Nothing removed.
2. **joxette-telemetry and Collector**
   - The new module and Collector config.
   - docker-compose services, so a local run produces real data.
   - Optional logs pipeline (appender, Collector logs pipeline, logs retention), behind `joxette.telemetry.otlp.logs.enabled`.
3. **Read side and UI**
   - `TelemetryQueryClient`, `/v1/telemetry/*`.
   - `TelemetryLiveHub` and the SSE stream endpoints.
   - UI: shared time window, `lightweight-charts` `/metrics` charts with zoom and pan, trace waterfall, flow map on the stream.
   - Old paths remain alongside.
4. **Deploy**
   - Helm: Collector with PVC, telemetry StatefulSet, Secrets, NetworkPolicy.
   - Operator CRD fields.
5. **Cutover and removal**
   - OTLP on by default; history endpoints switch to telemetry.
   - Drop the three history tables via a `SchemaManager` migration.
   - Remove the remainder of `JoxetteMetrics`, `GET /v1/instances/live-metrics`, and the UI Prometheus text parsing.

**Known issue, separate from telemetry:** `pekko.conf` binds only `java.io.Serializable` (to Java serialization, which Pekko disables by default), and the command records aren't `Serializable`. In `pekko-management` mode a `TriggerCompaction` sent to a singleton on another node therefore probably fails to serialize today. Unverified; to be checked and fixed (e.g. Jackson CBOR serialization with a marker interface) independently of this work. The `traceparent` field is a plain `String`, so it doesn't add to the problem.

## Out of scope

- Collector horizontal scaling (a `loadbalancing` exporter tier).
- Backfilling old history rows.
- Recording Joxette's own traces as a cassette (Collector → Kafka → Joxette). This is a possible later experiment.
