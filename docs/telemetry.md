# Telemetry pipeline runbook

## What runs where

```
Joxette --OTLP/HTTP--> OTel Collector (:4318) --OTLP/HTTP + bearer token--> joxette-telemetry
                                                   :4318 ingest   :9494 Quack (reads)   :9464 admin
                                                              |
                                              DuckLake "tlake": catalog file + s3://.../lake/
```

- Joxette exports only when `joxette.telemetry.otlp.enabled=true`; recording never depends on the pipeline.
- The Collector tail-samples traces, filters logs and keeps a file-backed retry queue.
- `joxette-telemetry` is a plain-Java service (no Spring). It receives OTLP, stores it in its own DuckLake and serves reads over Quack. `:9464` serves `/health` and Prometheus `/metrics`.

## Run locally

```bash
# 1. Build the image (JDK 25)
mvn -pl joxette-telemetry spring-boot:build-image
# 2a. Infra + telemetry
docker compose --profile telemetry up
# 2b. Or the full stack with Joxette exporting to the Collector
JOXETTE_TELEMETRY_OTLP_ENABLED=true docker compose -f docker-compose.app.yml --profile telemetry up
```

A plain `docker compose up` does not start the telemetry services. Set `JOXETTE_TELEMETRY_OTLP_LOGS_ENABLED=true` to also export logs. Tokens default to `local-ingest-token-0001` / `local-query-token-00001`; override with `TELEMETRY_INGEST_TOKEN` / `TELEMETRY_QUERY_TOKEN`.

## joxette-telemetry configuration

| Variable | Default | Required |
|---|---|---|
| `TELEMETRY_CATALOG_PATH` | - | yes |
| `TELEMETRY_DATA_PATH` | - | yes (e.g. `s3://joxette-telemetry/lake/`) |
| `TELEMETRY_INGEST_TOKEN` | - | yes (min 16 chars) |
| `TELEMETRY_QUERY_TOKEN` | - | yes (min 16 chars) |
| `TELEMETRY_OTLP_LISTEN` | `otlp:0.0.0.0:4318` | no |
| `TELEMETRY_QUACK_LISTEN` | `quack:0.0.0.0:9494` | no |
| `TELEMETRY_ADMIN_PORT` | `9464` | no |
| `TELEMETRY_RETENTION_SPANS_DAYS` | `30` | no |
| `TELEMETRY_RETENTION_METRICS_DAYS` | `90` | no |
| `TELEMETRY_RETENTION_MAINTENANCE_DAYS` | `365` | no |
| `TELEMETRY_RETENTION_LOGS_DAYS` | `14` | no |
| `TELEMETRY_HOUSEKEEPING_INTERVAL_MINUTES` | `60` | no |
| `TELEMETRY_EXTENSION_DIRECTORY` | unset | no |
| `TELEMETRY_S3_ENDPOINT` | unset | no (enables S3; then access and secret key are required) |
| `TELEMETRY_S3_ACCESS_KEY` / `TELEMETRY_S3_SECRET_KEY` | - | only with `TELEMETRY_S3_ENDPOINT` |
| `TELEMETRY_S3_REGION` | `us-east-1` | no |

## Querying from a local DuckDB

Write the SQL to a file and run it with `-f`. Do not pass it through `duckdb -c`.

`query.sql`:

```sql
INSTALL quack; LOAD quack;
ATTACH 'quack:localhost:9494' AS tel (TOKEN 'local-query-token-00001');
SELECT name, count(*) FROM tel.tlake.main.otlp_traces GROUP BY ALL ORDER BY 2 DESC;
```

```bash
duckdb -f query.sql
```

Tables: `otlp_traces`, `otlp_logs`, `otlp_metrics_gauge`, `otlp_metrics_sum`, `otlp_metrics_histogram`, `otlp_metrics_exp_histogram`. Time columns are UTC `TIMESTAMP`: `start_time_unix_nano` for traces, `time_unix_nano` for metrics and logs.

## Retention and housekeeping

Defaults: ordinary spans 30 days, metrics 90 days, spans with `joxette.maintenance=true` 365 days, logs 14 days. Each housekeeping run (every 60 minutes by default) applies per-table retention, then lake upkeep: `ducklake_merge_adjacent_files`, `ducklake_expire_snapshots` (older than 1 day), `ducklake_cleanup_old_files`.

## Collector

Config: [`deploy/otel-collector/collector.yaml`](../deploy/otel-collector/collector.yaml).

- Trace tail sampling (10 s decision wait) keeps a trace if any policy matches: `joxette.maintenance=true`, status ERROR, latency over 2000 ms, or a 5% probabilistic baseline.
- Logs: records below WARN with no trace context are dropped; WARN and above, and anything carrying a trace id, are kept.
- Export: OTLP/HTTP with `Authorization: Bearer <ingest token>`, a file-backed queue (5000 entries) and unlimited retry.
- Health check on `:13133`.

## Read side (Joxette → telemetry)

Joxette reads the lake over Quack from its own in-memory DuckDB (`TelemetryQueryClient`), never through the recording catalog connection.

The Joxette↔telemetry Quack link is plaintext (the client attaches with `DISABLE_SSL`, because `joxette-telemetry` serves Quack without TLS), so the query token travels in cleartext on the pod network; it relies on the ClusterIP and the NetworkPolicy.

| Property | Default | Compose env |
|---|---|---|
| `joxette.telemetry.query.enabled` | `false` | `JOXETTE_TELEMETRY_QUERY_ENABLED` |
| `joxette.telemetry.query.endpoint` | `localhost:9494` | `JOXETTE_TELEMETRY_QUERY_ENDPOINT` (compose sets `joxette-telemetry:9494`) |
| `joxette.telemetry.query.token` | empty | `JOXETTE_TELEMETRY_QUERY_TOKEN`, filled from host `TELEMETRY_QUERY_TOKEN` (default `local-query-token-00001`, the same as the server's) |
| `joxette.telemetry.query.timeout` | `5s` | — |

```bash
JOXETTE_TELEMETRY_OTLP_ENABLED=true JOXETTE_TELEMETRY_QUERY_ENABLED=true \
  docker compose -f docker-compose.app.yml --profile telemetry up
curl -s "localhost:8080/v1/telemetry/metrics/series?name=joxette.messages.written&step=10&from=$(date -u -v-15M +%FT%TZ)&to=$(date -u +%FT%TZ)"
curl -N localhost:8080/v1/telemetry/flow/stream
```

- Endpoints: `GET /v1/telemetry/metrics/series` (optional `agg=sum|avg|max`, gauges only), `/traces`, `/traces/{traceId}`, `/flow`; SSE `/metrics/stream`, `/flow/stream`. Disabled or unreachable gives 503 `ERR_UPSTREAM_UNAVAILABLE`; streams send `event: unavailable` and later `event: available`.
- Query client: one query runs at a time per Quack attachment, because concurrent queries on duplicates of one attachment abort each other ("superseded by a new query"). A query that times out while *running*, or fails with an SQL or I/O error, drops its attachment and the next query re-attaches. The 503 detail says "running", "attach" or "queued". "queued" means only that the query waited on the current attachment's query lock behind another query; a timeout while waiting for the attach lock or performing the attach ("attach") is a normal outage. A queued timeout is not reported as an outage by a live poller at first: it skips that tick (heartbeat only), and after 3 consecutive skips (15 s at the 5 s tick) the poller sends `unavailable`, then `available` once a tick succeeds.
- `/metrics/stream` is multiplexed: repeat `series=<name>|<tags>|<step>` or `series=<name>|<tags>|<step>|<agg>` (`agg` = `sum`, `avg` (default) or `max`, gauges only; exactly 3 or 4 parts; URL-encoded, 1–32 per connection), e.g. `curl -N "localhost:8080/v1/telemetry/metrics/stream?series=joxette.consumer.lag%7C%7C10&series=joxette.messages.written%7Ctopic%3Dorders%7C10"`. Each `bucket` event is `{series, t, value, min, max}` with `series` echoing the request value.
- SSE delivery: every connection writes through `SseEventWriter`, a bounded queue of 256 events drained by its own virtual thread. A client that falls 256 events behind, or a failed write, closes that connection only; other clients are unaffected. Heartbeats go out at most every 2 s per connection. `unavailable` is sent once per outage on a connection (again after a later failure), when the first series fails, and `available` only once all failed series have recovered.
- Window limits: `/flow` accepts at most 24 hours and `/traces` at most 7 days between `from` and `to`; a longer window is 400 `ERR_VALIDATION`. Unparseable `from`/`to`/`step`/`limit` is 400 `ERR_TYPE_MISMATCH`; out-of-range values are 400 `ERR_VALIDATION`.
- Series limits: step ≥ 10 s, step ≤ 86400 s (1 day) and ≤ 2000 points. Anything else, including unparseable or overflowing `from`/`to`, is 400 (not clamped).
- Series values: counters are per-second rates, computed time-weighted per series (`sum(delta)/sum(elapsed)`) and then summed across matching series. A bucket that contains a first point (or a counter reset) reports records divided by the larger of the step and the elapsed time (Micrometer starts each meter's clock at creation, so this avoids a spike). The step floor is capped at the wall-clock time already elapsed in the bucket, so a still-filling bucket shows its true rate and closed buckets are unchanged; a first point counts only if the series started within 60 s before `from`, otherwise it is only the baseline. After a reset, elapsed time is measured from the counter's new start time, so the live tail and history agree even after downtime. Zero elapsed gives null. Duplicate cumulative points are dropped and resets handled. Gauges are avg/min/max per series (instance plus attributes) within the bucket, then combined across matching series by the optional `agg` parameter: `sum`, `avg` (default) or `max`, applied to each of value, min and max. Use `sum` for totals (consumer lag, write-channel depth) and `avg` for latencies. Because the agg also combines min and max, a multi-series `avg` chart's min/max are averages of per-series extremes; use `agg=max` for the true peak. `sum` adds only the series present in a bucket, so it dips while a node is down. A blank `agg` query parameter means `avg`; an empty fourth part in a stream key is a 400. `agg` applies only to gauges: counters always sum per-series rates and histograms stay the pooled mean, and the parameter is accepted for every kind. An invalid value is 400 `ERR_VALIDATION`. Empty buckets are `null`.
- Live streams: one poller per (name, tags, step, agg) per node, plus one flow poller. Every 5 s each poller reads `max(snapshot_id)` of the lake (one query per poller) and runs the series or flow query only when it changed, or after an outage; stopped 30 s after the last subscriber leaves.
- Flow edges come from `joxette.write` spans (`topic`, `tables`) over at least the last 15 minutes (spans are tail-sampled); rates come from the `joxette.messages.written` counter.
- Quack does not accept bound JDBC parameters or READ_ONLY attachments: parameters are bound as `SET VARIABLE` + `getvariable()`, and the client accepts only SELECT/WITH.

## Known limits

- Read-side throughput is bounded by serialised reads per node (one query at a time per attachment): an estimate of roughly 60–120 distinct live series keys per node before queued queries hit the 5 s timeout (assuming ~15–25 ms per query over Quack and 3 queries per key per tick). GET requests share the same lane, so a single slow request delays all live pollers. Sharing the snapshot read and pooling attachments are possible later improvements.
- Up to about 5 s of acknowledged data can be lost if the receiver is killed with `kill -9`, or if it is stopped with SIGKILL before its grace period ends. Graceful shutdown stops ingest and commits buffered data first, before waiting (at most 5 s) for housekeeping, so SIGTERM loses nothing as long as the platform allows about 30 s: compose sets `stop_grace_period: 30s`, and Kubernetes needs `terminationGracePeriodSeconds: 30` or more.
- Quack (beta) runs as a native extension inside the Joxette JVM, so a native crash there takes recording down with it.
- `INSTALL quack` downloads the extension, so a fresh attach needs network access to the DuckDB extension repository. Air-gapped deployments will see 503 until the extension is pre-installed (sub-project 4).
- The Quack token is an admin credential. Do not expose `:9494` beyond trusted networks.
- The Collector must run as a single replica, because tail sampling needs all spans of a trace on one instance.
- In compose the Collector runs as `user: "0:0"`: the image is scratch-based and non-root, and a fresh named volume is root-owned, so the queue directory would otherwise not be writable. It has no healthcheck (no shell or curl in the image).
- `joxette-telemetry` has no compose healthcheck: the Paketo tiny run image has no shell, bash or curl. The Collector waits only for `service_started` and its file-backed queue retries until the store is up. Check `curl -sf localhost:9464/health` from the host. (Kubernetes probes use HTTP and need no shell.)
