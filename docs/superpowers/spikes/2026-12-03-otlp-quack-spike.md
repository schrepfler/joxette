# Spike: otlp_serve + quack_serve in one DuckDB process (2026-12-03)

Environment: DuckDB JDBC 2.0.1.0 (DuckDB v2.0.1), `otlp` from community, `quack` core extension, JDK 25, macOS.
Scripts: `docs/superpowers/spikes/otlp-quack/` (`TelemetrySpikeServer`, `SendSpans`, `QuackClient`).

## Answers
- **Q1 — both servers in one process:** YES. Both listen in one JVM (one `lsof` PID owns :4318 and :9494). Working forms (on a connection with `ducklake`, `otlp`, `quack` loaded and a DuckLake attached as `tlake`):
  - `SELECT * FROM otlp_serve('otlp:localhost:4318', disable_auth := true, catalog := 'tlake')`
  - `SELECT * FROM quack_serve('quack:localhost:9494', token := 'spike-token', disable_ssl := true)`
  - The brief's forms failed: `otlp_serve('http://0.0.0.0:4318', ...)` -> `Invalid OTLP listen URI, needs to start with 'otlp:' or 'otap:'`; host `0.0.0.0` -> `Only localhost is allowed as an OTLP hostname by default; set allow_other_hostname=true to override` (param exists on both `otlp_serve` and `quack_serve`). Without `disable_auth := true` (or `token := ...`) auth is presumably required; only the `disable_auth` form was tested. `transport :=` accepts `'http'` (default) or `'grpc'`.
  - After a failed statement, a JDBC `Statement` becomes closed ("Statement was closed"); use a fresh `Statement` per query.
  - `otlp_serve` returns one row per listener: `listen_uri, listen_url, auth_token, schema_name=main, logs_table=otlp_logs, traces_table=otlp_traces, metrics_gauge_table=otlp_metrics_gauge, metrics_sum_table=otlp_metrics_sum, metrics_histogram_table=otlp_metrics_histogram, metrics_exp_histogram_table=otlp_metrics_exp_histogram, catalog_name=tlake, transport=http`. Tables are created automatically in the target catalog (`create_tables` param).
- **Q2 — client attach syntax:** `ATTACH 'quack:localhost:9494' AS tel (TOKEN 'spike-token')` (after `INSTALL quack; LOAD quack`). The server is plain HTTP (`disable_ssl := true`) and the client needed no extra SSL option. The attached Quack catalog exposes the server's DuckLake as a nested catalog, so tables are addressed as `tel.tlake.main.otlp_traces` (NOT `tel.otlp_traces`: `Did you mean "tel.tlake.main.otlp_traces"?`). `information_schema.tables` with `table_catalog = 'tel'` lists them under schema `main`.
  - Raw remote query form also works with explicit auth: `FROM quack_query('quack:localhost:9494', $$ SELECT count(*) FROM tlake.otlp_traces $$, token := 'spike-token', disable_ssl := true)` -> `spans=2`. Without `token :=` it fails with `Could not find a Quack authentication token`.
- **Q3 — gRPC ingest:** WORKS. `otlp_serve('otlp:localhost:4317', transport := 'grpc', disable_auth := true, catalog := 'tlake')`, sent with `OtlpGrpcSpanExporter` to `http://localhost:4317`; both spans arrived with the correct parent/child link. One listener serves one transport (the HTTP and gRPC listeners are separate `otlp_serve` calls / URIs; running both at once was not tested). In the gRPC run the metrics exporter in `SendSpans` still targets HTTP :4318 (nothing listening), which logged `Exporter timed out` warnings; that is a spike-script artefact, not a gRPC failure. Also exists: `otap_serve` (Arrow, gRPC only, default port 4317).
- **Kill -9 within the seal window:** LOST. HTTP server started, `SendSpans http` completed (trace `0f6af8edd58666d7fc07ee7c266226b5`), `kill -9` issued right after (well under 2s); after restart on the same lake dir and a 7s wait, `SELECT count(*) FROM tlake.otlp_traces` over Quack = 0. Confirms the buffered-in-memory loss window. (The extension doc says accepted requests are buffered and group-committed; `otlp_flush(uri)` forces a seal and `otlp_stop()` commits before returning; params `seal_max_age_ms`, `seal_target_bytes` tune the window; not tuned here.)
- **Q4 — logs table:** `otlp_logs` IS created automatically (empty, no logs sent) alongside the other tables. Columns: `time_unix_nano TIMESTAMP, observed_time_unix_nano TIMESTAMP, trace_id VARCHAR, span_id VARCHAR, service_name VARCHAR, service_namespace VARCHAR, service_instance_id VARCHAR, severity_number INTEGER, severity_text VARCHAR, event_name VARCHAR, body VARCHAR, resource_attributes VARCHAR, scope_name VARCHAR, scope_version VARCHAR, scope_attributes VARCHAR, log_attributes VARCHAR, dropped_attributes_count INTEGER, flags INTEGER`.

## Observed schema
Tables in the lake (schema `main`): `otlp_traces`, `otlp_logs`, `otlp_metrics_gauge`, `otlp_metrics_sum`, `otlp_metrics_histogram`, `otlp_metrics_exp_histogram`.

`DESCRIBE tel.tlake.main.otlp_traces`:
```
start_time_unix_nano TIMESTAMP     duration_time_unix_nano BIGINT
trace_id VARCHAR                   span_id VARCHAR
parent_span_id VARCHAR             trace_state VARCHAR
service_name VARCHAR               service_namespace VARCHAR
service_instance_id VARCHAR        name VARCHAR
kind INTEGER                       status_code INTEGER
status_status_message VARCHAR      resource_attributes VARCHAR
scope_name VARCHAR                 scope_version VARCHAR
scope_attributes VARCHAR           span_attributes VARCHAR
events_json VARCHAR                links_json VARCHAR
dropped_attributes_count INTEGER   dropped_events_count INTEGER
dropped_links_count INTEGER        flags INTEGER
```
- `span_attributes` / `resource_attributes` / `scope_attributes` are plain `VARCHAR` holding JSON text (not MAP/VARIANT), e.g. `{"files_processed":120,"joxette.maintenance":"true"}`; ints stay JSON numbers. Query with `json_extract*` / `->>` casts.
- `trace_id`/`span_id`/`parent_span_id` are hex VARCHAR; root span has `parent_span_id` NULL; the `joxette.write` row's `parent_span_id` equals the `joxette.compaction` row's `span_id` (verified, both HTTP and gRPC).
- `service.name`, `service.namespace`, `service.instance.id` resource attributes are promoted into `service_name`, `service_namespace`, `service_instance_id` columns (`promote_resource_attributes` / `promote_scope_attributes` params exist for more).
- `otlp_metrics_sum` columns: `time_unix_nano, start_time_unix_nano, name, description, unit, int_value, double_value, service_name, service_namespace, service_instance_id, resource_attributes, scope_name, scope_version, scope_attributes, metric_attributes, flags, exemplars_json, aggregation_temporality, is_monotonic`. The one counter add (5) appeared as two rows (periodic export + forced flush export, both cumulative value 5), so metric consumers must tolerate repeated cumulative points.
- Other server-side functions: `otlp_flush(uri)`, `otlp_stop([uri])`, `otlp_server_list()`, `otlp_seal_list()`; Quack: `quack_server_list()`, `quack_stop(uri)`.

## Decision for sub-project 2
Single process as designed: otlp_serve and quack_serve coexist in one DuckDB process and spans are queryable remotely over Quack; note the kill -9 loss window (call `otlp_flush`/`otlp_stop` on graceful shutdown) and the `tel.<lake>.main.<table>` addressing.
