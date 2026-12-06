# OTel Telemetry Read Side (Sub-project 3a) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Give Joxette a read path into the telemetry lake: a `TelemetryQueryClient` over Quack, `GET /v1/telemetry/*` endpoints for metric series, traces and the flow map, and a `TelemetryLiveHub` that pushes the live edge over SSE. The UI work is in the companion plan, `2026-12-05-otel-telemetry-ui.md` (3b).

**Architecture:**
- **Client.** `TelemetryQueryClient` owns its own in-memory DuckDB. It runs `INSTALL quack; LOAD quack; ATTACH 'quack:<endpoint>' AS tel (TOKEN …)` lazily on first use and runs every query on a fresh `duplicate()` of that connection.
  - Parameters are bound by prepared `SET VARIABLE jx_<name> = ?` statements, and the SQL reads them with `getvariable('jx_<name>')`. JDBC `?` placeholders do not work against a Quack-attached catalog (verified below).
  - Each query runs on a virtual thread and is abandoned after the timeout (5 s).
  - Any failure becomes `UpstreamUnavailableException`, and the attachment is dropped so the next call re-attaches.
  - The client never sees the shared catalog `Connection` or its `synchronized(duckDB)` monitor.
- **SQL.** `TelemetrySql` builds every query as a `SqlQuery(sql, params)`. Its table prefix is injectable: `tel.tlake.main` in production, `main` in unit tests, which run against a local in-memory DuckDB with tables that have the exact otlp column layout.
- **Queries.** `TelemetryQueryService` turns rows into DTOs.
  - Metric series: counters become a per-second rate. Repeated cumulative points are deduplicated, and resets are detected by a value drop or a changed `start_time_unix_nano`.
  - Gauges become avg/min/max. Histograms become the mean (Δsum / Δcount).
  - Empty buckets are returned as `value: null` gaps.
  - It also builds span trees, root-span lists and the flow graph.
- **Live push.** `TelemetryLiveHub` keeps one poller per `LiveKey`, shared by every subscriber of that key. Each tick:
  - reads `max(snapshot_id)` of the telemetry lake;
  - queries only when the snapshot changed, and then only the trailing two buckets (series) or the last minute (flow);
  - pushes only new or changed buckets, or a changed graph.
  - It sends `unavailable` once when the lake fails and `available` on recovery.
  - Pollers run on virtual threads from `BackgroundTaskRegistry` through an injectable `TickScheduler`, with an injectable `Clock`.
- **One multiplexed metrics stream.** `GET /v1/telemetry/metrics/stream` takes a repeated `series` parameter (1–32 values, each `<name>|<tags>|<step>`), so one SSE connection serves every chart on a page.
  - `MultiplexedStream` subscribes the connection to one hub key per value. Poller sharing in the hub is unchanged.
  - It tags each `bucket` event with the value exactly as the client sent it: `{series, t, value, min, max}`.
  - It folds the per-key `unavailable`/`available` signals into connection-wide ones, and throttles heartbeats.
  - On disconnect it unsubscribes from all keys. The flow stream stays a single-key stream.
- **Flow edges.** To give the flow map its topic → table edges, the `joxette.write` span gains one span-only attribute, `tables`.

**Tech Stack:** Java 25, Spring Boot 4.2 (Spring MVC, `SseEmitter`), DuckDB JDBC 2.0.1.0 (`quack` core extension), Jackson 3 (`tools.jackson`), springdoc, JUnit 5, AssertJ, Mockito, Awaitility, Testcontainers (Kafka), OTel SDK and the OTLP exporter (test scope, already on the classpath through `spring-boot-starter-opentelemetry`), and `joxette-telemetry`'s `TelemetryServer` (test scope).

## Global Constraints

- **Spec:** `docs/superpowers/specs/2026-12-03-otel-telemetry-design.md`, sections "Read side in Joxette", "Live push", "Failure handling and durability", the Testing rows "Live push" and "API contract", and Rollout item 3. Spike: `docs/superpowers/spikes/2026-12-03-otlp-quack-spike.md`.
- **Old paths remain alongside.** `GET /v1/compaction/history`, `/v1/compaction/retention-history`, `/v1/compaction/reconciliation-history`, `GET /v1/instances/live-metrics` and `/actuator/prometheus` are not touched here. The history endpoints switch to telemetry in sub-project 5.
- **Isolation:** recording never depends on telemetry. `TelemetryQueryClient` uses its own in-memory DuckDB and never the shared catalog connection or its `synchronized(duckDB)` monitor. Telemetry being down never fails startup.
- **Timeout:** 5 s per query, attach included (`joxette.telemetry.query.timeout`, default `5s`). Any failure is `UpstreamUnavailableException`, which renders as a 503 ProblemDetail with `errorCode` `ERR_UPSTREAM_UNAVAILABLE`.
- **Read-only:** `SqlQuery` accepts only statements that start with `SELECT` or `WITH`. Verified: Quack rejects `ATTACH … (READ_ONLY)` (`READ_ONLY is not currently supported for Quack databases`), so the client enforces it.
- **Parameters:** verified against DuckDB 2.0.1 + Quack:
  - JDBC `?` placeholders in a query over `tel.*` fail with `Values were not provided for the following parameters`.
  - Prepared `SET VARIABLE jx_x = ?` plus `getvariable('jx_x')` works.
  - Variables are per connection, and each `duplicate()` gets its own.
  - All user input is bound this way. The only values ever formatted into SQL text are validated integers (`LIMIT`), the configured token and endpoint (at attach), and the fixed table prefix.
- **Spike facts used verbatim:**
  - `ATTACH 'quack:<host>:<port>' AS tel (TOKEN '<token>')`.
  - Tables are addressed as `tel.tlake.main.<table>`.
  - Attribute columns are JSON text in VARCHAR.
  - Time columns are UTC `TIMESTAMP`: `start_time_unix_nano` (traces) and `time_unix_nano` (metrics).
  - `duration_time_unix_nano` is BIGINT nanoseconds.
  - The root span has `parent_span_id` NULL.
  - Metric consumers must tolerate repeated cumulative points.
- **Snapshot id:** `SELECT max(snapshot_id) FROM tel.tlake.snapshots()`. Verified: `ducklake_current_snapshot('tel.tlake')` fails with `Failed to find attached database "tel.tlake"` because Quack nests the lake catalog.
- **Series limits:**
  - minimum step 10 s, maximum 2000 points per request;
  - both are enforced with **400 `ERR_VALIDATION`, not clamped**, because the UI caches chunks by `(series, step, chunkStart)` and a silent clamp would break that contract;
  - `from` is floored and `to` is ceiled to multiples of `step` since the epoch, and the response carries the aligned values.
- **Live hub:** tick every 5 s; a poller stops 30 s after its last subscriber leaves; queries run only when the snapshot id changed, over the trailing two buckets (series) or the last 1 minute (flow); only new or changed buckets are pushed; `unavailable` is sent once per outage and `available` on recovery; a quiet tick sends an SSE comment heartbeat.
- **Metrics stream request:**
  - `GET /v1/telemetry/metrics/stream?series=<v>&series=<v>…`, with 1–**32** values per connection; anything else is 400 `ERR_VALIDATION`.
  - Each value is `<name>|<tags>|<step>`, URL-encoded as a query value:
    - `name` matches `[A-Za-z0-9_.-]{1,200}`;
    - `tags` is the series `tags` format `k=v,k2=v2`, or empty;
    - `step` is integer seconds, at least 10.
    - Example: `joxette.consumer.lag||10`.
  - Splitting on `|` must give exactly 3 parts; tag values may not contain `,`, `=` or `|`.
  - Exact duplicate values are subscribed once.
  - The controller reads the values with `HttpServletRequest.getParameterValues("series")`, because Spring's `List<String>` binding splits a single value on commas.
- **SSE events:**
  - `event: bucket`, data `{series, t, value, min, max}` on the metrics stream, where `series` is the request value verbatim;
  - `event: flow`, data FlowGraph;
  - `event: unavailable`, data `{"detail": …}`, and `event: available`, data `{}`: on the metrics stream these are connection-wide. `unavailable` is sent when the first key fails, and `available` once every failed key has recovered;
  - `:heartbeat` comment, at most one per 2 s per metrics connection.
  - Clients refetch gaps with the GET endpoint on reconnect and never rely on `Last-Event-ID`.
- **Errors:** RFC 7807 typed exceptions (`ValidationException`, `ResourceNotFoundException`, `UpstreamUnavailableException`) thrown from request parsing or services and rendered by `GlobalExceptionHandler`. No controller-level catch/translate.
- **Build:** `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn …`. There is no `mvnw`.
  - Unit tests are `*Test`, run by Surefire.
  - Integration tests are `*IT`, run by Failsafe in `mvn verify`, or individually with `-Dtest=<Name>IT` as the repo's other plans do.
  - `joxette-service` now has a test-scoped dependency on `joxette-telemetry`, so single-module runs need `-pl joxette-service -am`.
- **Tests:** Awaitility (`await().atMost(...).untilAsserted(...)`), never `Thread.sleep`, before an assertion. Prefer `@ParameterizedTest` for table-driven cases.
- **Commits:** every commit message ends with exactly these two lines:
  ```
  Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
  Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4
  ```
  - Never commit `claude-session.txt` or `claude_session.txt`; stage files by explicit path only.
  - Do not push.
- **DuckDB CLI:** never `duckdb -c` with `$$`; write SQL to a file and use `duckdb -f`.

---

## File Structure

```
joxette-telemetry/pom.xml                                      (modify: repackaged jar gets classifier "exec"; main jar stays plain)
joxette-service/pom.xml                                        (modify: test-scoped dependency on joxette-telemetry)
joxette-service/src/main/resources/application.yml             (modify: joxette.telemetry.query.*)
docker-compose.app.yml                                         (modify: JOXETTE_TELEMETRY_QUERY_* env)
joxette-service/src/main/java/com/joxette/config/JoxetteProperties.java       (modify: Telemetry{Otlp, Query})
joxette-service/src/main/java/com/joxette/api/error/UpstreamUnavailableException.java (modify: telemetry factories)
joxette-service/src/main/java/com/joxette/api/error/ResourceNotFoundException.java    (modify: trace factory)
joxette-service/src/main/java/com/joxette/telemetry/PipelineObservations.java (modify: TABLES + tables(...))
joxette-service/src/main/java/com/joxette/recording/DuckLakeWriteChannel.java (modify: tables attribute on joxette.write)
joxette-service/src/main/java/com/joxette/telemetry/read/
  SqlQuery.java                 read-only SQL + named params
  ResultSetMapper.java          row mapping callback
  TelemetryQueryExecutor.java   query(SqlQuery, mapper) contract (client and local test lake)
  SqlVariables.java             SET VARIABLE binding and getvariable() references
  TelemetryQueryClient.java     own in-memory DuckDB, Quack attach, timeout, 503 mapping
  TelemetrySql.java             every telemetry query, table prefix injectable
  TelemetryRequests.java        request validation (trace id, window, limit, span name)
  MetricKind.java               COUNTER | GAUGE | HISTOGRAM
  MetricSeriesQuery.java        validated, step-aligned series request
  SeriesBucket.java             {t, value, min, max}
  MetricSeries.java             series response
  SpanNode.java, TraceView.java, TraceSummary.java
  FlowNode.java, FlowEdge.java, FlowGraph.java
  TelemetryMetricNames.java     metric names the flow map reads
  LiveQueries.java              snapshotId / seriesTail / flow
  TelemetryQueryService.java    rows → DTOs; implements LiveQueries
  LiveKey.java                  Series(name, tags, step) | Flow
  LiveEvent.java                Bucket | Flow | Unavailable | Available | Heartbeat
  LiveSubscriber.java, LiveSubscription.java
  TickScheduler.java            injectable periodic tick
  VirtualThreadTickScheduler.java  BackgroundTaskRegistry-backed TickScheduler
  TelemetryLiveHub.java         shared pollers, change detection, unavailable/available
  SeriesStreamRequest.java      `series=<name>|<tags>|<step>` parsing (1–32 per connection)
  SeriesBucketEvent.java        {series, t, value, min, max}
  MultiplexedStream.java        one SSE connection ⇄ N hub keys; connection-wide unavailable/available
  SseLiveSubscriber.java        LiveEvent → SseEmitter (flow stream)
  TelemetryController.java      /v1/telemetry/* GET + SSE
  TelemetryReadConfig.java      beans
joxette-service/src/test/java/com/joxette/telemetry/read/
  support/TelemetryTestServer.java  real TelemetryServer in-JVM + OTel SDK providers
  support/LocalTelemetryLake.java   local in-memory DuckDB with otlp-shaped tables (TelemetryQueryExecutor)
  SqlVariablesTest.java, TelemetryQueryPropertiesTest.java, TelemetryQueryClientIT.java
  MetricSeriesQueryTest.java, TelemetryQueryServiceSeriesTest.java, TelemetryQueryServiceTraceFlowTest.java
  TelemetryControllerTest.java, TelemetryLiveHubTest.java, VirtualThreadTickSchedulerTest.java
  SeriesStreamRequestTest.java, MultiplexedStreamTest.java
joxette-service/src/test/java/com/joxette/telemetry/PipelineObservationsTest.java (modify)
joxette-service/src/test/java/com/joxette/it/TelemetryReadSideIT.java
docs/openapi.json                                              (regenerated by SpringDocIT)
docs/telemetry.md, CLAUDE.md                                   (modify: read side)
```

**IT strategy (decision):** `joxette-service` depends on the `joxette-telemetry` main artifact with `test` scope and starts the real `TelemetryServer` in-JVM. The joxette-telemetry *test* helpers (`FreePorts`, `TelemetryClient`) are not reused: they live in its test sources, and publishing a test-jar for two tiny helpers is not worth it. Today the module's repackaged boot jar replaces its main jar (classes under `BOOT-INF/`), which is why its own failsafe config points at `target/classes`. Task 1 gives the repackaged jar the classifier `exec`, so the main jar is plain and consumable.

---

### Task 1: `TelemetryQueryClient`, config and compose wiring

**Files:**
- Modify: `joxette-telemetry/pom.xml`, `joxette-service/pom.xml`, `joxette-service/src/main/resources/application.yml`, `docker-compose.app.yml`
- Modify: `joxette-service/src/main/java/com/joxette/config/JoxetteProperties.java`
- Modify: `joxette-service/src/main/java/com/joxette/api/error/UpstreamUnavailableException.java`
- Create: `joxette-service/src/main/java/com/joxette/telemetry/read/SqlQuery.java`, `ResultSetMapper.java`, `TelemetryQueryExecutor.java`, `SqlVariables.java`, `TelemetryQueryClient.java`
- Create (test support): `joxette-service/src/test/java/com/joxette/telemetry/read/support/TelemetryTestServer.java`
- Test: `joxette-service/src/test/java/com/joxette/telemetry/read/SqlVariablesTest.java`, `TelemetryQueryPropertiesTest.java`, `TelemetryQueryClientIT.java`

**Interfaces:**
- Consumes: `com.joxette.telemetry.server.TelemetryServer.start(TelemetrySettings)`, `TelemetrySettings.fromEnv(Map)`, `TelemetryServer.flush()`, `TelemetryServer.close()` (joxette-telemetry, test scope).
- Produces:
  - `JoxetteProperties.getTelemetry().getQuery()` → `isEnabled()`, `getEndpoint()`, `getToken()`, `getTimeout()`; `getTelemetry().getOtlp()` → `isEnabled()`, `getEndpoint()`, `getLogs().isEnabled()`.
  - `UpstreamUnavailableException.telemetry(String detail, Throwable cause)`, `UpstreamUnavailableException.telemetryDisabled()`.
  - `public record SqlQuery(String sql, Map<String,Object> params)` (rejects non-`SELECT`/`WITH`).
  - `@FunctionalInterface public interface ResultSetMapper<T> { T map(ResultSet rs) throws SQLException; }`
  - `public interface TelemetryQueryExecutor { <T> T query(SqlQuery query, ResultSetMapper<T> mapper); }`
  - `public final class SqlVariables { static String ref(String name); static void bind(Connection, Map<String,?>) throws SQLException; }`
  - `public final class TelemetryQueryClient implements TelemetryQueryExecutor, AutoCloseable` with `record Settings(boolean enabled, String endpoint, String token, Duration timeout)`, `static Settings.from(JoxetteProperties.Telemetry.Query)`, `public static final String ALIAS = "tel"`.
  - Test support: `TelemetryTestServer.start(Path)`, `startServer()`, `stopServer()`, `quackEndpoint()`, `flush()`, `meterProvider(String instanceId)`, `tracerProvider(String instanceId)`, `forceFlush(SdkMeterProvider)`, `INGEST_TOKEN`, `QUERY_TOKEN`.

- [ ] **Step 1: Make joxette-telemetry's main jar plain.** In `joxette-telemetry/pom.xml`, replace the `spring-boot-maven-plugin` block with:

```xml
            <plugin>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-maven-plugin</artifactId>
                <configuration>
                    <mainClass>com.joxette.telemetry.server.TelemetryMain</mainClass>
                    <!-- Keep the plain jar as the main artifact (joxette-service uses it in tests);
                         the runnable boot jar is <name>-exec.jar and build-image uses it. -->
                    <classifier>exec</classifier>
                </configuration>
                <executions>
                    <execution>
                        <goals><goal>repackage</goal></goals>
                    </execution>
                </executions>
            </plugin>
```

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-telemetry -DskipTests package && unzip -l joxette-telemetry/target/joxette-telemetry-0.1.0-SNAPSHOT.jar | grep -c 'com/joxette/telemetry/server/TelemetryServer.class' && ls joxette-telemetry/target/joxette-telemetry-0.1.0-SNAPSHOT-exec.jar`
Expected: `1`, and the `-exec.jar` path is printed. The class sits at the jar root, not under `BOOT-INF/`.

- [ ] **Step 2: Add the test dependency.** In `joxette-service/pom.xml`, directly after the `opentelemetry-sdk-testing` dependency, add:

```xml
        <!-- In-JVM telemetry lake (TelemetryServer) for the read-side ITs -->
        <dependency>
            <groupId>com.joxette</groupId>
            <artifactId>joxette-telemetry</artifactId>
            <version>${project.version}</version>
            <scope>test</scope>
        </dependency>
```

- [ ] **Step 3: Write the failing tests.**

`joxette-service/src/test/java/com/joxette/telemetry/read/SqlVariablesTest.java`:
```java
package com.joxette.telemetry.read;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Instant;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SqlVariablesTest {

    Connection conn;

    @BeforeEach
    void open() throws Exception {
        conn = DriverManager.getConnection("jdbc:duckdb:");
    }

    @AfterEach
    void close() throws Exception {
        conn.close();
    }

    static Stream<Arguments> values() {
        return Stream.of(
                Arguments.of("orders'; DROP TABLE t; --", "orders'; DROP TABLE t; --", "VARCHAR"),
                Arguments.of(42L, "42", "BIGINT"),
                Arguments.of(7, "7", "BIGINT"),
                Arguments.of(2.5d, "2.5", "DOUBLE"),
                Arguments.of(true, "true", "BOOLEAN"),
                Arguments.of(Instant.parse("2026-12-05T10:00:00.123456Z"), "2026-12-05 10:00:00.123456", "TIMESTAMP"));
    }

    @ParameterizedTest
    @MethodSource("values")
    void bindsEachSupportedTypeAsATypedVariable(Object value, String expectedText, String expectedType) throws Exception {
        SqlVariables.bind(conn, Map.of("v", value));

        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT CAST(" + SqlVariables.ref("v") + " AS VARCHAR), typeof(" + SqlVariables.ref("v") + ")")) {
            rs.next();
            assertThat(rs.getString(1)).isEqualTo(expectedText);
            assertThat(rs.getString(2)).isEqualTo(expectedType);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"Bad", "1x", "x;y", "x'y", ""})
    void rejectsInvalidVariableNames(String name) {
        assertThatThrownBy(() -> SqlVariables.ref(name)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsUnsupportedTypes() {
        assertThatThrownBy(() -> SqlVariables.bind(conn, Map.of("v", new Object())))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"DROP TABLE x", "INSERT INTO t VALUES (1)", "ATTACH 'x' AS y", "  delete from t"})
    void sqlQueryRejectsNonSelectStatements(String sql) {
        assertThatThrownBy(() -> new SqlQuery(sql, Map.of())).isInstanceOf(IllegalArgumentException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"SELECT 1", "  with x AS (SELECT 1) SELECT * FROM x", "select 1"})
    void sqlQueryAcceptsSelectAndWith(String sql) {
        assertThat(new SqlQuery(sql, Map.of()).sql()).isEqualTo(sql);
    }
}
```

`joxette-service/src/test/java/com/joxette/telemetry/read/TelemetryQueryPropertiesTest.java`:
```java
package com.joxette.telemetry.read;

import com.joxette.config.JoxetteProperties;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class TelemetryQueryPropertiesTest {

    @Test
    void defaultsAreOffWithAFiveSecondTimeout() {
        JoxetteProperties.Telemetry.Query q = new JoxetteProperties().getTelemetry().getQuery();

        assertThat(q.isEnabled()).isFalse();
        assertThat(q.getEndpoint()).isEqualTo("localhost:9494");
        assertThat(q.getToken()).isEmpty();
        assertThat(q.getTimeout()).isEqualTo(Duration.ofSeconds(5));
    }

    @Test
    void bindsQueryAndOtlpProperties() {
        JoxetteProperties p = new Binder(new MapConfigurationPropertySource(Map.of(
                "joxette.telemetry.query.enabled", "true",
                "joxette.telemetry.query.endpoint", "joxette-telemetry:9494",
                "joxette.telemetry.query.token", "local-query-token-00001",
                "joxette.telemetry.query.timeout", "2s",
                "joxette.telemetry.otlp.enabled", "true",
                "joxette.telemetry.otlp.logs.enabled", "true")))
                .bind("joxette", JoxetteProperties.class).get();

        assertThat(p.getTelemetry().getQuery().isEnabled()).isTrue();
        assertThat(p.getTelemetry().getQuery().getEndpoint()).isEqualTo("joxette-telemetry:9494");
        assertThat(p.getTelemetry().getQuery().getToken()).isEqualTo("local-query-token-00001");
        assertThat(p.getTelemetry().getQuery().getTimeout()).isEqualTo(Duration.ofSeconds(2));
        assertThat(p.getTelemetry().getOtlp().isEnabled()).isTrue();
        assertThat(p.getTelemetry().getOtlp().getLogs().isEnabled()).isTrue();
        assertThat(TelemetryQueryClient.Settings.from(p.getTelemetry().getQuery()).toString())
                .doesNotContain("local-query-token-00001");
    }
}
```

`joxette-service/src/test/java/com/joxette/telemetry/read/support/TelemetryTestServer.java`:
```java
package com.joxette.telemetry.read.support;

import com.joxette.telemetry.server.TelemetryServer;
import com.joxette.telemetry.server.TelemetrySettings;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.exporter.otlp.http.metrics.OtlpHttpMetricExporter;
import io.opentelemetry.exporter.otlp.http.trace.OtlpHttpSpanExporter;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A real joxette-telemetry server (OTLP ingest + Quack) in this JVM, on a local-disk lake,
 * plus OTel SDK providers that export into it. Ports are fixed per instance so the server
 * can be stopped and restarted on the same ports (outage and recovery tests).
 */
public final class TelemetryTestServer implements AutoCloseable {

    public static final String INGEST_TOKEN = "it-ingest-token-0123456789";
    public static final String QUERY_TOKEN = "it-query-token-0123456789";

    private final Path dir;
    private final int otlpPort;
    private final int quackPort;
    private TelemetryServer server;

    private TelemetryTestServer(Path dir, int otlpPort, int quackPort) {
        this.dir = dir;
        this.otlpPort = otlpPort;
        this.quackPort = quackPort;
    }

    public static TelemetryTestServer start(Path dir) throws SQLException {
        TelemetryTestServer t = new TelemetryTestServer(dir, freePort(), freePort());
        t.startServer();
        return t;
    }

    public synchronized void startServer() throws SQLException {
        server = TelemetryServer.start(TelemetrySettings.fromEnv(Map.of(
                "TELEMETRY_CATALOG_PATH", dir.resolve("telemetry.ducklake").toString(),
                "TELEMETRY_DATA_PATH", dir.resolve("data") + "/",
                "TELEMETRY_OTLP_LISTEN", "otlp:0.0.0.0:" + otlpPort,
                "TELEMETRY_QUACK_LISTEN", "quack:localhost:" + quackPort,
                "TELEMETRY_INGEST_TOKEN", INGEST_TOKEN,
                "TELEMETRY_QUERY_TOKEN", QUERY_TOKEN)));
    }

    public synchronized void stopServer() {
        if (server != null) {
            server.close();
            server = null;
        }
    }

    /** {@code host:port} for {@code joxette.telemetry.query.endpoint}. */
    public String quackEndpoint() {
        return "localhost:" + quackPort;
    }

    /** Seals buffered OTLP data into the lake now. */
    public synchronized void flush() throws SQLException {
        server.flush();
    }

    /** Cumulative meter provider whose periodic reader never fires on its own; call {@link #forceFlush}. */
    public SdkMeterProvider meterProvider(String instanceId) {
        OtlpHttpMetricExporter exporter = OtlpHttpMetricExporter.builder()
                .setEndpoint("http://localhost:" + otlpPort + "/v1/metrics")
                .addHeader("Authorization", "Bearer " + INGEST_TOKEN)
                .build();
        return SdkMeterProvider.builder()
                .setResource(resource(instanceId))
                .registerMetricReader(PeriodicMetricReader.builder(exporter).setInterval(Duration.ofHours(1)).build())
                .build();
    }

    /** Tracer provider exporting each span when it ends. */
    public SdkTracerProvider tracerProvider(String instanceId) {
        OtlpHttpSpanExporter exporter = OtlpHttpSpanExporter.builder()
                .setEndpoint("http://localhost:" + otlpPort + "/v1/traces")
                .addHeader("Authorization", "Bearer " + INGEST_TOKEN)
                .build();
        return SdkTracerProvider.builder()
                .setResource(resource(instanceId))
                .addSpanProcessor(SimpleSpanProcessor.create(exporter))
                .build();
    }

    public static void forceFlush(SdkMeterProvider provider) {
        assertThat(provider.forceFlush().join(10, TimeUnit.SECONDS).isSuccess()).as("metric export accepted").isTrue();
    }

    @Override
    public void close() {
        stopServer();
    }

    private static Resource resource(String instanceId) {
        return Resource.getDefault().merge(Resource.create(Attributes.of(
                AttributeKey.stringKey("service.name"), "joxette",
                AttributeKey.stringKey("service.instance.id"), instanceId)));
    }

    private static int freePort() {
        try (ServerSocket s = new ServerSocket(0)) {
            s.setReuseAddress(true);
            return s.getLocalPort();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
```

`joxette-service/src/test/java/com/joxette/telemetry/read/TelemetryQueryClientIT.java`:
```java
package com.joxette.telemetry.read;

import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.telemetry.read.support.TelemetryTestServer;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.ServerSocket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

class TelemetryQueryClientIT {

    @TempDir Path dir;
    TelemetryTestServer telemetry;

    @BeforeEach
    void start() throws Exception {
        telemetry = TelemetryTestServer.start(dir);
    }

    @AfterEach
    void stop() {
        telemetry.close();
    }

    private TelemetryQueryClient client(String endpoint, String token, Duration timeout) {
        return new TelemetryQueryClient(new TelemetryQueryClient.Settings(true, endpoint, token, timeout));
    }

    private static SqlQuery countByName(String name) {
        return new SqlQuery("SELECT count(*) FROM tel.tlake.main.otlp_metrics_sum WHERE name = " + SqlVariables.ref("name"),
                Map.of("name", name));
    }

    private static long count(TelemetryQueryClient client, String name) {
        return client.query(countByName(name), rs -> { rs.next(); return rs.getLong(1); });
    }

    private void exportCounter(String name) throws Exception {
        try (SdkMeterProvider meters = telemetry.meterProvider("it-node")) {
            meters.get("it").counterBuilder(name).build().add(1, Attributes.of(AttributeKey.stringKey("topic"), "t"));
            TelemetryTestServer.forceFlush(meters);
        }
        telemetry.flush();
    }

    @Test
    void readsTheLakeOverQuackWithBoundParameters() throws Exception {
        exportCounter("it.client.counter");
        try (TelemetryQueryClient client = client(telemetry.quackEndpoint(), TelemetryTestServer.QUERY_TOKEN, Duration.ofSeconds(5))) {
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                    assertThat(count(client, "it.client.counter")).isGreaterThanOrEqualTo(1));
            long snapshot = client.query(new SqlQuery("SELECT max(snapshot_id) FROM tel.tlake.snapshots()", Map.of()),
                    rs -> { rs.next(); return rs.getLong(1); });
            assertThat(snapshot).isPositive();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"wrong-token-0123456789", ""})
    void aRejectedTokenIsUpstreamUnavailable(String token) {
        try (TelemetryQueryClient client = client(telemetry.quackEndpoint(), token, Duration.ofSeconds(5))) {
            assertThatThrownBy(() -> count(client, "x"))
                    .isInstanceOf(UpstreamUnavailableException.class)
                    .hasMessageStartingWith("Telemetry unavailable:");
        }
    }

    @Test
    void aDisabledClientIsUpstreamUnavailable() {
        try (TelemetryQueryClient client = new TelemetryQueryClient(new TelemetryQueryClient.Settings(
                false, telemetry.quackEndpoint(), TelemetryTestServer.QUERY_TOKEN, Duration.ofSeconds(5)))) {
            assertThatThrownBy(() -> count(client, "x"))
                    .isInstanceOf(UpstreamUnavailableException.class)
                    .hasMessageContaining("joxette.telemetry.query.enabled");
        }
    }

    @Test
    void anUnreachableEndpointFailsWithinTheTimeout() throws Exception {
        int unused;
        try (ServerSocket s = new ServerSocket(0)) { unused = s.getLocalPort(); }
        try (TelemetryQueryClient client = client("localhost:" + unused, TelemetryTestServer.QUERY_TOKEN, Duration.ofSeconds(1))) {
            long started = System.nanoTime();
            assertThatThrownBy(() -> count(client, "x")).isInstanceOf(UpstreamUnavailableException.class);
            assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(4));
        }
    }

    @Test
    void reattachesAfterTheServerRestarts() throws Exception {
        exportCounter("it.restart.counter");
        try (TelemetryQueryClient client = client(telemetry.quackEndpoint(), TelemetryTestServer.QUERY_TOKEN, Duration.ofSeconds(5))) {
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                    assertThat(count(client, "it.restart.counter")).isGreaterThanOrEqualTo(1));

            telemetry.stopServer();
            assertThatThrownBy(() -> count(client, "it.restart.counter")).isInstanceOf(UpstreamUnavailableException.class);

            telemetry.startServer();
            await().atMost(Duration.ofSeconds(30)).ignoreExceptions().untilAsserted(() ->
                    assertThat(count(client, "it.restart.counter")).isGreaterThanOrEqualTo(1));
        }
    }
}
```

- [ ] **Step 4: Run the tests and see them fail.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='SqlVariablesTest,TelemetryQueryPropertiesTest,TelemetryQueryClientIT' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: compilation failure: `cannot find symbol` for `SqlVariables`, `SqlQuery`, `TelemetryQueryClient` and `JoxetteProperties.Telemetry`.

- [ ] **Step 5: Add the properties.** In `JoxetteProperties.java`:

Add the import. Replace
```java
import java.util.ArrayList;
```
with
```java
import java.time.Duration;
import java.util.ArrayList;
```

Add the field. Replace
```java
    private Security security = new Security();
```
with
```java
    private Security security = new Security();
    private Telemetry telemetry = new Telemetry();
```

Insert this class directly before the line `    // Root getters/setters` (and its preceding `// ---` rule):
```java
    // -----------------------------------------------------------------------
    // Telemetry (OpenTelemetry export and the read side over Quack)
    // -----------------------------------------------------------------------

    public static class Telemetry {
        private Otlp otlp = new Otlp();
        private Query query = new Query();

        public Otlp getOtlp() { return otlp; }
        public void setOtlp(Otlp otlp) { this.otlp = otlp; }

        public Query getQuery() { return query; }
        public void setQuery(Query query) { this.query = query; }

        /** OTLP export. application.yml also reads these keys through placeholders. */
        public static class Otlp {
            /** Export traces and metrics over OTLP/HTTP. */
            private boolean enabled = false;
            /** Collector base URL; /v1/traces, /v1/metrics and /v1/logs are appended. */
            private String endpoint = "http://localhost:4318";
            private Logs logs = new Logs();

            public boolean isEnabled() { return enabled; }
            public void setEnabled(boolean enabled) { this.enabled = enabled; }

            public String getEndpoint() { return endpoint; }
            public void setEndpoint(String endpoint) { this.endpoint = endpoint; }

            public Logs getLogs() { return logs; }
            public void setLogs(Logs logs) { this.logs = logs; }

            public static class Logs {
                /** Also export WARN+ / traced log records over OTLP. */
                private boolean enabled = false;

                public boolean isEnabled() { return enabled; }
                public void setEnabled(boolean enabled) { this.enabled = enabled; }
            }
        }

        /** Read side: Joxette queries joxette-telemetry over Quack from its own in-memory DuckDB. */
        public static class Query {
            /** Off: every /v1/telemetry endpoint answers 503 and every telemetry stream sends `unavailable`. */
            private boolean enabled = false;
            /** Quack {@code host:port} of joxette-telemetry. */
            private String endpoint = "localhost:9494";
            /** Quack query token. An admin credential: keep it in a Secret. */
            private String token = "";
            /** Per-query timeout, attach included. */
            private Duration timeout = Duration.ofSeconds(5);

            public boolean isEnabled() { return enabled; }
            public void setEnabled(boolean enabled) { this.enabled = enabled; }

            public String getEndpoint() { return endpoint; }
            public void setEndpoint(String endpoint) { this.endpoint = endpoint; }

            public String getToken() { return token; }
            public void setToken(String token) { this.token = token; }

            public Duration getTimeout() { return timeout; }
            public void setTimeout(Duration timeout) { this.timeout = timeout; }
        }
    }

```

Add the root accessors. Replace
```java
    public Clustering getClustering() { return clustering; }
    public void setClustering(Clustering clustering) { this.clustering = clustering; }
```
with
```java
    public Clustering getClustering() { return clustering; }
    public void setClustering(Clustering clustering) { this.clustering = clustering; }

    public Telemetry getTelemetry() { return telemetry; }
    public void setTelemetry(Telemetry telemetry) { this.telemetry = telemetry; }
```

- [ ] **Step 6: Add the exception factories.** In `UpstreamUnavailableException.java`, after `database(...)`, add:
```java
    public static UpstreamUnavailableException telemetry(String detail, Throwable cause) {
        return new UpstreamUnavailableException("Telemetry unavailable: " + detail, cause);
    }

    public static UpstreamUnavailableException telemetryDisabled() {
        return new UpstreamUnavailableException(
                "Telemetry unavailable: reads are disabled — set joxette.telemetry.query.enabled=true");
    }
```

- [ ] **Step 7: Write the query plumbing.**

`joxette-service/src/main/java/com/joxette/telemetry/read/SqlQuery.java`:
```java
package com.joxette.telemetry.read;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

/**
 * A read-only telemetry query. Parameters are bound as DuckDB variables by
 * {@link SqlVariables} and referenced in {@code sql} through {@link SqlVariables#ref}.
 * Quack refuses READ_ONLY attachments, so read-only is enforced here.
 */
public record SqlQuery(String sql, Map<String, Object> params) {

    public SqlQuery {
        String head = sql.stripLeading().toUpperCase(Locale.ROOT);
        if (!head.startsWith("SELECT") && !head.startsWith("WITH")) {
            throw new IllegalArgumentException("Telemetry queries must be SELECT or WITH: " + sql);
        }
        params = Collections.unmodifiableMap(new LinkedHashMap<>(params));
    }
}
```

`ResultSetMapper.java`:
```java
package com.joxette.telemetry.read;

import java.sql.ResultSet;
import java.sql.SQLException;

@FunctionalInterface
public interface ResultSetMapper<T> {
    T map(ResultSet rs) throws SQLException;
}
```

`TelemetryQueryExecutor.java`:
```java
package com.joxette.telemetry.read;

/** Runs a read-only telemetry query. Every failure surfaces as {@code UpstreamUnavailableException}. */
public interface TelemetryQueryExecutor {
    <T> T query(SqlQuery query, ResultSetMapper<T> mapper);
}
```

`SqlVariables.java`:
```java
package com.joxette.telemetry.read;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * Binds query parameters as DuckDB session variables. JDBC {@code ?} placeholders do not
 * survive a query over a Quack-attached catalog ("Values were not provided"), but prepared
 * {@code SET VARIABLE x = ?} statements are local and {@code getvariable('x')} works remotely.
 * Each telemetry query runs on its own duplicated connection, so variables never leak.
 */
public final class SqlVariables {

    static final String PREFIX = "jx_";
    private static final Pattern NAME = Pattern.compile("[a-z][a-z0-9_]{0,40}");
    private static final DateTimeFormatter TIMESTAMP =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC);

    private SqlVariables() {}

    /** SQL expression reading the variable bound as {@code name}. */
    public static String ref(String name) {
        return "getvariable('" + PREFIX + check(name) + "')";
    }

    public static void bind(Connection conn, Map<String, ?> params) throws SQLException {
        for (Map.Entry<String, ?> e : params.entrySet()) {
            String name = check(e.getKey());
            Object value = e.getValue();
            String expr = switch (value) {
                case null -> throw new IllegalArgumentException("Null value for telemetry parameter " + name);
                case Instant ignored -> "CAST(? AS TIMESTAMP)";
                case String ignored -> "CAST(? AS VARCHAR)";
                case Long ignored -> "CAST(? AS BIGINT)";
                case Integer ignored -> "CAST(? AS BIGINT)";
                case Double ignored -> "CAST(? AS DOUBLE)";
                case Boolean ignored -> "CAST(? AS BOOLEAN)";
                default -> throw new IllegalArgumentException(
                        "Unsupported telemetry parameter type for " + name + ": " + value.getClass().getName());
            };
            try (PreparedStatement ps = conn.prepareStatement("SET VARIABLE " + PREFIX + name + " = " + expr)) {
                switch (value) {
                    case Instant i -> ps.setString(1, TIMESTAMP.format(i));
                    case String s -> ps.setString(1, s);
                    case Long l -> ps.setLong(1, l);
                    case Integer i -> ps.setLong(1, i);
                    case Double d -> ps.setDouble(1, d);
                    case Boolean b -> ps.setBoolean(1, b);
                    default -> throw new IllegalStateException("unreachable");
                }
                ps.execute();
            }
        }
    }

    private static String check(String name) {
        if (name == null || !NAME.matcher(name).matches()) {
            throw new IllegalArgumentException("Invalid telemetry parameter name: " + name);
        }
        return name;
    }
}
```

`TelemetryQueryClient.java`:
```java
package com.joxette.telemetry.read;

import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.config.JoxetteProperties;
import org.duckdb.DuckDBConnection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Reads the telemetry lake over Quack from a dedicated in-memory DuckDB. It never touches
 * the recording catalog connection or its {@code synchronized(duckDB)} monitor.
 *
 * <p>The Quack catalog is attached lazily as {@value #ALIAS}. Each query runs on a fresh
 * {@code duplicate()} on a virtual thread and is abandoned after {@link Settings#timeout()}
 * (attach included). Any failure drops the attachment, so the next call re-attaches: that is
 * how reads recover after a telemetry restart.
 */
public final class TelemetryQueryClient implements TelemetryQueryExecutor, AutoCloseable {

    public static final String ALIAS = "tel";
    private static final Logger log = LoggerFactory.getLogger(TelemetryQueryClient.class);

    public record Settings(boolean enabled, String endpoint, String token, Duration timeout) {
        public static Settings from(JoxetteProperties.Telemetry.Query q) {
            return new Settings(q.isEnabled(), q.getEndpoint(), q.getToken(), q.getTimeout());
        }

        @Override
        public String toString() {
            return "Settings[enabled=" + enabled + ", endpoint=" + endpoint + ", timeout=" + timeout + "]";
        }
    }

    private final Settings settings;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final AtomicReference<DuckDBConnection> base = new AtomicReference<>();
    private final ReentrantLock attachLock = new ReentrantLock();
    private volatile boolean closed;

    public TelemetryQueryClient(Settings settings) {
        this.settings = settings;
    }

    @Override
    public <T> T query(SqlQuery query, ResultSetMapper<T> mapper) {
        if (!settings.enabled()) throw UpstreamUnavailableException.telemetryDisabled();
        if (closed) throw UpstreamUnavailableException.telemetry("client closed", null);

        AtomicReference<Statement> running = new AtomicReference<>();
        Future<T> future = executor.submit(() -> {
            try (Connection conn = connection()) {
                SqlVariables.bind(conn, query.params());
                try (Statement st = conn.createStatement()) {
                    running.set(st);
                    try (ResultSet rs = st.executeQuery(query.sql())) {
                        return mapper.map(rs);
                    }
                }
            }
        });
        try {
            return future.get(settings.timeout().toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            cancelQuietly(running.get());
            future.cancel(true);
            invalidate();
            throw UpstreamUnavailableException.telemetry(
                    "query timed out after " + settings.timeout().toMillis() + " ms", e);
        } catch (ExecutionException e) {
            invalidate();
            Throwable cause = e.getCause() == null ? e : e.getCause();
            throw UpstreamUnavailableException.telemetry(firstLine(cause), cause);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            future.cancel(true);
            throw UpstreamUnavailableException.telemetry("interrupted", e);
        }
    }

    private Connection connection() throws SQLException {
        DuckDBConnection b = base.get();
        if (b == null) {
            attachLock.lock();      // runs on the query VT, bounded by the caller's timeout
            try {
                b = base.get();
                if (b == null) {
                    b = attach();
                    base.set(b);
                }
            } finally {
                attachLock.unlock();
            }
        }
        return b.duplicate();
    }

    private DuckDBConnection attach() throws SQLException {
        DuckDBConnection c = (DuckDBConnection) DriverManager.getConnection("jdbc:duckdb:");
        try {
            for (String sql : List.of(
                    "SET TimeZone = 'UTC'",
                    "INSTALL quack",
                    "LOAD quack",
                    "ATTACH 'quack:" + quote(settings.endpoint()) + "' AS " + ALIAS
                            + " (TOKEN '" + quote(settings.token()) + "')")) {
                try (Statement st = c.createStatement()) {
                    st.execute(sql);
                }
            }
            log.info("Telemetry query client attached quack:{}", settings.endpoint());
            return c;
        } catch (SQLException | RuntimeException e) {
            closeQuietly(c);
            throw e;
        }
    }

    /** Drops the attachment without blocking the caller; the next query re-attaches. */
    private void invalidate() {
        DuckDBConnection b = base.getAndSet(null);
        if (b != null && !closed) {
            executor.execute(() -> closeQuietly(b));
        }
    }

    @Override
    public void close() {
        closed = true;
        closeQuietly(base.getAndSet(null));
        executor.shutdownNow();
    }

    private static void cancelQuietly(Statement st) {
        if (st == null) return;
        try {
            st.cancel();
        } catch (SQLException | RuntimeException ignored) {
            // best effort; the duplicated connection is closed when the abandoned task ends
        }
    }

    private static void closeQuietly(Connection c) {
        if (c == null) return;
        try {
            c.close();
        } catch (SQLException e) {
            log.debug("Closing telemetry connection failed: {}", e.getMessage());
        }
    }

    private static String firstLine(Throwable t) {
        String m = t.getMessage();
        if (m == null || m.isBlank()) return t.getClass().getSimpleName();
        int nl = m.indexOf('\n');
        return nl < 0 ? m : m.substring(0, nl);
    }

    private static String quote(String s) {
        return s.replace("'", "''");
    }
}
```

- [ ] **Step 8: Wire the configuration.**

In `joxette-service/src/main/resources/application.yml`, replace
```yaml
  # OpenTelemetry export (see management.tracing / management.otlp above).
  telemetry:
    otlp:
      enabled: false
      endpoint: "http://localhost:4318"
      logs:
        enabled: false
```
with
```yaml
  # OpenTelemetry export (see management.tracing / management.otlp above).
  telemetry:
    otlp:
      enabled: false
      endpoint: "http://localhost:4318"
      logs:
        enabled: false
    # Read side: /v1/telemetry/* query joxette-telemetry over Quack from a dedicated
    # in-memory DuckDB. Off by default; when off those endpoints answer 503.
    query:
      enabled: false
      endpoint: "localhost:9494"
      token: ""
      timeout: 5s
```

In `docker-compose.app.yml`:
- Change the usage comment line
  `#   With telemetry: JOXETTE_TELEMETRY_OTLP_ENABLED=true docker compose -f docker-compose.app.yml --profile telemetry up`
  to
  `#   With telemetry: JOXETTE_TELEMETRY_OTLP_ENABLED=true JOXETTE_TELEMETRY_QUERY_ENABLED=true docker compose -f docker-compose.app.yml --profile telemetry up`
- In the `joxette` service `environment`, after `JOXETTE_TELEMETRY_OTLP_LOGS_ENABLED: ${JOXETTE_TELEMETRY_OTLP_LOGS_ENABLED:-false}`, add:
```yaml
      JOXETTE_TELEMETRY_QUERY_ENABLED: ${JOXETTE_TELEMETRY_QUERY_ENABLED:-false}
      JOXETTE_TELEMETRY_QUERY_ENDPOINT: joxette-telemetry:9494
      JOXETTE_TELEMETRY_QUERY_TOKEN: ${TELEMETRY_QUERY_TOKEN:-local-query-token-00001}
```
The token default must match `TELEMETRY_QUERY_TOKEN` in `docker-compose.yml`.

- [ ] **Step 9: Run the tests and see them pass.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='SqlVariablesTest,TelemetryQueryPropertiesTest,TelemetryQueryClientIT' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: BUILD SUCCESS, with every test in the three classes passing. The IT downloads the `otlp`, `quack` and `ducklake` extensions on first run.
Also run `docker compose -f docker-compose.app.yml --profile telemetry config -q`. Expected: exit 0.

- [ ] **Step 10: Commit.**
```bash
git add joxette-telemetry/pom.xml joxette-service/pom.xml joxette-service/src/main/resources/application.yml docker-compose.app.yml \
  joxette-service/src/main/java/com/joxette/config/JoxetteProperties.java \
  joxette-service/src/main/java/com/joxette/api/error/UpstreamUnavailableException.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/SqlQuery.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/ResultSetMapper.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/TelemetryQueryExecutor.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/SqlVariables.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/TelemetryQueryClient.java \
  joxette-service/src/test/java/com/joxette/telemetry/read/support/TelemetryTestServer.java \
  joxette-service/src/test/java/com/joxette/telemetry/read/SqlVariablesTest.java \
  joxette-service/src/test/java/com/joxette/telemetry/read/TelemetryQueryPropertiesTest.java \
  joxette-service/src/test/java/com/joxette/telemetry/read/TelemetryQueryClientIT.java
git commit -m "Telemetry read side: TelemetryQueryClient over Quack with variable-bound params and 5s timeout

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 2: `tables` attribute on `joxette.write`

The flow map needs topic → table edges. A `joxette.write` span knows its topic but not its tables. This task adds the span-only (high-cardinality) attribute `tables`: the sorted, comma-joined lake table names the batch writes to, for example `entity_order,general_orders_events`. Being span-only, it never becomes a metric tag.

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/telemetry/PipelineObservations.java`
- Modify: `joxette-service/src/main/java/com/joxette/recording/DuckLakeWriteChannel.java`
- Test: `joxette-service/src/test/java/com/joxette/telemetry/PipelineObservationsTest.java`

**Interfaces:**
- Consumes: `SchemaManager.normalize(String)`, `WriteBatch.generalRecords()`, `WriteBatch.entityItems()`, `EntityWriteItem.routes()`, `EntityRoute.entityType()`.
- Produces: `PipelineObservations.TABLES = "tables"` and `public static String tables(String topic, boolean general, Collection<String> entityTypes)`. Task 4's flow query reads `span_attributes ->> '$.tables'` on `joxette.write`.

- [ ] **Step 1: Write the failing test.** Add to `PipelineObservationsTest`:
```java
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "orders.events | true  | order;payment;order | entity_order,entity_payment,general_orders_events",
            "orders.events | false | order               | entity_order",
            "Audit.Log     | true  | ''                  | general_audit_log",
            "t             | false | ''                  | ''"
    })
    void tables_listsSortedDistinctLakeTables(String topic, boolean general, String entityTypes, String expected) {
        List<String> types = entityTypes.isEmpty() ? List.of() : List.of(entityTypes.split(";"));

        assertThat(PipelineObservations.tables(topic, general, types)).isEqualTo(expected);
    }
```

- [ ] **Step 2: Run it and see it fail.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest=PipelineObservationsTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: compilation failure: `cannot find symbol: method tables(String,boolean,List<String>)`.

- [ ] **Step 3: Implement it.** In `PipelineObservations.java`, add the imports `com.joxette.db.SchemaManager`, `java.util.Collection` and `java.util.TreeSet`. Add the constant after `MAX_LINKS`:
```java
    /** Span-only attribute on {@code joxette.write}: sorted, comma-joined lake tables written. */
    public static final String TABLES = "tables";
```
Add the method after `write(...)`:
```java
    /**
     * Lake tables a write batch touches: {@code general_<normalized topic>} when it has general
     * records, plus {@code entity_<type>} per routed entity type. Sorted, distinct, comma-joined.
     */
    public static String tables(String topic, boolean general, Collection<String> entityTypes) {
        TreeSet<String> tables = new TreeSet<>();
        if (general) tables.add("general_" + SchemaManager.normalize(topic));
        for (String type : entityTypes) {
            if (type != null && !type.isBlank()) tables.add("entity_" + type);
        }
        return String.join(",", tables);
    }
```

In `DuckLakeWriteChannel.processBatch`, replace
```java
        Observation observation = PipelineObservations.write(observationRegistry, batch.topic(), batch.parent()).start();
```
with
```java
        Observation observation = PipelineObservations.write(observationRegistry, batch.topic(), batch.parent())
                .highCardinalityKeyValue(PipelineObservations.TABLES, PipelineObservations.tables(
                        batch.topic(),
                        !batch.generalRecords().isEmpty(),
                        batch.entityItems().stream()
                                .flatMap(item -> item.routes().stream())
                                .map(route -> route.entityType())
                                .toList()))
                .start();
```

- [ ] **Step 4: Run it and see it pass**, plus the existing write-channel tests.
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='PipelineObservationsTest,DuckLakeWriteChannel*' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: BUILD SUCCESS.

- [ ] **Step 5: Commit.**
```bash
git add joxette-service/src/main/java/com/joxette/telemetry/PipelineObservations.java \
  joxette-service/src/main/java/com/joxette/recording/DuckLakeWriteChannel.java \
  joxette-service/src/test/java/com/joxette/telemetry/PipelineObservationsTest.java
git commit -m "Telemetry: tables span attribute on joxette.write for the flow map

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 3: Metric series: request validation, SQL and aggregation

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/telemetry/read/MetricKind.java`, `MetricSeriesQuery.java`, `SeriesBucket.java`, `MetricSeries.java`, `TelemetrySql.java`, `LiveKey.java`, `LiveQueries.java`, `FlowNode.java`, `FlowEdge.java`, `FlowGraph.java`, `TelemetryQueryService.java`
- Create (test support): `joxette-service/src/test/java/com/joxette/telemetry/read/support/LocalTelemetryLake.java`
- Test: `joxette-service/src/test/java/com/joxette/telemetry/read/MetricSeriesQueryTest.java`, `TelemetryQueryServiceSeriesTest.java`

`FlowGraph`, `LiveKey` and `LiveQueries` are created here because `TelemetryQueryService implements LiveQueries`. Task 4 fills in the flow and trace bodies, which throw `UnsupportedOperationException` until then.

**Interfaces:**
- Consumes: `TelemetryQueryExecutor`, `SqlQuery`, `SqlVariables.ref` (Task 1); `ValidationException.field(String, String)`.
- Produces:
  - `public enum MetricKind { COUNTER, GAUGE, HISTOGRAM }`
  - `public record SeriesBucket(Instant t, Double value, Double min, Double max)`
  - `public record MetricSeries(String name, Map<String,String> tags, MetricKind kind, String unit, long stepSeconds, Instant from, Instant to, List<SeriesBucket> buckets)`
  - `public record MetricSeriesQuery(String name, Map<String,String> tags, Instant from, Instant to, long stepSeconds)`, with `static of(String name, String tags, Instant from, Instant to, Long step)`, `requireName`, `requireStep`, `parseTags`, `floor`, `ceil`, and the constants `MIN_STEP_SECONDS = 10`, `MAX_POINTS = 2000`, `INSTANCE_TAG = "instance"`.
  - `public sealed interface LiveKey` with `record Series(String name, Map<String,String> tags, long stepSeconds)`, `record Flow()`, `LiveKey.FLOW`, `String label()`.
  - `public interface LiveQueries { long snapshotId(); List<SeriesBucket> seriesTail(LiveKey.Series key, Instant now); FlowGraph flow(Instant from, Instant to); }`
  - `public record FlowNode(String id, String kind, String label)`, `public record FlowEdge(String id, String source, String target, Double recordsPerSec)`, `public record FlowGraph(Instant from, Instant to, List<FlowNode> nodes, List<FlowEdge> edges)` with `boolean sameContent(FlowGraph other)`.
  - `public final class TelemetrySql` with `TelemetrySql(String tablePrefix)`, `QUACK_PREFIX = "tel.tlake.main"`, `snapshotId()`, `metricKind(...)`, `counterSeries(...)`, `gaugeSeries(...)`, `histogramSeries(...)`.
  - `public class TelemetryQueryService implements LiveQueries` with `TelemetryQueryService(TelemetryQueryExecutor, TelemetrySql, ObjectMapper)`, `MetricSeries series(MetricSeriesQuery)` and `List<SeriesBucket> seriesTail(LiveKey.Series, Instant)`.
  - Test support: `LocalTelemetryLake.create()`, `sum(...)`, `gauge(...)`, `histogram(...)`, `span(...)`.
- Tags wire format (shared with 3b): `tags=key=value,key2=value2`. Keys match `[A-Za-z0-9_.-]{1,64}`, and values may not contain `,`, `=` or `|` (`|` separates the parts of a metrics-stream key; see Task 6). The key `instance` filters on `service_instance_id`; every other key matches `metric_attributes ->> '$."<key>"'`.

- [ ] **Step 1: Write the test support.** `joxette-service/src/test/java/com/joxette/telemetry/read/support/LocalTelemetryLake.java`:
```java
package com.joxette.telemetry.read.support;

import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.telemetry.read.ResultSetMapper;
import com.joxette.telemetry.read.SqlQuery;
import com.joxette.telemetry.read.SqlVariables;
import com.joxette.telemetry.read.TelemetryQueryExecutor;
import org.duckdb.DuckDBConnection;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;

/**
 * Local in-memory DuckDB whose tables have the exact column layout the otlp extension
 * creates (see the spike and {@code DESCRIBE} of a real lake). Queries go through the same
 * {@link SqlVariables} binding as production; use table prefix {@code "main"}.
 */
public final class LocalTelemetryLake implements TelemetryQueryExecutor, AutoCloseable {

    private static final String RESOURCE_COLS = "service_name VARCHAR, service_namespace VARCHAR, "
            + "service_instance_id VARCHAR, resource_attributes VARCHAR, scope_name VARCHAR, "
            + "scope_version VARCHAR, scope_attributes VARCHAR";

    private final DuckDBConnection conn;

    private LocalTelemetryLake(DuckDBConnection conn) {
        this.conn = conn;
    }

    public static LocalTelemetryLake create() throws SQLException {
        DuckDBConnection c = (DuckDBConnection) DriverManager.getConnection("jdbc:duckdb:");
        LocalTelemetryLake lake = new LocalTelemetryLake(c);
        lake.execute("CREATE TABLE otlp_metrics_sum (time_unix_nano TIMESTAMP, start_time_unix_nano TIMESTAMP, "
                + "name VARCHAR, description VARCHAR, unit VARCHAR, int_value BIGINT, double_value DOUBLE, "
                + RESOURCE_COLS + ", metric_attributes VARCHAR, flags INTEGER, exemplars_json VARCHAR, "
                + "aggregation_temporality INTEGER, is_monotonic BOOLEAN)");
        lake.execute("CREATE TABLE otlp_metrics_gauge (time_unix_nano TIMESTAMP, start_time_unix_nano TIMESTAMP, "
                + "name VARCHAR, description VARCHAR, unit VARCHAR, int_value BIGINT, double_value DOUBLE, "
                + RESOURCE_COLS + ", metric_attributes VARCHAR, flags INTEGER, exemplars_json VARCHAR)");
        lake.execute("CREATE TABLE otlp_metrics_histogram (time_unix_nano TIMESTAMP, start_time_unix_nano TIMESTAMP, "
                + "name VARCHAR, description VARCHAR, unit VARCHAR, \"count\" BIGINT, \"sum\" DOUBLE, \"min\" DOUBLE, "
                + "\"max\" DOUBLE, bucket_counts BIGINT[], explicit_bounds DOUBLE[], " + RESOURCE_COLS
                + ", metric_attributes VARCHAR, flags INTEGER, exemplars_json VARCHAR, aggregation_temporality INTEGER)");
        lake.execute("CREATE TABLE otlp_traces (start_time_unix_nano TIMESTAMP, duration_time_unix_nano BIGINT, "
                + "trace_id VARCHAR, span_id VARCHAR, parent_span_id VARCHAR, trace_state VARCHAR, "
                + "service_name VARCHAR, service_namespace VARCHAR, service_instance_id VARCHAR, name VARCHAR, "
                + "kind INTEGER, status_code INTEGER, status_status_message VARCHAR, resource_attributes VARCHAR, "
                + "scope_name VARCHAR, scope_version VARCHAR, scope_attributes VARCHAR, span_attributes VARCHAR, "
                + "events_json VARCHAR, links_json VARCHAR, dropped_attributes_count INTEGER, "
                + "dropped_events_count INTEGER, dropped_links_count INTEGER, flags INTEGER)");
        return lake;
    }

    public void execute(String sql) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }

    public void sum(Instant ts, Instant start, String name, double value, String instance, String attrs,
                    boolean monotonic) throws SQLException {
        insert("INSERT INTO otlp_metrics_sum (time_unix_nano, start_time_unix_nano, name, unit, double_value, "
                        + "service_instance_id, metric_attributes, aggregation_temporality, is_monotonic) "
                        + "VALUES (?, ?, ?, '', ?, ?, ?, 2, ?)",
                ldt(ts), ldt(start), name, value, instance, attrs, monotonic);
    }

    /** Integer-valued gauge point when {@code intValue} is non-null, else a double point. */
    public void gauge(Instant ts, String name, Double doubleValue, Long intValue, String instance, String attrs)
            throws SQLException {
        insert("INSERT INTO otlp_metrics_gauge (time_unix_nano, name, unit, double_value, int_value, "
                        + "service_instance_id, metric_attributes) VALUES (?, ?, '', ?, ?, ?, ?)",
                ldt(ts), name, doubleValue, intValue, instance, attrs);
    }

    public void histogram(Instant ts, Instant start, String name, String unit, long count, double sum,
                          String instance, String attrs) throws SQLException {
        insert("INSERT INTO otlp_metrics_histogram (time_unix_nano, start_time_unix_nano, name, unit, \"count\", "
                        + "\"sum\", service_instance_id, metric_attributes, aggregation_temporality) "
                        + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, 2)",
                ldt(ts), ldt(start), name, unit, count, sum, instance, attrs);
    }

    public void span(String traceId, String spanId, String parentSpanId, String name, String instance,
                     Instant start, long durationNanos, int statusCode, String attrs) throws SQLException {
        insert("INSERT INTO otlp_traces (trace_id, span_id, parent_span_id, name, service_instance_id, "
                        + "start_time_unix_nano, duration_time_unix_nano, kind, status_code, "
                        + "status_status_message, span_attributes, events_json) "
                        + "VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, '[]')",
                traceId, spanId, parentSpanId, name, instance, ldt(start), durationNanos, statusCode,
                statusCode == 2 ? "boom" : null, attrs);
    }

    @Override
    public <T> T query(SqlQuery query, ResultSetMapper<T> mapper) {
        try (Connection c = conn.duplicate()) {
            SqlVariables.bind(c, query.params());
            try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery(query.sql())) {
                return mapper.map(rs);
            }
        } catch (SQLException e) {
            throw UpstreamUnavailableException.telemetry(e.getMessage(), e);
        }
    }

    @Override
    public void close() throws SQLException {
        conn.close();
    }

    private void insert(String sql, Object... values) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            for (int i = 0; i < values.length; i++) ps.setObject(i + 1, values[i]);
            ps.execute();
        }
    }

    private static LocalDateTime ldt(Instant t) {
        return t == null ? null : LocalDateTime.ofInstant(t, ZoneOffset.UTC);
    }
}
```

- [ ] **Step 2: Write the failing tests.**

`MetricSeriesQueryTest.java`:
```java
package com.joxette.telemetry.read;

import com.joxette.api.error.ValidationException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetricSeriesQueryTest {

    static final Instant FROM = Instant.parse("2026-12-05T10:00:03Z");
    static final Instant TO = Instant.parse("2026-12-05T10:00:57Z");

    @Test
    void alignsFromDownAndToUpToTheStep() {
        MetricSeriesQuery q = MetricSeriesQuery.of("joxette.messages.written", "topic=orders", FROM, TO, 10L);

        assertThat(q.from()).isEqualTo(Instant.parse("2026-12-05T10:00:00Z"));
        assertThat(q.to()).isEqualTo(Instant.parse("2026-12-05T10:01:00Z"));
        assertThat(q.tags()).isEqualTo(Map.of("topic", "orders"));
    }

    @ParameterizedTest
    @CsvSource(nullValues = "NULL", value = {
            "NULL, step",
            "5,    step",
            "9,    step"
    })
    void rejectsAStepBelowTenSeconds(Long step, String field) {
        assertThatThrownBy(() -> MetricSeriesQuery.of("m", null, FROM, TO, step))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("'" + field + "'");
    }

    @Test
    void rejectsMoreThanTwoThousandPoints() {
        Instant from = Instant.parse("2026-12-05T00:00:00Z");
        assertThat(MetricSeriesQuery.of("m", null, from, from.plusSeconds(2000 * 10), 10L).stepSeconds()).isEqualTo(10);
        assertThatThrownBy(() -> MetricSeriesQuery.of("m", null, from, from.plusSeconds(2001 * 10), 10L))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("2001 points");
    }

    @Test
    void rejectsAnEmptyOrInvertedRange() {
        assertThatThrownBy(() -> MetricSeriesQuery.of("m", null, TO, FROM, 10L)).isInstanceOf(ValidationException.class);
        assertThatThrownBy(() -> MetricSeriesQuery.of("m", null, null, TO, 10L)).isInstanceOf(ValidationException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"topic", "topic=", "=x", "a=1,a=2", "bad key=x", "k=v=w", "k=a|b"})
    void rejectsMalformedTags(String tags) {
        assertThatThrownBy(() -> MetricSeriesQuery.parseTags(tags)).isInstanceOf(ValidationException.class);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "topic=orders,instance=host-1:42 | instance=host-1:42;topic=orders",
            "''                              | ''"
    })
    void parsesTagsSortedByKey(String raw, String expected) {
        StringBuilder sb = new StringBuilder();
        MetricSeriesQuery.parseTags(raw).forEach((k, v) -> sb.append(sb.isEmpty() ? "" : ";").append(k).append('=').append(v));
        assertThat(sb.toString()).isEqualTo(expected);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "bad name", "x'y"})
    void rejectsBadNames(String name) {
        assertThatThrownBy(() -> MetricSeriesQuery.requireName(name)).isInstanceOf(ValidationException.class);
    }
}
```

`TelemetryQueryServiceSeriesTest.java`:
```java
package com.joxette.telemetry.read;

import com.joxette.telemetry.read.support.LocalTelemetryLake;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class TelemetryQueryServiceSeriesTest {

    static final Instant FROM = Instant.parse("2026-12-05T10:00:00Z");
    static final Instant TO = Instant.parse("2026-12-05T10:01:00Z");
    static final Instant OLD_START = Instant.parse("2026-12-05T09:00:00Z");
    static final String WRITTEN = "joxette.messages.written";

    LocalTelemetryLake lake;
    TelemetryQueryService service;

    @BeforeEach
    void setUp() throws Exception {
        lake = LocalTelemetryLake.create();
        service = new TelemetryQueryService(lake, new TelemetrySql("main"), JsonMapper.builder().build());
    }

    @AfterEach
    void tearDown() throws Exception {
        lake.close();
    }

    private static Instant at(String hms) {
        return Instant.parse("2026-12-05T" + hms + "Z");
    }

    private void seedCounter(String instance, String topic, double base) throws Exception {
        String attrs = "{\"topic\":\"" + topic + "\"}";
        lake.sum(at("09:59:55"), OLD_START, WRITTEN, base + 90, instance, attrs, true);   // baseline, before window
        lake.sum(at("10:00:05"), OLD_START, WRITTEN, base + 100, instance, attrs, true);  // +10
        lake.sum(at("10:00:15"), OLD_START, WRITTEN, base + 200, instance, attrs, true);  // +100
        lake.sum(at("10:00:15"), OLD_START, WRITTEN, base + 200, instance, attrs, true);  // repeated cumulative point
        lake.sum(at("10:00:25"), at("10:00:20"), WRITTEN, 50, instance, attrs, true);    // reset: new start time
    }

    private static List<Double> values(MetricSeries s) {
        return s.buckets().stream().map(SeriesBucket::value).toList();
    }

    @Test
    void counterIsAPerSecondRateWithDuplicatesDroppedResetsHandledAndGaps() throws Exception {
        seedCounter("h:1", "orders", 0);

        MetricSeries s = service.series(MetricSeriesQuery.of(WRITTEN, "topic=orders", FROM, TO, 10L));

        assertThat(s.kind()).isEqualTo(MetricKind.COUNTER);
        assertThat(s.buckets()).extracting(SeriesBucket::t).containsExactly(
                at("10:00:00"), at("10:00:10"), at("10:00:20"), at("10:00:30"), at("10:00:40"), at("10:00:50"));
        assertThat(values(s)).containsExactly(1.0, 10.0, 5.0, null, null, null);
        assertThat(s.buckets()).allSatisfy(b -> assertThat(b.min()).isNull());
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "topic=orders              | 1.0;10.0;5.0",
            "topic=payments            | 1.0;10.0;5.0",
            "''                        | 2.0;20.0;10.0",
            "instance=h:2              | 1.0;10.0;5.0",
            "instance=h:2,topic=orders | ''"
    })
    void tagsFilterTheSeries(String tags, String expected) throws Exception {
        seedCounter("h:1", "orders", 0);
        seedCounter("h:2", "payments", 1000);

        MetricSeries s = service.series(MetricSeriesQuery.of(WRITTEN, tags, FROM, TO, 10L));

        List<Double> nonNull = values(s).stream().filter(v -> v != null).toList();
        List<Double> want = expected.isEmpty() ? List.of()
                : Arrays.stream(expected.split(";")).map(Double::valueOf).toList();
        assertThat(nonNull).containsExactlyElementsOf(want);
    }

    @Test
    void gaugeIsAvgMinMaxOverIntAndDoublePoints() throws Exception {
        lake.gauge(at("10:00:05"), "joxette.consumer.lag", 5.0, null, "h:1", "{\"topic\":\"orders\"}");
        lake.gauge(at("10:00:07"), "joxette.consumer.lag", null, 15L, "h:1", "{\"topic\":\"orders\"}");
        lake.gauge(at("10:00:07"), "joxette.consumer.lag", null, 15L, "h:1", "{\"topic\":\"orders\"}");

        MetricSeries s = service.series(MetricSeriesQuery.of("joxette.consumer.lag", null, FROM, TO, 10L));

        assertThat(s.kind()).isEqualTo(MetricKind.GAUGE);
        assertThat(s.buckets().getFirst()).isEqualTo(new SeriesBucket(at("10:00:00"), 10.0, 5.0, 15.0));
        assertThat(s.buckets().get(1).value()).isNull();
    }

    @Test
    void nonMonotonicSumIsAggregatedLikeAGauge() throws Exception {
        lake.sum(at("10:00:01"), OLD_START, "joxette.updown", 4, "h:1", "{}", false);
        lake.sum(at("10:00:02"), OLD_START, "joxette.updown", 8, "h:1", "{}", false);

        MetricSeries s = service.series(MetricSeriesQuery.of("joxette.updown", null, FROM, TO, 10L));

        assertThat(s.kind()).isEqualTo(MetricKind.GAUGE);
        assertThat(s.buckets().getFirst()).isEqualTo(new SeriesBucket(at("10:00:00"), 6.0, 4.0, 8.0));
    }

    @Test
    void histogramIsTheMeanOfTheDeltas() throws Exception {
        lake.histogram(at("09:59:55"), OLD_START, "joxette.write", "ms", 10, 100, "h:1", "{\"topic\":\"orders\"}");
        lake.histogram(at("10:00:05"), OLD_START, "joxette.write", "ms", 12, 140, "h:1", "{\"topic\":\"orders\"}");

        MetricSeries s = service.series(MetricSeriesQuery.of("joxette.write", null, FROM, TO, 10L));

        assertThat(s.kind()).isEqualTo(MetricKind.HISTOGRAM);
        assertThat(s.unit()).isEqualTo("ms");
        assertThat(s.buckets().getFirst().value()).isEqualTo(20.0);
    }

    @Test
    void anUnknownMetricIsAllGaps() {
        MetricSeries s = service.series(MetricSeriesQuery.of("nope", null, FROM, TO, 10L));

        assertThat(s.kind()).isNull();
        assertThat(s.buckets()).hasSize(6).allSatisfy(b -> assertThat(b.value()).isNull());
    }

    @Test
    void seriesTailReturnsTheNonEmptyTrailingTwoBuckets() throws Exception {
        seedCounter("h:1", "orders", 0);

        List<SeriesBucket> tail = service.seriesTail(
                new LiveKey.Series(WRITTEN, Map.of("topic", "orders"), 10), at("10:00:27"));

        assertThat(tail).containsExactly(
                new SeriesBucket(at("10:00:10"), 10.0, null, null),
                new SeriesBucket(at("10:00:20"), 5.0, null, null));
    }
}
```

- [ ] **Step 3: Run them and see them fail.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='MetricSeriesQueryTest,TelemetryQueryServiceSeriesTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: compilation failure: `cannot find symbol` for `MetricSeriesQuery`, `TelemetryQueryService` and `LiveKey`.

- [ ] **Step 4: Write the value types.**

`MetricKind.java`:
```java
package com.joxette.telemetry.read;

/** How a metric is aggregated per bucket. A non-monotonic sum is reported as GAUGE. */
public enum MetricKind { COUNTER, GAUGE, HISTOGRAM }
```

`SeriesBucket.java`:
```java
package com.joxette.telemetry.read;

import java.time.Instant;

/**
 * One time bucket. {@code value} is null for a bucket with no data (drawn as a gap, never 0).
 * Counters: per-second rate, min/max null. Gauges: avg, min, max. Histograms: mean, min/max null.
 */
public record SeriesBucket(Instant t, Double value, Double min, Double max) {}
```

`MetricSeries.java`:
```java
package com.joxette.telemetry.read;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/** {@code kind} and {@code unit} are null when the metric has no points in the window. */
public record MetricSeries(String name, Map<String, String> tags, MetricKind kind, String unit,
                           long stepSeconds, Instant from, Instant to, List<SeriesBucket> buckets) {}
```

`MetricSeriesQuery.java`:
```java
package com.joxette.telemetry.read;

import com.joxette.api.error.ValidationException;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Pattern;

/**
 * A validated series request, with {@code from} floored and {@code to} ceiled to multiples
 * of the step since the epoch. Limits fail with 400 instead of being clamped, so the UI's
 * chunk cache keys (series, step, chunkStart) always match what it gets back.
 */
public record MetricSeriesQuery(String name, Map<String, String> tags, Instant from, Instant to, long stepSeconds) {

    public static final long MIN_STEP_SECONDS = 10;
    public static final int MAX_POINTS = 2000;
    public static final String INSTANCE_TAG = "instance";

    private static final Pattern NAME = Pattern.compile("[A-Za-z0-9_.\\-]{1,200}");
    private static final Pattern TAG_KEY = Pattern.compile("[A-Za-z0-9_.\\-]{1,64}");
    private static final Pattern TAG_VALUE = Pattern.compile("[^,=|]{1,256}");

    public MetricSeriesQuery {
        tags = Collections.unmodifiableMap(new TreeMap<>(tags));
    }

    public static MetricSeriesQuery of(String name, String tags, Instant from, Instant to, Long step) {
        String n = requireName(name);
        Map<String, String> t = parseTags(tags);
        long s = requireStep(step);
        if (from == null) throw ValidationException.field("from", "is required (ISO-8601 instant)");
        if (to == null) throw ValidationException.field("to", "is required (ISO-8601 instant)");
        if (!from.isBefore(to)) throw ValidationException.field("from", "must be before 'to'");
        Instant alignedFrom = floor(from, s);
        Instant alignedTo = ceil(to, s);
        long points = Duration.between(alignedFrom, alignedTo).toSeconds() / s;
        if (points > MAX_POINTS) {
            throw ValidationException.field("step", "range/step gives " + points + " points; the maximum is "
                    + MAX_POINTS + " — use a larger step or a shorter range");
        }
        return new MetricSeriesQuery(n, t, alignedFrom, alignedTo, s);
    }

    public static String requireName(String name) {
        if (name == null || !NAME.matcher(name).matches()) {
            throw ValidationException.field("name", "must match [A-Za-z0-9_.-]{1,200}");
        }
        return name;
    }

    public static long requireStep(Long step) {
        if (step == null) throw ValidationException.field("step", "is required (seconds)");
        if (step < MIN_STEP_SECONDS) throw ValidationException.field("step", "must be at least 10 seconds");
        return step;
    }

    /** {@code key=value,key2=value2} → sorted map. Blank → empty. */
    public static Map<String, String> parseTags(String raw) {
        TreeMap<String, String> tags = new TreeMap<>();
        if (raw == null || raw.isBlank()) return tags;
        for (String pair : raw.split(",", -1)) {
            int eq = pair.indexOf('=');
            if (eq <= 0 || eq == pair.length() - 1) {
                throw ValidationException.field("tags", "expected key=value pairs separated by commas: '" + pair + "'");
            }
            String key = pair.substring(0, eq);
            String value = pair.substring(eq + 1);
            if (!TAG_KEY.matcher(key).matches() || !TAG_VALUE.matcher(value).matches()) {
                throw ValidationException.field("tags", "invalid tag '" + pair + "'");
            }
            if (tags.put(key, value) != null) throw ValidationException.field("tags", "duplicate key '" + key + "'");
        }
        return tags;
    }

    public static Instant floor(Instant t, long stepSeconds) {
        return Instant.ofEpochSecond(Math.floorDiv(t.getEpochSecond(), stepSeconds) * stepSeconds);
    }

    public static Instant ceil(Instant t, long stepSeconds) {
        Instant f = floor(t, stepSeconds);
        return f.equals(t) ? t : f.plusSeconds(stepSeconds);
    }
}
```

`LiveKey.java`:
```java
package com.joxette.telemetry.read;

import java.util.Map;
import java.util.TreeMap;

/** What a live poller watches. Equal keys share one poller. */
public sealed interface LiveKey {

    String label();

    record Series(String name, Map<String, String> tags, long stepSeconds) implements LiveKey {
        public Series {
            tags = Map.copyOf(tags);
        }

        @Override
        public String label() {
            return "series:" + name + (tags.isEmpty() ? "" : new TreeMap<>(tags).toString()) + "@" + stepSeconds + "s";
        }
    }

    record Flow() implements LiveKey {
        @Override
        public String label() {
            return "flow";
        }
    }

    Flow FLOW = new Flow();
}
```

`LiveQueries.java`:
```java
package com.joxette.telemetry.read;

import java.time.Instant;
import java.util.List;

/** What {@link TelemetryLiveHub} needs from the lake. Each call may throw UpstreamUnavailableException. */
public interface LiveQueries {

    /** Latest snapshot id of the telemetry lake; cheap, used for change detection. */
    long snapshotId();

    /** Non-empty buckets among the two trailing buckets (previous + current) at {@code now}. */
    List<SeriesBucket> seriesTail(LiveKey.Series key, Instant now);

    FlowGraph flow(Instant from, Instant to);
}
```

`FlowNode.java`:
```java
package com.joxette.telemetry.read;

/** {@code kind} is "instance", "topic" or "table"; {@code id} is "<kind>:<label>". */
public record FlowNode(String id, String kind, String label) {}
```

`FlowEdge.java`:
```java
package com.joxette.telemetry.read;

/**
 * {@code id} is "<source>-><target>". {@code recordsPerSec} is the write rate for an
 * instance→topic edge and null for topic→table edges (spans give the edge, not its rate).
 */
public record FlowEdge(String id, String source, String target, Double recordsPerSec) {}
```

`FlowGraph.java`:
```java
package com.joxette.telemetry.read;

import java.time.Instant;
import java.util.List;

public record FlowGraph(Instant from, Instant to, List<FlowNode> nodes, List<FlowEdge> edges) {

    /** Same nodes and edges, ignoring the window: what decides whether a live push is needed. */
    public boolean sameContent(FlowGraph other) {
        return other != null && nodes.equals(other.nodes) && edges.equals(other.edges);
    }
}
```

- [ ] **Step 5: Write `TelemetrySql` (metric part, with the trace and flow builders that Task 4 tests).** `TelemetrySql.java`:
```java
package com.joxette.telemetry.read;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;

import static com.joxette.telemetry.read.SqlVariables.ref;

/**
 * Every telemetry query. {@code prefix} is the schema the otlp tables live in:
 * {@value #QUACK_PREFIX} over Quack, {@code main} for the local unit-test lake.
 * All user input is bound with {@link SqlVariables}; only validated ints are inlined.
 */
public final class TelemetrySql {

    public static final String QUACK_PREFIX = TelemetryQueryClient.ALIAS + ".tlake.main";
    static final String EPOCH = "TIMESTAMP '1970-01-01 00:00:00'";

    private final String prefix;

    public TelemetrySql(String prefix) {
        if (!prefix.matches("[a-z_][a-z0-9_.]*")) throw new IllegalArgumentException("Bad table prefix: " + prefix);
        this.prefix = prefix;
    }

    /** {@code SELECT max(snapshot_id)} of the lake catalog (prefix without {@code .main}). */
    public SqlQuery snapshotId() {
        if (!prefix.endsWith(".main")) throw new IllegalStateException("No lake catalog for prefix " + prefix);
        String catalog = prefix.substring(0, prefix.length() - ".main".length());
        return new SqlQuery("SELECT max(snapshot_id) FROM " + catalog + ".snapshots()", Map.of());
    }

    /** One row (kind, unit, source) for the first table holding {@code name} in the window, or none. */
    public SqlQuery metricKind(String name, Instant scanFrom, Instant to) {
        Map<String, Object> p = new LinkedHashMap<>();
        String sumWhere = filter(p, name, Map.of(), scanFrom, to);
        String sql = """
                SELECT kind, unit, source FROM (
                  SELECT CASE WHEN bool_or(m.is_monotonic) THEN 'COUNTER' ELSE 'GAUGE' END AS kind,
                         any_value(m.unit) AS unit, 'sum' AS source, count(*) AS n, 1 AS pref
                  FROM %1$s.otlp_metrics_sum m%2$s
                  UNION ALL
                  SELECT 'GAUGE', any_value(m.unit), 'gauge', count(*), 2 FROM %1$s.otlp_metrics_gauge m%2$s
                  UNION ALL
                  SELECT 'HISTOGRAM', any_value(m.unit), 'histogram', count(*), 3 FROM %1$s.otlp_metrics_histogram m%2$s
                ) WHERE n > 0 ORDER BY pref LIMIT 1
                """.formatted(prefix, sumWhere);
        return new SqlQuery(sql, p);
    }

    /** Monotonic cumulative sum → per-second rate per bucket. */
    public SqlQuery counterSeries(MetricSeriesQuery q, Instant scanFrom) {
        Map<String, Object> p = new LinkedHashMap<>();
        String where = filter(p, q.name(), q.tags(), scanFrom, q.to());
        p.put("from", q.from());
        p.put("step", q.stepSeconds());
        String sql = """
                WITH pts AS (
                  SELECT DISTINCT m.service_instance_id AS sid, m.metric_attributes AS attrs,
                         m.start_time_unix_nano AS st, m.time_unix_nano AS ts,
                         coalesce(m.double_value, CAST(m.int_value AS DOUBLE)) AS v
                  FROM %s.otlp_metrics_sum m%s
                ), deltas AS (%s)
                SELECT time_bucket(to_seconds(%s), ts, %s) AS t,
                       sum(d) / %s AS value, CAST(NULL AS DOUBLE) AS min, CAST(NULL AS DOUBLE) AS max
                FROM deltas WHERE ts >= %s AND d IS NOT NULL
                GROUP BY 1 ORDER BY 1
                """.formatted(prefix, where, deltas("v", "d"), ref("step"), EPOCH, ref("step"), ref("from"));
        return new SqlQuery(sql, p);
    }

    /** Gauge (or non-monotonic sum) → avg/min/max per bucket. {@code table} is the source table. */
    public SqlQuery gaugeSeries(MetricSeriesQuery q, String table) {
        if (!table.equals("otlp_metrics_gauge") && !table.equals("otlp_metrics_sum")) {
            throw new IllegalArgumentException("Not a gauge table: " + table);
        }
        Map<String, Object> p = new LinkedHashMap<>();
        String where = filter(p, q.name(), q.tags(), q.from(), q.to());
        p.put("step", q.stepSeconds());
        String sql = """
                WITH pts AS (
                  SELECT DISTINCT m.service_instance_id AS sid, m.metric_attributes AS attrs, m.time_unix_nano AS ts,
                         coalesce(m.double_value, CAST(m.int_value AS DOUBLE)) AS v
                  FROM %s.%s m%s
                )
                SELECT time_bucket(to_seconds(%s), ts, %s) AS t, avg(v) AS value, min(v) AS min, max(v) AS max
                FROM pts GROUP BY 1 ORDER BY 1
                """.formatted(prefix, table, where, ref("step"), EPOCH);
        return new SqlQuery(sql, p);
    }

    /** Cumulative histogram → mean (Δsum / Δcount) per bucket. */
    public SqlQuery histogramSeries(MetricSeriesQuery q, Instant scanFrom) {
        Map<String, Object> p = new LinkedHashMap<>();
        String where = filter(p, q.name(), q.tags(), scanFrom, q.to());
        p.put("from", q.from());
        p.put("step", q.stepSeconds());
        String sql = """
                WITH pts AS (
                  SELECT DISTINCT m.service_instance_id AS sid, m.metric_attributes AS attrs,
                         m.start_time_unix_nano AS st, m.time_unix_nano AS ts,
                         CAST(m."count" AS DOUBLE) AS c, m."sum" AS s
                  FROM %s.otlp_metrics_histogram m%s
                ), deltas AS (
                  SELECT ts,
                    CASE WHEN prev_c IS NULL THEN CASE WHEN st >= %s THEN c END
                         WHEN c < prev_c OR st IS DISTINCT FROM prev_st THEN c
                         ELSE c - prev_c END AS dc,
                    CASE WHEN prev_c IS NULL THEN CASE WHEN st >= %s THEN s END
                         WHEN c < prev_c OR st IS DISTINCT FROM prev_st THEN s
                         ELSE s - prev_s END AS ds
                  FROM (SELECT *, lag(c) OVER w AS prev_c, lag(s) OVER w AS prev_s, lag(st) OVER w AS prev_st
                        FROM pts WINDOW w AS (PARTITION BY sid, attrs ORDER BY ts))
                )
                SELECT time_bucket(to_seconds(%s), ts, %s) AS t,
                       sum(ds) / nullif(sum(dc), 0) AS value, CAST(NULL AS DOUBLE) AS min, CAST(NULL AS DOUBLE) AS max
                FROM deltas WHERE ts >= %s AND dc IS NOT NULL
                GROUP BY 1 ORDER BY 1
                """.formatted(prefix, where, ref("scan_from"), ref("scan_from"), ref("step"), EPOCH, ref("from"));
        return new SqlQuery(sql, p);
    }

    /** All spans of one trace, oldest first, at most {@code maxRows}. */
    public SqlQuery trace(String traceId, int maxRows) {
        String sql = """
                SELECT span_id, parent_span_id, name, service_instance_id, kind, status_code, status_status_message,
                       start_time_unix_nano, duration_time_unix_nano, span_attributes, events_json
                FROM %s.otlp_traces WHERE trace_id = %s
                ORDER BY start_time_unix_nano, span_id LIMIT %d
                """.formatted(prefix, ref("trace_id"), maxRows);
        return new SqlQuery(sql, Map.of("trace_id", traceId));
    }

    /** Root spans in [from, to), newest first; {@code name} null means all. */
    public SqlQuery traceList(Instant from, Instant to, String name, int limit) {
        Map<String, Object> p = new LinkedHashMap<>();
        p.put("from", from);
        p.put("to", to);
        String nameFilter = "";
        if (name != null) {
            p.put("name", name);
            nameFilter = " AND name = " + ref("name");
        }
        String sql = """
                SELECT trace_id, name, service_instance_id, status_code, start_time_unix_nano, duration_time_unix_nano,
                       json_extract_string(span_attributes, '$."joxette.run.id"') AS run_id
                FROM %s.otlp_traces
                WHERE (parent_span_id IS NULL OR parent_span_id = '')
                  AND start_time_unix_nano >= %s AND start_time_unix_nano < %s%s
                ORDER BY start_time_unix_nano DESC LIMIT %d
                """.formatted(prefix, ref("from"), ref("to"), nameFilter, limit);
        return new SqlQuery(sql, p);
    }

    /** (instance, topic, tables, spans) from joxette.write spans in [from, to). */
    public SqlQuery flowStructure(Instant from, Instant to) {
        String sql = """
                SELECT service_instance_id AS instance,
                       json_extract_string(span_attributes, '$.topic') AS topic,
                       json_extract_string(span_attributes, '$.tables') AS tables,
                       count(*) AS spans
                FROM %s.otlp_traces
                WHERE name = 'joxette.write' AND start_time_unix_nano >= %s AND start_time_unix_nano < %s
                GROUP BY ALL
                """.formatted(prefix, ref("from"), ref("to"));
        Map<String, Object> p = new LinkedHashMap<>();
        p.put("from", from);
        p.put("to", to);
        return new SqlQuery(sql, p);
    }

    /** (instance, topic, records) written in [from, to) from the cumulative written counter. */
    public SqlQuery flowRecords(Instant from, Instant to, Instant scanFrom) {
        Map<String, Object> p = new LinkedHashMap<>();
        String where = filter(p, TelemetryMetricNames.MESSAGES_WRITTEN, Map.of(), scanFrom, to);
        p.put("from", from);
        String sql = """
                WITH pts AS (
                  SELECT DISTINCT m.service_instance_id AS sid, m.metric_attributes AS attrs,
                         m.start_time_unix_nano AS st, m.time_unix_nano AS ts,
                         coalesce(m.double_value, CAST(m.int_value AS DOUBLE)) AS v
                  FROM %s.otlp_metrics_sum m%s
                ), deltas AS (%s)
                SELECT sid AS instance, json_extract_string(attrs, '$.topic') AS topic, sum(d) AS records
                FROM deltas WHERE ts >= %s AND d IS NOT NULL
                GROUP BY ALL
                """.formatted(prefix, where, deltas("v", "d"), ref("from"));
        return new SqlQuery(sql, p);
    }

    /**
     * Per-series deltas of a cumulative value column. A point with no predecessor counts in
     * full only if its series started inside the scan window; a drop or a new start time is
     * a reset, whose delta is the new value.
     */
    private static String deltas(String value, String delta) {
        return """
                  SELECT sid, attrs, ts,
                         CASE WHEN prev_v IS NULL THEN CASE WHEN st >= %3$s THEN %1$s END
                              WHEN %1$s < prev_v OR st IS DISTINCT FROM prev_st THEN %1$s
                              ELSE %1$s - prev_v END AS %2$s
                  FROM (SELECT *, lag(%1$s) OVER w AS prev_v, lag(st) OVER w AS prev_st FROM pts
                        WINDOW w AS (PARTITION BY sid, attrs ORDER BY ts))
                """.formatted(value, delta, ref("scan_from"));
    }

    /** WHERE clause on alias {@code m}; binds name, scan_from, to and the tags. */
    private static String filter(Map<String, Object> p, String name, Map<String, String> tags, Instant scanFrom, Instant to) {
        StringBuilder sql = new StringBuilder()
                .append(" WHERE m.name = ").append(ref("name"))
                .append(" AND m.time_unix_nano >= ").append(ref("scan_from"))
                .append(" AND m.time_unix_nano < ").append(ref("to"));
        p.put("name", name);
        p.put("scan_from", scanFrom);
        p.put("to", to);
        int i = 0;
        for (Map.Entry<String, String> tag : new TreeMap<>(tags).entrySet()) {
            String value = "tag" + i + "_value";
            if (tag.getKey().equals(MetricSeriesQuery.INSTANCE_TAG)) {
                sql.append(" AND m.service_instance_id = ").append(ref(value));
            } else {
                String path = "tag" + i + "_path";
                sql.append(" AND json_extract_string(m.metric_attributes, ").append(ref(path)).append(") = ").append(ref(value));
                p.put(path, "$.\"" + tag.getKey() + "\"");
            }
            p.put(value, tag.getValue());
            i++;
        }
        return sql.toString();
    }
}
```

Also create `TelemetryMetricNames.java`:
```java
package com.joxette.telemetry.read;

/**
 * Metric names the read side depends on, as exported over OTLP by Micrometer (dotted).
 * If a smoke query shows different names, fix them here only.
 */
public final class TelemetryMetricNames {
    public static final String MESSAGES_WRITTEN = "joxette.messages.written";

    private TelemetryMetricNames() {}
}
```

- [ ] **Step 6: Write `TelemetryQueryService` (series part; Task 4 replaces the two stubs).** `TelemetryQueryService.java`:
```java
package com.joxette.telemetry.read;

import tools.jackson.databind.ObjectMapper;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Turns telemetry-lake rows into API DTOs. All queries go through {@link TelemetryQueryExecutor}. */
public class TelemetryQueryService implements LiveQueries {

    /** Extra history scanned before {@code from} so the first counter point has a baseline. */
    static final Duration COUNTER_LOOKBACK = Duration.ofSeconds(60);

    private final TelemetryQueryExecutor executor;
    private final TelemetrySql sql;
    private final ObjectMapper json;

    public TelemetryQueryService(TelemetryQueryExecutor executor, TelemetrySql sql, ObjectMapper json) {
        this.executor = executor;
        this.sql = sql;
        this.json = json;
    }

    private record KindInfo(MetricKind kind, String unit, String source) {}

    public MetricSeries series(MetricSeriesQuery q) {
        KindInfo kind = kind(q);
        List<SeriesBucket> data = kind == null ? List.of() : rawBuckets(q, kind);
        return new MetricSeries(q.name(), q.tags(), kind == null ? null : kind.kind(), kind == null ? null : kind.unit(),
                q.stepSeconds(), q.from(), q.to(), fillGaps(q, data));
    }

    @Override
    public List<SeriesBucket> seriesTail(LiveKey.Series key, Instant now) {
        long step = key.stepSeconds();
        Instant end = MetricSeriesQuery.floor(now, step).plusSeconds(step);
        MetricSeriesQuery q = new MetricSeriesQuery(key.name(), key.tags(), end.minusSeconds(2 * step), end, step);
        KindInfo kind = kind(q);
        return kind == null ? List.of() : rawBuckets(q, kind);
    }

    @Override
    public long snapshotId() {
        return executor.query(sql.snapshotId(), rs -> rs.next() ? rs.getLong(1) : 0L);
    }

    @Override
    public FlowGraph flow(Instant from, Instant to) {
        throw new UnsupportedOperationException("Task 4");
    }

    private KindInfo kind(MetricSeriesQuery q) {
        return executor.query(sql.metricKind(q.name(), q.from().minus(COUNTER_LOOKBACK), q.to()), rs -> rs.next()
                ? new KindInfo(MetricKind.valueOf(rs.getString("kind")), blankToNull(rs.getString("unit")),
                        rs.getString("source"))
                : null);
    }

    private List<SeriesBucket> rawBuckets(MetricSeriesQuery q, KindInfo kind) {
        SqlQuery query = switch (kind.kind()) {
            case COUNTER -> sql.counterSeries(q, q.from().minus(COUNTER_LOOKBACK));
            case GAUGE -> sql.gaugeSeries(q, kind.source().equals("sum") ? "otlp_metrics_sum" : "otlp_metrics_gauge");
            case HISTOGRAM -> sql.histogramSeries(q, q.from().minus(COUNTER_LOOKBACK));
        };
        return executor.query(query, rs -> {
            List<SeriesBucket> out = new ArrayList<>();
            while (rs.next()) {
                Double value = nullableDouble(rs, "value");
                if (value == null) continue;
                out.add(new SeriesBucket(instant(rs, "t"), value, nullableDouble(rs, "min"), nullableDouble(rs, "max")));
            }
            return out;
        });
    }

    private static List<SeriesBucket> fillGaps(MetricSeriesQuery q, List<SeriesBucket> data) {
        Map<Instant, SeriesBucket> byTime = new HashMap<>();
        data.forEach(b -> byTime.put(b.t(), b));
        List<SeriesBucket> out = new ArrayList<>();
        for (Instant t = q.from(); t.isBefore(q.to()); t = t.plusSeconds(q.stepSeconds())) {
            SeriesBucket b = byTime.get(t);
            out.add(b != null ? b : new SeriesBucket(t, null, null, null));
        }
        return out;
    }

    static Instant instant(ResultSet rs, String col) throws SQLException {
        LocalDateTime t = rs.getObject(col, LocalDateTime.class);
        return t == null ? null : t.toInstant(ZoneOffset.UTC);
    }

    static Double nullableDouble(ResultSet rs, String col) throws SQLException {
        double v = rs.getDouble(col);
        return rs.wasNull() ? null : v;
    }

    static String blankToNull(String s) {
        return s == null || s.isBlank() ? null : s;
    }
}
```

- [ ] **Step 7: Run the tests and see them pass.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='MetricSeriesQueryTest,TelemetryQueryServiceSeriesTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: BUILD SUCCESS. Every counter expectation (1.0, 10.0, 5.0) matches the prototype run of this SQL against a real otlp lake on DuckDB 2.0.1.

- [ ] **Step 8: Commit.**
```bash
git add joxette-service/src/main/java/com/joxette/telemetry/read/MetricKind.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/MetricSeriesQuery.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/SeriesBucket.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/MetricSeries.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/TelemetrySql.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/TelemetryMetricNames.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/LiveKey.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/LiveQueries.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/FlowNode.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/FlowEdge.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/FlowGraph.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/TelemetryQueryService.java \
  joxette-service/src/test/java/com/joxette/telemetry/read/support/LocalTelemetryLake.java \
  joxette-service/src/test/java/com/joxette/telemetry/read/MetricSeriesQueryTest.java \
  joxette-service/src/test/java/com/joxette/telemetry/read/TelemetryQueryServiceSeriesTest.java
git commit -m "Telemetry read side: metric series with counter rates, gauge avg/min/max, histogram mean and gaps

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 4: Traces (tree and list) and the flow graph

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/telemetry/read/SpanNode.java`, `TraceView.java`, `TraceSummary.java`, `TelemetryRequests.java`
- Modify: `joxette-service/src/main/java/com/joxette/telemetry/read/TelemetryQueryService.java`
- Modify: `joxette-service/src/main/java/com/joxette/api/error/ResourceNotFoundException.java`
- Test: `joxette-service/src/test/java/com/joxette/telemetry/read/TelemetryQueryServiceTraceFlowTest.java`

**Interfaces:**
- Consumes: `TelemetrySql.trace/traceList/flowStructure/flowRecords` (Task 3), `LocalTelemetryLake` (Task 3).
- Produces:
  - `public record SpanNode(String spanId, String parentSpanId, String name, String instanceId, String kind, String status, String statusMessage, Instant startTime, long startOffsetNanos, long durationNanos, Map<String,Object> attributes, List<Map<String,Object>> events, List<SpanNode> children)`
  - `public record TraceView(String traceId, Instant startTime, long durationNanos, int spanCount, boolean truncated, List<SpanNode> roots)`
  - `public record TraceSummary(String traceId, String name, String instanceId, String status, Instant startTime, long durationNanos, Long runId)`
  - `TelemetryQueryService.trace(String traceId)`, `.traces(Instant from, Instant to, String name, int limit)`, `.flow(Instant from, Instant to)`
  - `TelemetryRequests.traceId(String)`, `.window(Instant, Instant)`, `.limit(Integer)`, `.spanName(String)`, with `DEFAULT_TRACE_LIMIT = 100` and `MAX_TRACE_LIMIT = 1000`.
  - `ResourceNotFoundException.trace(String)`
- Status strings: `UNSET`, `OK`, `ERROR`. Kind strings: `UNSPECIFIED`, `INTERNAL`, `SERVER`, `CLIENT`, `PRODUCER`, `CONSUMER`.

- [ ] **Step 1: Write the failing test.** `TelemetryQueryServiceTraceFlowTest.java`:
```java
package com.joxette.telemetry.read;

import com.joxette.api.error.ResourceNotFoundException;
import com.joxette.api.error.ValidationException;
import com.joxette.telemetry.read.support.LocalTelemetryLake;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TelemetryQueryServiceTraceFlowTest {

    static final String TRACE = "0af7651916cd43dd8448eb211c80319c";
    static final String OTHER = "1bf7651916cd43dd8448eb211c80319d";

    LocalTelemetryLake lake;
    TelemetryQueryService service;

    @BeforeEach
    void setUp() throws Exception {
        lake = LocalTelemetryLake.create();
        service = new TelemetryQueryService(lake, new TelemetrySql("main"), JsonMapper.builder().build());
    }

    @AfterEach
    void tearDown() throws Exception {
        lake.close();
    }

    private static Instant at(String hms) {
        return Instant.parse("2026-12-05T" + hms + "Z");
    }

    @Test
    void traceNestsChildrenUnderParentsOrderedByStart() throws Exception {
        lake.span(TRACE, "s1", null, "joxette.batch", "h:1", at("10:00:00"), 10_000_000, 0, "{\"topic\":\"orders\",\"records\":\"3\"}");
        lake.span(TRACE, "s3", "s1", "joxette.write", "h:1", at("10:00:00.006"), 3_000_000, 2, "{\"topic\":\"orders\",\"rows\":3}");
        lake.span(TRACE, "s2", "s1", "joxette.route", "h:1", at("10:00:00.001"), 2_000_000, 1, "{\"topic\":\"orders\"}");

        TraceView view = service.trace(TRACE);

        assertThat(view.spanCount()).isEqualTo(3);
        assertThat(view.durationNanos()).isEqualTo(10_000_000);
        assertThat(view.truncated()).isFalse();
        assertThat(view.roots()).singleElement().satisfies(root -> {
            assertThat(root.name()).isEqualTo("joxette.batch");
            assertThat(root.kind()).isEqualTo("INTERNAL");
            assertThat(root.attributes()).containsEntry("records", "3");
            assertThat(root.children()).extracting(SpanNode::name).containsExactly("joxette.route", "joxette.write");
            SpanNode write = root.children().get(1);
            assertThat(write.status()).isEqualTo("ERROR");
            assertThat(write.statusMessage()).isEqualTo("boom");
            assertThat(write.startOffsetNanos()).isEqualTo(6_000_000);
            assertThat(write.attributes()).containsEntry("rows", 3);
        });
    }

    @Test
    void aSpanWhoseParentIsMissingBecomesARoot() throws Exception {
        lake.span(TRACE, "s1", null, "joxette.batch", "h:1", at("10:00:00"), 1_000, 0, "{}");
        lake.span(TRACE, "s9", "gone", "joxette.write", "h:1", at("10:00:01"), 1_000, 0, "{}");

        assertThat(service.trace(TRACE).roots()).extracting(SpanNode::name).containsExactly("joxette.batch", "joxette.write");
    }

    @Test
    void anUnknownTraceIsNotFound() {
        assertThatThrownBy(() -> service.trace(TRACE)).isInstanceOf(ResourceNotFoundException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "xyz", "0AF7651916CD43DD8448EB211C80319C", "0af7651916cd43dd8448eb211c80319"})
    void traceIdMustBe32LowercaseHex(String id) {
        assertThatThrownBy(() -> TelemetryRequests.traceId(id)).isInstanceOf(ValidationException.class);
    }

    @Test
    void traceListReturnsRootSpansNewestFirstWithRunIdAndNameFilter() throws Exception {
        lake.span(TRACE, "a", null, "joxette.compaction", "h:1", at("10:00:00"), 5_000, 0, "{\"joxette.run.id\":\"42\"}");
        lake.span(OTHER, "b", null, "joxette.batch", "h:2", at("10:00:30"), 5_000, 2, "{}");
        lake.span(OTHER, "c", "b", "joxette.write", "h:2", at("10:00:31"), 5_000, 0, "{}");

        List<TraceSummary> all = service.traces(at("09:59:00"), at("10:01:00"), null, 100);
        assertThat(all).extracting(TraceSummary::traceId).containsExactly(OTHER, TRACE);
        assertThat(all.getFirst().status()).isEqualTo("ERROR");
        assertThat(all.get(1).runId()).isEqualTo(42L);
        assertThat(all.getFirst().runId()).isNull();

        assertThat(service.traces(at("09:59:00"), at("10:01:00"), "joxette.compaction", 100))
                .extracting(TraceSummary::name).containsExactly("joxette.compaction");
    }

    @Test
    void flowHasInstanceTopicAndTableEdgesWithWriteRates() throws Exception {
        Instant start = at("09:00:00");
        lake.sum(at("10:00:00"), start, TelemetryMetricNames.MESSAGES_WRITTEN, 1000, "h:1", "{\"topic\":\"orders\"}", true);
        lake.sum(at("10:00:30"), start, TelemetryMetricNames.MESSAGES_WRITTEN, 1300, "h:1", "{\"topic\":\"orders\"}", true);
        lake.span(TRACE, "w", null, "joxette.write", "h:1", at("10:00:10"), 1_000, 0,
                "{\"topic\":\"orders\",\"tables\":\"entity_order,general_orders\"}");

        FlowGraph g = service.flow(at("10:00:00"), at("10:01:00"));

        assertThat(g.nodes()).extracting(FlowNode::id).containsExactly(
                "instance:h:1", "table:entity_order", "table:general_orders", "topic:orders");
        assertThat(g.edges()).containsExactly(
                new FlowEdge("instance:h:1->topic:orders", "instance:h:1", "topic:orders", 5.0),
                new FlowEdge("topic:orders->table:entity_order", "topic:orders", "table:entity_order", null),
                new FlowEdge("topic:orders->table:general_orders", "topic:orders", "table:general_orders", null));
    }

    @Test
    void flowWindowMustBeOrdered() {
        assertThatThrownBy(() -> TelemetryRequests.window(at("10:01:00"), at("10:00:00")))
                .isInstanceOf(ValidationException.class);
    }
}
```
The counter rate: 300 records in a 60 s window gives 5.0/s. The 10:00:00 point has no baseline in the scan window (start 09:00 < scan_from 09:59:00), so it contributes nothing, and 10:00:30 contributes +300.

- [ ] **Step 2: Run it and see it fail.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest=TelemetryQueryServiceTraceFlowTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: compilation failure: `cannot find symbol` for `TraceView`, `SpanNode`, `TraceSummary` and `TelemetryRequests`.

- [ ] **Step 3: Write the DTOs and request validation.**

`SpanNode.java`:
```java
package com.joxette.telemetry.read;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/** One span in a trace tree. {@code startOffsetNanos} is relative to the trace start. */
public record SpanNode(String spanId, String parentSpanId, String name, String instanceId, String kind,
                       String status, String statusMessage, Instant startTime, long startOffsetNanos,
                       long durationNanos, Map<String, Object> attributes, List<Map<String, Object>> events,
                       List<SpanNode> children) {}
```

`TraceView.java`:
```java
package com.joxette.telemetry.read;

import java.time.Instant;
import java.util.List;

/** A whole trace for the waterfall view. {@code truncated} when it had more than 10,000 spans. */
public record TraceView(String traceId, Instant startTime, long durationNanos, int spanCount,
                        boolean truncated, List<SpanNode> roots) {}
```

`TraceSummary.java`:
```java
package com.joxette.telemetry.read;

import java.time.Instant;

/** A root span. {@code runId} is the history-table id of maintenance runs ({@code joxette.run.id}). */
public record TraceSummary(String traceId, String name, String instanceId, String status,
                           Instant startTime, long durationNanos, Long runId) {}
```

`TelemetryRequests.java`:
```java
package com.joxette.telemetry.read;

import com.joxette.api.error.ValidationException;

import java.time.Instant;
import java.util.regex.Pattern;

/** Request validation for /v1/telemetry; failures are 400 ProblemDetails. */
public final class TelemetryRequests {

    public static final int DEFAULT_TRACE_LIMIT = 100;
    public static final int MAX_TRACE_LIMIT = 1000;
    private static final Pattern TRACE_ID = Pattern.compile("[0-9a-f]{32}");
    private static final Pattern SPAN_NAME = Pattern.compile("[A-Za-z0-9_.\\-]{1,200}");

    private TelemetryRequests() {}

    public static String traceId(String id) {
        if (id == null || !TRACE_ID.matcher(id).matches()) {
            throw ValidationException.field("traceId", "must be 32 lowercase hex characters");
        }
        return id;
    }

    public static void window(Instant from, Instant to) {
        if (from == null) throw ValidationException.field("from", "is required (ISO-8601 instant)");
        if (to == null) throw ValidationException.field("to", "is required (ISO-8601 instant)");
        if (!from.isBefore(to)) throw ValidationException.field("from", "must be before 'to'");
    }

    public static int limit(Integer limit) {
        if (limit == null) return DEFAULT_TRACE_LIMIT;
        if (limit < 1 || limit > MAX_TRACE_LIMIT) {
            throw ValidationException.field("limit", "must be between 1 and " + MAX_TRACE_LIMIT);
        }
        return limit;
    }

    /** Null or blank means "all names". */
    public static String spanName(String name) {
        if (name == null || name.isBlank()) return null;
        if (!SPAN_NAME.matcher(name).matches()) throw ValidationException.field("name", "must match [A-Za-z0-9_.-]{1,200}");
        return name;
    }
}
```

In `ResourceNotFoundException.java`, after `exportJob(...)`, add:
```java
    public static ResourceNotFoundException trace(String traceId) {
        return new ResourceNotFoundException("Trace not found: " + traceId);
    }
```

- [ ] **Step 4: Implement traces and flow in `TelemetryQueryService`.**

Add these imports:
```java
import com.joxette.api.error.ResourceNotFoundException;
import tools.jackson.core.JacksonException;
import tools.jackson.core.type.TypeReference;

import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Set;
import java.util.TreeMap;
```

Add these constants after `COUNTER_LOOKBACK`:
```java
    /** Spans read per trace; one more is fetched to detect truncation. */
    static final int MAX_TRACE_SPANS = 10_000;
    /** The flow map's structure (edges from sampled spans) looks back at least this far. */
    static final Duration FLOW_STRUCTURE_MIN = Duration.ofMinutes(15);
    private static final String[] KINDS = {"UNSPECIFIED", "INTERNAL", "SERVER", "CLIENT", "PRODUCER", "CONSUMER"};
    private static final String[] STATUSES = {"UNSET", "OK", "ERROR"};
    private static final TypeReference<Map<String, Object>> MAP = new TypeReference<>() {};
    private static final TypeReference<List<Map<String, Object>>> LIST = new TypeReference<>() {};
```

Replace the `flow(...)` stub with the following, and add the trace methods and helpers:
```java
    private record SpanRow(String spanId, String parentSpanId, String name, String instanceId, int kind, int status,
                           String statusMessage, Instant start, long durationNanos, String attributes, String events) {}

    public TraceView trace(String traceId) {
        List<SpanRow> rows = executor.query(sql.trace(traceId, MAX_TRACE_SPANS + 1), rs -> {
            List<SpanRow> out = new ArrayList<>();
            while (rs.next()) {
                out.add(new SpanRow(rs.getString("span_id"), blankToNull(rs.getString("parent_span_id")),
                        rs.getString("name"), rs.getString("service_instance_id"), rs.getInt("kind"),
                        rs.getInt("status_code"), rs.getString("status_status_message"),
                        instant(rs, "start_time_unix_nano"), rs.getLong("duration_time_unix_nano"),
                        rs.getString("span_attributes"), rs.getString("events_json")));
            }
            return out;
        });
        if (rows.isEmpty()) throw ResourceNotFoundException.trace(traceId);
        boolean truncated = rows.size() > MAX_TRACE_SPANS;
        if (truncated) rows = rows.subList(0, MAX_TRACE_SPANS);

        Instant start = rows.stream().map(SpanRow::start).min(Comparator.naturalOrder()).orElseThrow();
        long end = rows.stream().mapToLong(r -> nanosSince(start, r.start()) + r.durationNanos()).max().orElse(0);
        Set<String> ids = new HashSet<>();
        rows.forEach(r -> ids.add(r.spanId()));
        Map<String, List<SpanRow>> children = new HashMap<>();
        List<SpanRow> roots = new ArrayList<>();
        for (SpanRow r : rows) {
            if (r.parentSpanId() == null || !ids.contains(r.parentSpanId())) roots.add(r);
            else children.computeIfAbsent(r.parentSpanId(), k -> new ArrayList<>()).add(r);
        }
        List<SpanNode> rootNodes = roots.stream().sorted(SPAN_ORDER).map(r -> node(r, start, children)).toList();
        return new TraceView(traceId, start, end, rows.size(), truncated, rootNodes);
    }

    public List<TraceSummary> traces(Instant from, Instant to, String name, int limit) {
        return executor.query(sql.traceList(from, to, name, limit), rs -> {
            List<TraceSummary> out = new ArrayList<>();
            while (rs.next()) {
                String runId = rs.getString("run_id");
                out.add(new TraceSummary(rs.getString("trace_id"), rs.getString("name"),
                        rs.getString("service_instance_id"), status(rs.getInt("status_code")),
                        instant(rs, "start_time_unix_nano"), rs.getLong("duration_time_unix_nano"),
                        runId == null || runId.isBlank() ? null : Long.valueOf(runId)));
            }
            return out;
        });
    }

    @Override
    public FlowGraph flow(Instant from, Instant to) {
        Duration window = Duration.between(from, to);
        Instant structureFrom = to.minus(window.compareTo(FLOW_STRUCTURE_MIN) > 0 ? window : FLOW_STRUCTURE_MIN);
        record Structure(String instance, String topic, String tables) {}
        record Records(String instance, String topic, double records) {}

        List<Records> records = executor.query(sql.flowRecords(from, to, from.minus(COUNTER_LOOKBACK)), rs -> {
            List<Records> out = new ArrayList<>();
            while (rs.next()) out.add(new Records(rs.getString("instance"), rs.getString("topic"), rs.getDouble("records")));
            return out;
        });
        List<Structure> structure = executor.query(sql.flowStructure(structureFrom, to), rs -> {
            List<Structure> out = new ArrayList<>();
            while (rs.next()) out.add(new Structure(rs.getString("instance"), rs.getString("topic"), rs.getString("tables")));
            return out;
        });

        double seconds = Math.max(1.0, window.toMillis() / 1000.0);
        TreeMap<String, FlowNode> nodes = new TreeMap<>();
        Map<String, FlowEdge> edges = new LinkedHashMap<>();
        for (Records r : records) {
            if (r.topic() == null) continue;
            String instance = node(nodes, "instance", r.instance() == null ? "unknown" : r.instance());
            String topic = node(nodes, "topic", r.topic());
            edges.put(instance + "->" + topic, new FlowEdge(instance + "->" + topic, instance, topic, r.records() / seconds));
        }
        for (Structure s : structure) {
            if (s.topic() == null) continue;
            String instance = node(nodes, "instance", s.instance() == null ? "unknown" : s.instance());
            String topic = node(nodes, "topic", s.topic());
            edges.putIfAbsent(instance + "->" + topic, new FlowEdge(instance + "->" + topic, instance, topic, null));
            if (s.tables() == null) continue;
            for (String table : s.tables().split(",")) {
                if (table.isBlank()) continue;
                String t = node(nodes, "table", table.strip());
                edges.putIfAbsent(topic + "->" + t, new FlowEdge(topic + "->" + t, topic, t, null));
            }
        }
        List<FlowEdge> sorted = edges.values().stream().sorted(Comparator.comparing(FlowEdge::id)).toList();
        return new FlowGraph(from, to, List.copyOf(nodes.values()), sorted);
    }

    private static final Comparator<SpanRow> SPAN_ORDER =
            Comparator.comparing(SpanRow::start).thenComparing(SpanRow::spanId);

    private SpanNode node(SpanRow r, Instant traceStart, Map<String, List<SpanRow>> children) {
        List<SpanNode> kids = children.getOrDefault(r.spanId(), List.of()).stream()
                .sorted(SPAN_ORDER).map(c -> node(c, traceStart, children)).toList();
        return new SpanNode(r.spanId(), r.parentSpanId(), r.name(), r.instanceId(), kind(r.kind()), status(r.status()),
                blankToNull(r.statusMessage()), r.start(), nanosSince(traceStart, r.start()), r.durationNanos(),
                parse(r.attributes(), MAP, Map.of()), parse(r.events(), LIST, List.of()), kids);
    }

    private static String node(Map<String, FlowNode> nodes, String kind, String label) {
        String id = kind + ":" + label;
        nodes.putIfAbsent(id, new FlowNode(id, kind, label));
        return id;
    }

    private <T> T parse(String text, TypeReference<T> type, T empty) {
        if (text == null || text.isBlank()) return empty;
        try {
            return json.readValue(text, type);
        } catch (JacksonException e) {
            return empty;
        }
    }

    private static long nanosSince(Instant start, Instant t) {
        return Duration.between(start, t).toNanos();
    }

    private static String kind(int k) {
        return k >= 0 && k < KINDS.length ? KINDS[k] : "UNSPECIFIED";
    }

    private static String status(int s) {
        return s >= 0 && s < STATUSES.length ? STATUSES[s] : "UNSET";
    }
```

- [ ] **Step 5: Run the tests and see them pass**, the series tests too.
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='TelemetryQueryService*Test' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: BUILD SUCCESS.

- [ ] **Step 6: Commit.**
```bash
git add joxette-service/src/main/java/com/joxette/telemetry/read/SpanNode.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/TraceView.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/TraceSummary.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/TelemetryRequests.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/TelemetryQueryService.java \
  joxette-service/src/main/java/com/joxette/api/error/ResourceNotFoundException.java \
  joxette-service/src/test/java/com/joxette/telemetry/read/TelemetryQueryServiceTraceFlowTest.java
git commit -m "Telemetry read side: span trees, root-span lists and the flow graph

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 5: `TelemetryLiveHub` and `TickScheduler`

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/telemetry/read/LiveEvent.java`, `LiveSubscriber.java`, `LiveSubscription.java`, `TickScheduler.java`, `VirtualThreadTickScheduler.java`, `TelemetryLiveHub.java`
- Test: `joxette-service/src/test/java/com/joxette/telemetry/read/TelemetryLiveHubTest.java`, `VirtualThreadTickSchedulerTest.java`

**Interfaces:**
- Consumes: `LiveQueries`, `LiveKey`, `SeriesBucket`, `FlowGraph` (Task 3); `BackgroundTaskRegistry.submit(String, Runnable)` → `TaskHandle.cancel()`.
- Produces:
  - `public sealed interface LiveEvent` with `Bucket(SeriesBucket)`, `Flow(FlowGraph)`, `Unavailable(String detail)`, `Available()`, `Heartbeat()`, `AVAILABLE`, `HEARTBEAT`.
  - `public interface LiveSubscriber { void send(LiveEvent) throws IOException; void close(); }`
  - `@FunctionalInterface public interface LiveSubscription extends AutoCloseable { void close(); }`
  - `public interface TickScheduler { interface Handle { void cancel(); } Handle schedule(String name, Duration period, Runnable tick); }`. Contract: run `tick` once immediately, then every `period`, until cancelled.
  - `public final class VirtualThreadTickScheduler implements TickScheduler` with `VirtualThreadTickScheduler(BackgroundTaskRegistry)`.
  - `public class TelemetryLiveHub implements SmartLifecycle`:
    - constructor `(LiveQueries, TickScheduler, Clock, Duration tick, Duration idleStop)`;
    - `LiveSubscription subscribe(LiveKey, LiveSubscriber)` and `int pollerCount()`;
    - constants `DEFAULT_TICK = 5s`, `DEFAULT_IDLE_STOP = 30s`, `FLOW_WINDOW = 1m`.

- [ ] **Step 1: Write the failing tests.**

`TelemetryLiveHubTest.java`:
```java
package com.joxette.telemetry.read;

import com.joxette.api.error.UpstreamUnavailableException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

class TelemetryLiveHubTest {

    static final Instant T0 = Instant.parse("2026-12-05T10:00:00Z");
    static final LiveKey.Series SERIES = new LiveKey.Series("joxette.messages.written", Map.of("topic", "orders"), 10);

    FakeQueries queries;
    ManualTickScheduler scheduler;
    MutableClock clock;
    TelemetryLiveHub hub;

    @BeforeEach
    void setUp() {
        queries = new FakeQueries();
        scheduler = new ManualTickScheduler();
        clock = new MutableClock(T0);
        hub = new TelemetryLiveHub(queries, scheduler, clock, TelemetryLiveHub.DEFAULT_TICK, TelemetryLiveHub.DEFAULT_IDLE_STOP);
        hub.start();
    }

    static Stream<LiveKey> keys() {
        return Stream.of(SERIES, LiveKey.FLOW);
    }

    @ParameterizedTest
    @MethodSource("keys")
    void subscribersOfTheSameKeyShareOnePoller(LiveKey key) {
        hub.subscribe(key, new RecordingSubscriber());
        hub.subscribe(key, new RecordingSubscriber());

        assertThat(hub.pollerCount()).isEqualTo(1);
        assertThat(scheduler.active()).isEqualTo(1);
    }

    @Test
    void distinctKeysGetDistinctPollers() {
        hub.subscribe(SERIES, new RecordingSubscriber());
        hub.subscribe(new LiveKey.Series(SERIES.name(), SERIES.tags(), 30), new RecordingSubscriber());
        hub.subscribe(LiveKey.FLOW, new RecordingSubscriber());

        assertThat(hub.pollerCount()).isEqualTo(3);
    }

    @ParameterizedTest
    @CsvSource({"29, 1", "30, 0"})
    void aPollerStopsThirtySecondsAfterItsLastSubscriberLeaves(long secondsLater, int expectedPollers) {
        LiveSubscription a = hub.subscribe(SERIES, new RecordingSubscriber());
        LiveSubscription b = hub.subscribe(SERIES, new RecordingSubscriber());
        a.close();
        b.close();

        clock.advance(Duration.ofSeconds(secondsLater));
        scheduler.tickAll();

        assertThat(hub.pollerCount()).isEqualTo(expectedPollers);
        assertThat(scheduler.active()).isEqualTo(expectedPollers);
    }

    @Test
    void resubscribingWithinTheGraceKeepsThePoller() {
        hub.subscribe(SERIES, new RecordingSubscriber()).close();
        clock.advance(Duration.ofSeconds(20));
        hub.subscribe(SERIES, new RecordingSubscriber());
        clock.advance(Duration.ofSeconds(20));
        scheduler.tickAll();

        assertThat(hub.pollerCount()).isEqualTo(1);
    }

    @Test
    void noSeriesQueryRunsWhileTheSnapshotIdIsUnchanged() {
        hub.subscribe(SERIES, new RecordingSubscriber());

        scheduler.tickAll();
        scheduler.tickAll();
        scheduler.tickAll();

        assertThat(queries.snapshotCalls.get()).isEqualTo(3);
        assertThat(queries.seriesCalls.get()).isEqualTo(1);

        queries.snapshot.incrementAndGet();
        scheduler.tickAll();
        assertThat(queries.seriesCalls.get()).isEqualTo(2);
    }

    @Test
    void onlyNewOrChangedBucketsArePushed() {
        RecordingSubscriber sub = new RecordingSubscriber();
        hub.subscribe(SERIES, sub);
        SeriesBucket b1 = bucket(0, 1.0);
        SeriesBucket b2 = bucket(10, 2.0);
        queries.tail = List.of(b1, b2);
        scheduler.tickAll();
        assertThat(sub.buckets()).containsExactly(b1, b2);

        SeriesBucket b2Changed = bucket(10, 3.0);
        queries.tail = List.of(b1, b2Changed);
        queries.snapshot.incrementAndGet();
        scheduler.tickAll();
        assertThat(sub.buckets()).containsExactly(b1, b2, b2Changed);

        SeriesBucket b3 = bucket(20, 0.5);
        queries.tail = List.of(b2Changed, b3);
        queries.snapshot.incrementAndGet();
        scheduler.tickAll();
        assertThat(sub.buckets()).containsExactly(b1, b2, b2Changed, b3);
    }

    @Test
    void unavailableIsSentOnceAndAvailableOnRecovery() {
        RecordingSubscriber sub = new RecordingSubscriber();
        hub.subscribe(SERIES, sub);
        queries.tail = List.of(bucket(0, 1.0));
        scheduler.tickAll();

        queries.failure = new UpstreamUnavailableException("Telemetry unavailable: connection refused");
        scheduler.tickAll();
        scheduler.tickAll();
        assertThat(sub.ofType(LiveEvent.Unavailable.class)).singleElement()
                .satisfies(u -> assertThat(u.detail()).contains("connection refused"));

        queries.failure = null;
        scheduler.tickAll();
        assertThat(sub.ofType(LiveEvent.Available.class)).hasSize(1);
        assertThat(queries.seriesCalls.get()).isEqualTo(2);  // re-queried after recovery although the snapshot id is unchanged
    }

    @Test
    void aLateSubscriberGetsTheLastStateImmediately() {
        hub.subscribe(LiveKey.FLOW, new RecordingSubscriber());
        scheduler.tickAll();

        RecordingSubscriber late = new RecordingSubscriber();
        hub.subscribe(LiveKey.FLOW, late);

        assertThat(late.ofType(LiveEvent.Flow.class)).singleElement()
                .satisfies(f -> assertThat(f.graph()).isEqualTo(queries.flow));
    }

    @Test
    void aFlowGraphIsPushedOnlyWhenItsContentChanges() {
        RecordingSubscriber sub = new RecordingSubscriber();
        hub.subscribe(LiveKey.FLOW, sub);
        scheduler.tickAll();
        queries.snapshot.incrementAndGet();
        queries.flow = new FlowGraph(T0.plusSeconds(5), T0.plusSeconds(65), queries.flow.nodes(), queries.flow.edges());
        scheduler.tickAll();

        assertThat(sub.ofType(LiveEvent.Flow.class)).hasSize(1);
    }

    @Test
    void aFailingSubscriberIsDroppedAndOthersStillReceive() {
        RecordingSubscriber broken = new RecordingSubscriber();
        broken.fail = true;
        RecordingSubscriber healthy = new RecordingSubscriber();
        hub.subscribe(SERIES, broken);
        hub.subscribe(SERIES, healthy);
        queries.tail = List.of(bucket(0, 1.0));

        scheduler.tickAll();
        clock.advance(Duration.ofSeconds(31));
        scheduler.tickAll();

        assertThat(healthy.buckets()).hasSize(1);
        assertThat(hub.pollerCount()).isEqualTo(1);  // healthy subscriber keeps it alive
    }

    @Test
    void aQuietTickSendsAHeartbeat() {
        RecordingSubscriber sub = new RecordingSubscriber();
        hub.subscribe(SERIES, sub);
        scheduler.tickAll();   // first tick: snapshot new, tail empty → nothing to push
        scheduler.tickAll();

        assertThat(sub.events).allSatisfy(e -> assertThat(e).isInstanceOf(LiveEvent.Heartbeat.class)).hasSize(2);
    }

    @Test
    void stopClosesSubscribersAndCancelsPollers() {
        RecordingSubscriber sub = new RecordingSubscriber();
        hub.subscribe(SERIES, sub);

        hub.stop();

        assertThat(sub.closed).isTrue();
        assertThat(hub.pollerCount()).isZero();
        assertThat(scheduler.active()).isZero();
    }

    // ---- fakes ----

    static SeriesBucket bucket(long offsetSeconds, double value) {
        return new SeriesBucket(T0.plusSeconds(offsetSeconds), value, null, null);
    }

    static final class FakeQueries implements LiveQueries {
        final AtomicLong snapshot = new AtomicLong(1);
        final AtomicInteger snapshotCalls = new AtomicInteger();
        final AtomicInteger seriesCalls = new AtomicInteger();
        volatile List<SeriesBucket> tail = List.of();
        volatile FlowGraph flow = new FlowGraph(T0, T0.plusSeconds(60),
                List.of(new FlowNode("instance:h:1", "instance", "h:1"), new FlowNode("topic:orders", "topic", "orders")),
                List.of(new FlowEdge("instance:h:1->topic:orders", "instance:h:1", "topic:orders", 5.0)));
        volatile RuntimeException failure;

        @Override public long snapshotId() {
            snapshotCalls.incrementAndGet();
            if (failure != null) throw failure;
            return snapshot.get();
        }

        @Override public List<SeriesBucket> seriesTail(LiveKey.Series key, Instant now) {
            seriesCalls.incrementAndGet();
            return tail;
        }

        @Override public FlowGraph flow(Instant from, Instant to) {
            return flow;
        }
    }

    static final class ManualTickScheduler implements TickScheduler {
        private final Map<Integer, Runnable> ticks = new ConcurrentHashMap<>();
        private final AtomicInteger seq = new AtomicInteger();

        @Override public Handle schedule(String name, Duration period, Runnable tick) {
            int id = seq.incrementAndGet();
            ticks.put(id, tick);
            return () -> ticks.remove(id);
        }

        void tickAll() {
            List.copyOf(ticks.values()).forEach(Runnable::run);
        }

        int active() {
            return ticks.size();
        }
    }

    static final class MutableClock extends Clock {
        private volatile Instant now;

        MutableClock(Instant now) { this.now = now; }

        void advance(Duration d) { now = now.plus(d); }

        @Override public ZoneId getZone() { return ZoneOffset.UTC; }

        @Override public Clock withZone(ZoneId zone) { return this; }

        @Override public Instant instant() { return now; }
    }

    static final class RecordingSubscriber implements LiveSubscriber {
        final List<LiveEvent> events = new CopyOnWriteArrayList<>();
        volatile boolean fail;
        volatile boolean closed;

        @Override public void send(LiveEvent event) throws IOException {
            if (fail) throw new IOException("client gone");
            events.add(event);
        }

        @Override public void close() { closed = true; }

        List<SeriesBucket> buckets() {
            return ofType(LiveEvent.Bucket.class).stream().map(LiveEvent.Bucket::bucket).toList();
        }

        <T extends LiveEvent> List<T> ofType(Class<T> type) {
            return events.stream().filter(type::isInstance).map(type::cast).toList();
        }
    }
}
```

`VirtualThreadTickSchedulerTest.java`:
```java
package com.joxette.telemetry.read;

import com.joxette.lifecycle.BackgroundTaskRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class VirtualThreadTickSchedulerTest {

    BackgroundTaskRegistry registry;
    VirtualThreadTickScheduler scheduler;

    @BeforeEach
    void setUp() {
        registry = new BackgroundTaskRegistry();
        registry.start();
        scheduler = new VirtualThreadTickScheduler(registry);
    }

    @AfterEach
    void tearDown() {
        registry.stop();
    }

    @Test
    void ticksImmediatelyThenPeriodicallyUntilCancelled() {
        AtomicInteger ticks = new AtomicInteger();
        TickScheduler.Handle handle = scheduler.schedule("t", Duration.ofMillis(10), ticks::incrementAndGet);

        await().atMost(Duration.ofSeconds(2)).untilAsserted(() -> assertThat(ticks.get()).isGreaterThanOrEqualTo(3));
        assertThat(registry.getRunningTasks()).extracting(BackgroundTaskRegistry.TaskHandle::name).contains("t");

        handle.cancel();
        await().atMost(Duration.ofSeconds(2)).untilAsserted(() -> assertThat(registry.getRunningTasks()).isEmpty());
    }

    @Test
    void aThrowingTickDoesNotEndTheLoop() {
        AtomicInteger ticks = new AtomicInteger();
        TickScheduler.Handle handle = scheduler.schedule("boom", Duration.ofMillis(10), () -> {
            ticks.incrementAndGet();
            throw new IllegalStateException("boom");
        });

        await().atMost(Duration.ofSeconds(2)).untilAsserted(() -> assertThat(ticks.get()).isGreaterThanOrEqualTo(3));
        handle.cancel();
    }
}
```

- [ ] **Step 2: Run them and see them fail.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='TelemetryLiveHubTest,VirtualThreadTickSchedulerTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: compilation failure: `cannot find symbol` for `TelemetryLiveHub`, `TickScheduler`, `LiveEvent` and `LiveSubscriber`.

- [ ] **Step 3: Implement.**

`LiveEvent.java`:
```java
package com.joxette.telemetry.read;

/** What a hub poller sends; {@link MultiplexedStream} (metrics) and {@link SseLiveSubscriber} (flow) map each to SSE. */
public sealed interface LiveEvent {
    record Bucket(SeriesBucket bucket) implements LiveEvent {}
    record Flow(FlowGraph graph) implements LiveEvent {}
    record Unavailable(String detail) implements LiveEvent {}
    record Available() implements LiveEvent {}
    record Heartbeat() implements LiveEvent {}

    Available AVAILABLE = new Available();
    Heartbeat HEARTBEAT = new Heartbeat();
}
```

`LiveSubscriber.java`:
```java
package com.joxette.telemetry.read;

import java.io.IOException;

public interface LiveSubscriber {
    /** Throws when the client is gone; the hub then drops this subscriber. */
    void send(LiveEvent event) throws IOException;

    /** Ends the stream (hub shutdown). */
    void close();
}
```

`LiveSubscription.java`:
```java
package com.joxette.telemetry.read;

@FunctionalInterface
public interface LiveSubscription extends AutoCloseable {
    @Override
    void close();
}
```

`TickScheduler.java`:
```java
package com.joxette.telemetry.read;

import java.time.Duration;

/** Runs {@code tick} once immediately, then every {@code period}, until the handle is cancelled. */
public interface TickScheduler {

    interface Handle {
        void cancel();
    }

    Handle schedule(String name, Duration period, Runnable tick);
}
```

`VirtualThreadTickScheduler.java`:
```java
package com.joxette.telemetry.read;

import com.joxette.lifecycle.BackgroundTaskRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/** One virtual thread per schedule, tracked by {@link BackgroundTaskRegistry} for shutdown. */
public final class VirtualThreadTickScheduler implements TickScheduler {

    private static final Logger log = LoggerFactory.getLogger(VirtualThreadTickScheduler.class);
    private final BackgroundTaskRegistry registry;

    public VirtualThreadTickScheduler(BackgroundTaskRegistry registry) {
        this.registry = registry;
    }

    @Override
    public Handle schedule(String name, Duration period, Runnable tick) {
        BackgroundTaskRegistry.TaskHandle handle = registry.submit(name, () -> {
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    tick.run();
                } catch (RuntimeException e) {
                    log.warn("Tick '{}' failed: {}", name, e.toString());
                }
                try {
                    Thread.sleep(period);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        });
        return handle::cancel;
    }
}
```

`TelemetryLiveHub.java`:
```java
package com.joxette.telemetry.read;

import com.joxette.api.error.UpstreamUnavailableException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/**
 * One poller per distinct {@link LiveKey}, shared by every subscriber of that key on this node.
 *
 * <p>Each tick (every 5 s, matching the lake's seal window) reads the lake's snapshot id and
 * queries only when it changed: the trailing two buckets for a series, the last minute for
 * the flow map. Only new or changed buckets (or a changed graph) are pushed. A failure sends
 * {@code unavailable} once; the first successful tick after it sends {@code available} and
 * re-queries. A quiet tick sends a heartbeat so dead clients are detected. A poller stops
 * {@code idleStop} (30 s) after its last subscriber leaves, and runs no queries meanwhile.
 *
 * <p>Pollers run on virtual threads from {@link TickScheduler}; queries go through
 * {@link LiveQueries}, never the recording catalog connection.
 */
public class TelemetryLiveHub implements SmartLifecycle {

    public static final Duration DEFAULT_TICK = Duration.ofSeconds(5);
    public static final Duration DEFAULT_IDLE_STOP = Duration.ofSeconds(30);
    public static final Duration FLOW_WINDOW = Duration.ofMinutes(1);
    /** Same phase as BackgroundTaskRegistry: streams end before Tomcat's graceful drain. */
    static final int PHASE = Integer.MAX_VALUE - 512;

    private static final Logger log = LoggerFactory.getLogger(TelemetryLiveHub.class);

    private final LiveQueries queries;
    private final TickScheduler scheduler;
    private final Clock clock;
    private final Duration tick;
    private final Duration idleStop;
    private final ConcurrentHashMap<LiveKey, Poller> pollers = new ConcurrentHashMap<>();
    private volatile boolean accepting = true;
    private volatile boolean running;

    public TelemetryLiveHub(LiveQueries queries, TickScheduler scheduler, Clock clock, Duration tick, Duration idleStop) {
        this.queries = queries;
        this.scheduler = scheduler;
        this.clock = clock;
        this.tick = tick;
        this.idleStop = idleStop;
    }

    public LiveSubscription subscribe(LiveKey key, LiveSubscriber subscriber) {
        if (!accepting) throw new UpstreamUnavailableException("Telemetry live streams are shutting down");
        Poller[] created = new Poller[1];
        Poller poller = pollers.compute(key, (k, existing) -> {
            Poller p = existing != null ? existing : (created[0] = new Poller(k));
            p.add(subscriber);
            return p;
        });
        if (created[0] != null) created[0].start();
        poller.replayTo(subscriber);
        return () -> poller.remove(subscriber);
    }

    public int pollerCount() {
        return pollers.size();
    }

    @Override
    public void start() {
        accepting = true;
        running = true;
    }

    @Override
    public void stop() {
        accepting = false;
        running = false;
        List<Poller> all = List.copyOf(pollers.values());
        pollers.clear();
        all.forEach(Poller::shutdown);
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return PHASE;
    }

    private final class Poller {
        private final LiveKey key;
        private final Set<LiveSubscriber> subscribers = ConcurrentHashMap.newKeySet();
        private volatile Instant emptySince;
        private volatile TickScheduler.Handle handle;
        // guarded by this
        private Long lastSnapshot;
        private boolean unavailable;
        private String unavailableDetail;
        private final Map<Instant, SeriesBucket> lastBuckets = new TreeMap<>();
        private FlowGraph lastFlow;

        Poller(LiveKey key) {
            this.key = key;
        }

        void start() {
            handle = scheduler.schedule("telemetry-live-" + key.label(), tick, this::tickSafely);
        }

        void add(LiveSubscriber s) {
            subscribers.add(s);
            emptySince = null;
        }

        void remove(LiveSubscriber s) {
            if (subscribers.remove(s) && subscribers.isEmpty()) emptySince = clock.instant();
        }

        boolean idleExpired(Instant now) {
            Instant since = emptySince;
            return subscribers.isEmpty() && since != null && !now.isBefore(since.plus(idleStop));
        }

        void tickSafely() {
            try {
                tick();
            } catch (RuntimeException e) {
                log.warn("Telemetry live poller {} failed: {}", key.label(), e.toString());
            }
        }

        private void tick() {
            Instant now = clock.instant();
            boolean[] removed = {false};
            pollers.computeIfPresent(key, (k, p) -> {
                if (p == this && idleExpired(now)) {
                    removed[0] = true;
                    return null;
                }
                return p;
            });
            if (removed[0]) {
                cancel();
                return;
            }
            if (subscribers.isEmpty()) return;
            poll(now);
        }

        private synchronized void poll(Instant now) {
            List<LiveEvent> events = new ArrayList<>();
            try {
                long snapshot = queries.snapshotId();
                boolean recovered = unavailable;
                if (recovered) {
                    unavailable = false;
                    unavailableDetail = null;
                    events.add(LiveEvent.AVAILABLE);
                }
                if (recovered || lastSnapshot == null || lastSnapshot != snapshot) {
                    collectChanges(now, events);
                    lastSnapshot = snapshot;
                }
            } catch (UpstreamUnavailableException e) {
                lastSnapshot = null;
                if (!unavailable) {
                    unavailable = true;
                    unavailableDetail = e.detail();
                    events.add(new LiveEvent.Unavailable(e.detail()));
                }
            }
            deliver(events.isEmpty() ? List.of(LiveEvent.HEARTBEAT) : events);
        }

        private void collectChanges(Instant now, List<LiveEvent> events) {
            switch (key) {
                case LiveKey.Series series -> {
                    List<SeriesBucket> tail = queries.seriesTail(series, now);
                    for (SeriesBucket b : tail) {
                        if (!b.equals(lastBuckets.get(b.t()))) events.add(new LiveEvent.Bucket(b));
                    }
                    lastBuckets.clear();
                    tail.forEach(b -> lastBuckets.put(b.t(), b));
                }
                case LiveKey.Flow flow -> {
                    FlowGraph graph = queries.flow(now.minus(FLOW_WINDOW), now);
                    if (!graph.sameContent(lastFlow)) events.add(new LiveEvent.Flow(graph));
                    lastFlow = graph;
                }
            }
        }

        synchronized void replayTo(LiveSubscriber s) {
            List<LiveEvent> events = new ArrayList<>();
            if (unavailable) {
                events.add(new LiveEvent.Unavailable(unavailableDetail));
            } else if (key instanceof LiveKey.Series) {
                lastBuckets.values().forEach(b -> events.add(new LiveEvent.Bucket(b)));
            } else if (lastFlow != null) {
                events.add(new LiveEvent.Flow(lastFlow));
            }
            for (LiveEvent e : events) {
                if (!send(s, e)) return;
            }
        }

        private void deliver(List<LiveEvent> events) {
            for (LiveSubscriber s : subscribers) {
                for (LiveEvent e : events) {
                    if (!send(s, e)) break;
                }
            }
        }

        private boolean send(LiveSubscriber s, LiveEvent e) {
            try {
                s.send(e);
                return true;
            } catch (IOException | RuntimeException ex) {
                remove(s);
                return false;
            }
        }

        private void cancel() {
            TickScheduler.Handle h = handle;
            if (h != null) h.cancel();
        }

        void shutdown() {
            cancel();
            for (LiveSubscriber s : subscribers) {
                try {
                    s.close();
                } catch (RuntimeException ignored) {
                    // client already gone
                }
            }
            subscribers.clear();
        }
    }
}
```

- [ ] **Step 4: Run the tests and see them pass.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='TelemetryLiveHubTest,VirtualThreadTickSchedulerTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: BUILD SUCCESS, with every test in both classes passing.

- [ ] **Step 5: Commit.**
```bash
git add joxette-service/src/main/java/com/joxette/telemetry/read/LiveEvent.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/LiveSubscriber.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/LiveSubscription.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/TickScheduler.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/VirtualThreadTickScheduler.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/TelemetryLiveHub.java \
  joxette-service/src/test/java/com/joxette/telemetry/read/TelemetryLiveHubTest.java \
  joxette-service/src/test/java/com/joxette/telemetry/read/VirtualThreadTickSchedulerTest.java
git commit -m "Telemetry read side: TelemetryLiveHub with shared pollers, snapshot change detection and unavailable/available

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 6: `TelemetryController`, multiplexed metrics stream and wiring

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/telemetry/read/SeriesStreamRequest.java`, `SeriesBucketEvent.java`, `MultiplexedStream.java`, `SseLiveSubscriber.java`, `TelemetryController.java`, `TelemetryReadConfig.java`
- Test: `joxette-service/src/test/java/com/joxette/telemetry/read/SeriesStreamRequestTest.java`, `MultiplexedStreamTest.java`, `TelemetryControllerTest.java`

**Interfaces:**
- Consumes:
  - `TelemetryQueryService`, `TelemetryLiveHub`, `MetricSeriesQuery`, `TelemetryRequests`, `LiveKey`, `LiveEvent`, `LiveSubscriber`, `LiveSubscription`, `TelemetryQueryClient.Settings.from`, `VirtualThreadTickScheduler`, `BackgroundTaskRegistry`, and Boot's `tools.jackson.databind.ObjectMapper` bean.
  - The test fakes `FakeQueries`, `ManualTickScheduler` and `MutableClock` from `TelemetryLiveHubTest`, which are package-private.
- Produces:
  - `SeriesStreamRequest`: `MAX_SERIES = 32`, `LiveKey.Series parseKey(String raw)`, `String encode(LiveKey.Series)`, and `Map<String, LiveKey.Series> parse(String[] values)`. `parse` keeps request values in order, de-duplicated; its keys are the series ids.
  - `public record SeriesBucketEvent(String series, Instant t, Double value, Double min, Double max)` with `static of(String series, SeriesBucket b)`.
  - `public final class MultiplexedStream`:
    - `interface Sink { void event(String name, String data) throws IOException; void comment(String text) throws IOException; void complete(); }`;
    - constructor `(Sink, ObjectMapper, LongSupplier nanoClock)`;
    - `LiveSubscriber subscriberFor(String seriesId)`;
    - `LiveSubscription subscribeAll(TelemetryLiveHub, Map<String, LiveKey.Series>)`;
    - `static Sink sse(SseEmitter)`.
- Produces the HTTP contract that 3b consumes verbatim. Every path is under `/v1`:

| Method | Path | Params | 200 body |
|---|---|---|---|
| GET | `/v1/telemetry/metrics/series` | `name`, `tags`, `from`, `to`, `step` | `MetricSeries` |
| GET | `/v1/telemetry/traces` | `from`, `to`, `name`?, `limit`? (1–1000, default 100) | `TraceSummary[]` |
| GET | `/v1/telemetry/traces/{traceId}` | — | `TraceView` |
| GET | `/v1/telemetry/flow` | `from`, `to` | `FlowGraph` |
| GET (SSE) | `/v1/telemetry/metrics/stream` | `series` repeated 1–32×, each `<name>\|<tags>\|<step>` | `bucket` `{series,t,value,min,max}` / connection-wide `unavailable` / `available` events |
| GET (SSE) | `/v1/telemetry/flow/stream` | — | `flow` / `unavailable` / `available` events |

- [ ] **Step 1: Write the failing tests.**

`SeriesStreamRequestTest.java`:
```java
package com.joxette.telemetry.read;

import com.joxette.api.error.ValidationException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SeriesStreamRequestTest {

    @ParameterizedTest
    @CsvSource(delimiter = ';', value = {
            "joxette.messages.written|topic=orders|10 ; joxette.messages.written ; topic=orders                    ; 10",
            "joxette.consumer.lag||30                 ; joxette.consumer.lag     ; ''                              ; 30",
            "joxette.write|instance=host-1:42,topic=orders|60 ; joxette.write  ; instance=host-1:42,topic=orders ; 60"
    })
    void parsesNameTagsAndStep(String raw, String name, String tags, long step) {
        LiveKey.Series key = SeriesStreamRequest.parseKey(raw);

        assertThat(key).isEqualTo(new LiveKey.Series(name, MetricSeriesQuery.parseTags(tags), step));
        assertThat(SeriesStreamRequest.parseKey(SeriesStreamRequest.encode(key))).isEqualTo(key);
    }

    @ParameterizedTest
    @ValueSource(strings = {"joxette.x|10", "joxette.x||5", "joxette.x||ten", "bad name||10", "joxette.x|topic|10",
            "a|b|c|d", "joxette.x|k=a|b|10", ""})
    void rejectsMalformedKeys(String raw) {
        assertThatThrownBy(() -> SeriesStreamRequest.parseKey(raw))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("'series'");
    }

    @Test
    void keepsEachDistinctValueOnceInRequestOrder() {
        assertThat(SeriesStreamRequest.parse(new String[] {"b||10", "a||10", "b||10"}).keySet())
                .containsExactly("b||10", "a||10");
    }

    @Test
    void requiresBetweenOneAndThirtyTwoSeries() {
        String[] max = IntStream.range(0, 32).mapToObj(i -> "m" + i + "||10").toArray(String[]::new);
        String[] tooMany = IntStream.range(0, 33).mapToObj(i -> "m" + i + "||10").toArray(String[]::new);

        assertThat(SeriesStreamRequest.parse(max)).hasSize(32);
        assertThatThrownBy(() -> SeriesStreamRequest.parse(tooMany)).isInstanceOf(ValidationException.class).hasMessageContaining("32");
        assertThatThrownBy(() -> SeriesStreamRequest.parse(null)).isInstanceOf(ValidationException.class);
        assertThatThrownBy(() -> SeriesStreamRequest.parse(new String[0])).isInstanceOf(ValidationException.class);
    }
}
```

`MultiplexedStreamTest.java`:
```java
package com.joxette.telemetry.read;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

class MultiplexedStreamTest {

    static final Instant T0 = Instant.parse("2026-12-05T10:00:00Z");
    static final JsonMapper JSON = JsonMapper.builder().build();

    RecordingSink sink;
    AtomicLong nanos;
    MultiplexedStream stream;

    @BeforeEach
    void setUp() {
        sink = new RecordingSink();
        nanos = new AtomicLong();
        stream = new MultiplexedStream(sink, JSON, nanos::get);
    }

    @Test
    void bucketsCarryTheSeriesIdExactlyAsSent() throws Exception {
        stream.subscriberFor("joxette.messages.written|topic=orders|10")
                .send(new LiveEvent.Bucket(new SeriesBucket(T0, 1.5, null, null)));

        assertThat(sink.names()).containsExactly("bucket");
        JsonNode data = JSON.readTree(sink.data.getFirst());
        assertThat(data.get("series").asText()).isEqualTo("joxette.messages.written|topic=orders|10");
        assertThat(data.get("t").asText()).isEqualTo("2026-12-05T10:00:00Z");
        assertThat(data.get("value").asDouble()).isEqualTo(1.5);
        assertThat(data.get("min").isNull()).isTrue();
    }

    @Test
    void unavailableIsConnectionWideAndAvailableWaitsForEveryKey() throws Exception {
        LiveSubscriber a = stream.subscriberFor("a||10");
        LiveSubscriber b = stream.subscriberFor("b||10");

        a.send(new LiveEvent.Unavailable("Telemetry unavailable: down"));
        b.send(new LiveEvent.Unavailable("Telemetry unavailable: down"));
        a.send(LiveEvent.AVAILABLE);
        assertThat(sink.names()).containsExactly("unavailable");

        b.send(LiveEvent.AVAILABLE);
        assertThat(sink.names()).containsExactly("unavailable", "available");
        assertThat(JSON.readTree(sink.data.getFirst()).get("detail").asText()).isEqualTo("Telemetry unavailable: down");
    }

    @Test
    void heartbeatsAreThrottledAcrossKeys() throws Exception {
        LiveSubscriber a = stream.subscriberFor("a||10");
        LiveSubscriber b = stream.subscriberFor("b||10");

        a.send(LiveEvent.HEARTBEAT);                       // nothing written for 0 s: no comment yet
        nanos.addAndGet(Duration.ofSeconds(2).toNanos());
        a.send(LiveEvent.HEARTBEAT);
        b.send(LiveEvent.HEARTBEAT);                       // same tick, another key: throttled

        assertThat(sink.comments).containsExactly("heartbeat");
    }

    @Test
    void subscribeAllUsesOneHubKeyPerSeriesAndClosingReleasesThemAll() {
        var queries = new TelemetryLiveHubTest.FakeQueries();
        var scheduler = new TelemetryLiveHubTest.ManualTickScheduler();
        var clock = new TelemetryLiveHubTest.MutableClock(T0);
        TelemetryLiveHub hub = new TelemetryLiveHub(queries, scheduler, clock,
                TelemetryLiveHub.DEFAULT_TICK, TelemetryLiveHub.DEFAULT_IDLE_STOP);
        hub.start();
        Map<String, LiveKey.Series> keys = SeriesStreamRequest.parse(
                new String[] {"joxette.messages.written|topic=orders|10", "joxette.consumer.lag||30"});

        LiveSubscription all = stream.subscribeAll(hub, keys);
        assertThat(hub.pollerCount()).isEqualTo(2);

        queries.tail = List.of(new SeriesBucket(T0, 2.0, null, null));
        scheduler.tickAll();
        assertThat(sink.data).hasSize(2)
                .anySatisfy(d -> assertThat(d).contains("\"series\":\"joxette.consumer.lag||30\""))
                .anySatisfy(d -> assertThat(d).contains("\"series\":\"joxette.messages.written|topic=orders|10\""));

        all.close();
        clock.advance(Duration.ofSeconds(30));
        scheduler.tickAll();
        assertThat(hub.pollerCount()).isZero();
    }

    static final class RecordingSink implements MultiplexedStream.Sink {
        final List<String> events = new ArrayList<>();
        final List<String> data = new ArrayList<>();
        final List<String> comments = new ArrayList<>();
        boolean completed;

        @Override public void event(String name, String d) { events.add(name); data.add(d); }

        @Override public void comment(String text) { comments.add(text); }

        @Override public void complete() { completed = true; }

        List<String> names() { return events; }
    }
}
```

`TelemetryControllerTest.java`:
```java
package com.joxette.telemetry.read;

import com.joxette.api.error.GlobalExceptionHandler;
import com.joxette.api.error.ResourceNotFoundException;
import com.joxette.api.error.UpstreamUnavailableException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class TelemetryControllerTest {

    static final Instant T0 = Instant.parse("2026-12-05T10:00:00Z");

    @Mock TelemetryQueryService queries;
    @Mock TelemetryLiveHub hub;
    MockMvc mvc;

    @BeforeEach
    void setUp() {
        mvc = MockMvcBuilders.standaloneSetup(new TelemetryController(queries, hub, JsonMapper.builder().build()))
                .setControllerAdvice(new GlobalExceptionHandler())
                .build();
        when(hub.subscribe(any(), any())).thenReturn(() -> { });
    }

    @Test
    void seriesReturnsTheAlignedSeries() throws Exception {
        MetricSeriesQuery q = MetricSeriesQuery.of("joxette.messages.written", "topic=orders",
                T0, T0.plusSeconds(20), 10L);
        when(queries.series(q)).thenReturn(new MetricSeries(q.name(), q.tags(), MetricKind.COUNTER, null, 10,
                q.from(), q.to(), List.of(new SeriesBucket(T0, 1.5, null, null),
                new SeriesBucket(T0.plusSeconds(10), null, null, null))));

        mvc.perform(get("/telemetry/metrics/series")
                        .param("name", "joxette.messages.written").param("tags", "topic=orders")
                        .param("from", "2026-12-05T10:00:00Z").param("to", "2026-12-05T10:00:20Z").param("step", "10"))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$.kind").value("COUNTER"))
           .andExpect(jsonPath("$.stepSeconds").value(10))
           .andExpect(jsonPath("$.tags.topic").value("orders"))
           .andExpect(jsonPath("$.buckets[0].t").value("2026-12-05T10:00:00Z"))
           .andExpect(jsonPath("$.buckets[0].value").value(1.5))
           .andExpect(jsonPath("$.buckets.length()").value(2));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', nullValues = "NULL", value = {
            "joxette.x | NULL         | 2026-12-05T10:00:00Z | 2026-12-05T10:01:00Z | 5",
            "NULL      | NULL         | 2026-12-05T10:00:00Z | 2026-12-05T10:01:00Z | 10",
            "joxette.x | NULL         | 2026-12-05T10:01:00Z | 2026-12-05T10:00:00Z | 10",
            "joxette.x | NULL         | 2026-12-01T00:00:00Z | 2026-12-05T00:00:00Z | 10",
            "joxette.x | topic        | 2026-12-05T10:00:00Z | 2026-12-05T10:01:00Z | 10"
    })
    void invalidSeriesRequestsAre400(String name, String tags, String from, String to, String step) throws Exception {
        var req = get("/telemetry/metrics/series").param("from", from).param("to", to).param("step", step);
        if (name != null) req.param("name", name);
        if (tags != null) req.param("tags", tags);

        mvc.perform(req)
           .andExpect(status().isBadRequest())
           .andExpect(jsonPath("$.errorCode").value("ERR_VALIDATION"));
    }

    @Test
    void telemetryOutageIs503() throws Exception {
        when(queries.flow(any(), any())).thenThrow(UpstreamUnavailableException.telemetry("connection refused", null));

        mvc.perform(get("/telemetry/flow").param("from", "2026-12-05T10:00:00Z").param("to", "2026-12-05T10:01:00Z"))
           .andExpect(status().isServiceUnavailable())
           .andExpect(jsonPath("$.errorCode").value("ERR_UPSTREAM_UNAVAILABLE"))
           .andExpect(jsonPath("$.detail").value("Telemetry unavailable: connection refused"));
    }

    @Test
    void traceValidatesTheIdAndMapsNotFound() throws Exception {
        mvc.perform(get("/telemetry/traces/not-a-trace"))
           .andExpect(status().isBadRequest());

        String id = "0af7651916cd43dd8448eb211c80319c";
        when(queries.trace(id)).thenThrow(ResourceNotFoundException.trace(id));
        mvc.perform(get("/telemetry/traces/" + id))
           .andExpect(status().isNotFound())
           .andExpect(jsonPath("$.errorCode").value("ERR_NOT_FOUND"));
    }

    @Test
    void traceListDefaultsTheLimit() throws Exception {
        when(queries.traces(T0, T0.plusSeconds(60), "joxette.compaction", 100)).thenReturn(List.of(
                new TraceSummary("0af7651916cd43dd8448eb211c80319c", "joxette.compaction", "h:1", "OK", T0, 5_000, 42L)));

        mvc.perform(get("/telemetry/traces").param("from", "2026-12-05T10:00:00Z")
                        .param("to", "2026-12-05T10:01:00Z").param("name", "joxette.compaction"))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$[0].runId").value(42));
    }

    @Test
    void metricsStreamSubscribesOneHubKeyPerSeriesValue() throws Exception {
        mvc.perform(get("/telemetry/metrics/stream")
                        .param("series", "joxette.messages.written|topic=orders|10", "joxette.consumer.lag||30"))
           .andExpect(request().asyncStarted());

        verify(hub).subscribe(eq(new LiveKey.Series("joxette.messages.written", Map.of("topic", "orders"), 10)), any());
        verify(hub).subscribe(eq(new LiveKey.Series("joxette.consumer.lag", Map.of(), 30)), any());
    }

    @Test
    void aSingleSeriesValueWithCommasIsNotSplit() throws Exception {
        mvc.perform(get("/telemetry/metrics/stream").param("series", "joxette.write|instance=h:1,topic=orders|60"))
           .andExpect(request().asyncStarted());

        verify(hub).subscribe(eq(new LiveKey.Series("joxette.write", Map.of("instance", "h:1", "topic", "orders"), 60)), any());
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 33})
    void metricsStreamNeedsOneToThirtyTwoSeries(int count) throws Exception {
        var req = get("/telemetry/metrics/stream");
        if (count > 0) req.param("series", IntStream.range(0, count).mapToObj(i -> "m" + i + "||10").toArray(String[]::new));

        mvc.perform(req)
           .andExpect(status().isBadRequest())
           .andExpect(jsonPath("$.errorCode").value("ERR_VALIDATION"));
        verify(hub, never()).subscribe(any(), any());
    }

    @Test
    void metricsStreamValidatesEveryKeyBeforeSubscribing() throws Exception {
        mvc.perform(get("/telemetry/metrics/stream").param("series", "joxette.ok||10", "joxette.x||5"))
           .andExpect(status().isBadRequest());
        verify(hub, never()).subscribe(any(), any());
    }

    @Test
    void flowStreamSubscribesTheFlowKey() throws Exception {
        mvc.perform(get("/telemetry/flow/stream")).andExpect(request().asyncStarted());

        verify(hub).subscribe(eq(LiveKey.FLOW), any());
    }
}
```

- [ ] **Step 2: Run them and see them fail.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='SeriesStreamRequestTest,MultiplexedStreamTest,TelemetryControllerTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: compilation failure: `cannot find symbol` for `SeriesStreamRequest`, `MultiplexedStream` and `TelemetryController`.

- [ ] **Step 3: Implement.**

`SeriesStreamRequest.java`:
```java
package com.joxette.telemetry.read;

import com.joxette.api.error.ValidationException;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Parses the repeated {@code series} parameter of the multiplexed metrics stream. Each value
 * is {@code <name>|<tags>|<step>}: the series name, the {@code k=v,k2=v2} tags (possibly
 * empty) and the step in seconds, e.g. {@code joxette.consumer.lag||10}. The value itself is
 * the series id echoed on every bucket event.
 */
public final class SeriesStreamRequest {

    public static final int MAX_SERIES = 32;

    private SeriesStreamRequest() {}

    /** Distinct values in request order → their keys. 1 to {@value #MAX_SERIES} values. */
    public static Map<String, LiveKey.Series> parse(String[] values) {
        if (values == null || values.length == 0) {
            throw ValidationException.field("series", "at least one value is required (<name>|<tags>|<step>)");
        }
        Map<String, LiveKey.Series> keys = new LinkedHashMap<>();
        for (String raw : values) keys.putIfAbsent(raw, null);
        if (keys.size() > MAX_SERIES) {
            throw ValidationException.field("series", "at most " + MAX_SERIES + " series per stream, got " + keys.size());
        }
        keys.replaceAll((raw, ignored) -> parseKey(raw));
        return keys;
    }

    public static LiveKey.Series parseKey(String raw) {
        String[] parts = raw == null ? new String[0] : raw.split("\\|", -1);
        if (parts.length != 3) {
            throw ValidationException.field("series", "expected <name>|<tags>|<step>: '" + raw + "'");
        }
        long step;
        try {
            step = Long.parseLong(parts[2]);
        } catch (NumberFormatException e) {
            throw ValidationException.field("series", "step must be whole seconds: '" + raw + "'");
        }
        try {
            return new LiveKey.Series(MetricSeriesQuery.requireName(parts[0]), MetricSeriesQuery.parseTags(parts[1]),
                    MetricSeriesQuery.requireStep(step));
        } catch (ValidationException e) {
            throw ValidationException.field("series", e.getMessage() + " in '" + raw + "'");
        }
    }

    public static String encode(LiveKey.Series key) {
        String tags = key.tags().entrySet().stream().sorted(Map.Entry.comparingByKey())
                .map(e -> e.getKey() + "=" + e.getValue()).collect(Collectors.joining(","));
        return key.name() + "|" + tags + "|" + key.stepSeconds();
    }
}
```

`SeriesBucketEvent.java`:
```java
package com.joxette.telemetry.read;

import java.time.Instant;

/** A pushed bucket on the multiplexed metrics stream; {@code series} is the request value verbatim. */
public record SeriesBucketEvent(String series, Instant t, Double value, Double min, Double max) {

    public static SeriesBucketEvent of(String series, SeriesBucket b) {
        return new SeriesBucketEvent(series, b.t(), b.value(), b.min(), b.max());
    }
}
```

`MultiplexedStream.java`:
```java
package com.joxette.telemetry.read;

import org.springframework.http.MediaType;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;

/**
 * One SSE connection carrying N series. Each series id gets its own {@link LiveSubscriber}
 * on the hub, so pollers stay shared per key; this class tags buckets with the series id,
 * folds per-key unavailable/available into connection-wide events and throttles the
 * heartbeats that every poller sends on a quiet tick. Writes are serialised: pollers of
 * different keys run on different virtual threads.
 */
public final class MultiplexedStream {

    public interface Sink {
        void event(String name, String data) throws IOException;

        void comment(String text) throws IOException;

        void complete();
    }

    static final long HEARTBEAT_MIN_INTERVAL_NANOS = Duration.ofSeconds(2).toNanos();

    private final Sink sink;
    private final ObjectMapper json;
    private final LongSupplier nanoClock;
    private final Set<String> unavailable = new HashSet<>();   // guarded by this
    private long lastWriteNanos;                                // guarded by this

    public MultiplexedStream(Sink sink, ObjectMapper json, LongSupplier nanoClock) {
        this.sink = sink;
        this.json = json;
        this.nanoClock = nanoClock;
        this.lastWriteNanos = nanoClock.getAsLong();
    }

    public LiveSubscriber subscriberFor(String seriesId) {
        return new LiveSubscriber() {
            @Override
            public void send(LiveEvent event) throws IOException {
                onEvent(seriesId, event);
            }

            @Override
            public void close() {
                sink.complete();
            }
        };
    }

    /** Subscribes every key; closing the result unsubscribes all of them (client disconnect). */
    public LiveSubscription subscribeAll(TelemetryLiveHub hub, Map<String, LiveKey.Series> keys) {
        List<LiveSubscription> subscriptions = new ArrayList<>();
        try {
            keys.forEach((id, key) -> subscriptions.add(hub.subscribe(key, subscriberFor(id))));
        } catch (RuntimeException e) {
            subscriptions.forEach(LiveSubscription::close);
            throw e;
        }
        AtomicBoolean closed = new AtomicBoolean();
        return () -> {
            if (closed.compareAndSet(false, true)) subscriptions.forEach(LiveSubscription::close);
        };
    }

    synchronized void onEvent(String seriesId, LiveEvent event) throws IOException {
        switch (event) {
            case LiveEvent.Bucket b -> write("bucket", json.writeValueAsString(SeriesBucketEvent.of(seriesId, b.bucket())));
            case LiveEvent.Unavailable u -> {
                boolean first = unavailable.isEmpty();
                unavailable.add(seriesId);
                if (first) write("unavailable", json.writeValueAsString(Map.of("detail", u.detail() == null ? "" : u.detail())));
            }
            case LiveEvent.Available a -> {
                if (unavailable.remove(seriesId) && unavailable.isEmpty()) write("available", "{}");
            }
            case LiveEvent.Heartbeat h -> {
                long now = nanoClock.getAsLong();
                if (now - lastWriteNanos >= HEARTBEAT_MIN_INTERVAL_NANOS) {
                    sink.comment("heartbeat");
                    lastWriteNanos = now;
                }
            }
            case LiveEvent.Flow f -> throw new IllegalArgumentException("flow events belong on /flow/stream");
        }
    }

    private void write(String name, String data) throws IOException {
        sink.event(name, data);
        lastWriteNanos = nanoClock.getAsLong();
    }

    public static Sink sse(SseEmitter emitter) {
        return new Sink() {
            @Override
            public void event(String name, String data) throws IOException {
                try {
                    emitter.send(SseEmitter.event().name(name).data(data, MediaType.APPLICATION_JSON));
                } catch (IllegalStateException e) {
                    throw new IOException("SSE emitter already completed", e);
                }
            }

            @Override
            public void comment(String text) throws IOException {
                try {
                    emitter.send(SseEmitter.event().comment(text));
                } catch (IllegalStateException e) {
                    throw new IOException("SSE emitter already completed", e);
                }
            }

            @Override
            public void complete() {
                try {
                    emitter.complete();
                } catch (IllegalStateException ignored) {
                    // already completed
                }
            }
        };
    }
}
```

`SseLiveSubscriber.java` (the flow stream's single-key subscriber):
```java
package com.joxette.telemetry.read;

import org.springframework.http.MediaType;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.util.Map;

/** Flow stream: writes {@link LiveEvent}s as named SSE events; heartbeats are SSE comments. */
final class SseLiveSubscriber implements LiveSubscriber {

    private final SseEmitter emitter;
    private final ObjectMapper json;

    SseLiveSubscriber(SseEmitter emitter, ObjectMapper json) {
        this.emitter = emitter;
        this.json = json;
    }

    @Override
    public void send(LiveEvent event) throws IOException {
        try {
            switch (event) {
                case LiveEvent.Bucket b -> throw new IllegalStateException("buckets go through MultiplexedStream");
                case LiveEvent.Flow f -> emit("flow", json.writeValueAsString(f.graph()));
                case LiveEvent.Unavailable u ->
                        emit("unavailable", json.writeValueAsString(Map.of("detail", u.detail() == null ? "" : u.detail())));
                case LiveEvent.Available a -> emit("available", "{}");
                case LiveEvent.Heartbeat h -> emitter.send(SseEmitter.event().comment("heartbeat"));
            }
        } catch (IllegalStateException e) {
            throw new IOException("SSE emitter already completed", e);
        }
    }

    private void emit(String name, String data) throws IOException {
        emitter.send(SseEmitter.event().name(name).data(data, MediaType.APPLICATION_JSON));
    }

    @Override
    public void close() {
        try {
            emitter.complete();
        } catch (IllegalStateException ignored) {
            // already completed
        }
    }
}
```

`TelemetryController.java`:
```java
package com.joxette.telemetry.read;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.enums.ParameterIn;
import io.swagger.v3.oas.annotations.media.ArraySchema;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.List;
import java.util.Map;

@Tag(name = "Telemetry",
     description = "Metric series, traces and the flow map, read from the joxette-telemetry lake over Quack. "
             + "Every endpoint answers 503 (ERR_UPSTREAM_UNAVAILABLE) when telemetry reads are disabled or the lake is unreachable.")
@RestController
@RequestMapping("/telemetry")
public class TelemetryController {

    private final TelemetryQueryService queries;
    private final TelemetryLiveHub hub;
    private final ObjectMapper json;

    public TelemetryController(TelemetryQueryService queries, TelemetryLiveHub hub, ObjectMapper json) {
        this.queries = queries;
        this.hub = hub;
        this.json = json;
    }

    @Operation(summary = "Metric time series",
               description = "Buckets aggregated with time_bucket. Counters: per-second rate. Gauges: avg/min/max. "
                       + "Histograms: mean. Empty buckets have value null (a gap, never 0). from/to are aligned to the step. "
                       + "step >= 10 s and at most 2000 points, otherwise 400.")
    @GetMapping("/metrics/series")
    public MetricSeries series(
            @Parameter(description = "Metric name, e.g. joxette.messages.written") @RequestParam(required = false) String name,
            @Parameter(description = "key=value pairs separated by commas; key 'instance' filters on service.instance.id")
            @RequestParam(required = false) String tags,
            @Parameter(description = "Window start, ISO-8601") @RequestParam(required = false) Instant from,
            @Parameter(description = "Window end, ISO-8601") @RequestParam(required = false) Instant to,
            @Parameter(description = "Bucket width in seconds, >= 10") @RequestParam(required = false) Long step) {
        return queries.series(MetricSeriesQuery.of(name, tags, from, to, step));
    }

    @Operation(summary = "Root spans in a window", description = "Newest first. runId is joxette.run.id on maintenance spans.")
    @GetMapping("/traces")
    public List<TraceSummary> traces(@RequestParam(required = false) Instant from,
                                     @RequestParam(required = false) Instant to,
                                     @RequestParam(required = false) String name,
                                     @RequestParam(required = false) Integer limit) {
        TelemetryRequests.window(from, to);
        return queries.traces(from, to, TelemetryRequests.spanName(name), TelemetryRequests.limit(limit));
    }

    @Operation(summary = "Span tree of one trace", description = "For the trace waterfall view.")
    @GetMapping("/traces/{traceId}")
    public TraceView trace(@PathVariable String traceId) {
        return queries.trace(TelemetryRequests.traceId(traceId));
    }

    @Operation(summary = "Flow map for a window",
               description = "Nodes are instances, topics and lake tables. instance→topic edges carry the write rate.")
    @GetMapping("/flow")
    public FlowGraph flow(@RequestParam(required = false) Instant from, @RequestParam(required = false) Instant to) {
        TelemetryRequests.window(from, to);
        return queries.flow(from, to);
    }

    @Operation(summary = "Live edge of up to 32 metric series over one connection (SSE)",
               description = "event: bucket {series,t,value,min,max} for new or changed trailing buckets, where series is "
                       + "the request value verbatim; event: unavailable / available are connection-wide. Refetch gaps "
                       + "with /metrics/series on reconnect.")
    @Parameter(name = "series", in = ParameterIn.QUERY, required = true,
               description = "Repeat once per series (1–32): <name>|<tags>|<step>, e.g. joxette.messages.written|topic=orders|10 "
                       + "or joxette.consumer.lag||10. URL-encode the value.",
               array = @ArraySchema(schema = @Schema(type = "string")))
    @GetMapping(value = "/metrics/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter metricsStream(HttpServletRequest request) {
        // getParameterValues, not a List<String> binding: Spring would split a single value on its commas
        Map<String, LiveKey.Series> keys = SeriesStreamRequest.parse(request.getParameterValues("series"));
        SseEmitter emitter = new SseEmitter(0L);
        MultiplexedStream stream = new MultiplexedStream(MultiplexedStream.sse(emitter), json, System::nanoTime);
        LiveSubscription all = stream.subscribeAll(hub, keys);
        emitter.onCompletion(all::close);
        emitter.onTimeout(all::close);
        emitter.onError(t -> all.close());
        return emitter;
    }

    @Operation(summary = "Live flow map, last minute (SSE)",
               description = "event: flow with a FlowGraph whenever it changes; event: unavailable / available.")
    @GetMapping(value = "/flow/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter flowStream() {
        return subscribe(LiveKey.FLOW);
    }

    private SseEmitter subscribe(LiveKey key) {
        SseEmitter emitter = new SseEmitter(0L);
        LiveSubscription subscription = hub.subscribe(key, new SseLiveSubscriber(emitter, json));
        emitter.onCompletion(subscription::close);
        emitter.onTimeout(subscription::close);
        emitter.onError(t -> subscription.close());
        return emitter;
    }
}
```

`TelemetryReadConfig.java`:
```java
package com.joxette.telemetry.read;

import com.joxette.config.JoxetteProperties;
import com.joxette.lifecycle.BackgroundTaskRegistry;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import tools.jackson.databind.ObjectMapper;

import java.time.Clock;

/** Read-side beans. Always present; with joxette.telemetry.query.enabled=false every read is a 503. */
@Configuration(proxyBeanMethods = false)
public class TelemetryReadConfig {

    @Bean(destroyMethod = "close")
    TelemetryQueryClient telemetryQueryClient(JoxetteProperties properties) {
        return new TelemetryQueryClient(TelemetryQueryClient.Settings.from(properties.getTelemetry().getQuery()));
    }

    @Bean
    TelemetryQueryService telemetryQueryService(TelemetryQueryClient client, ObjectMapper json) {
        return new TelemetryQueryService(client, new TelemetrySql(TelemetrySql.QUACK_PREFIX), json);
    }

    @Bean
    TelemetryLiveHub telemetryLiveHub(TelemetryQueryService queries, BackgroundTaskRegistry registry) {
        return new TelemetryLiveHub(queries, new VirtualThreadTickScheduler(registry), Clock.systemUTC(),
                TelemetryLiveHub.DEFAULT_TICK, TelemetryLiveHub.DEFAULT_IDLE_STOP);
    }
}
```

- [ ] **Step 4: Run the tests and see them pass.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='SeriesStreamRequestTest,MultiplexedStreamTest,TelemetryControllerTest,TelemetryLiveHubTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: BUILD SUCCESS. The `2026-12-01`–`2026-12-05` row is 34,560 points at 10 s, so it is rejected.

- [ ] **Step 5: Commit.**
```bash
git add joxette-service/src/main/java/com/joxette/telemetry/read/SeriesStreamRequest.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/SeriesBucketEvent.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/MultiplexedStream.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/SseLiveSubscriber.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/TelemetryController.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/TelemetryReadConfig.java \
  joxette-service/src/test/java/com/joxette/telemetry/read/SeriesStreamRequestTest.java \
  joxette-service/src/test/java/com/joxette/telemetry/read/MultiplexedStreamTest.java \
  joxette-service/src/test/java/com/joxette/telemetry/read/TelemetryControllerTest.java
git commit -m "Telemetry read side: /v1/telemetry endpoints, multiplexed metrics stream and flow stream

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 7: End-to-end IT against a real telemetry server

**Files:**
- Test: `joxette-service/src/test/java/com/joxette/it/TelemetryReadSideIT.java`

**Interfaces:**
- Consumes: `TelemetryTestServer` (Task 1) and the whole HTTP contract from Task 6.
- Produces: an IT that covers the spec's Live push row ("An IT subscribes over SSE and receives a bucket after an export"), here with two series on one multiplexed connection. It also covers series, traces, flow, 503, connection-wide `unavailable`/`available`, and recovery.

- [ ] **Step 1: Write the IT.**
```java
package com.joxette.it;

import com.joxette.telemetry.read.support.TelemetryTestServer;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Joxette's read side against a real joxette-telemetry server in this JVM: data is exported
 * with the OTel SDK straight into the server's OTLP receiver, then read back through
 * /v1/telemetry over Quack. Ordered: the last test stops and restarts the server.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("it")
@Testcontainers
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class TelemetryReadSideIT {

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("apache/kafka-native:4.0.2"));

    static TelemetryTestServer telemetry;
    static final HttpClient HTTP = HttpClient.newHttpClient();
    static final JsonMapper JSON = JsonMapper.builder().build();

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("joxette.kafka.bootstrap-servers", kafka::getBootstrapServers);
        try {
            telemetry = TelemetryTestServer.start(Files.createTempDirectory("telemetry-read-it"));
        } catch (Exception e) {
            throw new IllegalStateException("telemetry server failed to start", e);
        }
        registry.add("joxette.telemetry.query.enabled", () -> "true");
        registry.add("joxette.telemetry.query.endpoint", telemetry::quackEndpoint);
        registry.add("joxette.telemetry.query.token", () -> TelemetryTestServer.QUERY_TOKEN);
    }

    @AfterAll
    static void stopTelemetry() {
        if (telemetry != null) telemetry.close();
    }

    @LocalServerPort int port;

    String base() {
        return "http://localhost:" + port + "/v1/telemetry";
    }

    @Test
    @Order(1)
    void seriesReturnsTheCounterRateFromTheLake() throws Exception {
        exportWritten("orders", 100);
        Instant now = Instant.now();
        String url = base() + "/metrics/series?name=joxette.messages.written&tags=topic%3Dorders&step=10"
                + "&from=" + now.minus(Duration.ofMinutes(5)) + "&to=" + now.plus(Duration.ofMinutes(1));

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            JsonNode body = getJson(url, 200);
            assertThat(body.get("kind").asText()).isEqualTo("COUNTER");
            List<Double> values = new ArrayList<>();
            body.get("buckets").forEach(b -> { if (!b.get("value").isNull()) values.add(b.get("value").asDouble()); });
            assertThat(values).isNotEmpty();
            // 100 records in one 10 s bucket; the shutdown export repeats the cumulative 100 (delta 0)
            assertThat(values.stream().mapToDouble(Double::doubleValue).sum()).isEqualTo(10.0);
        });
    }

    @Test
    @Order(2)
    void oneMetricsStreamPushesTaggedBucketsForEverySeriesAfterAnExport() throws Exception {
        String first = "joxette.messages.written|topic=stream-it|10";
        String second = "joxette.messages.written|topic=stream-it-2|10";
        List<String> lines = openStream(base() + "/metrics/stream?series=" + enc(first) + "&series=" + enc(second));

        exportWritten("stream-it", 42);
        exportWritten("stream-it-2", 7);

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> assertThat(lines)
                .anySatisfy(l -> assertThat(l).startsWith("data:").contains("\"series\":\"" + first + "\""))
                .anySatisfy(l -> assertThat(l).startsWith("data:").contains("\"series\":\"" + second + "\"")));
        assertThat(lines).anySatisfy(l -> assertThat(l).startsWith("event:bucket"));
    }

    @Test
    @Order(3)
    void traceTreeAndTraceListComeFromTheLake() throws Exception {
        String traceId = exportWriteTrace("orders", "general_orders");
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            JsonNode trace = getJson(base() + "/traces/" + traceId, 200);
            JsonNode root = trace.get("roots").get(0);
            assertThat(root.get("name").asText()).isEqualTo("joxette.batch");
            assertThat(root.get("children").get(0).get("name").asText()).isEqualTo("joxette.write");
        });

        Instant now = Instant.now();
        JsonNode list = getJson(base() + "/traces?from=" + now.minus(Duration.ofMinutes(10)) + "&to=" + now.plus(Duration.ofMinutes(1)), 200);
        List<String> ids = new ArrayList<>();
        list.forEach(t -> ids.add(t.get("traceId").asText()));
        assertThat(ids).contains(traceId);
    }

    @Test
    @Order(4)
    void flowHasInstanceTopicAndTableEdges() {
        Instant now = Instant.now();
        String url = base() + "/flow?from=" + now.minus(Duration.ofMinutes(10)) + "&to=" + now.plus(Duration.ofMinutes(1));

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            JsonNode flow = getJson(url, 200);
            List<String> edges = new ArrayList<>();
            flow.get("edges").forEach(e -> edges.add(e.get("id").asText()));
            assertThat(edges).contains("instance:it-node->topic:orders", "topic:orders->table:general_orders");
        });
    }

    @Test
    @Order(5)
    void flowStreamSendsTheCurrentGraph() {
        List<String> lines = openStream(base() + "/flow/stream");

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(lines).anySatisfy(l -> assertThat(l).startsWith("event:flow")));
    }

    @Test
    @Order(6)
    void anOutageIs503AndUnavailableThenAvailableAfterRecovery() throws Exception {
        List<String> lines = openStream(base() + "/flow/stream");
        List<String> metrics = openStream(base() + "/metrics/stream?series=" + enc("joxette.messages.written|topic=orders|10")
                + "&series=" + enc("joxette.consumer.lag||10"));
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(lines).anySatisfy(l -> assertThat(l).startsWith("event:flow")));

        telemetry.stopServer();
        try {
            Instant now = Instant.now();
            HttpResponse<String> r = get(base() + "/flow?from=" + now.minus(Duration.ofMinutes(1)) + "&to=" + now);
            assertThat(r.statusCode()).isEqualTo(503);
            assertThat(JSON.readTree(r.body()).get("errorCode").asText()).isEqualTo("ERR_UPSTREAM_UNAVAILABLE");
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                    assertThat(lines).anySatisfy(l -> assertThat(l).startsWith("event:unavailable")));
        } finally {
            telemetry.startServer();
        }
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            assertThat(lines).anySatisfy(l -> assertThat(l).startsWith("event:available"));
            assertThat(metrics).anySatisfy(l -> assertThat(l).startsWith("event:available"));
        });
        // two keys on one connection, one connection-wide outage signal each way
        assertThat(metrics).filteredOn(l -> l.startsWith("event:unavailable")).hasSize(1);
        assertThat(metrics).filteredOn(l -> l.startsWith("event:available")).hasSize(1);
    }

    // ---- helpers ----

    private static void exportWritten(String topic, long records) throws Exception {
        try (SdkMeterProvider meters = telemetry.meterProvider("it-node")) {
            meters.get("it").counterBuilder("joxette.messages.written").build()
                    .add(records, Attributes.of(AttributeKey.stringKey("topic"), topic));
            TelemetryTestServer.forceFlush(meters);
        }
        telemetry.flush();
    }

    private static String exportWriteTrace(String topic, String tables) throws Exception {
        String traceId;
        try (SdkTracerProvider tracing = telemetry.tracerProvider("it-node")) {
            Tracer tracer = tracing.get("it");
            Span batch = tracer.spanBuilder("joxette.batch").setAttribute("topic", topic).startSpan();
            Span write = tracer.spanBuilder("joxette.write").setParent(Context.root().with(batch))
                    .setAttribute("topic", topic).setAttribute("tables", tables).startSpan();
            write.end();
            batch.end();
            traceId = batch.getSpanContext().getTraceId();
            assertThat(tracing.forceFlush().join(10, TimeUnit.SECONDS).isSuccess()).isTrue();
        }
        telemetry.flush();
        return traceId;
    }

    private static String enc(String seriesKey) {
        return URLEncoder.encode(seriesKey, StandardCharsets.UTF_8);
    }

    private static HttpResponse<String> get(String url) throws Exception {
        return HTTP.send(HttpRequest.newBuilder(URI.create(url)).header("Accept", "application/json").build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private static JsonNode getJson(String url, int expectedStatus) throws Exception {
        HttpResponse<String> r = get(url);
        assertThat(r.statusCode()).as(r.body()).isEqualTo(expectedStatus);
        return JSON.readTree(r.body());
    }

    /** Collects SSE lines on a virtual thread until the connection ends. */
    private static List<String> openStream(String url) {
        List<String> lines = new CopyOnWriteArrayList<>();
        Thread.ofVirtual().name("sse-" + url).start(() -> {
            try {
                HttpResponse<java.util.stream.Stream<String>> r = HTTP.send(
                        HttpRequest.newBuilder(URI.create(url)).header("Accept", "text/event-stream").build(),
                        HttpResponse.BodyHandlers.ofLines());
                r.body().forEach(lines::add);
            } catch (Exception e) {
                lines.add("#closed " + e);
            }
        });
        return lines;
    }
}
```

- [ ] **Step 2: Run it.** Tasks 1–6 are already in, so this IT verifies the integrated behaviour rather than starting red.
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest=TelemetryReadSideIT -Dsurefire.failIfNoSpecifiedTests=false`
Expected: BUILD SUCCESS; 6 tests pass. This needs Docker for the Kafka container.

If a test fails, check the order of the stream assertions before changing any code. Spring writes SSE lines as `event:bucket` and `data:{…}`, with no space after the colon. To prove the IT can detect a regression, temporarily make `MultiplexedStream.onEvent` drop `Bucket` events. Test 2 then fails at the 60 s await. Revert the change.

- [ ] **Step 3: Commit.**
```bash
git add joxette-service/src/test/java/com/joxette/it/TelemetryReadSideIT.java
git commit -m "Telemetry read side: IT against an in-JVM telemetry server (series, SSE bucket, traces, flow, outage)

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 8: OpenAPI, docs and full verification

**Files:**
- Modify: `docs/openapi.json` (regenerated), `docs/telemetry.md`, `CLAUDE.md`

**Interfaces:**
- Consumes: everything above.
- Produces: the committed API contract that 3b's types are checked against, plus the docs.

- [ ] **Step 1: Regenerate the OpenAPI document.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest=SpringDocIT -Dsurefire.failIfNoSpecifiedTests=false && git diff --stat docs/openapi.json`
Expected: `docs/openapi.json` changes. `grep -c '"/v1/telemetry/' docs/openapi.json` prints `6`, and the `MetricSeries`, `SeriesBucket`, `TraceView`, `SpanNode`, `TraceSummary`, `FlowGraph`, `FlowNode` and `FlowEdge` schemas are present. The history endpoints are unchanged: `git diff docs/openapi.json | grep -c '/v1/compaction/history'` prints `0`.

- [ ] **Step 2: Check that the operator contract test still passes.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-operator -am test -Dtest=OpenApiContractTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: BUILD SUCCESS. Only paths were added.

- [ ] **Step 3: Document the read side.** Append to `docs/telemetry.md`, before `## Known limits`:
````markdown
## Read side (Joxette → telemetry)

Joxette reads the lake over Quack from its own in-memory DuckDB (`TelemetryQueryClient`), never through the recording catalog connection.

| Property | Default | Compose env |
|---|---|---|
| `joxette.telemetry.query.enabled` | `false` | `JOXETTE_TELEMETRY_QUERY_ENABLED` |
| `joxette.telemetry.query.endpoint` | `localhost:9494` | `joxette-telemetry:9494` |
| `joxette.telemetry.query.token` | empty | `TELEMETRY_QUERY_TOKEN` (same value as the server) |
| `joxette.telemetry.query.timeout` | `5s` | — |

```bash
JOXETTE_TELEMETRY_OTLP_ENABLED=true JOXETTE_TELEMETRY_QUERY_ENABLED=true \
  docker compose -f docker-compose.app.yml --profile telemetry up
curl -s "localhost:8080/v1/telemetry/metrics/series?name=joxette.messages.written&step=10&from=$(date -u -v-15M +%FT%TZ)&to=$(date -u +%FT%TZ)"
curl -N localhost:8080/v1/telemetry/flow/stream
```

- Endpoints: `GET /v1/telemetry/metrics/series`, `/traces`, `/traces/{traceId}`, `/flow`; SSE `/metrics/stream`, `/flow/stream`. Disabled or unreachable → 503 `ERR_UPSTREAM_UNAVAILABLE`; streams send `event: unavailable` and later `event: available`.
- `/metrics/stream` is multiplexed: repeat `series=<name>|<tags>|<step>` (URL-encoded, 1–32 per connection), e.g. `curl -N "localhost:8080/v1/telemetry/metrics/stream?series=joxette.consumer.lag%7C%7C10&series=joxette.messages.written%7Ctopic%3Dorders%7C10"`. Each `bucket` event is `{series, t, value, min, max}` with `series` echoing the request value; `unavailable`/`available` are per connection.
- Series: step ≥ 10 s and ≤ 2000 points, else 400 (not clamped). Counters are per-second rates (repeated cumulative points de-duplicated, resets handled), gauges avg/min/max, histograms the mean; empty buckets are `null`.
- Live streams: one poller per (name, tags, step) per node, every 5 s, querying only when `max(snapshot_id)` of the lake changed; stopped 30 s after the last subscriber leaves.
- Flow edges come from `joxette.write` spans (`topic`, `tables`) over at least the last 15 minutes (spans are tail-sampled); rates come from the `joxette.messages.written` counter.
- Quack does not accept bound JDBC parameters or READ_ONLY attachments: parameters are bound as `SET VARIABLE` + `getvariable()`, and the client accepts only SELECT/WITH.
````

- [ ] **Step 4: Update CLAUDE.md.** In `### Telemetry (OpenTelemetry)`, after the `**Pipeline (sub-project 2):**` bullet, add:
```
- **Read side (sub-project 3a):** `com.joxette.telemetry.read` — `TelemetryQueryClient` (own in-memory DuckDB, `ATTACH 'quack:…' AS tel`, params via `SET VARIABLE`/`getvariable()` because Quack rejects JDBC `?`, 5 s timeout, any failure → `UpstreamUnavailableException`), `/v1/telemetry/{metrics/series,traces,traces/{id},flow}` and SSE `/metrics/stream` (multiplexed: repeated `series=<name>|<tags>|<step>`, ≤32, buckets tagged with `series`), `/flow/stream`, fed by `TelemetryLiveHub` (one poller per key, 5 s tick, snapshot-id change detection, 30 s idle stop). Off unless `joxette.telemetry.query.enabled=true`. `joxette.write` spans carry a span-only `tables` attribute for the flow map. History endpoints still read the history tables until sub-project 5.
```

- [ ] **Step 5: Run the full verification.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q clean verify`
Expected: exit 0, and `git status --short docs/openapi.json` shows no further change after this run.

- [ ] **Step 6: Commit.**
```bash
git add docs/openapi.json docs/telemetry.md CLAUDE.md
git commit -m "Telemetry read side: OpenAPI contract and docs

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

## Spec coverage

| Spec bullet | Task |
|---|---|
| `TelemetryQueryClient`: dedicated in-memory DuckDB attaching `quack:telemetry:9494` | 1 |
| Parameterised, read-only queries with a 5 s timeout | 1 (`SqlVariables`, `SqlQuery`, timeout) |
| Any failure → `UpstreamUnavailableException` (503 ProblemDetail) | 1, 6 |
| Never touches the shared catalog connection or its monitor | 1 (own DriverManager connection, no catalog bean) |
| `GET /v1/telemetry/metrics/series?name&tags&from&to&step` | 3, 6 |
| `GET /v1/telemetry/traces/{traceId}` → span tree | 4, 6 |
| `GET /v1/telemetry/flow?from&to`: node → topic → table, rates from write counters | 2, 4, 6 |
| `GET /v1/telemetry/metrics/stream` (SSE), here one multiplexed connection for up to 32 series | 5, 6 (`SeriesStreamRequest`, `MultiplexedStream`), 7 |
| `GET /v1/telemetry/flow/stream` (SSE), last minute | 5, 6, 7 |
| `TelemetryLiveHub`: one poller per key, shared, stopped 30 s after the last subscriber | 5 |
| Tick every 5 s; query only on snapshot change; trailing two buckets | 5 (`seriesTail` in 3) |
| Push only new or changed buckets; last bucket re-sent while filling | 5 |
| `event: bucket` `{t, value, min, max}`, here plus `series`; no reliance on `Last-Event-ID` | 5, 6 |
| `event: unavailable`, keep retrying, recover (connection-wide on the multiplexed stream) | 5, 6, 7 |
| Pollers on VTs under `BackgroundTaskRegistry`; queries via `TelemetryQueryClient` | 5, 6 |
| Aggregation at query time with `time_bucket`; counters → per-second rate; gauges → avg/min/max | 3 |
| Server minimum step 10 s, maximum 2000 points (400, not clamped) | 3, 6 |
| Gaps: empty bucket is null, never zero | 3 |
| Metric consumers tolerate repeated cumulative points (spike) | 3 (`DISTINCT`, test), 7 |
| Testing "Live push": shared pollers, stop after 30 s, no query while snapshot unchanged, unavailable then recovered | 5 |
| Testing "Live push": IT subscribes over SSE and receives a bucket after an export | 7 |
| Testing "API contract": `SpringDocIT` regenerates `docs/openapi.json` | 8 |
| Rollout 3: old paths remain alongside (history and live-metrics untouched) | Global Constraints, 8 Step 1 |
| Failure handling: telemetry down → reads 503, recording unaffected | 1, 6, 7 |
| Every history entry links to its trace view | 4 (`TraceSummary.runId`; the UI join is in 3b) |
