# OTel Spike + Instrumentation (Sub-projects 0 and 1) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:**

- Prove the `otlp` + Quack telemetry store works (spike).
- Add OpenTelemetry traces and OTLP metrics to Joxette's recording pipeline and maintenance runs, without removing anything that exists today.

**Architecture:**

- Micrometer Observation API, bridged to the OTel SDK by `spring-boot-starter-opentelemetry`.
- OTLP export of traces and metrics, gated by `joxette.telemetry.otlp.enabled` (default `false`).
- The pipeline trace unit is the coalesced batch: `joxette.batch` → `joxette.route` → `joxette.write`. `joxette.write` runs on the drain VT, and its parent `Observation` is carried in `WriteBatch`.
- Compaction, retention and reconciliation runs each emit one root span. Its attributes match the existing history-table columns one for one.
- `/actuator/prometheus`, `JoxetteMetrics` and the history tables are untouched.

**Tech Stack:**

- Spring Boot 4.2.0 (`spring-boot-starter-opentelemetry`)
- Micrometer Observation / Tracing
- OpenTelemetry Java SDK 1.68.0 (BOM-managed)
- `micrometer-observation-test`, `opentelemetry-sdk-testing`
- DuckDB JDBC 2.0.1.0 (spike)
- jbang (spike)

**Spec:** `docs/superpowers/specs/2026-12-03-otel-telemetry-design.md`

## Global Constraints

**Build and environment**

- JDK 25: `export JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal`.
- Build with `mvn`. There is no `./mvnw`.
- Commit messages end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

**Observation model**

- Observation names: `joxette.batch`, `joxette.route`, `joxette.write`, `joxette.compaction`, `joxette.retention`, `joxette.reconciliation`.
- Low-cardinality tags (become metric dimensions):
  - pipeline: `topic`, `outcome`;
  - maintenance: `trigger`, `outcome`.
- `outcome` values are exactly `completed` or `failed`.
- `trigger` values are `TriggerSource.getValue()`: `scheduled` or `manual`; `unknown` when it can't be resolved.
- Span-only (high-cardinality) attributes include `joxette.maintenance=true` on all maintenance spans, and `joxette.run.id`.
- `entity_id`, offsets, keys and message content are never low-cardinality tags.
- Producer `traceparent` headers become span links on `joxette.batch`, capped at **32** per batch.

**Configuration and compatibility**

- `joxette.telemetry.otlp.enabled` defaults to `false`.
- `joxette.telemetry.otlp.endpoint` defaults to `http://localhost:4318`.
- Metric export step `10s`, aggregation temporality `cumulative`, tracing sampling probability `1.0` (the Collector tail-samples later).
- The resource attribute `service.instance.id` equals `InstanceRegistry`'s `hostname:pid` instance id; `service.name=joxette`.
- No existing meter, endpoint or table is removed or renamed.
- These Prometheus metrics must keep existing for the alerts: `joxette_consumer_lag`, `joxette_write_channel_depth`, `joxette_sink_state`.
- Cardinality guard: the tag keys `entity_id`, `offset`, `kafka_offset`, `key` are stripped, and each meter name is capped at **1000** distinct tag sets.

---

## File Structure

**Spike (Task 0)**

- `docs/superpowers/spikes/otlp-quack/TelemetrySpikeServer.java`: jbang server. Opens DuckDB, attaches a DuckLake, runs `otlp_serve` and `quack_serve`, then stays alive.
- `docs/superpowers/spikes/otlp-quack/SendSpans.java`: jbang OTLP sender. Sends spans and a metric through the OTel SDK.
- `docs/superpowers/spikes/otlp-quack/QuackClient.java`: jbang client. Attaches over Quack and queries the tables.
- `docs/superpowers/spikes/2026-12-03-otlp-quack-spike.md`: findings and the decision.

**Instrumentation**, all under `joxette-service/`:

- Modify `pom.xml`:
  - add `spring-boot-starter-opentelemetry`;
  - test dependencies: `micrometer-observation-test`, `opentelemetry-sdk-testing`, `spring-boot-micrometer-tracing-test`, `spring-boot-micrometer-metrics-test`.
- Modify `src/main/resources/application.yml`: telemetry gate and OTLP settings.
- Create `src/main/java/com/joxette/telemetry/InstanceIdResourceAttributePostProcessor.java`: sets `service.instance.id`.
- Create `src/main/resources/META-INF/spring.factories`: registers the post-processor.
- Modify `src/main/java/com/joxette/cluster/InstanceRegistry.java`: expose `localInstanceId()`.
- Create `src/main/java/com/joxette/telemetry/PipelineObservations.java`: names, keys, factories, producer links.
- Create `src/main/java/com/joxette/telemetry/MaintenanceObservation.java`: start and finish for maintenance runs.
- Create `src/main/java/com/joxette/telemetry/CardinalityGuardMeterFilter.java`: the tag-strip and cap filter.
- Create `src/main/java/com/joxette/telemetry/TelemetryConfig.java`: filter bean and shutdown flush.
- Create `src/main/java/com/joxette/telemetry/TelemetryShutdownFlush.java`: a `SmartLifecycle` that flushes spans after background tasks stop.
- Modify `src/main/java/com/joxette/metrics/JoxetteMetrics.java`: add an `ObservationRegistry` accessor, injected through a setter.
- Modify `src/main/java/com/joxette/recording/WriteBatch.java`: add the `parent` component and `withParent`.
- Modify `src/main/java/com/joxette/recording/TopicRecorder.java`: `joxette.batch` and `joxette.route` observations, plus links.
- Modify `src/main/java/com/joxette/recording/DuckLakeWriteChannel.java`: `joxette.write` observation.
- Modify `src/main/java/com/joxette/compaction/CompactionService.java`, `RetentionService.java` and `reconciliation/ReconciliationService.java`: maintenance spans.
- Create `src/main/java/com/joxette/telemetry/TraceParent.java`: W3C `traceparent` capture and attach, for Pekko messages that may cross nodes.
- Modify `src/main/java/com/joxette/compaction/CompactionSingletonActor.java` and `CompactionController.java`: carry the caller's `traceparent` string.
- Tests:
  - `src/test/java/com/joxette/telemetry/*Test.java`
  - `src/test/java/com/joxette/recording/WriteBatchParentTest.java`
  - `src/test/java/com/joxette/recording/DuckLakeWriteChannelObservationTest.java`
  - additions to `CompactionServiceTest`, `RetentionServiceRewriteTest` and `ReconciliationServiceLifecycleTest`
  - `src/test/java/com/joxette/it/TelemetryTracingIT.java`

---

### Task 0: Spike — otlp_serve + quack_serve in one process

**Files:**
- Create: `docs/superpowers/spikes/otlp-quack/TelemetrySpikeServer.java`
- Create: `docs/superpowers/spikes/otlp-quack/SendSpans.java`
- Create: `docs/superpowers/spikes/otlp-quack/QuackClient.java`
- Create: `docs/superpowers/spikes/2026-12-03-otlp-quack-spike.md`

**Interfaces:**
- Consumes: nothing.
- Produces: a findings doc. It must answer four things:
  - **Q1:** whether both servers can run in one process.
  - **Q2:** the exact client `ATTACH` syntax.
  - **Q3:** whether gRPC works.
  - **Q4:** whether the extension creates a logs table, and its columns (no logs are sent; just record what exists).

  It must also record the observed table and column names. Sub-project 2's plan depends on these answers. Sub-project 1 (Tasks 1–8) does **not** depend on the spike and can proceed in parallel.

This task is exploratory, so there's no TDD here. Each step records what it observes in the findings doc.

- [ ] **Step 1: Write the server script**

```java
///usr/bin/env jbang "$0" "$@" ; exit $?
//DEPS org.duckdb:duckdb_jdbc:2.0.1.0
//JAVA 25

import java.nio.file.*;
import java.sql.*;

/** Spike: one DuckDB process running the otlp receiver and a Quack server over its own DuckLake. */
public class TelemetrySpikeServer {
    public static void main(String[] args) throws Exception {
        Path dir = Files.createDirectories(Path.of(args.length > 0 ? args[0] : "/tmp/otlp-spike"));
        try (Connection c = DriverManager.getConnection("jdbc:duckdb:");
             Statement st = c.createStatement()) {
            for (String sql : new String[] {
                    "INSTALL ducklake", "LOAD ducklake",
                    "INSTALL otlp FROM community", "LOAD otlp",
                    "INSTALL quack", "LOAD quack",
                    "ATTACH 'ducklake:" + dir.resolve("telemetry.ducklake") + "' AS tlake (DATA_PATH '" + dir.resolve("data") + "/')",
            }) {
                System.out.println("> " + sql);
                st.execute(sql);
            }
            run(st, "SELECT * FROM otlp_serve('http://0.0.0.0:4318', transport := 'http', catalog := 'tlake')");
            run(st, "SELECT * FROM quack_serve('quack:0.0.0.0:9494', token := 'spike-token')");
            System.out.println("READY — both servers started; sleeping. Ctrl-C to stop.");
            Thread.sleep(Long.MAX_VALUE);
        }
    }

    private static void run(Statement st, String sql) {
        System.out.println("> " + sql);
        try (ResultSet rs = st.executeQuery(sql)) {
            int cols = rs.getMetaData().getColumnCount();
            while (rs.next()) {
                StringBuilder row = new StringBuilder("  ");
                for (int i = 1; i <= cols; i++) row.append(rs.getMetaData().getColumnName(i)).append('=').append(rs.getString(i)).append(' ');
                System.out.println(row);
            }
        } catch (SQLException e) {
            System.out.println("  FAILED: " + e.getMessage());
        }
    }
}
```

- [ ] **Step 2: Run the server in the background and capture its output**

Run (from the repo root):
```bash
jbang docs/superpowers/spikes/otlp-quack/TelemetrySpikeServer.java /tmp/otlp-spike > /tmp/otlp-spike-server.log 2>&1 &
```
Then wait up to 60s for `READY` to appear in `/tmp/otlp-spike-server.log`. Run `lsof -iTCP:4318 -iTCP:9494 -sTCP:LISTEN` to confirm both ports are listening.

If either `SELECT ... otlp_serve(...)` or `quack_serve(...)` prints `FAILED`, record the exact error in the findings doc. Then retry using the signature the error message suggests (`CALL otlp_serve(...)`, or the positional form `otlp_serve('localhost:4318')`), and record which form worked. That answers **Q1**.

- [ ] **Step 3: Write the sender script**

```java
///usr/bin/env jbang "$0" "$@" ; exit $?
//DEPS io.opentelemetry:opentelemetry-sdk:1.68.0
//DEPS io.opentelemetry:opentelemetry-exporter-otlp:1.68.0
//JAVA 25

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Scope;
import io.opentelemetry.exporter.otlp.http.metrics.OtlpHttpMetricExporter;
import io.opentelemetry.exporter.otlp.http.trace.OtlpHttpSpanExporter;
import io.opentelemetry.exporter.otlp.trace.OtlpGrpcSpanExporter;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import io.opentelemetry.sdk.trace.export.SpanExporter;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

/** Spike: sends a two-span trace and one counter. arg0 = http|grpc (default http). */
public class SendSpans {
    public static void main(String[] args) throws Exception {
        boolean grpc = args.length > 0 && args[0].equals("grpc");
        Resource resource = Resource.getDefault().merge(Resource.create(Attributes.of(
                AttributeKey.stringKey("service.name"), "joxette",
                AttributeKey.stringKey("service.instance.id"), "spike-host:1")));
        SpanExporter exporter = grpc
                ? OtlpGrpcSpanExporter.builder().setEndpoint("http://localhost:4317").build()
                : OtlpHttpSpanExporter.builder().setEndpoint("http://localhost:4318/v1/traces").build();
        SdkTracerProvider tp = SdkTracerProvider.builder().setResource(resource)
                .addSpanProcessor(SimpleSpanProcessor.create(exporter)).build();
        SdkMeterProvider mp = SdkMeterProvider.builder().setResource(resource)
                .registerMetricReader(PeriodicMetricReader.builder(
                        OtlpHttpMetricExporter.builder().setEndpoint("http://localhost:4318/v1/metrics").build())
                        .setInterval(Duration.ofSeconds(1)).build())
                .build();

        Tracer tracer = tp.get("spike");
        Span root = tracer.spanBuilder("joxette.compaction")
                .setAttribute("joxette.maintenance", "true")
                .setAttribute("files_processed", 120L).startSpan();
        try (Scope ignored = root.makeCurrent()) {
            tracer.spanBuilder("joxette.write").setAttribute("rows", 10L).startSpan().end();
        }
        root.end();
        mp.get("spike").counterBuilder("joxette.spike.count").build().add(5);

        System.out.println("trace_id=" + root.getSpanContext().getTraceId());
        tp.forceFlush().join(10, TimeUnit.SECONDS);
        mp.forceFlush().join(10, TimeUnit.SECONDS);
        tp.shutdown().join(10, TimeUnit.SECONDS);
        mp.shutdown().join(10, TimeUnit.SECONDS);
    }
}
```

- [ ] **Step 4: Send over HTTP**

Run: `jbang docs/superpowers/spikes/otlp-quack/SendSpans.java http`

Expected: it prints `trace_id=<32 hex>` and logs no exporter errors. Record the trace id and any warnings.

- [ ] **Step 5: Write the Quack client**

```java
///usr/bin/env jbang "$0" "$@" ; exit $?
//DEPS org.duckdb:duckdb_jdbc:2.0.1.0
//JAVA 25

import java.sql.*;

/** Spike: attaches the telemetry lake over Quack and dumps what arrived. */
public class QuackClient {
    public static void main(String[] args) throws Exception {
        try (Connection c = DriverManager.getConnection("jdbc:duckdb:");
             Statement st = c.createStatement()) {
            st.execute("INSTALL quack");
            st.execute("LOAD quack");
            String[] attachForms = {
                    "ATTACH 'quack:localhost:9494' AS tel (TOKEN 'spike-token')",
                    "ATTACH 'quack:localhost:9494' AS tel (TYPE quack, TOKEN 'spike-token')",
                    "CREATE SECRET (TYPE quack, TOKEN 'spike-token'); ATTACH 'quack:localhost:9494' AS tel",
            };
            boolean attached = false;
            for (String form : attachForms) {
                try {
                    for (String part : form.split(";")) st.execute(part.trim());
                    System.out.println("ATTACH OK: " + form);
                    attached = true;
                    break;
                } catch (SQLException e) {
                    System.out.println("ATTACH FAILED: " + form + " -> " + e.getMessage());
                }
            }
            if (!attached) return;
            dump(st, "SELECT table_name FROM information_schema.tables WHERE table_catalog = 'tel' ORDER BY 1");
            dump(st, "DESCRIBE tel.otlp_traces");
            dump(st, "SELECT trace_id, span_id, parent_span_id, service_name, name, span_attributes FROM tel.otlp_traces ORDER BY start_time_unix_nano");
            dump(st, "SELECT * FROM tel.otlp_metrics_sum LIMIT 5");
            dump(st, "DESCRIBE tel.otlp_logs"); // Q4: FAILED here just means no logs table by that name; check the table list above
            dump(st, "FROM quack_query('quack:localhost:9494', $$ SELECT count(*) AS spans FROM tlake.otlp_traces $$)");
        }
    }

    private static void dump(Statement st, String sql) {
        System.out.println("> " + sql);
        try (ResultSet rs = st.executeQuery(sql)) {
            ResultSetMetaData md = rs.getMetaData();
            while (rs.next()) {
                StringBuilder row = new StringBuilder("  ");
                for (int i = 1; i <= md.getColumnCount(); i++) row.append(md.getColumnName(i)).append('=').append(rs.getString(i)).append(" | ");
                System.out.println(row);
            }
        } catch (SQLException e) {
            System.out.println("  FAILED: " + e.getMessage());
        }
    }
}
```

- [ ] **Step 6: Query after the seal window**

Wait 6 seconds after Step 4, because the receiver seals every 5s. Then run:

`jbang docs/superpowers/spikes/otlp-quack/QuackClient.java`

Expected:
- one `ATTACH OK` line, which answers **Q2**;
- the table list includes `otlp_traces` and the `otlp_metrics_*` tables;
- two rows in `otlp_traces`, where the `joxette.write` row has `parent_span_id` equal to the `joxette.compaction` row's `span_id`.

Record the exact working ATTACH form, the full `DESCRIBE tel.otlp_traces` output, and how `span_attributes` is typed (MAP, JSON or VARIANT). For **Q4**, record any logs table in the table list and its `DESCRIBE` output.

- [ ] **Step 7: Try gRPC**

1. Stop the server: `kill %1`, or kill the PID from `lsof`.
2. Edit Step 1's `otlp_serve` line to use `transport := 'grpc'` on `0.0.0.0:4317`, and rerun Step 2.
3. Run `jbang docs/superpowers/spikes/otlp-quack/SendSpans.java grpc`, wait 6s, then rerun Step 6.

Record whether the spans arrived. That answers **Q3**. Revert the edit afterwards, so the committed script uses HTTP.

- [ ] **Step 8: Check data loss when the receiver is killed**

1. Restart the HTTP server (Step 2).
2. Run Step 4, then **within 2 seconds** run `kill -9` on the server PID.
3. Restart the server, wait 6s, then run Step 6.

Record whether the trace from step 2 survived. This confirms or refutes the ~5s loss window in the spec.

- [ ] **Step 9: Write the findings doc**

Create `docs/superpowers/spikes/2026-12-03-otlp-quack-spike.md`:

```markdown
# Spike: otlp_serve + quack_serve in one DuckDB process (2026-12-03)

## Answers
- **Q1 — both servers in one process:** <yes/no + the exact SQL forms that worked>
- **Q2 — client attach syntax:** `<exact ATTACH statement that worked>`
- **Q3 — gRPC ingest:** <works / not supported + error text>
- **Kill -9 within the seal window:** <trace survived / was lost>
- **Q4 — logs table:** <table name + DESCRIBE output, or "none created">

## Observed schema
<paste DESCRIBE tel.otlp_traces output; note span_attributes type and the metrics tables listed>

## Decision for sub-project 2
<"Single process as designed" OR "Fallback: standalone duckdb-otlp receiver + separate Quack process", with one-line reason>
```

Fill every `<...>` with what was observed. Don't commit the doc until every answer has a value.

- [ ] **Step 10: Stop the server and commit**

```bash
kill %1 2>/dev/null || true
git add docs/superpowers/spikes/
git commit -m "Spike otlp_serve + quack_serve telemetry store

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 1: Dependencies, OTLP gate and instance resource attribute

**Files:**
- Modify: `joxette-service/pom.xml` (dependencies block, near `micrometer-registry-prometheus` at line ~66; test deps near `spring-boot-starter-test` at line ~209)
- Modify: `joxette-service/src/main/resources/application.yml:25-36` (the `management:` block)
- Modify: `joxette-service/src/main/java/com/joxette/cluster/InstanceRegistry.java:324` (`resolveInstanceId`)
- Create: `joxette-service/src/main/java/com/joxette/telemetry/InstanceIdResourceAttributePostProcessor.java`
- Create: `joxette-service/src/main/resources/META-INF/spring.factories`
- Test: `joxette-service/src/test/java/com/joxette/telemetry/InstanceIdResourceAttributePostProcessorTest.java`

**Interfaces:**
- Produces:
  - `public static String InstanceRegistry.localInstanceId()`
  - the property `management.opentelemetry.resource-attributes.service.instance.id`
  - an `ObservationRegistry` bean wired to tracing, auto-configured by the starter. Later tasks inject it.

- [ ] **Step 1: Add the dependencies**

In `joxette-service/pom.xml`, after the `micrometer-registry-prometheus` dependency, add:

```xml
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-opentelemetry</artifactId>
        </dependency>
```

After `spring-boot-starter-test`, add:

```xml
        <dependency>
            <groupId>io.micrometer</groupId>
            <artifactId>micrometer-observation-test</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>io.opentelemetry</groupId>
            <artifactId>opentelemetry-sdk-testing</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-micrometer-tracing-test</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-micrometer-metrics-test</artifactId>
            <scope>test</scope>
        </dependency>
```

Run: `cd joxette-service && mvn -q dependency:tree -Dincludes=io.opentelemetry:opentelemetry-sdk,io.micrometer:micrometer-tracing-bridge-otel,io.micrometer:micrometer-registry-otlp`

Expected: all three appear, with versions resolved from the Boot BOM. If any test artifact fails to resolve without a version, run `mcs search <groupId:artifactId>` and add the `<version>` that matches the BOM's line, for example `1.68.0` for `opentelemetry-sdk-testing`.

- [ ] **Step 2: Write the failing post-processor test**

```java
package com.joxette.telemetry;

import com.joxette.cluster.InstanceRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.MapPropertySource;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class InstanceIdResourceAttributePostProcessorTest {

    private static final String KEY = "management.opentelemetry.resource-attributes.service.instance.id";

    @Test
    void setsServiceInstanceIdToRegistryInstanceId() {
        StandardEnvironment env = new StandardEnvironment();

        new InstanceIdResourceAttributePostProcessor().postProcessEnvironment(env, new SpringApplication());

        assertThat(env.getProperty(KEY)).isEqualTo(InstanceRegistry.localInstanceId());
        assertThat(env.getProperty(KEY)).matches(".+:\\d+");
    }

    @Test
    void doesNotOverrideAnExplicitValue() {
        StandardEnvironment env = new StandardEnvironment();
        env.getPropertySources().addFirst(new MapPropertySource("explicit", Map.of(KEY, "pinned-id")));

        new InstanceIdResourceAttributePostProcessor().postProcessEnvironment(env, new SpringApplication());

        assertThat(env.getProperty(KEY)).isEqualTo("pinned-id");
    }
}
```

- [ ] **Step 3: Run it to confirm it fails**

Run: `cd joxette-service && mvn -q test -Dtest=InstanceIdResourceAttributePostProcessorTest`

Expected: compilation FAILS, because `InstanceIdResourceAttributePostProcessor` and `InstanceRegistry.localInstanceId` don't exist yet.

- [ ] **Step 4: Implement**

In `InstanceRegistry.java`, replace `private static String resolveInstanceId()` with:

```java
    /**
     * This process's instance id ({@code hostname:pid}). Deterministic for the life of
     * the JVM, so telemetry (OTel {@code service.instance.id}) can use the same value
     * before this bean exists.
     */
    public static String localInstanceId() {
        String host;
        try {
            host = InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            host = "unknown";
        }
        return host + ":" + ProcessHandle.current().pid();
    }
```

Change the constructor's `this.instanceId = resolveInstanceId();` to `this.instanceId = localInstanceId();`.

Create `InstanceIdResourceAttributePostProcessor.java`:

```java
package com.joxette.telemetry;

import com.joxette.cluster.InstanceRegistry;
import org.springframework.boot.EnvironmentPostProcessor;
import org.springframework.boot.SpringApplication;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.MapPropertySource;

import java.util.Map;

/**
 * Sets the OTel {@code service.instance.id} resource attribute to the same
 * {@code hostname:pid} id {@link InstanceRegistry} writes to {@code joxette_instances},
 * so telemetry joins to cluster state. Added last, so any explicit value wins.
 * Applies to both traces and Micrometer's OTLP registry, which read the property.
 */
public class InstanceIdResourceAttributePostProcessor implements EnvironmentPostProcessor {

    static final String KEY = "management.opentelemetry.resource-attributes.service.instance.id";

    @Override
    public void postProcessEnvironment(ConfigurableEnvironment environment, SpringApplication application) {
        if (environment.containsProperty(KEY)) {
            return;
        }
        environment.getPropertySources().addLast(new MapPropertySource(
                "joxetteInstanceIdResourceAttribute", Map.of(KEY, InstanceRegistry.localInstanceId())));
    }
}
```

Create `src/main/resources/META-INF/spring.factories`:

```properties
org.springframework.boot.EnvironmentPostProcessor=\
com.joxette.telemetry.InstanceIdResourceAttributePostProcessor
```

- [ ] **Step 5: Add the configuration**

In `application.yml`, replace the `management:` block (lines 25–36) with:

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,info,metrics,prometheus
  endpoint:
    health:
      show-details: always
  metrics:
    export:
      prometheus:
        enabled: true
  # ---------------------------------------------------------------------------
  # OpenTelemetry (OTLP) export — off by default; flip joxette.telemetry.otlp.enabled.
  # Spans are always created (sampling 1.0) so trace ids appear in logs/ProblemDetails;
  # the OTel Collector does tail sampling before storage. Prometheus stays on regardless.
  # ---------------------------------------------------------------------------
  tracing:
    sampling:
      probability: 1.0
    export:
      enabled: ${joxette.telemetry.otlp.enabled:false}
  otlp:
    metrics:
      export:
        enabled: ${joxette.telemetry.otlp.enabled:false}
        url: ${joxette.telemetry.otlp.endpoint:http://localhost:4318}/v1/metrics
        step: 10s
        aggregation-temporality: cumulative
  opentelemetry:
    resource-attributes:
      service.name: joxette
    tracing:
      export:
        otlp:
          endpoint: ${joxette.telemetry.otlp.endpoint:http://localhost:4318}/v1/traces
```

At the end of the `joxette:` block, add:

```yaml
  # OpenTelemetry export (see management.tracing / management.otlp above).
  telemetry:
    otlp:
      enabled: false
      endpoint: "http://localhost:4318"
```

- [ ] **Step 6: Run the test and a context smoke check**

Run: `cd joxette-service && mvn -q test -Dtest='InstanceIdResourceAttributePostProcessorTest,HealthControllerInlinedDataSizeTest'`

Expected: PASS. The second test confirms the context still starts with the starter on the classpath.

- [ ] **Step 7: Commit**

```bash
git add joxette-service/pom.xml joxette-service/src/main/resources/application.yml \
  joxette-service/src/main/resources/META-INF/spring.factories \
  joxette-service/src/main/java/com/joxette/cluster/InstanceRegistry.java \
  joxette-service/src/main/java/com/joxette/telemetry/InstanceIdResourceAttributePostProcessor.java \
  joxette-service/src/test/java/com/joxette/telemetry/InstanceIdResourceAttributePostProcessorTest.java
git commit -m "Add OpenTelemetry starter behind joxette.telemetry.otlp.enabled

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 2: Observation helpers and registry access

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/telemetry/PipelineObservations.java`
- Create: `joxette-service/src/main/java/com/joxette/telemetry/MaintenanceObservation.java`
- Modify: `joxette-service/src/main/java/com/joxette/metrics/JoxetteMetrics.java` (add a field, setter and accessor after the `registry` field)
- Test: `joxette-service/src/test/java/com/joxette/telemetry/MaintenanceObservationTest.java`
- Test: `joxette-service/src/test/java/com/joxette/telemetry/PipelineObservationsTest.java`

**Interfaces:**
- Produces:
  - `JoxetteMetrics.observationRegistry()` returns an `ObservationRegistry`; it's `ObservationRegistry.NOOP` until Spring injects one.
  - `JoxetteMetrics.setObservationRegistry(ObservationRegistry)`.
  - `PipelineObservations`:
    - constants `BATCH = "joxette.batch"`, `ROUTE = "joxette.route"`, `WRITE = "joxette.write"`, `TOPIC = "topic"`, `OUTCOME = "outcome"`, `COMPLETED = "completed"`, `FAILED = "failed"`, `MAX_LINKS = 32`;
    - `static Observation batch(ObservationRegistry, String topic, List<ConsumerRecord<String, byte[]>> records)`, not started;
    - `static Observation route(ObservationRegistry, String topic)`, not started;
    - `static Observation write(ObservationRegistry, String topic, Observation parentOrNull)`, not started;
    - `static int linkProducers(List<ConsumerRecord<String, byte[]>> records)`, which adds links to the current OTel span and returns how many it added;
    - `static List<SpanContext> producerContexts(List<ConsumerRecord<String, byte[]>> records)`.
  - `MaintenanceObservation`:
    - `static Observation start(String name, ObservationRegistry, long runId, TriggerSource triggerOrNull)`;
    - `static void finish(Observation, Throwable errorOrNull, Map<String, Object> attributes)`.

- [ ] **Step 1: Write the failing tests**

`MaintenanceObservationTest.java`:

```java
package com.joxette.telemetry;

import com.joxette.compaction.TriggerSource;
import io.micrometer.observation.Observation;
import io.micrometer.observation.tck.TestObservationRegistry;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static io.micrometer.observation.tck.TestObservationRegistryAssert.assertThat;

class MaintenanceObservationTest {

    @Test
    void completedRun_hasTagsAndAttributes() {
        TestObservationRegistry registry = TestObservationRegistry.create();

        Observation obs = MaintenanceObservation.start("joxette.compaction", registry, 7L, TriggerSource.MANUAL);
        Map<String, Object> attrs = new LinkedHashMap<>();
        attrs.put("files_processed", 120L);
        attrs.put("targets", List.of("order", "payment"));
        attrs.put("error_message", null);
        MaintenanceObservation.finish(obs, null, attrs);

        assertThat(registry).hasObservationWithNameEqualTo("joxette.compaction").that()
                .hasBeenStarted().hasBeenStopped()
                .hasLowCardinalityKeyValue("trigger", "manual")
                .hasLowCardinalityKeyValue("outcome", "completed")
                .hasHighCardinalityKeyValue("joxette.maintenance", "true")
                .hasHighCardinalityKeyValue("joxette.run.id", "7")
                .hasHighCardinalityKeyValue("files_processed", "120")
                .hasHighCardinalityKeyValue("targets", "order,payment")
                .doesNotHaveHighCardinalityKeyValueWithKey("error_message");
    }

    @Test
    void failedRun_recordsErrorAndFailedOutcome() {
        TestObservationRegistry registry = TestObservationRegistry.create();
        RuntimeException boom = new RuntimeException("boom");

        Observation obs = MaintenanceObservation.start("joxette.retention", registry, 3L, null);
        MaintenanceObservation.finish(obs, boom, Map.of("error_message", "boom"));

        assertThat(registry).hasObservationWithNameEqualTo("joxette.retention").that()
                .hasLowCardinalityKeyValue("trigger", "unknown")
                .hasLowCardinalityKeyValue("outcome", "failed")
                .hasHighCardinalityKeyValue("error_message", "boom")
                .assertThatError().isSameAs(boom);
    }
}
```

`PipelineObservationsTest.java`:

```java
package com.joxette.telemetry;

import io.opentelemetry.api.trace.SpanContext;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class PipelineObservationsTest {

    private static final String TRACE = "4bf92f3577b34da6a3ce929d0e0e4736";

    private static ConsumerRecord<String, byte[]> record(long offset, String traceparent) {
        RecordHeaders headers = new RecordHeaders();
        if (traceparent != null) {
            headers.add("traceparent", traceparent.getBytes(StandardCharsets.UTF_8));
        }
        return new ConsumerRecord<>("t", 0, offset, 0L, TimestampType.CREATE_TIME, -1, -1,
                "k", new byte[0], headers, Optional.empty());
    }

    @ParameterizedTest
    @CsvSource(nullValues = "NULL", value = {
            "00-" + TRACE + "-00f067aa0ba902b7-01, 1",
            "garbage,                                0",
            "NULL,                                   0"
    })
    void producerContexts_parsesValidTraceparentOnly(String header, int expected) {
        List<SpanContext> contexts = PipelineObservations.producerContexts(List.of(record(0, header)));

        assertThat(contexts).hasSize(expected);
        contexts.forEach(c -> assertThat(c.getTraceId()).isEqualTo(TRACE));
    }

    @Test
    void producerContexts_capsAtMaxLinks() {
        List<ConsumerRecord<String, byte[]>> records = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            records.add(record(i, "00-" + TRACE + "-%016x-01".formatted(i + 1)));
        }

        assertThat(PipelineObservations.producerContexts(records)).hasSize(PipelineObservations.MAX_LINKS);
    }
}
```

- [ ] **Step 2: Run them to confirm they fail**

Run: `cd joxette-service && mvn -q test -Dtest='MaintenanceObservationTest,PipelineObservationsTest'`

Expected: compilation FAILS, because the classes don't exist yet.

- [ ] **Step 3: Implement `MaintenanceObservation`**

```java
package com.joxette.telemetry;

import com.joxette.compaction.TriggerSource;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;

import java.util.Collection;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * One root span per maintenance run (compaction / retention / reconciliation).
 * Span attributes mirror the run's history-table columns one-for-one so sub-project 3
 * can rebuild a history entry from a span. {@code joxette.maintenance=true} is what the
 * Collector's tail sampler keys on to always keep these.
 */
public final class MaintenanceObservation {

    public static final String MAINTENANCE = "joxette.maintenance";
    public static final String RUN_ID = "joxette.run.id";
    public static final String TRIGGER = "trigger";

    private MaintenanceObservation() {}

    public static Observation start(String name, ObservationRegistry registry, long runId, TriggerSource trigger) {
        return Observation.createNotStarted(name, registry)
                .contextualName(name)
                .lowCardinalityKeyValue(TRIGGER, trigger == null ? "unknown" : trigger.getValue())
                .highCardinalityKeyValue(MAINTENANCE, "true")
                .highCardinalityKeyValue(RUN_ID, Long.toString(runId))
                .start();
    }

    /** Null attribute values are skipped; collections are joined with commas. */
    public static void finish(Observation observation, Throwable error, Map<String, Object> attributes) {
        attributes.forEach((key, value) -> {
            if (value != null) {
                observation.highCardinalityKeyValue(key, render(value));
            }
        });
        observation.lowCardinalityKeyValue(PipelineObservations.OUTCOME,
                error == null ? PipelineObservations.COMPLETED : PipelineObservations.FAILED);
        if (error != null) {
            observation.error(error);
        }
        observation.stop();
    }

    private static String render(Object value) {
        if (value instanceof Collection<?> c) {
            return c.stream().map(String::valueOf).collect(Collectors.joining(","));
        }
        return String.valueOf(value);
    }
}
```

- [ ] **Step 4: Implement `PipelineObservations`**

```java
package com.joxette.telemetry;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.TextMapGetter;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.StreamSupport;

/**
 * Names, keys and factories for the recording-pipeline observations. One trace per
 * coalesced batch: {@code joxette.batch} (root) → {@code joxette.route} → {@code joxette.write}
 * (on the drain VT, parented explicitly via {@code WriteBatch.parent()}).
 */
public final class PipelineObservations {

    public static final String BATCH = "joxette.batch";
    public static final String ROUTE = "joxette.route";
    public static final String WRITE = "joxette.write";
    public static final String TOPIC = "topic";
    public static final String OUTCOME = "outcome";
    public static final String COMPLETED = "completed";
    public static final String FAILED = "failed";
    public static final int MAX_LINKS = 32;

    private static final TextMapGetter<Headers> KAFKA_HEADERS = new TextMapGetter<>() {
        @Override
        public Iterable<String> keys(Headers carrier) {
            return StreamSupport.stream(carrier.spliterator(), false).map(Header::key).toList();
        }

        @Override
        public String get(Headers carrier, String key) {
            if (carrier == null) return null;
            Header h = carrier.lastHeader(key);
            return h == null || h.value() == null ? null : new String(h.value(), StandardCharsets.UTF_8);
        }
    };

    private PipelineObservations() {}

    public static Observation batch(ObservationRegistry registry, String topic,
                                    List<ConsumerRecord<String, byte[]>> records) {
        long partitions = records.stream().mapToInt(ConsumerRecord::partition).distinct().count();
        return Observation.createNotStarted(BATCH, registry)
                .contextualName(BATCH)
                .lowCardinalityKeyValue(TOPIC, topic)
                .highCardinalityKeyValue("records", Integer.toString(records.size()))
                .highCardinalityKeyValue("partitions", Long.toString(partitions));
    }

    public static Observation route(ObservationRegistry registry, String topic) {
        return Observation.createNotStarted(ROUTE, registry)
                .contextualName(ROUTE)
                .lowCardinalityKeyValue(TOPIC, topic);
    }

    public static Observation write(ObservationRegistry registry, String topic, Observation parent) {
        Observation obs = Observation.createNotStarted(WRITE, registry)
                .contextualName(WRITE)
                .lowCardinalityKeyValue(TOPIC, topic);
        if (parent != null) {
            obs.parentObservation(parent);
        }
        return obs;
    }

    /** Valid W3C {@code traceparent} contexts from the records' headers, first {@value #MAX_LINKS} only. */
    public static List<SpanContext> producerContexts(List<ConsumerRecord<String, byte[]>> records) {
        W3CTraceContextPropagator propagator = W3CTraceContextPropagator.getInstance();
        List<SpanContext> out = new ArrayList<>();
        for (ConsumerRecord<String, byte[]> r : records) {
            if (out.size() >= MAX_LINKS) break;
            if (r.headers() == null || r.headers().lastHeader("traceparent") == null) continue;
            SpanContext ctx = Span.fromContext(propagator.extract(Context.root(), r.headers(), KAFKA_HEADERS))
                    .getSpanContext();
            if (ctx.isValid()) out.add(ctx);
        }
        return out;
    }

    /**
     * Adds producer contexts as links on the current OTel span (the open {@code joxette.batch}
     * span when called inside its scope). No-op when there's no valid current span.
     */
    public static int linkProducers(List<ConsumerRecord<String, byte[]>> records) {
        Span current = Span.current();
        if (!current.getSpanContext().isValid()) return 0;
        List<SpanContext> contexts = producerContexts(records);
        contexts.forEach(current::addLink);
        return contexts.size();
    }
}
```

- [ ] **Step 5: Add the registry accessor to `JoxetteMetrics`**

Add these imports: `io.micrometer.observation.ObservationRegistry` and `org.springframework.beans.factory.annotation.Autowired`. After `private final MeterRegistry registry;`, add:

```java
    /**
     * Observation registry for spans + Observation-derived meters. Setter-injected (not a
     * constructor arg) so the ~20 {@code new JoxetteMetrics(registry)} test call sites and
     * non-Spring construction keep working with a no-op registry. Lives here only so
     * {@code TopicRecorder} (built by actors, not Spring) can reach it through the
     * JoxetteMetrics it already receives; moves to PipelineGauges in sub-project 5.
     */
    private volatile ObservationRegistry observationRegistry = ObservationRegistry.NOOP;

    @Autowired(required = false)
    public void setObservationRegistry(ObservationRegistry observationRegistry) {
        this.observationRegistry = observationRegistry;
    }

    public ObservationRegistry observationRegistry() {
        return observationRegistry;
    }
```

- [ ] **Step 6: Run the tests**

Run: `cd joxette-service && mvn -q test -Dtest='MaintenanceObservationTest,PipelineObservationsTest'`

Expected: PASS.

- [ ] **Step 7: Commit**

```bash
git add joxette-service/src/main/java/com/joxette/telemetry/ joxette-service/src/main/java/com/joxette/metrics/JoxetteMetrics.java \
  joxette-service/src/test/java/com/joxette/telemetry/
git commit -m "Add pipeline and maintenance observation helpers

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 3: Maintenance spans for compaction, retention and reconciliation

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/compaction/CompactionService.java:158-200` (`executeRun`)
- Modify: `joxette-service/src/main/java/com/joxette/compaction/RetentionService.java:136-165` (`executeRun`)
- Modify: `joxette-service/src/main/java/com/joxette/reconciliation/ReconciliationService.java:160-216` (`executeRun`)
- Test: `joxette-service/src/test/java/com/joxette/compaction/CompactionServiceTest.java`, `RetentionServiceRewriteTest.java`, `joxette-service/src/test/java/com/joxette/reconciliation/ReconciliationServiceLifecycleTest.java` (add one test each)

**Interfaces:**
- Consumes: `MaintenanceObservation.start/finish` (Task 2).
- Produces:
  - each service gets `@Autowired(required = false) public void setObservationRegistry(ObservationRegistry)`, defaulting to `NOOP`;
  - the spans `joxette.compaction`, `joxette.retention` and `joxette.reconciliation`, with the attributes listed in the spec.

All three services follow the same pattern:
1. Look up the trigger with `getRunById(runId).triggeredBy()`, falling back to `null` (which becomes `unknown`).
2. Start the observation before the `try`.
3. Open its scope around the existing body.
4. Finish it in the existing `finally`, using the local counters the method already has.

- [ ] **Step 1: Write the failing tests**

Add to `CompactionServiceTest` (with imports `io.micrometer.observation.tck.TestObservationRegistry` and `static io.micrometer.observation.tck.TestObservationRegistryAssert.assertThat as assertThatObservations`; if the static-import alias isn't allowed, call `io.micrometer.observation.tck.TestObservationRegistryAssert.assertThat(...)` fully qualified, as below):

```java
    @Test
    void executeRun_emitsCompactionSpanWithHistoryAttributes() throws Exception {
        io.micrometer.observation.tck.TestObservationRegistry observations =
                io.micrometer.observation.tck.TestObservationRegistry.create();
        service.setObservationRegistry(observations);
        CompactionRun run = service.beginRun(TriggerSource.MANUAL, List.of(ENTITY_TYPE));

        service.executeRun(run.id(), List.of(ENTITY_TYPE));

        CompactionRun finished = service.getRunById(run.id());
        io.micrometer.observation.tck.TestObservationRegistryAssert.assertThat(observations)
                .hasObservationWithNameEqualTo("joxette.compaction").that()
                .hasBeenStopped()
                .hasLowCardinalityKeyValue("trigger", "manual")
                .hasLowCardinalityKeyValue("outcome", finished.status() == RunStatus.COMPLETED ? "completed" : "failed")
                .hasHighCardinalityKeyValue("joxette.maintenance", "true")
                .hasHighCardinalityKeyValue("joxette.run.id", Long.toString(run.id()))
                .hasHighCardinalityKeyValue("targets", ENTITY_TYPE)
                .hasHighCardinalityKeyValue("files_processed", Long.toString(finished.filesProcessed()))
                .hasHighCardinalityKeyValue("files_created", Long.toString(finished.filesCreated()))
                .hasHighCardinalityKeyValue("entity_buckets_compacted", Integer.toString(finished.entityBucketsCompacted()))
                .hasHighCardinalityKeyValue("general_partitions_compacted", Integer.toString(finished.generalPartitionsCompacted()));
    }
```

Add to `RetentionServiceRewriteTest`:

```java
    @Test
    void executeRun_emitsRetentionSpanWithHistoryAttributes() throws Exception {
        io.micrometer.observation.tck.TestObservationRegistry observations =
                io.micrometer.observation.tck.TestObservationRegistry.create();
        service.setObservationRegistry(observations);
        RetentionRun run = service.beginRun(TriggerSource.MANUAL);

        service.executeRun(run.id());

        RetentionRun finished = service.getRunById(run.id());
        io.micrometer.observation.tck.TestObservationRegistryAssert.assertThat(observations)
                .hasObservationWithNameEqualTo("joxette.retention").that()
                .hasBeenStopped()
                .hasLowCardinalityKeyValue("trigger", "manual")
                .hasHighCardinalityKeyValue("joxette.maintenance", "true")
                .hasHighCardinalityKeyValue("joxette.run.id", Long.toString(run.id()))
                .hasHighCardinalityKeyValue("entity_rows_deleted", Long.toString(finished.entityRowsDeleted()))
                .hasHighCardinalityKeyValue("general_rows_deleted", Long.toString(finished.generalRowsDeleted()))
                .hasHighCardinalityKeyValue("known_entities_deleted", Long.toString(finished.knownEntitiesDeleted()));
    }
```

Before writing this test, confirm that `RetentionService.beginRun` takes `(TriggerSource)` with `grep -n 'public RetentionRun beginRun' joxette-service/src/main/java/com/joxette/compaction/RetentionService.java`. If its signature differs, match it.

Add to `ReconciliationServiceLifecycleTest`. Here the scan fails against the fake lake, which exercises the failed path:

```java
    @Test
    void executeRun_whenScanFails_emitsFailedReconciliationSpan() throws Exception {
        io.micrometer.observation.tck.TestObservationRegistry observations =
                io.micrometer.observation.tck.TestObservationRegistry.create();
        service.setObservationRegistry(observations);
        ReconciliationRun started = service.beginRun(TriggerSource.MANUAL, null, false);

        service.executeRun(started.id(), null, false);

        io.micrometer.observation.tck.TestObservationRegistryAssert.assertThat(observations)
                .hasObservationWithNameEqualTo("joxette.reconciliation").that()
                .hasBeenStopped()
                .hasLowCardinalityKeyValue("trigger", "manual")
                .hasLowCardinalityKeyValue("outcome", "failed")
                .hasHighCardinalityKeyValue("joxette.maintenance", "true")
                .hasHighCardinalityKeyValue("recovery_requested", "false")
                .hasHighCardinalityKeyValueWithKey("error_message");
    }
```

- [ ] **Step 2: Run them to confirm they fail**

Run: `cd joxette-service && mvn -q test -Dtest='CompactionServiceTest#executeRun_emitsCompactionSpanWithHistoryAttributes,RetentionServiceRewriteTest#executeRun_emitsRetentionSpanWithHistoryAttributes,ReconciliationServiceLifecycleTest#executeRun_whenScanFails_emitsFailedReconciliationSpan'`

Expected: compilation FAILS, because `setObservationRegistry` doesn't exist.

- [ ] **Step 3: Instrument `CompactionService`**

Add imports: `com.joxette.telemetry.MaintenanceObservation`, `io.micrometer.observation.Observation`, `io.micrometer.observation.ObservationRegistry`, `org.springframework.beans.factory.annotation.Autowired`, `java.util.LinkedHashMap`, `java.util.Map`. Add these members:

```java
    private volatile ObservationRegistry observationRegistry = ObservationRegistry.NOOP;

    @Autowired(required = false)
    public void setObservationRegistry(ObservationRegistry observationRegistry) {
        this.observationRegistry = observationRegistry;
    }

    private TriggerSource triggerOf(long runId) {
        try {
            return getRunById(runId).triggeredBy();
        } catch (Exception e) {
            return null;
        }
    }
```

Rewrite `executeRun` as follows. The body is unchanged except for the observation lines and the `failure` capture:

```java
    public void executeRun(long runId, List<String> targets) {
        int entityTypes = 0;
        int generalTopics = 0;
        FileStats totalFileStats = FileStats.EMPTY;
        Exception failure = null;
        long start = System.nanoTime();
        Observation observation = MaintenanceObservation.start(
                "joxette.compaction", observationRegistry, runId, triggerOf(runId));
        try (Observation.Scope ignored = observation.openScope()) {
            reclaimOrphanedLocksIfPossible();

            CompactionResult entityResult = compactEntityTypes(targets);
            entityTypes    = entityResult.unitsProcessed();
            totalFileStats = totalFileStats.add(entityResult.fileStats());

            CompactionResult generalResult = compactGeneralIfEnabled(targets);
            generalTopics  = generalResult.unitsProcessed();
            totalFileStats = totalFileStats.add(generalResult.fileStats());

            expireSnapshotsAndCleanup();

            checkpoint();
            filesProcessedCounter.increment(totalFileStats.filesProcessed());
            filesCreatedCounter.increment(totalFileStats.filesCreated());
            compactionTimer.record(System.nanoTime() - start, java.util.concurrent.TimeUnit.NANOSECONDS);
            updateRunRecord(runId, RunStatus.COMPLETED, entityTypes, generalTopics, totalFileStats, null);
            log.info("Compaction run {} completed: {} entity types, {} general topics, "
                            + "files_processed={} files_created={}",
                    runId, entityTypes, generalTopics,
                    totalFileStats.filesProcessed(), totalFileStats.filesCreated());
        } catch (Exception e) {
            failure = e;
            log.error("Compaction run {} failed", runId, e);
            compactionTimer.record(System.nanoTime() - start, java.util.concurrent.TimeUnit.NANOSECONDS);
            try {
                updateRunRecord(runId, RunStatus.FAILED, entityTypes, generalTopics, totalFileStats, e.getMessage());
            } catch (SQLException se) {
                log.error("Failed to update compaction_history for run {}", runId, se);
            }
        } finally {
            running.set(false);
            Map<String, Object> attrs = new LinkedHashMap<>();
            attrs.put("targets", targets);
            attrs.put("entity_buckets_compacted", entityTypes);
            attrs.put("general_partitions_compacted", generalTopics);
            attrs.put("files_processed", totalFileStats.filesProcessed());
            attrs.put("files_created", totalFileStats.filesCreated());
            attrs.put("error_message", failure == null ? null : failure.getMessage());
            MaintenanceObservation.finish(observation, failure, attrs);
        }
    }
```

If the type `FileStats` exposes `filesProcessed()`/`filesCreated()` under different names, use the names this method already uses in its `log.info` call.

- [ ] **Step 4: Instrument `RetentionService`**

Add the same imports, plus the `observationRegistry` field, setter and `triggerOf` helper (`getRunById(runId).triggeredBy()`). Then rewrite `executeRun`:

```java
    public void executeRun(long runId) {
        long entityRows = 0;
        long generalRows = 0;
        long knownEntitiesRows = 0;
        Exception failure = null;
        long start = System.nanoTime();
        Observation observation = MaintenanceObservation.start(
                "joxette.retention", observationRegistry, runId, triggerOf(runId));
        try (Observation.Scope ignored = observation.openScope()) {
            generalRows = enforceTopicRetention();
            long[] entityCounts = enforceEntityRetention();
            entityRows        = entityCounts[0];
            knownEntitiesRows = entityCounts[1];
            checkpoint();
            generalRowsCounter.increment(generalRows);
            entityRowsCounter.increment(entityRows);
            knownEntitiesRowsCounter.increment(knownEntitiesRows);
            retentionTimer.record(System.nanoTime() - start, java.util.concurrent.TimeUnit.NANOSECONDS);
            updateRunRecord(runId, RunStatus.COMPLETED, entityRows, generalRows, knownEntitiesRows, null);
            log.info("Retention run {} completed: {} general rows, {} entity rows, {} known_entities rows deleted",
                    runId, generalRows, entityRows, knownEntitiesRows);
        } catch (Exception e) {
            failure = e;
            log.error("Retention run {} failed", runId, e);
            retentionTimer.record(System.nanoTime() - start, java.util.concurrent.TimeUnit.NANOSECONDS);
            try {
                updateRunRecord(runId, RunStatus.FAILED, entityRows, generalRows, knownEntitiesRows, e.getMessage());
            } catch (SQLException se) {
                log.error("Failed to update retention_history for run {}", runId, se);
            }
        } finally {
            running.set(false);
            Map<String, Object> attrs = new LinkedHashMap<>();
            attrs.put("entity_rows_deleted", entityRows);
            attrs.put("general_rows_deleted", generalRows);
            attrs.put("known_entities_deleted", knownEntitiesRows);
            attrs.put("error_message", failure == null ? null : failure.getMessage());
            MaintenanceObservation.finish(observation, failure, attrs);
        }
    }
```

- [ ] **Step 5: Instrument `ReconciliationService`**

Add the same imports, plus the field, setter and `triggerOf` helper. Before writing the helper, confirm that `getRunById(long)` exists with `grep -n 'public ReconciliationRun getRunById' joxette-service/src/main/java/com/joxette/reconciliation/ReconciliationService.java`.

In `executeRun`:
1. Add `Exception failure = null;` after `int recoveredFiles = 0;`.
2. Directly after that, add:
   ```java
           Observation observation = MaintenanceObservation.start(
                   "joxette.reconciliation", observationRegistry, runId, triggerOf(runId));
   ```
3. Change `try {` to `try (Observation.Scope ignored = observation.openScope()) {`.
4. Add `failure = e;` as the first line of the `catch (Exception e)` block.
5. Replace the `finally` block with:

```java
        } finally {
            lockManager.release(LOCK_TARGET);
            running.set(false);
            Map<String, Object> attrs = new LinkedHashMap<>();
            attrs.put("targets", targets);
            attrs.put("tables_scanned", tablesScanned);
            attrs.put("orphaned_files", orphanedFiles);
            attrs.put("orphaned_bytes", orphanedBytes);
            attrs.put("missing_files", missingFiles);
            attrs.put("missing_bytes", missingBytes);
            attrs.put("recovered_files", recoveredFiles);
            attrs.put("recovery_requested", recoverOrphanedFiles);
            attrs.put("error_message", failure == null ? null : failure.getMessage());
            MaintenanceObservation.finish(observation, failure, attrs);
        }
```

- [ ] **Step 6: Run the new tests and the existing suites for these services**

Run: `cd joxette-service && mvn -q test -Dtest='CompactionServiceTest,RetentionServiceRewriteTest,ReconciliationServiceLifecycleTest,CompactionLockRaceTest'`

Expected: PASS, including every pre-existing test in those classes.

- [ ] **Step 7: Commit**

```bash
git add joxette-service/src/main/java/com/joxette/compaction/CompactionService.java \
  joxette-service/src/main/java/com/joxette/compaction/RetentionService.java \
  joxette-service/src/main/java/com/joxette/reconciliation/ReconciliationService.java \
  joxette-service/src/test/java/com/joxette/compaction/CompactionServiceTest.java \
  joxette-service/src/test/java/com/joxette/compaction/RetentionServiceRewriteTest.java \
  joxette-service/src/test/java/com/joxette/reconciliation/ReconciliationServiceLifecycleTest.java
git commit -m "Emit a span per compaction, retention and reconciliation run

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 4: Carry the parent observation through `WriteBatch`

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/recording/WriteBatch.java`
- Test: `joxette-service/src/test/java/com/joxette/recording/WriteBatchParentTest.java`

**Interfaces:**
- Produces:
  - a new last record component `Observation parent`, which is nullable;
  - an extra 7-argument constructor without `parent`, so the existing `new WriteBatch(...)` call sites still compile;
  - `WriteBatch withParent(Observation parent)`, which returns a copy that shares the same `result` future;
  - `mergeWith` keeps `this.parent()`;
  - `splitByPartition` gives each sub-batch `this.parent()`.

- [ ] **Step 1: Write the failing test**

```java
package com.joxette.recording;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class WriteBatchParentTest {

    private static WriteBatch batch(int... partitions) {
        List<ConsumerRecord<String, byte[]>> records = new ArrayList<>();
        List<String> types = new ArrayList<>();
        long offset = 0;
        for (int p : partitions) {
            records.add(new ConsumerRecord<>("t", p, offset++, "k", new byte[0]));
            types.add(null);
        }
        return WriteBatch.of("t", records, records, types, List.of());
    }

    @Test
    void of_hasNoParent() {
        assertThat(batch(0).parent()).isNull();
    }

    @Test
    void withParent_setsParentAndKeepsResultFuture() {
        Observation parent = Observation.createNotStarted("joxette.batch", ObservationRegistry.create());
        WriteBatch original = batch(0);

        WriteBatch traced = original.withParent(parent);

        assertThat(traced.parent()).isSameAs(parent);
        assertThat(traced.result()).isSameAs(original.result());
        assertThat(traced.sourceRecords()).isEqualTo(original.sourceRecords());
    }

    @Test
    void mergeWith_keepsFirstParent() {
        Observation first = Observation.createNotStarted("a", ObservationRegistry.create());
        Observation second = Observation.createNotStarted("b", ObservationRegistry.create());

        WriteBatch merged = batch(0).withParent(first).mergeWith(batch(0).withParent(second));

        assertThat(merged.parent()).isSameAs(first);
    }

    @Test
    void splitByPartition_propagatesParentToEverySubBatch() {
        Observation parent = Observation.createNotStarted("joxette.batch", ObservationRegistry.create());

        List<WriteBatch> subs = batch(0, 1, 2).withParent(parent).splitByPartition();

        assertThat(subs).hasSize(3).allSatisfy(sub -> assertThat(sub.parent()).isSameAs(parent));
    }
}
```

- [ ] **Step 2: Run it to confirm it fails**

Run: `cd joxette-service && mvn -q test -Dtest=WriteBatchParentTest`

Expected: compilation FAILS, because `parent()` and `withParent` don't exist.

- [ ] **Step 3: Implement**

In `WriteBatch.java`, add `import io.micrometer.observation.Observation;`. Change the record header to add the component last:

```java
public record WriteBatch(
        String topic,
        Set<TopicPartition> partitions,
        List<ConsumerRecord<String, byte[]>> sourceRecords,   // ALL records (for offset commits)
        List<ConsumerRecord<String, byte[]>> generalRecords,
        List<String> generalMessageTypes,
        List<EntityWriteItem> entityItems,
        CompletableFuture<WriteResult> result,
        Observation parent                                      // joxette.batch observation; null when untraced
) {

    /** Untraced constructor — keeps pre-telemetry call sites compiling. */
    public WriteBatch(String topic,
                      Set<TopicPartition> partitions,
                      List<ConsumerRecord<String, byte[]>> sourceRecords,
                      List<ConsumerRecord<String, byte[]>> generalRecords,
                      List<String> generalMessageTypes,
                      List<EntityWriteItem> entityItems,
                      CompletableFuture<WriteResult> result) {
        this(topic, partitions, sourceRecords, generalRecords, generalMessageTypes, entityItems, result, null);
    }

    /** Same batch (same result future) with {@code parent} as the trace parent for its write span. */
    public WriteBatch withParent(Observation parent) {
        return new WriteBatch(topic, partitions, sourceRecords, generalRecords,
                generalMessageTypes, entityItems, result, parent);
    }
```

In `splitByPartition`, change:
```java
            subBatches.add(WriteBatch.of(topic, partitionSourceRecords,
                    partitionGeneralRecords, partitionGeneralMessageTypes, partitionEntityItems));
```
to
```java
            subBatches.add(WriteBatch.of(topic, partitionSourceRecords,
                    partitionGeneralRecords, partitionGeneralMessageTypes, partitionEntityItems)
                    .withParent(parent));
```

In `mergeWith`, change the `return new WriteBatch(...)` to pass `parent` as the last argument:

```java
        return new WriteBatch(topic, Set.copyOf(parts),
                List.copyOf(src), List.copyOf(gen), List.copyOf(types),
                List.copyOf(ent), new CompletableFuture<>(), parent);
```

Note: `DuckLakeWriteChannel.inFlight` is a `Set<WriteBatch>`, and record `equals` now includes `parent`. `submit()` adds and removes the *same instance*, so membership is unaffected.

- [ ] **Step 4: Run the new test and the existing WriteBatch and write-channel tests**

Run: `cd joxette-service && mvn -q test -Dtest='WriteBatchParentTest,WriteBatch*Test,DuckLakeWriteChannel*Test'`

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add joxette-service/src/main/java/com/joxette/recording/WriteBatch.java \
  joxette-service/src/test/java/com/joxette/recording/WriteBatchParentTest.java
git commit -m "Carry the batch observation through WriteBatch

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 5: Pipeline spans — `joxette.write` on the drain VT, and `joxette.batch`/`joxette.route` in `TopicRecorder`

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/recording/DuckLakeWriteChannel.java:275` (`processBatch`)
- Modify: `joxette-service/src/main/java/com/joxette/recording/TopicRecorder.java:301-319` (the flow tail) and `:385-417` (`buildWriteBatch`)
- Test: `joxette-service/src/test/java/com/joxette/recording/DuckLakeWriteChannelObservationTest.java`

**Interfaces:**
- Consumes:
  - `PipelineObservations.write/batch/route/linkProducers`, plus the constants `OUTCOME`, `COMPLETED` and `FAILED` (Task 2);
  - `WriteBatch.parent()` and `withParent` (Task 4);
  - `JoxetteMetrics.observationRegistry()` (Task 2).
- Produces:
  - `DuckLakeWriteChannel.setObservationRegistry(ObservationRegistry)`, setter-injected, defaulting to `NOOP`;
  - `joxette.write` spans parented to `joxette.batch`.

- [ ] **Step 1: Write the failing write-channel test**

```java
package com.joxette.recording;

import com.joxette.config.JoxetteProperties;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.support.DuckDBTestSupport;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.Observation;
import io.micrometer.observation.tck.TestObservationRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static io.micrometer.observation.tck.TestObservationRegistryAssert.assertThat;

class DuckLakeWriteChannelObservationTest {

    private static final String TOPIC = "observation.write.topic";

    private Connection duckDB;
    private DuckLakeWriteChannel writeChannel;
    private TestObservationRegistry observations;

    @BeforeEach
    void setUp() throws Exception {
        duckDB = DuckDBTestSupport.newConnection();
        DuckDBTestSupport.createGeneralCassetteTable(duckDB, TOPIC);
        JoxetteProperties props = new JoxetteProperties();
        observations = TestObservationRegistry.create();
        writeChannel = new DuckLakeWriteChannel(duckDB, props, new CassetteRecordingBus(props),
                new JoxetteMetrics(new SimpleMeterRegistry()));
        writeChannel.setObservationRegistry(observations);
        writeChannel.start();
    }

    @AfterEach
    void tearDown() throws Exception {
        if (writeChannel != null) writeChannel.stop();
        if (duckDB != null && !duckDB.isClosed()) duckDB.close();
    }

    @Test
    void writeSpan_isChildOfBatchObservation_andRecordsRows() throws Exception {
        Observation batch = Observation.start("joxette.batch", observations);

        writeChannel.submit(generalBatch(3).withParent(batch));
        batch.stop();

        assertThat(observations).hasObservationWithNameEqualTo("joxette.write").that()
                .hasBeenStopped()
                .hasLowCardinalityKeyValue("topic", TOPIC)
                .hasLowCardinalityKeyValue("outcome", "completed")
                .hasHighCardinalityKeyValue("rows", "3")
                .hasParentObservationContextMatching(ctx -> "joxette.batch".equals(ctx.getName()));
    }

    private static WriteBatch generalBatch(int count) {
        List<ConsumerRecord<String, byte[]>> records = new ArrayList<>(count);
        List<String> types = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            records.add(new ConsumerRecord<>(TOPIC, 0, i, 1_700_000_000_000L + i, TimestampType.CREATE_TIME,
                    -1, -1, "k" + i, ("payload-" + i).getBytes(StandardCharsets.UTF_8),
                    new RecordHeaders(), Optional.empty()));
            types.add(null);
        }
        return WriteBatch.of(TOPIC, records, records, types, List.of());
    }
}
```

- [ ] **Step 2: Run it to confirm it fails**

Run: `cd joxette-service && mvn -q test -Dtest=DuckLakeWriteChannelObservationTest`

Expected: compilation FAILS, because `setObservationRegistry` doesn't exist on `DuckLakeWriteChannel`.

- [ ] **Step 3: Instrument `DuckLakeWriteChannel`**

Add imports: `com.joxette.telemetry.PipelineObservations`, `io.micrometer.observation.Observation`, `io.micrometer.observation.ObservationRegistry`, `org.springframework.beans.factory.annotation.Autowired`. Add these members:

```java
    private volatile ObservationRegistry observationRegistry = ObservationRegistry.NOOP;

    @Autowired(required = false)
    public void setObservationRegistry(ObservationRegistry observationRegistry) {
        this.observationRegistry = observationRegistry;
    }
```

Rename the existing `private void processBatch(WriteBatch batch, WriterSet writers)` to `private void processBatchUntraced(WriteBatch batch, WriterSet writers)`. Leave its body untouched, including its internal recursive calls to `processBatch` through `splitAndProcessByPartition`; those still go to the traced wrapper. Then add the wrapper:

```java
    /**
     * Wraps one drain-VT write in a {@code joxette.write} span, parented to the batch's
     * {@code joxette.batch} observation (a different thread — the parent is carried in
     * {@link WriteBatch#parent()}). Sub-batches from a poison split have the same parent.
     * Outcome comes from the result future, since processBatchUntraced never throws.
     */
    private void processBatch(WriteBatch batch, WriterSet writers) {
        Observation observation = PipelineObservations.write(observationRegistry, batch.topic(), batch.parent()).start();
        try (Observation.Scope ignored = observation.openScope()) {
            processBatchUntraced(batch, writers);
        } finally {
            CompletableFuture<WriteResult> result = batch.result();
            if (result.isDone() && !result.isCompletedExceptionally()) {
                observation.highCardinalityKeyValue("rows", Integer.toString(result.join().recordsWritten()));
                observation.lowCardinalityKeyValue(PipelineObservations.OUTCOME, PipelineObservations.COMPLETED);
            } else {
                observation.lowCardinalityKeyValue(PipelineObservations.OUTCOME, PipelineObservations.FAILED);
                if (result.isCompletedExceptionally()) {
                    observation.error(result.exceptionNow());
                }
            }
            observation.stop();
        }
    }
```

Add `import java.util.concurrent.CompletableFuture;` if it isn't already imported.

Before writing this, confirm the `WriteResult` accessor name with `grep -n 'record WriteResult' -A3 joxette-service/src/main/java/com/joxette/recording/WriteResult.java`. The existing call `new WriteResult(batch.topic(), written, batch.sourceRecords().size())` shows the second component is the row count; if its accessor isn't called `recordsWritten()`, use the real name. `CompletableFuture.exceptionNow()` has existed since JDK 19.

- [ ] **Step 4: Run the write-channel tests**

Run: `cd joxette-service && mvn -q test -Dtest='DuckLakeWriteChannel*Test'`

Expected: PASS, both the new test and all existing write-channel tests.

- [ ] **Step 5: Instrument `TopicRecorder`**

Add imports: `com.joxette.telemetry.PipelineObservations`, `io.micrometer.observation.Observation`, `io.micrometer.observation.ObservationRegistry`.

Add a field `private final ObservationRegistry observations;`. In the private full constructor, after `this.joxetteMetrics = joxetteMetrics;`, add `this.observations = joxetteMetrics.observationRegistry();`.

Replace the flow tail (lines ~307–319):

```java
                .map(this::buildWriteBatch)
                .runForeach(wb -> {
                    ...existing body...
                });
```

with:

```java
                .runForeach(records -> recordBatch(records, label));
```

Add the method:

```java
    /**
     * One coalesced batch = one trace: {@code joxette.batch} (root, links to producer
     * traceparents) → {@code joxette.route} → {@code joxette.write} (drain VT, via
     * {@link WriteBatch#parent()}). Runs on batchWeighted's downstream thread — never
     * touches {@code kc} (see reconcilePauseState).
     */
    private void recordBatch(List<ConsumerRecord<String, byte[]>> records, String label) throws Exception {
        Observation batch = PipelineObservations.batch(observations, topic, records).start();
        try (Observation.Scope ignored = batch.openScope()) {
            PipelineObservations.linkProducers(records);

            Observation route = PipelineObservations.route(observations, topic).start();
            WriteBatch wb;
            try (Observation.Scope ignoredRoute = route.openScope()) {
                wb = buildWriteBatch(records);
                route.highCardinalityKeyValue("general.records", Integer.toString(wb.generalRecords().size()));
                route.highCardinalityKeyValue("entity.items", Integer.toString(wb.entityItems().size()));
            } catch (RuntimeException e) {
                route.error(e);
                throw e;
            } finally {
                route.stop();
            }

            // If the sink is degraded, block here until it recovers, before submitting.
            // This stage runs on batchWeighted's forked downstream thread, NOT the
            // poll-loop thread — it must never touch kc directly (see reconcilePauseState).
            if (!writeChannel.isHealthy()) {
                waitForSinkRecovery(label);
            }
            submitWriteBatch(wb.withParent(batch));
            pendingCommit.set(buildOffsets(wb.sourceRecords()));
            batch.lowCardinalityKeyValue(PipelineObservations.OUTCOME, PipelineObservations.COMPLETED);
        } catch (Exception e) {
            batch.lowCardinalityKeyValue(PipelineObservations.OUTCOME, PipelineObservations.FAILED);
            batch.error(e);
            throw e;
        } finally {
            batch.stop();
        }
    }
```

Keep the existing comment block from the old `runForeach` body, about `waitForSinkRecovery`, inside `recordBatch` as shown. If `runForeach`'s functional interface doesn't accept a checked `Exception`, compilation will say so. In that case, match the old lambda's behaviour: it already called `submitWriteBatch` (which `throws Exception`) inside `runForeach`, so the interface does allow it.

The `joxette.route` timer has only the `topic` tag. Its `outcome` is implied, because a routing failure propagates and fails the batch.

- [ ] **Step 6: Run the recorder-related unit tests**

Run: `cd joxette-service && mvn -q test -Dtest='TopicRecorder*Test,TopicLifecycleActor*Test,DuckLakeWriteChannel*Test,WriteBatch*Test'`

Expected: PASS. The full chain from an HTTP request through the recorder is checked end-to-end in Task 7.

- [ ] **Step 7: Commit**

```bash
git add joxette-service/src/main/java/com/joxette/recording/DuckLakeWriteChannel.java \
  joxette-service/src/main/java/com/joxette/recording/TopicRecorder.java \
  joxette-service/src/test/java/com/joxette/recording/DuckLakeWriteChannelObservationTest.java
git commit -m "Trace each recorded batch: batch, route and write spans

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 6: Compaction trigger parent through Pekko, the cardinality guard, and shutdown flush

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/compaction/CompactionSingletonActor.java:62-66` (`TriggerCompaction`), `beginRun` (~line 152) and its call site in `idle`
- Modify: `joxette-service/src/main/java/com/joxette/compaction/CompactionController.java:171-177`
- Create: `joxette-service/src/main/java/com/joxette/telemetry/CardinalityGuardMeterFilter.java`
- Create: `joxette-service/src/main/java/com/joxette/telemetry/TelemetryShutdownFlush.java`
- Create: `joxette-service/src/main/java/com/joxette/telemetry/TelemetryConfig.java`
- Create: `joxette-service/src/main/java/com/joxette/telemetry/TraceParent.java`
- Test: `joxette-service/src/test/java/com/joxette/telemetry/TraceParentTest.java`
- Test: `joxette-service/src/test/java/com/joxette/telemetry/CardinalityGuardMeterFilterTest.java`
- Test: `joxette-service/src/test/java/com/joxette/telemetry/TelemetryShutdownFlushTest.java`

**Interfaces:**
- Consumes: `BackgroundTaskRegistry.PHASE`, a package-private `static final int` in `com.joxette.lifecycle`. Make it `public` in this task.
- Produces:
  - `TraceParent.current()` → `String` (W3C `traceparent` of the current OTel context, or `null`) and `TraceParent.attach(String)` → `io.opentelemetry.context.Scope`;
  - `TriggerCompaction(List<String> targets, TriggerSource triggeredBy, ActorRef<TriggerReply> replyTo, String traceparent)`, plus the old 3-argument constructor;
  - `CardinalityGuardMeterFilter(int maxTagSetsPerMeter)`;
  - `TelemetryShutdownFlush(SdkTracerProvider)`, with phase `BackgroundTaskRegistry.PHASE - 1`.

- [ ] **Step 1: Write the failing filter and flush tests**

`CardinalityGuardMeterFilterTest.java`:

```java
package com.joxette.telemetry;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

class CardinalityGuardMeterFilterTest {

    @ParameterizedTest
    @ValueSource(strings = {"entity_id", "offset", "kafka_offset", "key"})
    void stripsForbiddenTagKeys(String forbidden) {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        registry.config().meterFilter(new CardinalityGuardMeterFilter(1000));

        Counter c = registry.counter("joxette.test", "topic", "t", forbidden, "v1");

        assertThat(c.getId().getTag(forbidden)).isNull();
        assertThat(c.getId().getTag("topic")).isEqualTo("t");
    }

    @Test
    void deniesTagSetsBeyondCapPerMeterName() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        registry.config().meterFilter(new CardinalityGuardMeterFilter(3));

        for (int i = 0; i < 10; i++) {
            registry.counter("joxette.capped", "topic", "t" + i).increment();
        }
        registry.counter("joxette.other", "topic", "x").increment();

        assertThat(registry.find("joxette.capped").counters()).hasSize(3);
        assertThat(registry.find("joxette.other").counters()).hasSize(1);
    }

    @Test
    void reRegisteringAnExistingTagSetIsNotCountedTwice() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        registry.config().meterFilter(new CardinalityGuardMeterFilter(1));

        registry.counter("joxette.same", "topic", "a").increment();
        registry.counter("joxette.same", "topic", "a").increment();

        assertThat(registry.find("joxette.same").counter().count()).isEqualTo(2.0);
    }
}
```

`TelemetryShutdownFlushTest.java`:

```java
package com.joxette.telemetry;

import com.joxette.lifecycle.BackgroundTaskRegistry;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.BatchSpanProcessor;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class TelemetryShutdownFlushTest {

    @Test
    void stop_flushesBufferedSpans() {
        InMemorySpanExporter exporter = InMemorySpanExporter.create();
        SdkTracerProvider provider = SdkTracerProvider.builder()
                .addSpanProcessor(BatchSpanProcessor.builder(exporter).setScheduleDelay(Duration.ofHours(1)).build())
                .build();
        provider.get("test").spanBuilder("joxette.compaction").startSpan().end();
        assertThat(exporter.getFinishedSpanItems()).isEmpty();

        TelemetryShutdownFlush flush = new TelemetryShutdownFlush(provider);
        flush.start();
        flush.stop();

        assertThat(exporter.getFinishedSpanItems()).extracting(s -> s.getName()).containsExactly("joxette.compaction");
        assertThat(flush.isRunning()).isFalse();
    }

    @Test
    void stopsAfterBackgroundTasks() {
        assertThat(new TelemetryShutdownFlush(SdkTracerProvider.builder().build()).getPhase())
                .isLessThan(BackgroundTaskRegistry.PHASE);
    }
}
```

- [ ] **Step 2: Run them to confirm they fail**

Run: `cd joxette-service && mvn -q test -Dtest='CardinalityGuardMeterFilterTest,TelemetryShutdownFlushTest'`

Expected: compilation FAILS, because the classes don't exist and `PHASE` isn't public.

- [ ] **Step 3: Implement the filter, the flush and the config**

In `BackgroundTaskRegistry.java`, change `static final int PHASE` to `public static final int PHASE`.

`CardinalityGuardMeterFilter.java`:

```java
package com.joxette.telemetry;

import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.config.MeterFilter;
import io.micrometer.core.instrument.config.MeterFilterReply;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Keeps per-entity / per-message values out of metric dimensions (OTLP and Prometheus):
 * strips forbidden tag keys, and caps each meter name at {@code maxTagSetsPerMeter}
 * distinct tag sets — new tag sets beyond the cap are denied (the meter becomes a no-op).
 */
public class CardinalityGuardMeterFilter implements MeterFilter {

    static final Set<String> FORBIDDEN_KEYS = Set.of("entity_id", "offset", "kafka_offset", "key");

    private final int maxTagSetsPerMeter;
    private final Map<String, Set<List<Tag>>> seen = new ConcurrentHashMap<>();

    public CardinalityGuardMeterFilter(int maxTagSetsPerMeter) {
        this.maxTagSetsPerMeter = maxTagSetsPerMeter;
    }

    @Override
    public Meter.Id map(Meter.Id id) {
        List<Tag> kept = id.getTags().stream().filter(t -> !FORBIDDEN_KEYS.contains(t.getKey())).toList();
        return kept.size() == id.getTags().size() ? id : id.replaceTags(Tags.of(kept));
    }

    @Override
    public MeterFilterReply accept(Meter.Id id) {
        Set<List<Tag>> tagSets = seen.computeIfAbsent(id.getName(), n -> ConcurrentHashMap.newKeySet());
        List<Tag> tags = id.getTags();
        if (tagSets.contains(tags)) return MeterFilterReply.NEUTRAL;
        synchronized (tagSets) {
            if (tagSets.contains(tags)) return MeterFilterReply.NEUTRAL;
            if (tagSets.size() >= maxTagSetsPerMeter) return MeterFilterReply.DENY;
            tagSets.add(tags);
            return MeterFilterReply.NEUTRAL;
        }
    }
}
```

Micrometer applies `map` before `accept`, so `accept` sees tags that are already stripped.

`TelemetryShutdownFlush.java`:

```java
package com.joxette.telemetry;

import com.joxette.lifecycle.BackgroundTaskRegistry;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import org.springframework.context.SmartLifecycle;

import java.util.concurrent.TimeUnit;

/**
 * Flushes buffered spans once background tasks (maintenance runs, replays) have stopped,
 * so a run that ends during shutdown still exports. Lower phase = stops later.
 */
public class TelemetryShutdownFlush implements SmartLifecycle {

    private final SdkTracerProvider tracerProvider;
    private volatile boolean running;

    public TelemetryShutdownFlush(SdkTracerProvider tracerProvider) {
        this.tracerProvider = tracerProvider;
    }

    @Override public void start() { running = true; }

    @Override
    public void stop() {
        tracerProvider.forceFlush().join(5, TimeUnit.SECONDS);
        running = false;
    }

    @Override public boolean isRunning() { return running; }

    @Override public int getPhase() { return BackgroundTaskRegistry.PHASE - 1; }
}
```

`TelemetryConfig.java`:

```java
package com.joxette.telemetry;

import io.opentelemetry.sdk.trace.SdkTracerProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class TelemetryConfig {

    static final int MAX_TAG_SETS_PER_METER = 1000;

    @Bean
    CardinalityGuardMeterFilter cardinalityGuardMeterFilter() {
        return new CardinalityGuardMeterFilter(MAX_TAG_SETS_PER_METER);
    }

    @Bean
    @ConditionalOnBean(SdkTracerProvider.class)
    TelemetryShutdownFlush telemetryShutdownFlush(SdkTracerProvider tracerProvider) {
        return new TelemetryShutdownFlush(tracerProvider);
    }
}
```

Boot applies `MeterFilter` beans to every auto-configured registry, Prometheus and OTLP alike. If `@ConditionalOnBean` is evaluated before the OTel auto-configuration has run, the flush bean will silently be missing. Task 7's IT checks that it's there; if it's missing, replace the condition with an `ObjectProvider<SdkTracerProvider>` parameter and return `null`-safe behaviour.

- [ ] **Step 4: Run the filter and flush tests**

Run: `cd joxette-service && mvn -q test -Dtest='CardinalityGuardMeterFilterTest,TelemetryShutdownFlushTest'`

Expected: PASS.

- [ ] **Step 5: Carry the caller's trace context into the compaction actor as a `traceparent` string**

Why a string and not the `Observation`: `CompactionSingletonActor` is a `ClusterSingleton`. In `pekko-management` mode it can live on another node, so `TriggerCompaction` may cross Artery. A live `Observation` can't be serialized; a W3C `traceparent` string can, and it works identically when the singleton is local. This is the same mechanism Kafka headers use. Every Pekko command that starts traced work follows this pattern (see the spec's context-propagation section).

First the failing test, `TraceParentTest.java`:

```java
package com.joxette.telemetry;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Scope;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class TraceParentTest {

    private final Tracer tracer = SdkTracerProvider.builder().build().get("test");

    @Test
    void current_isNullWithoutAnActiveSpan() {
        assertThat(TraceParent.current()).isNull();
    }

    @Test
    void roundTrip_attachRestoresTheCallersTraceAsRemoteParent() {
        Span caller = tracer.spanBuilder("http").startSpan();
        String traceparent;
        try (Scope ignored = caller.makeCurrent()) {
            traceparent = TraceParent.current();
        } finally {
            caller.end();
        }
        assertThat(traceparent).startsWith("00-" + caller.getSpanContext().getTraceId() + "-");

        // Different thread / node: nothing current until attach.
        try (Scope ignored = TraceParent.attach(traceparent)) {
            Span child = tracer.spanBuilder("joxette.compaction").startSpan();
            assertThat(child.getSpanContext().getTraceId()).isEqualTo(caller.getSpanContext().getTraceId());
            child.end();
        }
    }

    @Test
    void attach_toleratesNullAndGarbage() {
        try (Scope a = TraceParent.attach(null); Scope b = TraceParent.attach("not-a-traceparent")) {
            assertThat(Span.current().getSpanContext().isValid()).isFalse();
        }
    }
}
```

Run: `cd joxette-service && mvn -q test -Dtest=TraceParentTest`. Expected: compilation FAILS, because `TraceParent` doesn't exist.

Create `TraceParent.java`:

```java
package com.joxette.telemetry;

import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.opentelemetry.context.propagation.TextMapGetter;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Carries trace context across Pekko messages as a W3C {@code traceparent} string.
 * Messages may cross nodes (cluster singleton), so they must not hold a live
 * Observation/Span. The Micrometer→OTel bridge keeps OTel's {@link Context#current()}
 * in sync with open Observation scopes, and {@code OtelTracer.nextSpan()} parents new
 * spans on {@link Context#current()}, so attaching here is enough for the next
 * Observation started on this thread to become a child of the sender's span.
 */
public final class TraceParent {

    private static final String HEADER = "traceparent";

    private static final TextMapGetter<Map<String, String>> GETTER = new TextMapGetter<>() {
        @Override public Iterable<String> keys(Map<String, String> carrier) { return List.of(HEADER); }
        @Override public String get(Map<String, String> carrier, String key) { return carrier == null ? null : carrier.get(key); }
    };

    private TraceParent() {}

    /** The current context's {@code traceparent}, or {@code null} when nothing is being traced. */
    public static String current() {
        Map<String, String> carrier = new HashMap<>(2);
        W3CTraceContextPropagator.getInstance().inject(Context.current(), carrier, Map::put);
        return carrier.get(HEADER);
    }

    /**
     * Makes {@code traceparent} the current remote parent until the scope closes.
     * Null or malformed input yields a scope with no parent (the propagator ignores it).
     */
    public static Scope attach(String traceparent) {
        if (traceparent == null || traceparent.isBlank()) {
            return Scope.noop();
        }
        return W3CTraceContextPropagator.getInstance()
                .extract(Context.root(), Map.of(HEADER, traceparent), GETTER)
                .makeCurrent();
    }
}
```

Run `mvn -q test -Dtest=TraceParentTest` again. Expected: PASS.

In `CompactionSingletonActor.java`, replace the `TriggerCompaction` record:

```java
    public record TriggerCompaction(
            List<String> targets,
            TriggerSource triggeredBy,
            ActorRef<TriggerReply> replyTo,
            String traceparent          // W3C traceparent of the caller (HTTP request); null when untraced
    ) implements CompactionCommand {
        public TriggerCompaction(List<String> targets, TriggerSource triggeredBy, ActorRef<TriggerReply> replyTo) {
            this(targets, triggeredBy, replyTo, null);
        }
    }
```

Add a `String traceparent` parameter, last, to the private `beginRun(...)` helper. Find where `idle(...)` handles `TriggerCompaction` with `grep -n 'TriggerCompaction.class' joxette-service/src/main/java/com/joxette/compaction/CompactionSingletonActor.java`, and pass `msg.traceparent()` there. Pass `null` from the `ScheduledRun` handler (a scheduled run is its own root trace). Inside `beginRun`, replace the `supplyAsync` lambda body:

```java
                CompletableFuture.supplyAsync(() -> {
                    service.executeRun(runId, finalTargets);
                    return new RunCompleted(runId);
                }, vtExecutor),
```

with:

```java
                CompletableFuture.supplyAsync(() -> {
                    // Attaching the caller's traceparent on this VT makes joxette.compaction its child,
                    // whether the trigger came from this node or another one.
                    try (io.opentelemetry.context.Scope ignored = TraceParent.attach(traceparent)) {
                        service.executeRun(runId, finalTargets);
                    }
                    return new RunCompleted(runId);
                }, vtExecutor),
```

Add `import com.joxette.telemetry.TraceParent;`.

In `CompactionController.java` (no `ObservationRegistry` injection needed):
1. Before the `AskPattern.ask(...)` call, add:
   ```java
           String traceparent = com.joxette.telemetry.TraceParent.current();
   ```
   This runs on the request thread, inside the HTTP server observation's scope.
2. Change the message factory to:
   ```java
                   replyTo -> new CompactionSingletonActor.TriggerCompaction(targets, TriggerSource.MANUAL, replyTo, traceparent),
   ```

Don't change Pekko serialization in this task. Whether cluster messages serialize across nodes at all today is tracked separately (see the spec's "Known issue" note); a `String` field doesn't make it worse.

- [ ] **Step 6: Run the compaction and controller tests**

Run: `cd joxette-service && mvn -q test -Dtest='Compaction*Test,CardinalityGuardMeterFilterTest,TelemetryShutdownFlushTest,TraceParentTest'`

Expected: PASS. The parent link itself is checked in Task 7.

- [ ] **Step 7: Commit**

```bash
git add joxette-service/src/main/java/com/joxette/compaction/CompactionSingletonActor.java \
  joxette-service/src/main/java/com/joxette/compaction/CompactionController.java \
  joxette-service/src/main/java/com/joxette/lifecycle/BackgroundTaskRegistry.java \
  joxette-service/src/main/java/com/joxette/telemetry/ joxette-service/src/test/java/com/joxette/telemetry/
git commit -m "Parent compaction runs to their trigger; guard metric cardinality; flush spans on shutdown

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 7: End-to-end tracing IT and Prometheus alert-metric check

**Files:**
- Create: `joxette-service/src/test/java/com/joxette/it/TelemetryTracingIT.java`

**Interfaces:**
- Consumes everything from Tasks 1–6. It's a Spring IT with real OTel and an `InMemorySpanExporter` bean. Boot adds `SpanExporter` beans to its span processor.

- [ ] **Step 1: Write the IT**

```java
package com.joxette.it;

import com.joxette.telemetry.TelemetryShutdownFlush;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.data.SpanData;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.micrometer.metrics.test.autoconfigure.AutoConfigureMetrics;
import org.springframework.boot.micrometer.tracing.test.autoconfigure.AutoConfigureTracing;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.client.RestClient;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Real OTel SDK + Micrometer bridge, spans captured in memory:
 *  - a recorded batch is one trace: joxette.batch → joxette.route, joxette.write (drain VT);
 *  - a producer traceparent becomes a link on joxette.batch;
 *  - POST /v1/compaction/trigger → joxette.compaction is a child of the HTTP server span;
 *  - with OTLP on, /actuator/prometheus still serves every metric the PrometheusRule alerts use.
 * The OTLP endpoint points at a closed port: export failures must not affect the app.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("it")
@Testcontainers
@AutoConfigureTracing
@AutoConfigureMetrics
class TelemetryTracingIT {

    private static final String TOPIC = "telemetry.tracing.it";
    private static final String PRODUCER_TRACE = "4bf92f3577b34da6a3ce929d0e0e4736";

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("apache/kafka-native:4.0.2"));

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("joxette.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("joxette.telemetry.otlp.enabled", () -> "true");
        registry.add("joxette.telemetry.otlp.endpoint", () -> "http://localhost:1");
    }

    @TestConfiguration
    static class SpanCapture {
        @Bean
        InMemorySpanExporter inMemorySpanExporter() {
            return InMemorySpanExporter.create();
        }
    }

    @LocalServerPort
    int port;

    @Autowired
    InMemorySpanExporter spans;

    @Autowired
    ApplicationContext context;

    private final RestClient rest = RestClient.create();

    private String url(String path) {
        return "http://localhost:" + port + path;
    }

    @Test
    void recordedBatch_isOneTrace_withProducerLink() throws Exception {
        rest.post().uri(url("/v1/topics")).contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("topic", TOPIC, "mode", "general", "startFrom", "earliest"))
                .retrieve().toBodilessEntity();

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(props)) {
            ProducerRecord<String, byte[]> record = new ProducerRecord<>(TOPIC, "k", "{}".getBytes(StandardCharsets.UTF_8));
            record.headers().add("traceparent",
                    ("00-" + PRODUCER_TRACE + "-00f067aa0ba902b7-01").getBytes(StandardCharsets.UTF_8));
            producer.send(record).get();
        }

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            SpanData batch = only("joxette.batch");
            SpanData write = only("joxette.write");
            SpanData route = only("joxette.route");

            assertThat(write.getTraceId()).isEqualTo(batch.getTraceId());
            assertThat(write.getParentSpanId()).isEqualTo(batch.getSpanId());
            assertThat(route.getParentSpanId()).isEqualTo(batch.getSpanId());
            assertThat(batch.getAttributes().asMap().toString()).contains("topic=" + TOPIC);
            assertThat(batch.getLinks()).anySatisfy(link ->
                    assertThat(link.getSpanContext().getTraceId()).isEqualTo(PRODUCER_TRACE));
        });
    }

    @Test
    void restTriggeredCompaction_isChildOfHttpRequestSpan() {
        rest.post().uri(url("/v1/compaction/trigger")).contentType(MediaType.APPLICATION_JSON)
                .body("{}").retrieve().toBodilessEntity();

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            SpanData compaction = only("joxette.compaction");
            SpanData http = spans.getFinishedSpanItems().stream()
                    .filter(s -> s.getTraceId().equals(compaction.getTraceId()))
                    .filter(s -> s.getParentSpanId().equals("0000000000000000"))
                    .findFirst().orElseThrow();

            assertThat(compaction.getParentSpanId()).isEqualTo(http.getSpanId());
            assertThat(http.getName()).containsIgnoringCase("post");
            assertThat(compaction.getAttributes().asMap().toString())
                    .contains("joxette.maintenance=true").contains("trigger=manual");
        });
    }

    @Test
    void prometheusStillServesAlertMetrics_andShutdownFlushIsRegistered() {
        rest.post().uri(url("/v1/topics")).contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("topic", TOPIC + ".prom", "mode", "general"))
                .retrieve().toBodilessEntity();

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            String scrape = rest.get().uri(url("/actuator/prometheus")).retrieve().body(String.class);
            assertThat(scrape).contains("joxette_consumer_lag", "joxette_write_channel_depth", "joxette_sink_state");
        });
        assertThat(context.getBeansOfType(TelemetryShutdownFlush.class)).hasSize(1);
    }

    private SpanData only(String name) {
        List<SpanData> matching = spans.getFinishedSpanItems().stream()
                .filter(s -> s.getName().equals(name)).toList();
        assertThat(matching).as("finished spans named " + name).isNotEmpty();
        return matching.getFirst();
    }
}
```

`recordedBatch_isOneTrace_withProducerLink` relies on the single produced message arriving as a single batch. `only()` takes the first match, which holds because the test registers a fresh topic.

- [ ] **Step 2: Run the IT**

Run: `cd joxette-service && mvn -q verify -Dit.test=TelemetryTracingIT -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false`

Expected: PASS for all 3 tests.

If a test fails, use **superpowers:systematic-debugging**. These are the likely causes and the fix for each:

- **No `joxette.*` spans at all:** the `InMemorySpanExporter` bean wasn't picked up. Run `grep -rn 'SpanExporter' ~/.m2/repository/org/springframework/boot/spring-boot-micrometer-tracing-opentelemetry/4.2.0/` to find how Boot collects exporters, and wire it accordingly.
- **The HTTP span isn't the root:** a Kafka or other client span exists. Filter by `http.getName()` instead of by the root parent id.
- **`TelemetryShutdownFlush` missing:** apply the `ObjectProvider` fallback described in Task 6, Step 3.

- [ ] **Step 3: Run the full unit suite to catch regressions**

Run: `cd joxette-service && mvn -q test`

Expected: BUILD SUCCESS. The previous baseline was 1151 tests with 5 skipped, so expect that plus the tests added here.

- [ ] **Step 4: Commit**

```bash
git add joxette-service/src/test/java/com/joxette/it/TelemetryTracingIT.java
git commit -m "IT: batch traces, compaction parenting and Prometheus alert metrics with OTLP on

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 8: Full verification and docs

**Files:**
- Modify: `CLAUDE.md` (add a short "Telemetry" subsection under "Important Design Notes")

**Interfaces:**
- Consumes: everything from the earlier tasks.

- [ ] **Step 1: Document**

In `CLAUDE.md`, under `## Important Design Notes`, add this before `### Catalog Migration Path`:

```markdown
### Telemetry (OpenTelemetry)
Traces and OTLP metrics come from the Micrometer Observation API (`spring-boot-starter-opentelemetry`), exported only when `joxette.telemetry.otlp.enabled=true` (endpoint `joxette.telemetry.otlp.endpoint`, default `http://localhost:4318`). `/actuator/prometheus` is unaffected.

- **Pipeline:** one trace per coalesced batch — `joxette.batch` (links to producer `traceparent`, max 32) → `joxette.route` → `joxette.write` on the drain VT, parented via `WriteBatch.parent()`. Polls and offset commits are metrics only.
- **Maintenance:** `joxette.compaction` / `joxette.retention` / `joxette.reconciliation`, one root span per run, `joxette.maintenance=true`, attributes mirror the history-table columns.
- **Cardinality:** never use `entity_id`, offsets or keys as meter tags; `CardinalityGuardMeterFilter` strips them and caps each meter at 1000 tag sets.
- New cross-thread work must carry its parent explicitly: in-process queues carry the `Observation` (see `WriteBatch.parent`); Pekko messages carry a W3C `traceparent` string, because they may cross nodes (see `TraceParent`, `CompactionSingletonActor.TriggerCompaction.traceparent`). Lifecycle commands for long-lived recorders don't carry one.
- Design: `docs/superpowers/specs/2026-12-03-otel-telemetry-design.md`.
```

- [ ] **Step 2: Run the whole build, including ITs and the operator module**

Run (from the repo root):
```bash
export JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal
mvn -q clean verify
```

Expected: BUILD SUCCESS. If `SpringDocIT` rewrites `docs/openapi.json`, check it with `git diff --stat docs/openapi.json`. No API change is expected in this sub-project, so any diff there is a bug to investigate.

- [ ] **Step 3: Commit**

```bash
git add CLAUDE.md
git commit -m "Document telemetry instrumentation

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```
