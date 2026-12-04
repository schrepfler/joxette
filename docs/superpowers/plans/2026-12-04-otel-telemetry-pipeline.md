# OTel Telemetry Pipeline (Sub-project 2) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Ship the `joxette-telemetry` service (OTLP receiver and Quack read server over its own DuckLake), the OTel Collector config, docker-compose wiring and the optional Joxette logs pipeline, so a local `docker compose` run stores real Joxette traces, metrics and logs.

**Architecture:**
- `joxette-telemetry` is a plain-Java Maven module (no Spring). A `TelemetryServer` opens an in-memory DuckDB, attaches a dedicated DuckLake as `tlake`, and starts two listeners:
  - `otlp_serve`: OTLP/HTTP ingest, bearer-token protected;
  - `quack_serve`: query access, token protected.
- A `Housekeeping` job enforces retention and lake upkeep every hour, on its own duplicated connection.
- An `AdminHttpServer` exposes `/health` and Prometheus `/metrics`.
- The OTel Collector sits between Joxette and the telemetry service. Traces go through tail sampling, metrics pass through, and logs go through a severity/trace filter. It holds a persistent `file_storage` queue.

**Tech Stack:** Java 25, DuckDB JDBC 2.0.1.0 (`ducklake`, `httpfs`, `quack` core extensions; `otlp` community extension), Micrometer Prometheus registry, `com.sun.net.httpserver`, SLF4J/Logback, OTel Java SDK (tests), Testcontainers (RustFS, `otel/opentelemetry-collector-contrib:0.165.0`), Awaitility, JUnit 5.

## Global Constraints

- **Spec:** `docs/superpowers/specs/2026-12-03-otel-telemetry-design.md`, sections "joxette-telemetry service", "Collector" and "Optional logs pipeline (sub-project 2)". Spike findings: `docs/superpowers/spikes/2026-12-03-otlp-quack-spike.md`.
- **Isolation:** recording never depends on telemetry. No change in this plan may make Joxette fail to start, or block, when the Collector or telemetry service is down.
- **No Spring in `joxette-telemetry`.** It has a plain `main`. Its dependencies: duckdb_jdbc, micrometer-registry-prometheus, slf4j-api and logback-classic (runtime). Test scope adds JUnit, AssertJ, Awaitility, Testcontainers and the OTel SDK/exporters.
- **Retention defaults** (all configurable):
  - ordinary spans 30 days;
  - metrics 90 days;
  - `joxette.maintenance=true` spans 365 days;
  - logs 14 days.
  - Housekeeping runs every 60 minutes.
- **Lake upkeep per housekeeping run:** `ducklake_merge_adjacent_files`, then `ducklake_expire_snapshots` (older than 1 day), then `ducklake_cleanup_old_files`.
- **Spike facts to use verbatim:**
  - Listen URIs:
    - OTLP: `otlp:<host>:<port>`
    - Quack: `quack:<host>:<port>`
  - Both listeners take `allow_other_hostname := true` whenever the host is not `localhost`. Containers bind `0.0.0.0`.
  - `localhost` binds IPv6 `[::1]` only. The JDK `HttpClient` resolves `localhost` to `127.0.0.1` and does not fall back, so in tests OTLP listeners bind `otlp:0.0.0.0:<port>` and clients connect to `localhost`. Quack listeners may stay on `quack:localhost:<port>`, because the DuckDB client resolves the name the same way the server does.
  - Tokens for both `otlp_serve(token := …)` and `quack_serve(token := …)` must be **at least 16 characters**.
  - Ingest auth header: `Authorization: Bearer <token>` (`x-api-key: <token>` also accepted). A missing or invalid token returns HTTP 401.
  - `quack_serve(..., disable_ssl := true)`; client: `ATTACH 'quack:<host>:<port>' AS tel (TOKEN '<token>')`.
  - Tables are addressed as `tel.tlake.main.<table>` from a client, and as `tlake.main.<table>` inside the server.
  - Tables: `otlp_traces`, `otlp_logs`, `otlp_metrics_gauge`, `otlp_metrics_sum`, `otlp_metrics_histogram`, `otlp_metrics_exp_histogram`.
  - Time columns are `TIMESTAMP` (UTC):
    - traces: `start_time_unix_nano`
    - metrics and logs: `time_unix_nano`
  - `span_attributes` is JSON text in a VARCHAR column, e.g. `{"joxette.maintenance":"true"}`.
  - `otlp_flush('<listen uri>')` seals buffered data immediately, and `otlp_stop()` commits before returning. Graceful shutdown must call `otlp_stop()`.
  - Use a fresh JDBC `Statement` per query: after a failed statement, the `Statement` is closed.
- **Versions:**
  - Collector image `otel/opentelemetry-collector-contrib:0.165.0`;
  - `io.opentelemetry.instrumentation:opentelemetry-logback-appender-1.0:2.33.1-alpha`;
  - the RustFS test image `rustfs/rustfs:1.0.7` (same as `joxette-service`'s `RustFSContainer`).
  - Everything else is managed by the Spring Boot BOM imported in the root `pom.xml`. Look up any coordinates you are unsure of with `mcs search`.
- **Logs pipeline flag:** `joxette.telemetry.otlp.logs.enabled`, default `false`. With the flag off, logging behaviour is exactly as today.
- **Build:** `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn …` (no `mvnw`). Unit tests are `*Test`, run by Surefire; integration tests are `*IT`, run by Failsafe in `mvn verify`.
- **Test conventions:** Awaitility (`await().atMost(...).untilAsserted(...)`), never `Thread.sleep` before an assertion. Prefer `@ParameterizedTest` for table-driven cases.
- **Commits:** every commit message ends with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Never commit `claude-session.txt` / `claude_session.txt`.

---

## File Structure

```
pom.xml                                                   (modify: add <module>joxette-telemetry</module> + dependencyManagement entry)
joxette-telemetry/pom.xml                                 (create)
joxette-telemetry/src/main/java/com/joxette/telemetry/server/
  TelemetrySettings.java      env → immutable settings record, validation
  TelemetryServer.java        DuckDB lifecycle: extensions, secret, ATTACH, otlp_serve, quack_serve, stop
  Housekeeping.java           retention deletes + lake upkeep; returns HousekeepingResult
  HousekeepingResult.java     record of rows deleted per table, upkeep outcome, duration
  TelemetryMetrics.java       Micrometer meters for housekeeping (Prometheus registry)
  AdminHttpServer.java        /health and /metrics over com.sun.net.httpserver
  TelemetryMain.java          wires everything, schedules housekeeping, shutdown hook
joxette-telemetry/src/main/resources/logback.xml          console logging
joxette-telemetry/src/test/java/com/joxette/telemetry/server/
  TelemetrySettingsTest.java
  TelemetryServerIT.java      local-disk lake: ingest via OTel SDK, read via Quack, 401 on bad token
  TelemetryServerS3IT.java    data path on RustFS
  HousekeepingIT.java
  AdminHttpServerTest.java
  TelemetryMainIT.java        main wiring smoke: health + metrics + graceful stop
  CollectorConfigIT.java      otelcol validate + end-to-end through the Collector container
  support/RustFSContainer.java  (copy of joxette-service's test helper)
  support/FreePorts.java
  support/TelemetryClient.java  client DuckDB attaching over Quack
deploy/otel-collector/collector.yaml                      (create)
joxette-service/pom.xml                                   (modify: logback appender dep)
joxette-service/src/main/resources/logback-spring.xml     (create)
joxette-service/src/main/resources/application.yml        (modify: logs export props)
joxette-service/src/main/java/com/joxette/telemetry/
  OtelLogAppenderInstaller.java   installs OpenTelemetryAppender when logs flag on
  RateLimitedLoggerTurboFilter.java  once-a-minute limit for OTel exporter failure logs
joxette-service/src/test/java/com/joxette/telemetry/
  OtelLogAppenderInstallerTest.java
  RateLimitedLoggerTurboFilterTest.java
docker-compose.yml / docker-compose.app.yml               (modify: telemetry + collector services, bucket)
docs/telemetry.md                                         (create: operator-facing runbook)
CLAUDE.md                                                 (modify: telemetry section)
```

---

### Task 1: Module skeleton and `TelemetrySettings`

**Files:**
- Modify: `pom.xml` (modules list and `dependencyManagement`)
- Create: `joxette-telemetry/pom.xml`
- Create: `joxette-telemetry/src/main/java/com/joxette/telemetry/server/TelemetrySettings.java`
- Create: `joxette-telemetry/src/main/resources/logback.xml`
- Test: `joxette-telemetry/src/test/java/com/joxette/telemetry/server/TelemetrySettingsTest.java`

**Interfaces:**
- Produces: `TelemetrySettings` record, plus `static TelemetrySettings fromEnv(Map<String,String> env)`. Accessors as listed in Step 3. Later tasks rely on these exact names.

- [ ] **Step 1: Register the module.** In the root `pom.xml`, add `<module>joxette-telemetry</module>` after `<module>joxette-service</module>`. Add no dependencyManagement entry: nothing depends on this module.

- [ ] **Step 2: Create `joxette-telemetry/pom.xml`.**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>com.joxette</groupId>
        <artifactId>joxette-parent</artifactId>
        <version>0.1.0-SNAPSHOT</version>
    </parent>

    <artifactId>joxette-telemetry</artifactId>
    <name>joxette-telemetry</name>
    <description>Telemetry store: DuckDB otlp receiver + Quack read server over a dedicated DuckLake. Plain Java, no Spring.</description>

    <properties>
        <joxette.image.name>joxette-telemetry:${project.version}</joxette.image.name>
    </properties>

    <dependencies>
        <dependency>
            <groupId>org.duckdb</groupId>
            <artifactId>duckdb_jdbc</artifactId>
            <version>${duckdb.version}</version>
        </dependency>
        <dependency>
            <groupId>io.micrometer</groupId>
            <artifactId>micrometer-registry-prometheus</artifactId>
        </dependency>
        <dependency>
            <groupId>org.slf4j</groupId>
            <artifactId>slf4j-api</artifactId>
        </dependency>
        <dependency>
            <groupId>ch.qos.logback</groupId>
            <artifactId>logback-classic</artifactId>
            <scope>runtime</scope>
        </dependency>

        <dependency>
            <groupId>org.junit.jupiter</groupId>
            <artifactId>junit-jupiter</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.junit.jupiter</groupId>
            <artifactId>junit-jupiter-params</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.assertj</groupId>
            <artifactId>assertj-core</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.awaitility</groupId>
            <artifactId>awaitility</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.testcontainers</groupId>
            <artifactId>testcontainers</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.testcontainers</groupId>
            <artifactId>testcontainers-junit-jupiter</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>io.opentelemetry</groupId>
            <artifactId>opentelemetry-sdk</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>io.opentelemetry</groupId>
            <artifactId>opentelemetry-exporter-otlp</artifactId>
            <scope>test</scope>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.apache.maven.plugins</groupId>
                <artifactId>maven-failsafe-plugin</artifactId>
            </plugin>
            <plugin>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-maven-plugin</artifactId>
                <configuration>
                    <mainClass>com.joxette.telemetry.server.TelemetryMain</mainClass>
                </configuration>
                <executions>
                    <execution>
                        <goals><goal>repackage</goal></goals>
                    </execution>
                </executions>
            </plugin>
        </plugins>
    </build>
</project>
```

The Spring Boot Maven plugin only packages an executable jar and builds the image (`mvn -pl joxette-telemetry spring-boot:build-image`). The module has no Spring runtime dependency. Before going further, check how `joxette-service/pom.xml` declares failsafe. If failsafe there needs explicit `<executions>`, mirror it; the parent's `pluginManagement` already binds `integration-test`/`verify`.

- [ ] **Step 3: Write the failing test** `TelemetrySettingsTest.java`:

```java
package com.joxette.telemetry.server;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TelemetrySettingsTest {

    private static Map<String, String> minimal() {
        Map<String, String> env = new HashMap<>();
        env.put("TELEMETRY_CATALOG_PATH", "/data/telemetry.ducklake");
        env.put("TELEMETRY_DATA_PATH", "s3://joxette-telemetry/");
        env.put("TELEMETRY_INGEST_TOKEN", "ingest-token-0123456789");
        env.put("TELEMETRY_QUERY_TOKEN", "query-token-0123456789");
        return env;
    }

    @Test
    void defaults() {
        TelemetrySettings s = TelemetrySettings.fromEnv(minimal());

        assertThat(s.catalogPath()).isEqualTo("/data/telemetry.ducklake");
        assertThat(s.dataPath()).isEqualTo("s3://joxette-telemetry/");
        assertThat(s.otlpListen()).isEqualTo("otlp:0.0.0.0:4318");
        assertThat(s.quackListen()).isEqualTo("quack:0.0.0.0:9494");
        assertThat(s.adminPort()).isEqualTo(9464);
        assertThat(s.spanRetention()).isEqualTo(Duration.ofDays(30));
        assertThat(s.metricRetention()).isEqualTo(Duration.ofDays(90));
        assertThat(s.maintenanceSpanRetention()).isEqualTo(Duration.ofDays(365));
        assertThat(s.logRetention()).isEqualTo(Duration.ofDays(14));
        assertThat(s.housekeepingInterval()).isEqualTo(Duration.ofMinutes(60));
        assertThat(s.s3()).isEmpty();
        assertThat(s.extensionDirectory()).isEmpty();
    }

    @Test
    void overrides() {
        Map<String, String> env = minimal();
        env.put("TELEMETRY_OTLP_LISTEN", "otlp:localhost:14318");
        env.put("TELEMETRY_QUACK_LISTEN", "quack:localhost:19494");
        env.put("TELEMETRY_ADMIN_PORT", "19464");
        env.put("TELEMETRY_RETENTION_SPANS_DAYS", "7");
        env.put("TELEMETRY_RETENTION_METRICS_DAYS", "8");
        env.put("TELEMETRY_RETENTION_MAINTENANCE_DAYS", "9");
        env.put("TELEMETRY_RETENTION_LOGS_DAYS", "3");
        env.put("TELEMETRY_HOUSEKEEPING_INTERVAL_MINUTES", "5");
        env.put("TELEMETRY_EXTENSION_DIRECTORY", "/tmp/ext");
        env.put("TELEMETRY_S3_ENDPOINT", "http://rustfs:9000");
        env.put("TELEMETRY_S3_ACCESS_KEY", "ak");
        env.put("TELEMETRY_S3_SECRET_KEY", "sk");

        TelemetrySettings s = TelemetrySettings.fromEnv(env);

        assertThat(s.otlpListen()).isEqualTo("otlp:localhost:14318");
        assertThat(s.quackListen()).isEqualTo("quack:localhost:19494");
        assertThat(s.adminPort()).isEqualTo(19464);
        assertThat(s.spanRetention()).isEqualTo(Duration.ofDays(7));
        assertThat(s.metricRetention()).isEqualTo(Duration.ofDays(8));
        assertThat(s.maintenanceSpanRetention()).isEqualTo(Duration.ofDays(9));
        assertThat(s.logRetention()).isEqualTo(Duration.ofDays(3));
        assertThat(s.housekeepingInterval()).isEqualTo(Duration.ofMinutes(5));
        assertThat(s.extensionDirectory()).contains("/tmp/ext");
        assertThat(s.s3()).hasValueSatisfying(s3 -> {
            assertThat(s3.endpoint()).isEqualTo("http://rustfs:9000");
            assertThat(s3.accessKey()).isEqualTo("ak");
            assertThat(s3.secretKey()).isEqualTo("sk");
            assertThat(s3.region()).isEqualTo("us-east-1");
        });
    }

    @ParameterizedTest
    @CsvSource({
            "TELEMETRY_CATALOG_PATH, TELEMETRY_CATALOG_PATH is required",
            "TELEMETRY_DATA_PATH, TELEMETRY_DATA_PATH is required",
            "TELEMETRY_INGEST_TOKEN, TELEMETRY_INGEST_TOKEN is required",
            "TELEMETRY_QUERY_TOKEN, TELEMETRY_QUERY_TOKEN is required",
    })
    void missingRequired(String key, String message) {
        Map<String, String> env = minimal();
        env.remove(key);
        assertThatThrownBy(() -> TelemetrySettings.fromEnv(env))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(message);
    }

    @ParameterizedTest
    @CsvSource({"TELEMETRY_INGEST_TOKEN", "TELEMETRY_QUERY_TOKEN"})
    void tokensMustBeAtLeast16Chars(String key) {
        Map<String, String> env = minimal();
        env.put(key, "too-short");
        assertThatThrownBy(() -> TelemetrySettings.fromEnv(env))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(key + " must be at least 16 characters");
    }

    @Test
    void s3EndpointWithoutKeysIsRejected() {
        Map<String, String> env = minimal();
        env.put("TELEMETRY_S3_ENDPOINT", "http://rustfs:9000");
        assertThatThrownBy(() -> TelemetrySettings.fromEnv(env))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("TELEMETRY_S3_ACCESS_KEY and TELEMETRY_S3_SECRET_KEY are required when TELEMETRY_S3_ENDPOINT is set");
    }

    @Test
    void toStringHidesSecrets() {
        Map<String, String> env = minimal();
        env.put("TELEMETRY_S3_ENDPOINT", "http://rustfs:9000");
        env.put("TELEMETRY_S3_ACCESS_KEY", "ak");
        env.put("TELEMETRY_S3_SECRET_KEY", "super-secret-key");
        assertThat(TelemetrySettings.fromEnv(env).toString())
                .doesNotContain("ingest-token-0123456789", "query-token-0123456789", "super-secret-key");
    }
}
```

- [ ] **Step 4: Run it and confirm it fails.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-telemetry test -Dtest=TelemetrySettingsTest`
Expected: compilation failure, because `TelemetrySettings` does not exist.

- [ ] **Step 5: Implement `TelemetrySettings`.**

```java
package com.joxette.telemetry.server;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;

/**
 * Immutable settings for the telemetry process, read from environment variables.
 * Tokens and the S3 secret are never included in {@link #toString()}.
 */
public record TelemetrySettings(
        String catalogPath,
        String dataPath,
        String otlpListen,
        String quackListen,
        int adminPort,
        String ingestToken,
        String queryToken,
        Duration spanRetention,
        Duration metricRetention,
        Duration maintenanceSpanRetention,
        Duration logRetention,
        Duration housekeepingInterval,
        Optional<String> extensionDirectory,
        Optional<S3> s3) {

    static final int MIN_TOKEN_LENGTH = 16;

    public record S3(String endpoint, String accessKey, String secretKey, String region) {
        @Override
        public String toString() {
            return "S3[endpoint=" + endpoint + ", region=" + region + "]";
        }
    }

    public static TelemetrySettings fromEnv(Map<String, String> env) {
        String endpoint = optional(env, "TELEMETRY_S3_ENDPOINT");
        Optional<S3> s3 = Optional.empty();
        if (endpoint != null) {
            String ak = optional(env, "TELEMETRY_S3_ACCESS_KEY");
            String sk = optional(env, "TELEMETRY_S3_SECRET_KEY");
            if (ak == null || sk == null) {
                throw new IllegalArgumentException(
                        "TELEMETRY_S3_ACCESS_KEY and TELEMETRY_S3_SECRET_KEY are required when TELEMETRY_S3_ENDPOINT is set");
            }
            s3 = Optional.of(new S3(endpoint, ak, sk, env.getOrDefault("TELEMETRY_S3_REGION", "us-east-1")));
        }
        return new TelemetrySettings(
                required(env, "TELEMETRY_CATALOG_PATH"),
                required(env, "TELEMETRY_DATA_PATH"),
                env.getOrDefault("TELEMETRY_OTLP_LISTEN", "otlp:0.0.0.0:4318"),
                env.getOrDefault("TELEMETRY_QUACK_LISTEN", "quack:0.0.0.0:9494"),
                Integer.parseInt(env.getOrDefault("TELEMETRY_ADMIN_PORT", "9464")),
                token(env, "TELEMETRY_INGEST_TOKEN"),
                token(env, "TELEMETRY_QUERY_TOKEN"),
                days(env, "TELEMETRY_RETENTION_SPANS_DAYS", 30),
                days(env, "TELEMETRY_RETENTION_METRICS_DAYS", 90),
                days(env, "TELEMETRY_RETENTION_MAINTENANCE_DAYS", 365),
                days(env, "TELEMETRY_RETENTION_LOGS_DAYS", 14),
                Duration.ofMinutes(Long.parseLong(env.getOrDefault("TELEMETRY_HOUSEKEEPING_INTERVAL_MINUTES", "60"))),
                Optional.ofNullable(optional(env, "TELEMETRY_EXTENSION_DIRECTORY")),
                s3);
    }

    /** True when a listen URI's host is not {@code localhost}, so the listener needs {@code allow_other_hostname}. */
    static boolean needsOtherHostname(String listenUri) {
        String[] parts = listenUri.split(":");
        return parts.length < 2 || !parts[1].equals("localhost");
    }

    private static String required(Map<String, String> env, String key) {
        String v = optional(env, key);
        if (v == null) throw new IllegalArgumentException(key + " is required");
        return v;
    }

    private static String token(Map<String, String> env, String key) {
        String v = required(env, key);
        if (v.length() < MIN_TOKEN_LENGTH) throw new IllegalArgumentException(key + " must be at least 16 characters");
        return v;
    }

    private static String optional(Map<String, String> env, String key) {
        String v = env.get(key);
        return v == null || v.isBlank() ? null : v;
    }

    private static Duration days(Map<String, String> env, String key, int dflt) {
        return Duration.ofDays(Long.parseLong(env.getOrDefault(key, Integer.toString(dflt))));
    }

    @Override
    public String toString() {
        return "TelemetrySettings[catalogPath=" + catalogPath + ", dataPath=" + dataPath
                + ", otlpListen=" + otlpListen + ", quackListen=" + quackListen + ", adminPort=" + adminPort
                + ", spanRetention=" + spanRetention + ", metricRetention=" + metricRetention
                + ", maintenanceSpanRetention=" + maintenanceSpanRetention + ", logRetention=" + logRetention
                + ", housekeepingInterval=" + housekeepingInterval + ", extensionDirectory=" + extensionDirectory
                + ", s3=" + s3 + "]";
    }
}
```

Also create `joxette-telemetry/src/main/resources/logback.xml`:

```xml
<configuration>
    <appender name="CONSOLE" class="ch.qos.logback.core.ConsoleAppender">
        <encoder>
            <pattern>%d{yyyy-MM-dd'T'HH:mm:ss.SSSXXX} %-5level [%thread] %logger{36} - %msg%n</pattern>
        </encoder>
    </appender>
    <root level="INFO">
        <appender-ref ref="CONSOLE"/>
    </root>
</configuration>
```

- [ ] **Step 6: Run the test and confirm it passes.** Same command. Expected: all tests pass.

- [ ] **Step 7: Commit.**
```bash
git add pom.xml joxette-telemetry/pom.xml joxette-telemetry/src
git commit -m "Add joxette-telemetry module with env-driven settings

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 2: `TelemetryServer`: DuckLake, OTLP ingest and Quack, local disk and S3

**Files:**
- Create: `joxette-telemetry/src/main/java/com/joxette/telemetry/server/TelemetryServer.java`
- Test: `joxette-telemetry/src/test/java/com/joxette/telemetry/server/TelemetryServerIT.java`
- Test: `joxette-telemetry/src/test/java/com/joxette/telemetry/server/TelemetryServerS3IT.java`
- Test support: `joxette-telemetry/src/test/java/com/joxette/telemetry/server/support/FreePorts.java`, `TelemetryClient.java`, `RustFSContainer.java`

**Interfaces:**
- Consumes: `TelemetrySettings` (Task 1), including `needsOtherHostname(String)`.
- Produces:
  - `public final class TelemetryServer implements AutoCloseable`
  - `public static TelemetryServer start(TelemetrySettings settings) throws SQLException`
  - `public DuckDBConnection duplicateConnection() throws SQLException`: a new connection to the same instance, for housekeeping.
  - `public void flush() throws SQLException`: runs `otlp_flush(<otlpListen>)`.
  - `public boolean isRunning()`: true from a successful `start` until `close`.
  - `public void close()`: runs `otlp_stop()` (commits buffered data), then `quack_stop('<quackListen>')`, then closes the connection. Errors are logged at WARN and never thrown.
  - `public static final String CATALOG = "tlake";`
  - Test support: `TelemetryClient.open(String quackListenHostPort, String token)` returns an `AutoCloseable` holding a client `Connection`, with `long count(String sql)` and `List<String> strings(String sql)`. `FreePorts.next()` returns an unused TCP port.

- [ ] **Step 1: Write the support classes.**

`support/FreePorts.java`:
```java
package com.joxette.telemetry.server.support;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ServerSocket;

public final class FreePorts {
    private FreePorts() {}
    public static int next() {
        try (ServerSocket s = new ServerSocket(0)) {
            s.setReuseAddress(true);
            return s.getLocalPort();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
```

`support/TelemetryClient.java`. It is a separate in-memory DuckDB that attaches the server over Quack, which is how Joxette will read in sub-project 3:
```java
package com.joxette.telemetry.server.support;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

public final class TelemetryClient implements AutoCloseable {
    private final Connection conn;

    private TelemetryClient(Connection conn) { this.conn = conn; }

    /** @param hostPort e.g. {@code localhost:19494} */
    public static TelemetryClient open(String hostPort, String token) throws SQLException {
        Connection c = DriverManager.getConnection("jdbc:duckdb:");
        for (String sql : List.of("INSTALL quack", "LOAD quack",
                "ATTACH 'quack:" + hostPort + "' AS tel (TOKEN '" + token + "')")) {
            try (Statement st = c.createStatement()) { st.execute(sql); }
        }
        return new TelemetryClient(c);
    }

    public long count(String sql) throws SQLException {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    public List<String> strings(String sql) throws SQLException {
        List<String> out = new ArrayList<>();
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            while (rs.next()) out.add(rs.getString(1));
        }
        return out;
    }

    @Override
    public void close() throws SQLException { conn.close(); }
}
```

`support/RustFSContainer.java`: copy `joxette-service/src/test/java/com/joxette/support/RustFSContainer.java` verbatim and change only the package, to `com.joxette.telemetry.server.support`. Add one line to its javadoc: `Copy of joxette-service's test helper; keep the two in sync.`

- [ ] **Step 2: Write the failing IT** `TelemetryServerIT.java`:

```java
package com.joxette.telemetry.server;

import com.joxette.telemetry.server.support.FreePorts;
import com.joxette.telemetry.server.support.TelemetryClient;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.exporter.otlp.http.trace.OtlpHttpSpanExporter;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class TelemetryServerIT {

    static final String INGEST = "ingest-token-0123456789";
    static final String QUERY = "query-token-0123456789";

    @TempDir Path dir;
    int otlpPort;
    int quackPort;
    TelemetryServer server;

    @BeforeEach
    void start() throws Exception {
        otlpPort = FreePorts.next();
        quackPort = FreePorts.next();
        server = TelemetryServer.start(TelemetrySettings.fromEnv(Map.of(
                "TELEMETRY_CATALOG_PATH", dir.resolve("telemetry.ducklake").toString(),
                "TELEMETRY_DATA_PATH", dir.resolve("data").toString() + "/",
                "TELEMETRY_OTLP_LISTEN", "otlp:0.0.0.0:" + otlpPort,
                "TELEMETRY_QUACK_LISTEN", "quack:localhost:" + quackPort,
                "TELEMETRY_INGEST_TOKEN", INGEST,
                "TELEMETRY_QUERY_TOKEN", QUERY)));
    }

    @AfterEach
    void stop() {
        server.close();
    }

    @Test
    void spansSentWithTheIngestTokenAreQueryableOverQuack() throws Exception {
        String traceId = sendSpan("joxette.compaction", INGEST);
        server.flush();

        try (TelemetryClient client = TelemetryClient.open("localhost:" + quackPort, QUERY)) {
            await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                    assertThat(client.strings("SELECT name FROM tel.tlake.main.otlp_traces WHERE trace_id = '" + traceId + "'"))
                            .containsExactly("joxette.compaction"));
            assertThat(client.strings("SELECT span_attributes->>'$.\"joxette.maintenance\"' FROM tel.tlake.main.otlp_traces WHERE trace_id = '" + traceId + "'"))
                    .containsExactly("true");
        }
    }

    @Test
    void requestsWithoutTheIngestTokenAreRejected() throws Exception {
        HttpResponse<String> response = HttpClient.newHttpClient().send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + otlpPort + "/v1/traces"))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString("{\"resourceSpans\":[]}"))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(401);
    }

    @Test
    void closeCommitsBufferedSpansBeforeStopping() throws Exception {
        String traceId = sendSpan("joxette.retention", INGEST);
        server.close();                                    // otlp_stop() must seal what was buffered

        server = TelemetryServer.start(TelemetrySettings.fromEnv(Map.of(
                "TELEMETRY_CATALOG_PATH", dir.resolve("telemetry.ducklake").toString(),
                "TELEMETRY_DATA_PATH", dir.resolve("data").toString() + "/",
                "TELEMETRY_OTLP_LISTEN", "otlp:0.0.0.0:" + otlpPort,
                "TELEMETRY_QUACK_LISTEN", "quack:localhost:" + quackPort,
                "TELEMETRY_INGEST_TOKEN", INGEST,
                "TELEMETRY_QUERY_TOKEN", QUERY)));
        try (TelemetryClient client = TelemetryClient.open("localhost:" + quackPort, QUERY)) {
            assertThat(client.count("SELECT count(*) FROM tel.tlake.main.otlp_traces WHERE trace_id = '" + traceId + "'"))
                    .isEqualTo(1);
        }
    }

    private String sendSpan(String name, String token) {
        OtlpHttpSpanExporter exporter = OtlpHttpSpanExporter.builder()
                .setEndpoint("http://localhost:" + otlpPort + "/v1/traces")
                .addHeader("Authorization", "Bearer " + token)
                .build();
        SdkTracerProvider provider = SdkTracerProvider.builder()
                .setResource(Resource.create(Attributes.builder().put("service.name", "joxette").build()))
                .addSpanProcessor(SimpleSpanProcessor.create(exporter))
                .build();
        try {
            Tracer tracer = provider.get("it");
            Span span = tracer.spanBuilder(name).setAttribute("joxette.maintenance", "true").startSpan();
            String traceId = span.getSpanContext().getTraceId();
            span.end();
            CompletableResultCode flushed = provider.forceFlush().join(10, TimeUnit.SECONDS);
            assertThat(flushed.isSuccess()).as("export accepted").isTrue();
            return traceId;
        } finally {
            provider.shutdown().join(10, TimeUnit.SECONDS);
        }
    }
}
```

- [ ] **Step 3: Run it and confirm it fails.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-telemetry verify -Dit.test=TelemetryServerIT -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false`
Expected: compilation failure, because `TelemetryServer` does not exist.

- [ ] **Step 4: Implement `TelemetryServer`.**

```java
package com.joxette.telemetry.server;

import org.duckdb.DuckDBConnection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

/**
 * One DuckDB process that owns the telemetry DuckLake ({@value #CATALOG}) and runs
 * two listeners on it: the {@code otlp} extension's OTLP/HTTP receiver (ingest) and a
 * Quack server (reads). See docs/superpowers/spikes/2026-12-03-otlp-quack-spike.md.
 */
public final class TelemetryServer implements AutoCloseable {

    public static final String CATALOG = "tlake";
    private static final Logger log = LoggerFactory.getLogger(TelemetryServer.class);

    private final TelemetrySettings settings;
    private final DuckDBConnection conn;
    private volatile boolean running;

    private TelemetryServer(TelemetrySettings settings, DuckDBConnection conn) {
        this.settings = settings;
        this.conn = conn;
    }

    public static TelemetryServer start(TelemetrySettings settings) throws SQLException {
        DuckDBConnection conn = (DuckDBConnection) DriverManager.getConnection("jdbc:duckdb:");
        TelemetryServer server = new TelemetryServer(settings, conn);
        try {
            server.bootstrap();
        } catch (SQLException | RuntimeException e) {
            server.close();
            throw e;
        }
        return server;
    }

    private void bootstrap() throws SQLException {
        List<String> sql = new ArrayList<>();
        sql.add("SET TimeZone = 'UTC'");
        settings.extensionDirectory().ifPresent(d -> sql.add("SET extension_directory = '" + quote(d) + "'"));
        sql.addAll(List.of("INSTALL ducklake", "LOAD ducklake",
                "INSTALL httpfs", "LOAD httpfs",
                "INSTALL quack", "LOAD quack",
                "INSTALL otlp FROM community", "LOAD otlp"));
        settings.s3().ifPresent(s3 -> sql.add(
                "CREATE OR REPLACE SECRET telemetry_s3 (TYPE S3, KEY_ID '" + quote(s3.accessKey())
                        + "', SECRET '" + quote(s3.secretKey()) + "', REGION '" + quote(s3.region())
                        + "', ENDPOINT '" + quote(s3.endpoint().replaceFirst("https?://", ""))
                        + "', USE_SSL " + s3.endpoint().startsWith("https://") + ", URL_STYLE 'path')"));
        sql.add("ATTACH 'ducklake:" + quote(settings.catalogPath()) + "' AS " + CATALOG
                + " (DATA_PATH '" + quote(settings.dataPath()) + "')");
        for (String s : sql) execute(s);

        query("SELECT listen_url FROM otlp_serve('" + quote(settings.otlpListen()) + "', token := '"
                + quote(settings.ingestToken()) + "', catalog := '" + CATALOG + "'"
                + otherHostname(settings.otlpListen()) + ")");
        query("SELECT * FROM quack_serve('" + quote(settings.quackListen()) + "', token := '"
                + quote(settings.queryToken()) + "', disable_ssl := true"
                + otherHostname(settings.quackListen()) + ")");
        running = true;
        log.info("Telemetry server started: {}", settings);
    }

    /** New connection to the same DuckDB instance (same attached lake, same secrets). */
    public DuckDBConnection duplicateConnection() throws SQLException {
        return (DuckDBConnection) conn.duplicate();
    }

    /** Seals buffered OTLP data into the lake now instead of waiting for the seal window. */
    public void flush() throws SQLException {
        query("SELECT * FROM otlp_flush('" + quote(settings.otlpListen()) + "')");
    }

    public boolean isRunning() {
        return running;
    }

    @Override
    public void close() {
        running = false;
        tryRun("SELECT * FROM otlp_stop()");
        tryRun("SELECT * FROM quack_stop('" + quote(settings.quackListen()) + "')");
        try {
            conn.close();
        } catch (SQLException e) {
            log.warn("Closing telemetry DuckDB connection failed", e);
        }
    }

    private void tryRun(String sql) {
        try {
            query(sql);
        } catch (SQLException | RuntimeException e) {
            log.warn("Telemetry shutdown step failed: {}: {}", sql, e.getMessage());
        }
    }

    private void execute(String sql) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }

    private void query(String sql) throws SQLException {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            while (rs.next()) { /* drain */ }
        }
    }

    private static String otherHostname(String listenUri) {
        return TelemetrySettings.needsOtherHostname(listenUri) ? ", allow_other_hostname := true" : "";
    }

    private static String quote(String s) {
        return s.replace("'", "''");
    }

    Connection connectionForTests() {
        return conn;
    }
}
```

If `quack_stop` is reported as not existing (the spike listed `quack_stop(uri)`, so it should be there), keep the `tryRun` call anyway: the failure is logged and harmless.

- [ ] **Step 5: Run the IT and confirm it passes.** Same command as Step 3. Expected: 3 tests pass. If `closeCommitsBufferedSpansBeforeStopping` fails, `otlp_stop()` is not committing on its own. In that case, make `close()` call `flush()` (inside `tryRun`) before `otlp_stop()`, and note the finding in the report.

- [ ] **Step 6: Write the S3 IT** `TelemetryServerS3IT.java`:

```java
package com.joxette.telemetry.server;

import com.joxette.telemetry.server.support.FreePorts;
import com.joxette.telemetry.server.support.RustFSContainer;
import com.joxette.telemetry.server.support.TelemetryClient;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import com.joxette.telemetry.server.support.BucketCreator;

import java.nio.file.Path;
import java.sql.Statement;
import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Testcontainers
class TelemetryServerS3IT {

    @Container
    static RustFSContainer rustfs = new RustFSContainer();

    @TempDir Path dir;

    @Test
    void sealedDataLandsInTheS3DataPath() throws Exception {
        createBucket("joxette-telemetry");
        int quackPort = FreePorts.next();
        TelemetrySettings settings = TelemetrySettings.fromEnv(Map.of(
                "TELEMETRY_CATALOG_PATH", dir.resolve("telemetry.ducklake").toString(),
                "TELEMETRY_DATA_PATH", "s3://joxette-telemetry/lake/",
                "TELEMETRY_OTLP_LISTEN", "otlp:0.0.0.0:" + FreePorts.next(),
                "TELEMETRY_QUACK_LISTEN", "quack:localhost:" + quackPort,
                "TELEMETRY_INGEST_TOKEN", "ingest-token-0123456789",
                "TELEMETRY_QUERY_TOKEN", "query-token-0123456789",
                "TELEMETRY_S3_ENDPOINT", rustfs.getS3URL(),
                "TELEMETRY_S3_ACCESS_KEY", rustfs.getUserName(),
                "TELEMETRY_S3_SECRET_KEY", rustfs.getPassword()));

        try (TelemetryServer server = TelemetryServer.start(settings)) {
            try (Statement st = server.connectionForTests().createStatement()) {
                st.execute("INSERT INTO tlake.main.otlp_traces (start_time_unix_nano, trace_id, span_id, name) "
                        + "VALUES (now()::TIMESTAMP, 'aaaa', 'bbbb', 'joxette.s3-probe')");
                st.execute("CALL ducklake_flush_inlined_data('tlake')");
            }
            try (Statement st = server.connectionForTests().createStatement();
                 var rs = st.executeQuery("SELECT count(*) FROM glob('s3://joxette-telemetry/lake/**/*.parquet')")) {
                rs.next();
                assertThat(rs.getLong(1)).isPositive();
            }
            try (TelemetryClient client = TelemetryClient.open("localhost:" + quackPort, "query-token-0123456789")) {
                await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                        assertThat(client.strings("SELECT name FROM tel.tlake.main.otlp_traces"))
                                .containsExactly("joxette.s3-probe"));
            }
        }
    }

    private static void createBucket(String bucket) {
        BucketCreator.create(rustfs.getS3URL(), rustfs.getUserName(), rustfs.getPassword(), bucket);
    }
}
```

The test needs a bucket, and DuckDB cannot create one. Don't add an AWS SDK dependency for that. Instead, add a small helper, `support/BucketCreator.java`, that runs `amazon/aws-cli:2.27.0` once with Testcontainers:

```java
package com.joxette.telemetry.server.support;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.startupcheck.OneShotStartupCheckStrategy;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;

public final class BucketCreator {
    private BucketCreator() {}

    /** Creates {@code bucket} on the S3 endpoint at {@code hostS3Url} (as seen from the test JVM). */
    public static void create(String hostS3Url, String accessKey, String secretKey, String bucket) {
        String endpoint = hostS3Url.replace("localhost", "host.testcontainers.internal");
        int port = Integer.parseInt(hostS3Url.substring(hostS3Url.lastIndexOf(':') + 1));
        org.testcontainers.Testcontainers.exposeHostPorts(port);
        try (GenericContainer<?> aws = new GenericContainer<>(DockerImageName.parse("amazon/aws-cli:2.27.0"))
                .withEnv("AWS_ACCESS_KEY_ID", accessKey)
                .withEnv("AWS_SECRET_ACCESS_KEY", secretKey)
                .withEnv("AWS_DEFAULT_REGION", "us-east-1")
                .withCommand("--endpoint-url", endpoint, "s3", "mb", "s3://" + bucket)
                .withStartupCheckStrategy(new OneShotStartupCheckStrategy().withTimeout(Duration.ofSeconds(60)))) {
            aws.start();
        }
    }
}
```

`rustfs.getS3URL()` returns `http://<host>:<port>`, and the host may be something other than `localhost` (for example a Docker host IP). The `replace("localhost", …)` handles the common case. If the host is not `localhost`, use `rustfs.getHost()` for the replacement target instead.

If the `INSERT` fails because the extension created some columns as `NOT NULL`, add the missing columns with harmless values and record which ones in the report.

- [ ] **Step 7: Run both ITs.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-telemetry verify -Dit.test='TelemetryServer*IT' -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false`
Expected: 4 tests pass.

- [ ] **Step 8: Commit.**
```bash
git add joxette-telemetry/src
git commit -m "Telemetry server: DuckLake with token-protected OTLP ingest and Quack reads

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 3: `Housekeeping`: retention and lake upkeep

**Files:**
- Create: `joxette-telemetry/src/main/java/com/joxette/telemetry/server/Housekeeping.java`
- Create: `joxette-telemetry/src/main/java/com/joxette/telemetry/server/HousekeepingResult.java`
- Test: `joxette-telemetry/src/test/java/com/joxette/telemetry/server/HousekeepingIT.java`

**Interfaces:**
- Consumes: `TelemetryServer.duplicateConnection()`, `TelemetryServer.connectionForTests()`, `TelemetryServer.CATALOG`, and the `TelemetrySettings` retention accessors.
- Produces:
  - `public final class Housekeeping`, with constructor `Housekeeping(TelemetryServer server, TelemetrySettings settings)`.
  - `public HousekeepingResult run(Instant now)`. It never throws. A failure in one step is logged at WARN and recorded, and the remaining steps still run.
  - `public record HousekeepingResult(Map<String, Long> rowsDeleted, List<String> failedSteps, Duration duration)`, with `boolean succeeded()` that returns `failedSteps.isEmpty()`.
  - Step names, used as keys and in `failedSteps`:
    - `otlp_traces`, `otlp_traces_maintenance`
    - `otlp_metrics_gauge`, `otlp_metrics_sum`, `otlp_metrics_histogram`, `otlp_metrics_exp_histogram`
    - `otlp_logs`
    - `merge_adjacent_files`, `expire_snapshots`, `cleanup_old_files`

- [ ] **Step 1: Write the failing IT** `HousekeepingIT.java`:

```java
package com.joxette.telemetry.server;

import com.joxette.telemetry.server.support.FreePorts;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class HousekeepingIT {

    static final Instant NOW = Instant.parse("2026-12-04T12:00:00Z");

    @TempDir Path dir;
    TelemetryServer server;
    TelemetrySettings settings;

    @BeforeEach
    void start() throws Exception {
        settings = TelemetrySettings.fromEnv(Map.of(
                "TELEMETRY_CATALOG_PATH", dir.resolve("telemetry.ducklake").toString(),
                "TELEMETRY_DATA_PATH", dir.resolve("data").toString() + "/",
                "TELEMETRY_OTLP_LISTEN", "otlp:0.0.0.0:" + FreePorts.next(),
                "TELEMETRY_QUACK_LISTEN", "quack:localhost:" + FreePorts.next(),
                "TELEMETRY_INGEST_TOKEN", "ingest-token-0123456789",
                "TELEMETRY_QUERY_TOKEN", "query-token-0123456789"));
        server = TelemetryServer.start(settings);
    }

    @AfterEach
    void stop() {
        server.close();
    }

    @ParameterizedTest(name = "{0}: {1}d old kept={2}")
    @CsvSource({
            // table,                  ageDays, maintenance, kept
            "otlp_traces,               29,      false,       true",
            "otlp_traces,               31,      false,       false",
            "otlp_traces,               31,      true,        true",
            "otlp_traces,               364,     true,        true",
            "otlp_traces,               366,     true,        false",
            "otlp_metrics_sum,          89,      false,       true",
            "otlp_metrics_sum,          91,      false,       false",
            "otlp_metrics_gauge,        91,      false,       false",
            "otlp_metrics_histogram,    91,      false,       false",
            "otlp_metrics_exp_histogram,91,      false,       false",
            "otlp_logs,                 13,      false,       true",
            "otlp_logs,                 15,      false,       false",
    })
    void appliesRetentionPerTable(String table, int ageDays, boolean maintenance, boolean kept) throws Exception {
        insertRow(table, NOW.minus(ageDays, ChronoUnit.DAYS), maintenance);

        HousekeepingResult result = new Housekeeping(server, settings).run(NOW);

        assertThat(result.failedSteps()).isEmpty();
        assertThat(count(table)).isEqualTo(kept ? 1 : 0);
    }

    @Test
    void reportsRowsDeletedPerStep() throws Exception {
        insertRow("otlp_traces", NOW.minus(40, ChronoUnit.DAYS), false);
        insertRow("otlp_traces", NOW.minus(400, ChronoUnit.DAYS), true);
        insertRow("otlp_logs", NOW.minus(20, ChronoUnit.DAYS), false);

        HousekeepingResult result = new Housekeeping(server, settings).run(NOW);

        assertThat(result.succeeded()).isTrue();
        assertThat(result.rowsDeleted())
                .containsEntry("otlp_traces", 1L)
                .containsEntry("otlp_traces_maintenance", 1L)
                .containsEntry("otlp_logs", 1L)
                .containsEntry("otlp_metrics_sum", 0L);
    }

    private void insertRow(String table, Instant at, boolean maintenance) throws Exception {
        LocalDateTime ts = LocalDateTime.ofInstant(at, ZoneOffset.UTC);
        String sql = table.equals("otlp_traces")
                ? "INSERT INTO tlake.main.otlp_traces (start_time_unix_nano, trace_id, span_id, name, span_attributes) VALUES (?, 't', 's', 'x', ?)"
                : "INSERT INTO tlake.main." + table + " (time_unix_nano" + (table.startsWith("otlp_metrics") ? ", name" : "") + ") VALUES (?" + (table.startsWith("otlp_metrics") ? ", 'm'" : "") + ")";
        try (PreparedStatement ps = server.connectionForTests().prepareStatement(sql)) {
            ps.setObject(1, ts);
            if (table.equals("otlp_traces")) ps.setString(2, maintenance ? "{\"joxette.maintenance\":\"true\"}" : "{}");
            ps.executeUpdate();
        }
    }

    private long count(String table) throws Exception {
        try (Statement st = server.connectionForTests().createStatement();
             ResultSet rs = st.executeQuery("SELECT count(*) FROM tlake.main." + table)) {
            rs.next();
            return rs.getLong(1);
        }
    }
}
```

- [ ] **Step 2: Run it and confirm it fails.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-telemetry verify -Dit.test=HousekeepingIT -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false`
Expected: compilation failure, because `Housekeeping` does not exist.

- [ ] **Step 3: Implement `HousekeepingResult` and `Housekeeping`.**

```java
package com.joxette.telemetry.server;

import java.time.Duration;
import java.util.List;
import java.util.Map;

public record HousekeepingResult(Map<String, Long> rowsDeleted, List<String> failedSteps, Duration duration) {
    public HousekeepingResult {
        rowsDeleted = Map.copyOf(rowsDeleted);
        failedSteps = List.copyOf(failedSteps);
    }

    public boolean succeeded() {
        return failedSteps.isEmpty();
    }
}
```

```java
package com.joxette.telemetry.server;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Hourly retention and lake upkeep for the telemetry DuckLake. Runs on its own
 * duplicated connection so a slow object-store call never blocks the listeners'
 * connection. Each step is independent: a failure (for example a DuckLake
 * transaction conflict with a concurrent seal) is logged and the next run retries.
 */
public final class Housekeeping {

    private static final Logger log = LoggerFactory.getLogger(Housekeeping.class);
    private static final String MAINTENANCE = "coalesce(span_attributes->>'$.\"joxette.maintenance\"', '') = 'true'";
    private static final List<String> METRIC_TABLES = List.of(
            "otlp_metrics_gauge", "otlp_metrics_sum", "otlp_metrics_histogram", "otlp_metrics_exp_histogram");

    private final TelemetryServer server;
    private final TelemetrySettings settings;

    public Housekeeping(TelemetryServer server, TelemetrySettings settings) {
        this.server = server;
        this.settings = settings;
    }

    public HousekeepingResult run(Instant now) {
        long start = System.nanoTime();
        Map<String, Long> deleted = new LinkedHashMap<>();
        List<String> failed = new ArrayList<>();
        String t = "tlake.main.";

        try (Connection c = server.duplicateConnection()) {
            delete(c, deleted, failed, "otlp_traces",
                    "DELETE FROM " + t + "otlp_traces WHERE start_time_unix_nano < ? AND NOT " + MAINTENANCE,
                    cutoff(now, settings.spanRetention()));
            delete(c, deleted, failed, "otlp_traces_maintenance",
                    "DELETE FROM " + t + "otlp_traces WHERE start_time_unix_nano < ? AND " + MAINTENANCE,
                    cutoff(now, settings.maintenanceSpanRetention()));
            for (String table : METRIC_TABLES) {
                delete(c, deleted, failed, table,
                        "DELETE FROM " + t + table + " WHERE time_unix_nano < ?",
                        cutoff(now, settings.metricRetention()));
            }
            delete(c, deleted, failed, "otlp_logs",
                    "DELETE FROM " + t + "otlp_logs WHERE time_unix_nano < ?",
                    cutoff(now, settings.logRetention()));

            String snapshotCutoff = cutoff(now, Duration.ofDays(1)).toString().replace('T', ' ');
            call(c, failed, "merge_adjacent_files", "CALL ducklake_merge_adjacent_files('tlake')");
            call(c, failed, "expire_snapshots",
                    "CALL ducklake_expire_snapshots('tlake', older_than => TIMESTAMP '" + snapshotCutoff + "')");
            call(c, failed, "cleanup_old_files", "CALL ducklake_cleanup_old_files('tlake', cleanup_all => true)");
        } catch (SQLException e) {
            log.warn("Telemetry housekeeping could not open a connection: {}", e.getMessage());
            failed.add("connection");
        }

        HousekeepingResult result = new HousekeepingResult(deleted, failed, Duration.ofNanos(System.nanoTime() - start));
        log.info("Telemetry housekeeping finished in {} ms: deleted={} failed={}",
                result.duration().toMillis(), result.rowsDeleted(), result.failedSteps());
        return result;
    }

    private static LocalDateTime cutoff(Instant now, Duration retention) {
        return LocalDateTime.ofInstant(now.minus(retention), ZoneOffset.UTC);
    }

    private static void delete(Connection c, Map<String, Long> deleted, List<String> failed,
                               String step, String sql, LocalDateTime cutoff) {
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setObject(1, cutoff);
            deleted.put(step, (long) ps.executeUpdate());
        } catch (SQLException e) {
            log.warn("Telemetry housekeeping step {} failed: {}", step, e.getMessage());
            failed.add(step);
        }
    }

    private static void call(Connection c, List<String> failed, String step, String sql) {
        try (Statement st = c.createStatement()) {
            st.execute(sql);
        } catch (SQLException e) {
            log.warn("Telemetry housekeeping step {} failed: {}", step, e.getMessage());
            failed.add(step);
        }
    }
}
```

The ParameterizedTest names the table first, so a failure says which retention rule broke.

- [ ] **Step 4: Run the IT and confirm it passes.** Same command as Step 2. Expected: 13 tests pass. If `ducklake_expire_snapshots` rejects the `TIMESTAMP` literal, use `now() - INTERVAL '1 day'`, the form used in `joxette-service/.../CompactionService.java:830`; the session time zone is already UTC.

- [ ] **Step 5: Commit.**
```bash
git add joxette-telemetry/src
git commit -m "Telemetry housekeeping: per-table retention and DuckLake upkeep

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 4: Admin HTTP, metrics, `TelemetryMain` and image

**Files:**
- Create: `joxette-telemetry/src/main/java/com/joxette/telemetry/server/TelemetryMetrics.java`
- Create: `joxette-telemetry/src/main/java/com/joxette/telemetry/server/AdminHttpServer.java`
- Create: `joxette-telemetry/src/main/java/com/joxette/telemetry/server/TelemetryMain.java`
- Test: `joxette-telemetry/src/test/java/com/joxette/telemetry/server/AdminHttpServerTest.java`
- Test: `joxette-telemetry/src/test/java/com/joxette/telemetry/server/TelemetryMainIT.java`

**Interfaces:**
- Consumes: `TelemetryServer`, `Housekeeping`, `HousekeepingResult`, `TelemetrySettings`.
- Produces:
  - `TelemetryMetrics(PrometheusMeterRegistry registry)`, with `void record(HousekeepingResult r)` and `String scrape()`. It registers JVM memory, GC and thread binders.
    - Meters:
      - `telemetry.housekeeping.runs` (counter, tag `outcome`=`success|partial`);
      - `telemetry.housekeeping.rows.deleted` (counter, tag `step`);
      - `telemetry.housekeeping.duration` (timer);
      - `telemetry.housekeeping.last.success` (gauge, epoch seconds; 0 until the first success).
  - `AdminHttpServer.start(int port, BooleanSupplier healthy, Supplier<String> scrape)` returns an `AutoCloseable`, with `int port()`.
    - `GET /health`: 200 `{"status":"UP"}` when `healthy` is true, otherwise 503 `{"status":"DOWN"}`.
    - `GET /metrics`: 200, content type `text/plain; version=0.0.4; charset=utf-8`.
    - Anything else: 404.
  - `TelemetryMain`:
    - `public static void main(String[] args)` reads `System.getenv()`.
    - `static Running start(Map<String,String> env)` returns a `Running implements AutoCloseable`, which exposes `adminPort()`.
    - Closing it stops the housekeeping scheduler, then the admin server, then the telemetry server.

- [ ] **Step 1: Write the failing tests.**

`AdminHttpServerTest.java`:
```java
package com.joxette.telemetry.server;

import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

class AdminHttpServerTest {

    private final HttpClient http = HttpClient.newHttpClient();

    @Test
    void healthReflectsSupplierAndMetricsServesScrape() throws Exception {
        AtomicBoolean healthy = new AtomicBoolean(true);
        try (AdminHttpServer admin = AdminHttpServer.start(0, healthy::get, () -> "telemetry_up 1\n")) {
            assertThat(get(admin, "/health").statusCode()).isEqualTo(200);
            healthy.set(false);
            HttpResponse<String> down = get(admin, "/health");
            assertThat(down.statusCode()).isEqualTo(503);
            assertThat(down.body()).isEqualTo("{\"status\":\"DOWN\"}");

            HttpResponse<String> metrics = get(admin, "/metrics");
            assertThat(metrics.statusCode()).isEqualTo(200);
            assertThat(metrics.headers().firstValue("Content-Type")).contains("text/plain; version=0.0.4; charset=utf-8");
            assertThat(metrics.body()).isEqualTo("telemetry_up 1\n");

            assertThat(get(admin, "/nope").statusCode()).isEqualTo(404);
        }
    }

    @Test
    void housekeepingMetricsAreExposed() {
        TelemetryMetrics metrics = new TelemetryMetrics(
                new io.micrometer.prometheusmetrics.PrometheusMeterRegistry(io.micrometer.prometheusmetrics.PrometheusConfig.DEFAULT));
        metrics.record(new HousekeepingResult(java.util.Map.of("otlp_traces", 3L), java.util.List.of(), java.time.Duration.ofMillis(5)));
        metrics.record(new HousekeepingResult(java.util.Map.of(), java.util.List.of("expire_snapshots"), java.time.Duration.ofMillis(5)));

        assertThat(metrics.scrape())
                .contains("telemetry_housekeeping_runs_total{outcome=\"success\"} 1.0")
                .contains("telemetry_housekeeping_runs_total{outcome=\"partial\"} 1.0")
                .contains("telemetry_housekeeping_rows_deleted_total{step=\"otlp_traces\"} 3.0")
                .contains("telemetry_housekeeping_last_success")
                .contains("jvm_memory_used_bytes");
    }

    private HttpResponse<String> get(AdminHttpServer admin, String path) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + admin.port() + path)).build(),
                HttpResponse.BodyHandlers.ofString());
    }
}
```

`TelemetryMainIT.java`:
```java
package com.joxette.telemetry.server;

import com.joxette.telemetry.server.support.FreePorts;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class TelemetryMainIT {

    @TempDir Path dir;

    @Test
    void startsServesHealthAndMetricsAndRunsHousekeeping() throws Exception {
        int admin = FreePorts.next();
        HttpClient http = HttpClient.newHttpClient();
        try (TelemetryMain.Running running = TelemetryMain.start(Map.of(
                "TELEMETRY_CATALOG_PATH", dir.resolve("telemetry.ducklake").toString(),
                "TELEMETRY_DATA_PATH", dir.resolve("data").toString() + "/",
                "TELEMETRY_OTLP_LISTEN", "otlp:0.0.0.0:" + FreePorts.next(),
                "TELEMETRY_QUACK_LISTEN", "quack:localhost:" + FreePorts.next(),
                "TELEMETRY_ADMIN_PORT", Integer.toString(admin),
                "TELEMETRY_INGEST_TOKEN", "ingest-token-0123456789",
                "TELEMETRY_QUERY_TOKEN", "query-token-0123456789"))) {

            assertThat(http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + admin + "/health")).build(),
                    HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(200);

            // The first housekeeping run happens at startup (initial delay 0).
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                    assertThat(http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + admin + "/metrics")).build(),
                            HttpResponse.BodyHandlers.ofString()).body())
                            .contains("telemetry_housekeeping_runs_total{outcome=\"success\"} 1.0"));
        }
    }
}
```

- [ ] **Step 2: Run them and confirm they fail.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-telemetry verify -Dtest=AdminHttpServerTest -Dit.test=TelemetryMainIT`
Expected: compilation failure.

- [ ] **Step 3: Implement.**

`TelemetryMetrics.java`:
```java
package com.joxette.telemetry.server;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.binder.jvm.JvmGcMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmMemoryMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmThreadMetrics;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;

import java.time.Instant;
import java.util.concurrent.atomic.AtomicLong;

/** Self-observation for the telemetry process: Prometheus only, never OTLP into its own receiver. */
public final class TelemetryMetrics {

    private final PrometheusMeterRegistry registry;
    private final Timer duration;
    // Held strongly: Micrometer gauges keep only a weak reference to their state object.
    private final AtomicLong lastSuccessEpochSeconds = new AtomicLong();

    public TelemetryMetrics(PrometheusMeterRegistry registry) {
        this.registry = registry;
        new JvmMemoryMetrics().bindTo(registry);
        new JvmGcMetrics().bindTo(registry);
        new JvmThreadMetrics().bindTo(registry);
        this.duration = Timer.builder("telemetry.housekeeping.duration").register(registry);
        Gauge.builder("telemetry.housekeeping.last.success", lastSuccessEpochSeconds, AtomicLong::get)
                .description("Epoch seconds of the last fully successful housekeeping run; 0 before the first")
                .register(registry);
    }

    public void record(HousekeepingResult r) {
        duration.record(r.duration());
        Counter.builder("telemetry.housekeeping.runs").tag("outcome", r.succeeded() ? "success" : "partial")
                .register(registry).increment();
        r.rowsDeleted().forEach((step, rows) ->
                Counter.builder("telemetry.housekeeping.rows.deleted").tag("step", step).register(registry).increment(rows));
        if (r.succeeded()) lastSuccessEpochSeconds.set(Instant.now().getEpochSecond());
    }

    public String scrape() {
        return registry.scrape();
    }
}
```

Check the package of `PrometheusMeterRegistry` for the Boot-managed Micrometer version: `io.micrometer.prometheusmetrics` in Micrometer 1.13+, `io.micrometer.prometheus` before that. Adjust the imports in both the class and the test to match.

`AdminHttpServer.java`:
```java
package com.joxette.telemetry.server;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executors;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/** Minimal admin endpoint: {@code /health} for probes and {@code /metrics} for Prometheus. */
public final class AdminHttpServer implements AutoCloseable {

    private final HttpServer server;

    private AdminHttpServer(HttpServer server) {
        this.server = server;
    }

    public static AdminHttpServer start(int port, BooleanSupplier healthy, Supplier<String> scrape) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        server.createContext("/", ex -> {
            try (ex) {
                switch (ex.getRequestURI().getPath()) {
                    case "/health" -> {
                        boolean up = healthy.getAsBoolean();
                        respond(ex, up ? 200 : 503, "application/json", up ? "{\"status\":\"UP\"}" : "{\"status\":\"DOWN\"}");
                    }
                    case "/metrics" -> respond(ex, 200, "text/plain; version=0.0.4; charset=utf-8", scrape.get());
                    default -> respond(ex, 404, "text/plain; charset=utf-8", "not found");
                }
            }
        });
        server.start();
        return new AdminHttpServer(server);
    }

    public int port() {
        return server.getAddress().getPort();
    }

    private static void respond(HttpExchange ex, int status, String type, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", type);
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = ex.getResponseBody()) {
            out.write(bytes);
        }
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
```

`TelemetryMain.java`:
```java
package com.joxette.telemetry.server;

import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public final class TelemetryMain {

    private static final Logger log = LoggerFactory.getLogger(TelemetryMain.class);

    private TelemetryMain() {}

    public static void main(String[] args) throws Exception {
        Running running = start(System.getenv());
        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutting down telemetry server");
            running.close();
            stopped.countDown();
        }, "telemetry-shutdown"));
        stopped.await();
    }

    static Running start(Map<String, String> env) throws Exception {
        TelemetrySettings settings = TelemetrySettings.fromEnv(env);
        TelemetryServer server = TelemetryServer.start(settings);
        TelemetryMetrics metrics = new TelemetryMetrics(new PrometheusMeterRegistry(PrometheusConfig.DEFAULT));
        AdminHttpServer admin;
        try {
            admin = AdminHttpServer.start(settings.adminPort(), server::isRunning, metrics::scrape);
        } catch (Exception e) {
            server.close();
            throw e;
        }
        Housekeeping housekeeping = new Housekeeping(server, settings);
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(
                Thread.ofVirtual().name("telemetry-housekeeping").factory());
        long periodMinutes = settings.housekeepingInterval().toMinutes();
        scheduler.scheduleWithFixedDelay(() -> {
            try {
                metrics.record(housekeeping.run(Instant.now()));
            } catch (RuntimeException e) {
                log.warn("Telemetry housekeeping run failed", e);
            }
        }, 0, periodMinutes, TimeUnit.MINUTES);
        return new Running(server, admin, scheduler);
    }

    public static final class Running implements AutoCloseable {
        private final TelemetryServer server;
        private final AdminHttpServer admin;
        private final ScheduledExecutorService scheduler;

        Running(TelemetryServer server, AdminHttpServer admin, ScheduledExecutorService scheduler) {
            this.server = server;
            this.admin = admin;
            this.scheduler = scheduler;
        }

        public int adminPort() {
            return admin.port();
        }

        @Override
        public void close() {
            scheduler.shutdownNow();
            try {
                scheduler.awaitTermination(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            admin.close();
            server.close();
        }
    }
}
```

- [ ] **Step 4: Run the tests and confirm they pass.** Same command as Step 2. Expected: 2 unit tests and 1 IT pass.

- [ ] **Step 5: Verify that packaging works.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-telemetry -DskipTests package && unzip -p joxette-telemetry/target/joxette-telemetry-0.1.0-SNAPSHOT.jar META-INF/MANIFEST.MF | grep Start-Class`
Expected: `Start-Class: com.joxette.telemetry.server.TelemetryMain`.

- [ ] **Step 6: Commit.**
```bash
git add joxette-telemetry/src
git commit -m "Telemetry main: admin /health and Prometheus /metrics, scheduled housekeeping

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 5: OTel Collector config, validation and end-to-end through the Collector

**Files:**
- Create: `deploy/otel-collector/collector.yaml`
- Test: `joxette-telemetry/src/test/java/com/joxette/telemetry/server/CollectorConfigIT.java`

**Interfaces:**
- Consumes: `TelemetryServer`, `TelemetrySettings`, `TelemetryClient`, `FreePorts`.
- Produces:
  - Environment variables the Collector config reads:
    - `TELEMETRY_OTLP_ENDPOINT` (e.g. `http://joxette-telemetry:4318`)
    - `TELEMETRY_INGEST_TOKEN`
    - `OTELCOL_STORAGE_DIR` (default `/var/lib/otelcol/storage`)
  - Receiver ports: `4318` (HTTP) and `4317` (gRPC).
  - Health check extension on `13133`.

- [ ] **Step 1: Write `deploy/otel-collector/collector.yaml`.**

```yaml
# OTel Collector for Joxette: tail-samples traces, passes metrics through, filters logs,
# and forwards everything to joxette-telemetry over OTLP/HTTP with a persistent queue.
# Spec: docs/superpowers/specs/2026-12-03-otel-telemetry-design.md ("Collector").
# Single replica only: tail sampling needs every span of a trace on one Collector.

extensions:
  health_check:
    endpoint: 0.0.0.0:13133
  file_storage:
    directory: ${env:OTELCOL_STORAGE_DIR:-/var/lib/otelcol/storage}
    create_directory: true

receivers:
  otlp:
    protocols:
      http:
        endpoint: 0.0.0.0:4318
      grpc:
        endpoint: 0.0.0.0:4317

processors:
  memory_limiter:
    check_interval: 1s
    limit_percentage: 80
    spike_limit_percentage: 20
  batch:
    send_batch_size: 2048
    timeout: 2s
  tail_sampling:
    decision_wait: 10s
    num_traces: 50000
    policies:
      - name: maintenance
        type: string_attribute
        string_attribute:
          key: joxette.maintenance
          values: ["true"]
      - name: errors
        type: status_code
        status_code:
          status_codes: [ERROR]
      - name: slow
        type: latency
        latency:
          threshold_ms: 2000
      - name: baseline
        type: probabilistic
        probabilistic:
          sampling_percentage: 5
  filter/logs:
    error_mode: ignore
    logs:
      log_record:
        # Drop below-WARN records that carry no trace context (routine poll-loop chatter).
        - 'severity_number < SEVERITY_NUMBER_WARN and trace_id == TraceID(0x00000000000000000000000000000000)'

exporters:
  otlphttp/telemetry:
    endpoint: ${env:TELEMETRY_OTLP_ENDPOINT}
    headers:
      Authorization: "Bearer ${env:TELEMETRY_INGEST_TOKEN}"
    sending_queue:
      enabled: true
      storage: file_storage
      queue_size: 5000
    retry_on_failure:
      enabled: true
      initial_interval: 5s
      max_interval: 30s
      max_elapsed_time: 0s

service:
  extensions: [health_check, file_storage]
  telemetry:
    logs:
      level: info
  pipelines:
    traces:
      receivers: [otlp]
      processors: [memory_limiter, tail_sampling, batch]
      exporters: [otlphttp/telemetry]
    metrics:
      receivers: [otlp]
      processors: [memory_limiter, batch]
      exporters: [otlphttp/telemetry]
    logs:
      receivers: [otlp]
      processors: [memory_limiter, filter/logs, batch]
      exporters: [otlphttp/telemetry]
```

`queue_size: 5000` counts batches (the default `requests` sizer). With batches of up to about 400 KB, that bounds the on-disk queue near the spec's 2 GiB.

- [ ] **Step 2: Write the failing IT** `CollectorConfigIT.java`. One test validates the config. The other runs Joxette-like OTLP traffic through the real Collector into an in-JVM `TelemetryServer`.

```java
package com.joxette.telemetry.server;

import com.joxette.telemetry.server.support.FreePorts;
import com.joxette.telemetry.server.support.TelemetryClient;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.logs.Severity;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.context.Scope;
import io.opentelemetry.exporter.otlp.http.logs.OtlpHttpLogRecordExporter;
import io.opentelemetry.exporter.otlp.http.trace.OtlpHttpSpanExporter;
import io.opentelemetry.sdk.logs.SdkLoggerProvider;
import io.opentelemetry.sdk.logs.export.SimpleLogRecordProcessor;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.Testcontainers;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.startupcheck.OneShotStartupCheckStrategy;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class CollectorConfigIT {

    static final DockerImageName COLLECTOR = DockerImageName.parse("otel/opentelemetry-collector-contrib:0.165.0");
    static final Path CONFIG = Path.of("../deploy/otel-collector/collector.yaml");
    static final String INGEST = "ingest-token-0123456789";
    static final String QUERY = "query-token-0123456789";

    @TempDir Path dir;

    @Test
    void configValidates() {
        try (GenericContainer<?> col = new GenericContainer<>(COLLECTOR)
                .withCopyFileToContainer(MountableFile.forHostPath(CONFIG), "/etc/otelcol/config.yaml")
                .withEnv("TELEMETRY_OTLP_ENDPOINT", "http://telemetry:4318")
                .withEnv("TELEMETRY_INGEST_TOKEN", INGEST)
                .withEnv("OTELCOL_STORAGE_DIR", "/tmp/otelcol")
                .withCommand("validate", "--config=/etc/otelcol/config.yaml")
                .withStartupCheckStrategy(new OneShotStartupCheckStrategy().withTimeout(Duration.ofSeconds(60)))) {
            col.start();   // OneShotStartupCheckStrategy fails the start if the exit code is non-zero
        }
    }

    @Test
    void tracesAndLogsFlowThroughTheCollectorWithSamplingAndFiltering() throws Exception {
        int otlpPort = FreePorts.next();
        int quackPort = FreePorts.next();
        Testcontainers.exposeHostPorts(otlpPort);
        try (TelemetryServer server = TelemetryServer.start(TelemetrySettings.fromEnv(Map.of(
                "TELEMETRY_CATALOG_PATH", dir.resolve("telemetry.ducklake").toString(),
                "TELEMETRY_DATA_PATH", dir.resolve("data").toString() + "/",
                // The Collector reaches the host through Testcontainers' port forwarder, so bind all interfaces.
                "TELEMETRY_OTLP_LISTEN", "otlp:0.0.0.0:" + otlpPort,
                "TELEMETRY_QUACK_LISTEN", "quack:localhost:" + quackPort,
                "TELEMETRY_INGEST_TOKEN", INGEST,
                "TELEMETRY_QUERY_TOKEN", QUERY)));
             GenericContainer<?> col = new GenericContainer<>(COLLECTOR)
                     .withCopyFileToContainer(MountableFile.forHostPath(CONFIG), "/etc/otelcol/config.yaml")
                     .withEnv("TELEMETRY_OTLP_ENDPOINT", "http://host.testcontainers.internal:" + otlpPort)
                     .withEnv("TELEMETRY_INGEST_TOKEN", INGEST)
                     .withEnv("OTELCOL_STORAGE_DIR", "/tmp/otelcol")
                     .withCommand("--config=/etc/otelcol/config.yaml")
                     .withExposedPorts(4318, 13133)
                     .waitingFor(Wait.forHttp("/").forPort(13133).forStatusCode(200))) {
            col.start();
            String collector = "http://" + col.getHost() + ":" + col.getMappedPort(4318);

            Resource resource = Resource.create(Attributes.of(AttributeKey.stringKey("service.name"), "joxette"));
            SdkTracerProvider tracer = SdkTracerProvider.builder().setResource(resource)
                    .addSpanProcessor(SimpleSpanProcessor.create(OtlpHttpSpanExporter.builder()
                            .setEndpoint(collector + "/v1/traces").build()))
                    .build();
            SdkLoggerProvider logs = SdkLoggerProvider.builder().setResource(resource)
                    .addLogRecordProcessor(SimpleLogRecordProcessor.create(OtlpHttpLogRecordExporter.builder()
                            .setEndpoint(collector + "/v1/logs").build()))
                    .build();

            Span maintenance = tracer.get("it").spanBuilder("joxette.compaction")
                    .setAttribute("joxette.maintenance", "true").startSpan();
            String maintenanceTrace = maintenance.getSpanContext().getTraceId();
            maintenance.end();

            Span failed = tracer.get("it").spanBuilder("joxette.write").startSpan();
            failed.setStatus(StatusCode.ERROR);
            String errorTrace = failed.getSpanContext().getTraceId();
            String tracedInfoTrace;
            try (Scope ignored = failed.makeCurrent()) {
                tracedInfoTrace = errorTrace;
                logs.get("it").logRecordBuilder().setSeverity(Severity.INFO).setBody("traced-info").emit();
            }
            failed.end();

            logs.get("it").logRecordBuilder().setSeverity(Severity.INFO).setBody("untraced-info").emit();
            logs.get("it").logRecordBuilder().setSeverity(Severity.WARN).setBody("untraced-warn").emit();

            tracer.forceFlush().join(10, TimeUnit.SECONDS);
            logs.forceFlush().join(10, TimeUnit.SECONDS);

            try (TelemetryClient client = TelemetryClient.open("localhost:" + quackPort, QUERY)) {
                // tail_sampling decision_wait is 10s, then batch + seal (5s).
                await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofSeconds(2)).untilAsserted(() -> {
                    server.flush();
                    assertThat(client.strings("SELECT trace_id FROM tel.tlake.main.otlp_traces"))
                            .contains(maintenanceTrace, errorTrace);
                    assertThat(client.strings("SELECT body FROM tel.tlake.main.otlp_logs"))
                            .contains("traced-info", "untraced-warn")
                            .doesNotContain("untraced-info");
                });
                assertThat(client.strings("SELECT trace_id FROM tel.tlake.main.otlp_logs WHERE body = 'traced-info'"))
                        .containsExactly(tracedInfoTrace);
            } finally {
                tracer.shutdown().join(10, TimeUnit.SECONDS);
                logs.shutdown().join(10, TimeUnit.SECONDS);
            }
        }
    }
}
```

The Collector reaches the in-JVM server through Testcontainers' host port forwarding. If the forwarder can't connect to a `0.0.0.0`-bound listener, try `otlp:localhost:<port>` (which binds `[::1]`) instead, and record which form worked in the report. The `CONFIG` path is relative to the module directory, which is Maven's working directory for tests.

- [ ] **Step 3: Run the IT.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-telemetry verify -Dit.test=CollectorConfigIT -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false`
Expected: 2 tests pass. If `configValidates` fails, the container log has the exact config error. Fix `collector.yaml` (not the test), keeping the spec's semantics: the pipelines, the four sampling policies, the WARN-or-traced log filter, the file-backed queue and retries. Record any key that had to change in the report.

- [ ] **Step 4: Commit.**
```bash
git add deploy/otel-collector/collector.yaml joxette-telemetry/src/test
git commit -m "OTel Collector config: tail sampling, log filter, persistent queue to joxette-telemetry

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 6: Joxette logs pipeline and rate-limited exporter errors

**Files:**
- Modify: `joxette-service/pom.xml` (add the appender dependency)
- Create: `joxette-service/src/main/resources/logback-spring.xml`
- Create: `joxette-service/src/main/java/com/joxette/telemetry/OtelLogAppenderInstaller.java`
- Create: `joxette-service/src/main/java/com/joxette/telemetry/RateLimitedLoggerTurboFilter.java`
- Modify: `joxette-service/src/main/resources/application.yml` (logs export properties, `joxette.telemetry.otlp.logs.enabled`)
- Test: `joxette-service/src/test/java/com/joxette/telemetry/OtelLogAppenderInstallerTest.java`
- Test: `joxette-service/src/test/java/com/joxette/telemetry/RateLimitedLoggerTurboFilterTest.java`

**Interfaces:**
- Consumes: the Boot-managed `OpenTelemetry` bean (from `spring-boot-starter-opentelemetry`).
- Produces:
  - `OtelLogAppenderInstaller`: a Spring `@Component` that is active only when `joxette.telemetry.otlp.logs.enabled=true` (`@ConditionalOnProperty`). On `ApplicationReadyEvent` it calls `OpenTelemetryAppender.install(openTelemetry)`.
  - `RateLimitedLoggerTurboFilter extends ch.qos.logback.classic.turbo.TurboFilter`. It has a configurable `loggerPrefix` (default `io.opentelemetry.exporter`) and `interval` (default `PT1M`), and lets at most one event per logger name per interval through at WARN or above.
    - Events below WARN from those loggers are denied.
    - Events from all other loggers are neutral.
    - It has a package-private constructor that takes a `java.time.Clock`, for tests.

- [ ] **Step 1: Add the dependency** to `joxette-service/pom.xml`, next to the other OpenTelemetry entries:

```xml
        <dependency>
            <groupId>io.opentelemetry.instrumentation</groupId>
            <artifactId>opentelemetry-logback-appender-1.0</artifactId>
            <version>2.33.1-alpha</version>
        </dependency>
```

- [ ] **Step 2: Write the failing tests.**

`RateLimitedLoggerTurboFilterTest.java`:
```java
package com.joxette.telemetry;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.core.spi.FilterReply;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class RateLimitedLoggerTurboFilterTest {

    private final AtomicReference<Instant> now = new AtomicReference<>(Instant.parse("2026-12-04T00:00:00Z"));
    private final Clock clock = new Clock() {
        @Override public ZoneOffset getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(java.time.ZoneId zone) { return this; }
        @Override public Instant instant() { return now.get(); }
    };
    private final LoggerContext ctx = new LoggerContext();
    private final RateLimitedLoggerTurboFilter filter = new RateLimitedLoggerTurboFilter(clock);

    private FilterReply decide(String logger, Level level) {
        Logger l = ctx.getLogger(logger);
        return filter.decide(null, l, level, "msg", null, null);
    }

    @Test
    void oneWarnPerLoggerPerMinute() {
        filter.start();
        String exporter = "io.opentelemetry.exporter.internal.http.HttpExporter";
        assertThat(decide(exporter, Level.ERROR)).isEqualTo(FilterReply.NEUTRAL);
        assertThat(decide(exporter, Level.ERROR)).isEqualTo(FilterReply.DENY);
        assertThat(decide("io.opentelemetry.exporter.other.Thing", Level.WARN)).isEqualTo(FilterReply.NEUTRAL);
        now.set(now.get().plus(Duration.ofSeconds(61)));
        assertThat(decide(exporter, Level.ERROR)).isEqualTo(FilterReply.NEUTRAL);
    }

    @ParameterizedTest
    @CsvSource({
            "io.opentelemetry.exporter.internal.http.HttpExporter, INFO,  DENY",
            "com.joxette.recording.TopicRecorder,                  ERROR, NEUTRAL",
            "com.joxette.recording.TopicRecorder,                  INFO,  NEUTRAL",
    })
    void onlyExporterLoggersAreAffected(String logger, String level, FilterReply expected) {
        filter.start();
        assertThat(decide(logger, Level.toLevel(level))).isEqualTo(expected);
        assertThat(decide(logger, Level.toLevel(level))).isEqualTo(expected);
    }
}
```

The second assertion in `onlyExporterLoggersAreAffected` checks that unaffected loggers are never rate-limited. The exporter-INFO case is DENY on both calls.

`OtelLogAppenderInstallerTest.java`:
```java
package com.joxette.telemetry;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Scope;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.logs.SdkLoggerProvider;
import io.opentelemetry.sdk.logs.data.LogRecordData;
import io.opentelemetry.sdk.logs.export.SimpleLogRecordProcessor;
import io.opentelemetry.sdk.testing.exporter.InMemoryLogRecordExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import ch.qos.logback.classic.LoggerContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.context.PropertyPlaceholderAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class OtelLogAppenderInstallerTest {

    private final InMemoryLogRecordExporter logs = InMemoryLogRecordExporter.create();

    @AfterEach
    void detachAppender() {
        // The installer attaches to the JVM-global root logger; don't leak it into other tests.
        LoggerContext ctx = (LoggerContext) LoggerFactory.getILoggerFactory();
        ctx.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME).detachAppender(OtelLogAppenderInstaller.APPENDER_NAME);
    }

    @Configuration
    static class Otel {
        final InMemoryLogRecordExporter exporter;
        Otel(InMemoryLogRecordExporter exporter) { this.exporter = exporter; }
        @Bean OpenTelemetry openTelemetry() {
            return OpenTelemetrySdk.builder()
                    .setTracerProvider(SdkTracerProvider.builder().build())
                    .setLoggerProvider(SdkLoggerProvider.builder()
                            .addLogRecordProcessor(SimpleLogRecordProcessor.create(exporter)).build())
                    .build();
        }
    }

    private ApplicationContextRunner runner() {
        return new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(PropertyPlaceholderAutoConfiguration.class))
                .withBean(InMemoryLogRecordExporter.class, () -> logs)
                .withUserConfiguration(Otel.class, OtelLogAppenderInstaller.class);
    }

    @Test
    void disabledByDefault() {
        runner().run(ctx -> assertThat(ctx).doesNotHaveBean(OtelLogAppenderInstaller.class));
    }

    @Test
    void whenEnabledLogsCarryTheCurrentTraceId() {
        runner().withPropertyValues("joxette.telemetry.otlp.logs.enabled=true").run(ctx -> {
            ctx.getBean(OtelLogAppenderInstaller.class).install();
            OpenTelemetry otel = ctx.getBean(OpenTelemetry.class);
            Span span = otel.getTracer("t").spanBuilder("joxette.write").startSpan();
            try (Scope ignored = span.makeCurrent()) {
                LoggerFactory.getLogger("com.joxette.it").warn("inside-span");
            } finally {
                span.end();
            }
            await().untilAsserted(() -> assertThat(logs.getFinishedLogRecordItems())
                    .filteredOn(r -> "inside-span".equals(r.getBodyValue().asString()))
                    .singleElement()
                    .extracting(r -> r.getSpanContext().getTraceId())
                    .isEqualTo(span.getSpanContext().getTraceId()));
        });
    }
}
```

The installer attaches the `OpenTelemetryAppender` to the root logger itself, rather than declaring it in `logback-spring.xml`. The app and the test then take the same code path, and with the flag off nothing is attached. The test calls `install()` directly instead of publishing `ApplicationReadyEvent`.

- [ ] **Step 3: Run them and confirm they fail.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service test -Dtest='OtelLogAppenderInstallerTest,RateLimitedLoggerTurboFilterTest'`
Expected: compilation failure.

- [ ] **Step 4: Implement.**

`RateLimitedLoggerTurboFilter.java`:
```java
package com.joxette.telemetry;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.turbo.TurboFilter;
import ch.qos.logback.core.spi.FilterReply;
import org.slf4j.Marker;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Limits the OTel SDK exporters' own failure logging to one WARN+ line per logger per
 * interval, so a down Collector does not flood the console every export cycle.
 * Below-WARN exporter chatter is dropped. All other loggers are untouched.
 */
public class RateLimitedLoggerTurboFilter extends TurboFilter {

    private final Clock clock;
    private final ConcurrentMap<String, Instant> lastLogged = new ConcurrentHashMap<>();
    private String loggerPrefix = "io.opentelemetry.exporter";
    private Duration interval = Duration.ofMinutes(1);

    public RateLimitedLoggerTurboFilter() {
        this(Clock.systemUTC());
    }

    RateLimitedLoggerTurboFilter(Clock clock) {
        this.clock = clock;
    }

    public void setLoggerPrefix(String loggerPrefix) { this.loggerPrefix = loggerPrefix; }

    public void setInterval(String iso8601) { this.interval = Duration.parse(iso8601); }

    @Override
    public FilterReply decide(Marker marker, Logger logger, Level level, String format, Object[] params, Throwable t) {
        if (logger == null || !logger.getName().startsWith(loggerPrefix)) return FilterReply.NEUTRAL;
        if (!level.isGreaterOrEqual(Level.WARN)) return FilterReply.DENY;
        Instant now = clock.instant();
        boolean[] allowed = {false};
        lastLogged.compute(logger.getName(), (k, prev) -> {
            if (prev == null || !now.isBefore(prev.plus(interval))) {
                allowed[0] = true;
                return now;
            }
            return prev;
        });
        return allowed[0] ? FilterReply.NEUTRAL : FilterReply.DENY;
    }
}
```

`OtelLogAppenderInstaller.java`:
```java
package com.joxette.telemetry;

import ch.qos.logback.classic.LoggerContext;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.instrumentation.logback.appender.v1_0.OpenTelemetryAppender;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

/**
 * Optional logs pipeline (spec: "Optional logs pipeline (sub-project 2)"). When
 * {@code joxette.telemetry.otlp.logs.enabled=true}, attaches an {@link OpenTelemetryAppender}
 * to the root logger (alongside the console appender) and binds it to Boot's
 * {@link OpenTelemetry}, so each record carries the trace/span id of the open
 * observation. Records from {@code io.opentelemetry.*} loggers are not exported, to
 * avoid an export-failure feedback loop.
 */
@Component
@ConditionalOnProperty(name = "joxette.telemetry.otlp.logs.enabled", havingValue = "true")
public class OtelLogAppenderInstaller {

    static final String APPENDER_NAME = "OTEL";
    private static final Logger log = LoggerFactory.getLogger(OtelLogAppenderInstaller.class);

    private final OpenTelemetry openTelemetry;

    public OtelLogAppenderInstaller(OpenTelemetry openTelemetry) {
        this.openTelemetry = openTelemetry;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void install() {
        LoggerContext ctx = (LoggerContext) LoggerFactory.getILoggerFactory();
        ch.qos.logback.classic.Logger root = ctx.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        if (root.getAppender(APPENDER_NAME) == null) {
            OpenTelemetryAppender appender = new OpenTelemetryAppender();
            appender.setName(APPENDER_NAME);
            appender.setContext(ctx);
            appender.addFilter(new ch.qos.logback.core.filter.Filter<>() {
                @Override
                public ch.qos.logback.core.spi.FilterReply decide(ch.qos.logback.classic.spi.ILoggingEvent e) {
                    return e.getLoggerName().startsWith("io.opentelemetry")
                            ? ch.qos.logback.core.spi.FilterReply.DENY
                            : ch.qos.logback.core.spi.FilterReply.NEUTRAL;
                }
            });
            appender.start();
            root.addAppender(appender);
        }
        OpenTelemetryAppender.install(openTelemetry);
        log.info("OTLP log export enabled");
    }
}
```

`logback-spring.xml`. It keeps Boot's default console output and adds the turbo filter:
```xml
<configuration>
    <include resource="org/springframework/boot/logging/logback/defaults.xml"/>
    <include resource="org/springframework/boot/logging/logback/console-appender.xml"/>

    <!-- OTel exporter failures (e.g. Collector down): at most one line per logger per minute. -->
    <turboFilter class="com.joxette.telemetry.RateLimitedLoggerTurboFilter"/>

    <root level="INFO">
        <appender-ref ref="CONSOLE"/>
    </root>
</configuration>
```

Before writing this file, check `application.yml` and `application-local.yml` for `logging.file.*`. If either configures a file appender, also include `file-appender.xml` and reference `FILE` in the root logger, so existing behaviour is preserved.

The OTel SDK logs through `java.util.logging`. Check that Boot routes JUL into SLF4J; Boot's `LogbackLoggingSystem` installs `SLF4JBridgeHandler` when `jul-to-slf4j` is on the classpath. Verify with `mvn -pl joxette-service dependency:tree | grep jul-to-slf4j`. If it isn't routed, the turbo filter can't see exporter logs. In that case, set the JUL level for `io.opentelemetry.exporter` and note it in the report.

`application.yml`:
- Under `management:`, add logs export, next to the tracing and metrics export blocks:
```yaml
  logging:
    export:
      otlp:
        enabled: ${joxette.telemetry.otlp.logs.enabled:false}
```
- Under `management.opentelemetry:`, add a sibling of `tracing:`:
```yaml
    logging:
      export:
        otlp:
          endpoint: ${joxette.telemetry.otlp.endpoint:http://localhost:4318}/v1/logs
```
- Under `joxette.telemetry.otlp:`, add:
```yaml
      logs:
        enabled: false
```

- [ ] **Step 5: Run the tests and confirm they pass.** Same command as Step 3. Expected: all pass.

- [ ] **Step 6: Run the service's full unit suite**, because logging config changes affect every test.
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service test`
Expected: BUILD SUCCESS.

- [ ] **Step 7: Commit.**
```bash
git add joxette-service/pom.xml joxette-service/src/main/resources/logback-spring.xml joxette-service/src/main/resources/application.yml joxette-service/src/main/java/com/joxette/telemetry joxette-service/src/test/java/com/joxette/telemetry
git commit -m "Optional OTLP logs pipeline and rate-limited OTel exporter errors

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 7: docker-compose wiring and docs

**Files:**
- Modify: `docker-compose.yml` (telemetry bucket in `rustfs-init`; services `joxette-telemetry` and `otel-collector`; volumes)
- Modify: `docker-compose.app.yml` (Joxette env: OTLP on, pointing at the Collector)
- Create: `docs/telemetry.md`
- Modify: `CLAUDE.md` (Telemetry section)

**Interfaces:**
- Consumes:
  - the image `joxette-telemetry:0.1.0-SNAPSHOT` (built with `mvn -pl joxette-telemetry spring-boot:build-image`);
  - `deploy/otel-collector/collector.yaml`;
  - the env var names from Tasks 1 and 5.

- [ ] **Step 1: Extend `rustfs-init`** in `docker-compose.yml` so it also creates the telemetry bucket. Replace its `entrypoint` with:
```yaml
    entrypoint: >
      /bin/sh -c "
        aws --endpoint-url http://rustfs:9000 s3 mb s3://joxette-data --region us-east-1 2>/dev/null || true;
        aws --endpoint-url http://rustfs:9000 s3 mb s3://joxette-telemetry --region us-east-1 2>/dev/null || true;
        echo 'Buckets joxette-data and joxette-telemetry ready.'
      "
```

- [ ] **Step 2: Add the two services** to `docker-compose.yml`, before `volumes:`.

```yaml
  # Telemetry store: OTLP receiver + Quack read server over its own DuckLake.
  # Build: mvn -pl joxette-telemetry spring-boot:build-image
  joxette-telemetry:
    image: ${JOXETTE_TELEMETRY_IMAGE:-joxette-telemetry:0.1.0-SNAPSHOT}
    container_name: joxette-telemetry
    profiles: ["telemetry"]
    ports:
      - "9494:9494"   # Quack (reads) — Joxette's TelemetryQueryClient, or a local duckdb
      - "9464:9464"   # /health and Prometheus /metrics
    environment:
      TELEMETRY_CATALOG_PATH: /data/telemetry.ducklake
      TELEMETRY_DATA_PATH: s3://joxette-telemetry/lake/
      TELEMETRY_S3_ENDPOINT: http://rustfs:9000
      TELEMETRY_S3_ACCESS_KEY: joxettedev
      TELEMETRY_S3_SECRET_KEY: joxettedev123
      TELEMETRY_INGEST_TOKEN: ${TELEMETRY_INGEST_TOKEN:-local-ingest-token-0001}
      TELEMETRY_QUERY_TOKEN: ${TELEMETRY_QUERY_TOKEN:-local-query-token-00001}
      TELEMETRY_EXTENSION_DIRECTORY: /data/duckdb-extensions
    depends_on:
      rustfs:
        condition: service_healthy
      rustfs-init:
        condition: service_completed_successfully
    healthcheck:
      test: ["CMD-SHELL", "curl -sf http://localhost:9464/health || exit 1"]
      interval: 10s
      timeout: 5s
      retries: 12
      start_period: 30s
    volumes:
      - telemetry-data:/data

  otel-collector:
    image: otel/opentelemetry-collector-contrib:0.165.0
    container_name: joxette-otel-collector
    profiles: ["telemetry"]
    command: ["--config=/etc/otelcol/config.yaml"]
    ports:
      - "4318:4318"   # OTLP/HTTP from Joxette
      - "4317:4317"   # OTLP/gRPC
    environment:
      TELEMETRY_OTLP_ENDPOINT: http://joxette-telemetry:4318
      TELEMETRY_INGEST_TOKEN: ${TELEMETRY_INGEST_TOKEN:-local-ingest-token-0001}
      OTELCOL_STORAGE_DIR: /var/lib/otelcol/storage
    depends_on:
      joxette-telemetry:
        condition: service_healthy
    volumes:
      - ./deploy/otel-collector/collector.yaml:/etc/otelcol/config.yaml:ro
      - otelcol-storage:/var/lib/otelcol/storage
```

Add `telemetry-data:` and `otelcol-storage:` under `volumes:`.

The `telemetry` profile keeps a plain `docker compose up` exactly as it is today. To run with telemetry: `docker compose --profile telemetry up`.

Check whether the Paketo image has `curl` (the Joxette compose healthcheck assumes it does). If it doesn't, swap the healthcheck for a TCP probe on 9464 using `bash -c '</dev/tcp/localhost/9464'`.

The `otel/opentelemetry-collector-contrib` image is distroless and has no `user` override. Named volumes are created root-owned, so if the Collector can't write to `/var/lib/otelcol/storage`, add `user: "0:0"` to the `otel-collector` service and say so in the report.

- [ ] **Step 3: Point Joxette at the Collector** in `docker-compose.app.yml`. Under `joxette.environment`, add:
```yaml
      JOXETTE_TELEMETRY_OTLP_ENABLED: ${JOXETTE_TELEMETRY_OTLP_ENABLED:-false}
      JOXETTE_TELEMETRY_OTLP_ENDPOINT: http://otel-collector:4318
      JOXETTE_TELEMETRY_OTLP_LOGS_ENABLED: ${JOXETTE_TELEMETRY_OTLP_LOGS_ENABLED:-false}
```
Also add a usage comment at the top of the file:
```
#   With telemetry: JOXETTE_TELEMETRY_OTLP_ENABLED=true docker compose -f docker-compose.app.yml --profile telemetry up
```

- [ ] **Step 4: Validate the compose files.**
Run: `docker compose config -q && docker compose --profile telemetry config -q && docker compose -f docker-compose.app.yml --profile telemetry config -q && echo OK`
Expected: `OK`.

- [ ] **Step 5: Write `docs/telemetry.md`.** It's the operator-facing runbook, and should cover:
  1. What runs where: Joxette → Collector (:4318) → joxette-telemetry (:4318 ingest, :9494 Quack, :9464 admin) → DuckLake (catalog file plus `s3://…/lake/`).
  2. Local run commands: the two compose invocations from Steps 2–3, plus `mvn -pl joxette-telemetry spring-boot:build-image`.
  3. The env var table for joxette-telemetry, with every `TELEMETRY_*` key from Task 1, its default, and whether it's required.
  4. How to query from a local `duckdb`. Per the user's DuckDB CLI rule, write the SQL to a file:
     ```sql
     INSTALL quack; LOAD quack;
     ATTACH 'quack:localhost:9494' AS tel (TOKEN 'local-query-token-00001');
     SELECT name, count(*) FROM tel.tlake.main.otlp_traces GROUP BY ALL ORDER BY 2 DESC;
     ```
     Run it with `duckdb -f query.sql`.
  5. Retention defaults and housekeeping steps.
  6. Collector sampling policies and the logs filter, linking to `deploy/otel-collector/collector.yaml`.
  7. Known limits:
     - up to about 5 s of acknowledged data is lost if the receiver is killed with `kill -9`;
     - the Quack token is an admin credential;
     - the Collector must be a single replica.

- [ ] **Step 6: Update `CLAUDE.md`.** In `### Telemetry (OpenTelemetry)`, add one bullet after the "Design:" bullet:
```
- **Pipeline (sub-project 2):** `joxette-telemetry` (plain-Java module: `otlp_serve` + `quack_serve` over its own DuckLake `tlake`, hourly retention 30d spans / 90d metrics / 365d maintenance spans / 14d logs) behind the OTel Collector (`deploy/otel-collector/collector.yaml`: tail sampling, WARN-or-traced log filter, file-backed queue). Local: `docker compose --profile telemetry up`; runbook `docs/telemetry.md`. Optional logs export: `joxette.telemetry.otlp.logs.enabled`.
```

- [ ] **Step 7: Commit.**
```bash
git add docker-compose.yml docker-compose.app.yml docs/telemetry.md CLAUDE.md
git commit -m "Compose: telemetry profile with joxette-telemetry and OTel Collector; runbook

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 8: Full build and a local smoke run

**Files:** none, unless the smoke run uncovers a bug. In that case fix it in the owning task's files and commit separately.

- [ ] **Step 1: Run the full build.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q clean verify`
Expected: exit 0. `git status --short docs/openapi.json` shows no change.

- [ ] **Step 2: Build the images.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-telemetry spring-boot:build-image && JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am -DskipTests install spring-boot:build-image`
Expected: both images are listed by `docker images | grep -E 'joxette-(telemetry|service)'`.

- [ ] **Step 3: Run a smoke test.**
Run: `JOXETTE_TELEMETRY_OTLP_ENABLED=true docker compose -f docker-compose.app.yml --profile telemetry up -d`. Wait until `docker compose -f docker-compose.app.yml --profile telemetry ps` shows `joxette`, `joxette-telemetry` and `joxette-otel-collector` as healthy or running. Then trigger a compaction with `curl -s -X POST localhost:8080/v1/compaction/trigger -H 'Content-Type: application/json' -d '{}'`; if that endpoint needs auth, use the credentials from `application-local.yml` / the README. Write this SQL to the scratchpad and run it with `duckdb -f`:
```sql
INSTALL quack; LOAD quack;
ATTACH 'quack:localhost:9494' AS tel (TOKEN 'local-query-token-00001');
SELECT name, count(*) FROM tel.tlake.main.otlp_traces GROUP BY ALL;
SELECT count(*) FROM tel.tlake.main.otlp_metrics_sum;
```
Expected, within about 30 s: a `joxette.compaction` row, and a metrics count above zero.

- [ ] **Step 4: Tear down.** `docker compose -f docker-compose.app.yml --profile telemetry down` (keep the volumes).

- [ ] **Step 5: Report.** Record the outputs of the smoke run in the report. If any step needed a fix, list the fix commits.
