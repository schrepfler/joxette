# OTel Telemetry Deploy (Sub-project 4) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Run the telemetry pipeline on Kubernetes. The Joxette Helm chart gains an opt-in telemetry stack: the OTel Collector with its queue on a PVC, the `joxette-telemetry` StatefulSet, a token Secret and strict NetworkPolicies. The operator's `JoxetteCluster` gains `spec.telemetry` and `spec.duckdb`, so operator-managed pods can join a stack the chart installed. This plan also fixes the Quack cold start and makes air-gapped clusters work for every extension that can be bundled.

**Architecture:**
- **Cold start: both fixes (decision).**
  - (a) **Bundle.** The build downloads the core-signed DuckDB extensions `ducklake`, `httpfs` and `quack` for the image's platform into `target/classes/duckdb-extensions/`. That directory is a local extension repository. Buildpacks explode the jar into `/workspace`, so the repository sits on disk in both images. A new `com.joxette.duckdb.DuckDbExtensions` in `joxette-core` installs each extension in this order:
    1. already installed: LOAD only;
    2. present in the bundle: `INSTALL … FROM '<bundle>'`, a local copy that takes milliseconds;
    3. otherwise the network, unless offline mode is on.

    Every `INSTALL` site in Joxette and joxette-telemetry goes through it. The first attach therefore no longer downloads `quack`, and clusters without internet access work.
  - (b) **Warm-up.** `TelemetryQueryClient.warmUp()` runs on `ApplicationReadyEvent`. It attaches on a virtual thread outside the 5 s query timeout, returns at once and only logs failures, so it never blocks or fails startup. It covers the paths where the bundle cannot help: a plain `java -jar` run, an image built for another architecture, or a misconfigured endpoint or token, which then shows up in the startup log rather than on the first user read.
  - Why both: (a) removes the download, the actual cause of the 503, and is the only fix that also works air-gapped. (b) is cheap insurance for the fallback paths and takes the Quack handshake off the first request.
- **`otlp` cannot be bundled.** It is a community extension. Verified on DuckDB 2.0.1: installing a community-signed binary from a local repository fails with `Attempting to install an extension file that doesn't have a valid signature`. joxette-telemetry therefore installs `otlp` online, once, into `TELEMETRY_EXTENSION_DIRECTORY` on its PVC. Later restarts find it already installed, also offline. Air-gapped telemetry needs that PVC seeded once; see Task 8, docs.
- **Helm.** All of this lives in the existing `deploy/helm/joxette` chart behind `telemetry.enabled`, which defaults to `false`.
  - The Collector config moves into the chart (`files/otel-collector.yaml`), because Helm can read only files inside the chart. Compose mounts the moved file, so there is one source of truth.
  - Telemetry pods get their own `app.kubernetes.io/name` labels, so the Joxette selectors and Pekko discovery never match them.
  - Joxette pods get the client labels `telemetry.joxette.io/query-client` and `telemetry.joxette.io/otlp-client` on their pod templates only, never on selectors. The NetworkPolicies admit exactly those labels.
  - `joxette.enabled=false` renders only the telemetry stack, for clusters whose Joxette pods the operator manages.
- **Operator.** `spec.telemetry` holds endpoints and a token Secret reference. `spec.duckdb.offline` turns on offline mode. A `TelemetryGuardrail` is chained into `CatalogGuardrail`, so the reconciler and the validating webhook both enforce it. Every rendered pod also gets the Paketo `securityContext` (fsGroup 1001) and an `emptyDir` for DuckDB extensions. The operator does not deploy the Collector or the store; the chart does.

**Tech Stack:** Java 25, Spring Boot 4.2, DuckDB JDBC 2.0.1.0 (`ducklake`, `httpfs` and `quack` core extensions; `otlp` community), maven-antrun-plugin 3.2.0 (`<get>`), Helm 4.3 with helm-unittest v1.2.1, Kubernetes NetworkPolicy, `otel/opentelemetry-collector-contrib:0.165.0` (`file_storage` `max_size`, checked against the v0.164 contrib docs; CollectorConfigIT validates it against 0.165.0), JOSDK 6.8 / Fabric8 8.0.0 model builders (no new JOSDK API is used: only `PodSecurityContextBuilder`, `SecurityContextBuilder`, volumes and env on the existing builders), kind v0.33, JUnit 5, AssertJ, Mockito, Awaitility, Testcontainers.

## Global Constraints

- **Spec:** `docs/superpowers/specs/2026-12-03-otel-telemetry-design.md`. The parts that bind this plan:
  - Rollout item 4;
  - "Accepted trade-offs" (Quack token is an admin credential; telemetry Service ClusterIP-only; NetworkPolicy limits ingress to Joxette pods on `:9494` and the Collector on `:4318`);
  - "Collector": single replica, `file_storage` on a PVC with a 2 GiB cap, `retry_on_failure`;
  - "joxette-telemetry service";
  - Kept unchanged: `/actuator/prometheus`, the Helm `ServiceMonitor` and the four `PrometheusRule` alerts. `templates/servicemonitor.yaml` and `templates/prometheusrule.yaml` are **not edited**; Task 6 adds a test that pins them.
- **Exact values**
  - Paketo images (`joxette-service`, `joxette-telemetry`) run as uid **1002**, gid **1001**. Pod security: `runAsNonRoot: true`, `runAsUser: 1002`, `runAsGroup: 1001`, `fsGroup: 1001`, `fsGroupChangePolicy: OnRootMismatch`.
  - The Collector image runs as **10001:10001** (`docker image inspect` → `10001:10001`, scratch-based, non-root). Pod security: `runAsUser: 10001`, `runAsGroup: 10001`, `fsGroup: 10001`, `readOnlyRootFilesystem: true`. This replaces the compose `user: "0:0"` and `chown` workarounds on Kubernetes only; compose keeps them.
  - Ports:
    - telemetry: OTLP `4318`, Quack `9494`, admin `9464` (`/health`, `/metrics`);
    - Collector: OTLP/HTTP `4318`, OTLP/gRPC `4317`, `health_check` `13133` (path `/`);
    - Joxette: `8080`.
  - Probes are HTTP only, because the images have no shell. Joxette's probes are unchanged.
  - Names for release `joxette`:
    - Services and StatefulSets `joxette-telemetry` and `joxette-otel-collector`;
    - Secret `joxette-telemetry-auth` with keys `ingest-token` and `query-token`;
    - ConfigMap `joxette-otel-collector`.
  - Labels:
    - telemetry pods `app.kubernetes.io/name: joxette-telemetry`;
    - Collector pods `app.kubernetes.io/name: joxette-otel-collector`;
    - client labels `telemetry.joxette.io/query-client: "true"` and `telemetry.joxette.io/otlp-client: "true"`.
  - Tokens: generated ones are 32 alphanumerics (`randAlphaNum 32`), above joxette-telemetry's minimum of 16. Existing tokens are kept across upgrades through `lookup`, and the Secret is annotated `helm.sh/resource-policy: keep`.
  - PVCs:
    - telemetry `data` (default `10Gi`), mounted at `/data`. It holds `telemetry.ducklake` and `duckdb-extensions/`.
    - Collector `storage` (default `3Gi`), mounted at `/var/lib/otelcol/storage`. `file_storage.max_size: 2147483648` (2 GiB, the spec cap); the extra 1 GiB is headroom for bbolt.
  - Collector `GOMEMLIMIT` defaults to `400MiB` against a `512Mi` limit.
- **DuckDB extensions (verified with the DuckDB 2.0.1 CLI, 2026-12-06)**
  - Version `v2.0.1`. Platforms `linux_amd64` and `linux_arm64` (`SELECT platform FROM pragma_platform()`).
  - Local repository layout: `<bundle>/v2.0.1/<platform>/<name>.duckdb_extension.gz`. `INSTALL quack FROM '<read-only dir>'` works, and `installed_from` reports the directory.
  - A plain `INSTALL quack` after a bundle install fails with `Installing extension 'quack' failed. The extension is already installed but the origin is different.` → always check `duckdb_extensions().installed` first and only LOAD when it is true.
  - `SET extension_directory` is deprecated in 2.0.1 and prints a warning. Use `SET extension_directories = ['<dir>']`.
  - Community-signed `otlp` from a local repository fails the signature check, so it is never bundled.
  - Joxette's extension directory on Kubernetes is the `emptyDir` `/var/lib/duckdb/extensions`, fresh on every pod start. Telemetry's is `/data/duckdb-extensions` on the PVC.
- **The Quack link is plaintext** (`DISABLE_SSL`). The NetworkPolicy is the protection. Ingress only:
  - `:9494` only from pods with `telemetry.joxette.io/query-client=true` (same namespace, plus optional `telemetry.networkPolicy.clientNamespaceSelector`);
  - `:4318` on the store only from Collector pods;
  - `:9464` only from `telemetry.networkPolicy.metricsFrom`, which defaults to empty;
  - Collector `:4318`/`:4317` only from `telemetry.joxette.io/otlp-client=true`.

  Egress is not restricted (S3, DNS). The kind smoke test asserts every allow and deny.
- **Build:** `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn …`. There is no `mvnw`.
  - Unit tests are `*Test` (Surefire). ITs are `*IT` (Failsafe in `mvn verify`; single runs with `-Dtest=<Name>IT -Dsurefire.failIfNoSpecifiedTests=false`, as the repo's other plans do).
  - After Task 2, `joxette-telemetry` depends on `joxette-core`. Before a single-module telemetry run, run `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-core install -DskipTests` whenever core changed.
  - **Never** use `-am` with `spring-boot:build-image`, because it tries to image the `sol` library. Run `mvn -q install -DskipTests` first, then `-pl <module> spring-boot:build-image`.
  - The extension bundle downloads about 37 MB per module on the first build (cached in `target/` until `clean`). For an offline build pass `-Dduckdb.bundle.skip=true`; that image then falls back to online installs. For a build-time mirror pass `-Dduckdb.extension.repository=<url>`.
- **Helm tests:** helm-unittest **v1.2.1**. Helm 4 needs `--verify=false`:
  `helm plugin install https://github.com/helm-unittest/helm-unittest.git --version v1.2.1 --verify=false`.
  Suites live in `deploy/helm/joxette/tests/`, which `.helmignore` excludes from packaging.
- **Tests:** Awaitility (`await().atMost(...).until…`), never `Thread.sleep` before an assertion. Prefer `@ParameterizedTest` for table-driven cases. (The kind script's polling loops are shell, not tests.)
- **UI:** none in this plan. If any UI command is needed, use pnpm only.
- **Secrets:** never print one.
  - No `kubectl get secret -o yaml`, no `helm get values` with tokens, no `echo` of a token.
  - The kind script never reads the token Secret.
  - Rendered Secrets in `helm template` output carry random, throwaway test tokens. Never paste a real one.
- **DuckDB CLI:** never `duckdb -c` with `$$`. Write SQL to a file and run `duckdb -f`.
- **Commits:** every commit message ends with exactly these two lines:
  ```
  Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
  Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4
  ```
  - Stage files by explicit path only.
  - Never commit `claude-session.txt` or `claude_session.txt`.
  - Do not push.

---

## File Structure

```
pom.xml                                                     (modify: antrun pluginManagement, duckdb.* properties, arm64 profile)
joxette-core/pom.xml                                        (modify: duckdb_jdbc + assertj test deps, failsafe)
joxette-core/src/main/java/com/joxette/duckdb/DuckDbExtensions.java      installed → bundle → network
joxette-core/src/test/java/com/joxette/duckdb/DuckDbExtensionsTest.java
joxette-core/src/test/java/com/joxette/duckdb/DuckDbExtensionsIT.java
joxette-telemetry/pom.xml                                   (modify: joxette-core dep, antrun)
joxette-telemetry/src/main/java/com/joxette/telemetry/server/TelemetrySettings.java  (modify: bundle, offline)
joxette-telemetry/src/main/java/com/joxette/telemetry/server/TelemetryServer.java    (modify: DuckDbExtensions)
joxette-telemetry/src/test/java/com/joxette/telemetry/server/TelemetrySettingsTest.java  (modify)
joxette-telemetry/src/test/java/com/joxette/telemetry/server/TelemetryServerExtensionsIT.java
joxette-telemetry/src/test/java/com/joxette/telemetry/server/CollectorConfigIT.java  (modify: config path)
joxette-service/pom.xml                                     (modify: antrun)
joxette-service/src/main/resources/application.yml          (modify: joxette.duckdb.*)
joxette-service/src/main/java/com/joxette/config/JoxetteProperties.java   (modify: Duckdb)
joxette-service/src/main/java/com/joxette/config/DuckDBConfig.java        (modify: DuckDbExtensions bean)
joxette-service/src/main/java/com/joxette/db/DuckLakeManager.java         (modify: ensure ducklake/httpfs/quack)
joxette-service/src/main/java/com/joxette/telemetry/read/TelemetryQueryClient.java  (modify: extensions, warmUp)
joxette-service/src/main/java/com/joxette/telemetry/read/TelemetryReadConfig.java   (modify: extensions, warm-up listener)
joxette-service/src/test/java/com/joxette/config/DuckdbPropertiesTest.java
joxette-service/src/test/java/com/joxette/db/BundledExtensionsVersionTest.java
joxette-service/src/test/java/com/joxette/telemetry/read/TelemetryWarmUpListenerTest.java
joxette-service/src/test/java/com/joxette/telemetry/read/TelemetryQueryClientWarmUpIT.java
joxette-service/src/test/java/com/joxette/telemetry/read/TelemetryQueryClientNonLocalhostIT.java
joxette-service/src/test/java/com/joxette/telemetry/read/support/DuckDbBundleSeed.java
joxette-service/src/test/java/com/joxette/telemetry/read/support/TelemetryTestServer.java  (modify: quackEndpointVia)
deploy/otel-collector/collector.yaml  →  deploy/helm/joxette/files/otel-collector.yaml   (git mv; + max_size)
docker-compose.yml                                          (modify: Collector config mount path)
deploy/helm/joxette/.helmignore                             (modify: tests/)
deploy/helm/joxette/values.yaml                             (modify: joxette, podSecurityContext, duckdb, telemetry)
deploy/helm/joxette/values-kind-telemetry.yaml              kind overlay
deploy/helm/joxette/templates/_helpers.tpl                  (modify: telemetry helpers, env)
deploy/helm/joxette/templates/telemetry-secret.yaml
deploy/helm/joxette/templates/telemetry-statefulset.yaml
deploy/helm/joxette/templates/telemetry-service.yaml
deploy/helm/joxette/templates/collector-configmap.yaml
deploy/helm/joxette/templates/collector-statefulset.yaml
deploy/helm/joxette/templates/collector-service.yaml
deploy/helm/joxette/templates/telemetry-networkpolicy.yaml
deploy/helm/joxette/templates/statefulset-embedded.yaml     (rewrite: switch, labels, securityContext, emptyDir)
deploy/helm/joxette/templates/deployment-tiers.yaml         (rewrite: same)
deploy/helm/joxette/templates/{service,pdb-embedded,hpa-replay,rbac,serviceaccount}.yaml  (wrap in joxette.enabled)
deploy/helm/joxette/templates/NOTES.txt                     (modify)
deploy/helm/joxette/tests/values/telemetry.yaml
deploy/helm/joxette/tests/telemetry_store_test.yaml
deploy/helm/joxette/tests/collector_test.yaml
deploy/helm/joxette/tests/joxette_wiring_test.yaml
deploy/helm/joxette/tests/networkpolicy_test.yaml
deploy/helm/joxette/tests/monitoring_kept_test.yaml
joxette-operator/src/main/java/com/joxette/operator/cluster/JoxetteClusterSpec.java      (modify: Telemetry, DuckDb)
joxette-operator/src/main/java/com/joxette/operator/cluster/TelemetryGuardrail.java
joxette-operator/src/main/java/com/joxette/operator/cluster/CatalogGuardrail.java        (modify: chain)
joxette-operator/src/main/java/com/joxette/operator/cluster/JoxetteClusterResources.java (modify)
joxette-operator/src/test/java/com/joxette/operator/cluster/TelemetryGuardrailTest.java
joxette-operator/src/test/java/com/joxette/operator/cluster/JoxetteClusterResourcesTelemetryTest.java
joxette-operator/examples/joxettecluster-telemetry.yaml
deploy/kind/dev-deps.yaml                                   RustFS + Kafka + buckets for the smoke test
deploy/kind/smoke-test.sh                                   manual kind smoke test
docs/telemetry.md, deploy/helm/joxette/README.md, deploy/operator/README.md, CLAUDE.md  (modify)
```

**Smoke-test decision.** The repo has kind tooling (`values-kind.yaml` and the kind quick start in the chart README, with `kind` and `helm` installed) but no CI and no scripts. Task 8 therefore adds `deploy/kind/smoke-test.sh` as a **documented manual step**. It is not wired into Maven, because it needs Docker, kind and two buildpack image builds. Everything that can run without a cluster (helm-unittest, operator unit tests, the non-localhost IT, the cold-start IT) runs in the normal build.

**Non-localhost IT decision.** A Testcontainers network alias cannot be resolved by the JVM-side DuckDB client, and running the client in a container would mean a second image. `TelemetryQueryClientNonLocalhostIT` therefore attaches by the machine's first non-loopback IPv4 address. The in-JVM `TelemetryServer` already binds `0.0.0.0`. A control test shows that the same attach without `DISABLE_SSL` does not succeed, which proves the test exercises the path that hid the regression. The test is skipped (JUnit assumption) on a host with no non-loopback interface. The kind smoke test covers attaching by a real DNS name (`joxette-telemetry:9494`).

---

### Task 1: `DuckDbExtensions` and the build-time extension bundle

**Files:**
- Create: `joxette-core/src/main/java/com/joxette/duckdb/DuckDbExtensions.java`
- Test: `joxette-core/src/test/java/com/joxette/duckdb/DuckDbExtensionsTest.java`, `joxette-core/src/test/java/com/joxette/duckdb/DuckDbExtensionsIT.java`
- Modify: `pom.xml`, `joxette-core/pom.xml`, `joxette-service/pom.xml`, `joxette-telemetry/pom.xml`

**Interfaces:**
- Produces: `public final class DuckDbExtensions` with:
  - `enum Source { ALREADY_INSTALLED, BUNDLE, REPOSITORY }` and `String BUNDLE_RESOURCE = "duckdb-extensions"`;
  - `DuckDbExtensions(Optional<Path> directory, Optional<Path> bundle, boolean offline)`;
  - `static DuckDbExtensions of(String directory, String bundleOverride, boolean offline)` (blank means unset; a blank bundle means `discoverBundle`) and `static DuckDbExtensions defaults()`;
  - `static Optional<Path> discoverBundle(ClassLoader)`, `static Path bundleFile(Path, String version, String platform, String name)`;
  - `void configure(Connection)`, `Source ensure(Connection, String name, String repository)` (`repository` is `null` for the default core repository, or `"community"`);
  - `static String version(Connection)`, `static String platform(Connection)`, and the getters `directory()`, `bundle()`, `offline()`.
- Produces (build): `target/classes/duckdb-extensions/v2.0.1/<platform>/{ducklake,httpfs,quack}.duckdb_extension.gz` in `joxette-service` and `joxette-telemetry`.

- [ ] **Step 1: Test dependencies for joxette-core.** In `joxette-core/pom.xml`, replace the single `junit-jupiter` test dependency with:

```xml
        <dependency>
            <groupId>org.junit.jupiter</groupId>
            <artifactId>junit-jupiter</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.assertj</groupId>
            <artifactId>assertj-core</artifactId>
            <scope>test</scope>
        </dependency>
        <!-- DuckDbExtensions uses only java.sql; DuckDB itself is needed only to test it. -->
        <dependency>
            <groupId>org.duckdb</groupId>
            <artifactId>duckdb_jdbc</artifactId>
            <version>${duckdb.version}</version>
            <scope>test</scope>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.apache.maven.plugins</groupId>
                <artifactId>maven-failsafe-plugin</artifactId>
            </plugin>
        </plugins>
    </build>
```

(The closing `</dependencies>` shown here replaces the existing one; `<build>` is new and goes directly before `</project>`.)

- [ ] **Step 2: Write the failing unit test.** `joxette-core/src/test/java/com/joxette/duckdb/DuckDbExtensionsTest.java`:

```java
package com.joxette.duckdb;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Optional;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DuckDbExtensionsTest {

    @TempDir
    Path dir;

    @ParameterizedTest
    @CsvSource({
            "/b, v2.0.1, linux_amd64, quack, /b/v2.0.1/linux_amd64/quack.duckdb_extension.gz",
            "/opt/x, v2.0.1, linux_arm64, ducklake, /opt/x/v2.0.1/linux_arm64/ducklake.duckdb_extension.gz"})
    void bundleFileFollowsTheLocalRepositoryLayout(String bundle, String version, String platform, String name,
                                                   String expected) {
        assertThat(DuckDbExtensions.bundleFile(Path.of(bundle), version, platform, name)).isEqualTo(Path.of(expected));
    }

    @Test
    void discoversABundleDirectoryOnAFileClasspath() throws Exception {
        Path bundle = Files.createDirectories(dir.resolve(DuckDbExtensions.BUNDLE_RESOURCE));
        try (URLClassLoader cl = new URLClassLoader(new URL[]{dir.toUri().toURL()}, null)) {
            assertThat(DuckDbExtensions.discoverBundle(cl))
                    .hasValueSatisfying(p -> assertThat(real(p)).isEqualTo(real(bundle)));
        }
    }

    @Test
    void ignoresABundleInsideAJar() throws Exception {
        Path jar = dir.resolve("app.jar");
        try (JarOutputStream out = new JarOutputStream(Files.newOutputStream(jar))) {
            out.putNextEntry(new JarEntry(DuckDbExtensions.BUNDLE_RESOURCE + "/"));
            out.closeEntry();
            out.putNextEntry(new JarEntry(DuckDbExtensions.BUNDLE_RESOURCE + "/v2.0.1/linux_amd64/quack.duckdb_extension.gz"));
            out.write(new byte[]{1});
            out.closeEntry();
        }
        try (URLClassLoader cl = new URLClassLoader(new URL[]{jar.toUri().toURL()}, null)) {
            assertThat(DuckDbExtensions.discoverBundle(cl)).isEmpty();
        }
    }

    @Test
    void noBundleWithoutTheResource() throws Exception {
        try (URLClassLoader cl = new URLClassLoader(new URL[]{dir.toUri().toURL()}, null)) {
            assertThat(DuckDbExtensions.discoverBundle(cl)).isEmpty();
        }
    }

    @Test
    void blankSettingsMeanDuckDbDefaults() {
        DuckDbExtensions e = DuckDbExtensions.of(" ", "", false);
        assertThat(e.directory()).isEmpty();
        assertThat(e.bundle()).isEmpty();   // joxette-core's test classpath has no duckdb-extensions resource
        assertThat(e.offline()).isFalse();
    }

    @ParameterizedTest
    @ValueSource(strings = {"quack; DROP TABLE t", "Quack", "", "../quack", "quack'"})
    void rejectsNamesThatAreNotPlainIdentifiers(String name) throws Exception {
        try (Connection c = DriverManager.getConnection("jdbc:duckdb:")) {
            DuckDbExtensions e = new DuckDbExtensions(Optional.empty(), Optional.empty(), true);
            assertThatThrownBy(() -> e.ensure(c, name, null)).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void configureCreatesAndSelectsTheDirectoryAndOfflineDisablesAutoinstall() throws Exception {
        Path ext = dir.resolve("ext");
        try (Connection c = DriverManager.getConnection("jdbc:duckdb:")) {
            new DuckDbExtensions(Optional.of(ext), Optional.empty(), true).configure(c);
            assertThat(ext).isDirectory();
            assertThat(scalar(c, "SELECT current_setting('extension_directories')::VARCHAR")).contains(ext.toString());
            assertThat(scalar(c, "SELECT current_setting('autoinstall_known_extensions')::VARCHAR")).isEqualTo("false");
        }
    }

    @Test
    void offlineRefusesToDownloadAnExtensionThatIsNeitherInstalledNorBundled() throws Exception {
        try (Connection c = DriverManager.getConnection("jdbc:duckdb:")) {
            DuckDbExtensions e = new DuckDbExtensions(
                    Optional.of(dir.resolve("ext")), Optional.of(dir.resolve("empty-bundle")), true);
            e.configure(c);
            assertThatThrownBy(() -> e.ensure(c, "quack", null))
                    .isInstanceOf(SQLException.class)
                    .hasMessageContaining("offline mode forbids downloading it");
        }
    }

    static String scalar(Connection c, String sql) throws SQLException {
        try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getString(1);
        }
    }

    private static Path real(Path p) {
        try {
            return p.toRealPath();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
```

- [ ] **Step 3: Write the failing IT.** `joxette-core/src/test/java/com/joxette/duckdb/DuckDbExtensionsIT.java`:

```java
package com.joxette.duckdb;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.Optional;
import java.util.zip.GZIPOutputStream;

import static com.joxette.duckdb.DuckDbExtensionsTest.scalar;
import static org.assertj.core.api.Assertions.assertThat;

/** Needs the network once per test (seeding and the download case). */
class DuckDbExtensionsIT {

    @TempDir
    Path dir;

    /** Installs {@code name} online into {@code seedDir} and lays it out as a local repository under {@code bundleRoot}. */
    static Path seedBundle(Path seedDir, Path bundleRoot, String name) throws Exception {
        try (Connection c = DriverManager.getConnection("jdbc:duckdb:"); Statement st = c.createStatement()) {
            st.execute("SET extension_directories = ['" + seedDir + "']");
            st.execute("INSTALL " + name);
            String version = DuckDbExtensions.version(c);
            String platform = DuckDbExtensions.platform(c);
            Path src = seedDir.resolve(version).resolve(platform).resolve(name + ".duckdb_extension");
            Path dst = DuckDbExtensions.bundleFile(bundleRoot, version, platform, name);
            Files.createDirectories(dst.getParent());
            try (InputStream in = Files.newInputStream(src);
                 OutputStream out = new GZIPOutputStream(Files.newOutputStream(dst))) {
                in.transferTo(out);
            }
        }
        return bundleRoot;
    }

    @Test
    void installsFromTheBundleThenReusesTheInstallWithoutTheBundle() throws Exception {
        Path bundle = seedBundle(dir.resolve("seed"), dir.resolve("bundle"), "quack");
        Path ext = dir.resolve("ext");

        try (Connection c = DriverManager.getConnection("jdbc:duckdb:")) {
            DuckDbExtensions e = new DuckDbExtensions(Optional.of(ext), Optional.of(bundle), true);
            e.configure(c);
            assertThat(e.ensure(c, "quack", null)).isEqualTo(DuckDbExtensions.Source.BUNDLE);
            assertThat(scalar(c, "SELECT installed_from FROM duckdb_extensions() WHERE extension_name = 'quack'"))
                    .isEqualTo(bundle.toString());
            assertThat(scalar(c, "SELECT loaded::VARCHAR FROM duckdb_extensions() WHERE extension_name = 'quack'"))
                    .isEqualTo("true");
        }
        // A later process without the bundle must only LOAD: a plain INSTALL would fail with
        // "already installed but the origin is different".
        try (Connection c = DriverManager.getConnection("jdbc:duckdb:")) {
            DuckDbExtensions e = new DuckDbExtensions(Optional.of(ext), Optional.empty(), true);
            e.configure(c);
            assertThat(e.ensure(c, "quack", null)).isEqualTo(DuckDbExtensions.Source.ALREADY_INSTALLED);
        }
    }

    @Test
    void downloadsWhenNothingIsInstalledOrBundled() throws Exception {
        try (Connection c = DriverManager.getConnection("jdbc:duckdb:")) {
            DuckDbExtensions e = new DuckDbExtensions(Optional.of(dir.resolve("ext")), Optional.empty(), false);
            e.configure(c);
            assertThat(e.ensure(c, "quack", null)).isEqualTo(DuckDbExtensions.Source.REPOSITORY);
        }
    }
}
```

- [ ] **Step 4: Run them and confirm they fail to compile.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -pl joxette-core test -Dtest='DuckDbExtensionsTest,DuckDbExtensionsIT' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: `COMPILATION ERROR` … `cannot find symbol … class DuckDbExtensions`.

- [ ] **Step 5: Implement.** `joxette-core/src/main/java/com/joxette/duckdb/DuckDbExtensions.java`:

```java
package com.joxette.duckdb;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Pattern;

/**
 * Installs and loads DuckDB extensions without the network whenever it can. For each extension:
 * <ol>
 *   <li>Already installed in the extension directory, from any origin: LOAD only. Never INSTALL
 *       again: DuckDB 2.0.1 rejects a plain INSTALL of an extension installed from another
 *       repository ("already installed but the origin is different").</li>
 *   <li>Present in the bundle, a local extension repository shipped inside the image
 *       ({@code <bundle>/<version>/<platform>/<name>.duckdb_extension.gz}): INSTALL FROM it.
 *       Works for core-signed extensions only; DuckDB refuses community-signed binaries from a
 *       local repository, so {@code otlp} is never bundled.</li>
 *   <li>Otherwise INSTALL from the repository over the network, unless {@code offline}.</li>
 * </ol>
 * The extension directory is a per-database-instance setting, so call {@link #configure} once on
 * every new DuckDB instance (not on each {@code duplicate()}). Uses only {@code java.sql}.
 */
public final class DuckDbExtensions {

    /** Classpath directory the build fills (maven-antrun, see the root pom). */
    public static final String BUNDLE_RESOURCE = "duckdb-extensions";

    private static final Pattern NAME = Pattern.compile("[a-z][a-z0-9_]*");
    private static final Logger log = LoggerFactory.getLogger(DuckDbExtensions.class);

    public enum Source { ALREADY_INSTALLED, BUNDLE, REPOSITORY }

    private final Optional<Path> directory;
    private final Optional<Path> bundle;
    private final boolean offline;

    public DuckDbExtensions(Optional<Path> directory, Optional<Path> bundle, boolean offline) {
        this.directory = Objects.requireNonNull(directory);
        this.bundle = Objects.requireNonNull(bundle);
        this.offline = offline;
    }

    /** DuckDB's default directory, the bundle found on the classpath (if any), online fallback. */
    public static DuckDbExtensions defaults() {
        return of("", "", false);
    }

    /** Blank {@code directory}: DuckDB's default. Blank {@code bundleOverride}: {@link #discoverBundle}. */
    public static DuckDbExtensions of(String directory, String bundleOverride, boolean offline) {
        Optional<Path> dir = isBlank(directory) ? Optional.empty() : Optional.of(Path.of(directory.trim()));
        Optional<Path> b = isBlank(bundleOverride)
                ? discoverBundle(DuckDbExtensions.class.getClassLoader())
                : Optional.of(Path.of(bundleOverride.trim()));
        return new DuckDbExtensions(dir, b, offline);
    }

    /**
     * The {@value #BUNDLE_RESOURCE} directory when it is on disk: buildpack images explode the
     * boot jar into {@code /workspace}, so it is {@code /workspace/BOOT-INF/classes/duckdb-extensions}.
     * Inside a jar (a plain {@code java -jar} run) DuckDB cannot read it, so there is no bundle.
     */
    public static Optional<Path> discoverBundle(ClassLoader loader) {
        URL url = loader == null ? null : loader.getResource(BUNDLE_RESOURCE);
        if (url == null || !"file".equals(url.getProtocol())) return Optional.empty();
        try {
            Path p = Path.of(url.toURI());
            return Files.isDirectory(p) ? Optional.of(p) : Optional.empty();
        } catch (URISyntaxException | IllegalArgumentException e) {
            return Optional.empty();
        }
    }

    public static Path bundleFile(Path bundle, String version, String platform, String name) {
        return bundle.resolve(version).resolve(platform).resolve(name + ".duckdb_extension.gz");
    }

    /** Selects the extension directory (created if missing) and, offline, disables autoinstall. */
    public void configure(Connection conn) throws SQLException {
        if (directory.isPresent()) {
            Path d = directory.get();
            try {
                Files.createDirectories(d);
            } catch (IOException e) {
                throw new SQLException("Cannot create DuckDB extension directory " + d, e);
            }
            // extension_directory (singular) is deprecated in DuckDB 2.0.1
            execute(conn, "SET extension_directories = ['" + quote(d.toString()) + "']");
        }
        if (offline) execute(conn, "SET autoinstall_known_extensions = false");
    }

    /**
     * Makes {@code name} installed and loaded.
     *
     * @param repository {@code null} for the default (core) repository, or a repository keyword such
     *                   as {@code community}; used only when the extension must be downloaded
     */
    public Source ensure(Connection conn, String name, String repository) throws SQLException {
        requireName(name);
        if (repository != null) requireName(repository);
        Source source;
        if (installed(conn, name)) {
            source = Source.ALREADY_INSTALLED;
        } else {
            String version = version(conn);
            String platform = platform(conn);
            Optional<Path> local = bundle.filter(b -> Files.isRegularFile(bundleFile(b, version, platform, name)));
            if (local.isPresent()) {
                execute(conn, "INSTALL " + name + " FROM '" + quote(local.get().toString()) + "'");
                source = Source.BUNDLE;
            } else if (offline) {
                throw new SQLException("DuckDB extension '" + name + "' is not installed"
                        + directory.map(d -> " in " + d).orElse("") + " and not bundled for "
                        + version + "/" + platform + "; offline mode forbids downloading it");
            } else {
                execute(conn, repository == null ? "INSTALL " + name : "INSTALL " + name + " FROM " + repository);
                source = Source.REPOSITORY;
            }
        }
        execute(conn, "LOAD " + name);
        log.info("DuckDB extension {} loaded ({})", name, source);
        return source;
    }

    /** DuckDB's own version string, as used in extension paths (e.g. {@code v2.0.1}). */
    public static String version(Connection conn) throws SQLException {
        return scalar(conn, "SELECT library_version FROM pragma_version()");
    }

    /** DuckDB platform (e.g. {@code linux_amd64}, {@code osx_arm64}). */
    public static String platform(Connection conn) throws SQLException {
        return scalar(conn, "SELECT platform FROM pragma_platform()");
    }

    public Optional<Path> directory() {
        return directory;
    }

    public Optional<Path> bundle() {
        return bundle;
    }

    public boolean offline() {
        return offline;
    }

    private static boolean installed(Connection conn, String name) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT installed FROM duckdb_extensions() WHERE extension_name = ?")) {
            ps.setString(1, name);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getBoolean(1);
            }
        }
    }

    private static String scalar(Connection conn, String sql) throws SQLException {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            if (!rs.next()) throw new SQLException("No row from: " + sql);
            return rs.getString(1);
        }
    }

    private static void execute(Connection conn, String sql) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }

    private static void requireName(String name) {
        if (name == null || !NAME.matcher(name).matches()) {
            throw new IllegalArgumentException("Not a DuckDB extension or repository name: " + name);
        }
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }

    private static String quote(String s) {
        return s.replace("'", "''");
    }
}
```

- [ ] **Step 6: Run the tests and confirm they pass.**
Run: same command as Step 4.
Expected: `Tests run: 15, Failures: 0, Errors: 0, Skipped: 0` (13 from `DuckDbExtensionsTest`, 2 from the IT).

- [ ] **Step 7: The bundle download.** In the root `pom.xml` `<properties>`, after `<maven-install-plugin.version>3.2.0</maven-install-plugin.version>`, add:

```xml
        <maven-antrun-plugin.version>3.2.0</maven-antrun-plugin.version>
        <!-- DuckDB's own version string for extension paths. Keep in lockstep with duckdb.version
             (2.0.1.0 -> v2.0.1); BundledExtensionsVersionTest fails when they drift. -->
        <duckdb.library.version>v2.0.1</duckdb.library.version>
        <!-- Platform of the image the bundle goes into. The duckdb-extensions-arm64 profile switches
             it on arm64 build hosts, whose buildpack images are arm64. -->
        <duckdb.extension.platform>linux_amd64</duckdb.extension.platform>
        <duckdb.extension.repository>https://extensions.duckdb.org</duckdb.extension.repository>
        <duckdb.bundle.dir>${project.build.outputDirectory}/duckdb-extensions/${duckdb.library.version}/${duckdb.extension.platform}</duckdb.bundle.dir>
        <duckdb.bundle.skip>false</duckdb.bundle.skip>
```

In `<build><pluginManagement><plugins>`, after the `exec-maven-plugin` entry, add:

```xml
                <!-- Bundles the core-signed DuckDB extensions into joxette-service and joxette-telemetry
                     as a local extension repository, so pods never download them at startup (Quack
                     cold start, air-gapped clusters). DuckDbExtensions installs from it. Layout:
                     duckdb-extensions/<duckdb.library.version>/<platform>/<name>.duckdb_extension.gz.
                     otlp is community-signed and DuckDB refuses it from a local repository, so it is
                     not bundled. -Dduckdb.bundle.skip=true for offline builds. -->
                <plugin>
                    <groupId>org.apache.maven.plugins</groupId>
                    <artifactId>maven-antrun-plugin</artifactId>
                    <version>${maven-antrun-plugin.version}</version>
                    <executions>
                        <execution>
                            <id>bundle-duckdb-extensions</id>
                            <phase>generate-resources</phase>
                            <goals>
                                <goal>run</goal>
                            </goals>
                            <configuration>
                                <skip>${duckdb.bundle.skip}</skip>
                                <target>
                                    <mkdir dir="${duckdb.bundle.dir}"/>
                                    <get src="${duckdb.extension.repository}/${duckdb.library.version}/${duckdb.extension.platform}/ducklake.duckdb_extension.gz"
                                         dest="${duckdb.bundle.dir}/ducklake.duckdb_extension.gz" skipexisting="true"/>
                                    <get src="${duckdb.extension.repository}/${duckdb.library.version}/${duckdb.extension.platform}/httpfs.duckdb_extension.gz"
                                         dest="${duckdb.bundle.dir}/httpfs.duckdb_extension.gz" skipexisting="true"/>
                                    <get src="${duckdb.extension.repository}/${duckdb.library.version}/${duckdb.extension.platform}/quack.duckdb_extension.gz"
                                         dest="${duckdb.bundle.dir}/quack.duckdb_extension.gz" skipexisting="true"/>
                                </target>
                            </configuration>
                        </execution>
                    </executions>
                </plugin>
```

After `</build>` and before `</project>` in the root `pom.xml`, add:

```xml
    <profiles>
        <!-- Buildpack images built on an arm64 host (Apple silicon, Graviton) are arm64. -->
        <profile>
            <id>duckdb-extensions-arm64</id>
            <activation>
                <os>
                    <arch>aarch64</arch>
                </os>
            </activation>
            <properties>
                <duckdb.extension.platform>linux_arm64</duckdb.extension.platform>
            </properties>
        </profile>
    </profiles>
```

In `joxette-service/pom.xml` and in `joxette-telemetry/pom.xml`, add inside `<build><plugins>`:

```xml
            <plugin>
                <groupId>org.apache.maven.plugins</groupId>
                <artifactId>maven-antrun-plugin</artifactId>
            </plugin>
```

- [ ] **Step 8: Verify the bundle.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service,joxette-telemetry generate-resources && find joxette-service/target/classes/duckdb-extensions joxette-telemetry/target/classes/duckdb-extensions -name '*.gz' | sort`
Expected, on this arm64 host (`linux_amd64` on an x86-64 host):
```
joxette-service/target/classes/duckdb-extensions/v2.0.1/linux_arm64/ducklake.duckdb_extension.gz
joxette-service/target/classes/duckdb-extensions/v2.0.1/linux_arm64/httpfs.duckdb_extension.gz
joxette-service/target/classes/duckdb-extensions/v2.0.1/linux_arm64/quack.duckdb_extension.gz
joxette-telemetry/target/classes/duckdb-extensions/v2.0.1/linux_arm64/ducklake.duckdb_extension.gz
joxette-telemetry/target/classes/duckdb-extensions/v2.0.1/linux_arm64/httpfs.duckdb_extension.gz
joxette-telemetry/target/classes/duckdb-extensions/v2.0.1/linux_arm64/quack.duckdb_extension.gz
```

- [ ] **Step 9: Commit.**
```bash
git add pom.xml joxette-core/pom.xml joxette-service/pom.xml joxette-telemetry/pom.xml \
  joxette-core/src/main/java/com/joxette/duckdb/DuckDbExtensions.java \
  joxette-core/src/test/java/com/joxette/duckdb/DuckDbExtensionsTest.java \
  joxette-core/src/test/java/com/joxette/duckdb/DuckDbExtensionsIT.java
git commit -m "Bundle core DuckDB extensions into the images; DuckDbExtensions installs installed > bundle > network

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 2: joxette-telemetry installs through `DuckDbExtensions`

**Files:**
- Modify: `joxette-telemetry/pom.xml`, `joxette-telemetry/src/main/java/com/joxette/telemetry/server/TelemetrySettings.java`, `TelemetryServer.java`
- Test: `joxette-telemetry/src/test/java/com/joxette/telemetry/server/TelemetrySettingsTest.java` (modify), `TelemetryServerExtensionsIT.java` (create)

**Interfaces:**
- Consumes: `DuckDbExtensions.of(String, String, boolean)`, `configure`, `ensure` (Task 1).
- Produces: `TelemetrySettings.extensionBundle()` (`Optional<String>`, env `TELEMETRY_EXTENSION_BUNDLE`) and `TelemetrySettings.extensionsOffline()` (`boolean`, env `TELEMETRY_EXTENSION_OFFLINE`, exactly `true` or `false`, default `false`). `TelemetryServer.CORE_EXTENSIONS = List.of("ducklake", "httpfs", "quack")`.

- [ ] **Step 1: Add the dependency.** In `joxette-telemetry/pom.xml`, as the first `<dependency>`:

```xml
        <!-- DuckDbExtensions (plain java.sql, no Spring) -->
        <dependency>
            <groupId>com.joxette</groupId>
            <artifactId>joxette-core</artifactId>
        </dependency>
```

(`joxette-core`'s version is managed in the root `dependencyManagement`.)

- [ ] **Step 2: Write the failing tests.** Append to `TelemetrySettingsTest` (add the imports `org.junit.jupiter.params.provider.ValueSource` and `static org.assertj.core.api.Assertions.assertThatIllegalArgumentException` if missing):

```java
    @Test
    void extensionBundleAndOfflineDefaults() {
        TelemetrySettings s = TelemetrySettings.fromEnv(minimal());
        assertThat(s.extensionBundle()).isEmpty();
        assertThat(s.extensionsOffline()).isFalse();
    }

    @ParameterizedTest
    @CsvSource({"true,true", "false,false", "' false ',false"})
    void parsesExtensionOffline(String raw, boolean expected) {
        Map<String, String> env = minimal();
        env.put("TELEMETRY_EXTENSION_OFFLINE", raw);
        env.put("TELEMETRY_EXTENSION_BUNDLE", "/opt/bundle");
        TelemetrySettings s = TelemetrySettings.fromEnv(env);
        assertThat(s.extensionsOffline()).isEqualTo(expected);
        assertThat(s.extensionBundle()).contains("/opt/bundle");
    }

    @ParameterizedTest
    @ValueSource(strings = {"yes", "1", "TRUE"})
    void rejectsANonBooleanOffline(String raw) {
        Map<String, String> env = minimal();
        env.put("TELEMETRY_EXTENSION_OFFLINE", raw);
        assertThatIllegalArgumentException()
                .isThrownBy(() -> TelemetrySettings.fromEnv(env))
                .withMessage("TELEMETRY_EXTENSION_OFFLINE must be true or false");
    }
```

`joxette-telemetry/src/test/java/com/joxette/telemetry/server/TelemetryServerExtensionsIT.java`:

```java
package com.joxette.telemetry.server;

import com.joxette.telemetry.server.support.FreePorts;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The PVC-persisted extension directory lets the store restart without the network. */
class TelemetryServerExtensionsIT {

    @TempDir
    Path dir;

    private Map<String, String> env(boolean offline) {
        Map<String, String> env = new HashMap<>();
        env.put("TELEMETRY_CATALOG_PATH", dir.resolve("telemetry.ducklake").toString());
        env.put("TELEMETRY_DATA_PATH", dir.resolve("data") + "/");
        env.put("TELEMETRY_OTLP_LISTEN", "otlp:localhost:" + FreePorts.next());
        env.put("TELEMETRY_QUACK_LISTEN", "quack:localhost:" + FreePorts.next());
        env.put("TELEMETRY_ADMIN_PORT", String.valueOf(FreePorts.next()));
        env.put("TELEMETRY_INGEST_TOKEN", "ingest-token-0123456789");
        env.put("TELEMETRY_QUERY_TOKEN", "query-token-0123456789");
        env.put("TELEMETRY_EXTENSION_DIRECTORY", dir.resolve("ext").toString());
        env.put("TELEMETRY_EXTENSION_OFFLINE", String.valueOf(offline));
        return env;
    }

    @Test
    void restartsOfflineFromAPersistedExtensionDirectory() throws Exception {
        try (TelemetryServer first = TelemetryServer.start(TelemetrySettings.fromEnv(env(false)))) {
            assertThat(first.isRunning()).isTrue();
        }
        try (TelemetryServer second = TelemetryServer.start(TelemetrySettings.fromEnv(env(true)))) {
            assertThat(second.isRunning()).isTrue();
        }
    }

    @Test
    void offlineWithAnEmptyDirectoryFailsFastAndSaysWhy() {
        assertThatThrownBy(() -> TelemetryServer.start(TelemetrySettings.fromEnv(env(true))))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("offline mode forbids downloading it");
    }
}
```

- [ ] **Step 3: Run them and confirm they fail.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-core install -DskipTests && JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -pl joxette-telemetry test -Dtest='TelemetrySettingsTest,TelemetryServerExtensionsIT' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: `COMPILATION ERROR` … `cannot find symbol … method extensionBundle()`.

- [ ] **Step 4: Settings.** In `TelemetrySettings`:
  - In the record header, after `Optional<String> extensionDirectory,` insert:

```java
        Optional<String> extensionBundle,
        boolean extensionsOffline,
```

  - In `fromEnv`, after `Optional.ofNullable(optional(env, "TELEMETRY_EXTENSION_DIRECTORY")),` insert:

```java
                Optional.ofNullable(optional(env, "TELEMETRY_EXTENSION_BUNDLE")),
                bool(env, "TELEMETRY_EXTENSION_OFFLINE"),
```

  - Add next to `positive(...)`:

```java
    private static boolean bool(Map<String, String> env, String key) {
        String v = optional(env, key);
        if (v == null) return false;
        return switch (v.trim()) {
            case "true" -> true;
            case "false" -> false;
            default -> throw new IllegalArgumentException(key + " must be true or false");
        };
    }
```

  - In `toString()`, replace `+ ", extensionDirectory=" + extensionDirectory` with `+ ", extensionDirectory=" + extensionDirectory + ", extensionBundle=" + extensionBundle + ", extensionsOffline=" + extensionsOffline`.

- [ ] **Step 5: Server.** In `TelemetryServer`, add `import com.joxette.duckdb.DuckDbExtensions;` and the constant:

```java
    /** Core-signed, so the image bundles them (see the root pom); otlp is community-signed and is not. */
    static final List<String> CORE_EXTENSIONS = List.of("ducklake", "httpfs", "quack");
```

Replace the start of `bootstrap()`, from `List<String> sql = new ArrayList<>();` through the `"INSTALL otlp FROM community", "LOAD otlp"));` line, with:

```java
        execute("SET TimeZone = 'UTC'");
        DuckDbExtensions extensions = DuckDbExtensions.of(settings.extensionDirectory().orElse(""),
                settings.extensionBundle().orElse(""), settings.extensionsOffline());
        extensions.configure(conn);
        for (String core : CORE_EXTENSIONS) extensions.ensure(conn, core, null);
        // Community-signed: installed online once into TELEMETRY_EXTENSION_DIRECTORY (the PVC);
        // later starts find it installed, also offline.
        extensions.ensure(conn, "otlp", "community");
        List<String> sql = new ArrayList<>();
```

The `settings.s3().ifPresent(...)`, `ATTACH` and `for (String s : sql) execute(s);` lines stay as they are. The `SET extension_directory` line is gone; `configure` sets `extension_directories`.

- [ ] **Step 6: Run the tests and confirm they pass.**
Run: same command as Step 3, then the existing server ITs: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -pl joxette-telemetry verify -Dit.test='TelemetryServer*IT,TelemetryMainIT,HousekeepingIT' -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false`
Expected: `TelemetrySettingsTest` and `TelemetryServerExtensionsIT` pass (`Failures: 0, Errors: 0`), then the ITs pass with `Failures: 0, Errors: 0`. The logs show `DuckDB extension otlp loaded (REPOSITORY)` or `(ALREADY_INSTALLED)`.

- [ ] **Step 7: Commit.**
```bash
git add joxette-telemetry/pom.xml \
  joxette-telemetry/src/main/java/com/joxette/telemetry/server/TelemetrySettings.java \
  joxette-telemetry/src/main/java/com/joxette/telemetry/server/TelemetryServer.java \
  joxette-telemetry/src/test/java/com/joxette/telemetry/server/TelemetrySettingsTest.java \
  joxette-telemetry/src/test/java/com/joxette/telemetry/server/TelemetryServerExtensionsIT.java
git commit -m "joxette-telemetry: install extensions via DuckDbExtensions, TELEMETRY_EXTENSION_BUNDLE/OFFLINE

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 3: Joxette: bundled extensions, warm-up attach, non-localhost IT

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/config/JoxetteProperties.java`, `DuckDBConfig.java`, `joxette-service/src/main/resources/application.yml`
- Modify: `joxette-service/src/main/java/com/joxette/db/DuckLakeManager.java`
- Modify: `joxette-service/src/main/java/com/joxette/telemetry/read/TelemetryQueryClient.java`, `TelemetryReadConfig.java`
- Modify (test support): `joxette-service/src/test/java/com/joxette/telemetry/read/support/TelemetryTestServer.java`
- Create (test support): `joxette-service/src/test/java/com/joxette/telemetry/read/support/DuckDbBundleSeed.java`
- Test: `DuckdbPropertiesTest`, `BundledExtensionsVersionTest`, `TelemetryWarmUpListenerTest`, `TelemetryQueryClientWarmUpIT`, `TelemetryQueryClientNonLocalhostIT`

**Interfaces:**
- Consumes: `DuckDbExtensions` (Task 1); `TelemetryTestServer` (existing).
- Produces:
  - `JoxetteProperties.getDuckdb()` → `getExtensionDirectory()`, `getExtensionBundle()`, `isOffline()` (`joxette.duckdb.extension-directory`, `.extension-bundle`, `.offline`; env `JOXETTE_DUCKDB_EXTENSION-DIRECTORY`, `JOXETTE_DUCKDB_EXTENSION-BUNDLE`, `JOXETTE_DUCKDB_OFFLINE`);
  - the bean `DuckDbExtensions duckDbExtensions(JoxetteProperties)`;
  - `TelemetryQueryClient(Settings, DuckDbExtensions)` (the old constructor delegates with `DuckDbExtensions.defaults()`) and `public void warmUp()`;
  - `TelemetryReadConfig.telemetryWarmUp(TelemetryQueryClient)` → `ApplicationListener<ApplicationReadyEvent>`;
  - `TelemetryTestServer.quackEndpointVia(String host)`;
  - `DuckDbBundleSeed.seed(Path seedDir, Path bundleRoot, String name)`.

- [ ] **Step 1: Write the failing tests.**

`joxette-service/src/test/java/com/joxette/config/DuckdbPropertiesTest.java`:

```java
package com.joxette.config;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class DuckdbPropertiesTest {

    @ParameterizedTest
    @CsvSource({"'', '', false", "/var/lib/duckdb/extensions, /opt/bundle, true"})
    void bindsJoxetteDuckdb(String dir, String bundle, boolean offline) {
        Map<String, String> src = new HashMap<>();
        if (!dir.isEmpty()) src.put("joxette.duckdb.extension-directory", dir);
        if (!bundle.isEmpty()) src.put("joxette.duckdb.extension-bundle", bundle);
        if (offline) src.put("joxette.duckdb.offline", "true");

        JoxetteProperties p = new Binder(new MapConfigurationPropertySource(src))
                .bind("joxette", JoxetteProperties.class).orElseGet(JoxetteProperties::new);

        assertThat(p.getDuckdb().getExtensionDirectory()).isEqualTo(dir);
        assertThat(p.getDuckdb().getExtensionBundle()).isEqualTo(bundle);
        assertThat(p.getDuckdb().isOffline()).isEqualTo(offline);
    }

    /** The exact env names the Helm chart and the operator set. */
    @Test
    void bindsTheChartEnvNames() {
        var env = new SystemEnvironmentPropertySource(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME,
                Map.of("JOXETTE_DUCKDB_EXTENSION-DIRECTORY", "/var/lib/duckdb/extensions",
                        "JOXETTE_DUCKDB_OFFLINE", "true"));

        JoxetteProperties p = new Binder(ConfigurationPropertySources.from(env))
                .bind("joxette", JoxetteProperties.class).get();

        assertThat(p.getDuckdb().getExtensionDirectory()).isEqualTo("/var/lib/duckdb/extensions");
        assertThat(p.getDuckdb().isOffline()).isTrue();
    }
}
```

`joxette-service/src/test/java/com/joxette/db/BundledExtensionsVersionTest.java`:

```java
package com.joxette.db;

import com.joxette.duckdb.DuckDbExtensions;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** duckdb.library.version (root pom) must match the DuckDB the JDBC driver runs, or nothing installs from the bundle. */
class BundledExtensionsVersionTest {

    @Test
    void bundleDirectoryMatchesTheRuntimeDuckDbVersion() throws Exception {
        Path root = Path.of("target/classes", DuckDbExtensions.BUNDLE_RESOURCE);
        assumeTrue(Files.isDirectory(root), "bundle not downloaded (-Dduckdb.bundle.skip=true)");
        try (Connection c = DriverManager.getConnection("jdbc:duckdb:")) {
            String version = DuckDbExtensions.version(c);
            try (Stream<Path> versions = Files.list(root)) {
                assertThat(versions.map(p -> p.getFileName().toString())).containsExactly(version);
            }
            List<Path> platforms;
            try (Stream<Path> s = Files.list(root.resolve(version))) {
                platforms = s.toList();
            }
            assertThat(platforms).hasSize(1);
            try (Stream<Path> files = Files.list(platforms.getFirst())) {
                assertThat(files.map(p -> p.getFileName().toString())).containsExactlyInAnyOrder(
                        "ducklake.duckdb_extension.gz", "httpfs.duckdb_extension.gz", "quack.duckdb_extension.gz");
            }
        }
    }
}
```

`joxette-service/src/test/java/com/joxette/telemetry/read/TelemetryWarmUpListenerTest.java`:

```java
package com.joxette.telemetry.read;

import org.junit.jupiter.api.Test;
import org.springframework.boot.context.event.ApplicationReadyEvent;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class TelemetryWarmUpListenerTest {

    @Test
    void readyEventStartsAWarmUpAttach() {
        TelemetryQueryClient client = mock(TelemetryQueryClient.class);
        new TelemetryReadConfig().telemetryWarmUp(client).onApplicationEvent(mock(ApplicationReadyEvent.class));
        verify(client).warmUp();
    }
}
```

`joxette-service/src/test/java/com/joxette/telemetry/read/support/DuckDbBundleSeed.java`:

```java
package com.joxette.telemetry.read.support;

import com.joxette.duckdb.DuckDbExtensions;

import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.zip.GZIPOutputStream;

/**
 * Builds a host-platform extension bundle for tests: installs online once into {@code seedDir},
 * then lays the binary out as a local repository. (The image bundle is linux-only.)
 */
public final class DuckDbBundleSeed {

    private DuckDbBundleSeed() {}

    public static Path seed(Path seedDir, Path bundleRoot, String name) throws Exception {
        try (Connection c = DriverManager.getConnection("jdbc:duckdb:"); Statement st = c.createStatement()) {
            st.execute("SET extension_directories = ['" + seedDir + "']");
            st.execute("INSTALL " + name);
            String version = DuckDbExtensions.version(c);
            String platform = DuckDbExtensions.platform(c);
            Path src = seedDir.resolve(version).resolve(platform).resolve(name + ".duckdb_extension");
            Path dst = DuckDbExtensions.bundleFile(bundleRoot, version, platform, name);
            Files.createDirectories(dst.getParent());
            try (InputStream in = Files.newInputStream(src);
                 OutputStream out = new GZIPOutputStream(Files.newOutputStream(dst))) {
                in.transferTo(out);
            }
        }
        return bundleRoot;
    }
}
```

In `TelemetryTestServer`, after `quackEndpoint()`, add:

```java
    /** {@code host:port} through any address of this machine; the server binds 0.0.0.0. */
    public String quackEndpointVia(String host) {
        return host + ":" + quackPort;
    }
```

`joxette-service/src/test/java/com/joxette/telemetry/read/TelemetryQueryClientWarmUpIT.java`:

```java
package com.joxette.telemetry.read;

import com.joxette.duckdb.DuckDbExtensions;
import com.joxette.telemetry.read.support.DuckDbBundleSeed;
import com.joxette.telemetry.read.support.TelemetryTestServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.ServerSocket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

class TelemetryQueryClientWarmUpIT {

    static final SqlQuery SNAPSHOT = new SqlQuery(
            "SELECT max(snapshot_id) AS s FROM " + TelemetryQueryClient.ALIAS + ".tlake.snapshots()", Map.of());

    @TempDir
    Path dir;
    TelemetryTestServer telemetry;

    @BeforeEach
    void start() throws Exception {
        telemetry = TelemetryTestServer.start(dir);   // lake files sit next to seed/, bundle/ and ext/
    }

    @AfterEach
    void stop() {
        telemetry.close();
    }

    /** The cold-start fix: a fresh extension directory, no network allowed, first read inside the 5 s timeout. */
    @Test
    void firstReadAfterWarmUpSucceedsOfflineFromTheBundle() throws Exception {
        Path bundle = DuckDbBundleSeed.seed(dir.resolve("seed"), dir.resolve("bundle"), "quack");
        DuckDbExtensions offline = new DuckDbExtensions(Optional.of(dir.resolve("ext")), Optional.of(bundle), true);
        try (TelemetryQueryClient client = new TelemetryQueryClient(new TelemetryQueryClient.Settings(
                true, telemetry.quackEndpoint(), TelemetryTestServer.QUERY_TOKEN, Duration.ofSeconds(5)), offline)) {
            client.warmUp();
            await().atMost(Duration.ofSeconds(10)).until(() -> client.currentAttachment() != null);

            long snapshot = client.query(SNAPSHOT, rs -> {
                rs.next();
                return rs.getLong(1);
            });

            assertThat(snapshot).isGreaterThanOrEqualTo(0L);
        }
        assertThat(dir.resolve("ext")).isDirectoryRecursivelyContaining("glob:**/quack.duckdb_extension");
    }

    @Test
    void warmUpReturnsAtOnceAndNeverThrowsWhenTheStoreIsUnreachable() throws Exception {
        int unused;
        try (ServerSocket s = new ServerSocket(0)) {
            unused = s.getLocalPort();
        }
        try (TelemetryQueryClient client = new TelemetryQueryClient(new TelemetryQueryClient.Settings(
                true, "localhost:" + unused, TelemetryTestServer.QUERY_TOKEN, Duration.ofSeconds(1)))) {
            assertTimeoutPreemptively(Duration.ofMillis(500), client::warmUp);
            await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(5))
                    .until(() -> client.currentAttachment() == null);
        }
    }

    @Test
    void warmUpIsANoOpWhenTheReadSideIsDisabled() {
        try (TelemetryQueryClient client = new TelemetryQueryClient(new TelemetryQueryClient.Settings(
                false, telemetry.quackEndpoint(), TelemetryTestServer.QUERY_TOKEN, Duration.ofSeconds(5)))) {
            client.warmUp();
            await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(3))
                    .until(() -> client.currentAttachment() == null);
        }
    }
}
```

`joxette-service/src/test/java/com/joxette/telemetry/read/TelemetryQueryClientNonLocalhostIT.java`:

```java
package com.joxette.telemetry.read;

import com.joxette.telemetry.read.support.TelemetryTestServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.net.SocketException;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Every other IT attached to "localhost", which the Quack client treats specially, so the missing
 * DISABLE_SSL was invisible. Attach by a non-loopback address instead.
 */
class TelemetryQueryClientNonLocalhostIT {

    @TempDir
    Path dir;
    TelemetryTestServer telemetry;
    String host;

    @BeforeEach
    void start() throws Exception {
        host = nonLoopbackIpv4().orElse(null);
        assumeTrue(host != null, "no non-loopback IPv4 interface on this machine");
        telemetry = TelemetryTestServer.start(dir);
    }

    @AfterEach
    void stop() {
        if (telemetry != null) telemetry.close();
    }

    @Test
    void attachesByANonLocalhostAddress() {
        try (TelemetryQueryClient client = new TelemetryQueryClient(new TelemetryQueryClient.Settings(
                true, telemetry.quackEndpointVia(host), TelemetryTestServer.QUERY_TOKEN, Duration.ofSeconds(10)))) {
            long snapshot = client.query(TelemetryQueryClientWarmUpIT.SNAPSHOT, rs -> {
                rs.next();
                return rs.getLong(1);
            });
            assertThat(snapshot).isGreaterThanOrEqualTo(0L);
        }
    }

    /** Control: the same attach without DISABLE_SSL must not succeed, or this IT would not catch the regression. */
    @Test
    void withoutDisableSslTheSameAttachDoesNotSucceed() throws Exception {
        Connection c = DriverManager.getConnection("jdbc:duckdb:");
        try (Statement st = c.createStatement()) {
            st.execute("INSTALL quack");
            st.execute("LOAD quack");
        }
        String attach = "ATTACH 'quack:" + telemetry.quackEndpointVia(host) + "' AS tel (TOKEN '"
                + TelemetryTestServer.QUERY_TOKEN + "')";
        CompletableFuture<Void> f = CompletableFuture.runAsync(() -> {
            try (Statement st = c.createStatement()) {
                st.execute(attach);
            } catch (SQLException e) {
                throw new CompletionException(e);
            }
        }, Executors.newVirtualThreadPerTaskExecutor());

        // TLS against the plaintext server either fails or hangs; it must never attach.
        assertThatThrownBy(() -> f.get(5, TimeUnit.SECONDS))
                .isInstanceOfAny(ExecutionException.class, TimeoutException.class);
        // On a hang the native call still owns c: leave it to JVM exit instead of closing it under the call.
        if (f.isDone()) c.close();
    }

    static Optional<String> nonLoopbackIpv4() throws SocketException {
        return NetworkInterface.networkInterfaces()
                .filter(TelemetryQueryClientNonLocalhostIT::usable)
                .flatMap(NetworkInterface::inetAddresses)
                .filter(a -> a instanceof Inet4Address && !a.isLoopbackAddress() && !a.isLinkLocalAddress())
                .map(InetAddress::getHostAddress)
                .findFirst();
    }

    private static boolean usable(NetworkInterface n) {
        try {
            return n.isUp() && !n.isLoopback() && !n.isVirtual();
        } catch (SocketException e) {
            return false;
        }
    }
}
```

- [ ] **Step 2: Run them and confirm they fail.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -pl joxette-service -am test -Dtest='DuckdbPropertiesTest,BundledExtensionsVersionTest,TelemetryWarmUpListenerTest,TelemetryQueryClientWarmUpIT,TelemetryQueryClientNonLocalhostIT' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: `COMPILATION ERROR` … `cannot find symbol … method getDuckdb()` (and `warmUp()`, `telemetryWarmUp`).

- [ ] **Step 3: Properties.** In `JoxetteProperties`, add the field `private Duckdb duckdb = new Duckdb();` after `private Telemetry telemetry = new Telemetry();`. Next to the `Telemetry` class, add:

```java
    // -----------------------------------------------------------------------
    // DuckDB extensions (see com.joxette.duckdb.DuckDbExtensions)
    // -----------------------------------------------------------------------

    public static class Duckdb {
        /** Writable directory DuckDB installs extensions into. Empty: DuckDB's default (~/.duckdb/extensions). */
        private String extensionDirectory = "";
        /** Local extension repository to install from. Empty: the image's bundled duckdb-extensions directory, if any. */
        private String extensionBundle = "";
        /** Never download extensions: only installed and bundled ones are used (air-gapped clusters). */
        private boolean offline = false;

        public String getExtensionDirectory() { return extensionDirectory; }
        public void setExtensionDirectory(String extensionDirectory) { this.extensionDirectory = extensionDirectory; }

        public String getExtensionBundle() { return extensionBundle; }
        public void setExtensionBundle(String extensionBundle) { this.extensionBundle = extensionBundle; }

        public boolean isOffline() { return offline; }
        public void setOffline(boolean offline) { this.offline = offline; }
    }
```

and, next to `getTelemetry()`:

```java
    public Duckdb getDuckdb() { return duckdb; }
    public void setDuckdb(Duckdb duckdb) { this.duckdb = duckdb; }
```

In `application.yml`, directly before `  # OpenTelemetry export (see management.tracing / management.otlp above).` (still under `joxette:`), add:

```yaml
  # DuckDB extensions: installed ones are loaded, else the image bundle (ducklake, httpfs, quack),
  # else the network unless offline. Helm/operator set the directory to an emptyDir.
  duckdb:
    extension-directory: ""
    extension-bundle: ""
    offline: false
```

- [ ] **Step 4: Bean and catalog.** In `DuckDBConfig`, add `import com.joxette.duckdb.DuckDbExtensions;` and:

```java
    /** How DuckDB extensions are installed: installed, then the image bundle, then the network unless offline. */
    @Bean
    public DuckDbExtensions duckDbExtensions(JoxetteProperties properties) {
        JoxetteProperties.Duckdb d = properties.getDuckdb();
        return DuckDbExtensions.of(d.getExtensionDirectory(), d.getExtensionBundle(), d.isOffline());
    }
```

In `DuckLakeManager`:
- add `import com.joxette.duckdb.DuckDbExtensions;` and `import org.springframework.beans.factory.annotation.Autowired;`;
- add the field `private final DuckDbExtensions extensions;`;
- replace the constructor with:

```java
    /** Tests and tools: DuckDB's default extension directory, classpath bundle, online fallback. */
    public DuckLakeManager(Connection connection, JoxetteProperties properties) {
        this(connection, properties, DuckDbExtensions.defaults());
    }

    @Autowired
    public DuckLakeManager(Connection connection, JoxetteProperties properties, DuckDbExtensions extensions) {
        this.connection = connection;
        this.properties = properties;
        this.extensions = extensions;
    }
```

- in `initialize()`, replace the two `try` blocks that execute `INSTALL ducklake` and `LOAD ducklake` with:

```java
        // extension_directories is per DuckDB instance: this covers the main connection and every duplicate()
        extensions.configure(connection);
        extensions.ensure(connection, "ducklake", null);
        if (usesRemoteStorage()) {
            extensions.ensure(connection, "httpfs", null);
        }
```

- add:

```java
    /** Object storage over httpfs: an S3 endpoint override or a remote data path. */
    private boolean usesRemoteStorage() {
        String p = String.valueOf(properties.getCatalog().getObjectStoragePath());
        return properties.getS3().hasEndpoint()
                || p.startsWith("s3://") || p.startsWith("s3a://") || p.startsWith("gs://")
                || p.startsWith("gcs://") || p.startsWith("r2://")
                || p.startsWith("http://") || p.startsWith("https://");
    }
```

- in `startQuackServerIfEnabled()`, replace the two `try` blocks that execute `INSTALL quack` / `LOAD quack` (and log `INSTALL quack: ok` / `LOAD quack: ok`) with `extensions.ensure(connection, "quack", null);`.

- [ ] **Step 5: Query client.** In `TelemetryQueryClient`:
- add `import com.joxette.duckdb.DuckDbExtensions;` and `import java.util.concurrent.RejectedExecutionException;`;
- add the field `private final DuckDbExtensions extensions;`;
- replace the constructor with:

```java
    public TelemetryQueryClient(Settings settings) {
        this(settings, DuckDbExtensions.defaults());
    }

    public TelemetryQueryClient(Settings settings, DuckDbExtensions extensions) {
        this.settings = settings;
        this.extensions = extensions;
    }
```

- replace the body of `attach()` with:

```java
    private DuckDBConnection attach() throws SQLException {
        DuckDBConnection c = (DuckDBConnection) DriverManager.getConnection("jdbc:duckdb:");
        try {
            try (Statement st = c.createStatement()) {
                st.execute("SET TimeZone = 'UTC'");
            }
            // a new in-memory DuckDB instance: select its extension directory, then quack from the bundle
            extensions.configure(c);
            extensions.ensure(c, "quack", null);
            try (Statement st = c.createStatement()) {
                st.execute(attachStatement(settings));
            }
            log.info("Telemetry query client attached quack:{}", settings.endpoint());
            return c;
        } catch (SQLException | RuntimeException e) {
            closeQuietly(c);
            throw e;
        }
    }
```

- add after `query(...)`:

```java
    /**
     * Attaches in the background so the first read does not pay for installing quack and the Quack
     * handshake. Returns at once and never throws; a failure is logged and the next query attaches
     * as usual. Not bounded by the query timeout, so a slow first install cannot become a user's 503.
     */
    public void warmUp() {
        if (!settings.enabled() || closed) return;
        try {
            executor.execute(() -> {
                try {
                    Attachment a = attachment();
                    if (closed && base.compareAndSet(a, null)) closeQuietly(a.conn());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } catch (SQLException | RuntimeException e) {
                    log.warn("Telemetry warm-up attach to quack:{} failed; reads will retry: {}",
                            settings.endpoint(), firstLine(e));
                }
            });
        } catch (RejectedExecutionException e) {
            // closed concurrently: nothing to warm up
        }
    }
```

- [ ] **Step 6: Wiring.** In `TelemetryReadConfig`, add the imports `com.joxette.duckdb.DuckDbExtensions`, `org.springframework.beans.factory.ObjectProvider`, `org.springframework.boot.context.event.ApplicationReadyEvent` and `org.springframework.context.ApplicationListener`. Replace the `telemetryQueryClient` bean and add the listener:

```java
    @Bean(destroyMethod = "close")
    TelemetryQueryClient telemetryQueryClient(JoxetteProperties properties, ObjectProvider<DuckDbExtensions> extensions) {
        return new TelemetryQueryClient(TelemetryQueryClient.Settings.from(properties.getTelemetry().getQuery()),
                extensions.getIfAvailable(DuckDbExtensions::defaults));
    }

    /** Non-blocking warm-up attach once the app is ready; it never delays or fails startup. */
    @Bean
    ApplicationListener<ApplicationReadyEvent> telemetryWarmUp(TelemetryQueryClient client) {
        return event -> client.warmUp();
    }
```

- [ ] **Step 7: Run the tests and confirm they pass.**
Run: same command as Step 2.
Expected: `Tests run: 10, Failures: 0, Errors: 0`. On a host without a non-loopback IPv4 interface, `Skipped: 2`. `TelemetryQueryClientWarmUpIT` logs `DuckDB extension quack loaded (BUNDLE)`.

- [ ] **Step 8: Regression run of the touched areas.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -pl joxette-service -am test -Dtest='DuckLakeManagerTest,EmbeddedCatalogIntegrationTest,QuackCatalogIntegrationTest,VariantProbeTest,TelemetryQueryClientIT,TelemetryQueryClientAttachTest,TelemetryQueryClientWedgeTest,TelemetryReadSideIT' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: `Failures: 0, Errors: 0`.

- [ ] **Step 9: Commit.**
```bash
git add joxette-service/src/main/java/com/joxette/config/JoxetteProperties.java \
  joxette-service/src/main/java/com/joxette/config/DuckDBConfig.java \
  joxette-service/src/main/resources/application.yml \
  joxette-service/src/main/java/com/joxette/db/DuckLakeManager.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/TelemetryQueryClient.java \
  joxette-service/src/main/java/com/joxette/telemetry/read/TelemetryReadConfig.java \
  joxette-service/src/test/java/com/joxette/config/DuckdbPropertiesTest.java \
  joxette-service/src/test/java/com/joxette/db/BundledExtensionsVersionTest.java \
  joxette-service/src/test/java/com/joxette/telemetry/read/TelemetryWarmUpListenerTest.java \
  joxette-service/src/test/java/com/joxette/telemetry/read/TelemetryQueryClientWarmUpIT.java \
  joxette-service/src/test/java/com/joxette/telemetry/read/TelemetryQueryClientNonLocalhostIT.java \
  joxette-service/src/test/java/com/joxette/telemetry/read/support/DuckDbBundleSeed.java \
  joxette-service/src/test/java/com/joxette/telemetry/read/support/TelemetryTestServer.java
git commit -m "Fix Quack cold start: bundled quack + non-blocking warm-up attach; non-localhost attach IT

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 4: Helm: helm-unittest, telemetry store StatefulSet, Service and Secret

**Files:**
- Modify: `deploy/helm/joxette/.helmignore`, `values.yaml`, `templates/_helpers.tpl`
- Create: `templates/telemetry-secret.yaml`, `templates/telemetry-statefulset.yaml`, `templates/telemetry-service.yaml`
- Test: `deploy/helm/joxette/tests/values/telemetry.yaml`, `deploy/helm/joxette/tests/telemetry_store_test.yaml`

**Interfaces:**
- Produces these helpers:
  - `joxette.telemetry.fullname`, `joxette.collector.fullname`;
  - `joxette.telemetry.selectorLabels`, `joxette.telemetry.labels`, `joxette.collector.selectorLabels`, `joxette.collector.labels`;
  - `joxette.telemetry.clientLabels`, `joxette.telemetry.authSecret`;
  - `joxette.telemetry.image`, `joxette.collector.image`;
  - `joxette.telemetry.s3Endpoint`, `joxette.telemetry.s3Region`, `joxette.telemetry.s3Secret`, `joxette.telemetry.validate`.
- Produces the values `telemetry.*` and `joxette.enabled` (the latter is consumed in Task 6).

- [ ] **Step 1: Install helm-unittest.**
Run: `helm plugin install https://github.com/helm-unittest/helm-unittest.git --version v1.2.1 --verify=false && helm plugin list`
Expected: a row `unittest  1.2.1 …`. If it is already installed, `helm plugin list` shows it, and the install reports that it exists.

- [ ] **Step 2: Ignore tests when packaging.** Append to `deploy/helm/joxette/.helmignore`:

```
# helm-unittest suites (helm unittest deploy/helm/joxette)
tests/
```

- [ ] **Step 3: Write the failing suite.** `deploy/helm/joxette/tests/values/telemetry.yaml`:

```yaml
objectStore:
  endpoint: http://rustfs:9000
  existingSecret: joxette-s3
telemetry:
  enabled: true
```

`deploy/helm/joxette/tests/telemetry_store_test.yaml`:

```yaml
suite: telemetry store (StatefulSet, Service, Secret)
templates:
  - templates/telemetry-statefulset.yaml
  - templates/telemetry-service.yaml
  - templates/telemetry-secret.yaml
release:
  name: joxette
  namespace: joxette
tests:
  - it: renders nothing while telemetry is disabled
    asserts:
      - hasDocuments:
          count: 0

  - it: runs one replica as the Paketo user with fsGroup 1001 for its PVC
    template: templates/telemetry-statefulset.yaml
    values: [values/telemetry.yaml]
    asserts:
      - isKind:
          of: StatefulSet
      - equal:
          path: metadata.name
          value: joxette-telemetry
      - equal:
          path: spec.replicas
          value: 1
      - equal:
          path: spec.selector.matchLabels
          value:
            app.kubernetes.io/name: joxette-telemetry
            app.kubernetes.io/instance: joxette
      - equal:
          path: spec.template.spec.securityContext
          value:
            runAsNonRoot: true
            runAsUser: 1002
            runAsGroup: 1001
            fsGroup: 1001
            fsGroupChangePolicy: OnRootMismatch
            seccompProfile:
              type: RuntimeDefault
      - equal:
          path: spec.template.spec.automountServiceAccountToken
          value: false
      - equal:
          path: spec.template.spec.terminationGracePeriodSeconds
          value: 30
      - equal:
          path: spec.volumeClaimTemplates[0].metadata.name
          value: data
      - equal:
          path: spec.volumeClaimTemplates[0].spec.resources.requests.storage
          value: 10Gi
      - contains:
          path: spec.template.spec.containers[0].volumeMounts
          content:
            name: data
            mountPath: /data

  - it: probes over HTTP on the admin port because the image has no shell
    template: templates/telemetry-statefulset.yaml
    values: [values/telemetry.yaml]
    asserts:
      - equal:
          path: spec.template.spec.containers[0].startupProbe.httpGet
          value:
            path: /health
            port: admin
      - equal:
          path: spec.template.spec.containers[0].livenessProbe.httpGet
          value:
            path: /health
            port: admin
      - equal:
          path: spec.template.spec.containers[0].readinessProbe.httpGet
          value:
            path: /health
            port: admin
      - equal:
          path: spec.template.spec.containers[0].ports
          value:
            - name: otlp
              containerPort: 4318
              protocol: TCP
            - name: quack
              containerPort: 9494
              protocol: TCP
            - name: admin
              containerPort: 9464
              protocol: TCP

  - it: reads tokens from the generated Secret and S3 from objectStore
    template: templates/telemetry-statefulset.yaml
    values: [values/telemetry.yaml]
    asserts:
      - contains:
          path: spec.template.spec.containers[0].env
          content:
            name: TELEMETRY_CATALOG_PATH
            value: /data/telemetry.ducklake
      - contains:
          path: spec.template.spec.containers[0].env
          content:
            name: TELEMETRY_DATA_PATH
            value: s3://joxette-telemetry/lake/
      - contains:
          path: spec.template.spec.containers[0].env
          content:
            name: TELEMETRY_EXTENSION_DIRECTORY
            value: /data/duckdb-extensions
      - contains:
          path: spec.template.spec.containers[0].env
          content:
            name: TELEMETRY_EXTENSION_OFFLINE
            value: "false"
      - contains:
          path: spec.template.spec.containers[0].env
          content:
            name: TELEMETRY_INGEST_TOKEN
            valueFrom:
              secretKeyRef:
                name: joxette-telemetry-auth
                key: ingest-token
      - contains:
          path: spec.template.spec.containers[0].env
          content:
            name: TELEMETRY_QUERY_TOKEN
            valueFrom:
              secretKeyRef:
                name: joxette-telemetry-auth
                key: query-token
      - contains:
          path: spec.template.spec.containers[0].env
          content:
            name: TELEMETRY_S3_ENDPOINT
            value: http://rustfs:9000
      - contains:
          path: spec.template.spec.containers[0].env
          content:
            name: TELEMETRY_S3_REGION
            value: us-east-1
      - contains:
          path: spec.template.spec.containers[0].env
          content:
            name: TELEMETRY_S3_ACCESS_KEY
            valueFrom:
              secretKeyRef:
                name: joxette-s3
                key: access-key
      - contains:
          path: spec.template.spec.containers[0].env
          content:
            name: TELEMETRY_S3_SECRET_KEY
            valueFrom:
              secretKeyRef:
                name: joxette-s3
                key: secret-key

  - it: maps retention, housekeeping and offline values to env
    template: templates/telemetry-statefulset.yaml
    values: [values/telemetry.yaml]
    set:
      telemetry.store.retention.spansDays: 7
      telemetry.store.retention.metricsDays: 30
      telemetry.store.retention.maintenanceDays: 400
      telemetry.store.retention.logsDays: 3
      telemetry.store.housekeepingIntervalMinutes: 15
      duckdb.offline: true
    asserts:
      - contains:
          path: spec.template.spec.containers[0].env
          content: { name: TELEMETRY_RETENTION_SPANS_DAYS, value: "7" }
      - contains:
          path: spec.template.spec.containers[0].env
          content: { name: TELEMETRY_RETENTION_METRICS_DAYS, value: "30" }
      - contains:
          path: spec.template.spec.containers[0].env
          content: { name: TELEMETRY_RETENTION_MAINTENANCE_DAYS, value: "400" }
      - contains:
          path: spec.template.spec.containers[0].env
          content: { name: TELEMETRY_RETENTION_LOGS_DAYS, value: "3" }
      - contains:
          path: spec.template.spec.containers[0].env
          content: { name: TELEMETRY_HOUSEKEEPING_INTERVAL_MINUTES, value: "15" }
      - contains:
          path: spec.template.spec.containers[0].env
          content: { name: TELEMETRY_EXTENSION_OFFLINE, value: "true" }

  - it: prefers telemetry.store.objectStore over objectStore
    template: templates/telemetry-statefulset.yaml
    values: [values/telemetry.yaml]
    set:
      telemetry.store.objectStore.endpoint: https://s3.eu-west-1.amazonaws.com
      telemetry.store.objectStore.region: eu-west-1
      telemetry.store.objectStore.existingSecret: telemetry-s3
    asserts:
      - contains:
          path: spec.template.spec.containers[0].env
          content: { name: TELEMETRY_S3_ENDPOINT, value: "https://s3.eu-west-1.amazonaws.com" }
      - contains:
          path: spec.template.spec.containers[0].env
          content: { name: TELEMETRY_S3_REGION, value: eu-west-1 }
      - contains:
          path: spec.template.spec.containers[0].env
          content:
            name: TELEMETRY_S3_ACCESS_KEY
            valueFrom:
              secretKeyRef:
                name: telemetry-s3
                key: access-key

  - it: refuses an S3 data path without an endpoint and credentials
    template: templates/telemetry-statefulset.yaml
    set:
      telemetry.enabled: true
    asserts:
      - failedTemplate:
          errorMessage: "telemetry.store.dataPath is on S3: set telemetry.store.objectStore.endpoint and .existingSecret (or objectStore.endpoint and objectStore.existingSecret). joxette-telemetry configures S3 only when TELEMETRY_S3_ENDPOINT is set, and then needs access-key/secret-key."

  - it: refuses a retention below one day
    template: templates/telemetry-statefulset.yaml
    values: [values/telemetry.yaml]
    set:
      telemetry.store.retention.spansDays: 0
    asserts:
      - failedTemplate:
          errorMessage: "telemetry.store.retention.spansDays must be a positive integer (days)"

  - it: keeps the telemetry Service ClusterIP even when the Joxette Service is a LoadBalancer
    template: templates/telemetry-service.yaml
    values: [values/telemetry.yaml]
    set:
      service.type: LoadBalancer
    asserts:
      - equal:
          path: spec.type
          value: ClusterIP
      - equal:
          path: spec.selector
          value:
            app.kubernetes.io/name: joxette-telemetry
            app.kubernetes.io/instance: joxette
      - lengthEqual:
          path: spec.ports
          count: 3

  - it: generates 32-character tokens and keeps the Secret on uninstall
    template: templates/telemetry-secret.yaml
    values: [values/telemetry.yaml]
    asserts:
      - isKind:
          of: Secret
      - equal:
          path: metadata.name
          value: joxette-telemetry-auth
      - equal:
          path: metadata.annotations["helm.sh/resource-policy"]
          value: keep
      - matchRegex:
          path: data["ingest-token"]
          pattern: ^[A-Za-z0-9]{32}$
          decodeBase64: true
      - matchRegex:
          path: data["query-token"]
          pattern: ^[A-Za-z0-9]{32}$
          decodeBase64: true

  - it: renders no Secret when an existing one is named
    template: templates/telemetry-secret.yaml
    values: [values/telemetry.yaml]
    set:
      telemetry.auth.existingSecret: my-telemetry-tokens
    asserts:
      - hasDocuments:
          count: 0

  - it: points the store at an existing token Secret
    template: templates/telemetry-statefulset.yaml
    values: [values/telemetry.yaml]
    set:
      telemetry.auth.existingSecret: my-telemetry-tokens
    asserts:
      - contains:
          path: spec.template.spec.containers[0].env
          content:
            name: TELEMETRY_QUERY_TOKEN
            valueFrom:
              secretKeyRef:
                name: my-telemetry-tokens
                key: query-token
```

- [ ] **Step 4: Run it and confirm it fails.**
Run: `helm unittest deploy/helm/joxette -f 'tests/telemetry_store_test.yaml'`
Expected: `FAIL` with `template "templates/telemetry-statefulset.yaml" not exists or not selected in test suite`.

- [ ] **Step 5: Values.** Append to `deploy/helm/joxette/values.yaml`:

```yaml

# ----------------------------------------------------------------------------
# Joxette workload switch. false renders only the telemetry stack below, for
# clusters whose Joxette pods joxette-operator manages (JoxetteCluster
# spec.telemetry). Leave serviceMonitor / monitoring.prometheusRule off then.
# ----------------------------------------------------------------------------
joxette:
  enabled: true

# Pod security for Joxette pods. The buildpack (Paketo) image runs as uid 1002,
# gid 1001; fsGroup makes the catalog PVC writable without a chown step.
podSecurityContext:
  runAsNonRoot: true
  runAsUser: 1002
  runAsGroup: 1001
  fsGroup: 1001
  fsGroupChangePolicy: OnRootMismatch
containerSecurityContext:
  allowPrivilegeEscalation: false
  capabilities:
    drop: [ALL]

# DuckDB extensions. The images bundle ducklake, httpfs and quack and install them
# from the bundle into this emptyDir at startup, without network access. offline
# forbids any download (air-gapped clusters); it also applies to joxette-telemetry,
# whose community `otlp` extension must then already be on its PVC
# (docs/telemetry.md, "Air-gapped clusters").
duckdb:
  extensionDirectory: /var/lib/duckdb/extensions
  offline: false

# ----------------------------------------------------------------------------
# Telemetry pipeline (docs/telemetry.md): Joxette --OTLP--> Collector -->
# joxette-telemetry (own DuckLake) <--Quack-- Joxette read side. Off by default.
# ----------------------------------------------------------------------------
telemetry:
  enabled: false
  otlp:
    # Also export WARN+ / traced log records.
    logs: false
  query:
    timeout: 5s
  auth:
    # Secret with keys `ingest-token` and `query-token`, each at least 16 characters.
    # Empty: the chart creates <fullname>-telemetry-auth with random 32-character
    # tokens, kept across upgrades and on uninstall. The query token is an admin
    # credential (Quack does not scope tokens).
    existingSecret: ""
  store:
    image:
      repository: ghcr.io/schrepfler/joxette-telemetry
      # Defaults to .Chart.AppVersion when empty.
      tag: ""
      pullPolicy: IfNotPresent
    dataPath: "s3://joxette-telemetry/lake/"
    # S3 for the telemetry lake. Empty fields fall back to objectStore.*. With an
    # s3:// dataPath an endpoint and an existingSecret are required: joxette-telemetry
    # configures S3 only when TELEMETRY_S3_ENDPOINT is set.
    objectStore:
      endpoint: ""
      region: ""
      existingSecret: ""
    retention:
      spansDays: 30
      metricsDays: 90
      maintenanceDays: 365
      logsDays: 14
    housekeepingIntervalMinutes: 60
    persistence:
      size: 10Gi
      storageClass: ""
    resources:
      requests: { cpu: 250m, memory: 2Gi }
      limits: { memory: 2Gi }
    # Shutdown commits buffered OTLP data; 30 s or more.
    terminationGracePeriodSeconds: 30
    # x 5 s. The first start installs the otlp extension from the network.
    startupFailureThreshold: 60
  collector:
    image:
      repository: otel/opentelemetry-collector-contrib
      tag: "0.165.0"
      pullPolicy: IfNotPresent
    persistence:
      # file_storage max_size is 2 GiB (the spec cap); the rest is bbolt headroom.
      size: 3Gi
      storageClass: ""
    resources:
      requests: { cpu: 200m, memory: 512Mi }
      limits: { memory: 512Mi }
    # Soft Go heap limit below the container limit, so memory_limiter acts first.
    goMemLimit: 400MiB
  networkPolicy:
    # The Quack link is plaintext and its token is an admin credential: keep this on.
    enabled: true
    # matchLabels of a namespaceSelector whose pods (with the client labels) may
    # also connect, e.g. { kubernetes.io/metadata.name: joxette-prod }.
    clientNamespaceSelector: {}
    # NetworkPolicy peers allowed to scrape joxette-telemetry :9464 (e.g. Prometheus).
    metricsFrom: []
```

- [ ] **Step 6: Helpers.** Append to `templates/_helpers.tpl`:

```
{{/*
==============================================================================
Telemetry stack (spec 2026-12-03, rollout 4). Its own name labels keep the
Joxette selectors (app.kubernetes.io/name=joxette) and pekko discovery away
from telemetry pods.
==============================================================================
*/}}
{{- define "joxette.telemetry.fullname" -}}
{{- printf "%s-telemetry" (include "joxette.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "joxette.collector.fullname" -}}
{{- printf "%s-otel-collector" (include "joxette.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "joxette.telemetry.selectorLabels" -}}
app.kubernetes.io/name: joxette-telemetry
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "joxette.telemetry.labels" -}}
helm.sh/chart: {{ include "joxette.chart" . }}
{{ include "joxette.telemetry.selectorLabels" . }}
app.kubernetes.io/part-of: joxette
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "joxette.collector.selectorLabels" -}}
app.kubernetes.io/name: joxette-otel-collector
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "joxette.collector.labels" -}}
helm.sh/chart: {{ include "joxette.chart" . }}
{{ include "joxette.collector.selectorLabels" . }}
app.kubernetes.io/part-of: joxette
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{/*
Labels the telemetry NetworkPolicies admit. Pod templates only, never selectors
(selectors are immutable).
*/}}
{{- define "joxette.telemetry.clientLabels" -}}
{{- if .Values.telemetry.enabled -}}
telemetry.joxette.io/query-client: "true"
telemetry.joxette.io/otlp-client: "true"
{{- end -}}
{{- end -}}

{{- define "joxette.telemetry.authSecret" -}}
{{- default (printf "%s-auth" (include "joxette.telemetry.fullname" .)) .Values.telemetry.auth.existingSecret -}}
{{- end -}}

{{- define "joxette.telemetry.image" -}}
{{- $tag := .Values.telemetry.store.image.tag | default .Chart.AppVersion -}}
{{- printf "%s:%s" .Values.telemetry.store.image.repository $tag -}}
{{- end -}}

{{- define "joxette.collector.image" -}}
{{- printf "%s:%s" .Values.telemetry.collector.image.repository .Values.telemetry.collector.image.tag -}}
{{- end -}}

{{/* Telemetry lake S3: telemetry.store.objectStore.* falling back to objectStore.*. */}}
{{- define "joxette.telemetry.s3Endpoint" -}}
{{- default .Values.objectStore.endpoint .Values.telemetry.store.objectStore.endpoint -}}
{{- end -}}

{{- define "joxette.telemetry.s3Region" -}}
{{- default .Values.objectStore.region .Values.telemetry.store.objectStore.region -}}
{{- end -}}

{{- define "joxette.telemetry.s3Secret" -}}
{{- default .Values.objectStore.existingSecret .Values.telemetry.store.objectStore.existingSecret -}}
{{- end -}}

{{- define "joxette.telemetry.validate" -}}
{{- if .Values.telemetry.enabled -}}
  {{- if hasPrefix "s3://" .Values.telemetry.store.dataPath -}}
    {{- if or (not (include "joxette.telemetry.s3Endpoint" .)) (not (include "joxette.telemetry.s3Secret" .)) -}}
      {{- fail "telemetry.store.dataPath is on S3: set telemetry.store.objectStore.endpoint and .existingSecret (or objectStore.endpoint and objectStore.existingSecret). joxette-telemetry configures S3 only when TELEMETRY_S3_ENDPOINT is set, and then needs access-key/secret-key." -}}
    {{- end -}}
  {{- end -}}
  {{- range $k, $v := .Values.telemetry.store.retention -}}
    {{- if lt (int $v) 1 -}}
      {{- fail (printf "telemetry.store.retention.%s must be a positive integer (days)" $k) -}}
    {{- end -}}
  {{- end -}}
{{- end -}}
{{- end -}}
```

- [ ] **Step 7: Templates.** `templates/telemetry-secret.yaml`:

```yaml
{{- if and .Values.telemetry.enabled (not .Values.telemetry.auth.existingSecret) }}
{{- $name := include "joxette.telemetry.authSecret" . }}
{{- $existing := lookup "v1" "Secret" .Release.Namespace $name }}
{{- /*
Ingest and query tokens: 32 alphanumerics, above joxette-telemetry's 16-character
minimum. lookup keeps them stable across `helm upgrade`; resource-policy keep stops
`helm uninstall` from rotating credentials the Collector and Joxette hold. The
query token is an admin credential (Quack does not scope tokens).
*/}}
apiVersion: v1
kind: Secret
metadata:
  name: {{ $name }}
  labels:
    {{- include "joxette.telemetry.labels" . | nindent 4 }}
  annotations:
    helm.sh/resource-policy: keep
type: Opaque
data:
  {{- if and $existing $existing.data (index $existing.data "ingest-token") (index $existing.data "query-token") }}
  ingest-token: {{ index $existing.data "ingest-token" }}
  query-token: {{ index $existing.data "query-token" }}
  {{- else }}
  ingest-token: {{ randAlphaNum 32 | b64enc }}
  query-token: {{ randAlphaNum 32 | b64enc }}
  {{- end }}
{{- end }}
```

`templates/telemetry-statefulset.yaml`:

```yaml
{{- if .Values.telemetry.enabled }}
{{- include "joxette.telemetry.validate" . }}
{{- $s3Endpoint := include "joxette.telemetry.s3Endpoint" . }}
{{- $s3Secret := include "joxette.telemetry.s3Secret" . }}
{{- $auth := include "joxette.telemetry.authSecret" . }}
{{- /*
joxette-telemetry: OTLP receiver + Quack read server over its own DuckLake.
One replica: it is the single writer of its catalog file. The PVC holds the
catalog and the DuckDB extension directory (the community otlp extension is
installed there once). fsGroup 1001 replaces the compose chown step.
*/}}
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: {{ include "joxette.telemetry.fullname" . }}
  labels:
    {{- include "joxette.telemetry.labels" . | nindent 4 }}
spec:
  serviceName: {{ include "joxette.telemetry.fullname" . }}
  replicas: 1
  selector:
    matchLabels:
      {{- include "joxette.telemetry.selectorLabels" . | nindent 6 }}
  template:
    metadata:
      labels:
        {{- include "joxette.telemetry.labels" . | nindent 8 }}
    spec:
      automountServiceAccountToken: false
      terminationGracePeriodSeconds: {{ .Values.telemetry.store.terminationGracePeriodSeconds }}
      securityContext:
        runAsNonRoot: true
        runAsUser: 1002
        runAsGroup: 1001
        fsGroup: 1001
        fsGroupChangePolicy: OnRootMismatch
        seccompProfile:
          type: RuntimeDefault
      {{- with .Values.imagePullSecrets }}
      imagePullSecrets:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      containers:
        - name: telemetry
          image: {{ include "joxette.telemetry.image" . }}
          imagePullPolicy: {{ .Values.telemetry.store.image.pullPolicy }}
          securityContext:
            allowPrivilegeEscalation: false
            capabilities:
              drop: [ALL]
          ports:
            - name: otlp
              containerPort: 4318
              protocol: TCP
            - name: quack
              containerPort: 9494
              protocol: TCP
            - name: admin
              containerPort: 9464
              protocol: TCP
          env:
            - name: TELEMETRY_CATALOG_PATH
              value: /data/telemetry.ducklake
            - name: TELEMETRY_DATA_PATH
              value: {{ .Values.telemetry.store.dataPath | quote }}
            - name: TELEMETRY_EXTENSION_DIRECTORY
              value: /data/duckdb-extensions
            - name: TELEMETRY_EXTENSION_OFFLINE
              value: {{ .Values.duckdb.offline | quote }}
            - name: TELEMETRY_INGEST_TOKEN
              valueFrom:
                secretKeyRef:
                  name: {{ $auth }}
                  key: ingest-token
            - name: TELEMETRY_QUERY_TOKEN
              valueFrom:
                secretKeyRef:
                  name: {{ $auth }}
                  key: query-token
            - name: TELEMETRY_RETENTION_SPANS_DAYS
              value: {{ .Values.telemetry.store.retention.spansDays | quote }}
            - name: TELEMETRY_RETENTION_METRICS_DAYS
              value: {{ .Values.telemetry.store.retention.metricsDays | quote }}
            - name: TELEMETRY_RETENTION_MAINTENANCE_DAYS
              value: {{ .Values.telemetry.store.retention.maintenanceDays | quote }}
            - name: TELEMETRY_RETENTION_LOGS_DAYS
              value: {{ .Values.telemetry.store.retention.logsDays | quote }}
            - name: TELEMETRY_HOUSEKEEPING_INTERVAL_MINUTES
              value: {{ .Values.telemetry.store.housekeepingIntervalMinutes | quote }}
            {{- if $s3Endpoint }}
            - name: TELEMETRY_S3_ENDPOINT
              value: {{ $s3Endpoint | quote }}
            - name: TELEMETRY_S3_REGION
              value: {{ include "joxette.telemetry.s3Region" . | quote }}
            - name: TELEMETRY_S3_ACCESS_KEY
              valueFrom:
                secretKeyRef:
                  name: {{ $s3Secret }}
                  key: access-key
            - name: TELEMETRY_S3_SECRET_KEY
              valueFrom:
                secretKeyRef:
                  name: {{ $s3Secret }}
                  key: secret-key
            {{- end }}
          startupProbe:
            httpGet:
              path: /health
              port: admin
            periodSeconds: 5
            failureThreshold: {{ .Values.telemetry.store.startupFailureThreshold }}
          livenessProbe:
            httpGet:
              path: /health
              port: admin
            periodSeconds: 15
          readinessProbe:
            httpGet:
              path: /health
              port: admin
            periodSeconds: 10
          {{- with .Values.telemetry.store.resources }}
          resources:
            {{- toYaml . | nindent 12 }}
          {{- end }}
          volumeMounts:
            - name: data
              mountPath: /data
  volumeClaimTemplates:
    - metadata:
        name: data
      spec:
        accessModes: [ReadWriteOnce]
        {{- if .Values.telemetry.store.persistence.storageClass }}
        storageClassName: {{ .Values.telemetry.store.persistence.storageClass }}
        {{- end }}
        resources:
          requests:
            storage: {{ .Values.telemetry.store.persistence.size }}
{{- end }}
```

`templates/telemetry-service.yaml`:

```yaml
{{- if .Values.telemetry.enabled }}
{{- /*
ClusterIP only, by design (spec "Accepted trade-offs"): the Quack token is an admin
credential and the link is plaintext. There is deliberately no value to change the type.
*/}}
apiVersion: v1
kind: Service
metadata:
  name: {{ include "joxette.telemetry.fullname" . }}
  labels:
    {{- include "joxette.telemetry.labels" . | nindent 4 }}
spec:
  type: ClusterIP
  selector:
    {{- include "joxette.telemetry.selectorLabels" . | nindent 4 }}
  ports:
    - name: otlp
      port: 4318
      targetPort: otlp
      protocol: TCP
    - name: quack
      port: 9494
      targetPort: quack
      protocol: TCP
    - name: admin
      port: 9464
      targetPort: admin
      protocol: TCP
{{- end }}
```

- [ ] **Step 8: Run the suite and lint.**
Run: `helm unittest deploy/helm/joxette -f 'tests/telemetry_store_test.yaml' && helm lint deploy/helm/joxette && helm lint deploy/helm/joxette -f deploy/helm/joxette/tests/values/telemetry.yaml`
Expected: `Test Suites: 1 passed, 1 total` and `Tests: 12 passed, 12 total`, then `1 chart(s) linted, 0 chart(s) failed` twice.

- [ ] **Step 9: Commit.**
```bash
git add deploy/helm/joxette/.helmignore deploy/helm/joxette/values.yaml deploy/helm/joxette/templates/_helpers.tpl \
  deploy/helm/joxette/templates/telemetry-secret.yaml deploy/helm/joxette/templates/telemetry-statefulset.yaml \
  deploy/helm/joxette/templates/telemetry-service.yaml \
  deploy/helm/joxette/tests/values/telemetry.yaml deploy/helm/joxette/tests/telemetry_store_test.yaml
git commit -m "Helm: joxette-telemetry StatefulSet (PVC, fsGroup 1001, HTTP probes), ClusterIP Service, token Secret

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 5: Helm: the Collector (config in the chart, queue on a PVC)

**Files:**
- Move: `deploy/otel-collector/collector.yaml` → `deploy/helm/joxette/files/otel-collector.yaml` (and add `max_size`)
- Modify: `docker-compose.yml`, `joxette-telemetry/src/test/java/com/joxette/telemetry/server/CollectorConfigIT.java`, `docs/telemetry.md`, `CLAUDE.md` (path references only)
- Create: `templates/collector-configmap.yaml`, `templates/collector-statefulset.yaml`, `templates/collector-service.yaml`
- Test: `deploy/helm/joxette/tests/collector_test.yaml`; `CollectorConfigIT` (existing)

**Interfaces:**
- Consumes: helpers from Task 4.
- Produces: `joxette-otel-collector` Service on `4318`/`4317`, the endpoint Joxette exports to in Task 6.

- [ ] **Step 1: Write the failing suite.** `deploy/helm/joxette/tests/collector_test.yaml`:

```yaml
suite: OTel Collector
templates:
  - templates/collector-configmap.yaml
  - templates/collector-statefulset.yaml
  - templates/collector-service.yaml
release:
  name: joxette
  namespace: joxette
tests:
  - it: renders nothing while telemetry is disabled
    asserts:
      - hasDocuments:
          count: 0

  - it: ships the repo Collector config with tail sampling and the 2 GiB queue cap
    template: templates/collector-configmap.yaml
    values: [values/telemetry.yaml]
    asserts:
      - equal:
          path: metadata.name
          value: joxette-otel-collector
      - matchRegex:
          path: data["config.yaml"]
          pattern: "tail_sampling:"
      - matchRegex:
          path: data["config.yaml"]
          pattern: "max_size: 2147483648"
      - matchRegex:
          path: data["config.yaml"]
          pattern: "storage: file_storage"

  - it: is a single replica running as 10001 with fsGroup 10001 for its queue PVC
    template: templates/collector-statefulset.yaml
    values: [values/telemetry.yaml]
    asserts:
      - isKind:
          of: StatefulSet
      - equal:
          path: spec.replicas
          value: 1
      - equal:
          path: spec.template.spec.securityContext
          value:
            runAsNonRoot: true
            runAsUser: 10001
            runAsGroup: 10001
            fsGroup: 10001
            fsGroupChangePolicy: OnRootMismatch
            seccompProfile:
              type: RuntimeDefault
      - equal:
          path: spec.template.spec.containers[0].securityContext.readOnlyRootFilesystem
          value: true
      - equal:
          path: spec.volumeClaimTemplates[0].spec.resources.requests.storage
          value: 3Gi
      - contains:
          path: spec.template.spec.containers[0].volumeMounts
          content:
            name: storage
            mountPath: /var/lib/otelcol/storage
      - exists:
          path: spec.template.metadata.annotations["checksum/config"]

  - it: health-checks on 13133 over HTTP and exports to the store with the ingest token
    template: templates/collector-statefulset.yaml
    values: [values/telemetry.yaml]
    asserts:
      - equal:
          path: spec.template.spec.containers[0].readinessProbe.httpGet
          value:
            path: /
            port: health
      - equal:
          path: spec.template.spec.containers[0].livenessProbe.httpGet
          value:
            path: /
            port: health
      - contains:
          path: spec.template.spec.containers[0].env
          content:
            name: TELEMETRY_OTLP_ENDPOINT
            value: http://joxette-telemetry:4318
      - contains:
          path: spec.template.spec.containers[0].env
          content:
            name: TELEMETRY_INGEST_TOKEN
            valueFrom:
              secretKeyRef:
                name: joxette-telemetry-auth
                key: ingest-token
      - contains:
          path: spec.template.spec.containers[0].env
          content:
            name: OTELCOL_STORAGE_DIR
            value: /var/lib/otelcol/storage
      - contains:
          path: spec.template.spec.containers[0].env
          content:
            name: GOMEMLIMIT
            value: 400MiB

  - it: exposes OTLP/HTTP and OTLP/gRPC on a ClusterIP Service
    template: templates/collector-service.yaml
    values: [values/telemetry.yaml]
    asserts:
      - equal:
          path: spec.type
          value: ClusterIP
      - equal:
          path: spec.ports
          value:
            - name: otlp-http
              port: 4318
              targetPort: otlp-http
              protocol: TCP
            - name: otlp-grpc
              port: 4317
              targetPort: otlp-grpc
              protocol: TCP
```

- [ ] **Step 2: Run it and confirm it fails.**
Run: `helm unittest deploy/helm/joxette -f 'tests/collector_test.yaml'`
Expected: `FAIL` (`templates/collector-configmap.yaml` not exists).

- [ ] **Step 3: Move the config into the chart and cap the queue.**
Run: `mkdir -p deploy/helm/joxette/files && git mv deploy/otel-collector/collector.yaml deploy/helm/joxette/files/otel-collector.yaml`
Then edit `deploy/helm/joxette/files/otel-collector.yaml`.
- Replace the header comment's third line, `# Spec: docs/superpowers/specs/2026-12-03-otel-telemetry-design.md ("Collector").`, with:

```yaml
# Spec: docs/superpowers/specs/2026-12-03-otel-telemetry-design.md ("Collector").
# Single source for compose (mounted) and Helm (templates/collector-configmap.yaml).
```

- Replace the `file_storage:` block with:

```yaml
  file_storage:
    directory: ${env:OTELCOL_STORAGE_DIR:-/var/lib/otelcol/storage}
    create_directory: true
    # Spec cap for the persistent queue: 2 GiB on disk. Writes past it are rejected
    # (storage-full), so new data is refused instead of filling the volume.
    max_size: 2147483648
```

- In `docker-compose.yml`, replace `- ./deploy/otel-collector/collector.yaml:/etc/otelcol/config.yaml:ro` with `- ./deploy/helm/joxette/files/otel-collector.yaml:/etc/otelcol/config.yaml:ro`.
- In `CollectorConfigIT`, replace `Path.of("../deploy/otel-collector/collector.yaml")` with `Path.of("../deploy/helm/joxette/files/otel-collector.yaml")`.
- In `docs/telemetry.md`, replace ``Config: [`deploy/otel-collector/collector.yaml`](../deploy/otel-collector/collector.yaml).`` with ``Config: [`deploy/helm/joxette/files/otel-collector.yaml`](../deploy/helm/joxette/files/otel-collector.yaml) (compose mounts it; Helm renders it into a ConfigMap).``
- In `CLAUDE.md`, replace `` `deploy/otel-collector/collector.yaml` `` with `` `deploy/helm/joxette/files/otel-collector.yaml` ``.

- [ ] **Step 4: Templates.** `templates/collector-configmap.yaml`:

```yaml
{{- if .Values.telemetry.enabled }}
apiVersion: v1
kind: ConfigMap
metadata:
  name: {{ include "joxette.collector.fullname" . }}
  labels:
    {{- include "joxette.collector.labels" . | nindent 4 }}
data:
  config.yaml: |-
{{ .Files.Get "files/otel-collector.yaml" | indent 4 }}
{{- end }}
```

`templates/collector-statefulset.yaml`:

```yaml
{{- if .Values.telemetry.enabled }}
{{- /*
One replica, fixed: tail sampling needs every span of a trace on one Collector
(spec "Collector"); scaling out needs a loadbalancing exporter tier (out of scope).
The file-backed sending queue lives on the PVC. fsGroup 10001 makes the
root-owned volume writable for the image's non-root user (10001:10001), which
replaces the compose `user: "0:0"` workaround.
*/}}
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: {{ include "joxette.collector.fullname" . }}
  labels:
    {{- include "joxette.collector.labels" . | nindent 4 }}
spec:
  serviceName: {{ include "joxette.collector.fullname" . }}
  replicas: 1
  selector:
    matchLabels:
      {{- include "joxette.collector.selectorLabels" . | nindent 6 }}
  template:
    metadata:
      labels:
        {{- include "joxette.collector.labels" . | nindent 8 }}
      annotations:
        checksum/config: {{ .Files.Get "files/otel-collector.yaml" | sha256sum }}
    spec:
      automountServiceAccountToken: false
      securityContext:
        runAsNonRoot: true
        runAsUser: 10001
        runAsGroup: 10001
        fsGroup: 10001
        fsGroupChangePolicy: OnRootMismatch
        seccompProfile:
          type: RuntimeDefault
      {{- with .Values.imagePullSecrets }}
      imagePullSecrets:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      containers:
        - name: otel-collector
          image: {{ include "joxette.collector.image" . }}
          imagePullPolicy: {{ .Values.telemetry.collector.image.pullPolicy }}
          args: ["--config=/etc/otelcol/config.yaml"]
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop: [ALL]
          ports:
            - name: otlp-http
              containerPort: 4318
              protocol: TCP
            - name: otlp-grpc
              containerPort: 4317
              protocol: TCP
            - name: health
              containerPort: 13133
              protocol: TCP
          env:
            - name: TELEMETRY_OTLP_ENDPOINT
              value: {{ printf "http://%s:4318" (include "joxette.telemetry.fullname" .) | quote }}
            - name: TELEMETRY_INGEST_TOKEN
              valueFrom:
                secretKeyRef:
                  name: {{ include "joxette.telemetry.authSecret" . }}
                  key: ingest-token
            - name: OTELCOL_STORAGE_DIR
              value: /var/lib/otelcol/storage
            - name: GOMEMLIMIT
              value: {{ .Values.telemetry.collector.goMemLimit | quote }}
          startupProbe:
            httpGet:
              path: /
              port: health
            periodSeconds: 5
            failureThreshold: 24
          livenessProbe:
            httpGet:
              path: /
              port: health
            periodSeconds: 15
          readinessProbe:
            httpGet:
              path: /
              port: health
            periodSeconds: 10
          {{- with .Values.telemetry.collector.resources }}
          resources:
            {{- toYaml . | nindent 12 }}
          {{- end }}
          volumeMounts:
            - name: config
              mountPath: /etc/otelcol
              readOnly: true
            - name: storage
              mountPath: /var/lib/otelcol/storage
      volumes:
        - name: config
          configMap:
            name: {{ include "joxette.collector.fullname" . }}
  volumeClaimTemplates:
    - metadata:
        name: storage
      spec:
        accessModes: [ReadWriteOnce]
        {{- if .Values.telemetry.collector.persistence.storageClass }}
        storageClassName: {{ .Values.telemetry.collector.persistence.storageClass }}
        {{- end }}
        resources:
          requests:
            storage: {{ .Values.telemetry.collector.persistence.size }}
{{- end }}
```

`templates/collector-service.yaml`:

```yaml
{{- if .Values.telemetry.enabled }}
apiVersion: v1
kind: Service
metadata:
  name: {{ include "joxette.collector.fullname" . }}
  labels:
    {{- include "joxette.collector.labels" . | nindent 4 }}
spec:
  type: ClusterIP
  selector:
    {{- include "joxette.collector.selectorLabels" . | nindent 4 }}
  ports:
    - name: otlp-http
      port: 4318
      targetPort: otlp-http
      protocol: TCP
    - name: otlp-grpc
      port: 4317
      targetPort: otlp-grpc
      protocol: TCP
{{- end }}
```

- [ ] **Step 5: Run the suites, then validate the moved config against the real Collector.**
Run: `helm unittest deploy/helm/joxette && JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-core install -DskipTests && JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -pl joxette-telemetry verify -Dit.test=CollectorConfigIT -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false`
Expected: `Test Suites: 2 passed, 2 total` and `Tests: 17 passed, 17 total`. Then `CollectorConfigIT` `Tests run: 2, Failures: 0, Errors: 0`: `otelcol validate` accepts `max_size` on 0.165.0. If `configValidates` reports an unknown `max_size` key, remove that line and record the finding in the report; the 3Gi PVC then bounds the queue on its own.

- [ ] **Step 6: Compose still starts the Collector from the moved file.**
Run: `docker compose --profile telemetry config | grep -A1 'otel-collector.yaml'`
Expected: a bind mount whose `source` ends in `deploy/helm/joxette/files/otel-collector.yaml` and whose `target` is `/etc/otelcol/config.yaml`.

- [ ] **Step 7: Commit.**
```bash
git add deploy/helm/joxette/files/otel-collector.yaml deploy/otel-collector/collector.yaml docker-compose.yml \
  joxette-telemetry/src/test/java/com/joxette/telemetry/server/CollectorConfigIT.java docs/telemetry.md CLAUDE.md \
  deploy/helm/joxette/templates/collector-configmap.yaml deploy/helm/joxette/templates/collector-statefulset.yaml \
  deploy/helm/joxette/templates/collector-service.yaml deploy/helm/joxette/tests/collector_test.yaml
git commit -m "Helm: OTel Collector StatefulSet with queue PVC (fsGroup 10001, 2 GiB cap); config moves into the chart

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 6: Helm: wire Joxette pods, NetworkPolicies, `joxette.enabled`

**Files:**
- Modify: `templates/_helpers.tpl` (`joxette.env`)
- Rewrite: `templates/statefulset-embedded.yaml`, `templates/deployment-tiers.yaml`
- Modify: `templates/service.yaml`, `templates/pdb-embedded.yaml`, `templates/hpa-replay.yaml`, `templates/rbac.yaml`, `templates/serviceaccount.yaml`, `templates/NOTES.txt`
- Create: `templates/telemetry-networkpolicy.yaml`
- Test: `tests/joxette_wiring_test.yaml`, `tests/networkpolicy_test.yaml`, `tests/monitoring_kept_test.yaml`
- Not modified: `templates/servicemonitor.yaml`, `templates/prometheusrule.yaml`

**Interfaces:**
- Consumes: the Task 4 helpers, and `JOXETTE_DUCKDB_*` and `JOXETTE_TELEMETRY_*` (Task 3 properties plus existing ones).
- Produces: Joxette pods carrying the client labels and telemetry env, and the NetworkPolicies `joxette-telemetry` and `joxette-otel-collector`.

- [ ] **Step 1: Write the failing suites.** `deploy/helm/joxette/tests/joxette_wiring_test.yaml`:

```yaml
suite: Joxette pods with and without telemetry
templates:
  - templates/statefulset-embedded.yaml
  - templates/deployment-tiers.yaml
  - templates/service.yaml
  - templates/pdb-embedded.yaml
  - templates/serviceaccount.yaml
  - templates/telemetry-statefulset.yaml
release:
  name: joxette
  namespace: joxette
tests:
  - it: exports to the Collector and reads the store with the query token
    template: templates/statefulset-embedded.yaml
    values: [values/telemetry.yaml]
    asserts:
      - contains:
          path: spec.template.spec.containers[0].env
          content: { name: JOXETTE_TELEMETRY_OTLP_ENABLED, value: "true" }
      - contains:
          path: spec.template.spec.containers[0].env
          content: { name: JOXETTE_TELEMETRY_OTLP_ENDPOINT, value: "http://joxette-otel-collector:4318" }
      - contains:
          path: spec.template.spec.containers[0].env
          content: { name: JOXETTE_TELEMETRY_OTLP_LOGS_ENABLED, value: "false" }
      - contains:
          path: spec.template.spec.containers[0].env
          content: { name: JOXETTE_TELEMETRY_QUERY_ENABLED, value: "true" }
      - contains:
          path: spec.template.spec.containers[0].env
          content: { name: JOXETTE_TELEMETRY_QUERY_ENDPOINT, value: "joxette-telemetry:9494" }
      - contains:
          path: spec.template.spec.containers[0].env
          content: { name: JOXETTE_TELEMETRY_QUERY_TIMEOUT, value: "5s" }
      - contains:
          path: spec.template.spec.containers[0].env
          content:
            name: JOXETTE_TELEMETRY_QUERY_TOKEN
            valueFrom:
              secretKeyRef:
                name: joxette-telemetry-auth
                key: query-token

  - it: labels the pod template, never the selector
    template: templates/statefulset-embedded.yaml
    values: [values/telemetry.yaml]
    asserts:
      - equal:
          path: spec.template.metadata.labels["telemetry.joxette.io/query-client"]
          value: "true"
      - equal:
          path: spec.template.metadata.labels["telemetry.joxette.io/otlp-client"]
          value: "true"
      - equal:
          path: spec.selector.matchLabels
          value:
            app.kubernetes.io/name: joxette
            app.kubernetes.io/instance: joxette

  - it: runs as the Paketo user with an emptyDir for DuckDB extensions
    template: templates/statefulset-embedded.yaml
    asserts:
      - equal:
          path: spec.template.spec.securityContext.fsGroup
          value: 1001
      - equal:
          path: spec.template.spec.securityContext.runAsUser
          value: 1002
      - equal:
          path: spec.template.spec.containers[0].securityContext.allowPrivilegeEscalation
          value: false
      - contains:
          path: spec.template.spec.volumes
          content:
            name: duckdb-extensions
            emptyDir: {}
      - contains:
          path: spec.template.spec.containers[0].volumeMounts
          content:
            name: duckdb-extensions
            mountPath: /var/lib/duckdb/extensions
      - contains:
          path: spec.template.spec.containers[0].env
          content: { name: JOXETTE_DUCKDB_EXTENSION-DIRECTORY, value: /var/lib/duckdb/extensions }
      - contains:
          path: spec.template.spec.containers[0].env
          content: { name: JOXETTE_DUCKDB_OFFLINE, value: "false" }

  - it: has no telemetry env or client labels while telemetry is off
    template: templates/statefulset-embedded.yaml
    asserts:
      - notContains:
          path: spec.template.spec.containers[0].env
          content: { name: JOXETTE_TELEMETRY_QUERY_ENABLED, value: "true" }
      - notExists:
          path: spec.template.metadata.labels["telemetry.joxette.io/query-client"]

  - it: wires every shared-catalog tier the same way
    template: templates/deployment-tiers.yaml
    values: [values/telemetry.yaml]
    set:
      catalog.backend: quack
      catalog.uri: quack://catalog:9999/joxette
    asserts:
      - hasDocuments:
          count: 3
      - equal:
          path: spec.template.metadata.labels["telemetry.joxette.io/query-client"]
          value: "true"
      - equal:
          path: spec.template.spec.securityContext.fsGroup
          value: 1001
      - contains:
          path: spec.template.spec.volumes
          content:
            name: duckdb-extensions
            emptyDir: {}
      - contains:
          path: spec.template.spec.containers[0].env
          content: { name: JOXETTE_TELEMETRY_QUERY_ENDPOINT, value: "joxette-telemetry:9494" }

  - it: renders only the telemetry stack when joxette.enabled is false
    values: [values/telemetry.yaml]
    set:
      joxette.enabled: false
    asserts:
      - hasDocuments:
          count: 0
        template: templates/statefulset-embedded.yaml
      - hasDocuments:
          count: 0
        template: templates/service.yaml
      - hasDocuments:
          count: 0
        template: templates/pdb-embedded.yaml
      - hasDocuments:
          count: 0
        template: templates/serviceaccount.yaml
      - hasDocuments:
          count: 1
        template: templates/telemetry-statefulset.yaml
```

`deploy/helm/joxette/tests/networkpolicy_test.yaml`:

```yaml
suite: telemetry NetworkPolicies
templates:
  - templates/telemetry-networkpolicy.yaml
release:
  name: joxette
  namespace: joxette
tests:
  - it: renders nothing while telemetry is disabled
    asserts:
      - hasDocuments:
          count: 0

  - it: renders nothing when the NetworkPolicy is switched off
    values: [values/telemetry.yaml]
    set:
      telemetry.networkPolicy.enabled: false
    asserts:
      - hasDocuments:
          count: 0

  - it: admits Quack only from query clients and OTLP only from the Collector
    values: [values/telemetry.yaml]
    documentSelector:
      path: metadata.name
      value: joxette-telemetry
    asserts:
      - equal:
          path: spec.podSelector.matchLabels
          value:
            app.kubernetes.io/name: joxette-telemetry
            app.kubernetes.io/instance: joxette
      - equal:
          path: spec.policyTypes
          value: [Ingress]
      - lengthEqual:
          path: spec.ingress
          count: 2
      - equal:
          path: spec.ingress[0]
          value:
            from:
              - podSelector:
                  matchLabels:
                    telemetry.joxette.io/query-client: "true"
            ports:
              - protocol: TCP
                port: 9494
      - equal:
          path: spec.ingress[1]
          value:
            from:
              - podSelector:
                  matchLabels:
                    app.kubernetes.io/name: joxette-otel-collector
                    app.kubernetes.io/instance: joxette
            ports:
              - protocol: TCP
                port: 4318

  - it: adds a namespace-scoped client peer and a metrics rule only when configured
    values: [values/telemetry.yaml]
    set:
      telemetry.networkPolicy.clientNamespaceSelector:
        kubernetes.io/metadata.name: joxette-prod
      telemetry.networkPolicy.metricsFrom:
        - namespaceSelector:
            matchLabels:
              kubernetes.io/metadata.name: monitoring
    documentSelector:
      path: metadata.name
      value: joxette-telemetry
    asserts:
      - lengthEqual:
          path: spec.ingress
          count: 3
      - equal:
          path: spec.ingress[0].from[1]
          value:
            namespaceSelector:
              matchLabels:
                kubernetes.io/metadata.name: joxette-prod
            podSelector:
              matchLabels:
                telemetry.joxette.io/query-client: "true"
      - equal:
          path: spec.ingress[2].ports
          value:
            - protocol: TCP
              port: 9464

  - it: admits Collector OTLP only from OTLP clients
    values: [values/telemetry.yaml]
    documentSelector:
      path: metadata.name
      value: joxette-otel-collector
    asserts:
      - equal:
          path: spec.podSelector.matchLabels
          value:
            app.kubernetes.io/name: joxette-otel-collector
            app.kubernetes.io/instance: joxette
      - equal:
          path: spec.ingress
          value:
            - from:
                - podSelector:
                    matchLabels:
                      telemetry.joxette.io/otlp-client: "true"
              ports:
                - protocol: TCP
                  port: 4318
                - protocol: TCP
                  port: 4317
```

`deploy/helm/joxette/tests/monitoring_kept_test.yaml`:

```yaml
suite: kept unchanged - ServiceMonitor and the four PrometheusRule alerts
templates:
  - templates/servicemonitor.yaml
  - templates/prometheusrule.yaml
release:
  name: joxette
  namespace: joxette
capabilities:
  apiVersions:
    - monitoring.coreos.com/v1
tests:
  - it: still scrapes /actuator/prometheus on the http port
    template: templates/servicemonitor.yaml
    values: [values/telemetry.yaml]
    set:
      serviceMonitor.enabled: true
    asserts:
      - equal:
          path: spec.endpoints[0].path
          value: /actuator/prometheus
      - equal:
          path: spec.endpoints[0].port
          value: http
      - equal:
          path: spec.selector.matchLabels
          value:
            app.kubernetes.io/name: joxette
            app.kubernetes.io/instance: joxette

  - it: keeps the four alerts and their metric names
    template: templates/prometheusrule.yaml
    values: [values/telemetry.yaml]
    set:
      monitoring.prometheusRule.enabled: true
    asserts:
      - equal:
          path: spec.groups[0].rules[0].alert
          value: JoxetteConsumerLagHigh
      - equal:
          path: spec.groups[0].rules[1].alert
          value: JoxetteWriteChannelNearCapacity
      - equal:
          path: spec.groups[0].rules[2].alert
          value: JoxetteSinkNotHealthy
      - equal:
          path: spec.groups[0].rules[3].alert
          value: JoxetteSinkFailed
      - matchRegex:
          path: spec.groups[0].rules[0].expr
          pattern: ^joxette_consumer_lag >
```

- [ ] **Step 2: Run them and confirm they fail.**
Run: `helm unittest deploy/helm/joxette`
Expected: `joxette_wiring_test.yaml` and `networkpolicy_test.yaml` `FAIL`. `monitoring_kept_test.yaml` passes, because those templates are unchanged.

- [ ] **Step 3: Env.** In `_helpers.tpl` `joxette.env`, insert directly before `{{- range $k, $v := $ctx.Values.extraEnv }}`:

```
- name: JOXETTE_DUCKDB_EXTENSION-DIRECTORY
  value: {{ $ctx.Values.duckdb.extensionDirectory | quote }}
- name: JOXETTE_DUCKDB_OFFLINE
  value: {{ $ctx.Values.duckdb.offline | quote }}
{{- if $ctx.Values.telemetry.enabled }}
- name: JOXETTE_TELEMETRY_OTLP_ENABLED
  value: "true"
- name: JOXETTE_TELEMETRY_OTLP_ENDPOINT
  value: {{ printf "http://%s:4318" (include "joxette.collector.fullname" $ctx) | quote }}
- name: JOXETTE_TELEMETRY_OTLP_LOGS_ENABLED
  value: {{ $ctx.Values.telemetry.otlp.logs | quote }}
- name: JOXETTE_TELEMETRY_QUERY_ENABLED
  value: "true"
- name: JOXETTE_TELEMETRY_QUERY_ENDPOINT
  value: {{ printf "%s:9494" (include "joxette.telemetry.fullname" $ctx) | quote }}
- name: JOXETTE_TELEMETRY_QUERY_TIMEOUT
  value: {{ $ctx.Values.telemetry.query.timeout | quote }}
- name: JOXETTE_TELEMETRY_QUERY_TOKEN
  valueFrom:
    secretKeyRef:
      name: {{ include "joxette.telemetry.authSecret" $ctx }}
      key: query-token
{{- end }}
```

- [ ] **Step 4: Workloads.** Replace `templates/statefulset-embedded.yaml` with:

```yaml
{{- if .Values.joxette.enabled }}
{{- include "joxette.validate" . -}}
{{- if eq .Values.catalog.backend "embedded" }}
{{- /*
Embedded catalog: one all-in-one pod (roles: [all]), replicas:1, Recreate-style
(StatefulSet has no rolling overlap for a single replica), PVC for the .ducklake
file. This is the only safe shape for a single-writer catalog.
*/}}
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: {{ include "joxette.fullname" . }}
  labels:
    {{- include "joxette.labels" . | nindent 4 }}
spec:
  serviceName: {{ include "joxette.fullname" . }}-headless
  replicas: 1
  podManagementPolicy: OrderedReady
  selector:
    matchLabels:
      {{- include "joxette.selectorLabels" . | nindent 6 }}
  template:
    metadata:
      labels:
        {{- include "joxette.labels" . | nindent 8 }}
        {{- include "joxette.telemetry.clientLabels" . | nindent 8 }}
        {{- with .Values.podLabels }}{{ toYaml . | nindent 8 }}{{- end }}
      {{- with .Values.podAnnotations }}
      annotations:
        {{- toYaml . | nindent 8 }}
      {{- end }}
    spec:
      serviceAccountName: {{ include "joxette.serviceAccountName" . }}
      terminationGracePeriodSeconds: {{ .Values.terminationGracePeriodSeconds }}
      {{- with .Values.podSecurityContext }}
      securityContext:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .Values.imagePullSecrets }}
      imagePullSecrets:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .Values.nodeSelector }}
      nodeSelector: {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .Values.tolerations }}
      tolerations: {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .Values.affinity }}
      affinity: {{- toYaml . | nindent 8 }}
      {{- end }}
      containers:
        - name: joxette
          image: {{ include "joxette.image" . }}
          imagePullPolicy: {{ .Values.image.pullPolicy }}
          {{- with .Values.containerSecurityContext }}
          securityContext:
            {{- toYaml . | nindent 12 }}
          {{- end }}
          ports:
            {{- include "joxette.containerPorts" . | nindent 12 }}
          env:
            {{- include "joxette.env" (dict "ctx" . "roles" (list "all") "replayEnabled" true) | nindent 12 }}
          {{- include "joxette.probes" . | nindent 10 }}
          {{- with (index .Values.tiers "recorder" "resources") }}
          resources: {{- toYaml . | nindent 12 }}
          {{- end }}
          volumeMounts:
            - name: catalog
              mountPath: {{ dir .Values.catalog.embedded.path }}
            - name: duckdb-extensions
              mountPath: {{ .Values.duckdb.extensionDirectory }}
      volumes:
        # Fresh per pod; the bundled extensions are installed into it at startup.
        - name: duckdb-extensions
          emptyDir: {}
  {{- if .Values.catalog.embedded.persistence.enabled }}
  volumeClaimTemplates:
    - metadata:
        name: catalog
      spec:
        accessModes: [{{ .Values.catalog.embedded.persistence.accessMode }}]
        {{- if .Values.catalog.embedded.persistence.storageClass }}
        storageClassName: {{ .Values.catalog.embedded.persistence.storageClass }}
        {{- end }}
        resources:
          requests:
            storage: {{ .Values.catalog.embedded.persistence.size }}
  {{- end }}
{{- end }}
{{- end }}
```

Replace `templates/deployment-tiers.yaml` with:

```yaml
{{- if .Values.joxette.enabled }}
{{- include "joxette.validate" . -}}
{{- if ne .Values.catalog.backend "embedded" }}
{{- /*
Shared catalog (quack/postgresql): one Deployment per enabled tier. Each tier
carries its own roles. The compaction tier is pinned to replicas:1 regardless of
the configured value (one active compaction node by design; the compaction_locks
table is the cross-pod backstop). recorder/replay scale freely.
*/}}
{{- $root := . }}
{{- range $tierName, $tier := .Values.tiers }}
{{- if $tier.enabled }}
{{- $replicas := int (default 1 $tier.replicas) }}
{{- if eq $tierName "compaction" }}{{- $replicas = 1 }}{{- end }}
{{- /* When the replay HPA owns scaling, omit replicas so the two don't fight. */}}
{{- $hpaManaged := and (eq $tierName "replay") $tier.hpa $tier.hpa.enabled }}
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ include "joxette.fullname" $root }}-{{ $tierName }}
  labels:
    {{- include "joxette.labels" $root | nindent 4 }}
    app.kubernetes.io/component: {{ $tierName }}
spec:
  {{- if not $hpaManaged }}
  replicas: {{ $replicas }}
  {{- end }}
  selector:
    matchLabels:
      {{- include "joxette.selectorLabels" $root | nindent 6 }}
      app.kubernetes.io/component: {{ $tierName }}
  {{- if eq $tierName "compaction" }}
  strategy:
    type: Recreate
  {{- end }}
  template:
    metadata:
      labels:
        {{- include "joxette.labels" $root | nindent 8 }}
        app.kubernetes.io/component: {{ $tierName }}
        {{- include "joxette.telemetry.clientLabels" $root | nindent 8 }}
        {{- with $root.Values.podLabels }}{{ toYaml . | nindent 8 }}{{- end }}
      {{- with $root.Values.podAnnotations }}
      annotations:
        {{- toYaml . | nindent 8 }}
      {{- end }}
    spec:
      serviceAccountName: {{ include "joxette.serviceAccountName" $root }}
      terminationGracePeriodSeconds: {{ $root.Values.terminationGracePeriodSeconds }}
      {{- with $root.Values.podSecurityContext }}
      securityContext:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with $root.Values.imagePullSecrets }}
      imagePullSecrets:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with $root.Values.nodeSelector }}
      nodeSelector: {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with $root.Values.tolerations }}
      tolerations: {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with $root.Values.affinity }}
      affinity: {{- toYaml . | nindent 8 }}
      {{- end }}
      containers:
        - name: joxette
          image: {{ include "joxette.image" $root }}
          imagePullPolicy: {{ $root.Values.image.pullPolicy }}
          {{- with $root.Values.containerSecurityContext }}
          securityContext:
            {{- toYaml . | nindent 12 }}
          {{- end }}
          ports:
            {{- include "joxette.containerPorts" $root | nindent 12 }}
          env:
            {{- include "joxette.env" (dict "ctx" $root "roles" $tier.roles "replayEnabled" (default false $tier.replayEnabled)) | nindent 12 }}
          {{- include "joxette.probes" $root | nindent 10 }}
          {{- with $tier.resources }}
          resources: {{- toYaml . | nindent 12 }}
          {{- end }}
          volumeMounts:
            - name: duckdb-extensions
              mountPath: {{ $root.Values.duckdb.extensionDirectory }}
      volumes:
        - name: duckdb-extensions
          emptyDir: {}
{{- end }}
{{- end }}
{{- end }}
{{- end }}
```

For `templates/service.yaml`, `templates/pdb-embedded.yaml`, `templates/hpa-replay.yaml`, `templates/rbac.yaml` and `templates/serviceaccount.yaml`: insert `{{- if .Values.joxette.enabled }}` as a new first line and `{{- end }}` as a new last line. Leave the rest of each file unchanged.

In `templates/NOTES.txt`: insert `{{- if .Values.joxette.enabled }}` as a new first line, then append:

```
{{- end }}
{{- if .Values.telemetry.enabled }}

Telemetry pipeline:
  Collector     : {{ include "joxette.collector.fullname" . }}:4318 (OTLP/HTTP), single replica, queue on a PVC
  Store         : {{ include "joxette.telemetry.fullname" . }} (Quack :9494, /health and /metrics :9464), ClusterIP only
  Tokens        : Secret {{ include "joxette.telemetry.authSecret" . }} (keys ingest-token, query-token)
  NetworkPolicy : {{ if .Values.telemetry.networkPolicy.enabled }}on - :9494 only from pods labelled telemetry.joxette.io/query-client=true{{ else }}OFF - the Quack link is plaintext and its token is an admin credential{{ end }}
{{- end }}
```

- [ ] **Step 5: NetworkPolicies.** `templates/telemetry-networkpolicy.yaml`:

```yaml
{{- if and .Values.telemetry.enabled .Values.telemetry.networkPolicy.enabled }}
{{- $np := .Values.telemetry.networkPolicy }}
{{- /*
The Quack link is plaintext (Joxette attaches with DISABLE_SSL) and the query token
is an admin credential, so this policy is the protection: :9494 only from pods
labelled telemetry.joxette.io/query-client=true, :4318 only from the Collector,
:9464 only from telemetry.networkPolicy.metricsFrom. Ingress only; egress (S3, DNS)
is not restricted. Kubelet probes come from the node, which most CNIs (kindnet
included, checked by deploy/kind/smoke-test.sh) allow regardless of policy.
*/}}
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: {{ include "joxette.telemetry.fullname" . }}
  labels:
    {{- include "joxette.telemetry.labels" . | nindent 4 }}
spec:
  podSelector:
    matchLabels:
      {{- include "joxette.telemetry.selectorLabels" . | nindent 6 }}
  policyTypes: [Ingress]
  ingress:
    - from:
        - podSelector:
            matchLabels:
              telemetry.joxette.io/query-client: "true"
        {{- with $np.clientNamespaceSelector }}
        - namespaceSelector:
            matchLabels:
              {{- toYaml . | nindent 14 }}
          podSelector:
            matchLabels:
              telemetry.joxette.io/query-client: "true"
        {{- end }}
      ports:
        - protocol: TCP
          port: 9494
    - from:
        - podSelector:
            matchLabels:
              {{- include "joxette.collector.selectorLabels" . | nindent 14 }}
      ports:
        - protocol: TCP
          port: 4318
    {{- with $np.metricsFrom }}
    - from:
        {{- toYaml . | nindent 8 }}
      ports:
        - protocol: TCP
          port: 9464
    {{- end }}
---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: {{ include "joxette.collector.fullname" . }}
  labels:
    {{- include "joxette.collector.labels" . | nindent 4 }}
spec:
  podSelector:
    matchLabels:
      {{- include "joxette.collector.selectorLabels" . | nindent 6 }}
  policyTypes: [Ingress]
  ingress:
    - from:
        - podSelector:
            matchLabels:
              telemetry.joxette.io/otlp-client: "true"
        {{- with $np.clientNamespaceSelector }}
        - namespaceSelector:
            matchLabels:
              {{- toYaml . | nindent 14 }}
          podSelector:
            matchLabels:
              telemetry.joxette.io/otlp-client: "true"
        {{- end }}
      ports:
        - protocol: TCP
          port: 4318
        - protocol: TCP
          port: 4317
{{- end }}
```

- [ ] **Step 6: Kind overlay.** `deploy/helm/joxette/values-kind-telemetry.yaml`:

```yaml
# Telemetry overlay for kind, on top of values-kind.yaml (used by deploy/kind/smoke-test.sh):
#
#   helm upgrade --install joxette deploy/helm/joxette -n joxette \
#     -f deploy/helm/joxette/values-kind.yaml -f deploy/helm/joxette/values-kind-telemetry.yaml
#
# Expects deploy/kind/dev-deps.yaml: RustFS at rustfs:9000, Kafka at kafka:9092, and the
# Secret joxette-s3 (access-key / secret-key).

objectStore:
  endpoint: "http://rustfs:9000"
  existingSecret: joxette-s3

telemetry:
  enabled: true
  store:
    image:
      repository: joxette-telemetry
      tag: dev
      pullPolicy: Never
    persistence:
      size: 2Gi
    resources:
      requests: { cpu: 100m, memory: 1Gi }
      limits: { memory: 1Gi }
  collector:
    persistence:
      size: 3Gi
```

- [ ] **Step 7: Run all suites, lint, and diff the default render.**
Run:
```bash
helm unittest deploy/helm/joxette
helm lint deploy/helm/joxette
helm lint deploy/helm/joxette -f deploy/helm/joxette/values-kind.yaml -f deploy/helm/joxette/values-kind-telemetry.yaml
helm lint deploy/helm/joxette -f deploy/helm/joxette/values-cluster.yaml --set telemetry.enabled=true --set objectStore.endpoint=http://minio:9000 --set objectStore.existingSecret=s3
helm template joxette deploy/helm/joxette -n joxette -f deploy/helm/joxette/values-kind.yaml -f deploy/helm/joxette/values-kind-telemetry.yaml | grep -E '^kind: ' | sort | uniq -c
```
Expected:
- `Test Suites: 5 passed, 5 total` and `Tests: 30 passed, 30 total`.
- `1 chart(s) linted, 0 chart(s) failed` three times.
- The kind list:

```
   1 kind: ConfigMap
   2 kind: NetworkPolicy
   1 kind: PodDisruptionBudget
   1 kind: Secret
   4 kind: Service
   1 kind: ServiceAccount
   3 kind: StatefulSet
```

- [ ] **Step 8: Commit.**
```bash
git add deploy/helm/joxette/templates/_helpers.tpl deploy/helm/joxette/templates/statefulset-embedded.yaml \
  deploy/helm/joxette/templates/deployment-tiers.yaml deploy/helm/joxette/templates/service.yaml \
  deploy/helm/joxette/templates/pdb-embedded.yaml deploy/helm/joxette/templates/hpa-replay.yaml \
  deploy/helm/joxette/templates/rbac.yaml deploy/helm/joxette/templates/serviceaccount.yaml \
  deploy/helm/joxette/templates/NOTES.txt deploy/helm/joxette/templates/telemetry-networkpolicy.yaml \
  deploy/helm/joxette/values-kind-telemetry.yaml \
  deploy/helm/joxette/tests/joxette_wiring_test.yaml deploy/helm/joxette/tests/networkpolicy_test.yaml \
  deploy/helm/joxette/tests/monitoring_kept_test.yaml
git commit -m "Helm: wire Joxette pods to telemetry, strict NetworkPolicies, Paketo securityContext, joxette.enabled

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 7: Operator: `spec.telemetry`, `spec.duckdb` and the guardrail

**Files:**
- Modify: `joxette-operator/src/main/java/com/joxette/operator/cluster/JoxetteClusterSpec.java`, `CatalogGuardrail.java`, `JoxetteClusterResources.java`
- Create: `joxette-operator/src/main/java/com/joxette/operator/cluster/TelemetryGuardrail.java`, `joxette-operator/examples/joxettecluster-telemetry.yaml`
- Test: `joxette-operator/src/test/java/com/joxette/operator/cluster/TelemetryGuardrailTest.java`, `JoxetteClusterResourcesTelemetryTest.java`

**Interfaces:**
- Produces:
  - `JoxetteClusterSpec.Telemetry` (`enabled`, `otlpEndpoint`, `logsEnabled`, `queryEndpoint`, `queryTokenSecretRef`, `queryTokenSecretKey = "query-token"`) and `JoxetteClusterSpec.DuckDb` (`offline`); getters and setters `getTelemetry()` and `getDuckdb()`;
  - `TelemetryGuardrail.validate(JoxetteClusterSpec)` → `Optional<String>`;
  - the constants `JoxetteClusterResources.EXTENSION_DIR = "/var/lib/duckdb/extensions"`, `QUERY_CLIENT_LABEL`, `OTLP_CLIENT_LABEL`.
- No new JOSDK API. `JoxetteClusterValidatingWebhook` and `JoxetteClusterReconciler` already call `CatalogGuardrail.validate`, which now chains the telemetry check.

- [ ] **Step 1: Write the failing tests.** `TelemetryGuardrailTest.java`:

```java
package com.joxette.operator.cluster;

import com.joxette.operator.cluster.JoxetteClusterSpec.CatalogBackend;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Optional;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

class TelemetryGuardrailTest {

    static JoxetteClusterSpec spec(boolean enabled, String otlp, String query, String secret) {
        JoxetteClusterSpec spec = new JoxetteClusterSpec();
        spec.setImage("joxette-service:test");
        spec.getCatalog().setBackend(CatalogBackend.embedded);
        spec.getTiers().getRecorder().setReplicas(1);
        spec.getTiers().getReplay().setReplicas(1);
        spec.getTelemetry().setEnabled(enabled);
        spec.getTelemetry().setOtlpEndpoint(otlp);
        spec.getTelemetry().setQueryEndpoint(query);
        spec.getTelemetry().setQueryTokenSecretRef(secret);
        return spec;
    }

    static Stream<Arguments> cases() {
        String otlp = "http://joxette-otel-collector:4318";
        String query = "joxette-telemetry:9494";
        String secret = "joxette-telemetry-auth";
        return Stream.of(
                Arguments.of(false, null, null, null, null),
                Arguments.of(true, otlp, query, secret, null),
                Arguments.of(true, "https://otel.example:4318", "10.0.0.7:9494", secret, null),
                Arguments.of(true, null, query, secret, "telemetry.otlpEndpoint"),
                Arguments.of(true, "joxette-otel-collector:4318", query, secret, "telemetry.otlpEndpoint"),
                Arguments.of(true, otlp, null, secret, "telemetry.queryEndpoint"),
                Arguments.of(true, otlp, "http://joxette-telemetry:9494", secret, "telemetry.queryEndpoint"),
                Arguments.of(true, otlp, "joxette-telemetry", secret, "telemetry.queryEndpoint"),
                Arguments.of(true, otlp, query, " ", "telemetry.queryTokenSecretRef"));
    }

    @ParameterizedTest
    @MethodSource("cases")
    void validates(boolean enabled, String otlp, String query, String secret, String expectedPrefix) {
        Optional<String> problem = TelemetryGuardrail.validate(spec(enabled, otlp, query, secret));
        if (expectedPrefix == null) {
            assertThat(problem).isEmpty();
        } else {
            assertThat(problem).hasValueSatisfying(m -> assertThat(m).startsWith(expectedPrefix));
        }
    }

    @Test
    void catalogGuardrailAlsoReportsTelemetryProblems() {
        assertThat(CatalogGuardrail.validate(spec(true, null, "joxette-telemetry:9494", "s")))
                .hasValueSatisfying(m -> assertThat(m).startsWith("telemetry.otlpEndpoint"));
    }
}
```

`JoxetteClusterResourcesTelemetryTest.java`:

```java
package com.joxette.operator.cluster;

import com.joxette.operator.cluster.JoxetteClusterSpec.CatalogBackend;
import io.fabric8.kubernetes.api.model.Container;
import io.fabric8.kubernetes.api.model.EnvVar;
import io.fabric8.kubernetes.api.model.HasMetadata;
import io.fabric8.kubernetes.api.model.ObjectMeta;
import io.fabric8.kubernetes.api.model.PodSecurityContext;
import io.fabric8.kubernetes.api.model.PodTemplateSpec;
import io.fabric8.kubernetes.api.model.Service;
import io.fabric8.kubernetes.api.model.apps.Deployment;
import io.fabric8.kubernetes.api.model.apps.StatefulSet;
import io.fabric8.kubernetes.api.model.policy.v1.PodDisruptionBudget;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

class JoxetteClusterResourcesTelemetryTest {

    static JoxetteCluster cluster(CatalogBackend backend, boolean telemetry, boolean offline) {
        JoxetteClusterSpec spec = new JoxetteClusterSpec();
        spec.setImage("joxette-service:test");
        spec.getCatalog().setBackend(backend);
        if (backend != CatalogBackend.embedded) spec.getCatalog().setUri("postgresql://pg/joxette");
        if (telemetry) {
            spec.getTelemetry().setEnabled(true);
            spec.getTelemetry().setOtlpEndpoint("http://joxette-otel-collector:4318");
            spec.getTelemetry().setQueryEndpoint("joxette-telemetry:9494");
            spec.getTelemetry().setQueryTokenSecretRef("joxette-telemetry-auth");
        }
        spec.getDuckdb().setOffline(offline);
        JoxetteCluster c = new JoxetteCluster();
        ObjectMeta meta = new ObjectMeta();
        meta.setName("prod");
        meta.setNamespace("joxette");
        c.setMetadata(meta);
        c.setSpec(spec);
        return c;
    }

    static List<PodTemplateSpec> podTemplates(List<HasMetadata> objs) {
        return objs.stream().flatMap(o -> switch (o) {
            case StatefulSet s -> Stream.of(s.getSpec().getTemplate());
            case Deployment d -> Stream.of(d.getSpec().getTemplate());
            default -> Stream.<PodTemplateSpec>empty();
        }).toList();
    }

    static List<Map<String, String>> selectors(List<HasMetadata> objs) {
        return objs.stream().flatMap(o -> switch (o) {
            case StatefulSet s -> Stream.of(s.getSpec().getSelector().getMatchLabels());
            case Deployment d -> Stream.of(d.getSpec().getSelector().getMatchLabels());
            case Service svc -> Stream.of(svc.getSpec().getSelector());
            case PodDisruptionBudget p -> Stream.of(p.getSpec().getSelector().getMatchLabels());
            default -> Stream.<Map<String, String>>empty();
        }).toList();
    }

    static Map<String, String> plainEnv(Container c) {
        return c.getEnv().stream().filter(e -> e.getValue() != null)
                .collect(Collectors.toMap(EnvVar::getName, EnvVar::getValue));
    }

    /** embedded → one StatefulSet; postgresql → three tier Deployments. */
    static Stream<Arguments> shapes() {
        return Stream.of(Arguments.of(CatalogBackend.embedded, 1), Arguments.of(CatalogBackend.postgresql, 3));
    }

    @ParameterizedTest
    @MethodSource("shapes")
    void telemetryWiresEveryPodTemplate(CatalogBackend backend, int workloads) {
        List<HasMetadata> objs = JoxetteClusterResources.build(cluster(backend, true, false));
        List<PodTemplateSpec> pods = podTemplates(objs);
        assertThat(pods).hasSize(workloads);
        for (PodTemplateSpec pod : pods) {
            assertThat(pod.getMetadata().getLabels())
                    .containsEntry(JoxetteClusterResources.QUERY_CLIENT_LABEL, "true")
                    .containsEntry(JoxetteClusterResources.OTLP_CLIENT_LABEL, "true");
            Container c = pod.getSpec().getContainers().getFirst();
            assertThat(plainEnv(c))
                    .containsEntry("JOXETTE_TELEMETRY_OTLP_ENABLED", "true")
                    .containsEntry("JOXETTE_TELEMETRY_OTLP_ENDPOINT", "http://joxette-otel-collector:4318")
                    .containsEntry("JOXETTE_TELEMETRY_OTLP_LOGS_ENABLED", "false")
                    .containsEntry("JOXETTE_TELEMETRY_QUERY_ENABLED", "true")
                    .containsEntry("JOXETTE_TELEMETRY_QUERY_ENDPOINT", "joxette-telemetry:9494");
            EnvVar token = c.getEnv().stream()
                    .filter(e -> e.getName().equals("JOXETTE_TELEMETRY_QUERY_TOKEN")).findFirst().orElseThrow();
            assertThat(token.getValue()).isNull();
            assertThat(token.getValueFrom().getSecretKeyRef().getName()).isEqualTo("joxette-telemetry-auth");
            assertThat(token.getValueFrom().getSecretKeyRef().getKey()).isEqualTo("query-token");
        }
        assertThat(selectors(objs)).isNotEmpty().allSatisfy(s -> assertThat(s)
                .doesNotContainKeys(JoxetteClusterResources.QUERY_CLIENT_LABEL, JoxetteClusterResources.OTLP_CLIENT_LABEL));
    }

    @ParameterizedTest
    @MethodSource("shapes")
    void withoutTelemetryThereIsNoTelemetryEnvOrClientLabel(CatalogBackend backend, int workloads) {
        for (PodTemplateSpec pod : podTemplates(JoxetteClusterResources.build(cluster(backend, false, false)))) {
            assertThat(pod.getMetadata().getLabels()).doesNotContainKey(JoxetteClusterResources.QUERY_CLIENT_LABEL);
            assertThat(pod.getSpec().getContainers().getFirst().getEnv())
                    .noneMatch(e -> e.getName().startsWith("JOXETTE_TELEMETRY_"));
        }
    }

    @ParameterizedTest
    @MethodSource("shapes")
    void everyPodRunsAsThePaketoUserWithAWritableExtensionDirectory(CatalogBackend backend, int workloads) {
        for (PodTemplateSpec pod : podTemplates(JoxetteClusterResources.build(cluster(backend, false, false)))) {
            PodSecurityContext sc = pod.getSpec().getSecurityContext();
            assertThat(sc.getRunAsNonRoot()).isTrue();
            assertThat(sc.getRunAsUser()).isEqualTo(1002L);
            assertThat(sc.getRunAsGroup()).isEqualTo(1001L);
            assertThat(sc.getFsGroup()).isEqualTo(1001L);
            assertThat(sc.getFsGroupChangePolicy()).isEqualTo("OnRootMismatch");
            assertThat(pod.getSpec().getVolumes())
                    .anySatisfy(v -> {
                        assertThat(v.getName()).isEqualTo("duckdb-extensions");
                        assertThat(v.getEmptyDir()).isNotNull();
                    });
            Container c = pod.getSpec().getContainers().getFirst();
            assertThat(c.getVolumeMounts()).anySatisfy(m -> {
                assertThat(m.getName()).isEqualTo("duckdb-extensions");
                assertThat(m.getMountPath()).isEqualTo(JoxetteClusterResources.EXTENSION_DIR);
            });
            assertThat(c.getSecurityContext().getAllowPrivilegeEscalation()).isFalse();
            assertThat(c.getSecurityContext().getCapabilities().getDrop()).containsExactly("ALL");
            assertThat(plainEnv(c))
                    .containsEntry("JOXETTE_DUCKDB_EXTENSION-DIRECTORY", JoxetteClusterResources.EXTENSION_DIR)
                    .containsEntry("JOXETTE_DUCKDB_OFFLINE", "false");
        }
    }

    @Test
    void offlineFlowsIntoTheEnv() {
        PodTemplateSpec pod = podTemplates(JoxetteClusterResources.build(
                cluster(CatalogBackend.embedded, false, true))).getFirst();
        assertThat(plainEnv(pod.getSpec().getContainers().getFirst())).containsEntry("JOXETTE_DUCKDB_OFFLINE", "true");
    }
}
```

- [ ] **Step 2: Run them and confirm they fail.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -pl joxette-operator test -Dtest='TelemetryGuardrailTest,JoxetteClusterResourcesTelemetryTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: `COMPILATION ERROR` … `cannot find symbol … method getTelemetry()`.

- [ ] **Step 3: Spec fields.** In `JoxetteClusterSpec`, add after `private Tiers tiers = new Tiers();`:

```java
    private Telemetry telemetry = new Telemetry();
    private DuckDb duckdb = new DuckDb();
```

Add these nested types before `// ---- accessors`:

```java
    /**
     * Connects the Joxette pods to a telemetry stack the Helm chart installed
     * ({@code telemetry.enabled=true}, usually with {@code joxette.enabled=false}). The
     * operator does not deploy the Collector or joxette-telemetry. Pods get the
     * {@code telemetry.joxette.io/*-client} labels the chart's NetworkPolicies admit.
     */
    public static class Telemetry {
        private boolean enabled = false;
        /** Collector OTLP/HTTP base URL, e.g. {@code http://joxette-otel-collector:4318}. */
        private String otlpEndpoint;
        /** Also export WARN+ / traced log records. */
        private boolean logsEnabled = false;
        /** Quack {@code host:port} of joxette-telemetry, e.g. {@code joxette-telemetry:9494}. */
        private String queryEndpoint;
        /** Secret with the Quack query token (an admin credential), e.g. the chart's {@code joxette-telemetry-auth}. */
        private String queryTokenSecretRef;
        /** Key in {@link #queryTokenSecretRef}. */
        private String queryTokenSecretKey = "query-token";

        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }
        public String getOtlpEndpoint() { return otlpEndpoint; }
        public void setOtlpEndpoint(String otlpEndpoint) { this.otlpEndpoint = otlpEndpoint; }
        public boolean isLogsEnabled() { return logsEnabled; }
        public void setLogsEnabled(boolean logsEnabled) { this.logsEnabled = logsEnabled; }
        public String getQueryEndpoint() { return queryEndpoint; }
        public void setQueryEndpoint(String queryEndpoint) { this.queryEndpoint = queryEndpoint; }
        public String getQueryTokenSecretRef() { return queryTokenSecretRef; }
        public void setQueryTokenSecretRef(String s) { this.queryTokenSecretRef = s; }
        public String getQueryTokenSecretKey() { return queryTokenSecretKey; }
        public void setQueryTokenSecretKey(String s) { this.queryTokenSecretKey = s; }
    }

    /** DuckDB extension handling; the image bundles ducklake, httpfs and quack. */
    public static class DuckDb {
        /** Never download extensions (air-gapped clusters): only installed and bundled ones are used. */
        private boolean offline = false;

        public boolean isOffline() { return offline; }
        public void setOffline(boolean offline) { this.offline = offline; }
    }
```

and after `setTiers(...)`:

```java
    public Telemetry getTelemetry() { return telemetry; }
    public void setTelemetry(Telemetry telemetry) { this.telemetry = telemetry; }
    public DuckDb getDuckdb() { return duckdb; }
    public void setDuckdb(DuckDb duckdb) { this.duckdb = duckdb; }
```

- [ ] **Step 4: Guardrail.** `TelemetryGuardrail.java`:

```java
package com.joxette.operator.cluster;

import java.util.Optional;
import java.util.regex.Pattern;

/**
 * Rejects a {@code spec.telemetry} that would start pods pointing nowhere. Chained into
 * {@link CatalogGuardrail#validate}, so the reconciler and the validating webhook both apply it.
 */
public final class TelemetryGuardrail {

    private static final Pattern HOST_PORT = Pattern.compile("[A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?:\\d{1,5}");

    private TelemetryGuardrail() {
    }

    public static Optional<String> validate(JoxetteClusterSpec spec) {
        JoxetteClusterSpec.Telemetry t = spec.getTelemetry();
        if (t == null || !t.isEnabled()) return Optional.empty();
        String otlp = t.getOtlpEndpoint();
        if (blank(otlp) || !(otlp.startsWith("http://") || otlp.startsWith("https://"))) {
            return Optional.of("telemetry.otlpEndpoint must be the Collector's OTLP/HTTP base URL "
                    + "(e.g. http://joxette-otel-collector:4318) when telemetry.enabled=true");
        }
        if (blank(t.getQueryEndpoint()) || !HOST_PORT.matcher(t.getQueryEndpoint()).matches()) {
            return Optional.of("telemetry.queryEndpoint must be joxette-telemetry's Quack host:port "
                    + "(e.g. joxette-telemetry:9494) when telemetry.enabled=true");
        }
        if (blank(t.getQueryTokenSecretRef()) || blank(t.getQueryTokenSecretKey())) {
            return Optional.of("telemetry.queryTokenSecretRef (and queryTokenSecretKey) must name the Secret "
                    + "holding the Quack query token when telemetry.enabled=true");
        }
        return Optional.empty();
    }

    private static boolean blank(String s) {
        return s == null || s.isBlank();
    }
}
```

In `CatalogGuardrail.validate`, replace the final `return Optional.empty();` with:

```java
        // Catalog shape is safe; telemetry wiring is the next check (same rejection path).
        return TelemetryGuardrail.validate(spec);
```

- [ ] **Step 5: Resources.** In `JoxetteClusterResources`, add the imports `io.fabric8.kubernetes.api.model.PodSecurityContext`, `io.fabric8.kubernetes.api.model.PodSecurityContextBuilder`, `io.fabric8.kubernetes.api.model.SecurityContext` and `io.fabric8.kubernetes.api.model.SecurityContextBuilder`, and the constants:

```java
    /** emptyDir the bundled DuckDB extensions are installed into at startup (Helm: duckdb.extensionDirectory). */
    public static final String EXTENSION_DIR = "/var/lib/duckdb/extensions";
    public static final String QUERY_CLIENT_LABEL = "telemetry.joxette.io/query-client";
    public static final String OTLP_CLIENT_LABEL = "telemetry.joxette.io/otlp-client";
    private static final String EXTENSIONS_VOLUME = "duckdb-extensions";
    /** Paketo buildpack image user/group. */
    private static final long PAKETO_UID = 1002L;
    private static final long PAKETO_GID = 1001L;
```

In `embeddedStatefulSet`:
- change `.withNewTemplate().withNewMetadata().withLabels(labels(name)).endMetadata()` to `.withNewTemplate().withNewMetadata().withLabels(podLabels(labels(name), spec)).endMetadata()`;
- after `.withServiceAccountName(name)` add `.withSecurityContext(podSecurityContext())`;
- after `.withImage(spec.getImage())` add `.withSecurityContext(containerSecurityContext())`;
- after `.addNewVolumeMount().withName("catalog").withMountPath(dir).endVolumeMount()` add `.addNewVolumeMount().withName(EXTENSIONS_VOLUME).withMountPath(EXTENSION_DIR).endVolumeMount()`;
- after `.endContainer()` add `.addNewVolume().withName(EXTENSIONS_VOLUME).withNewEmptyDir().endEmptyDir().endVolume()`.

In `tierDeployment`:
- change `.withNewMetadata().withLabels(tierLabels).endMetadata()` inside `.withNewTemplate()` to `.withNewMetadata().withLabels(podLabels(tierLabels, spec)).endMetadata()`;
- make the same `withSecurityContext` additions (pod and container);
- add `.addNewVolumeMount().withName(EXTENSIONS_VOLUME).withMountPath(EXTENSION_DIR).endVolumeMount()` before `.endContainer()`;
- add the same `.addNewVolume()…endVolume()` after it.

In `env(...)`, insert before `spec.getExtraEnv().forEach((k, v) -> add(env, k, v));`:

```java
        add(env, "JOXETTE_DUCKDB_EXTENSION-DIRECTORY", EXTENSION_DIR);
        add(env, "JOXETTE_DUCKDB_OFFLINE", String.valueOf(spec.getDuckdb().isOffline()));
        JoxetteClusterSpec.Telemetry t = spec.getTelemetry();
        if (t.isEnabled()) {
            add(env, "JOXETTE_TELEMETRY_OTLP_ENABLED", "true");
            add(env, "JOXETTE_TELEMETRY_OTLP_ENDPOINT", t.getOtlpEndpoint());
            add(env, "JOXETTE_TELEMETRY_OTLP_LOGS_ENABLED", String.valueOf(t.isLogsEnabled()));
            add(env, "JOXETTE_TELEMETRY_QUERY_ENABLED", "true");
            add(env, "JOXETTE_TELEMETRY_QUERY_ENDPOINT", t.getQueryEndpoint());
            env.add(secretEnv("JOXETTE_TELEMETRY_QUERY_TOKEN", t.getQueryTokenSecretRef(), t.getQueryTokenSecretKey()));
        }
```

Add the helpers:

```java
    /** Pod-template labels: the workload labels plus the telemetry client labels when wired. Never used for selectors. */
    private static Map<String, String> podLabels(Map<String, String> base, JoxetteClusterSpec spec) {
        Map<String, String> l = new LinkedHashMap<>(base);
        if (spec.getTelemetry().isEnabled()) {
            l.put(QUERY_CLIENT_LABEL, "true");
            l.put(OTLP_CLIENT_LABEL, "true");
        }
        return l;
    }

    /** Mirrors the chart's podSecurityContext: fsGroup makes the catalog PVC writable for the Paketo user. */
    private static PodSecurityContext podSecurityContext() {
        return new PodSecurityContextBuilder()
                .withRunAsNonRoot(true)
                .withRunAsUser(PAKETO_UID)
                .withRunAsGroup(PAKETO_GID)
                .withFsGroup(PAKETO_GID)
                .withFsGroupChangePolicy("OnRootMismatch")
                .build();
    }

    private static SecurityContext containerSecurityContext() {
        return new SecurityContextBuilder()
                .withAllowPrivilegeEscalation(false)
                .withNewCapabilities().withDrop("ALL").endCapabilities()
                .build();
    }
```

- [ ] **Step 6: Example.** `joxette-operator/examples/joxettecluster-telemetry.yaml`:

```yaml
# Embedded cluster wired to a telemetry stack installed by the Helm chart:
#
#   helm upgrade --install joxette-telemetry deploy/helm/joxette -n joxette \
#     --set fullnameOverride=joxette --set joxette.enabled=false --set telemetry.enabled=true \
#     --set objectStore.endpoint=http://rustfs:9000 --set objectStore.existingSecret=joxette-s3
#
# fullnameOverride=joxette gives the Services joxette-otel-collector and joxette-telemetry
# and the Secret joxette-telemetry-auth. Same namespace: the chart's NetworkPolicies admit
# these pods by the labels the operator adds.
apiVersion: joxette.dev/v1alpha1
kind: JoxetteCluster
metadata:
  name: dev
  namespace: joxette
spec:
  image: joxette-service:0.1.0-SNAPSHOT
  clustering:
    mode: catalog
  catalog:
    backend: embedded
    objectStoragePath: s3://joxette-dev/
  kafka:
    bootstrapServers: kafka:9092
  objectStore:
    region: us-east-1
  telemetry:
    enabled: true
    otlpEndpoint: http://joxette-otel-collector:4318
    queryEndpoint: joxette-telemetry:9494
    queryTokenSecretRef: joxette-telemetry-auth
  duckdb:
    offline: false
```

- [ ] **Step 7: Run the tests, the existing operator suite and the CRD generation.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -pl joxette-operator test && grep -o -E 'queryTokenSecretRef|offline' joxette-operator/target/classes/META-INF/fabric8/joxetteclusters.joxette.dev-v1.yml | sort -u`
Expected:
- `Tests run: …, Failures: 0, Errors: 0`, which includes `TelemetryGuardrailTest` (10), `JoxetteClusterResourcesTelemetryTest` (7), the unchanged `JoxetteClusterResourcesTest`, `CatalogGuardrailTest` and `JoxetteClusterValidatingWebhookTest`.
- Then two lines, `offline` and `queryTokenSecretRef`: both new properties are in the regenerated CRD.

- [ ] **Step 8: Commit.**
```bash
git add joxette-operator/src/main/java/com/joxette/operator/cluster/JoxetteClusterSpec.java \
  joxette-operator/src/main/java/com/joxette/operator/cluster/TelemetryGuardrail.java \
  joxette-operator/src/main/java/com/joxette/operator/cluster/CatalogGuardrail.java \
  joxette-operator/src/main/java/com/joxette/operator/cluster/JoxetteClusterResources.java \
  joxette-operator/src/test/java/com/joxette/operator/cluster/TelemetryGuardrailTest.java \
  joxette-operator/src/test/java/com/joxette/operator/cluster/JoxetteClusterResourcesTelemetryTest.java \
  joxette-operator/examples/joxettecluster-telemetry.yaml
git commit -m "Operator: JoxetteCluster spec.telemetry and spec.duckdb, telemetry guardrail, Paketo securityContext

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 8: kind smoke test and docs

**Files:**
- Create: `deploy/kind/dev-deps.yaml`, `deploy/kind/smoke-test.sh`
- Modify: `docs/telemetry.md`, `deploy/helm/joxette/README.md`, `deploy/operator/README.md`, `CLAUDE.md`

**Interfaces:**
- Consumes: everything above; images `joxette-service:dev` and `joxette-telemetry:dev`.

- [ ] **Step 1: Dependencies for kind.** `deploy/kind/dev-deps.yaml`:

```yaml
# Local dependencies for deploy/kind/smoke-test.sh: RustFS (S3) and single-node Kafka,
# mirroring docker-compose.yml. Dev credentials only (the same as docker-compose.yml).
apiVersion: v1
kind: Namespace
metadata:
  name: joxette
---
apiVersion: v1
kind: Secret
metadata:
  name: joxette-s3
  namespace: joxette
type: Opaque
stringData:
  access-key: joxettedev
  secret-key: joxettedev123
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: rustfs
  namespace: joxette
spec:
  replicas: 1
  selector:
    matchLabels: { app: rustfs }
  template:
    metadata:
      labels: { app: rustfs }
    spec:
      containers:
        - name: rustfs
          image: rustfs/rustfs:latest
          env:
            - { name: RUSTFS_VOLUMES, value: /data }
            - { name: RUSTFS_REGION, value: us-east-1 }
            - name: RUSTFS_ACCESS_KEY
              valueFrom: { secretKeyRef: { name: joxette-s3, key: access-key } }
            - name: RUSTFS_SECRET_KEY
              valueFrom: { secretKeyRef: { name: joxette-s3, key: secret-key } }
          ports:
            - { name: s3, containerPort: 9000 }
          readinessProbe:
            tcpSocket: { port: s3 }
            periodSeconds: 5
          volumeMounts:
            - { name: data, mountPath: /data }
      volumes:
        - { name: data, emptyDir: {} }
---
apiVersion: v1
kind: Service
metadata:
  name: rustfs
  namespace: joxette
spec:
  selector: { app: rustfs }
  ports:
    - { name: s3, port: 9000, targetPort: s3 }
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: kafka
  namespace: joxette
spec:
  replicas: 1
  selector:
    matchLabels: { app: kafka }
  template:
    metadata:
      labels: { app: kafka }
    spec:
      containers:
        - name: kafka
          image: apache/kafka-native:latest
          env:
            - { name: KAFKA_NODE_ID, value: "1" }
            - { name: KAFKA_PROCESS_ROLES, value: "broker,controller" }
            - { name: KAFKA_CONTROLLER_QUORUM_VOTERS, value: "1@localhost:9093" }
            - { name: KAFKA_LISTENERS, value: "PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093" }
            - { name: KAFKA_ADVERTISED_LISTENERS, value: "PLAINTEXT://kafka:9092" }
            - { name: KAFKA_LISTENER_SECURITY_PROTOCOL_MAP, value: "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT" }
            - { name: KAFKA_CONTROLLER_LISTENER_NAMES, value: CONTROLLER }
            - { name: KAFKA_INTER_BROKER_LISTENER_NAME, value: PLAINTEXT }
            - { name: KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR, value: "1" }
            - { name: KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR, value: "1" }
            - { name: KAFKA_TRANSACTION_STATE_LOG_MIN_ISR, value: "1" }
            # The bootstrap topics in application.yml exist without Jikkou here.
            - { name: KAFKA_AUTO_CREATE_TOPICS_ENABLE, value: "true" }
            - { name: CLUSTER_ID, value: "joxette-kind-cluster-0001" }
          ports:
            - { name: kafka, containerPort: 9092 }
          readinessProbe:
            tcpSocket: { port: kafka }
            periodSeconds: 5
---
apiVersion: v1
kind: Service
metadata:
  name: kafka
  namespace: joxette
spec:
  selector: { app: kafka }
  ports:
    - { name: kafka, port: 9092, targetPort: kafka }
---
apiVersion: batch/v1
kind: Job
metadata:
  name: create-buckets
  namespace: joxette
spec:
  backoffLimit: 10
  template:
    spec:
      restartPolicy: OnFailure
      containers:
        - name: aws
          image: amazon/aws-cli:latest
          env:
            - { name: AWS_DEFAULT_REGION, value: us-east-1 }
            - name: AWS_ACCESS_KEY_ID
              valueFrom: { secretKeyRef: { name: joxette-s3, key: access-key } }
            - name: AWS_SECRET_ACCESS_KEY
              valueFrom: { secretKeyRef: { name: joxette-s3, key: secret-key } }
          command: ["/bin/sh", "-c"]
          args:
            - >
              aws --endpoint-url http://rustfs:9000 s3 mb s3://joxette-data 2>/dev/null || true;
              aws --endpoint-url http://rustfs:9000 s3 mb s3://joxette-telemetry 2>/dev/null || true;
              aws --endpoint-url http://rustfs:9000 s3 ls s3://joxette-telemetry
```

- [ ] **Step 2: The script.** `deploy/kind/smoke-test.sh`:

```bash
#!/usr/bin/env bash
# Kind smoke test for the telemetry deployment (OTel sub-project 4). Manual: needs docker,
# kind, helm, kubectl and JDK 25. Never prints Secret values and never reads the token Secret.
#
#   deploy/kind/smoke-test.sh                     build images, create cluster, install, assert, delete
#   SKIP_BUILD=1 KEEP_CLUSTER=1 deploy/kind/smoke-test.sh
set -euo pipefail

CLUSTER="${CLUSTER:-joxette-smoke}"
NS=joxette
JDK25="${JDK25:-$HOME/.sdkman/candidates/java/25.5.5.0+3-graal}"
COLLECTOR_IMAGE=otel/opentelemetry-collector-contrib:0.165.0
BUSYBOX=busybox:1.37
ROOT="$(git rev-parse --show-toplevel)"
cd "$ROOT"
K=(kubectl --context "kind-$CLUSTER" -n "$NS")

fail() { echo "SMOKE FAIL: $*" >&2; exit 1; }
step() { echo "==> $*"; }
minutes_ago() { date -u -v-"$1"M +%FT%TZ 2>/dev/null || date -u -d "$1 minutes ago" +%FT%TZ; }

for t in docker kind helm kubectl curl; do command -v "$t" >/dev/null || fail "$t not on PATH"; done

if [[ "${SKIP_BUILD:-0}" != 1 ]]; then
  step "Build: install all modules, then image each one (never -am with build-image)"
  JAVA_HOME="$JDK25" mvn -q install -DskipTests
  JAVA_HOME="$JDK25" mvn -q -pl joxette-service spring-boot:build-image -DskipTests -Djoxette.image.name=joxette-service:dev
  JAVA_HOME="$JDK25" mvn -q -pl joxette-telemetry spring-boot:build-image -DskipTests -Djoxette.image.name=joxette-telemetry:dev
fi

step "Both images carry the DuckDB extension bundle for their own platform"
for img in joxette-service:dev joxette-telemetry:dev; do
  platform="linux_$(docker image inspect "$img" --format '{{.Architecture}}')"
  cid="$(docker create "$img")"
  listing="$(docker export "$cid" | tar -t)"
  docker rm "$cid" >/dev/null
  for ext in ducklake httpfs quack; do
    grep -q "workspace/BOOT-INF/classes/duckdb-extensions/v2.0.1/${platform}/${ext}.duckdb_extension.gz" <<<"$listing" \
      || fail "$img has no bundled $ext for $platform"
  done
done

step "Cluster $CLUSTER"
kind get clusters | grep -qx "$CLUSTER" || kind create cluster --name "$CLUSTER" --wait 120s
docker pull -q "$COLLECTOR_IMAGE" >/dev/null
docker pull -q "$BUSYBOX" >/dev/null
for img in joxette-service:dev joxette-telemetry:dev "$COLLECTOR_IMAGE" "$BUSYBOX"; do
  kind load docker-image "$img" --name "$CLUSTER"
done

PF=""
cleanup() {
  [[ -n "$PF" ]] && kill "$PF" 2>/dev/null || true
  [[ "${KEEP_CLUSTER:-0}" == 1 ]] || kind delete cluster --name "$CLUSTER"
}
trap cleanup EXIT

step "Dependencies: RustFS, Kafka, buckets"
"${K[@]}" apply -f deploy/kind/dev-deps.yaml
"${K[@]}" rollout status deploy/rustfs --timeout=180s
"${K[@]}" rollout status deploy/kafka --timeout=180s
"${K[@]}" wait --for=condition=complete job/create-buckets --timeout=180s

step "Install the chart with telemetry"
helm --kube-context "kind-$CLUSTER" upgrade --install joxette deploy/helm/joxette -n "$NS" \
  -f deploy/helm/joxette/values-kind.yaml -f deploy/helm/joxette/values-kind-telemetry.yaml \
  --wait --timeout 10m
for sts in joxette joxette-telemetry joxette-otel-collector; do
  "${K[@]}" rollout status "statefulset/$sts" --timeout=300s
done

step "PVCs are writable for the non-root users (fsGroup)"
for sts in joxette-telemetry joxette-otel-collector; do
  if "${K[@]}" logs "statefulset/$sts" | grep -qi "permission denied"; then fail "$sts cannot write its PVC"; fi
done

wait_log() { # workload, extended regex, seconds
  local deadline=$((SECONDS + $3))
  until "${K[@]}" logs "$1" | grep -qE "$2"; do
    (( SECONDS < deadline )) || fail "$1 never logged /$2/"
    sleep 2
  done
}

step "Extensions come from the image bundle; Joxette attaches by a non-localhost name"
wait_log statefulset/joxette 'DuckDB extension ducklake loaded \(BUNDLE\)' 60
wait_log statefulset/joxette 'DuckDB extension quack loaded \(BUNDLE\)' 120
wait_log statefulset/joxette 'Telemetry query client attached quack:joxette-telemetry:9494' 120
wait_log statefulset/joxette-telemetry 'DuckDB extension quack loaded \((BUNDLE|ALREADY_INSTALLED)\)' 60

step "Telemetry reads never time out on attach (cold start), and data arrives"
"${K[@]}" port-forward svc/joxette 18080:8080 >/dev/null 2>&1 &
PF=$!
deadline=$((SECONDS + 150)); ok=0
while (( SECONDS < deadline )); do
  url="http://localhost:18080/v1/telemetry/metrics/series?name=joxette.write.channel.depth&step=10&from=$(minutes_ago 10)&to=$(minutes_ago 0)"
  resp="$(curl -s -w $'\n%{http_code}' "$url" || true)"
  code="${resp##*$'\n'}"
  if [[ "$code" == 200 ]]; then ok=1; break; fi
  if grep -q '(attach)' <<<"$resp"; then fail "telemetry read timed out on attach: cold start not fixed"; fi
  sleep 3
done
(( ok == 1 )) || fail "no 200 from /v1/telemetry/metrics/series within 150 s"

step "NetworkPolicy: only labelled clients reach the store and the Collector"
probe() { # pod name, labels ('' = none), host, port
  local args=(run "$1" --rm -i --restart=Never --quiet --image="$BUSYBOX" --image-pull-policy=IfNotPresent)
  if [[ -n "$2" ]]; then args+=(--labels="$2"); fi
  "${K[@]}" "${args[@]}" -- nc -z -w 3 "$3" "$4" >/dev/null 2>&1
}
expect_open()   { probe "$@" || fail "expected $3:$4 reachable with labels '$2'"; }
expect_closed() { if probe "$@"; then fail "expected $3:$4 blocked with labels '$2' (does the CNI enforce NetworkPolicy?)"; fi; }

Q="telemetry.joxette.io/query-client=true"
O="telemetry.joxette.io/otlp-client=true"
expect_open   np-q-open    "$Q" joxette-telemetry 9494
expect_closed np-q-none    ""   joxette-telemetry 9494
expect_closed np-q-otlp    "$O" joxette-telemetry 9494
expect_closed np-i-query   "$Q" joxette-telemetry 4318
expect_closed np-i-otlp    "$O" joxette-telemetry 4318
expect_closed np-a-none    ""   joxette-telemetry 9464
expect_open   np-c-open    "$O" joxette-otel-collector 4318
expect_closed np-c-none    ""   joxette-otel-collector 4318

step "Probes still pass with the policies in place"
for sts in joxette joxette-telemetry joxette-otel-collector; do
  "${K[@]}" rollout status "statefulset/$sts" --timeout=30s
done

echo "SMOKE TEST PASSED"
```

Run: `chmod +x deploy/kind/smoke-test.sh && bash -n deploy/kind/smoke-test.sh && echo syntax-ok`
Expected: `syntax-ok`.

- [ ] **Step 3: Run the smoke test.**
Run: `deploy/kind/smoke-test.sh`
Expected: it ends with `SMOKE TEST PASSED` and exit code 0, and deletes the `joxette-smoke` cluster. Steps that fail print `SMOKE FAIL: …` and exit 1. In particular:
- an `expect_closed` failure means the CNI does not enforce NetworkPolicy, which would be a kind regression: kindnet enforces NetworkPolicy;
- a `(attach)` failure means the cold-start fix did not take effect.

- [ ] **Step 4: Runbook.** In `docs/telemetry.md`:

Replace the Known-limits bullet ``- `INSTALL quack` downloads the extension, so a fresh attach needs network access to the DuckDB extension repository. Air-gapped deployments will see 503 until the extension is pre-installed (sub-project 4).`` with:

```markdown
- `otlp` is a community extension: DuckDB refuses community-signed binaries from a local repository, so it cannot be bundled. joxette-telemetry installs it online once into `TELEMETRY_EXTENSION_DIRECTORY` (the PVC on Kubernetes). See "Air-gapped clusters".
```

Replace the bullet ``- In compose the Collector runs as `user: "0:0"`: …`` so that it ends with: `Kubernetes does not need this: the chart sets fsGroup 10001 on the queue PVC.`

Append:

````markdown
## DuckDB extensions and cold start

Both images bundle the core extensions `ducklake`, `httpfs` and `quack` as a local extension repository (`/workspace/BOOT-INF/classes/duckdb-extensions/v2.0.1/<platform>/`, filled at build time by maven-antrun). `DuckDbExtensions` installs each extension in this order:

1. already installed in the extension directory: LOAD only;
2. present in the bundle: `INSTALL … FROM '<bundle>'`, a local copy;
3. otherwise the network, unless offline.

The first Quack attach therefore no longer downloads `quack`. Joxette also runs a non-blocking warm-up attach once it is ready (`ApplicationReadyEvent`), so the first telemetry read does not pay for the handshake. A failed warm-up only logs a WARN.

| Setting | Joxette | joxette-telemetry |
|---|---|---|
| Extension directory | `joxette.duckdb.extension-directory` (Helm: emptyDir `/var/lib/duckdb/extensions`) | `TELEMETRY_EXTENSION_DIRECTORY` (Helm: `/data/duckdb-extensions` on the PVC) |
| Bundle override | `joxette.duckdb.extension-bundle` | `TELEMETRY_EXTENSION_BUNDLE` |
| Never download | `joxette.duckdb.offline` | `TELEMETRY_EXTENSION_OFFLINE` (`true`/`false`) |

The startup log says where each extension came from: `DuckDB extension quack loaded (BUNDLE)`, `(ALREADY_INSTALLED)` or `(REPOSITORY)`. Builds: `-Dduckdb.bundle.skip=true` skips the download, and `-Dduckdb.extension.repository=<mirror>` uses a mirror. The bundle's platform follows the build host (`linux_arm64` on arm64, otherwise `linux_amd64`).

### Air-gapped clusters

Set `duckdb.offline=true` in Helm. Joxette then needs nothing from the network. joxette-telemetry needs `otlp` on its PVC once:

1. Install with egress to `community-extensions.duckdb.org` allowed. The first start logs `DuckDB extension otlp loaded (REPOSITORY)`.
2. From then on the PVC holds it, and offline restarts log `(ALREADY_INSTALLED)`.

Without that, an offline start fails at once with `… offline mode forbids downloading it`.

## Kubernetes (Helm)

```bash
helm upgrade --install joxette deploy/helm/joxette -n joxette \
  --set telemetry.enabled=true \
  --set objectStore.endpoint=https://s3.eu-west-1.amazonaws.com --set objectStore.existingSecret=joxette-s3
```

`telemetry.enabled=true` adds the following:

- **Collector:** StatefulSet `<fullname>-otel-collector`, one replica, fixed.
  - The config is `files/otel-collector.yaml`, mounted from a ConfigMap; config changes roll the pod.
  - The queue is on a 3Gi PVC with `file_storage.max_size` 2 GiB.
  - It runs as 10001 with fsGroup 10001 and a read-only root filesystem.
  - Probes: HTTP `/` on `:13133`.
- **Store:** StatefulSet `<fullname>-telemetry`, one replica.
  - A 10Gi PVC at `/data` holds the catalog and the extension directory.
  - It runs as 1002:1001 with fsGroup 1001. Probes: HTTP `/health` on `:9464`.
  - Its Service is ClusterIP only, with no way to change that.
  - S3 comes from `telemetry.store.objectStore.*`, falling back to `objectStore.*`. An endpoint and an existing Secret are required for an `s3://` data path.
  - Retention: `telemetry.store.retention.{spans,metrics,maintenance,logs}Days`.
- **Secret** `<fullname>-telemetry-auth` (`ingest-token`, `query-token`):
  - random 32-character tokens, kept across upgrades and on uninstall;
  - or bring your own with `telemetry.auth.existingSecret`.
- **NetworkPolicies:**
  - store `:9494` only from pods labelled `telemetry.joxette.io/query-client=true`;
  - store `:4318` only from the Collector;
  - store `:9464` only from `telemetry.networkPolicy.metricsFrom`;
  - Collector `:4318`/`:4317` only from `telemetry.joxette.io/otlp-client=true`.

  Joxette pods carry both labels when telemetry is on. Keep `telemetry.networkPolicy.enabled=true`: the Quack link is plaintext and the query token is an admin credential.

For operator-managed Joxette clusters, install the chart with `joxette.enabled=false` (only the stack above renders), plus `fullnameOverride=joxette`. Then set `spec.telemetry` on the `JoxetteCluster`; see `joxette-operator/examples/joxettecluster-telemetry.yaml`.

Smoke test on kind: `deploy/kind/smoke-test.sh` (manual; builds both images, installs RustFS + Kafka + the chart, and asserts the bundle, the attach, the first reads and every NetworkPolicy allow and deny).
````

- [ ] **Step 5: Chart and operator READMEs, CLAUDE.md.**

In `deploy/helm/joxette/README.md`, append these rows to the "Key values" table:

```markdown
| `telemetry.enabled` | `false` | Collector + joxette-telemetry + token Secret + NetworkPolicies; wires Joxette to them (see docs/telemetry.md "Kubernetes (Helm)") |
| `telemetry.auth.existingSecret` | `""` | Secret with `ingest-token` / `query-token` (≥ 16 chars); empty generates `<fullname>-telemetry-auth` |
| `telemetry.store.dataPath` | `s3://joxette-telemetry/lake/` | needs `telemetry.store.objectStore.*` or `objectStore.*` endpoint + existingSecret |
| `telemetry.store.retention.*Days` | `30` / `90` / `365` / `14` | spans / metrics / maintenance spans / logs |
| `telemetry.networkPolicy.enabled` | `true` | keep on: the Quack link is plaintext |
| `telemetry.networkPolicy.metricsFrom` | `[]` | peers allowed to scrape joxette-telemetry `:9464` |
| `joxette.enabled` | `true` | `false` renders only the telemetry stack (operator-managed Joxette) |
| `duckdb.offline` | `false` | never download DuckDB extensions (air-gapped); see docs/telemetry.md |
| `podSecurityContext` | uid 1002, gid 1001, fsGroup 1001 | Paketo image user; makes PVCs writable |
```

and under "Quick start" add:

````markdown
### Local (kind) with telemetry

```bash
deploy/kind/smoke-test.sh        # or KEEP_CLUSTER=1 to keep it running afterwards
```
````

In `deploy/operator/README.md`, append:

````markdown
## Telemetry

`JoxetteCluster` `spec.telemetry` wires the pods to a telemetry stack installed by the Helm chart (`joxette.enabled=false`, `telemetry.enabled=true`, `fullnameOverride=joxette`):

```yaml
  telemetry:
    enabled: true
    otlpEndpoint: http://joxette-otel-collector:4318
    queryEndpoint: joxette-telemetry:9494
    queryTokenSecretRef: joxette-telemetry-auth   # key defaults to query-token
  duckdb:
    offline: false                                # true: never download DuckDB extensions
```

The pods get the `telemetry.joxette.io/query-client` and `telemetry.joxette.io/otlp-client` labels the chart's NetworkPolicies admit, so keep them in the chart's namespace or set `telemetry.networkPolicy.clientNamespaceSelector`. The guardrail (reconciler and webhook) rejects an enabled `spec.telemetry` without an `http(s)://` OTLP endpoint, a `host:port` query endpoint and a token Secret. Every pod now runs as the Paketo user (fsGroup 1001) with an emptyDir for DuckDB extensions; existing clusters roll once when the operator is upgraded.
````

In `CLAUDE.md`, after the `- **Pipeline (sub-project 2):** …` bullet in "Telemetry (OpenTelemetry)", add:

```markdown
- **Deploy (sub-project 4):** Helm `telemetry.enabled` adds the Collector (StatefulSet, queue PVC, fsGroup 10001), the joxette-telemetry StatefulSet (PVC, fsGroup 1001, ClusterIP only), the token Secret and strict NetworkPolicies (`:9494` only from `telemetry.joxette.io/query-client=true` pods). `joxette.enabled=false` renders only that stack, for operator-managed clusters (`JoxetteCluster.spec.telemetry`). Core DuckDB extensions (ducklake, httpfs, quack) are bundled into both images and installed by `DuckDbExtensions` (installed → bundle → network; `joxette.duckdb.offline` / `TELEMETRY_EXTENSION_OFFLINE` for air-gapped); `otlp` is community-signed and cannot be bundled. Joxette warms up the Quack attach on `ApplicationReadyEvent`. Smoke: `deploy/kind/smoke-test.sh`.
```

- [ ] **Step 6: Full verification.**
Run:
```bash
helm unittest deploy/helm/joxette
JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn verify
git status --short
```
Expected:
- `Test Suites: 5 passed`, `Tests: 30 passed`.
- `BUILD SUCCESS`, with all modules' unit tests and ITs green. The non-localhost ITs are skipped only on a host without a non-loopback IPv4 interface.
- `git status --short` shows only the Task 8 files plus the untracked `claude-session.txt` / `claude_session.txt`, which stay uncommitted.

- [ ] **Step 7: Commit.**
```bash
git add deploy/kind/dev-deps.yaml deploy/kind/smoke-test.sh docs/telemetry.md \
  deploy/helm/joxette/README.md deploy/operator/README.md CLAUDE.md
git commit -m "kind smoke test for the telemetry deployment; runbook for Helm, operator and air-gapped extensions

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

## Spec coverage

| Spec bullet / input | Task |
|---|---|
| Rollout 4: Helm Collector with PVC | 5 (StatefulSet, `storage` PVC, fsGroup 10001), 8 (kind) |
| Rollout 4: telemetry StatefulSet | 4 (one replica, PVC, fsGroup 1001, HTTP probes, env from `TelemetrySettings`) |
| Rollout 4: Secrets | 4 (generated or existing `ingest-token`/`query-token`, kept via `lookup` + resource-policy), 6 (Joxette `secretKeyRef`), 5 (Collector `secretKeyRef`) |
| Rollout 4: NetworkPolicy | 6 (template + helm-unittest), 8 (kind allow and deny for every port and label) |
| Rollout 4: Operator CRD fields | 7 (`spec.telemetry`, `spec.duckdb`, guardrail via reconciler and webhook, CRD regenerated) |
| Trade-off: Quack token is an admin credential, kept only in Secrets | 4, 6, 7 (never a plain value; Global Constraints: never printed) |
| Trade-off: telemetry Service ClusterIP-only | 4 (hardcoded, test with Joxette `service.type: LoadBalancer`) |
| Trade-off: ingress only from Joxette pods `:9494` and the Collector `:4318` | 6, 8 |
| Collector: single replica, file_storage on PVC, 2 GiB cap, retry on 503 | 5 (`max_size: 2147483648`, `replicas: 1` fixed; existing `retry_on_failure` kept) |
| Collector: health_check `:13133` | 5 (HTTP probes on `health`) |
| joxette-telemetry: retention, housekeeping, S3 from env; tokens ≥ 16 chars | 4 (env mapping, retention guard, S3 guard, 32-char tokens) |
| joxette-telemetry: self-observation `/health`, `/metrics` on 9464 | 4 (probes), 6 (`metricsFrom` scrape rule) |
| Kept: `/actuator/prometheus`, ServiceMonitor, four PrometheusRule alerts unchanged | 6 (`monitoring_kept_test.yaml`; templates not edited) |
| Finding 1: cold start (a) pre-installed extensions, both images, `extension_directory` | 1 (bundle + `DuckDbExtensions`), 2 (telemetry), 3 (Joxette), 6/7 (emptyDir + env), 8 (image and log checks) |
| Finding 1: cold start (b) non-blocking warm-up attach | 3 (`warmUp`, `ApplicationReadyEvent` listener, ITs) |
| Finding 1: air-gapped clusters | 1/2/3 (offline mode), 8 (runbook; `otlp` seeding documented) |
| Finding 2: plaintext Quack → strict, tested NetworkPolicy | 6, 8 |
| Finding 3: Paketo 1002:1001 → fsGroup 1001; Collector fsGroup on PVC | 4, 5, 6, 7 |
| Finding 4: no shells → HTTP probes | 4 (`/health` 9464), 5 (`/` 13133), Joxette probes unchanged |
| Finding 5: retention, housekeeping, S3 from env; tokens ≥ 16 | 4 |
| Finding 6: IT attaching by a non-localhost name | 3 (`TelemetryQueryClientNonLocalhostIT` + control), 8 (DNS name in kind) |
| Testing: `helm lint` + template assertions | 4, 5, 6 (helm-unittest v1.2.1, five suites), 6 Step 7 (`helm template` kind list) |
| Testing: operator unit tests for the new CRD fields | 7 |
| Testing: kind-based smoke test | 8 (manual script; the repo has kind tooling but no CI) |
