package com.joxette.bench;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The orchestrator end to end in {@code smoke} mode (S0, P0, L0–L3, one case per query kind, no filter and an entity
 * filter, fresh and compacted): one CSV row per (case, phase), statuses {@code ok} or {@code skipped:…}, the environment
 * with the DuckDB version, a report table per query kind, and no picked filter value anywhere in the output.
 *
 * <p>Tagged {@code benchmark}: it needs Docker (rustfs and Toxiproxy), and spec 7.1 as amended keeps Docker tests out of
 * the default build. It runs under {@code -Pbench} in about a minute.
 */
@Tag("benchmark")
class IndexReadBenchmarkSmokeTest {

    @TempDir Path dir;

    @Test
    void smokeRunWritesResultsEnvironmentAndReport() throws Exception {
        BenchConfig cfg = new BenchConfig("S0", "smoke", Optional.empty(), List.of(LatencyProfile.P0), dir.resolve("smoke-run"));

        IndexReadBenchmark.Summary s = IndexReadBenchmark.run(cfg);

        List<Map<String, String>> rows = ResultsWriter.read(s.csv());
        // layouts L0, L1, L2, L3 x states fresh, compacted x 4 kinds x (no filter, entity) x 1 window x 2 phases
        assertThat(rows).hasSize(4 * 2 * 4 * 2 * 2);
        Set<String> keys = new HashSet<>();
        for (Map<String, String> r : rows) {
            assertThat(keys.add(String.join("|", r.get("layout"), r.get("state"), r.get("profile"), r.get("kind"),
                    r.get("filter"), r.get("frequency"), r.get("window"), r.get("phase"))))
                    .as("one row per (case, phase): %s", r).isTrue();
            assertThat(r.get("status")).as("%s", r).matches("ok|skipped:.+");
            assertThat(r.get("run_id")).isEqualTo("smoke-run");
        }
        assertThat(rows).as("the entity filter ran somewhere")
                .anyMatch(r -> r.get("filter").equals("ONLY_ENTITY") && r.get("status").equals("ok"));
        assertThat(rows).as("no unchecked answers: L0 ran first").noneMatch(r -> r.get("status").startsWith("unchecked"));

        String env = Files.readString(s.environment());
        assertThat(env).contains("\"duckdbVersion\"").containsPattern("\"duckdbVersion\" ?: ?\"v\\d");
        assertThat(env).contains("\"bloomProbe\"").contains("\"bucketBytes\"");

        String report = Files.readString(s.report());
        assertThat(report).contains("### density").contains("### values").contains("### events, first page")
                .contains("### events, next page");

        assertThat(s.pickedValues()).as("the run picked a value to filter on").isNotEmpty();
        String csvText = Files.readString(s.csv());
        for (String value : s.pickedValues()) {
            assertThat(csvText).as("results.csv holds no filter value").doesNotContain(value);
            assertThat(report).as("the report holds no filter value").doesNotContain(value);
            assertThat(env).as("environment.json holds no filter value").doesNotContain(value);
        }
    }
}
