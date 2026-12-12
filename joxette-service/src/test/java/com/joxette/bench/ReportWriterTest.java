package com.joxette.bench;

import com.joxette.bench.lake.Layout;
import com.joxette.bench.query.BenchCase;
import com.joxette.bench.query.BenchCase.FilterKind;
import com.joxette.bench.query.BenchCase.Frequency;
import com.joxette.bench.query.BenchCase.QueryKind;
import com.joxette.bench.query.BenchCase.Window;
import com.joxette.bench.query.CaseRunner.CaseResult;
import com.joxette.bench.query.IoCapture;
import com.joxette.bench.query.NoiseRule;
import com.joxette.bench.query.ResultCheck;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link ReportWriter} on a hand-made CSV: a table per query kind and a section per profile, cells
 * {@code warm (cold · bytes % of L0 · files)}, {@code ≈} when the noise rule finds no difference to L0, a non-ok result's
 * status instead of a time (never in the comparisons), and the L4 section from the probe evidence.
 */
class ReportWriterTest {

    @TempDir Path dir;
    String report;

    static BenchCase c(Layout l, LatencyProfile p, QueryKind k, FilterKind f, Frequency fr, Window w) {
        return new BenchCase(l, "S1", "fresh", p, k, f, fr, w);
    }

    static CaseResult result(BenchCase c, String phase, double median, double lo, double hi, long dataBytes, int files,
                             String status) {
        return new CaseResult(c, phase, new NoiseRule.Outcome(true, median, lo, hi, hi),
                new IoCapture.Io(dataBytes, 0, 10, 5, files, 2, 0, -1), new ResultCheck.Fingerprint(7, "ab"), status,
                List.of(median, median, median, median, median));
    }

    /** One case, cold and warm. */
    static void both(ResultsWriter w, BenchCase c, double cold, double warm, double lo, double hi, long bytes, int files,
                     String status, Double share) throws Exception {
        w.write(result(c, "cold", cold, cold, cold, bytes, files, status), share);
        w.write(result(c, "warm", warm, lo, hi, bytes / 10, files, status), share);
    }

    @BeforeEach
    void render() throws Exception {
        Path csv = dir.resolve("results.csv");
        try (ResultsWriter w = new ResultsWriter(csv, "run-1")) {
            QueryKind k = QueryKind.EVENTS_FIRST;
            FilterKind f = FilterKind.ONLY_STRING;
            Double share = 0.000123;
            both(w, c(Layout.L0, LatencyProfile.P0, k, f, Frequency.RARE, Window.H6), 100, 50, 48, 52, 1000, 10, "ok", share);
            both(w, c(Layout.L1, LatencyProfile.P0, k, f, Frequency.RARE, Window.H6), 40, 20, 19.5, 20.5, 250, 3, "ok", share);
            both(w, c(Layout.L3, LatencyProfile.P0, k, f, Frequency.RARE, Window.H6), 90, 50, 49, 52, 900, 9, "ok", share);
            both(w, c(Layout.L2, LatencyProfile.P0, k, f, Frequency.RARE, Window.H6), 10, 5, 4, 6, 10, 1,
                    "mismatch:aa/bb", share);
            w.write(CaseResult.skipped(c(Layout.L4, LatencyProfile.P0, k, f, Frequency.RARE, Window.H6), "cold",
                    "not supported"), share);
            w.write(CaseResult.skipped(c(Layout.L4, LatencyProfile.P0, k, f, Frequency.RARE, Window.H6), "warm",
                    "not supported"), share);
            both(w, c(Layout.L0, LatencyProfile.P0, QueryKind.DENSITY, FilterKind.NONE, null, Window.M15), 8, 4, 3.9, 4.1,
                    500, 2, "ok", null);
            both(w, c(Layout.L1, LatencyProfile.P0, QueryKind.DENSITY, FilterKind.NONE, null, Window.M15), 9, 4.4, 4.3, 4.6,
                    600, 2, "ok", null);
            both(w, c(Layout.L0, LatencyProfile.P1, k, f, Frequency.RARE, Window.H6), 300, 150, 140, 160, 1000, 10, "ok", share);
        }
        Files.writeString(dir.resolve("environment.json"), """
                {"runId": "run-1", "bloomProbe": {"written": true, "usedForSkipping": false,
                 "evidence": "DuckDB v2.0.1\\nrow groups touched, DuckLake scan: absent 10\\nconclusion: DuckLake scans use bloom filters on a plain VARCHAR column but NOT on the VARIANT member"}}
                """);
        Path out = dir.resolve("report.md");
        ReportWriter.write(csv, out);
        report = Files.readString(out);
    }

    /** The table line of the {@code ONLY_STRING RARE H6} row in the given profile's section. */
    String rowLine(String profile) {
        String section = report.substring(report.indexOf("## " + profile));
        return Arrays.stream(section.split("\n")).filter(l -> l.startsWith("| ONLY_STRING | RARE | H6")).findFirst()
                .orElseThrow();
    }

    @Test
    void hasASectionPerProfileAndATablePerQueryKind() {
        assertThat(report).contains("## P0").contains("## P1");
        String p0 = report.substring(report.indexOf("## P0"), report.indexOf("## P1"));
        assertThat(p0).contains("### events, first page").contains("### density")
                .contains("| filter | frequency | window | share | L0 | L1 | L2 | L3 | L4 |");
    }

    @ParameterizedTest(name = "{0}: {1}")
    @CsvSource(delimiter = ';', value = {
            "L0 is the reference: its own bytes are 100 %;| 50.0 (100.0 · 100 % · 10) |",
            "L1 faster, intervals apart: no ≈, bytes 25 % of L0;| 20.0 (40.0 · 25 % · 3) |",
            "L3 overlaps L0's interval: ≈;| ≈ 50.0 (90.0 · 90 % · 9) |",
            "L2 mismatch: the status, no time;| mismatch:aa/bb |",
            "L4: skipped with its reason;| skipped:not supported |",
            "the share column shows the value's share;| 0.0123 % |",
    })
    void cells(String why, String expected) {
        assertThat(rowLine("P0")).as(why).contains(expected);
    }

    @Test
    void aMismatchNeverEntersTheHeadline() {
        String headline = report.substring(report.indexOf("Headline"));
        String l2 = Arrays.stream(headline.split("\n")).filter(l -> l.startsWith("| L2 |")).findFirst().orElseThrow();
        assertThat(l2).doesNotContain("×0.");
        String l1 = Arrays.stream(headline.split("\n")).filter(l -> l.startsWith("| L1 |")).findFirst().orElseThrow();
        assertThat(l1).contains("×0.40").contains("25 %").contains("1 faster");
    }

    @Test
    void l4SectionQuotesTheProbeAndMethodNamesTheRowGroupsColumn() {
        assertThat(report).contains("## L4")
                .contains("used for skipping through DuckLake: **no**")
                .contains("conclusion: DuckLake scans use bloom filters on a plain VARCHAR column but NOT on the VARIANT member")
                .contains("`row_groups`");
    }
}
