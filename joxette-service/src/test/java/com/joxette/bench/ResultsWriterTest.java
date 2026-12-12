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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** {@link ResultsWriter}: the CSV's columns, one row per (case, phase), statuses, and nothing but a value's share. */
class ResultsWriterTest {

    @TempDir Path dir;

    static final BenchCase FILTERED = new BenchCase(Layout.L1, "S1", "fresh", LatencyProfile.P1, QueryKind.EVENTS_FIRST,
            FilterKind.ONLY_STRING, Frequency.RARE, Window.H6);
    static final BenchCase UNFILTERED = new BenchCase(Layout.L0, "S1", "compacted", LatencyProfile.P0, QueryKind.DENSITY,
            FilterKind.NONE, null, Window.M15);

    static CaseResult ok(BenchCase c, String phase) {
        return new CaseResult(c, phase, new NoiseRule.Outcome(true, 12.5, 12.0, 13.0, 14.0),
                new IoCapture.Io(1000, 200, 30, 7, 3, 1, 9, 2), new ResultCheck.Fingerprint(2001, "00ff"), "ok",
                List.of(12.0, 12.5, 13.0, 12.4, 12.6));
    }

    @Test
    void headerHasTheBriefsColumnsWithRowGroupsAfterFilesOpened() throws Exception {
        Path csv = dir.resolve("results.csv");
        try (ResultsWriter w = new ResultsWriter(csv, "run-1")) {
            assertThat(w.rows()).isZero();
        }
        assertThat(Files.readAllLines(csv).getFirst()).isEqualTo(
                "run_id,layout,dataset,state,profile,kind,filter,frequency,window,phase,median_ms,lo_ms,hi_ms,p90_ms,runs,"
                        + "data_bytes,footer_bytes,catalog_bytes,read_requests,files_opened,row_groups,http_gets,http_heads,"
                        + "rows,hash,status,value_share");
    }

    @Test
    void writesOneRowPerResultWithEveryField() throws Exception {
        Path csv = dir.resolve("results.csv");
        try (ResultsWriter w = new ResultsWriter(csv, "run-1")) {
            w.write(ok(FILTERED, "cold"), 0.000123);
            w.write(ok(UNFILTERED, "warm"), null);
            assertThat(w.rows()).isEqualTo(2);
        }
        List<Map<String, String>> rows = ResultsWriter.read(csv);
        assertThat(rows).hasSize(2);
        Map<String, String> a = rows.get(0);
        assertThat(a).containsEntry("run_id", "run-1").containsEntry("layout", "L1").containsEntry("dataset", "S1")
                .containsEntry("state", "fresh").containsEntry("profile", "P1").containsEntry("kind", "EVENTS_FIRST")
                .containsEntry("filter", "ONLY_STRING").containsEntry("frequency", "RARE").containsEntry("window", "H6")
                .containsEntry("phase", "cold").containsEntry("median_ms", "12.500").containsEntry("lo_ms", "12.000")
                .containsEntry("hi_ms", "13.000").containsEntry("p90_ms", "14.000").containsEntry("runs", "5")
                .containsEntry("data_bytes", "1000").containsEntry("footer_bytes", "200").containsEntry("catalog_bytes", "30")
                .containsEntry("read_requests", "7").containsEntry("files_opened", "3").containsEntry("row_groups", "2")
                .containsEntry("http_gets", "1").containsEntry("http_heads", "9").containsEntry("rows", "2001")
                .containsEntry("hash", "00ff").containsEntry("status", "ok").containsEntry("value_share", "0.000123");
        assertThat(rows.get(1)).containsEntry("frequency", "").containsEntry("value_share", "")
                .containsEntry("state", "compacted").containsEntry("filter", "NONE");
    }

    @Test
    void skippedResultsKeepTheirStatusAndLeaveMeasurementsEmpty() throws Exception {
        Path csv = dir.resolve("results.csv");
        try (ResultsWriter w = new ResultsWriter(csv, "run-1")) {
            w.write(CaseResult.skipped(FILTERED, "warm", "no value at 0.0100 % (closest 0.0500 %)"), null);
        }
        Map<String, String> r = ResultsWriter.read(csv).getFirst();
        assertThat(r).containsEntry("status", "skipped:no value at 0.0100 % (closest 0.0500 %)")
                .containsEntry("median_ms", "").containsEntry("data_bytes", "").containsEntry("row_groups", "")
                .containsEntry("hash", "").containsEntry("phase", "warm");
    }

    @ParameterizedTest
    @ValueSource(strings = {"error:a, b", "has \"quotes\"", "line\nbreak", "plain"})
    void statusesRoundTripThroughCsvQuoting(String status) throws Exception {
        Path csv = dir.resolve("results.csv");
        try (ResultsWriter w = new ResultsWriter(csv, "run-1")) {
            w.write(new CaseResult(FILTERED, "cold", null, null, null, status, List.of()), null);
        }
        assertThat(ResultsWriter.read(csv).getFirst()).containsEntry("status", status);
    }
}
