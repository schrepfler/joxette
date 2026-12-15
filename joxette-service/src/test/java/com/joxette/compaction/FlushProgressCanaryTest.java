package com.joxette.compaction;

import com.joxette.support.DuckDBTestSupport;
import org.duckdb.DuckDBPreparedStatement;
import org.duckdb.QueryProgress;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Canary for the live progress of {@code ducklake_flush_inlined_data}. Joxette doesn't show progress for a (paused)
 * flush because DuckDB can't report it (design {@code docs/superpowers/specs/2026-12-15-maintenance-wait-design.md},
 * "Non-goals"):
 * <ul>
 *   <li>{@code getQueryProgress()} is -1 unless {@code enable_progress_bar} is set, and it is off by default outside the
 *       DuckDB CLI ({@code ClientConfig::enable_progress_bar = false}, DuckDB 2.0.1);</li>
 *   <li>DuckLake writes the delete files of inlined deletions while the CALL is bound
 *       ({@code FlushInlinedDataBind} → {@code FlushInlinedFileDeletions}, ducklake {@code 08089b16dc}), i.e. inside
 *       {@code prepareStatement}, before any progress is tracked; that phase is what makes a flush slow on object
 *       storage (duckdb/ducklake#2038).</li>
 * </ul>
 * When one of these tests fails, DuckDB/DuckLake changed: REVISIT the flush progress decision (a "files written /
 * total" line from the HTTP log was the fallback; real progress may now be available) and update the design doc.
 */
class FlushProgressCanaryTest {

    private static final String REVISIT = "DuckDB/DuckLake behaviour changed: revisit live flush progress "
            + "(docs/superpowers/specs/2026-12-15-maintenance-wait-design.md, duckdb/ducklake#2038)";
    private static final String FLUSH = "CALL ducklake_flush_inlined_data('lake', table_name => 't')";
    private static final int PARTITIONS = 64;

    @TempDir
    Path dir;

    private Connection conn;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newDuckLakeConnection(dir);
        exec("CALL lake.set_option('data_inlining_row_limit', 2000)");
        exec("CREATE TABLE lake.t (id BIGINT, bucket INTEGER, payload VARCHAR)");
        exec("ALTER TABLE lake.t SET PARTITIONED BY (bucket)");
        insertInlined(0, 1000);
        exec(FLUSH);   // one data file per partition
        exec("DELETE FROM lake.t WHERE id < " + PARTITIONS);   // one inlined deletion per data file
        exec(FLUSH);   // first delete files
        // pending for the flush under test: deletions on files that already have a delete file, plus new rows
        exec("DELETE FROM lake.t WHERE id >= " + PARTITIONS + " AND id < " + 2 * PARTITIONS);
        insertInlined(1000, 1500);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (conn != null) conn.close();
    }

    @Test
    void progressStaysMinusOneThroughAFlushWithTheDefaultSettings() throws Exception {
        assertThat(scalar("SELECT current_setting('enable_progress_bar')::VARCHAR"))
                .as(REVISIT + ": enable_progress_bar is now on by default").isEqualTo("false");

        List<Double> samples = flushWhileSampling();

        assertThat(samples).as("progress was sampled").isNotEmpty();
        assertThat(samples).as(REVISIT + ": getQueryProgress() reported progress during a flush").containsOnly(-1.0);
    }

    @Test
    void deleteFilesAreWrittenWhenTheFlushIsPreparedNotWhenItRuns() throws Exception {
        exec("SET enable_progress_bar = true");   // even with tracking on, this phase can't report progress
        long before = deleteFilesOnDisk();

        try (DuckDBPreparedStatement ps = conn.prepareStatement(FLUSH).unwrap(DuckDBPreparedStatement.class)) {
            long afterPrepare = deleteFilesOnDisk();
            QueryProgress progress = ps.getQueryProgress();

            assertThat(afterPrepare - before)
                    .as(REVISIT + ": the delete files are no longer written while the flush is prepared")
                    .isEqualTo(PARTITIONS);
            assertThat(progress.getPercentage()).as(REVISIT + ": progress reported before execution").isEqualTo(-1.0);
            ps.execute();
        }
        assertThat(deleteFilesOnDisk() - before).as("execute writes no further delete files").isEqualTo(PARTITIONS);
    }

    /** Prepares and runs the flush while another thread samples {@code getQueryProgress()} as fast as it can. */
    private List<Double> flushWhileSampling() throws Exception {
        List<Double> samples = new CopyOnWriteArrayList<>();
        AtomicBoolean done = new AtomicBoolean();
        try (DuckDBPreparedStatement ps = conn.prepareStatement("SELECT 1").unwrap(DuckDBPreparedStatement.class)) {
            // getQueryProgress() reads the connection's progress, whichever statement asks
            Thread sampler = Thread.ofPlatform().start(() -> {
                while (!done.get()) {
                    try {
                        samples.add(ps.getQueryProgress().getPercentage());
                    } catch (SQLException e) {
                        throw new IllegalStateException(e);
                    }
                    Thread.onSpinWait();
                }
            });
            try {
                exec(FLUSH);
            } finally {
                done.set(true);
                sampler.join();
            }
        }
        return samples;
    }

    private void insertInlined(int from, int to) throws SQLException {
        for (int start = from; start < to; start += 500) {   // under the inlining limit: stays inlined
            exec("INSERT INTO lake.t SELECT i, i % " + PARTITIONS + ", repeat('x', 100) FROM range(" + start + ", "
                    + Math.min(to, start + 500) + ") r(i)");
        }
    }

    private long deleteFilesOnDisk() throws IOException {
        Path files = dir.resolve("files");
        if (!Files.exists(files)) return 0;
        try (Stream<Path> walk = Files.walk(files)) {
            return walk.filter(p -> p.getFileName().toString().endsWith("-delete.parquet")).count();
        }
    }

    private Object scalar(String sql) throws SQLException {
        try (Statement st = conn.createStatement(); var rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getObject(1);
        }
    }

    private void exec(String sql) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }
}
