package com.joxette.compaction;

import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;

import static org.assertj.core.api.Assertions.assertThat;

/** {@link CassetteCatalogStats#pendingDeleteFiles}: data files a flush will write a delete file for. Real DuckLake. */
class CassetteCatalogStatsTest {

    private static final String TABLE = "entity_order";

    @TempDir
    Path dir;

    private Connection conn;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newDuckLakeConnection(dir);
        exec("CALL lake.set_option('data_inlining_row_limit', 1000)");
        exec("CREATE TABLE lake.main." + TABLE + " (id BIGINT, bucket INTEGER)");
        exec("ALTER TABLE lake.main." + TABLE + " SET PARTITIONED BY (bucket)");
        exec("INSERT INTO lake.main." + TABLE + " SELECT i, i % 8 FROM range(80) r(i)");
        exec("CALL ducklake_flush_inlined_data('lake', table_name => '" + TABLE + "')");   // 8 data files
    }

    @AfterEach
    void tearDown() throws Exception {
        if (conn != null && !conn.isClosed()) conn.close();
    }

    @Test
    void noInlinedDeletes_isZero() {
        assertThat(CassetteCatalogStats.pendingDeleteFiles(conn, TABLE)).isZero();
    }

    @Test
    void countsDataFilesWithPendingDeletes() throws Exception {
        exec("DELETE FROM lake.main." + TABLE + " WHERE id IN (0, 8, 1, 2)");   // buckets 0 (twice), 1, 2

        assertThat(CassetteCatalogStats.pendingDeleteFiles(conn, TABLE)).isEqualTo(3);

        exec("CALL ducklake_flush_inlined_data('lake', table_name => '" + TABLE + "')");
        assertThat(CassetteCatalogStats.pendingDeleteFiles(conn, TABLE)).as("flushed deletions are no longer pending")
                .isZero();
    }

    @Test
    void unknownTable_isZero() {
        assertThat(CassetteCatalogStats.pendingDeleteFiles(conn, "entity_nope")).isZero();
    }

    @Test
    void anUnreadableCatalog_isMinusOne() throws Exception {
        conn.close();

        assertThat(CassetteCatalogStats.pendingDeleteFiles(conn, TABLE)).isEqualTo(-1);
    }

    private void exec(String sql) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }
}
