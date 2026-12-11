package com.joxette.replay;

import com.joxette.compaction.CompactionLockManager;
import com.joxette.config.JoxetteProperties;
import com.joxette.db.SchemaManager;
import com.joxette.index.EntityIndexScrubService;
import com.joxette.management.ConfigRepository;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import tools.jackson.databind.ObjectMapper;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * Topic and entity storage stats report bytes, not {@code duckdb_tables().estimated_size} (an estimated row
 * count, which the topic page used to format as bytes: 799,552 rows showed as "780.8 KB" for 1.19 GB of Parquet).
 */
class CassetteLifecycleServiceStatsTest {

    static final String TOPIC = "stats.topic";             // general_stats_topic
    static final String TABLE = "general_stats_topic";
    /** ~300 raw bytes per value, so a row is far more than the 1 byte a row count would claim. */
    static final String PAD = "x".repeat(300);

    @TempDir
    Path dir;

    Connection conn;
    CassetteLifecycleService service;

    @BeforeEach
    void open() throws SQLException {
        conn = DuckDBTestSupport.newDuckLakeConnection(dir);
        DuckDBTestSupport.initSchema(conn);
        try (Statement st = conn.createStatement()) {
            st.execute(SchemaManager.generalCassetteDdl("lake", TABLE, "VARIANT"));
            st.execute(SchemaManager.entityCassetteDdl("lake", "entity_order", "VARIANT"));
        }
        JoxetteProperties props = new JoxetteProperties();
        props.getCatalog().setPath(dir.resolve("joxette.ducklake").toString());
        CompactionLockManager locks = new CompactionLockManager(conn, props, DuckDBTestSupport.newInstanceRegistry(conn));
        service = new CassetteLifecycleService(conn, props, new ConfigRepository(conn, props), Optional.empty(), null,
                new ObjectMapper(), locks, null, new EntityIndexScrubService(conn, locks));
    }

    @AfterEach
    void close() throws SQLException {
        if (conn != null) conn.close();
    }

    void inliningLimit(int rows) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute("CALL lake.set_option('data_inlining_row_limit', " + rows + ")");
        }
    }

    /** {@code n} general rows with offsets {@code from..from+n-1}, in one insert (inlined iff n ≤ the inlining limit). */
    void insertGeneral(int from, int n) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute("INSERT INTO lake.main." + TABLE + " (recorded_at, kafka_offset, kafka_partition,"
                    + " kafka_timestamp, kafka_key, kafka_value) SELECT now(), i, 0, now(), ('k' || i)::BLOB,"
                    + " ('{\"i\":' || i || ',\"pad\":\"" + PAD + "\"}')::BLOB FROM range(" + from + ", " + (from + n)
                    + ") t(i)");
        }
    }

    long parquetBytes(String table) throws SQLException {
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT COALESCE(SUM(data_file_size_bytes), 0)"
                     + " FROM ducklake_list_files('lake', '" + table + "')")) {
            rs.next();
            return rs.getLong(1);
        }
    }

    @Test
    void allFlushed_sizeIsTheParquetBytes_notTheRowCount() throws SQLException {
        inliningLimit(0);
        insertGeneral(0, 3000);

        CassetteStats stats = service.getTopicCassetteStats(TOPIC);

        long parquet = parquetBytes(TABLE);
        assertThat(parquet).isPositive();
        assertThat(stats.rowCount()).isEqualTo(3000);
        assertThat(stats.inlinedRows()).isZero();
        assertThat(stats.flushedSizeBytes()).isEqualTo(parquet);
        assertThat(stats.estimatedSizeBytes()).isEqualTo(parquet).isNotEqualTo(stats.rowCount());
    }

    @Test
    void allInlined_sizeIsTheRawKeyAndValueBytes() throws SQLException {
        inliningLimit(10_000);
        insertGeneral(0, 200);

        CassetteStats stats = service.getTopicCassetteStats(TOPIC);

        assertThat(stats.rowCount()).isEqualTo(200);
        assertThat(stats.inlinedRows()).isEqualTo(200);
        assertThat(stats.flushedSizeBytes()).isZero();
        // value {"i":N,"pad":"x…"} is 300 + ~17 bytes, key kN 2–4 bytes
        assertThat(stats.estimatedSizeBytes()).isBetween(200L * 318, 200L * 325);
    }

    @Test
    void mixed_inlinedRowsArePricedAtTheParquetBytesPerFlushedRow() throws SQLException {
        inliningLimit(0);
        insertGeneral(0, 3000);
        inliningLimit(10_000);
        insertGeneral(3000, 1000);

        CassetteStats stats = service.getTopicCassetteStats(TOPIC);

        long parquet = parquetBytes(TABLE);
        assertThat(stats.rowCount()).isEqualTo(4000);
        assertThat(stats.inlinedRows()).isEqualTo(1000);
        assertThat(stats.flushedSizeBytes()).isEqualTo(parquet);
        assertThat(stats.estimatedSizeBytes()).isCloseTo(parquet + parquet / 3, within(1L));
    }

    @Test
    void entityStats_totalAndBucketsAreBytes() throws SQLException {
        inliningLimit(0);
        try (Statement st = conn.createStatement()) {
            st.execute("INSERT INTO lake.main.entity_order (recorded_at, entity_id, bucket, topic, kafka_offset,"
                    + " kafka_partition, kafka_timestamp, kafka_value) SELECT now(), 'o' || i, i % 2, 'orders', i, 0,"
                    + " now(), ('{\"pad\":\"" + PAD + "\"}')::BLOB FROM range(0, 1000) t(i)");
        }

        EntityStorageStats stats = service.getEntityTypeStorageStats("order");

        long parquet = parquetBytes("entity_order");
        assertThat(parquet).isPositive();
        assertThat(stats.totalRows()).isEqualTo(1000);
        assertThat(stats.totalEstimatedSizeBytes()).isEqualTo(parquet);
        assertThat(stats.totalFlushedSizeBytes()).isEqualTo(parquet);
        assertThat(stats.buckets()).hasSize(2)
                .allSatisfy(b -> assertThat(b.estimatedSizeBytes()).isEqualTo(parquet * 500 / 1000));
    }

    @ParameterizedTest(name = "flushed={0} rows={1} inlined={2} → {4}")
    @CsvSource({
            // flushedBytes, rowCount, inlinedRows, rawInlined, expected
            "1000, 100, 0, 999, 1000",     // nothing inlined: the Parquet bytes
            "1000, 100, 50, 999, 2000",    // 50 flushed rows at 20 B each, 50 inlined priced the same
            "0, 40, 40, 4321, 4321",       // all inlined: raw key + value bytes
            "1000, 40, 40, 4321, 1000",    // deletes skewed the count: no flushed rows left to price with
            "0, 0, 0, 7, 0",               // empty table
    })
    void estimateTableBytes(long flushed, long rows, long inlined, long raw, long expected) throws SQLException {
        assertThat(CassetteLifecycleService.estimateTableBytes(flushed, rows, inlined, () -> raw)).isEqualTo(expected);
    }
}
