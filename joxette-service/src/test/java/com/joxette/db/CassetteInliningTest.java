package com.joxette.db;

import com.joxette.compaction.CassetteCatalogStats;
import com.joxette.compaction.CassetteCatalogStats.TableStats;
import com.joxette.config.JoxetteProperties;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code joxette.catalog.inlining-row-limit} end to end: {@link DuckLakeManager} attaches a real
 * file-backed DuckLake catalog (local data path, no object store), then write batches shaped like
 * the entity write path go into an {@code entity_*} table partitioned by {@code (bucket, month)}.
 */
class CassetteInliningTest {

    private static final String TABLE = "entity_fixture";

    @TempDir
    Path dir;

    private Connection conn;

    @BeforeEach
    void setUp() throws SQLException {
        conn = DriverManager.getConnection("jdbc:duckdb:");
    }

    @AfterEach
    void tearDown() throws SQLException {
        if (conn != null) conn.close();
    }

    private void attach(Integer inliningRowLimit) throws SQLException {
        var props = new JoxetteProperties();
        props.getCatalog().setPath(dir.resolve("catalog.ducklake").toString());
        props.getCatalog().setObjectStoragePath(dir.resolve("files") + "/");
        props.getCatalog().setAutoMigrate(false);
        if (inliningRowLimit != null) {
            props.getCatalog().setInliningRowLimit(inliningRowLimit);
        } // else: the property default
        new DuckLakeManager(conn, props).initialize();
        exec(SchemaManager.entityCassetteDdl("lake", TABLE, "VARIANT"));
    }

    @Test
    void defaultProperties_inlineA140RowBatchOver75Buckets() throws SQLException {
        attach(null);

        insertBatch(140, 75);

        assertThat(option()).isEqualTo(String.valueOf(JoxetteProperties.Catalog.DEFAULT_INLINING_ROW_LIMIT));
        assertThat(stats()).isEqualTo(new TableStats(0, 140));
        assertThat(count()).as("inlined rows are readable").isEqualTo(140);
    }

    /**
     * The findings' write fan-out: a batch spread over N partitions becomes N Parquet files when it
     * is not inlined. With a real limit it becomes no files until the flush, which then writes one
     * file per partition for everything buffered so far.
     */
    @ParameterizedTest(name = "limit={0}, {1} batches of {2} rows over {3} buckets -> {4} files before flush")
    @CsvSource({
            // limit, batches, rows/batch, buckets, files before flush, files after flush
            "10,      3, 140, 75, 225, 225",   // DuckLake's default: every batch fans out
            "2000,    3, 140, 75,   0,  75",   // inlined, then one file per (bucket, month)
            "2000,    1, 2500, 75, 75,  75",   // a batch above the limit is written directly
            "0,       2, 140, 75, 150, 150",   // inlining disabled
    })
    void inliningLimit_decidesHowManyFilesABatchMakes(int limit, int batches, int rows, int buckets,
                                                      long filesBeforeFlush, long filesAfterFlush)
            throws SQLException {
        attach(limit);
        for (int b = 0; b < batches; b++) insertBatch(rows, buckets);

        assertThat(stats().dataFiles()).isEqualTo(filesBeforeFlush);

        DuckDBTestSupport.flushInlinedData(conn);

        assertThat(stats()).isEqualTo(new TableStats(filesAfterFlush, 0));
        assertThat(count()).isEqualTo((long) batches * rows);
    }

    @Test
    void tableScopedFlush_leavesOtherTablesInlined() throws SQLException {
        attach(2000);
        exec(SchemaManager.entityCassetteDdl("lake", "entity_other", "VARIANT"));
        insertBatch(50, 10);
        exec("INSERT INTO lake.main.entity_other (recorded_at, entity_id, bucket, topic, kafka_offset, "
                + "kafka_partition, kafka_timestamp) SELECT now(), 'x', 1, 't', i, 0, now() FROM range(7) t(i)");

        exec("CALL ducklake_flush_inlined_data('lake', table_name => '" + TABLE + "')");

        var stats = CassetteCatalogStats.read(conn);
        assertThat(stats.get(TABLE)).isEqualTo(new TableStats(10, 0));
        assertThat(stats.get("entity_other")).isEqualTo(new TableStats(0, 7));
    }

    // -------------------------------------------------------------------------

    /** One multi-row INSERT, like EntityCassetteBatchWriter: {@code rows} rows over {@code buckets} buckets. */
    private void insertBatch(int rows, int buckets) throws SQLException {
        exec("INSERT INTO lake.main." + TABLE + " (recorded_at, entity_id, bucket, topic, kafka_offset, "
                + "kafka_partition, kafka_timestamp, kafka_value, metadata, headers) "
                + "SELECT now(), 'e' || i, i % " + buckets + ", 'feed', i, 0, now(), 'v'::BLOB, "
                + "'{\"a\":1}'::JSON::VARIANT, [{'key': 'k', 'value': 'v'}] FROM range(" + rows + ") t(i)");
    }

    private TableStats stats() {
        return CassetteCatalogStats.read(conn).getOrDefault(TABLE, new TableStats(0, 0));
    }

    private String option() throws SQLException {
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT value FROM ducklake_options('lake') "
                     + "WHERE option_name = 'data_inlining_row_limit'")) {
            return rs.next() ? rs.getString(1) : null;
        }
    }

    private long count() throws SQLException {
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT count(*) FROM lake.main." + TABLE)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    private void exec(String sql) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }
}
