package com.joxette.timeline;

import com.joxette.db.SchemaManager;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Guards the late fetch's pruning, which no static predicate provides: the page's rows are joined back to {@code src} on
 * {@code kafka_timestamp}, and DuckDB turns that hash join's build side into a dynamic filter on the second scan. If a
 * future DuckDB stops doing so, the statement stays correct but reads the whole window twice: this test fails first.
 *
 * <p>Plain {@code EXPLAIN} can't show it (dynamic filters exist only at run time), so it checks the precondition there
 * (a hash join on {@code kafka_timestamp = pg_ts}), and the filter itself with {@code EXPLAIN ANALYZE}: a predicate on
 * {@code kafka_timestamp} marked {@code optional} (DuckDB's marker for pushed-down join filters; the window bounds are
 * not optional). The plan text is compared with box-drawing characters and whitespace removed, so the renderer's
 * wrapping doesn't matter.
 */
class StreamSqlEventsPlanTest {

    static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");

    @TempDir Path dir;
    Connection conn;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newDuckLakeConnection(dir);
        try (Statement st = conn.createStatement()) {
            st.execute("CALL lake.set_option('data_inlining_row_limit', 0)");
            st.execute(SchemaManager.generalCassetteDdl("lake", "general_orders_events", "VARIANT"));
            st.execute("INSERT INTO lake.main.general_orders_events (recorded_at, kafka_offset, kafka_partition, kafka_timestamp,"
                    + " kafka_key, kafka_value, headers, message_type) SELECT make_timestamptz(" + StreamSql.micros(T0)
                    + " + i * 1000000), i, 0, make_timestamptz(" + StreamSql.micros(T0) + " + i * 1000000), NULL,"
                    + " encode('{\"n\":' || i || '}'), [], NULL FROM range(1000) t(i)");
        }
    }

    @AfterEach
    void tearDown() throws Exception {
        conn.close();
    }

    SqlQuery events() {
        ResolvedSource src = ResolvedSource.ofTopics(List.of("orders.events"), Map.of());
        StreamQuery q = StreamQuery.of("orders.events", null, null, "topic", null, null, null, T0, T0.plusSeconds(3600));
        return new StreamSql().events(src, q, null, 11, null, List.of(), true);
    }

    String plan(String explain, SqlQuery q) throws SQLException {
        StringBuilder out = new StringBuilder();
        try (PreparedStatement ps = conn.prepareStatement(explain + " " + q.sql())) {
            q.bind(ps);
            try (ResultSet rs = ps.executeQuery()) {
                int n = rs.getMetaData().getColumnCount();
                while (rs.next()) for (int i = 1; i <= n; i++) out.append(rs.getString(i)).append('\n');
            }
        }
        return out.toString().replaceAll("[\\s\\u2500-\\u257F]", "");
    }

    @Test
    void thePagesRowsAreFetchedThroughAHashJoinOnKafkaTimestamp() throws Exception {
        assertThat(plan("EXPLAIN", events())).contains("HashJoin").contains("kafka_timestamp=pg_ts");
    }

    @Test
    void theJoinPushesADynamicKafkaTimestampFilterIntoTheSecondScan() throws Exception {
        assertThat(plan("EXPLAIN ANALYZE", events())).contains("DynamicFilters:").contains("optional:(kafka_timestamp");
    }
}
