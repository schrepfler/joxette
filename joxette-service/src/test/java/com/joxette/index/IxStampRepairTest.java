package com.joxette.index;

import com.joxette.compaction.CompactionLockManager;
import com.joxette.config.JoxetteProperties;
import com.joxette.db.SchemaManager;
import com.joxette.lifecycle.BackgroundTaskRegistry;
import com.joxette.support.DuckDBTestSupport;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The startup repair of rows an older node scrubbed ({@code metadata} NULLed, {@code ix_stamp} left): it clears
 * {@code ix_stamp} where {@code metadata} is NULL, only on general tables with the column whose topic has a written
 * stamp, on its own {@code duplicate()}.
 */
class IxStampRepairTest {

    static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");
    static final String SCHEMA = "{\"entities\":{\"order\":\"VARCHAR\"},\"stamp\":\"VARCHAR\",\"skipped\":\"VARCHAR[]\"}";
    static final String S1 = "00000000000000e1";

    @TempDir Path dir;
    Connection conn;
    CompactionLockManager locks;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newDuckLakeConnection(dir);
        DuckDBTestSupport.initSchema(conn);
        locks = new CompactionLockManager(conn, new JoxetteProperties(), DuckDBTestSupport.newInstanceRegistry(conn));
    }

    @AfterEach
    void tearDown() throws Exception {
        conn.close();
    }

    /** A general table of {@code topic} with: offset 1 indexed, offset 2 indexed then scrubbed by an old node, offset 3 never indexed. */
    void table(String topic) throws SQLException {
        exec(SchemaManager.generalCassetteDdl("lake", "general_" + topic.replace('.', '_'), "VARIANT"));
        for (long offset = 1; offset <= 3; offset++) {
            String md = offset == 3 ? null : "{\"entities\":{\"order\":\"o-" + offset + "\"},\"stamp\":\"" + S1 + "\"}";
            DuckDBTestSupport.insertIndexedRow(conn, topic, 0, offset, T0.plusSeconds(offset), "k", "{}", null, null, md,
                    SCHEMA);
        }
        exec("UPDATE lake.main.general_" + topic.replace('.', '_') + " SET metadata = NULL WHERE kafka_offset = 2");
    }

    void stamp(String topic, boolean written) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO metadata_index_stamps (stamp, topic, config,"
                + " first_used_at, written_from) VALUES (?, ?, '{}', now(), " + (written ? "now()" : "NULL") + ")")) {
            ps.setString(1, "s-" + topic);
            ps.setString(2, topic);
            ps.executeUpdate();
        }
    }

    void exec(String sql) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }

    /** "offset:metadata?:ix_stamp" per row. */
    List<String> rows(String table) throws SQLException {
        List<String> out = new ArrayList<>();
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT kafka_offset, metadata IS NOT NULL, ix_stamp FROM lake.main." + table
                     + " ORDER BY kafka_offset")) {
            while (rs.next()) out.add(rs.getLong(1) + ":" + (rs.getBoolean(2) ? "md" : "-") + ":" + rs.getString(3));
        }
        return out;
    }

    IxStampRepair repair(Connection shared) {
        return new IxStampRepair(shared, locks, new BackgroundTaskRegistry());
    }

    @Test
    void aScrubbedRowLosesItsStamp_indexedRowsKeepTheirs_andARepeatFindsNothing() throws Exception {
        table("shop.orders");
        stamp("shop.orders", true);
        assertThat(rows("general_shop_orders")).containsExactly("1:md:" + S1, "2:-:" + S1, "3:-:null");

        assertThat(repair(conn).repairOnOwnConnection()).containsExactlyEntriesOf(Map.of("general_shop_orders", 1L));

        assertThat(rows("general_shop_orders")).containsExactly("1:md:" + S1, "2:-:null", "3:-:null");
        assertThat(repair(conn).repairOnOwnConnection()).containsExactlyEntriesOf(Map.of("general_shop_orders", 0L));
    }

    /**
     * Left alone: a topic whose stamp was only registered (index off), a topic without any stamp, a table without the
     * column (the read path decodes it anyway), and a table compaction holds (repaired at the next start).
     */
    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"stamp registered only", "no stamp", "no ix_stamp column", "held by compaction"})
    void tablesLeftAlone(String why) throws Exception {
        table("shop.orders");
        table("shop.refunds");
        stamp("shop.refunds", true);
        switch (why) {
            case "stamp registered only" -> stamp("shop.orders", false);
            case "no stamp" -> { }
            case "no ix_stamp column" -> {
                stamp("shop.orders", true);
                exec("ALTER TABLE lake.main.general_shop_orders DROP COLUMN ix_stamp");
            }
            default -> {
                stamp("shop.orders", true);
                assertThat(locks.tryAcquireExclusive("topic:general_shop_orders")).isTrue();
            }
        }
        List<String> before = why.equals("no ix_stamp column") ? null : rows("general_shop_orders");

        Map<String, Long> cleared = repair(conn).repairOnOwnConnection();

        assertThat(cleared).containsExactlyEntriesOf(Map.of("general_shop_refunds", 1L));
        assertThat(rows("general_shop_refunds")).containsExactly("1:md:" + S1, "2:-:null", "3:-:null");
        if (before != null) assertThat(rows("general_shop_orders")).isEqualTo(before).contains("2:-:" + S1);
    }

    /** Every statement runs on a duplicate(): the shared connection is only unwrapped to make one. */
    @Test
    void neverRunsOnTheSharedConnection() throws Exception {
        table("shop.orders");
        stamp("shop.orders", true);
        List<String> calls = new CopyOnWriteArrayList<>();
        Connection shared = (Connection) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{Connection.class},
                (proxy, method, args) -> {
                    calls.add(method.getName());
                    if (method.getName().equals("unwrap")) return conn.unwrap(DuckDBConnection.class);
                    throw new AssertionError("ran on the shared connection: " + method.getName());
                });

        assertThat(repair(shared).repairOnOwnConnection()).containsEntry("general_shop_orders", 1L);
        assertThat(calls).containsOnly("unwrap");
    }

    /** At startup the repair runs on a background task and never fails startup, even when it cannot run. */
    @Test
    void runsInTheBackgroundAfterStartup_andAFailureIsOnlyLogged() throws Exception {
        table("shop.orders");
        stamp("shop.orders", true);
        BackgroundTaskRegistry tasks = new BackgroundTaskRegistry();
        new IxStampRepair(conn, locks, tasks).onReady();
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(tasks.getRunningTasks()).isEmpty();
            assertThat(rows("general_shop_orders")).contains("2:-:null");
        });

        Connection broken = (Connection) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{Connection.class}, (proxy, method, args) -> {
                    throw new SQLException("connection is closed");
                });
        new IxStampRepair(broken, locks, tasks).onReady();
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(tasks.getRunningTasks()).isEmpty());
    }
}
