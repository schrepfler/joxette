package com.joxette.reroute;

import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Pins what DuckLake (DuckDB 2.0.1) writes into a snapshot's change list for each kind of commit, and that
 * {@link ChangeCheck} counts only deletes and updates of in-scope tables since the plan snapshot (spec 11.5 step 4).
 * Inlined rows are on (limit 10), so small writes and deletes are inlined and 20-row writes go to Parquet.
 */
class ChangeCheckProbeTest {

    @TempDir Path dir;
    Connection conn;

    @AfterEach
    void tearDown() throws SQLException {
        if (conn != null) conn.close();
    }

    void setUp(List<String> beforePlan) throws SQLException {
        conn = DuckDBTestSupport.newDuckLakeConnection(dir);
        exec("CALL lake.set_option('data_inlining_row_limit', 10)",
                "CREATE TABLE lake.main.t (a INTEGER, b VARCHAR)",
                "CREATE TABLE lake.main.other (a INTEGER)",
                "INSERT INTO lake.main.t SELECT range, 'p' FROM range(100, 120)",   // a Parquet file
                "INSERT INTO lake.main.t SELECT range, 'p' FROM range(200, 220)",   // another one
                "INSERT INTO lake.main.t VALUES (1, 'i'), (2, 'i')",                 // inlined
                "INSERT INTO lake.main.other VALUES (1), (2)");
        exec(beforePlan.toArray(String[]::new));
    }

    static Arguments c(String name, List<String> beforePlan, List<String> afterPlan, List<String> kinds,
                       boolean changed) {
        return Arguments.of(name, beforePlan, afterPlan, kinds, changed);
    }

    static Stream<Arguments> cases() {
        return Stream.of(
                c("append, inlined", List.of(), List.of("INSERT INTO lake.main.t VALUES (3, 'i')"),
                        List.of("inlined_insert"), false),
                c("append, Parquet", List.of(), List.of("INSERT INTO lake.main.t SELECT range, 'p' FROM range(300, 320)"),
                        List.of("tables_inserted_into"), false),
                c("flush of inlined inserts", List.of(), List.of("CALL ducklake_flush_inlined_data('lake')"),
                        List.of("flushed_inlined"), false),
                c("flush of a delete made before the plan",
                        List.of("DELETE FROM lake.main.t WHERE a = 105"),
                        List.of("CALL ducklake_flush_inlined_data('lake')"),
                        List.of("flushed_inlined", "tables_deleted_from"), false),
                c("merge of adjacent files", List.of(), List.of("CALL ducklake_merge_adjacent_files('lake')"),
                        List.of("merge_adjacent"), false),
                c("delete in another table", List.of(), List.of("DELETE FROM lake.main.other WHERE a = 1"),
                        List.of("inlined_delete"), false),
                c("delete of an inlined row", List.of(), List.of("DELETE FROM lake.main.t WHERE a = 1"),
                        List.of("inlined_delete"), true),
                c("delete of a Parquet row", List.of(), List.of("DELETE FROM lake.main.t WHERE a = 105"),
                        List.of("inlined_delete"), true),
                c("delete of many Parquet rows", List.of(), List.of("DELETE FROM lake.main.t WHERE a >= 100"),
                        List.of("tables_deleted_from"), true),
                c("update", List.of(), List.of("UPDATE lake.main.t SET b = 'u' WHERE a = 2"),
                        List.of("inlined_delete", "inlined_insert"), true),
                c("update of many Parquet rows", List.of(), List.of("UPDATE lake.main.t SET b = 'u' WHERE a >= 100"),
                        List.of("tables_deleted_from", "tables_inserted_into"), true),
                c("delete, then the flush that writes it out", List.of(),
                        List.of("DELETE FROM lake.main.t WHERE a = 105", "CALL ducklake_flush_inlined_data('lake')"),
                        List.of("flushed_inlined", "inlined_delete", "tables_deleted_from"), true),
                c("table dropped and created again", List.of(),
                        List.of("DROP TABLE lake.main.t", "CREATE TABLE lake.main.t (a INTEGER, b VARCHAR)"),
                        List.of("tables_created", "tables_dropped"), true));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("cases")
    void changeKinds(String name, List<String> beforePlan, List<String> afterPlan, List<String> kinds, boolean changed)
            throws SQLException {
        setUp(beforePlan);
        long plan = currentSnapshot();
        exec(afterPlan.toArray(String[]::new));

        assertThat(kindsAfter(plan)).containsExactlyInAnyOrderElementsOf(kinds);
        exec("BEGIN");
        try {
            assertThat(ChangeCheck.changedSince(conn, plan, Set.of("t"))).isEqualTo(changed);
        } finally {
            exec("ROLLBACK");
        }
    }

    @Test
    void noCommitSinceThePlanIsNoChange() throws SQLException {
        setUp(List.of());
        long plan = currentSnapshot();
        assertThat(ChangeCheck.changedSince(conn, plan, Set.of("t", "missing_table"))).isFalse();
    }

    @Test
    void expiredPlanSnapshotCountsAsChanged() throws SQLException {
        setUp(List.of());
        long plan = currentSnapshot();
        exec("INSERT INTO lake.main.other VALUES (3)",
                "CALL ducklake_expire_snapshots('lake', versions => [" + plan + "])");

        assertThat(ChangeCheck.changedSince(conn, plan, Set.of("t"))).isTrue();
    }

    /**
     * The snapshot read first inside BEGIN is the one every later read of that transaction sees: a commit from
     * another connection afterwards is invisible to it (Task 5's plan snapshot and the apply's change check rely on it).
     */
    @Test
    void currentSnapshotReadInsideBeginIsTheSnapshotLaterScansSee() throws SQLException {
        setUp(List.of());
        try (Connection other = ((org.duckdb.DuckDBConnection) conn).duplicate()) {
            exec("BEGIN");
            long pinned = currentSnapshot();
            try (Statement st = other.createStatement()) {
                st.execute("INSERT INTO lake.main.t VALUES (7, 'late')");
                st.execute("DELETE FROM lake.main.t WHERE a = 1");
            }
            assertThat(currentSnapshot()).isEqualTo(pinned);
            assertThat(scalar("SELECT count(*) FROM lake.main.t")).isEqualTo(42);
            assertThat(scalar("SELECT max(snapshot_id) FROM lake.snapshots()")).isEqualTo(pinned);
            assertThat(ChangeCheck.changedSince(conn, pinned, Set.of("t"))).isFalse();
            exec("ROLLBACK");

            assertThat(currentSnapshot()).isEqualTo(pinned + 2);
            assertThat(scalar("SELECT count(*) FROM lake.main.t")).isEqualTo(42);
            assertThat(ChangeCheck.changedSince(conn, pinned, Set.of("t"))).isTrue();
        }
    }

    long currentSnapshot() throws SQLException {
        return scalar("SELECT id FROM lake.current_snapshot()");
    }

    long scalar(String sql) throws SQLException {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    List<String> kindsAfter(long plan) throws SQLException {
        List<String> kinds = new ArrayList<>();
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT DISTINCT unnest(map_keys(changes)) FROM lake.snapshots()"
                     + " WHERE snapshot_id > " + plan)) {
            while (rs.next()) kinds.add(rs.getString(1));
        }
        return kinds;
    }

    void exec(String... sqls) throws SQLException {
        try (Statement st = conn.createStatement()) {
            for (String sql : sqls) st.execute(sql);
        }
    }
}
