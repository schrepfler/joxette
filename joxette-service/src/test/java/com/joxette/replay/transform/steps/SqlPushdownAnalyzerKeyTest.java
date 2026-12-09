package com.joxette.replay.transform.steps;

import com.joxette.replay.KafkaKeyText;
import com.joxette.replay.transform.Predicate;
import com.joxette.support.DuckDBTestSupport;
import org.jooq.Condition;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import static com.joxette.replay.transform.Predicate.Operator.*;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code $.key} comparisons are pushed down as the raw BLOB column against {@code encode(<literal>)}: exact (the same
 * rows as comparing the key's text) and prunable by the column's min/max stats, on real DuckDB.
 */
class SqlPushdownAnalyzerKeyTest {

    private static final Set<String> ELIGIBLE = Set.of("$.key");
    /** Stored keys; filter values are the same minus the NUL key (an inlined literal can't hold NUL, as before). */
    private static final List<String> KEYS = List.of("k-1", "a\\b", "a\\x41b", "trail\\", "é", "😀",
            "", "a\u0000b", "{\"id\":1}", "a'b", "tab\tx", "￿", "z");

    private static Connection conn;

    @BeforeAll
    static void open() throws SQLException {
        conn = DuckDBTestSupport.newConnection();
        try (Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE keys (kafka_key BLOB)");
        }
        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO keys VALUES (?)")) {
            List<String> all = new ArrayList<>(KEYS);
            all.add(null);
            for (String k : all) {
                ps.setBytes(1, k == null ? null : k.getBytes(StandardCharsets.UTF_8));
                ps.executeUpdate();
            }
        }
    }

    @AfterAll
    static void close() throws SQLException {
        conn.close();
    }

    static Stream<Arguments> comparisons() {
        return Stream.of(EQ, NEQ, GT, GTE, LT, LTE).flatMap(op -> KEYS.stream()
                .filter(k -> k.indexOf('\u0000') < 0).map(k -> Arguments.of(op, k)));
    }

    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("comparisons")
    void keyComparison_keepsTheRowsComparingTheKeyTextKeeps(Predicate.Operator op, String value) throws SQLException {
        Condition pushed = SqlPushdownAnalyzer.analyze(
                List.of(new FilterDropStep(new Predicate.Leaf("$.key", op, value))), ELIGIBLE).pushdownCondition();
        String sqlOp = switch (op) {
            case EQ -> "<>"; case NEQ -> "="; case GT -> "<="; case GTE -> "<"; case LT -> ">="; case LTE -> ">";
            default -> throw new IllegalArgumentException(op.name());
        };

        assertThat(keptKeys(render(pushed)))
                .isEqualTo(keptKeys(KafkaKeyText.SQL + " " + sqlOp + " " + DSL.using(SQLDialect.DUCKDB).renderInlined(DSL.inline(value))));
    }

    @Test
    void keyEquality_prunesRowGroupsByTheColumnStats(@TempDir Path dir) throws SQLException {
        String file = dir.resolve("keys.parquet").toString().replace("'", "''");
        try (Statement st = conn.createStatement()) {
            st.execute("COPY (SELECT encode('k' || lpad(i::VARCHAR, 8, '0')) AS kafka_key FROM range(200000) t(i)) TO '"
                    + file + "' (FORMAT PARQUET, ROW_GROUP_SIZE 10000)");
        }
        // filter_drop NEQ keeps only the rows equal to the value: WHERE kafka_key = encode('k00001234')
        Condition pushed = SqlPushdownAnalyzer.analyze(
                List.of(new FilterDropStep(new Predicate.Leaf("$.key", NEQ, "k00001234"))), ELIGIBLE).pushdownCondition();

        String plan = explainAnalyze("SELECT count(*) FROM read_parquet('" + file + "') WHERE " + render(pushed));
        String textPlan = explainAnalyze("SELECT count(*) FROM read_parquet('" + file + "') WHERE "
                + KafkaKeyText.SQL + " = 'k00001234'");

        assertThat(plan).contains("Row Groups Scanned: 1 / 20");
        assertThat(textPlan).as("the key-text expression can't use the stats").contains("Row Groups Scanned: 20 / 20");
    }

    private static String render(Condition c) {
        return DSL.using(SQLDialect.DUCKDB).renderInlined(c);
    }

    private static List<String> keptKeys(String where) throws SQLException {
        List<String> out = new ArrayList<>();
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT " + KafkaKeyText.SQL + " FROM keys WHERE " + where
                     + " ORDER BY kafka_key NULLS LAST")) {
            while (rs.next()) out.add(rs.getString(1));
        }
        return out;
    }

    private static String explainAnalyze(String sql) throws SQLException {
        StringBuilder sb = new StringBuilder();
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery("EXPLAIN ANALYZE " + sql)) {
            int n = rs.getMetaData().getColumnCount();
            while (rs.next()) for (int i = 1; i <= n; i++) sb.append(rs.getString(i)).append('\n');
        }
        return sb.toString();
    }
}
