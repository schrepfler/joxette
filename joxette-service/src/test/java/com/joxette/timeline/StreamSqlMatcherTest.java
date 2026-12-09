package com.joxette.timeline;

import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

class StreamSqlMatcherTest {

    static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");
    static final Instant T1 = Instant.parse("2026-12-07T11:00:00Z");
    static final String SCHEMA = "{\"entities\":{\"order\":\"VARCHAR\"},\"matched\":{\"order\":\"BIGINT\"},"
            + "\"fields\":{\"status\":\"VARCHAR\"},\"stamp\":\"VARCHAR\",\"skipped\":\"VARCHAR[]\"}";
    static final String S1 = "00000000000000f1";   // routes order: in S_T
    static final String S0 = "00000000000000f0";   // not in S_T
    static final StreamDimension STATUS = new StreamDimension(StreamDimension.Kind.JSON, "$.status");
    static final StreamDimension MATCHER = new StreamDimension(StreamDimension.Kind.MATCHER, "order");
    static final IndexRead NO_ARMS = new IndexRead(List.of(), Map.of(), List.of(), false, false, Map.of("order", List.of(S1)));
    static final IndexRead WITH_ARMS = new IndexRead(List.of(S1), Map.of(STATUS, IndexRead.fieldMember("status")), List.of(),
            false, false, Map.of("order", List.of(S1)));
    static final IndexRead UNSERVED = new IndexRead(List.of(), Map.of(), List.of(), false, false, Map.of("order", List.of()));

    Connection conn;
    final StreamSql sql = new StreamSql();
    final ResolvedSource src = ResolvedSource.ofTopics(List.of("orders.events"), Map.of("orders.events", false));

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        DuckDBTestSupport.createGeneralCassetteTable(conn, "orders.events");
        DuckDBTestSupport.variantMetadata(conn, "lake.main.general_orders_events");
        row(1, "LIVE", md(S1, "o-1", 11L, "LIVE"));
        row(2, "OPEN", md(S1, "o-2", 12L, "OPEN"));
        row(3, "LIVE", md(S0, "o-3", 11L, "LIVE"));   // stamp outside S_T
        row(4, "LIVE", null);                          // recorded without the index
        row(5, "LIVE", md(S1, null, null, "LIVE"));    // indexed, no matcher won
    }

    @AfterEach
    void tearDown() throws Exception {
        conn.close();
    }

    void row(long offset, String status, String metadata) throws Exception {
        DuckDBTestSupport.insertIndexedRow(conn, "orders.events", 0, offset, T0.plusSeconds(offset), "k" + offset,
                "{\"status\":\"" + status + "\"}", null, null, metadata, SCHEMA);
    }

    static String md(String stamp, String orderId, Long matcherId, String status) {
        return "{\"entities\":" + (orderId == null ? "{}" : "{\"order\":\"" + orderId + "\"}")
                + ",\"matched\":" + (matcherId == null ? "{}" : "{\"order\":" + matcherId + "}")
                + ",\"fields\":{\"status\":\"" + status + "\"},\"stamp\":\"" + stamp + "\"}";
    }

    List<Map<String, Object>> run(SqlQuery q) throws Exception {
        try (PreparedStatement ps = conn.prepareStatement(q.sql())) {
            q.bind(ps);
            try (ResultSet rs = ps.executeQuery()) {
                ResultSetMetaData md = rs.getMetaData();
                List<Map<String, Object>> out = new ArrayList<>();
                while (rs.next()) {
                    Map<String, Object> r = new LinkedHashMap<>();
                    for (int i = 1; i <= md.getColumnCount(); i++) r.put(md.getColumnLabel(i), rs.getObject(i));
                    out.add(r);
                }
                return out;
            }
        }
    }

    Map<String, Long> lanes(SqlQuery q) throws Exception {
        Map<String, Long> out = new TreeMap<>();
        for (Map<String, Object> r : run(q)) out.merge(String.valueOf(r.get("lane")), ((Number) r.get("n")).longValue(), Long::sum);
        return out;
    }

    static StreamQuery q(String lanesBy, String... filters) {
        return StreamQuery.of("orders.events", null, null, lanesBy, null, filters.length == 0 ? null : filters, null, T0, T1);
    }

    static Stream<Arguments> reads() {
        return Stream.of(Arguments.of("without arms", NO_ARMS), Arguments.of("next to arm I/F", WITH_ARMS));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("reads")
    void lanesAndValues_areTheWinningMatcherIds_forStampsInS_T_andNoneOtherwise(String name, IndexRead read) throws Exception {
        assertThat(lanes(sql.density(src, q("matcher:order"), 60, T0, T1, read)))
                .isEqualTo(Map.of("(none)", 3L, "11", 1L, "12", 1L));
        assertThat(run(sql.values(src, MATCHER, List.of(), null, 10, T0, T1, read)))
                .extracting(r -> r.get("v") + "=" + r.get("n")).containsExactly("(none)=3", "11=1", "12=1");
    }

    static Stream<Arguments> filters() {
        List<Arguments> out = new ArrayList<>();
        for (Object[] c : new Object[][]{
                {"only:matcher:order:11", "1"},
                {"hide:matcher:order:11", "2,3,4,5"},
                {"only:matcher:order:(none)", "3,4,5"},
                {"only:matcher:order:012", ""},          // not a BIGINT's text: never a value
                {"only:matcher:order:9999999999999999999", ""}}) {
            out.add(Arguments.of(c[0], c[1], "without arms", NO_ARMS));
            out.add(Arguments.of(c[0], c[1], "next to arm I/F", WITH_ARMS));
        }
        return out.stream();
    }

    @ParameterizedTest(name = "{0} -> {1} ({2})")
    @MethodSource("filters")
    void filters_keepOrDropByMatcherId(String filter, String offsets, String name, IndexRead read) throws Exception {
        List<String> expected = offsets.isEmpty() ? List.of() : List.of(offsets.split(","));
        assertThat(run(sql.events(src, q("partition", filter), null, 10, null, List.of(), false, read)))
                .extracting(r -> String.valueOf(r.get("kafka_offset"))).containsExactlyElementsOf(expected);
    }

    @Test
    void anOnlyFilter_getsTheTypedBigintPushdown_inEveryBaseSelect_butNotForNoneOrAnUnservedColumn() {
        String member = "TRY_CAST(metadata.matched.\"order\" AS BIGINT) = CAST(? AS BIGINT)";
        SqlQuery noArms = sql.density(src, q("partition", "only:matcher:order:11"), 60, T0, T1, NO_ARMS);
        SqlQuery arms = sql.density(src, q("partition", "only:matcher:order:11", "only:json:$.status:LIVE"), 60, T0, T1,
                WITH_ARMS);

        assertThat(noArms.sql().split(java.util.regex.Pattern.quote(member), -1)).hasSize(2);
        assertThat(noArms.params()).contains(11L);
        assertThat(arms.sql().split(java.util.regex.Pattern.quote(member), -1)).as("arm I and arm F").hasSize(3);
        assertThat(sql.density(src, q("partition", "only:matcher:order:(none)"), 60, T0, T1, NO_ARMS).sql())
                .doesNotContain("TRY_CAST");
        assertThat(sql.density(src, q("partition", "only:matcher:order:11"), 60, T0, T1, UNSERVED).sql())
                .doesNotContain("metadata");
    }

    @Test
    void dimChips_areJudgedOnThePagesMatcherColumn() throws Exception {
        StreamQuery query = StreamQuery.of("orders.events", null, null, "partition", null, null, null,
                new String[]{"matcher:order:12"}, T0, T1);

        assertThat(run(sql.events(src, query, null, 10, null, List.of(), false, NO_ARMS)))
                .extracting(r -> r.get("kafka_offset") + ":" + r.get("dimmed"))
                .containsExactly("1:true", "2:false", "3:true", "4:true", "5:true");
    }

    @Test
    void anUnservedOrUnresolvedDimension_isAllNone_andReadsNoMetadata() throws Exception {
        assertThat(lanes(sql.density(src, q("matcher:order"), 60, T0, T1, UNSERVED))).isEqualTo(Map.of("(none)", 5L));
        assertThat(lanes(sql.density(src, q("matcher:order"), 60, T0, T1, IndexRead.NONE))).isEqualTo(Map.of("(none)", 5L));
        assertThat(sql.density(src, q("matcher:order"), 60, T0, T1, UNSERVED).sql()).doesNotContain("metadata");
    }

    @Test
    void theColumnIsGatedOnS_T_withBoundStamps_andOtherRequestsAreUnchanged() {
        SqlQuery query = sql.density(src, q("matcher:order"), 60, T0, T1, NO_ARMS);

        assertThat(query.sql()).contains("CASE WHEN CAST(metadata.stamp AS VARCHAR) IN (CAST(? AS VARCHAR))"
                + " THEN CAST(metadata.matched.\"order\" AS VARCHAR) END AS mx_order");
        assertThat(query.params()).contains(S1);
        assertThat(sql.density(src, q("partition"), 60, T0, T1, IndexRead.NONE))
                .isEqualTo(sql.density(src, q("partition"), 60, T0, T1));
    }
}
