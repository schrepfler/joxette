package com.joxette.index;

import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.IdSource;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class IndexedMetadataTest {

    static final TopicIndexPlan PLAN = TopicIndexPlan.build("feed",
            List.of(new TopicIndexPlan.EntityRule("fixture", List.of(new MatcherConfig(11, 0, null, IdSource.VALUE, "$.id"))),
                    new TopicIndexPlan.EntityRule("market", List.of(new MatcherConfig(21, 0, null, IdSource.VALUE, "$.m")))),
            List.of(new IndexedFieldConfig("status", IdSource.VALUE, "$.status", IndexedFieldType.STRING),
                    new IndexedFieldConfig("sportId", IdSource.VALUE, "$.sportId", IndexedFieldType.LONG),
                    new IndexedFieldConfig("price", IdSource.VALUE, "$.p", IndexedFieldType.DOUBLE),
                    new IndexedFieldConfig("inPlay", IdSource.VALUE, "$.i", IndexedFieldType.BOOLEAN),
                    new IndexedFieldConfig("ts", IdSource.VALUE, "$.ts", IndexedFieldType.TIMESTAMP)));

    static IndexedMetadata sample() {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("sportId", 10L);
        fields.put("price", 1.5);
        fields.put("inPlay", true);
        fields.put("ts", LocalDateTime.parse("2026-12-07T10:00:00.123456"));
        return IndexedMetadata.of(PLAN, Map.of("fixture", "13"), Map.of("fixture", 11L), fields,
                Map.of("status", FieldIssue.NON_SCALAR));
    }

    @Test
    void json_writesTypedMembers_omitsAbsentOnes_andListsSkipped() {
        assertThat(sample().json()).isEqualTo("{\"entities\":{\"fixture\":\"13\"},\"matched\":{\"fixture\":11},"
                + "\"fields\":{\"sportId\":10,\"price\":1.5,\"inPlay\":true,\"ts\":\"2026-12-07 10:00:00.123456\"},"
                + "\"stamp\":\"" + PLAN.stamp() + "\",\"skipped\":[\"status\"]}");
        assertThat(sample().partial()).isTrue();
        assertThat(sample().matched()).containsExactly(Map.entry("fixture", 11L));
        assertThat(sample().jsonFields()).containsEntry("ts", "2026-12-07 10:00:00.123456").containsEntry("sportId", 10L);
    }

    @Test
    void theShortFactory_writesAnEmptyMatchedObject_whenThePlanHasEntityRules() {
        IndexedMetadata m = IndexedMetadata.of(PLAN, Map.of(), Map.of(), Map.of());
        assertThat(m.json()).isEqualTo("{\"entities\":{},\"matched\":{},\"fields\":{},\"stamp\":\"" + PLAN.stamp() + "\"}");
        assertThat(m.partial()).isFalse();
        assertThat(m.skipped()).isEmpty();
    }

    @Test
    void skipped_followsThePlansFieldOrder_whateverTheIssueMapOrder() {
        Map<String, FieldIssue> issues = new LinkedHashMap<>();
        issues.put("ts", FieldIssue.INVALID);
        issues.put("status", FieldIssue.TOO_LONG);
        issues.put("sportId", FieldIssue.COERCED);
        IndexedMetadata m = IndexedMetadata.of(PLAN, Map.of(), Map.of("sportId", 5L), issues);

        assertThat(m.skipped()).containsExactly("status", "sportId", "ts");
        assertThat(m.json()).endsWith("\"skipped\":[\"status\",\"sportId\",\"ts\"]}");
    }

    @Test
    void matchedWithoutItsEntity_isRejected() {
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                        IndexedMetadata.of(PLAN, Map.of(), Map.of("fixture", 11L), Map.of(), Map.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("fixture");
        Map<String, String> nullId = new java.util.HashMap<>();
        nullId.put("fixture", null);
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                        IndexedMetadata.of(PLAN, nullId, Map.of("fixture", 11L), Map.of(), Map.of()))
                .isInstanceOf(IllegalArgumentException.class);
        // an entity without a matcher id (a preview candidate) is fine
        assertThat(IndexedMetadata.of(PLAN, Map.of("market", "m1"), Map.of(), Map.of(), Map.of()).json())
                .startsWith("{\"entities\":{\"market\":\"m1\"},\"matched\":{},");
    }

    @Test
    void namesOutsideThePlan_areDropped_soAccessorsAndJsonAgree() {
        IndexedMetadata m = IndexedMetadata.of(PLAN, Map.of("fixture", "13", "player", "p9"),
                Map.of("fixture", 11L, "player", 3L), Map.of("sportId", 10L, "other", "x"),
                Map.of("other", FieldIssue.COERCED));

        assertThat(m.entities()).containsOnlyKeys("fixture");
        assertThat(m.matched()).containsOnlyKeys("fixture");
        assertThat(m.fields()).containsOnlyKeys("sportId");
        assertThat(m.jsonFields()).containsOnlyKeys("sportId");
        assertThat(m.issues()).isEmpty();
        assertThat(m.partial()).isFalse();
        assertThat(m.json()).isEqualTo("{\"entities\":{\"fixture\":\"13\"},\"matched\":{\"fixture\":11},"
                + "\"fields\":{\"sportId\":10},\"stamp\":\"" + PLAN.stamp() + "\"}");
    }

    @Test
    void fromJson_withThePlanSchema_buildsTypedVariantMembers() throws Exception {
        try (Connection conn = DuckDBTestSupport.newConnection();
             PreparedStatement ps = conn.prepareStatement("SELECT variant_typeof(v) AS o,"
                     + " variant_typeof(v.fields.\"sportId\") AS n, variant_typeof(v.fields.ts) AS t,"
                     + " variant_typeof(v.fields.price) AS d, variant_typeof(v.entities.fixture) AS e,"
                     + " variant_typeof(v.matched.fixture) AS m, CAST(v.matched.fixture AS BIGINT) AS mi,"
                     + " CAST(v.stamp AS VARCHAR) AS s, CAST(v.skipped AS VARCHAR[]) AS k"
                     + " FROM (SELECT from_json(?, '" + PLAN.schema() + "')::VARIANT AS v)")) {
            ps.setString(1, sample().json());
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getString("o")).startsWith("OBJECT");
                assertThat(rs.getString("n")).isEqualTo("INT64");
                assertThat(rs.getString("t")).isEqualTo("TIMESTAMP_MICROS");
                assertThat(rs.getString("d")).isEqualTo("DOUBLE");
                assertThat(rs.getString("e")).isEqualTo("VARCHAR");
                assertThat(rs.getString("m")).isEqualTo("INT64");
                assertThat(rs.getLong("mi")).isEqualTo(11L);
                assertThat(rs.getString("s")).isEqualTo(PLAN.stamp());
                assertThat(rs.getArray("k").getArray()).isEqualTo(new Object[]{"status"});
            }
        }
    }
}
