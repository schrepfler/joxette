package com.joxette.index;

import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.IdSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TopicIndexPlanTest {

    static final MatcherConfig BY_ID = new MatcherConfig(11, 0, "fixtureEvent", IdSource.VALUE, "$.fixtureId");
    static final MatcherConfig BY_NESTED = new MatcherConfig(12, 1, null, IdSource.VALUE, "$.fixture.id");
    static final IndexedFieldConfig STATUS = new IndexedFieldConfig("status", IdSource.VALUE, "$.status", IndexedFieldType.STRING);
    static final IndexedFieldConfig SPORT = new IndexedFieldConfig("sportId", IdSource.VALUE, "$.fixture.sportId", IndexedFieldType.LONG);

    static TopicIndexPlan plan(List<TopicIndexPlan.EntityRule> entities, List<IndexedFieldConfig> fields) {
        return TopicIndexPlan.build("feed.v1", entities, fields);
    }

    @Test
    void canonicalDocument_hasSortedKeys_sortedFields_andMatchersInOrder() {
        TopicIndexPlan p = plan(List.of(new TopicIndexPlan.EntityRule("fixture", List.of(BY_ID, BY_NESTED))), List.of(STATUS, SPORT));

        assertThat(p.canonicalConfig()).isEqualTo("{\"algo\":1,\"entities\":[{\"matchers\":["
                + "{\"expression\":\"$.fixtureId\",\"id\":11,\"source\":\"value\"},"
                + "{\"expression\":\"$.fixture.id\",\"id\":12,\"source\":\"value\"}],"
                + "\"type\":\"fixture\"}],\"fields\":["
                + "{\"expression\":\"$.fixture.sportId\",\"name\":\"sportId\",\"source\":\"value\",\"type\":\"long\"},"
                + "{\"expression\":\"$.status\",\"name\":\"status\",\"source\":\"value\",\"type\":\"string\"}],"
                + "\"topic\":\"feed.v1\"}");
        assertThat(p.stamp()).matches("[0-9a-f]{16}");
        assertThat(p.schema()).isEqualTo("{\"entities\":{\"fixture\":\"VARCHAR\"},\"matched\":{\"fixture\":\"BIGINT\"},"
                + "\"fields\":{\"sportId\":\"BIGINT\",\"status\":\"VARCHAR\"},\"stamp\":\"VARCHAR\",\"skipped\":\"VARCHAR[]\"}");
    }

    static Stream<Arguments> sameStamp() {
        var a = new TopicIndexPlan.EntityRule("fixture", List.of(BY_ID));
        var b = new TopicIndexPlan.EntityRule("market", List.of(new MatcherConfig(21, 0, null, IdSource.KEY, null)));
        return Stream.of(
                Arguments.of("field order", plan(List.of(a), List.of(STATUS, SPORT)), plan(List.of(a), List.of(SPORT, STATUS))),
                Arguments.of("entity type order", plan(List.of(a, b), List.of()), plan(List.of(b, a), List.of())),
                Arguments.of("matcher label (name)", plan(List.of(a), List.of()),
                        plan(List.of(new TopicIndexPlan.EntityRule("fixture",
                                List.of(new MatcherConfig(11, 0, "other", IdSource.VALUE, "$.fixtureId")))), List.of())),
                Arguments.of("matcher ordinal field (list order is what counts)", plan(List.of(a), List.of()),
                        plan(List.of(new TopicIndexPlan.EntityRule("fixture",
                                List.of(new MatcherConfig(11, 5, "fixtureEvent", IdSource.VALUE, "$.fixtureId")))), List.of())),
                Arguments.of("key matcher expression", plan(List.of(b), List.of()),
                        plan(List.of(new TopicIndexPlan.EntityRule("market",
                                List.of(new MatcherConfig(21, 0, null, IdSource.KEY, "ignored")))), List.of())));
    }

    @ParameterizedTest(name = "{0} does not change the stamp")
    @MethodSource("sameStamp")
    void stamp_ignores(String what, TopicIndexPlan x, TopicIndexPlan y) {
        assertThat(x.stamp()).isEqualTo(y.stamp());
    }

    @Test
    void stamp_dependsOnMatcherOrder_matcherIds_topicAndFieldType() {
        TopicIndexPlan base = plan(List.of(new TopicIndexPlan.EntityRule("fixture", List.of(BY_ID, BY_NESTED))), List.of(SPORT));
        assertThat(plan(List.of(new TopicIndexPlan.EntityRule("fixture", List.of(
                new MatcherConfig(12, 0, null, IdSource.VALUE, "$.fixture.id"),
                new MatcherConfig(11, 1, "fixtureEvent", IdSource.VALUE, "$.fixtureId")))), List.of(SPORT)).stamp())
                .as("swapped ordinals").isNotEqualTo(base.stamp());
        assertThat(plan(List.of(new TopicIndexPlan.EntityRule("fixture", List.of(BY_ID.withId(99), BY_NESTED))), List.of(SPORT))
                .stamp()).as("same expression, another matcher").isNotEqualTo(base.stamp());
        assertThat(TopicIndexPlan.build("feed.v2", base.entities(), base.fields()).stamp()).isNotEqualTo(base.stamp());
        assertThat(plan(base.entities(), List.of(new IndexedFieldConfig("sportId", IdSource.VALUE, "$.fixture.sportId",
                IndexedFieldType.STRING))).stamp()).isNotEqualTo(base.stamp());
    }

    @Test
    void parseCanonical_readsBackTheConfig_withMatcherIdsInOrder() {
        MatcherConfig unsaved = new MatcherConfig(null, IdSource.HEADER, "fixture-id");
        TopicIndexPlan p = plan(List.of(new TopicIndexPlan.EntityRule("fixture", List.of(BY_NESTED, BY_ID, unsaved))),
                List.of(STATUS, SPORT));

        TopicIndexPlan.CanonicalConfig c = TopicIndexPlan.parseCanonical(p.canonicalConfig());

        assertThat(c.algo()).isEqualTo(TopicIndexPlan.ALGO);
        assertThat(c.topic()).isEqualTo("feed.v1");
        assertThat(c.entityTypes()).containsExactly("fixture");
        assertThat(c.fields()).containsExactlyInAnyOrder(STATUS, SPORT);
        assertThat(c.matcherIds().get("fixture")).containsExactly(12L, 11L, null);
        assertThat(p.canonicalConfig()).contains("{\"expression\":\"fixture-id\",\"id\":null,\"source\":\"header\"}");
    }

    /**
     * Stamps are persisted and compared across restarts and JVMs: pin the exact digest of a known document, and show
     * that neither the default locale nor the hash order of the inputs can move it.
     */
    @Test
    void stamp_isStableAcrossJvms_locales_andInputOrder() {
        TopicIndexPlan p = plan(List.of(new TopicIndexPlan.EntityRule("fixture", List.of(BY_ID, BY_NESTED))), List.of(STATUS, SPORT));
        assertThat(p.stamp()).isEqualTo(GOLDEN_STAMP);

        java.util.Locale saved = java.util.Locale.getDefault();
        try {
            java.util.Locale.setDefault(java.util.Locale.forLanguageTag("tr-TR"));
            var b = new TopicIndexPlan.EntityRule("market", List.of(new MatcherConfig(21, 0, null, IdSource.KEY, null)));
            var fixture = new TopicIndexPlan.EntityRule("fixture", List.of(BY_ID, BY_NESTED));
            List<IndexedFieldConfig> fields = new java.util.ArrayList<>(new java.util.HashSet<>(List.of(STATUS, SPORT)));
            assertThat(plan(List.of(fixture), fields).stamp()).isEqualTo(GOLDEN_STAMP);
            assertThat(plan(List.of(b, fixture), List.of(SPORT, STATUS)).stamp())
                    .isEqualTo(plan(List.of(fixture, b), List.of(STATUS, SPORT)).stamp());
        } finally {
            java.util.Locale.setDefault(saved);
        }
    }

    static final String GOLDEN_STAMP = "ce477a5c5613950d";

    @Test
    void emptyPlan_andInvalidNames() {
        assertThat(TopicIndexPlan.empty("t").isEmpty()).isTrue();
        assertThatThrownBy(() -> plan(List.of(), List.of(new IndexedFieldConfig("bad\"name", IdSource.KEY, null,
                IndexedFieldType.STRING)))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> plan(List.of(new TopicIndexPlan.EntityRule("Bad-Type", List.of(BY_ID))), List.of()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void matchers_areSortedByOrdinal_whenAllOrdinalsAreSet_elseKeepListOrder() {
        TopicIndexPlan sorted = plan(List.of(new TopicIndexPlan.EntityRule("fixture", List.of(BY_NESTED, BY_ID))), List.of());
        assertThat(sorted.stamp())
                .isEqualTo(plan(List.of(new TopicIndexPlan.EntityRule("fixture", List.of(BY_ID, BY_NESTED))), List.of()).stamp());
        assertThat(TopicIndexPlan.parseCanonical(sorted.canonicalConfig()).matcherIds().get("fixture")).containsExactly(11L, 12L);

        MatcherConfig unsaved = new MatcherConfig(null, IdSource.HEADER, "fixture-id");
        TopicIndexPlan listOrder = plan(List.of(new TopicIndexPlan.EntityRule("fixture", List.of(BY_NESTED, unsaved, BY_ID))),
                List.of());
        assertThat(TopicIndexPlan.parseCanonical(listOrder.canonicalConfig()).matcherIds().get("fixture"))
                .containsExactly(12L, null, 11L);
    }

    @Test
    void duplicateEntityTypes_areRejected() {
        assertThatThrownBy(() -> plan(List.of(new TopicIndexPlan.EntityRule("fixture", List.of(BY_ID)),
                new TopicIndexPlan.EntityRule("fixture", List.of(BY_NESTED))), List.of()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("fixture");
    }

    @ParameterizedTest(name = "{0} and {1} collide")
    @org.junit.jupiter.params.provider.CsvSource({"sportId,sportid", "status,status", "a_B,a_b"})
    void fieldNames_collidingCaseInsensitively_areRejected(String first, String second) {
        assertThatThrownBy(() -> plan(List.of(), List.of(
                new IndexedFieldConfig(first, IdSource.VALUE, "$.a", IndexedFieldType.STRING),
                new IndexedFieldConfig(second, IdSource.VALUE, "$.b", IndexedFieldType.LONG))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(first).hasMessageContaining(second);
    }

    @Test
    void parseCanonical_keepsEntityTypesSorted() {
        List<TopicIndexPlan.EntityRule> rules = Stream.of("zeta", "alpha", "mu", "beta", "omega", "kappa", "delta")
                .map(t -> new TopicIndexPlan.EntityRule(t, List.of(BY_ID))).toList();
        TopicIndexPlan.CanonicalConfig c = TopicIndexPlan.parseCanonical(plan(rules, List.of()).canonicalConfig());
        assertThat(c.entityTypes()).isInstanceOf(java.util.SortedSet.class)
                .containsExactly("alpha", "beta", "delta", "kappa", "mu", "omega", "zeta");
        assertThatThrownBy(() -> c.entityTypes().add("x")).isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void parseCanonical_corruptFieldType_isAnIllegalState() {
        String corrupt = "{\"algo\":1,\"entities\":[],\"fields\":[{\"expression\":null,\"name\":\"x\",\"source\":\"key\","
                + "\"type\":\"bogus\"}],\"topic\":\"t\"}";
        assertThatThrownBy(() -> TopicIndexPlan.parseCanonical(corrupt)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("bogus");
    }

    /** Pins Jackson's escaping of quotes, backslashes, control characters and non-ASCII (UTF-8, not escaped). */
    @Test
    void stamp_pinsEscapingOfNonAsciiAndControlCharacters() {
        MatcherConfig odd = new MatcherConfig(7, 0, null, IdSource.HEADER, "gr\u00f6\u00dfe \"id\"\t\\\u001f\u20ac");
        TopicIndexPlan p = TopicIndexPlan.build("t", List.of(new TopicIndexPlan.EntityRule("x", List.of(odd))), List.of());
        assertThat(p.canonicalConfig()).isEqualTo("{\"algo\":1,\"entities\":[{\"matchers\":[{\"expression\":"
                + "\"gr\u00f6\u00dfe \\\"id\\\"\\t\\\\\\u001F\u20ac\",\"id\":7,\"source\":\"header\"}],\"type\":\"x\"}],"
                + "\"fields\":[],\"topic\":\"t\"}");
        assertThat(p.stamp()).isEqualTo(ESCAPED_GOLDEN_STAMP);
    }

    static final String ESCAPED_GOLDEN_STAMP = "1bf15a42c9e9212c";
}
