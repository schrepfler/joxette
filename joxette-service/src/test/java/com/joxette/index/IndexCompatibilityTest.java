package com.joxette.index;

import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.IdSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class IndexCompatibilityTest {

    static final IndexedFieldConfig STATUS = new IndexedFieldConfig("status", IdSource.VALUE, "$.status", IndexedFieldType.STRING);
    static final IndexedFieldConfig STATUS_NEW_PATH = new IndexedFieldConfig("status", IdSource.VALUE, "$.state", IndexedFieldType.STRING);
    static final IndexedFieldConfig REGION = new IndexedFieldConfig("region", IdSource.VALUE, "$.region", IndexedFieldType.STRING);
    static final TopicIndexPlan.EntityRule FIXTURE =
            new TopicIndexPlan.EntityRule("fixture", List.of(new MatcherConfig(null, IdSource.VALUE, "$.id")));

    static StampRegistry.Snapshot snapshot(TopicIndexPlan... plans) {
        Map<String, TopicIndexPlan.CanonicalConfig> byStamp = new java.util.HashMap<>();
        List<String> stamps = new java.util.ArrayList<>();
        for (TopicIndexPlan p : plans) {
            byStamp.put(p.stamp(), TopicIndexPlan.parseCanonical(p.canonicalConfig()));
            stamps.add(0, p.stamp());   // later plans are newer
        }
        return new StampRegistry.Snapshot(byStamp, Map.of("feed", stamps),
                Map.of("feed", plans[plans.length - 1].fields()), Set.of("general_feed"));
    }

    @Test
    void fieldStamps_followTheDefinition_notUnrelatedFields() {
        TopicIndexPlan v1 = TopicIndexPlan.build("feed", List.of(), List.of(STATUS));
        TopicIndexPlan v2 = TopicIndexPlan.build("feed", List.of(), List.of(STATUS, REGION));              // field added
        TopicIndexPlan v3 = TopicIndexPlan.build("feed", List.of(FIXTURE), List.of(STATUS_NEW_PATH, REGION)); // path changed
        StampRegistry.Snapshot s = snapshot(v1, v2, v3);

        assertThat(IndexCompatibility.fieldStamps(s, "feed", STATUS)).containsExactlyInAnyOrder(v1.stamp(), v2.stamp());
        assertThat(IndexCompatibility.fieldStamps(s, "feed", STATUS_NEW_PATH)).containsExactly(v3.stamp());
        assertThat(IndexCompatibility.entityStamps(s, "feed", "fixture")).containsExactly(v3.stamp());
        assertThat(IndexCompatibility.stampEntityTypes(s, v3.stamp())).containsExactly("fixture");
        assertThat(IndexCompatibility.stampEntityTypes(s, "0000000000000000")).isNull();
        assertThat(IndexCompatibility.newestStamp(s, "feed")).isEqualTo(v3.stamp());
        assertThat(IndexCompatibility.currentField(s, "feed", IdSource.VALUE, "$.state")).contains(STATUS_NEW_PATH);
        assertThat(IndexCompatibility.currentField(s, "feed", IdSource.VALUE, "$.status")).isEmpty();
    }

    @Test
    void unknownStamps_olderAlgos_andOtherTopicsConfigs_areNeverCompatible() {
        TopicIndexPlan current = TopicIndexPlan.build("feed", List.of(FIXTURE), List.of(STATUS));
        TopicIndexPlan.CanonicalConfig oldAlgo = TopicIndexPlan.parseCanonical(
                current.canonicalConfig().replace("\"algo\":" + TopicIndexPlan.ALGO, "\"algo\":" + (TopicIndexPlan.ALGO - 1)));
        TopicIndexPlan otherTopic = TopicIndexPlan.build("other", List.of(FIXTURE), List.of(STATUS));
        String unknown = "ffffffffffffffff";
        StampRegistry.Snapshot s = new StampRegistry.Snapshot(
                Map.of(current.stamp(), TopicIndexPlan.parseCanonical(current.canonicalConfig()),
                        "00000000000000aa", oldAlgo,
                        otherTopic.stamp(), TopicIndexPlan.parseCanonical(otherTopic.canonicalConfig())),
                // a mislabelled registry row must not lend another topic's config to "feed"
                Map.of("feed", List.of(unknown, current.stamp(), "00000000000000aa", otherTopic.stamp())),
                Map.of("feed", List.of(STATUS)), Set.of("general_feed"));

        assertThat(IndexCompatibility.fieldStamps(s, "feed", STATUS)).containsExactly(current.stamp());
        assertThat(IndexCompatibility.entityStamps(s, "feed", "fixture")).containsExactly(current.stamp());
        assertThat(IndexCompatibility.stampEntityTypes(s, unknown)).isNull();
        assertThat(IndexCompatibility.stampEntityTypes(s, "00000000000000aa")).isNull();
        assertThat(IndexCompatibility.fieldStamps(StampRegistry.Snapshot.EMPTY, "feed", STATUS)).isEmpty();
        assertThat(IndexCompatibility.newestStamp(StampRegistry.Snapshot.EMPTY, "feed")).isNull();
    }

    @ParameterizedTest(name = "{0} {1} substitutes: {2}")
    @CsvSource({"value, string, true", "value, long, true", "value, boolean, true", "value, double, false",
            "value, timestamp, false", "header, string, true", "header, long, false", "key, string, true"})
    void substitutable_perSpec81(String source, String type, boolean expected) {
        assertThat(IndexCompatibility.substitutable(new IndexedFieldConfig("f", IdSource.fromValue(source),
                "key".equals(source) ? null : "x", IndexedFieldType.fromWire(type)))).isEqualTo(expected);
    }
}
