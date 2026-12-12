package com.joxette.timeline;

import com.joxette.index.IndexCompatibility;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.index.StampRegistry;
import com.joxette.index.TopicIndexPlan;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.IdSource;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class IndexReadResolverMatcherTest {

    static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");
    static final IndexedFieldConfig STATUS = new IndexedFieldConfig("status", IdSource.VALUE, "$.status", IndexedFieldType.STRING);
    static final MatcherConfig CREATED = new MatcherConfig(5, 0, "orderCreated", IdSource.VALUE, "$.orderId");
    static final MatcherConfig NESTED = new MatcherConfig(6, 1, null, IdSource.VALUE, "$.order.id");
    static final TopicIndexPlan OLD = TopicIndexPlan.build("feed", List.of(), List.of(STATUS));   // no entity rules yet
    static final TopicIndexPlan NOW = TopicIndexPlan.build("feed",
            List.of(new TopicIndexPlan.EntityRule("order", List.of(CREATED, NESTED))), List.of(STATUS));
    /** NESTED moved up: the ordinals change with the order (the plan sorts matchers by ordinal). */
    static final TopicIndexPlan REORDERED = TopicIndexPlan.build("feed", List.of(new TopicIndexPlan.EntityRule("order",
            List.of(new MatcherConfig(6, 0, null, IdSource.VALUE, "$.order.id"),
                    new MatcherConfig(5, 1, "orderCreated", IdSource.VALUE, "$.orderId")))), List.of(STATUS));
    static final ResolvedSource TOPICS = ResolvedSource.ofTopics(List.of("feed"), Map.of("feed", false));

    static StampRegistry registry(Set<String> variantTables) {
        StampRegistry.Snapshot s = new StampRegistry.Snapshot(
                Map.of(OLD.stamp(), TopicIndexPlan.parseCanonical(OLD.canonicalConfig()),
                       NOW.stamp(), TopicIndexPlan.parseCanonical(NOW.canonicalConfig()),
                       REORDERED.stamp(), TopicIndexPlan.parseCanonical(REORDERED.canonicalConfig())),
                Map.of("feed", List.of(REORDERED.stamp(), NOW.stamp(), OLD.stamp())),   // newest first
                Map.of("feed", List.of(STATUS)), variantTables, Map.of(5L, "orderCreated"), variantTables);
        return new StampRegistry(() -> s);
    }

    final IndexReadResolver resolver = new IndexReadResolver(registry(Set.of("general_feed")), () -> true);

    static StreamQuery q(String lanes, String colour) {
        return StreamQuery.of("feed", null, null, lanes, colour, null, null, T0, T0.plusSeconds(60));
    }

    @Test
    void aMatcherDimension_readsTheStampsThatRouteTheType_withoutArms() {
        IndexRead r = resolver.density(TOPICS, q("matcher:order", null));

        assertThat(r.matchers()).containsOnlyKeys("order");
        assertThat(r.matchers().get("order")).containsExactlyInAnyOrder(NOW.stamp(), REORDERED.stamp());
        assertThat(r.active()).isFalse();
    }

    @Test
    void nextToAFieldDimension_theArmsAndTheMatcherColumnAreResolvedIndependently() {
        IndexRead r = resolver.density(TOPICS, q("matcher:order", "json:$.status"));

        assertThat(r.stamps()).containsExactlyInAnyOrder(OLD.stamp(), NOW.stamp(), REORDERED.stamp());
        assertThat(r.matchers().get("order")).containsExactlyInAnyOrder(NOW.stamp(), REORDERED.stamp());
    }

    @Test
    void eventsResolveDimChips_andValuesResolveTheDimension() {
        StreamQuery chips = StreamQuery.of("feed", null, null, "partition", null, null, null,
                new String[]{"matcher:order:5"}, T0, T0.plusSeconds(60));

        assertThat(resolver.events(TOPICS, chips, null, List.of()).matchers()).containsOnlyKeys("order");
        assertThat(resolver.values(TOPICS, new StreamDimension(StreamDimension.Kind.MATCHER, "order"), List.of()).matchers())
                .containsOnlyKeys("order");
        assertThat(resolver.density(TOPICS, q("partition", null)).matchers()).isEmpty();
    }

    @Test
    void readsOff_haveNoColumn_andANonVariantTableGetsANullColumn() {
        assertThat(new IndexReadResolver(registry(Set.of("general_feed")), () -> false)
                .density(TOPICS, q("matcher:order", null)).matchers()).isEmpty();
        assertThat(new IndexReadResolver(registry(Set.of()), () -> true)
                .density(TOPICS, q("matcher:order", null)).matchers().get("order")).isEmpty();
    }

    @Test
    void names_areTheCurrentName_orTheMatchersPositionInTheNewestStamp() {
        assertThat(resolver.matcherNames(List.of("feed"), "order")).containsExactly(
                new IndexCompatibility.MatcherName(6, null, 0),
                new IndexCompatibility.MatcherName(5, "orderCreated", 1));
        assertThat(resolver.matcherNames(List.of("feed"), "payment")).isEmpty();
        assertThat(resolver.matcherNames(List.of("feed"), "order").stream().map(MatcherLabel::of).toList()).containsExactly(
                new MatcherLabel(6, null, 0, "#1"), new MatcherLabel(5, "orderCreated", 1, "orderCreated"));
        assertThat(new IndexReadResolver(registry(Set.of("general_feed")), () -> false).matcherNames(List.of("feed"), "order"))
                .as("reads off").isEmpty();
    }

    @Test
    void names_preferTheStampTheLiveRouterWritesToday_overTheMostRecentlyRegisteredOne() {
        // after a revert to NOW's config, REORDERED is still the most recently first-registered stamp
        IndexReadResolver reverted = new IndexReadResolver(registry(Set.of("general_feed")), () -> true, t -> null,
                t -> NOW.stamp());

        assertThat(reverted.matcherNames(List.of("feed"), "order")).containsExactly(
                new IndexCompatibility.MatcherName(5, "orderCreated", 0),
                new IndexCompatibility.MatcherName(6, null, 1));
    }

    @Test
    void namesOfIdsNoLongerInTodaysConfig_comeFromTheNewestRegisteredStampListingThem() {
        TopicIndexPlan only6 = TopicIndexPlan.build("feed",
                List.of(new TopicIndexPlan.EntityRule("order", List.of(new MatcherConfig(6, 0, null, IdSource.VALUE, "$.order.id")))),
                List.of(STATUS));
        StampRegistry.Snapshot s = new StampRegistry.Snapshot(
                Map.of(NOW.stamp(), TopicIndexPlan.parseCanonical(NOW.canonicalConfig()),
                       REORDERED.stamp(), TopicIndexPlan.parseCanonical(REORDERED.canonicalConfig()),
                       only6.stamp(), TopicIndexPlan.parseCanonical(only6.canonicalConfig())),
                Map.of("feed", List.of(REORDERED.stamp(), only6.stamp(), NOW.stamp())),
                Map.of("feed", List.of(STATUS)), Set.of("general_feed"), Map.of());
        IndexReadResolver r = new IndexReadResolver(new StampRegistry(() -> s), () -> true, t -> null, t -> only6.stamp());

        assertThat(r.matcherNames(List.of("feed"), "order")).containsExactly(
                new IndexCompatibility.MatcherName(6, null, 0),
                new IndexCompatibility.MatcherName(5, null, 1));   // deleted: its position in REORDERED
    }

    @Test
    void followSessions_resolveTheSameS_T_once() {
        assertThat(resolver.matcherStamps(TOPICS, List.of("order", "payment"))).isEqualTo(Map.of(
                "order", Set.of(NOW.stamp(), REORDERED.stamp()), "payment", Set.of()));
        assertThat(resolver.matcherStamps(TOPICS, List.of())).isEmpty();
        assertThat(new IndexReadResolver(registry(Set.of("general_feed")), () -> false)
                .matcherStamps(TOPICS, List.of("order"))).isEmpty();
        assertThat(new IndexReadResolver(registry(Set.of()), () -> true).matcherStamps(TOPICS, List.of("order")))
                .isEqualTo(Map.of("order", Set.of()));
    }
}
