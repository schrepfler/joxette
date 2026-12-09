package com.joxette.timeline;

import com.joxette.index.StampRegistry;
import com.joxette.index.TopicIndexPlan;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.IdSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/** A follow session's attribution set: resolved at start, refreshed on a registry generation change or after the TTL. */
class FollowAttributionTest {

    static final TopicIndexPlan.EntityRule FIXTURE = new TopicIndexPlan.EntityRule("fixture",
            List.of(new MatcherConfig(null, IdSource.VALUE, "$.id")));
    static final TopicIndexPlan.EntityRule MARKET = new TopicIndexPlan.EntityRule("market",
            List.of(new MatcherConfig(null, IdSource.VALUE, "$.marketId")));
    static final TopicIndexPlan V1 = TopicIndexPlan.build("feed", List.of(FIXTURE), List.of());
    static final TopicIndexPlan V2 = TopicIndexPlan.build("feed", List.of(FIXTURE, MARKET), List.of());
    static final ResolvedSource FEED = ResolvedSource.ofTopics(List.of("feed"), Map.of());

    final AtomicInteger loads = new AtomicInteger();
    /** The stamps the catalog has registered (what the next registry load sees). */
    final AtomicReference<List<TopicIndexPlan>> registered = new AtomicReference<>(List.of(V1));
    /** The live router's types for feed. */
    final AtomicReference<Set<String>> today = new AtomicReference<>(Set.of("fixture"));
    final AtomicLong nanos = new AtomicLong();

    StampRegistry registry() {
        return new StampRegistry(() -> {
            loads.incrementAndGet();
            Map<String, TopicIndexPlan.CanonicalConfig> byStamp = new java.util.HashMap<>();
            for (TopicIndexPlan p : registered.get()) byStamp.put(p.stamp(), TopicIndexPlan.parseCanonical(p.canonicalConfig()));
            return new StampRegistry.Snapshot(byStamp, Map.of("feed", registered.get().stream().map(TopicIndexPlan::stamp).toList()),
                    Map.of(), Set.of("general_feed"));
        }, Duration.ofSeconds(30), nanos::get);
    }

    FollowAttribution follow(StampRegistry registry, boolean readEnabled) {
        IndexReadResolver resolver = new IndexReadResolver(registry, () -> readEnabled, t -> t.equals("feed") ? today.get() : null);
        return new FollowAttribution(resolver, FEED, Duration.ofSeconds(30), nanos::get);
    }

    @Test
    void resolvedAtStart_andNeverReloadedPerRecord() {
        FollowAttribution a = follow(registry(), true);
        assertThat(loads).hasValue(1);

        for (int i = 0; i < 1000; i++) assertThat(a.current().byStamp()).containsOnlyKeys(V1.stamp());

        assertThat(loads).hasValue(1);
    }

    /** A router reload registers V2 and invalidates the registry: the next record sees the new set (one load). */
    @Test
    void aRouterReload_refreshesTheSetOnTheNextRecord() {
        StampRegistry registry = registry();
        FollowAttribution a = follow(registry, true);

        registered.set(List.of(V2, V1));
        today.set(Set.of("fixture", "market"));
        registry.invalidate();   // what the router's reload listener does

        assertThat(a.current().byStamp()).containsOnlyKeys(V2.stamp());
        assertThat(a.current().byStamp()).containsOnlyKeys(V2.stamp());
        assertThat(loads).hasValue(2);
    }

    /** Another node's stamp reaches the registry only on its TTL: the session re-resolves once the TTL has passed. */
    @Test
    void afterTheTtl_theSetIsReResolved() {
        today.set(Set.of("fixture", "market"));
        StampRegistry registry = registry();
        FollowAttribution a = follow(registry, true);
        assertThat(a.current().byStamp()).isEmpty();   // V1 doesn't route today's types; V2 isn't registered yet
        registered.set(List.of(V2, V1));               // another node registers it: no local invalidate

        nanos.addAndGet(Duration.ofSeconds(29).toNanos());
        assertThat(a.current().byStamp()).isEmpty();
        nanos.addAndGet(Duration.ofSeconds(2).toNanos());
        assertThat(a.current().byStamp()).containsOnlyKeys(V2.stamp());
        assertThat(loads).hasValue(2);
    }

    @ParameterizedTest(name = "invalidate={0}, ttl passed={1}")
    @CsvSource({"false, false", "true, false", "false, true", "true, true"})
    void readsOff_theSetIsNone_andTheRegistryIsNeverLoaded(boolean invalidate, boolean ttl) {
        StampRegistry registry = registry();
        FollowAttribution a = follow(registry, false);
        if (invalidate) registry.invalidate();
        if (ttl) nanos.addAndGet(Duration.ofMinutes(5).toNanos());

        assertThat(a.current()).isEqualTo(IndexReadResolver.Attribution.NONE);
        assertThat(loads).hasValue(0);
    }

    @Test
    void aDisabledResolver_isNone() {
        FollowAttribution a = new FollowAttribution(IndexReadResolver.disabled(), FEED);

        assertThat(a.current()).isEqualTo(IndexReadResolver.Attribution.NONE);
    }

    /** As history: nothing is read from metadata unless every table the source reads has a VARIANT metadata column. */
    @Test
    void aSourceWithAJsonMetadataTable_isNone() {
        FollowAttribution a = new FollowAttribution(new IndexReadResolver(registry(), () -> true, t -> today.get()),
                ResolvedSource.ofTopics(List.of("feed", "other"), Map.of()));

        assertThat(a.current()).isEqualTo(IndexReadResolver.Attribution.NONE);
    }

    /**
     * Entity and entity type sources read the entity table's metadata: the set is the routed topics' trusted stamps when
     * that table's metadata is VARIANT, NONE when it is JSON (as history).
     */
    @ParameterizedTest(name = "{0}, variant={1}")
    @CsvSource({"entity, true", "entity, false", "entityType, true", "entityType, false"})
    void entitySources_areGatedOnTheirEntityTable(String kind, boolean variant) {
        StampRegistry registry = new StampRegistry(() -> {
            loads.incrementAndGet();
            return new StampRegistry.Snapshot(Map.of(V1.stamp(), TopicIndexPlan.parseCanonical(V1.canonicalConfig())),
                    Map.of("feed", List.of(V1.stamp())), Map.of(),
                    variant ? Set.of("general_feed", "entity_fixture") : Set.of("general_feed"));
        });
        ResolvedSource src = kind.equals("entity")
                ? ResolvedSource.ofEntity("fixture", "f-1", 16, List.of("feed"), Map.of())
                : ResolvedSource.ofEntityType("fixture", List.of("feed"), Map.of());
        FollowAttribution a = new FollowAttribution(new IndexReadResolver(registry, () -> true, t -> today.get()), src);

        assertThat(a.current().byStamp()).isEqualTo(variant ? Map.of(V1.stamp(), Set.of("fixture")) : Map.of());
        assertThat(loads).hasValue(1);
    }

    /** Spec 8.8: the matcher S_T is resolved with the attribution set, once, and refreshed by the same rule. */
    @Test
    void theMatcherStamps_areResolvedPerSession_andRefreshedWithTheSet() {
        StampRegistry registry = registry();
        IndexReadResolver resolver = new IndexReadResolver(registry, () -> true, t -> t.equals("feed") ? today.get() : null);
        FollowAttribution a = new FollowAttribution(resolver, FEED, List.of("market", "fixture"), Duration.ofSeconds(30),
                nanos::get);

        for (int i = 0; i < 100; i++) {
            assertThat(a.matchers()).isEqualTo(Map.of("fixture", Set.of(V1.stamp()), "market", Set.of()));
        }
        assertThat(loads).hasValue(1);

        registered.set(List.of(V2, V1));
        registry.invalidate();

        assertThat(a.matchers()).isEqualTo(Map.of("fixture", Set.of(V1.stamp(), V2.stamp()), "market", Set.of(V2.stamp())));
        assertThat(loads).hasValue(2);
        assertThat(follow(registry, true).matchers()).as("no matcher dimension: nothing resolved").isEmpty();
    }
}
