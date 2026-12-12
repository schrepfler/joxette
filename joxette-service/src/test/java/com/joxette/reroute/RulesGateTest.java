package com.joxette.reroute;

import com.joxette.index.IndexConfigRepository;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig;
import com.joxette.management.EntityTypeConfig;
import com.joxette.management.IdSource;
import com.joxette.management.TopicConfig;
import com.joxette.management.TopicMatcherConfig;
import com.joxette.management.TopicMode;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.recording.InFlightBatches;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.MessageRouter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

class RulesGateTest {

    private static final String TOPIC = "orders";

    /** In-memory rules: tagging rules per topic, a bucket count, and a matcher list for (order, orders). */
    static final class Config extends ConfigRepository {
        volatile List<TopicMatcherConfig> tagging = List.of(rule("orders", "A"));
        volatile List<TopicMatcherConfig> otherTagging = List.of(rule("other", "X"));
        volatile int buckets = 16;

        Config() { super(null, null); }

        static TopicMatcherConfig rule(String topic, String label) {
            return new TopicMatcherConfig(topic, 1, 0, label, null, IdSource.VALUE, "$.a");
        }

        @Override public List<TopicConfig> listTopics() {
            return List.of(new TopicConfig(TOPIC, TopicMode.BOTH, false, false, null, "latest", null),
                    new TopicConfig("other", TopicMode.GENERAL, false, false, null, "latest", null));
        }
        @Override public java.util.Optional<TopicConfig> findTopic(String t) {
            return listTopics().stream().filter(c -> c.topic().equals(t)).findFirst();
        }
        @Override public List<EntityTypeConfig> listEntityTypes() {
            return List.of(new EntityTypeConfig("order", buckets, null));
        }
        @Override public List<EntitySourceConfig> listSources(String type) {
            return List.of(new EntitySourceConfig("order", TOPIC, TopicMode.BOTH, List.of()));
        }
        @Override public List<EntitySourceConfig.MatcherConfig> listMatchers(String type, String topic) {
            return List.of();
        }
        @Override public List<TopicMatcherConfig> listTopicMatchers(String topic) {
            return topic.equals(TOPIC) ? tagging : otherTagging;
        }
        @Override public List<TopicMatcherConfig> listAllTopicMatchers() {
            return java.util.stream.Stream.concat(tagging.stream(), otherTagging.stream()).toList();
        }
    }

    static final class Fields extends IndexConfigRepository {
        Fields() { super(null, new com.joxette.config.JoxetteProperties()); }
        @Override public List<IndexedFieldConfig> listFields(String topic) { return List.of(); }
        @Override public java.util.Map<String, List<IndexedFieldConfig>> listAllFields() { return java.util.Map.of(); }
    }

    Config config;
    Fields fields;
    MessageRouter router;
    InFlightBatches inFlight;
    RulesGate gate;

    @BeforeEach
    void setUp() {
        config = new Config();
        fields = new Fields();
        router = new MessageRouter(config, new EntityIdExtractor(), new JoxetteMetrics(new SimpleMeterRegistry()));
        inFlight = new InFlightBatches();
        gate = new RulesGate(router, inFlight);
    }

    @Test
    void waitsForOlderBatches() throws Exception {
        long g = router.generation();
        inFlight.enter(TOPIC, g);
        config.tagging = List.of(Config.rule(TOPIC, "B"));
        router.reload();
        PinnedRules pinned = PinnedRules.capture(router, config, fields, TOPIC);
        assertThat(pinned.generation()).isGreaterThan(g);

        CompletableFuture<Void> waiting = CompletableFuture.runAsync(
                () -> gate.awaitApplied(pinned, Duration.ofSeconds(10)));
        await().during(Duration.ofMillis(500)).atMost(Duration.ofSeconds(2)).until(() -> !waiting.isDone());

        inFlight.exit(TOPIC, g);
        await().atMost(Duration.ofSeconds(3)).until(waiting::isDone);
        assertThat(waiting.isCompletedExceptionally()).isFalse();
    }

    @Test
    void timesOutAsConfigNotApplied() throws Exception {
        PinnedRules pinned = PinnedRules.capture(router, config, fields, TOPIC);
        PinnedRules ahead = new PinnedRules(TOPIC, router.generation() + 1, pinned.mode(), pinned.stamp(),
                pinned.bucketCounts(), pinned.versions());
        AtomicReference<RerouteFailure> failure = new AtomicReference<>();
        assertThatThrownBy(() -> gate.awaitApplied(ahead, Duration.ofMillis(300)))
                .isInstanceOfSatisfying(RerouteFailure.class, f -> failure.set(f));
        assertThat(failure.get().reason()).isEqualTo("config-not-applied");
    }

    @Test
    void returnsWhenRouterIsAtOrPastThePinnedGeneration() throws Exception {
        PinnedRules pinned = PinnedRules.capture(router, config, fields, TOPIC);
        router.reload();
        gate.awaitApplied(pinned, Duration.ofSeconds(1));
    }

    @Test
    void stillCurrentFalseAfterMatcherSave_trueAfterUnrelatedTopicSave() throws Exception {
        PinnedRules pinned = PinnedRules.capture(router, config, fields, TOPIC);
        assertThat(pinned.stillCurrent(router, config, fields)).isTrue();

        config.otherTagging = List.of(Config.rule("other", "Y"));
        router.reload();
        assertThat(pinned.stillCurrent(router, config, fields)).isTrue();

        config.tagging = List.of(Config.rule(TOPIC, "B"));
        router.reload();
        assertThat(pinned.stillCurrent(router, config, fields)).isFalse();
    }

    @Test
    void stillCurrentFalseAfterBucketCountChange() throws Exception {
        PinnedRules pinned = PinnedRules.capture(router, config, fields, TOPIC);
        config.buckets = 32;
        router.reload();
        assertThat(pinned.stillCurrent(router, config, fields)).isFalse();
    }

    @Test
    void jsonRoundTrips() throws SQLException {
        PinnedRules pinned = PinnedRules.capture(router, config, fields, TOPIC);
        assertThat(PinnedRules.fromJson(pinned.toJson())).isEqualTo(pinned);
        assertThat(pinned.bucketCounts()).containsEntry("order", 16);
        assertThat(pinned.versions()).containsKeys("entity:order", "tagging", "index");
    }
}
