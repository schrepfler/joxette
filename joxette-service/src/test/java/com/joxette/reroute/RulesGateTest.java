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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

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
        volatile TopicMode mode = TopicMode.BOTH;
        volatile List<EntitySourceConfig.MatcherConfig> matchers = List.of();

        Config() { super(null, null); }

        static TopicMatcherConfig rule(String topic, String label) {
            return new TopicMatcherConfig(topic, 1, 0, label, null, IdSource.VALUE, "$.a");
        }

        @Override public List<TopicConfig> listTopics() {
            return List.of(new TopicConfig(TOPIC, mode, false, false, null, "latest", null),
                    new TopicConfig("other", TopicMode.GENERAL, false, false, null, "latest", null));
        }
        @Override public java.util.Optional<TopicConfig> findTopic(String t) {
            return listTopics().stream().filter(c -> c.topic().equals(t)).findFirst();
        }
        @Override public List<EntityTypeConfig> listEntityTypes() {
            return List.of(new EntityTypeConfig("order", buckets, null));
        }
        @Override public List<EntitySourceConfig> listSources(String type) {
            return List.of(new EntitySourceConfig("order", TOPIC, TopicMode.BOTH, matchers));
        }
        @Override public List<EntitySourceConfig.MatcherConfig> listMatchers(String type, String topic) {
            return matchers;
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
        @Override public void registerStamp(String stamp, String topic, String canonicalConfig) {}
        @Override public void markStampWritten(String stamp) {}
        volatile List<IndexedFieldConfig> fields = List.of();
        @Override public List<IndexedFieldConfig> listFields(String topic) { return topic.equals(TOPIC) ? fields : List.of(); }
        @Override public java.util.Map<String, List<IndexedFieldConfig>> listAllFields() {
            return fields.isEmpty() ? java.util.Map.of() : java.util.Map.of(TOPIC, fields);
        }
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
        router = new MessageRouter(config, new EntityIdExtractor(), new JoxetteMetrics(new SimpleMeterRegistry()),
                fields, new com.joxette.config.JoxetteProperties());
        inFlight = new InFlightBatches();
        gate = new RulesGate(router, inFlight);
    }

    @Test
    void waitsForOlderBatches() throws Exception {
        long g = router.generation();
        inFlight.enter(TOPIC, g);
        config.tagging = List.of(Config.rule(TOPIC, "B"));
        router.reload();
        PinnedRules pinned = PinnedRules.capture(router, TOPIC);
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
        PinnedRules pinned = PinnedRules.capture(router, TOPIC);
        PinnedRules ahead = new PinnedRules(TOPIC, router.generation() + 1, pinned.mode(), pinned.stamp(),
                pinned.bucketCounts(), pinned.versions());
        AtomicReference<RerouteFailure> failure = new AtomicReference<>();
        assertThatThrownBy(() -> gate.awaitApplied(ahead, Duration.ofMillis(300)))
                .isInstanceOfSatisfying(RerouteFailure.class, f -> failure.set(f));
        assertThat(failure.get().reason()).isEqualTo("config-not-applied");
    }

    @Test
    void returnsWhenRouterIsAtOrPastThePinnedGeneration() throws Exception {
        PinnedRules pinned = PinnedRules.capture(router, TOPIC);
        router.reload();
        gate.awaitApplied(pinned, Duration.ofSeconds(1));
    }

    record Mutation(String name, java.util.function.Consumer<RulesGateTest> apply) {
        @Override public String toString() { return name; }
    }

    static java.util.stream.Stream<Mutation> mutations() {
        return java.util.stream.Stream.of(
                new Mutation("entity matcher", t -> t.config.matchers = List.of(
                        new EntitySourceConfig.MatcherConfig(1, 0, null, IdSource.VALUE, "$.id"))),
                new Mutation("tagging rule", t -> t.config.tagging = List.of(Config.rule(TOPIC, "B"))),
                new Mutation("index field", t -> t.fields.fields = List.of(
                        new IndexedFieldConfig("f", IdSource.VALUE, "$.f", com.joxette.index.IndexedFieldType.STRING))),
                new Mutation("mode", t -> t.config.mode = TopicMode.GENERAL),
                new Mutation("bucket count", t -> t.config.buckets = 32));
    }

    @ParameterizedTest
    @MethodSource("mutations")
    void stillCurrentFalseAfterSave_evenBeforeTheReload_andAfterIt(Mutation m) throws Exception {
        PinnedRules pinned = PinnedRules.capture(router, TOPIC);
        assertThat(pinned.stillCurrent(router, config, fields)).isTrue();

        m.apply().accept(this);
        assertThat(pinned.stillCurrent(router, config, fields)).as("storage ahead of the router").isFalse();
        router.reload();
        assertThat(pinned.stillCurrent(router, config, fields)).as("after the reload").isFalse();
    }

    @ParameterizedTest
    @MethodSource("mutations")
    void pinCarriesTheRoutersRulesWhenStorageIsAhead(Mutation m) throws Exception {
        PinnedRules before = PinnedRules.capture(router, TOPIC);
        m.apply().accept(this);

        PinnedRules pinned = PinnedRules.capture(router, TOPIC);   // router not reloaded yet: still the old rules
        assertThat(pinned).isEqualTo(before);

        router.reload();
        PinnedRules after = PinnedRules.capture(router, TOPIC);
        assertThat(after.generation()).isGreaterThan(pinned.generation());
        assertThat(after.versions().equals(pinned.versions()) && after.mode().equals(pinned.mode())
                && after.bucketCounts().equals(pinned.bucketCounts())).isFalse();
        assertThat(pinned.stillCurrent(router, config, fields)).isFalse();
    }

    @Test
    void stillCurrentTrueAfterAnUnrelatedTopicSave() throws Exception {
        PinnedRules pinned = PinnedRules.capture(router, TOPIC);
        config.otherTagging = List.of(Config.rule("other", "Y"));
        router.reload();
        assertThat(router.generation()).isGreaterThan(pinned.generation());
        assertThat(pinned.stillCurrent(router, config, fields)).isTrue();
    }

    @Test
    void jsonRoundTrips() throws SQLException {
        PinnedRules pinned = PinnedRules.capture(router, TOPIC);
        assertThat(PinnedRules.fromJson(pinned.toJson())).isEqualTo(pinned);
        assertThat(pinned.bucketCounts()).containsEntry("order", 16);
        assertThat(pinned.versions()).containsKeys("entity:order", "tagging", "index");
    }
}
