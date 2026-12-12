package com.joxette.recording;

import com.joxette.index.ParsedValue;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig;
import com.joxette.management.EntityTypeConfig;
import com.joxette.management.TopicConfig;
import com.joxette.management.TopicMatcherConfig;
import com.joxette.management.TopicMode;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.EntityRoute;
import com.joxette.replay.KafkaMessage;
import com.joxette.replay.KnownEntitiesRepository;
import com.joxette.replay.MessageRouter;
import com.softwaremill.jox.kafka.ConsumerSettings;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class InFlightBatchesTest {

    private static final String TOPIC = "inflight.topic";

    @Test
    void enterExitBalances() {
        InFlightBatches inFlight = new InFlightBatches();
        inFlight.enter("t", 3);
        assertThat(inFlight.count("t", 3)).isEqualTo(1);
        inFlight.exit("t", 3);
        assertThat(inFlight.count("t", 3)).isZero();
        assertThat(inFlight.noneOlderThan("t", 4)).isTrue();
    }

    @Test
    void noneOlderThan_isALowerBound() {
        InFlightBatches inFlight = new InFlightBatches();
        inFlight.enter("t", 5);
        inFlight.enter("t", 7);
        inFlight.enter("other", 1);
        assertThat(inFlight.noneOlderThan("t", 5)).isTrue();
        assertThat(inFlight.noneOlderThan("t", 4)).isTrue();
        assertThat(inFlight.noneOlderThan("t", 6)).isFalse();   // a batch of generation 5 is still in flight
        inFlight.exit("t", 5);
        assertThat(inFlight.noneOlderThan("t", 7)).isTrue();
        assertThat(inFlight.noneOlderThan("none", 9)).isTrue();
    }

    private static final class Config extends ConfigRepository {
        Config() { super(null, null); }
        @Override public List<TopicConfig> listTopics() {
            return List.of(new TopicConfig(TOPIC, TopicMode.GENERAL, false, false, null, "latest", null));
        }
        @Override public List<EntityTypeConfig> listEntityTypes() { return List.of(); }
        @Override public List<EntitySourceConfig> listSources(String type) { return List.of(); }
        @Override public List<TopicMatcherConfig> listAllTopicMatchers() { return List.of(); }
    }

    private record Fixture(TopicRecorder recorder, InFlightBatches inFlight, MessageRouter router,
                           DuckLakeWriteChannel channel, KnownEntitiesRepository known) {}

    private static Fixture fixture() throws Exception {
        JoxetteMetrics metrics = new JoxetteMetrics(new SimpleMeterRegistry());
        MessageRouter router = new MessageRouter(new Config(), new EntityIdExtractor(), metrics);
        InFlightBatches inFlight = new InFlightBatches();
        DuckLakeWriteChannel channel = mock(DuckLakeWriteChannel.class);
        KnownEntitiesRepository known = mock(KnownEntitiesRepository.class);
        TopicRecorder recorder = new TopicRecorder(TOPIC, ConsumerSettings.defaults("inflight-test")
                        .valueDeserializer(new org.apache.kafka.common.serialization.ByteArrayDeserializer()), channel,
                100, 100, router, known, "latest", metrics, inFlight);
        return new Fixture(recorder, inFlight, router, channel, known);
    }

    private static List<ConsumerRecord<String, byte[]>> records() {
        return List.of(new ConsumerRecord<>(TOPIC, 0, 0L, null, "{\"a\":1}".getBytes(StandardCharsets.UTF_8)));
    }

    /** The built batch, with one entity item added so the known_entities upsert runs. */
    private static WriteBatch withEntityItem(WriteBatch built) {
        KafkaMessage msg = new KafkaMessage(TOPIC, 0, 0L, 0L, null, new byte[0], List.of());
        var item = new WriteBatch.EntityWriteItem(List.of(new EntityRoute("order", "1", 0, null, TOPIC)), msg);
        return WriteBatch.of(TOPIC, built.sourceRecords(), built.generalRecords(), built.generalMessageTypes(),
                List.of(item), null, null, built.routingGeneration());
    }

    @Test
    void recorderCountsUntilKnownEntitiesUpsertEnds() throws Exception {
        Fixture f = fixture();
        long generation = f.router().generation();
        when(f.channel().submit(any())).thenReturn(new WriteResult(TOPIC, 1, 1));
        CountDownLatch inUpsert = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        doAnswer(inv -> {
            inUpsert.countDown();
            release.await();
            return null;
        }).when(f.known()).upsertBatch(any(), any(Instant.class));

        WriteBatch wb = withEntityItem(f.recorder().buildWriteBatch(records()));
        assertThat(wb.routingGeneration()).isEqualTo(generation);
        assertThat(f.inFlight().count(TOPIC, generation)).isEqualTo(1);

        CompletableFuture<Void> submit = CompletableFuture.runAsync(() -> {
            try {
                f.recorder().submitWriteBatch(wb);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });
        assertThat(inUpsert.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
        assertThat(f.inFlight().count(TOPIC, generation)).isEqualTo(1);   // the write is done, the upsert is not
        assertThat(f.inFlight().noneOlderThan(TOPIC, generation + 1)).isFalse();

        release.countDown();
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(f.inFlight().count(TOPIC, generation)).isZero());
        submit.join();
    }

    @Test
    void recorderReleasesOnWriteFailure() throws Exception {
        Fixture f = fixture();
        long generation = f.router().generation();
        when(f.channel().submit(any())).thenThrow(new IllegalStateException("sink down"));

        WriteBatch wb = f.recorder().buildWriteBatch(records());
        assertThat(f.inFlight().count(TOPIC, generation)).isEqualTo(1);

        assertThatThrownBy(() -> f.recorder().submitWriteBatch(wb)).isInstanceOf(RuntimeException.class);
        assertThat(f.inFlight().count(TOPIC, generation)).isZero();
    }

    @Test
    void routerGenerationIncreasesPerReload() throws Exception {
        Fixture f = fixture();
        long before = f.router().generation();
        f.router().reload();
        assertThat(f.router().generation()).isEqualTo(before + 1);
        assertThat(f.router().snapshot().generation()).isEqualTo(before + 1);
    }

    @Test
    void concurrentEnterExit_neverLosesACount() throws Exception {
        InFlightBatches inFlight = new InFlightBatches();
        inFlight.enter("t", 1);   // held for the whole run: noneOlderThan("t", 2) must stay false
        int rounds = 20_000;
        java.util.concurrent.atomic.AtomicBoolean sawTrue = new java.util.concurrent.atomic.AtomicBoolean();
        Runnable churn = () -> {
            for (int i = 0; i < rounds; i++) {
                inFlight.enter("t", 5);
                if (inFlight.noneOlderThan("t", 2)) sawTrue.set(true);
                inFlight.exit("t", 5);
            }
        };
        Thread a = new Thread(churn);
        Thread b = new Thread(churn);
        a.start(); b.start();
        a.join(); b.join();
        assertThat(sawTrue).isFalse();
        assertThat(inFlight.count("t", 5)).isZero();
        assertThat(inFlight.count("t", 1)).isEqualTo(1);
        inFlight.exit("t", 1);
        assertThat(inFlight.noneOlderThan("t", 9)).isTrue();
    }

    @Test
    void enteredBeforeTheSnapshot_soAReloadInBetweenCannotHideTheBatch() throws Exception {
        JoxetteMetrics metrics = new JoxetteMetrics(new SimpleMeterRegistry());
        InFlightBatches inFlight = new InFlightBatches();
        boolean[] checked = {false};
        MessageRouter router = new MessageRouter(new Config(), new EntityIdExtractor(), metrics) {
            @Override public RoutingSnapshot snapshot() {
                long g0 = generation();
                // the batch has already entered g0: a job waiting for generation g0+1 must still see it
                if (inFlight.count(TOPIC, g0) == 1) checked[0] = true;
                try {
                    reload();   // publishes g0+1 between the generation read and the snapshot
                } catch (java.sql.SQLException e) {
                    throw new IllegalStateException(e);
                }
                assertThat(inFlight.noneOlderThan(TOPIC, g0 + 1)).isFalse();
                return super.snapshot();
            }
        };
        TopicRecorder recorder = new TopicRecorder(TOPIC, ConsumerSettings.defaults("inflight-test")
                        .valueDeserializer(new org.apache.kafka.common.serialization.ByteArrayDeserializer()), null,
                100, 100, router, null, "latest", metrics, inFlight);
        long g0 = router.generation();

        WriteBatch wb = recorder.buildWriteBatch(records());

        assertThat(checked[0]).isTrue();
        assertThat(wb.routingGeneration()).isEqualTo(g0 + 1);
        assertThat(inFlight.count(TOPIC, g0)).isZero();
        assertThat(inFlight.count(TOPIC, g0 + 1)).isEqualTo(1);
    }
}
