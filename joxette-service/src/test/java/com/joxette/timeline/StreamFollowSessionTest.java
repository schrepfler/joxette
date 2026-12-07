package com.joxette.timeline;

import com.joxette.config.JoxetteProperties;
import com.joxette.config.events.TopicConfigChanged;
import com.joxette.lifecycle.BackgroundTaskRegistry;
import com.joxette.recording.CassetteRecordingBus;
import com.joxette.replay.CassetteRecord;
import com.joxette.replay.FollowSubscription;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class StreamFollowSessionTest {

    static final class RecordingSink implements StreamFollowSession.Sink {
        final List<String> lines = new CopyOnWriteArrayList<>();
        final AtomicBoolean closed = new AtomicBoolean();
        volatile boolean failing;

        @Override public void event(String name, String data) throws IOException {
            if (failing) throw new IOException("client gone");
            lines.add(name + "|" + data);
        }
        @Override public void comment(String text) throws IOException {
            if (failing) throw new IOException("client gone");
            lines.add(":" + text);
        }
        @Override public void close() { closed.set(true); }

        List<String> named(String name) {
            return lines.stream().filter(l -> l.startsWith(name + "|")).map(l -> l.substring(name.length() + 1)).toList();
        }
    }

    final ObjectMapper json = new ObjectMapper();
    BackgroundTaskRegistry tasks;
    CassetteRecordingBus bus;
    RecordingSink sink;
    final AtomicReference<RuntimeException> probeFailure = new AtomicReference<>();
    final Map<String, LaneStatus.State> probeStates = new HashMap<>(Map.of("a", LaneStatus.State.RECORDING, "b", LaneStatus.State.RECORDING));

    @BeforeEach
    void setUp() {
        tasks = new BackgroundTaskRegistry();
        tasks.start();
        bus = new CassetteRecordingBus(new JoxetteProperties());
        sink = new RecordingSink();
    }

    @AfterEach
    void tearDown() {
        tasks.stop();
    }

    static CassetteRecord record(String topic, int partition, long offset, String messageType, String json) {
        Instant ts = Instant.parse("2026-12-06T10:00:00Z").plusMillis(offset);
        return new CassetteRecord(topic, partition, offset, ts, ts.plusMillis(3), offset % 2 == 0 ? "a.b:c" : "order-" + offset,
                Base64.getUrlEncoder().withoutPadding().encodeToString(json.getBytes(StandardCharsets.UTF_8)), List.of(), messageType);
    }

    StreamFollowSession open(StreamQuery q, CassetteRecordingBus.TopicSubscription... subs) {
        List<StreamFollowSession.Feed<?>> feeds = java.util.Arrays.stream(subs)
                .<StreamFollowSession.Feed<?>>map(s -> new StreamFollowSession.Feed<>(FollowSubscription.forTopic(s),
                        r -> StreamFollowService.toEvent(r, q, new EntityAttributor(null))))
                .toList();
        StreamFollowSession session = new StreamFollowSession(sink, json, feeds, List.of("a", "b"), () -> {
            RuntimeException e = probeFailure.get();
            if (e != null) throw e;
            return Map.copyOf(probeStates);
        }, Duration.ofMillis(100), tasks);
        session.start(Map.of("a", LaneStatus.State.RECORDING, "b", LaneStatus.State.PAUSED));
        return session;
    }

    @Test
    void multiplexesEventsFromEveryTopicAndAppliesHideFilters() {
        var a = bus.subscribeTopic("a");
        var b = bus.subscribeTopic("b");
        StreamQuery q = StreamQuery.forFollow("a,b", null, null, "messageType", "partition", new String[]{"hide:messageType:Noise"});
        try (StreamFollowSession session = open(q, a, b)) {
            a.queue().offer(record("a", 0, 1, "Created", "{}"));
            b.queue().offer(record("b", 2, 7, "Paid", "{\"x\":1}"));
            a.queue().offer(record("a", 0, 2, "Noise", "{}"));

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(sink.named("event")).hasSize(2));
            assertThat(sink.named("event")).anySatisfy(d -> assertThat(d).contains("\"topic\":\"a\"", "\"lane\":\"Created\"", "\"colour\":\"0\""))
                    .anySatisfy(d -> assertThat(d).contains("\"topic\":\"b\"", "\"offset\":7", "\"preview\":\"{\\\"x\\\":1}\""));
            assertThat(session.isClosed()).isFalse();
        }
        assertThat(bus.activeSubscriptionCount()).isZero();
        assertThat(sink.closed).isTrue();
    }

    @Test
    void sendsLaneStatusOnConnectAndOnEveryChange() {
        var a = bus.subscribeTopic("a");
        try (StreamFollowSession session = open(StreamQuery.forFollow("a,b", null, null, null, null, null), a)) {
            assertThat(sink.named("lane-status")).containsExactly(
                    "{\"topic\":\"a\",\"state\":\"recording\"}", "{\"topic\":\"b\",\"state\":\"paused\"}");
            session.onTopicConfig(new TopicConfigChanged("a", "paused"));
            session.onTopicConfig(new TopicConfigChanged("a", "paused"));      // no change: nothing sent
            session.onTopicConfig(new TopicConfigChanged("other", "deleted")); // not ours
            session.onTopicConfig(new TopicConfigChanged("b", "deleted"));
            assertThat(sink.named("lane-status")).containsExactly(
                    "{\"topic\":\"a\",\"state\":\"recording\"}", "{\"topic\":\"b\",\"state\":\"paused\"}",
                    "{\"topic\":\"a\",\"state\":\"paused\"}", "{\"topic\":\"b\",\"state\":\"removed\"}");
        }
    }

    @Test
    void reportsCatalogFailuresOnceAndRecovers() {
        var a = bus.subscribeTopic("a");
        try (StreamFollowSession session = open(StreamQuery.forFollow("a,b", null, null, null, null, null), a)) {
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(sink.lines).contains(":heartbeat"));
            probeFailure.set(new com.joxette.api.error.UpstreamUnavailableException("Database unavailable: boom"));
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(sink.named("unavailable")).hasSize(1));
            await().pollDelay(Duration.ofMillis(350)).atMost(Duration.ofSeconds(5))
                    .untilAsserted(() -> assertThat(sink.named("unavailable")).hasSize(1));   // once per outage
            assertThat(sink.named("unavailable").get(0)).contains("boom");

            probeStates.put("a", LaneStatus.State.REMOVED);
            probeFailure.set(null);
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                assertThat(sink.named("available")).containsExactly("{}");
                assertThat(sink.named("lane-status")).contains("{\"topic\":\"a\",\"state\":\"removed\"}");
            });
        }
    }

    @Test
    void aFailingClientClosesTheSessionAndItsSubscriptions() {
        var a = bus.subscribeTopic("a");
        StreamFollowSession session = open(StreamQuery.forFollow("a", null, null, null, null, null), a);
        AtomicBoolean hookRan = new AtomicBoolean();
        session.addCloseHook(() -> hookRan.set(true));
        sink.failing = true;
        a.queue().offer(record("a", 0, 1, null, "{}"));
        await().atMost(Duration.ofSeconds(5)).until(session::isClosed);
        assertThat(hookRan).isTrue();
        assertThat(bus.activeSubscriptionCount()).isZero();
        await().atMost(Duration.ofSeconds(5)).until(() -> tasks.getRunningTasks().isEmpty());
    }

    @Test
    void hubDispatchesToRegisteredListenersUntilUnregistered() throws Exception {
        LaneStatusHub hub = new LaneStatusHub(null, null);
        List<String> seen = new CopyOnWriteArrayList<>();
        AutoCloseable registration = hub.register(e -> seen.add(e.topic() + ":" + e.changeType()));
        hub.dispatch(new TopicConfigChanged("a", "paused"));
        registration.close();
        hub.dispatch(new TopicConfigChanged("a", "resumed"));
        assertThat(seen).containsExactly("a:paused");
    }

    @Test
    void doesNotDropOutOfOrderTimestampsAcrossPartitionsAndDropsRedeliveries() {
        var a = bus.subscribeTopic("a");
        try (StreamFollowSession session = open(StreamQuery.forFollow("a", null, null, null, null, null), a)) {
            a.queue().offer(record("a", 0, 50, null, "{}"));
            a.queue().offer(record("a", 1, 3, null, "{}"));   // older timestamp, other partition: must still arrive
            a.queue().offer(record("a", 0, 50, null, "{}"));  // redelivery
            a.queue().offer(record("a", 0, 51, null, "{}"));
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(sink.named("event")).hasSize(3));
            assertThat(sink.named("event")).noneSatisfy(d -> assertThat(d).isEmpty());
        }
    }

    @Test
    void liveHeadersUseTheRawStoredTextSoLanesMatchHistory() {
        StreamQuery lanes = StreamQuery.forFollow("a", null, null, "header:region", null, null);
        CassetteRecord eu = withHeaders(List.of(new CassetteRecord.Header("region", "eu")));
        assertThat(StreamFollowService.toEvent(eu, lanes, null).lane()).isEqualTo("eu");
        // a non-UTF-8 header is stored as standard base64 and stays that way
        CassetteRecord bin = withHeaders(List.of(new CassetteRecord.Header("region", "/+8=")));
        assertThat(StreamFollowService.toEvent(bin, lanes, null).lane()).isEqualTo("/+8=");

        StreamQuery hide = StreamQuery.forFollow("a", null, null, "header:region", null, new String[]{"hide:header:region:eu"});
        assertThat(StreamFollowService.toEvent(eu, hide, null)).isNull();
        assertThat(StreamFollowService.toEvent(bin, hide, null)).isNotNull();
    }

    private static CassetteRecord withHeaders(List<CassetteRecord.Header> headers) {
        CassetteRecord r = record("a", 0, 1, null, "{}");
        return new CassetteRecord(r.topic(), r.partition(), r.offset(), r.timestamp(), r.recordedAt(), r.key(), r.value(), headers, null);
    }

    @Test
    void liveKeysAreRawStringsUsedForLanesAndHideFilters() {
        CassetteRecord r = record("a", 0, 7, null, "{}");   // key "order-7"
        StreamEvent e = StreamFollowService.toEvent(r, StreamQuery.forFollow("a", null, null, null, null, null), null);
        assertThat(e.key()).isEqualTo("order-7");
        assertThat(StreamFollowService.toEvent(record("a", 0, 8, null, "{}"),
                StreamQuery.forFollow("a", null, null, null, null, null), null).key()).isEqualTo("a.b:c");
        assertThat(StreamFollowService.toEvent(r, StreamQuery.forFollow("a", null, null, null, null, new String[]{"hide:key:order-7"}), null)).isNull();
    }

    @Test
    void highWaterMarksResetWhenATopicIsRemovedAndComesBack() {
        var a = bus.subscribeTopic("a");
        try (StreamFollowSession session = open(StreamQuery.forFollow("a,b", null, null, null, null, null), a)) {
            a.queue().offer(record("a", 0, 50, null, "{}"));
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(sink.named("event")).hasSize(1));
            session.onTopicConfig(new TopicConfigChanged("a", "deleted"));
            session.onTopicConfig(new TopicConfigChanged("a", "created"));
            a.queue().offer(record("a", 0, 5, null, "{}"));   // offsets restarted
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(sink.named("event")).hasSize(2));
        }
    }
}
