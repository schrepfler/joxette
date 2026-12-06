package com.joxette.telemetry.read;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

class MultiplexedStreamTest {

    static final Instant T0 = Instant.parse("2026-12-05T10:00:00Z");
    static final JsonMapper JSON = JsonMapper.builder().build();

    RecordingSink sink;
    AtomicLong nanos;
    MultiplexedStream stream;

    @BeforeEach
    void setUp() {
        sink = new RecordingSink();
        nanos = new AtomicLong();
        stream = new MultiplexedStream(sink, JSON, nanos::get);
    }

    @Test
    void bucketsCarryTheSeriesIdExactlyAsSent() throws Exception {
        stream.subscriberFor("joxette.messages.written|topic=orders|10")
                .send(new LiveEvent.Bucket(new SeriesBucket(T0, 1.5, null, null)));

        assertThat(sink.names()).containsExactly("bucket");
        JsonNode data = JSON.readTree(sink.data.getFirst());
        assertThat(data.get("series").asText()).isEqualTo("joxette.messages.written|topic=orders|10");
        assertThat(data.get("t").asText()).isEqualTo("2026-12-05T10:00:00Z");
        assertThat(data.get("value").asDouble()).isEqualTo(1.5);
        assertThat(data.get("min").isNull()).isTrue();
    }

    @Test
    void unavailableIsConnectionWideAndAvailableWaitsForEveryKey() throws Exception {
        LiveSubscriber a = stream.subscriberFor("a||10");
        LiveSubscriber b = stream.subscriberFor("b||10");

        a.send(new LiveEvent.Unavailable("Telemetry unavailable: down"));
        b.send(new LiveEvent.Unavailable("Telemetry unavailable: down"));
        a.send(LiveEvent.AVAILABLE);
        assertThat(sink.names()).containsExactly("unavailable");

        b.send(LiveEvent.AVAILABLE);
        assertThat(sink.names()).containsExactly("unavailable", "available");
        assertThat(JSON.readTree(sink.data.getFirst()).get("detail").asText()).isEqualTo("Telemetry unavailable: down");
    }

    @Test
    void heartbeatsAreThrottledAcrossKeys() throws Exception {
        LiveSubscriber a = stream.subscriberFor("a||10");
        LiveSubscriber b = stream.subscriberFor("b||10");

        a.send(LiveEvent.HEARTBEAT);                       // nothing written for 0 s: no comment yet
        nanos.addAndGet(Duration.ofSeconds(2).toNanos());
        a.send(LiveEvent.HEARTBEAT);
        b.send(LiveEvent.HEARTBEAT);                       // same tick, another key: throttled

        assertThat(sink.comments).containsExactly("heartbeat");
    }

    @Test
    void subscribeAllUsesOneHubKeyPerSeriesAndClosingReleasesThemAll() {
        var queries = new TelemetryLiveHubTest.FakeQueries();
        var scheduler = new TelemetryLiveHubTest.ManualTickScheduler();
        var clock = new TelemetryLiveHubTest.MutableClock(T0);
        TelemetryLiveHub hub = new TelemetryLiveHub(queries, scheduler, clock,
                TelemetryLiveHub.DEFAULT_TICK, TelemetryLiveHub.DEFAULT_IDLE_STOP);
        hub.start();
        Map<String, LiveKey.Series> keys = SeriesStreamRequest.parse(
                new String[] {"joxette.messages.written|topic=orders|10", "joxette.consumer.lag||30"});

        LiveSubscription all = stream.subscribeAll(hub, keys);
        assertThat(hub.pollerCount()).isEqualTo(2);

        queries.tail = List.of(new SeriesBucket(T0, 2.0, null, null));
        scheduler.tickAll();
        assertThat(sink.data).hasSize(2)
                .anySatisfy(d -> assertThat(d).contains("\"series\":\"joxette.consumer.lag||30\""))
                .anySatisfy(d -> assertThat(d).contains("\"series\":\"joxette.messages.written|topic=orders|10\""));

        all.close();
        clock.advance(Duration.ofSeconds(30));
        scheduler.tickAll();
        assertThat(hub.pollerCount()).isZero();
    }

    static final class RecordingSink implements MultiplexedStream.Sink {
        final List<String> events = new ArrayList<>();
        final List<String> data = new ArrayList<>();
        final List<String> comments = new ArrayList<>();
        boolean completed;

        @Override public void event(String name, String d) { events.add(name); data.add(d); }

        @Override public void comment(String text) { comments.add(text); }

        @Override public void complete() { completed = true; }

        List<String> names() { return events; }
    }
}
