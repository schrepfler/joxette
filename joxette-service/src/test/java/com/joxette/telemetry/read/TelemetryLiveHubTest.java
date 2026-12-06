package com.joxette.telemetry.read;

import com.joxette.api.error.UpstreamUnavailableException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class TelemetryLiveHubTest {

    static final Instant T0 = Instant.parse("2026-12-05T10:00:00Z");
    static final LiveKey.Series SERIES = new LiveKey.Series("joxette.messages.written", Map.of("topic", "orders"), 10);

    FakeQueries queries;
    ManualTickScheduler scheduler;
    MutableClock clock;
    TelemetryLiveHub hub;

    @BeforeEach
    void setUp() {
        queries = new FakeQueries();
        scheduler = new ManualTickScheduler();
        clock = new MutableClock(T0);
        hub = new TelemetryLiveHub(queries, scheduler, clock, TelemetryLiveHub.DEFAULT_TICK, TelemetryLiveHub.DEFAULT_IDLE_STOP);
        hub.start();
    }

    static Stream<LiveKey> keys() {
        return Stream.of(SERIES, LiveKey.FLOW);
    }

    @ParameterizedTest
    @MethodSource("keys")
    void subscribersOfTheSameKeyShareOnePoller(LiveKey key) {
        hub.subscribe(key, new RecordingSubscriber());
        hub.subscribe(key, new RecordingSubscriber());

        assertThat(hub.pollerCount()).isEqualTo(1);
        assertThat(scheduler.active()).isEqualTo(1);
    }

    @Test
    void distinctKeysGetDistinctPollers() {
        hub.subscribe(SERIES, new RecordingSubscriber());
        hub.subscribe(new LiveKey.Series(SERIES.name(), SERIES.tags(), 30), new RecordingSubscriber());
        hub.subscribe(LiveKey.FLOW, new RecordingSubscriber());

        assertThat(hub.pollerCount()).isEqualTo(3);
    }

    @ParameterizedTest
    @CsvSource({"29, 1", "30, 0"})
    void aPollerStopsThirtySecondsAfterItsLastSubscriberLeaves(long secondsLater, int expectedPollers) {
        LiveSubscription a = hub.subscribe(SERIES, new RecordingSubscriber());
        LiveSubscription b = hub.subscribe(SERIES, new RecordingSubscriber());
        a.close();
        b.close();

        clock.advance(Duration.ofSeconds(secondsLater));
        scheduler.tickAll();

        assertThat(hub.pollerCount()).isEqualTo(expectedPollers);
        assertThat(scheduler.active()).isEqualTo(expectedPollers);
    }

    @Test
    void resubscribingWithinTheGraceKeepsThePoller() {
        hub.subscribe(SERIES, new RecordingSubscriber()).close();
        clock.advance(Duration.ofSeconds(20));
        hub.subscribe(SERIES, new RecordingSubscriber());
        clock.advance(Duration.ofSeconds(20));
        scheduler.tickAll();

        assertThat(hub.pollerCount()).isEqualTo(1);
    }

    @Test
    void noSeriesQueryRunsWhileTheSnapshotIdIsUnchanged() {
        hub.subscribe(SERIES, new RecordingSubscriber());

        scheduler.tickAll();
        scheduler.tickAll();
        scheduler.tickAll();

        assertThat(queries.snapshotCalls.get()).isEqualTo(3);
        assertThat(queries.seriesCalls.get()).isEqualTo(1);

        queries.snapshot.incrementAndGet();
        scheduler.tickAll();
        assertThat(queries.seriesCalls.get()).isEqualTo(2);
    }

    @Test
    void onlyNewOrChangedBucketsArePushed() {
        RecordingSubscriber sub = new RecordingSubscriber();
        hub.subscribe(SERIES, sub);
        SeriesBucket b1 = bucket(0, 1.0);
        SeriesBucket b2 = bucket(10, 2.0);
        queries.tail = List.of(b1, b2);
        scheduler.tickAll();
        assertThat(sub.buckets()).containsExactly(b1, b2);

        SeriesBucket b2Changed = bucket(10, 3.0);
        queries.tail = List.of(b1, b2Changed);
        queries.snapshot.incrementAndGet();
        scheduler.tickAll();
        assertThat(sub.buckets()).containsExactly(b1, b2, b2Changed);

        SeriesBucket b3 = bucket(20, 0.5);
        queries.tail = List.of(b2Changed, b3);
        queries.snapshot.incrementAndGet();
        scheduler.tickAll();
        assertThat(sub.buckets()).containsExactly(b1, b2, b2Changed, b3);
    }

    @Test
    void unavailableIsSentOnceAndAvailableOnRecovery() {
        RecordingSubscriber sub = new RecordingSubscriber();
        hub.subscribe(SERIES, sub);
        queries.tail = List.of(bucket(0, 1.0));
        scheduler.tickAll();

        queries.failure = new UpstreamUnavailableException("Telemetry unavailable: connection refused");
        scheduler.tickAll();
        scheduler.tickAll();
        assertThat(sub.ofType(LiveEvent.Unavailable.class)).singleElement()
                .satisfies(u -> assertThat(u.detail()).contains("connection refused"));

        queries.failure = null;
        scheduler.tickAll();
        assertThat(sub.ofType(LiveEvent.Available.class)).hasSize(1);
        assertThat(queries.seriesCalls.get()).isEqualTo(2);  // re-queried after recovery although the snapshot id is unchanged
    }

    @Test
    void aLateSubscriberGetsTheLastStateImmediately() {
        hub.subscribe(LiveKey.FLOW, new RecordingSubscriber());
        scheduler.tickAll();

        RecordingSubscriber late = new RecordingSubscriber();
        hub.subscribe(LiveKey.FLOW, late);

        assertThat(late.ofType(LiveEvent.Flow.class)).singleElement()
                .satisfies(f -> assertThat(f.graph()).isEqualTo(queries.flow));
    }

    @Test
    void aFlowGraphIsPushedOnlyWhenItsContentChanges() {
        RecordingSubscriber sub = new RecordingSubscriber();
        hub.subscribe(LiveKey.FLOW, sub);
        scheduler.tickAll();
        queries.snapshot.incrementAndGet();
        queries.flow = new FlowGraph(T0.plusSeconds(5), T0.plusSeconds(65), queries.flow.nodes(), queries.flow.edges());
        scheduler.tickAll();

        assertThat(sub.ofType(LiveEvent.Flow.class)).hasSize(1);
    }

    @Test
    void aFailingSubscriberIsDroppedAndOthersStillReceive() {
        RecordingSubscriber broken = new RecordingSubscriber();
        broken.fail = true;
        RecordingSubscriber healthy = new RecordingSubscriber();
        hub.subscribe(SERIES, broken);
        hub.subscribe(SERIES, healthy);
        queries.tail = List.of(bucket(0, 1.0));

        scheduler.tickAll();
        clock.advance(Duration.ofSeconds(31));
        scheduler.tickAll();

        assertThat(healthy.buckets()).hasSize(1);
        assertThat(hub.pollerCount()).isEqualTo(1);  // healthy subscriber keeps it alive
    }

    @Test
    void aQuietTickSendsAHeartbeat() {
        RecordingSubscriber sub = new RecordingSubscriber();
        hub.subscribe(SERIES, sub);
        scheduler.tickAll();   // first tick: snapshot new, tail empty → nothing to push
        scheduler.tickAll();

        assertThat(sub.events).allSatisfy(e -> assertThat(e).isInstanceOf(LiveEvent.Heartbeat.class)).hasSize(2);
    }

    @ParameterizedTest
    @ValueSource(strings = {"upstream", "runtime"})
    void aFailingSeriesQueryDoesNotFlapAvailability(String kind) {
        RecordingSubscriber sub = new RecordingSubscriber();
        hub.subscribe(SERIES, sub);
        queries.tail = List.of(bucket(0, 1.0));
        scheduler.tickAll();

        queries.seriesFailure = kind.equals("upstream")
                ? new UpstreamUnavailableException("Telemetry unavailable: boom")
                : new IllegalStateException("kaboom");
        queries.snapshot.incrementAndGet();
        scheduler.tickAll();
        scheduler.tickAll();
        scheduler.tickAll();

        assertThat(sub.ofType(LiveEvent.Unavailable.class)).hasSize(1);
        assertThat(sub.ofType(LiveEvent.Available.class)).isEmpty();

        queries.seriesFailure = null;
        scheduler.tickAll();
        scheduler.tickAll();

        assertThat(sub.ofType(LiveEvent.Unavailable.class)).hasSize(1);
        assertThat(sub.ofType(LiveEvent.Available.class)).hasSize(1);
    }

    @ParameterizedTest
    @ValueSource(strings = {"snapshot", "series"})
    void aQueuedTimeoutSkipsTheTickWithoutReportingAnOutage(String where) {
        RecordingSubscriber sub = new RecordingSubscriber();
        hub.subscribe(SERIES, sub);
        queries.tail = List.of(bucket(0, 1.0));
        scheduler.tickAll();

        UpstreamUnavailableException queued = new TelemetryQueuedTimeoutException("query timed out after 5000 ms (queued)", null);
        if (where.equals("snapshot")) queries.failure = queued; else queries.seriesFailure = queued;
        queries.snapshot.incrementAndGet();
        scheduler.tickAll();
        scheduler.tickAll();

        assertThat(sub.ofType(LiveEvent.Unavailable.class)).isEmpty();
        assertThat(sub.ofType(LiveEvent.Available.class)).isEmpty();

        queries.failure = null;
        queries.seriesFailure = null;
        scheduler.tickAll();

        // the changed snapshot was not consumed by the skipped ticks, so the series is re-read
        assertThat(sub.ofType(LiveEvent.Unavailable.class)).isEmpty();
        assertThat(sub.ofType(LiveEvent.Available.class)).isEmpty();
        assertThat(queries.seriesCalls.get()).isGreaterThanOrEqualTo(2);
    }

    @Test
    void consecutiveQueuedSkipsBecomeOneOutageAndSuccessRecovers() {
        RecordingSubscriber sub = new RecordingSubscriber();
        hub.subscribe(SERIES, sub);
        queries.tail = List.of(bucket(0, 1.0));
        scheduler.tickAll();

        queries.failure = new TelemetryQueuedTimeoutException("query timed out after 5000 ms (queued)", null);
        for (int i = 1; i < TelemetryLiveHub.MAX_CONSECUTIVE_QUEUED_SKIPS; i++) {
            scheduler.tickAll();
            assertThat(sub.ofType(LiveEvent.Unavailable.class)).isEmpty();
        }
        scheduler.tickAll();   // the third in a row
        scheduler.tickAll();   // a fourth: still one outage
        assertThat(sub.ofType(LiveEvent.Unavailable.class)).hasSize(1);
        assertThat(sub.ofType(LiveEvent.Available.class)).isEmpty();

        queries.failure = null;
        scheduler.tickAll();
        assertThat(sub.ofType(LiveEvent.Unavailable.class)).hasSize(1);
        assertThat(sub.ofType(LiveEvent.Available.class)).hasSize(1);
    }

    @Test
    void aSuccessfulTickResetsTheQueuedSkipStreak() {
        RecordingSubscriber sub = new RecordingSubscriber();
        hub.subscribe(SERIES, sub);
        queries.tail = List.of(bucket(0, 1.0));
        scheduler.tickAll();

        for (int round = 0; round < 3; round++) {
            queries.failure = new TelemetryQueuedTimeoutException("queued", null);
            scheduler.tickAll();
            scheduler.tickAll();
            queries.failure = null;
            scheduler.tickAll();
        }
        assertThat(sub.ofType(LiveEvent.Unavailable.class)).isEmpty();
    }

    @Test
    void noQueriesRunDuringTheIdleGraceAndASubscribeReusesThePoller() {
        LiveSubscription first = hub.subscribe(SERIES, new RecordingSubscriber());
        scheduler.tickAll();
        first.close();

        clock.advance(Duration.ofSeconds(1));
        scheduler.tickAll();
        int snapshots = queries.snapshotCalls.get();
        int series = queries.seriesCalls.get();
        clock.advance(Duration.ofSeconds(28));
        scheduler.tickAll();
        assertThat(queries.snapshotCalls.get()).isEqualTo(snapshots);
        assertThat(queries.seriesCalls.get()).isEqualTo(series);

        hub.subscribe(SERIES, new RecordingSubscriber());
        assertThat(hub.pollerCount()).isEqualTo(1);
        assertThat(scheduler.scheduled.get()).isEqualTo(1);
    }

    @Test
    void aBlockedSubscriberDoesNotDelaySubscribeOrReplay() {
        queries.tail = List.of(bucket(0, 1.0));
        BlockingSubscriber blocked = new BlockingSubscriber();
        hub.subscribe(SERIES, blocked);
        CompletableFuture<Void> tick = CompletableFuture.runAsync(scheduler::tickAll);
        await().atMost(Duration.ofSeconds(5)).until(() -> blocked.entered.getCount() == 0);

        RecordingSubscriber late = new RecordingSubscriber();
        CompletableFuture<LiveSubscription> subscribed = CompletableFuture.supplyAsync(() -> hub.subscribe(SERIES, late));
        try {
            await().atMost(Duration.ofSeconds(5)).until(subscribed::isDone);
            assertThat(late.buckets()).containsExactly(bucket(0, 1.0));
            assertThat(tick).isNotDone();
        } finally {
            blocked.release.countDown();
        }
        await().atMost(Duration.ofSeconds(5)).until(tick::isDone);
        assertThat(late.buckets()).containsExactly(bucket(0, 1.0));  // no duplicate from the tick that was in flight
    }

    @Test
    void aLateSubscriberGetsReplayThenLaterEventsWithoutDuplicate() {
        RecordingSubscriber first = new RecordingSubscriber();
        hub.subscribe(SERIES, first);
        queries.tail = List.of(bucket(0, 1.0));
        scheduler.tickAll();

        RecordingSubscriber late = new RecordingSubscriber();
        hub.subscribe(SERIES, late);
        queries.tail = List.of(bucket(0, 1.0), bucket(10, 2.0));
        queries.snapshot.incrementAndGet();
        scheduler.tickAll();

        assertThat(late.buckets()).containsExactly(bucket(0, 1.0), bucket(10, 2.0));
    }

    @Test
    void stopClosesSubscribersAndCancelsPollers() {
        RecordingSubscriber sub = new RecordingSubscriber();
        hub.subscribe(SERIES, sub);

        hub.stop();

        assertThat(sub.closed).isTrue();
        assertThat(hub.pollerCount()).isZero();
        assertThat(scheduler.active()).isZero();
    }

    // ---- fakes ----

    static SeriesBucket bucket(long offsetSeconds, double value) {
        return new SeriesBucket(T0.plusSeconds(offsetSeconds), value, null, null);
    }

    static final class FakeQueries implements LiveQueries {
        final AtomicLong snapshot = new AtomicLong(1);
        final AtomicInteger snapshotCalls = new AtomicInteger();
        final AtomicInteger seriesCalls = new AtomicInteger();
        volatile List<SeriesBucket> tail = List.of();
        volatile FlowGraph flow = new FlowGraph(T0, T0.plusSeconds(60),
                List.of(new FlowNode("instance:h:1", "instance", "h:1"), new FlowNode("topic:orders", "topic", "orders")),
                List.of(new FlowEdge("instance:h:1->topic:orders", "instance:h:1", "topic:orders", 5.0)));
        volatile RuntimeException failure;
        volatile RuntimeException seriesFailure;

        @Override public long snapshotId() {
            snapshotCalls.incrementAndGet();
            if (failure != null) throw failure;
            return snapshot.get();
        }

        @Override public List<SeriesBucket> seriesTail(LiveKey.Series key, Instant now) {
            seriesCalls.incrementAndGet();
            if (seriesFailure != null) throw seriesFailure;
            return tail;
        }

        @Override public FlowGraph flow(Instant from, Instant to) {
            return flow;
        }
    }

    static final class ManualTickScheduler implements TickScheduler {
        private final Map<Integer, Runnable> ticks = new ConcurrentHashMap<>();
        private final AtomicInteger seq = new AtomicInteger();
        final AtomicInteger scheduled = new AtomicInteger();

        @Override public Handle schedule(String name, Duration period, Runnable tick) {
            int id = seq.incrementAndGet();
            scheduled.incrementAndGet();
            ticks.put(id, tick);
            return () -> ticks.remove(id);
        }

        void tickAll() {
            List.copyOf(ticks.values()).forEach(Runnable::run);
        }

        int active() {
            return ticks.size();
        }
    }

    static final class MutableClock extends Clock {
        private volatile Instant now;

        MutableClock(Instant now) { this.now = now; }

        void advance(Duration d) { now = now.plus(d); }

        @Override public ZoneId getZone() { return ZoneOffset.UTC; }

        @Override public Clock withZone(ZoneId zone) { return this; }

        @Override public Instant instant() { return now; }
    }

    static final class BlockingSubscriber implements LiveSubscriber {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);

        @Override public void send(LiveEvent event) throws IOException {
            entered.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException(e);
            }
        }

        @Override public void close() { release.countDown(); }
    }

    static final class RecordingSubscriber implements LiveSubscriber {
        final List<LiveEvent> events = new CopyOnWriteArrayList<>();
        volatile boolean fail;
        volatile boolean closed;

        @Override public void send(LiveEvent event) throws IOException {
            if (fail) throw new IOException("client gone");
            events.add(event);
        }

        @Override public void close() { closed = true; }

        List<SeriesBucket> buckets() {
            return ofType(LiveEvent.Bucket.class).stream().map(LiveEvent.Bucket::bucket).toList();
        }

        <T extends LiveEvent> List<T> ofType(Class<T> type) {
            return events.stream().filter(type::isInstance).map(type::cast).toList();
        }
    }
}
