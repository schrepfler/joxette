package com.joxette.telemetry.read;

import com.joxette.api.sse.SseEventWriter;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;

/**
 * One SSE connection carrying N series. Each series id gets its own {@link LiveSubscriber}
 * on the hub, so pollers stay shared per key; this class tags buckets with the series id,
 * folds per-key unavailable/available into connection-wide events and throttles the
 * heartbeats that every poller sends on a quiet tick. Writes are serialised: pollers of
 * different keys run on different virtual threads. The sink must not block (see
 * {@link SseEventWriter}).
 */
public final class MultiplexedStream {

    public interface Sink {
        void event(String name, String data) throws IOException;

        void comment(String text) throws IOException;

        void complete();
    }

    static final long HEARTBEAT_MIN_INTERVAL_NANOS = Duration.ofSeconds(2).toNanos();

    private final Sink sink;
    private final ObjectMapper json;
    private final LongSupplier nanoClock;
    private final Set<String> unavailable = new HashSet<>();   // guarded by this
    private long lastWriteNanos;                                // guarded by this

    public MultiplexedStream(Sink sink, ObjectMapper json, LongSupplier nanoClock) {
        this.sink = sink;
        this.json = json;
        this.nanoClock = nanoClock;
        this.lastWriteNanos = nanoClock.getAsLong();
    }

    public LiveSubscriber subscriberFor(String seriesId) {
        return new LiveSubscriber() {
            @Override
            public void send(LiveEvent event) throws IOException {
                onEvent(seriesId, event);
            }

            @Override
            public void close() {
                sink.complete();
            }
        };
    }

    /** Subscribes every key; closing the result unsubscribes all of them (client disconnect). */
    public LiveSubscription subscribeAll(TelemetryLiveHub hub, Map<String, LiveKey.Series> keys) {
        List<LiveSubscription> subscriptions = new ArrayList<>();
        try {
            keys.forEach((id, key) -> subscriptions.add(hub.subscribe(key, subscriberFor(id))));
        } catch (RuntimeException e) {
            subscriptions.forEach(LiveSubscription::close);
            throw e;
        }
        AtomicBoolean closed = new AtomicBoolean();
        return () -> {
            if (closed.compareAndSet(false, true)) subscriptions.forEach(LiveSubscription::close);
        };
    }

    synchronized void onEvent(String seriesId, LiveEvent event) throws IOException {
        switch (event) {
            case LiveEvent.Bucket b -> write("bucket", json.writeValueAsString(SeriesBucketEvent.of(seriesId, b.bucket())));
            case LiveEvent.Unavailable u -> {
                boolean first = unavailable.isEmpty();
                unavailable.add(seriesId);
                if (first) write("unavailable", json.writeValueAsString(Map.of("detail", u.detail() == null ? "" : u.detail())));
            }
            case LiveEvent.Available a -> {
                if (unavailable.remove(seriesId) && unavailable.isEmpty()) write("available", "{}");
            }
            case LiveEvent.Heartbeat h -> {
                long now = nanoClock.getAsLong();
                if (now - lastWriteNanos >= HEARTBEAT_MIN_INTERVAL_NANOS) {
                    sink.comment("heartbeat");
                    lastWriteNanos = now;
                }
            }
            case LiveEvent.Flow f -> throw new IllegalArgumentException("flow events belong on /flow/stream");
        }
    }

    private void write(String name, String data) throws IOException {
        sink.event(name, data);
        lastWriteNanos = nanoClock.getAsLong();
    }

    /** A sink that queues into {@code writer}; never blocks the calling poller. */
    public static Sink sse(SseEventWriter writer) {
        return new Sink() {
            @Override
            public void event(String name, String data) throws IOException {
                writer.event(name, data);
            }

            @Override
            public void comment(String text) throws IOException {
                writer.comment(text);
            }

            @Override
            public void complete() {
                writer.close();
            }
        };
    }
}
