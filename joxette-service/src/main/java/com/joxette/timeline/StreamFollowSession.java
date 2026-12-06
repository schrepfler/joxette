package com.joxette.timeline;

import com.joxette.api.sse.SseEventWriter;
import com.joxette.config.events.TopicConfigChanged;
import com.joxette.lifecycle.BackgroundTaskRegistry;
import com.joxette.replay.FollowSubscription;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * One {@code /timeline/follow} connection. Each feed (one per topic, or one entity) gets a
 * virtual thread that awaits records on its own {@link FollowSubscription} cursor, maps them
 * and writes {@code event}. A probe thread sends heartbeats, reads the recorder states through
 * the catalog every heartbeat, and turns failures into one {@code unavailable} per outage and
 * {@code available} on recovery. Any write failure, or a subscription overflow, closes the
 * whole connection; the client reconnects and fills the gap with {@code GET /timeline/events}.
 */
public final class StreamFollowSession implements AutoCloseable {

    /** Where the session writes; never blocks. */
    public interface Sink {
        void event(String name, String data) throws IOException;
        void comment(String text) throws IOException;
        void close();

        static Sink sse(SseEventWriter writer) {
            return new Sink() {
                @Override public void event(String name, String data) throws IOException { writer.event(name, data); }
                @Override public void comment(String text) throws IOException { writer.comment(text); }
                @Override public void close() { writer.close(); }
            };
        }
    }

    /** A follow subscription and how its records become events (null = hidden by a filter). */
    public record Feed<R>(FollowSubscription<R, ?> follow, Function<R, StreamEvent> mapper) {}

    private static final Duration POLL = Duration.ofMillis(500);

    private final Sink sink;
    private final ObjectMapper json;
    private final List<Feed<?>> feeds;
    private final List<String> laneTopics;
    private final Supplier<Map<String, LaneStatus.State>> probe;
    private final Duration heartbeat;
    private final BackgroundTaskRegistry tasks;
    private final Map<String, LaneStatus.State> states = new ConcurrentHashMap<>();
    private final List<Runnable> closeHooks = new CopyOnWriteArrayList<>();
    private final List<BackgroundTaskRegistry.TaskHandle> handles = new CopyOnWriteArrayList<>();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final CountDownLatch closedLatch = new CountDownLatch(1);
    private final Map<String, Long> highWater = new ConcurrentHashMap<>();
    private volatile boolean unavailable;

    public StreamFollowSession(Sink sink, ObjectMapper json, List<Feed<?>> feeds, List<String> laneTopics,
                               Supplier<Map<String, LaneStatus.State>> probe, Duration heartbeat,
                               BackgroundTaskRegistry tasks) {
        this.sink = sink;
        this.json = json;
        this.feeds = List.copyOf(feeds);
        this.laneTopics = List.copyOf(laneTopics);
        this.probe = probe;
        this.heartbeat = heartbeat;
        this.tasks = tasks;
    }

    public void start(Map<String, LaneStatus.State> initial) {
        for (String topic : laneTopics) {
            LaneStatus.State state = initial.getOrDefault(topic, LaneStatus.State.RECORDING);
            states.put(topic, state);
            send("lane-status", new LaneStatus(topic, state));
        }
        for (Feed<?> feed : feeds) handles.add(tasks.submit("stream-follow-feed", () -> runFeed(feed)));
        handles.add(tasks.submit("stream-follow-probe", this::runProbe));
    }

    public void onTopicConfig(TopicConfigChanged e) {
        if (!states.containsKey(e.topic())) return;
        LaneStatus.State next = switch (e.changeType()) {
            case "paused" -> LaneStatus.State.PAUSED;
            case "resumed", "created" -> LaneStatus.State.RECORDING;
            case "deleted" -> LaneStatus.State.REMOVED;
            default -> null;
        };
        if (next != null) transition(e.topic(), next);
    }

    public void addCloseHook(Runnable hook) {
        closeHooks.add(hook);
        // if close() runs between add and the closed check, the hook may run twice; hooks are idempotent
        if (closed.get()) hook.run();
    }

    public boolean isClosed() {
        return closed.get();
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        closedLatch.countDown();
        for (Feed<?> feed : feeds) feed.follow().close();
        sink.close();
        for (Runnable hook : closeHooks) {
            try {
                hook.run();
            } catch (RuntimeException ignored) {
                // best effort
            }
        }
        for (BackgroundTaskRegistry.TaskHandle h : handles) {
            if (h.thread() != Thread.currentThread()) h.cancel();
        }
    }

    private <R> void runFeed(Feed<R> feed) {
        try {
            while (!closed.get()) {
                if (feed.follow().isOverflowed()) {
                    sendRaw("unavailable", "{\"detail\":\"follow buffer overflowed; reconnect and refill\"}");
                    close();
                    return;
                }
                R next = feed.follow().pollAny(POLL);
                if (next == null) continue;
                StreamEvent event = feed.mapper().apply(next);
                if (event != null && !duplicate(event)) send("event", event);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            close();   // node shutdown: release the subscription
        } catch (RuntimeException e) {
            close();
        }
    }

    /** Kafka offsets grow per partition, so anything at or below the high-water mark is a redelivery. */
    private boolean duplicate(StreamEvent e) {
        String key = e.topic() + '\u0000' + e.partition();
        boolean[] dup = {false};
        highWater.merge(key, e.offset(), (old, now) -> {
            if (now <= old) {
                dup[0] = true;
                return old;
            }
            return now;
        });
        return dup[0];
    }

    private void runProbe() {
        try {
            while (!closedLatch.await(heartbeat.toMillis(), TimeUnit.MILLISECONDS)) {
                comment("heartbeat");
                Map<String, LaneStatus.State> now;
                try {
                    now = probe.get();
                } catch (RuntimeException e) {
                    if (!unavailable) {
                        unavailable = true;
                        send("unavailable", Map.of("detail", e.getMessage() == null ? "catalog read failed" : e.getMessage()));
                    }
                    continue;
                }
                if (unavailable) {
                    unavailable = false;
                    sendRaw("available", "{}");
                }
                for (String topic : new ArrayList<>(laneTopics)) {
                    LaneStatus.State s = now.get(topic);
                    if (s != null) transition(topic, s);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            close();
        }
    }

    /**
     * Records the new state and announces a change. The put and the send are not atomic: two threads
     * (probe and config listener) may briefly announce states out of order; the next probe tick
     * converges on the catalog's truth.
     * A topic that is removed keeps its feed (and its subscription slot) open until the session ends,
     * so a topic re-created under the same name is followed again without a reconnect.
     */
    private void transition(String topic, LaneStatus.State next) {
        LaneStatus.State previous = states.put(topic, next);
        if (previous != next) {
            if (next == LaneStatus.State.REMOVED || previous == LaneStatus.State.REMOVED) {
                // offsets restart after a topic is re-created: forget the old high-water marks
                highWater.keySet().removeIf(k -> k.startsWith(topic + '\u0000'));
            }
            send("lane-status", new LaneStatus(topic, next));
        }
    }

    private void send(String name, Object payload) {
        sendRaw(name, json.writeValueAsString(payload));
    }

    private void sendRaw(String name, String data) {
        if (closed.get()) return;
        try {
            sink.event(name, data);
        } catch (IOException e) {
            close();
        }
    }

    private void comment(String text) {
        if (closed.get()) return;
        try {
            sink.comment(text);
        } catch (IOException e) {
            close();
        }
    }
}
