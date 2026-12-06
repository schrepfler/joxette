package com.joxette.telemetry.read;

import com.joxette.api.error.UpstreamUnavailableException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/**
 * One poller per distinct {@link LiveKey}, shared by every subscriber of that key on this node.
 *
 * <p>Each tick (every 5 s, matching the lake's seal window) reads the lake's snapshot id and
 * queries only when it changed: the trailing two buckets for a series, the last minute for
 * the flow map. Only new or changed buckets (or a changed graph) are pushed. A failure sends
 * {@code unavailable} once; the first successful tick after it sends {@code available} and
 * re-queries. A quiet tick sends a heartbeat so dead clients are detected. A poller stops
 * {@code idleStop} (30 s) after its last subscriber leaves, and runs no queries meanwhile.
 *
 * <p>Pollers run on virtual threads from {@link TickScheduler}; queries go through
 * {@link LiveQueries}, never the recording catalog connection.
 */
public class TelemetryLiveHub implements SmartLifecycle {

    public static final Duration DEFAULT_TICK = Duration.ofSeconds(5);
    public static final Duration DEFAULT_IDLE_STOP = Duration.ofSeconds(30);
    public static final Duration FLOW_WINDOW = Duration.ofMinutes(1);
    /** Same phase as BackgroundTaskRegistry: streams end before Tomcat's graceful drain. */
    static final int PHASE = Integer.MAX_VALUE - 512;

    private static final Logger log = LoggerFactory.getLogger(TelemetryLiveHub.class);

    private final LiveQueries queries;
    private final TickScheduler scheduler;
    private final Clock clock;
    private final Duration tick;
    private final Duration idleStop;
    private final ConcurrentHashMap<LiveKey, Poller> pollers = new ConcurrentHashMap<>();
    private volatile boolean accepting = true;
    private volatile boolean running;

    public TelemetryLiveHub(LiveQueries queries, TickScheduler scheduler, Clock clock, Duration tick, Duration idleStop) {
        this.queries = queries;
        this.scheduler = scheduler;
        this.clock = clock;
        this.tick = tick;
        this.idleStop = idleStop;
    }

    public LiveSubscription subscribe(LiveKey key, LiveSubscriber subscriber) {
        if (!accepting) throw new UpstreamUnavailableException("Telemetry live streams are shutting down");
        Poller[] created = new Poller[1];
        Poller poller = pollers.compute(key, (k, existing) -> {
            Poller p = existing != null ? existing : (created[0] = new Poller(k));
            p.add(subscriber);
            return p;
        });
        if (created[0] != null) created[0].start();
        poller.replayTo(subscriber);
        return () -> poller.remove(subscriber);
    }

    public int pollerCount() {
        return pollers.size();
    }

    @Override
    public void start() {
        accepting = true;
        running = true;
    }

    @Override
    public void stop() {
        accepting = false;
        running = false;
        List<Poller> all = List.copyOf(pollers.values());
        pollers.clear();
        all.forEach(Poller::shutdown);
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return PHASE;
    }

    private final class Poller {
        private final LiveKey key;
        private final Set<LiveSubscriber> subscribers = ConcurrentHashMap.newKeySet();
        private volatile Instant emptySince;
        private volatile TickScheduler.Handle handle;
        // guarded by this
        private Long lastSnapshot;
        private boolean unavailable;
        private String unavailableDetail;
        private final Map<Instant, SeriesBucket> lastBuckets = new TreeMap<>();
        private FlowGraph lastFlow;

        Poller(LiveKey key) {
            this.key = key;
        }

        void start() {
            handle = scheduler.schedule("telemetry-live-" + key.label(), tick, this::tickSafely);
        }

        void add(LiveSubscriber s) {
            subscribers.add(s);
            emptySince = null;
        }

        void remove(LiveSubscriber s) {
            if (subscribers.remove(s) && subscribers.isEmpty()) emptySince = clock.instant();
        }

        boolean idleExpired(Instant now) {
            Instant since = emptySince;
            return subscribers.isEmpty() && since != null && !now.isBefore(since.plus(idleStop));
        }

        void tickSafely() {
            try {
                tick();
            } catch (RuntimeException e) {
                log.warn("Telemetry live poller {} failed: {}", key.label(), e.toString());
            }
        }

        private void tick() {
            Instant now = clock.instant();
            boolean[] removed = {false};
            pollers.computeIfPresent(key, (k, p) -> {
                if (p == this && idleExpired(now)) {
                    removed[0] = true;
                    return null;
                }
                return p;
            });
            if (removed[0]) {
                cancel();
                return;
            }
            if (subscribers.isEmpty()) return;
            poll(now);
        }

        private synchronized void poll(Instant now) {
            List<LiveEvent> events = new ArrayList<>();
            try {
                long snapshot = queries.snapshotId();
                boolean recovered = unavailable;
                if (recovered) {
                    unavailable = false;
                    unavailableDetail = null;
                    events.add(LiveEvent.AVAILABLE);
                }
                if (recovered || lastSnapshot == null || lastSnapshot != snapshot) {
                    collectChanges(now, events);
                    lastSnapshot = snapshot;
                }
            } catch (UpstreamUnavailableException e) {
                lastSnapshot = null;
                if (!unavailable) {
                    unavailable = true;
                    unavailableDetail = e.detail();
                    events.add(new LiveEvent.Unavailable(e.detail()));
                }
            }
            deliver(events.isEmpty() ? List.of(LiveEvent.HEARTBEAT) : events);
        }

        private void collectChanges(Instant now, List<LiveEvent> events) {
            switch (key) {
                case LiveKey.Series series -> {
                    List<SeriesBucket> tail = queries.seriesTail(series, now);
                    for (SeriesBucket b : tail) {
                        if (!b.equals(lastBuckets.get(b.t()))) events.add(new LiveEvent.Bucket(b));
                    }
                    lastBuckets.clear();
                    tail.forEach(b -> lastBuckets.put(b.t(), b));
                }
                case LiveKey.Flow flow -> {
                    FlowGraph graph = queries.flow(now.minus(FLOW_WINDOW), now);
                    if (!graph.sameContent(lastFlow)) events.add(new LiveEvent.Flow(graph));
                    lastFlow = graph;
                }
            }
        }

        synchronized void replayTo(LiveSubscriber s) {
            List<LiveEvent> events = new ArrayList<>();
            if (unavailable) {
                events.add(new LiveEvent.Unavailable(unavailableDetail));
            } else if (key instanceof LiveKey.Series) {
                lastBuckets.values().forEach(b -> events.add(new LiveEvent.Bucket(b)));
            } else if (lastFlow != null) {
                events.add(new LiveEvent.Flow(lastFlow));
            }
            for (LiveEvent e : events) {
                if (!send(s, e)) return;
            }
        }

        private void deliver(List<LiveEvent> events) {
            for (LiveSubscriber s : subscribers) {
                for (LiveEvent e : events) {
                    if (!send(s, e)) break;
                }
            }
        }

        private boolean send(LiveSubscriber s, LiveEvent e) {
            try {
                s.send(e);
                return true;
            } catch (IOException | RuntimeException ex) {
                remove(s);
                return false;
            }
        }

        private void cancel() {
            TickScheduler.Handle h = handle;
            if (h != null) h.cancel();
        }

        void shutdown() {
            cancel();
            for (LiveSubscriber s : subscribers) {
                try {
                    s.close();
                } catch (RuntimeException ignored) {
                    // client already gone
                }
            }
            subscribers.clear();
        }
    }
}
