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
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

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
    /** Consecutive queued-timeout ticks (15 s at the 5 s tick) after which a poller reports an outage. */
    static final int MAX_CONSECUTIVE_QUEUED_SKIPS = 3;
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
        if (!accepting) throw UpstreamUnavailableException.telemetry("live streams are shutting down", null);
        Poller[] created = new Poller[1];
        Attachment[] attached = new Attachment[1];
        Poller poller = pollers.compute(key, (k, existing) -> {
            Poller p = existing != null ? existing : (created[0] = new Poller(k));
            attached[0] = p.attach(subscriber);
            return p;
        });
        Attachment attachment = attached[0];
        try {
            if (created[0] != null) created[0].start();
            if (!accepting) throw UpstreamUnavailableException.telemetry("live streams are shutting down", null);
            poller.sendReplay(attachment);
        } catch (RuntimeException e) {
            poller.remove(subscriber);
            if (created[0] != null) {
                pollers.remove(key, poller);
                // shutdown (not just cancel): close any other subscriber that attached to this
                // poller meanwhile, or it would hang on a ticker-less poller nobody can reach.
                poller.shutdown();
            }
            if (e instanceof UpstreamUnavailableException u) throw u;
            throw UpstreamUnavailableException.telemetry("live stream could not start", e);
        } finally {
            attachment.entry().lock.unlock();
        }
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

    /** A subscriber plus the lock that keeps its replay and later events in order. */
    private static final class Entry {
        final LiveSubscriber subscriber;
        final ReentrantLock lock = new ReentrantLock();

        Entry(LiveSubscriber subscriber) {
            this.subscriber = subscriber;
        }
    }

    /** The new entry (its lock is held by the caller) and the state to replay to it. */
    private record Attachment(Entry entry, List<LiveEvent> replay) {}

    private final class Poller {
        private final LiveKey key;
        private final Map<LiveSubscriber, Entry> entries = new ConcurrentHashMap<>();
        private volatile Instant emptySince;
        private volatile TickScheduler.Handle handle;
        // guarded by this; written only under the monitor, queries read them from the tick thread only
        private Long lastSnapshot;
        private boolean unavailable;
        private String unavailableDetail;
        private boolean failureLogged;
        private int queuedSkips;   // only the tick thread touches it
        private final Map<Instant, SeriesBucket> lastBuckets = new TreeMap<>();
        private FlowGraph lastFlow;

        Poller(LiveKey key) {
            this.key = key;
        }

        void start() {
            handle = scheduler.schedule("telemetry-live-" + key.label(), tick, this::tickSafely);
        }

        /** Adds the subscriber and captures the replay atomically with respect to {@link #poll}'s apply step. */
        synchronized Attachment attach(LiveSubscriber s) {
            Entry entry = new Entry(s);
            entry.lock.lock();
            emptySince = null;
            entries.put(s, entry);
            List<LiveEvent> replay = new ArrayList<>();
            if (unavailable) {
                replay.add(new LiveEvent.Unavailable(unavailableDetail));
            } else if (key instanceof LiveKey.Series) {
                lastBuckets.values().forEach(b -> replay.add(new LiveEvent.Bucket(b)));
            } else if (lastFlow != null) {
                replay.add(new LiveEvent.Flow(lastFlow));
            }
            return new Attachment(entry, replay);
        }

        void sendReplay(Attachment a) {
            for (LiveEvent e : a.replay()) {
                if (!sendLocked(a.entry(), e)) return;
            }
        }

        void remove(LiveSubscriber s) {
            if (entries.remove(s) != null && entries.isEmpty()) emptySince = clock.instant();
        }

        boolean idleExpired(Instant now) {
            Instant since = emptySince;
            return entries.isEmpty() && since != null && !now.isBefore(since.plus(idleStop));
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
            if (entries.isEmpty()) return;
            poll(now);
        }

        /** Queries outside the monitor (only the tick thread polls), then applies and snapshots targets under it. */
        private void poll(Instant now) {
            Long snapshot = null;
            List<SeriesBucket> tail = null;
            FlowGraph graph = null;
            String failure = null;
            boolean queuedTimeout = false;
            try {
                long s = queries.snapshotId();
                if (unavailable || lastSnapshot == null || lastSnapshot != s) {
                    switch (key) {
                        case LiveKey.Series series -> tail = queries.seriesTail(series, now);
                        case LiveKey.Flow flow -> graph = queries.flow(now.minus(FLOW_WINDOW), now);
                    }
                }
                snapshot = s;
            } catch (TelemetryQueuedTimeoutException e) {
                queuedTimeout = true;
                if (++queuedSkips < MAX_CONSECUTIVE_QUEUED_SKIPS) {
                    // the query never ran, it only waited behind another one (a heavy GET, other
                    // pollers): not (yet) an outage. Skip the tick without touching availability or state.
                    log.debug("Telemetry live poller {} skipped a tick: {}", key.label(), e.detail());
                    List<Entry> targets;
                    synchronized (this) {
                        targets = List.copyOf(entries.values());
                    }
                    deliver(targets, List.of(LiveEvent.HEARTBEAT));
                    return;
                }
                failure = e.detail();   // queued for too long: a wedged holder is an outage
            } catch (UpstreamUnavailableException e) {
                failure = e.detail();
            } catch (RuntimeException e) {
                failure = "telemetry query failed";
                if (!failureLogged) {
                    failureLogged = true;
                    log.warn("Telemetry live poller {} query failed", key.label(), e);
                }
            }

            if (!queuedTimeout) queuedSkips = 0;   // any tick that is not a queued timeout ends the streak
            List<LiveEvent> events = new ArrayList<>();
            List<Entry> targets;
            synchronized (this) {
                if (failure != null) {
                    lastSnapshot = null;
                    if (!unavailable) {
                        unavailable = true;
                        unavailableDetail = failure;
                        events.add(new LiveEvent.Unavailable(failure));
                    }
                } else {
                    if (unavailable) {
                        unavailable = false;
                        unavailableDetail = null;
                        failureLogged = false;
                        events.add(LiveEvent.AVAILABLE);
                    }
                    if (tail != null) {
                        for (SeriesBucket b : tail) {
                            if (!b.equals(lastBuckets.get(b.t()))) events.add(new LiveEvent.Bucket(b));
                        }
                        lastBuckets.clear();
                        tail.forEach(b -> lastBuckets.put(b.t(), b));
                    }
                    if (graph != null) {
                        if (!graph.sameContent(lastFlow)) events.add(new LiveEvent.Flow(graph));
                        lastFlow = graph;
                    }
                    lastSnapshot = snapshot;
                }
                targets = List.copyOf(entries.values());
            }
            deliver(targets, events.isEmpty() ? List.of(LiveEvent.HEARTBEAT) : events);
        }

        private void deliver(List<Entry> targets, List<LiveEvent> events) {
            for (Entry entry : targets) {
                entry.lock.lock();
                try {
                    for (LiveEvent e : events) {
                        if (!sendLocked(entry, e)) break;
                    }
                } finally {
                    entry.lock.unlock();
                }
            }
        }

        /** Caller holds the entry's lock. */
        private boolean sendLocked(Entry entry, LiveEvent e) {
            try {
                entry.subscriber.send(e);
                return true;
            } catch (IOException | RuntimeException ex) {
                remove(entry.subscriber);
                return false;
            }
        }

        void cancel() {
            TickScheduler.Handle h = handle;
            if (h != null) h.cancel();
        }

        void shutdown() {
            cancel();
            List<Entry> all = List.copyOf(entries.values());
            entries.clear();
            for (Entry e : all) {
                try {
                    e.subscriber.close();
                } catch (RuntimeException ignored) {
                    // client already gone
                }
            }
        }
    }
}
