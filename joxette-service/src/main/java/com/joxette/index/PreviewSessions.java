package com.joxette.index;

import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.timeline.CancelToken;
import com.joxette.timeline.Deadline;

import java.time.Clock;
import java.time.Duration;
import java.util.Comparator;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * Spec 7.2 Supersede, per {@code X-Joxette-Preview-Session}: a newer request cancels the evaluation of the older one
 * still running on this node; sampling is shared: a newer request with the same sample spec while that sample is being
 * read attaches to it (so a burst of edits never restarts the query), one with another spec cancels it. Sessions idle
 * for {@link #IDLE} are forgotten, and at most {@link #MAX_SESSIONS} are kept (ids are client-chosen; the least recently
 * used goes first). Per node: a session's requests reaching another node share nothing.
 */
final class PreviewSessions {

    static final Duration IDLE = Duration.ofMinutes(5);

    static final int MAX_SESSIONS = 1024;

    /** Guarded by itself, except {@code waiters} and {@code lastUsed}. */
    private static final class State {
        CancelToken evaluation = new CancelToken();
        String spec;
        CompletableFuture<PreviewSampleCache.Entry> sampling;
        CancelToken samplingToken;
        final AtomicInteger waiters = new AtomicInteger();
        volatile long lastUsed;
    }

    private final ConcurrentHashMap<String, State> sessions = new ConcurrentHashMap<>();
    private final Clock clock;

    PreviewSessions(Clock clock) {
        this.clock = clock;
    }

    /** This request's evaluation token; the session's previous evaluation (if still running) is cancelled. */
    CancelToken beginEvaluation(String session) {
        if (session == null) return new CancelToken();
        State st = state(session);
        CancelToken mine = new CancelToken();
        CancelToken previous;
        synchronized (st) {
            previous = st.evaluation;
            st.evaluation = mine;
        }
        previous.cancel();
        return mine;
    }

    /**
     * The sample for {@code spec} (which must name the topic and source too): the session's in-flight one of the same
     * spec, or a new one read by {@code sampler} on this thread (cancelling another spec's in-flight sampling, whose
     * requests then see {@code QueryCancelledException}). A failed sampling fails the requests attached to it alike.
     * An attached request waits at most until its own {@code deadline} (then 503, like a sampling timeout). Once the
     * sampling finished the session no longer references it: samples are held by the byte-capped cache only.
     */
    PreviewSampleCache.Entry sample(String session, String spec, Deadline deadline,
                                    Function<CancelToken, PreviewSampleCache.Entry> sampler) {
        if (session == null) return sampler.apply(new CancelToken());
        State st = state(session);
        CompletableFuture<PreviewSampleCache.Entry> future;
        CancelToken token = null;
        CancelToken cancelOld = null;
        synchronized (st) {
            if (st.sampling != null && !st.sampling.isDone() && spec.equals(st.spec)) {
                future = st.sampling;
                st.waiters.incrementAndGet();
            } else {
                if (st.sampling != null && !st.sampling.isDone()) cancelOld = st.samplingToken;
                future = new CompletableFuture<>();
                token = new CancelToken();
                st.sampling = future;
                st.spec = spec;
                st.samplingToken = token;
            }
        }
        if (cancelOld != null) cancelOld.cancel();
        if (token != null) {
            try {
                PreviewSampleCache.Entry e = sampler.apply(token);
                future.complete(e);
                return e;
            } catch (Throwable t) {   // Errors too: an attached request must never wait for a future nobody completes
                future.completeExceptionally(t);
                throw t;
            } finally {
                release(st, future);
            }
        }
        try {
            return future.get(Math.max(0, deadline.remainingNanos()), TimeUnit.NANOSECONDS);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof RuntimeException r) throw r;
            if (e.getCause() instanceof Error err) throw err;
            throw new IllegalStateException(e.getCause());
        } catch (TimeoutException e) {
            throw UpstreamUnavailableException.database("preview sampling timed out after "
                    + deadline.budget().toMillis() + " ms (attached to the session's in-flight sampling)", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw UpstreamUnavailableException.database("preview sampling interrupted", e);
        } finally {
            st.waiters.decrementAndGet();
        }
    }

    /**
     * A request of the session that doesn't sample (supplied messages or a {@code sampleId}): the session's in-flight
     * sampling is no longer wanted (spec 7.2: the mode changed), so it is cancelled.
     */
    void cancelSampling(String session) {
        if (session == null) return;
        State st = state(session);
        CancelToken token;
        synchronized (st) {
            if (st.sampling == null) return;
            token = st.samplingToken;
            st.sampling = null;
            st.spec = null;
            st.samplingToken = null;
        }
        token.cancel();
    }

    /** The finished sampling leaves the session (unless a newer one already took its slot). */
    private static void release(State st, CompletableFuture<PreviewSampleCache.Entry> future) {
        synchronized (st) {
            if (st.sampling == future) {
                st.sampling = null;
                st.spec = null;
                st.samplingToken = null;
            }
        }
    }

    /** Whether any session still references a sampling (tests). */
    boolean holdsSampling(String session) {
        State st = sessions.get(session);
        if (st == null) return false;
        synchronized (st) {
            return st.sampling != null;
        }
    }

    int size() {
        return sessions.size();
    }

    /** Requests attached to the session's in-flight sampling (tests). */
    int waiters(String session) {
        State st = sessions.get(session);
        return st == null ? 0 : st.waiters.get();
    }

    private synchronized State state(String session) {
        long now = clock.millis();
        sessions.values().removeIf(s -> now - s.lastUsed > IDLE.toMillis());
        State st = sessions.computeIfAbsent(session, k -> new State());
        st.lastUsed = now;
        while (sessions.size() > MAX_SESSIONS) {   // client-chosen ids: bound the map, least recently used out
            sessions.entrySet().stream().filter(e -> e.getValue() != st)
                    .min(Comparator.comparingLong(e -> e.getValue().lastUsed))
                    .ifPresent(e -> sessions.remove(e.getKey()));
        }
        return st;
    }
}
