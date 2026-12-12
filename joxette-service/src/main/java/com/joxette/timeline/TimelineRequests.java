package com.joxette.timeline;

import com.joxette.api.error.ConflictException;
import com.joxette.api.error.RequestCancelledException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Timeline reads the browser may cancel: request id ({@code requestId} query parameter) to the request's {@link CancelToken}.
 * {@code POST /timeline/requests/{id}/cancel} cancels it; {@link StreamQueryExecutor} reads the token bound by {@link #run} on
 * the calling thread, so a queued statement is skipped and a running one gets {@code Statement.cancel()}.
 *
 * <p>At most {@link #MAX_LIVE} live entries; past that a request runs unregistered (uncancellable, as without an id) and
 * one WARN per minute is logged. A live id cannot be registered twice (409), so one request can never cancel another.
 */
public final class TimelineRequests {

    private static final Logger log = LoggerFactory.getLogger(TimelineRequests.class);

    public static final int MAX_LIVE = 1024;
    private static final long WARN_EVERY_NS = TimeUnit.MINUTES.toNanos(1);

    private static final ScopedValue<CancelToken> TOKEN = ScopedValue.newInstance();

    /** One request's entry; {@link #close()} removes exactly this registration. */
    public interface Registration extends AutoCloseable {
        CancelToken token();

        /** False past the cap: the token is never reachable by {@link #cancel}. */
        boolean registered();

        @Override
        void close();
    }

    private final Map<UUID, CancelToken> live = new ConcurrentHashMap<>();
    private final Object lock = new Object();
    private final AtomicLong lastWarnNs = new AtomicLong(System.nanoTime() - WARN_EVERY_NS);

    public Registration register(UUID id) {
        CancelToken token = new CancelToken();
        synchronized (lock) {
            if (live.containsKey(id)) throw new ConflictException("Timeline request id already in use");
            if (live.size() >= MAX_LIVE) {
                warnFull();
                return unregistered(token);
            }
            live.put(id, token);
        }
        AtomicBoolean closed = new AtomicBoolean();
        return new Registration() {
            @Override public CancelToken token() { return token; }
            @Override public boolean registered() { return true; }
            @Override public void close() {
                if (closed.compareAndSet(false, true)) {
                    synchronized (lock) {
                        live.remove(id, token);
                    }
                }
            }
        };
    }

    /** Cancels the live request {@code id}; unknown or finished ids are ignored. */
    public void cancel(UUID id) {
        CancelToken token = live.get(id);
        if (token != null) token.cancel();
    }

    public int size() {
        return live.size();
    }

    /**
     * Runs {@code op} with {@code id}'s token bound, registered for the call only. {@code id == null}: runs {@code op}
     * as is (nothing bound). A {@link QueryCancelledException} caused by this request's own token ends as
     * {@link RequestCancelledException}; one of another origin passes through.
     */
    public <T, X extends Throwable> T run(UUID id, ScopedValue.CallableOp<T, X> op) throws X {
        if (id == null) return op.call();
        try (Registration reg = register(id)) {
            try {
                return bind(reg.token(), op);
            } catch (QueryCancelledException e) {
                if (!reg.token().isCancelled()) throw e;
                throw new RequestCancelledException();
            }
        }
    }

    /**
     * Runs {@code op} under a fresh token, out of reach of the caller's cancel: shared work a request may trigger
     * (the stamp registry load, served to every request) must not fail because that one request was cancelled.
     */
    public static <T, X extends Throwable> T detached(ScopedValue.CallableOp<T, X> op) throws X {
        return bind(new CancelToken(), op);
    }

    /** The token bound to the calling thread's scope, or null. */
    static CancelToken current() {
        return TOKEN.isBound() ? TOKEN.get() : null;
    }

    static <T, X extends Throwable> T bind(CancelToken token, ScopedValue.CallableOp<T, X> op) throws X {
        return ScopedValue.where(TOKEN, token).call(op);
    }

    private static Registration unregistered(CancelToken token) {
        return new Registration() {
            @Override public CancelToken token() { return token; }
            @Override public boolean registered() { return false; }
            @Override public void close() { }
        };
    }

    private void warnFull() {
        long now = System.nanoTime();
        long last = lastWarnNs.get();
        if (now - last >= WARN_EVERY_NS && lastWarnNs.compareAndSet(last, now)) {
            log.warn("{} timeline requests are cancellable already; further requests run uncancellable", MAX_LIVE);
        }
    }
}
