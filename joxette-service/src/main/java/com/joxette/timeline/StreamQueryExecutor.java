package com.joxette.timeline;

import com.joxette.api.error.JoxetteException;
import com.joxette.api.error.UpstreamUnavailableException;
import org.duckdb.DuckDBConnection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.Set;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Runs stream timeline statements off the recording path. Each query gets a fresh
 * {@link DuckDBConnection#duplicate()} of {@code base} (same database instance, its own native
 * handle and settings), runs on a platform-thread pool (JNI pins virtual-thread carriers), and is abandoned after {@code timeout},
 * or after the caller's {@link Deadline} (which several queries of one request may share), or when the caller's
 * {@link CancelToken} (explicit, or the one {@link TimelineRequests} bound for the request) is cancelled
 * ({@link QueryCancelledException}). At most {@code maxConcurrent} run at once (the pool
 * size); waiting for a slot counts towards the timeout.
 *
 * <p>{@code SET http_timeout} bounds a wedged object-storage read inside DuckDB, which
 * {@link Statement#cancel()} alone cannot unblock (see {@code ReconciliationService}).
 * Never touches the shared connection or its {@code synchronized(duckDB)} monitor.
 *
 * <p>User-visible errors are generic; SQL and paths are logged at WARN only.
 */
public final class StreamQueryExecutor implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(StreamQueryExecutor.class);

    @FunctionalInterface
    public interface RowMapper<T> {
        T map(ResultSet rs) throws SQLException;
    }

    /** Per-call state shared between the caller and its pool thread. */
    private static final class Run {
        final AtomicReference<Statement> statement = new AtomicReference<>();
        final AtomicReference<Connection> connection = new AtomicReference<>();
        final AtomicBoolean running = new AtomicBoolean();
        final AtomicBoolean cancelled = new AtomicBoolean();
        /** Set when the task body has ended (the future is "done" earlier, on cancel). */
        final AtomicBoolean finished = new AtomicBoolean();
        volatile Future<?> future;

        /** Non-blocking: cancels the statement and the task; never calls close() (it waits on the native call). */
        void abort(Duration cap) {
            cancelled.set(true);
            cancelQuietly(statement.get());
            Future<?> f = future;
            if (f != null) f.cancel(true);
            // Cancel window: if we land after the task's cancelled check but before executeQuery
            // takes the driver's stmtRefLock, Statement.cancel() is a no-op and the query would run
            // to completion. Re-issue it until the task is done (cancel() does not block).
            long stop = System.nanoTime() + cap.plusSeconds(2).toNanos();
            Thread.startVirtualThread(() -> {
                while (!finished.get() && running.get() && System.nanoTime() - stop < 0) {
                    try {
                        Thread.sleep(50);
                    } catch (InterruptedException e) {
                        return;
                    }
                    cancelQuietly(statement.get());
                }
            });
        }

        void closeConnection() {
            Connection c = connection.getAndSet(null);
            if (c != null) {
                try {
                    c.close();
                } catch (SQLException | RuntimeException ignored) {
                    // already gone
                }
            }
        }
    }

    private final DuckDBConnection base;
    private final Duration timeout;
    private final AtomicInteger active = new AtomicInteger();
    private final Set<Run> live = ConcurrentHashMap.newKeySet();
    private volatile boolean closed;
    /**
     * Platform threads: a JNI call into DuckDB pins a virtual thread's carrier for its whole
     * duration, and carriers are few (about the CPU count), so native work must not run on them.
     * The pool size is the concurrency cap; queue time counts towards the deadline.
     */
    private final ExecutorService executor;

    public StreamQueryExecutor(Connection base, Duration timeout, int maxConcurrent) {
        this.base = (DuckDBConnection) base;
        this.timeout = timeout;
        this.executor = Executors.newFixedThreadPool(maxConcurrent,
                Thread.ofPlatform().daemon().name("stream-query-", 0).factory());
    }

    /**
     * Runs {@code q} within the executor's timeout. Stops it when the calling request is cancelled: the token
     * {@link TimelineRequests} bound on this thread, read here (the pool thread cannot see the binding); none bound, a
     * fresh token as before.
     */
    public <T> T query(SqlQuery q, RowMapper<T> mapper) {
        CancelToken bound = TimelineRequests.current();
        return runQuery(q, mapper, Deadline.in(timeout), bound != null ? bound : new CancelToken(), false);
    }

    /**
     * Runs {@code q} within the caller's {@code deadline}, as the form with a token, but stopped by the calling request's
     * own cancel as {@link #query(SqlQuery, RowMapper)} is: for a request that needs several statements.
     */
    public <T> T query(SqlQuery q, RowMapper<T> mapper, Deadline deadline) {
        CancelToken bound = TimelineRequests.current();
        return runQuery(q, mapper, deadline, bound != null ? bound : new CancelToken(), true);
    }

    /**
     * Runs {@code q} within the caller's {@code deadline} (queue wait included; several calls may share one deadline) and
     * stops it when {@code token} is cancelled ({@link QueryCancelledException}), whether it is queued, executing or
     * being mapped. The executor's own timeout does not apply to this form.
     */
    public <T> T query(SqlQuery q, RowMapper<T> mapper, Deadline deadline, CancelToken token) {
        return runQuery(q, mapper, deadline, token, true);
    }

    /**
     * {@code httpTimeoutFromRemaining}: {@code SET http_timeout} from what is left of {@code deadline} when the statement
     * starts (a shared caller deadline), else from its full budget (the 2-arg form, as before).
     */
    private <T> T runQuery(SqlQuery q, RowMapper<T> mapper, Deadline deadline, CancelToken token, boolean httpTimeoutFromRemaining) {
        if (closed) throw UpstreamUnavailableException.database("stream query executor is closed", null);
        if (token.isCancelled()) throw new QueryCancelledException();
        long deadlineNs = deadline.atNanos();
        Duration budget = deadline.budget();
        Run run = new Run();
        live.add(run);
        Future<T> future;
        RequestTiming timing = RequestTiming.current();   // the pool thread cannot see the caller's ScopedValue binding
        long submittedNs = System.nanoTime();
        try {
            future = executor.submit(() -> {
                long startedNs = System.nanoTime();
                if (timing != null) timing.addWait(Duration.ofNanos(startedNs - submittedNs));
                if (run.cancelled.get() || System.nanoTime() - deadlineNs >= 0) throw new TimeoutException("queued");
                run.running.set(true);
                active.incrementAndGet();
                try {
                    return execute(q, mapper, run, httpTimeoutFromRemaining ? deadline.remaining() : budget);
                } finally {
                    if (timing != null) timing.addQuery(Duration.ofNanos(System.nanoTime() - startedNs));
                    active.decrementAndGet();
                    run.finished.set(true);
                    run.closeConnection();
                }
            });
        } catch (RejectedExecutionException e) {
            live.remove(run);
            throw UpstreamUnavailableException.database("stream query executor is closed", e);
        }
        run.future = future;
        Runnable unregister = token.onCancel(() -> run.abort(budget));
        try {
            long remainingNs = Math.max(0, deadlineNs - System.nanoTime());
            return future.get(remainingNs, TimeUnit.NANOSECONDS);
        } catch (TimeoutException e) {
            boolean wasRunning = run.running.get();
            run.abort(budget);
            if (token.isCancelled()) throw new QueryCancelledException();
            log.warn("stream query timed out after {} ms ({}): {}", budget.toMillis(), wasRunning ? "running" : "queued", q.sql());
            throw timedOut(budget, wasRunning, e);
        } catch (ExecutionException e) {
            if (token.isCancelled()) throw new QueryCancelledException();
            Throwable cause = e.getCause() == null ? e : e.getCause();
            if (cause instanceof JoxetteException typed) throw typed;
            if (cause instanceof TimeoutException) throw timedOut(budget, false, cause);
            log.warn("stream query failed: {} -- {}", firstLine(cause), q.sql(), cause);
            throw UpstreamUnavailableException.database("stream query failed", cause);
        } catch (CancellationException e) {
            if (token.isCancelled()) throw new QueryCancelledException();
            throw UpstreamUnavailableException.database("stream query cancelled", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            run.abort(budget);
            throw UpstreamUnavailableException.database("stream query interrupted", e);
        } finally {
            unregister.run();
            live.remove(run);
        }
    }

    private <T> T execute(SqlQuery q, RowMapper<T> mapper, Run run, Duration httpTimeout) throws SQLException {
        Connection conn = base.duplicate();
        run.connection.set(conn);
        if (run.cancelled.get() || Thread.currentThread().isInterrupted()) throw new SQLException("cancelled");
        try (Statement set = conn.createStatement()) {
            // SET is per connection, so each duplicate needs its own.
            set.execute("SET TimeZone = 'UTC'");
            set.execute("SET http_retries = 1");
            set.execute("SET http_timeout = " + httpTimeoutSeconds(httpTimeout));
        }
        try (PreparedStatement ps = conn.prepareStatement(q.sql())) {
            run.statement.set(ps);
            if (run.cancelled.get()) throw new SQLException("cancelled");
            q.bind(ps);
            try (ResultSet rs = ps.executeQuery()) {
                return mapper.map(stopOnAbort(rs, run.cancelled));
            }
        }
    }

    /** Whole seconds, rounded up, at least 1 ({@code http_timeout} takes seconds). */
    static long httpTimeoutSeconds(Duration d) {
        return Math.max(1, (d.toMillis() + 999) / 1000);
    }

    /**
     * Results are materialised by the driver, so {@link Statement#cancel()} no longer reaches a mapper walking the rows;
     * this view's {@code next()} fails once the run was aborted (cancel token or deadline), freeing the slot promptly.
     * Only {@code next()} is guarded: {@code unwrap}/{@code isWrapperFor} hand out the driver's own ResultSet, which
     * bypasses the abort check (no mapper uses them today).
     */
    private static ResultSet stopOnAbort(ResultSet rs, AtomicBoolean aborted) {
        return (ResultSet) Proxy.newProxyInstance(StreamQueryExecutor.class.getClassLoader(), new Class<?>[] {ResultSet.class},
                (proxy, method, args) -> {
                    if (aborted.get() && method.getName().equals("next") && method.getParameterCount() == 0) {
                        throw new SQLException("cancelled");
                    }
                    try {
                        return method.invoke(rs, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    private static UpstreamUnavailableException timedOut(Duration budget, boolean wasRunning, Throwable cause) {
        return UpstreamUnavailableException.database("stream query timed out after " + budget.toMillis() + " ms ("
                + (wasRunning ? "running" : "queued") + ")", cause);
    }

    /** Queries currently holding a slot (tests and diagnostics). */
    int activeQueries() {
        return active.get();
    }

    /** Tasks submitted and waiting for a slot (tests and diagnostics). */
    int queuedQueries() {
        return ((ThreadPoolExecutor) executor).getQueue().size();
    }

    private static void cancelQuietly(Statement st) {
        if (st == null) return;
        try {
            st.cancel();
        } catch (SQLException | RuntimeException ignored) {
            // the statement finished or the connection is gone
        }
    }

    private static String firstLine(Throwable t) {
        String m = t.getMessage() == null ? t.getClass().getSimpleName() : t.getMessage();
        int nl = m.indexOf('\n');
        return nl < 0 ? m : m.substring(0, nl);
    }

    @Override
    public void close() {
        closed = true;
        for (Run r : live) r.abort(timeout);
        // Tasks still queued never run; cancel them so their callers get the 503 now.
        for (Runnable queued : executor.shutdownNow()) {
            if (queued instanceof Future<?> f) f.cancel(false);
        }
        try {
            if (!executor.awaitTermination(2, TimeUnit.SECONDS)) {
                log.warn("stream query executor still has wedged native calls after 2 s");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
