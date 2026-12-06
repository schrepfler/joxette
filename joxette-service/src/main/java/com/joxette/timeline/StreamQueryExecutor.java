package com.joxette.timeline;

import com.joxette.api.error.JoxetteException;
import com.joxette.api.error.UpstreamUnavailableException;
import org.duckdb.DuckDBConnection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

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
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Runs stream timeline statements off the recording path. Each query gets a fresh
 * {@link DuckDBConnection#duplicate()} of {@code base} (same database instance, its own native
 * handle and settings), runs on a virtual thread, and is abandoned after {@code timeout}.
 * At most {@code maxConcurrent} run at once; waiting for a slot counts towards the timeout.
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

    /** Per-call state shared between the caller and its virtual thread. */
    private static final class Run {
        final AtomicReference<Statement> statement = new AtomicReference<>();
        final AtomicReference<Connection> connection = new AtomicReference<>();
        final AtomicBoolean running = new AtomicBoolean();
        final AtomicBoolean closed = new AtomicBoolean();

        void closeConnection() {
            Connection c = connection.get();
            if (c != null && closed.compareAndSet(false, true)) {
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
    private final Semaphore slots;
    private final AtomicInteger active = new AtomicInteger();
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

    public StreamQueryExecutor(Connection base, Duration timeout, int maxConcurrent) {
        this.base = (DuckDBConnection) base;
        this.timeout = timeout;
        this.slots = new Semaphore(maxConcurrent, true);
    }

    public <T> T query(SqlQuery q, RowMapper<T> mapper) {
        long deadline = System.nanoTime() + timeout.toNanos();
        Run run = new Run();
        Future<T> future = executor.submit(() -> {
            if (!slots.tryAcquire(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS)) {
                throw new TimeoutException("queued");
            }
            // From here the permit is ours; the finally below releases it exactly once.
            try {
                run.running.set(true);
                active.incrementAndGet();
                try {
                    return execute(q, mapper, run);
                } finally {
                    active.decrementAndGet();
                    run.closeConnection();
                }
            } finally {
                slots.release();
            }
        });
        try {
            return future.get(Math.max(1, timeout.toMillis()), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            boolean wasRunning = run.running.get();
            cancelQuietly(run.statement.get());
            future.cancel(true);
            run.closeConnection();
            log.warn("stream query timed out after {} ms ({}): {}", timeout.toMillis(), wasRunning ? "running" : "queued", q.sql());
            throw timedOut(wasRunning, e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            if (cause instanceof JoxetteException typed) throw typed;
            if (cause instanceof TimeoutException) throw timedOut(false, cause);
            log.warn("stream query failed: {} -- {}", firstLine(cause), q.sql(), cause);
            throw UpstreamUnavailableException.database("stream query failed", cause);
        } catch (CancellationException e) {
            throw UpstreamUnavailableException.database("stream query cancelled", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            cancelQuietly(run.statement.get());
            future.cancel(true);
            run.closeConnection();
            throw UpstreamUnavailableException.database("stream query interrupted", e);
        }
    }

    private <T> T execute(SqlQuery q, RowMapper<T> mapper, Run run) throws SQLException {
        Connection conn = duplicate();
        run.connection.set(conn);
        if (Thread.currentThread().isInterrupted()) throw new SQLException("interrupted");
        try (Statement set = conn.createStatement()) {
            // SET is per connection, so each duplicate needs its own.
            set.execute("SET TimeZone = 'UTC'");
            set.execute("SET http_timeout = " + Math.max(1, (timeout.toMillis() + 999) / 1000));
        }
        try (PreparedStatement ps = conn.prepareStatement(q.sql())) {
            run.statement.set(ps);
            q.bind(ps);
            try (ResultSet rs = ps.executeQuery()) {
                return mapper.map(rs);
            }
        }
    }

    private UpstreamUnavailableException timedOut(boolean wasRunning, Throwable cause) {
        return UpstreamUnavailableException.database("stream query timed out after " + timeout.toMillis() + " ms ("
                + (wasRunning ? "running" : "queued") + ")", cause);
    }

    /** Queries currently holding a slot (tests and diagnostics). */
    int activeQueries() {
        return active.get();
    }

    private Connection duplicate() throws SQLException {
        synchronized (base) {   // the parent duplicate's own monitor, never the shared connection's
            return base.duplicate();
        }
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
        executor.shutdownNow();
    }
}
