package com.joxette.telemetry.read;

import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.config.JoxetteProperties;
import org.duckdb.DuckDBConnection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.UncheckedIOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Reads the telemetry lake over Quack from a dedicated in-memory DuckDB. It never touches
 * the recording catalog connection or its {@code synchronized(duckDB)} monitor.
 *
 * <p>The Quack catalog is attached lazily as {@value #ALIAS}. Each query runs on a fresh
 * {@code duplicate()} on a virtual thread and is abandoned after {@link Settings#timeout()}
 * (attach included). Any failure drops the attachment, so the next call re-attaches: that is
 * how reads recover after a telemetry restart.
 */
public final class TelemetryQueryClient implements TelemetryQueryExecutor, AutoCloseable {

    public static final String ALIAS = "tel";
    private static final Logger log = LoggerFactory.getLogger(TelemetryQueryClient.class);

    public record Settings(boolean enabled, String endpoint, String token, Duration timeout) {
        public static Settings from(JoxetteProperties.Telemetry.Query q) {
            return new Settings(q.isEnabled(), q.getEndpoint(), q.getToken(), q.getTimeout());
        }

        @Override
        public String toString() {
            return "Settings[enabled=" + enabled + ", endpoint=" + endpoint + ", timeout=" + timeout + "]";
        }
    }

    /**
     * The attached base connection plus its query lock. Quack aborts an in-flight query with
     * "superseded by a new query" when another starts on a duplicate of the same attachment, so
     * one query runs at a time per attachment. The lock lives here, not on the client: a wedged
     * native read that ignores cancel keeps holding it, and dropping the attachment strands
     * that holder on the old lock while new queries attach afresh.
     */
    private record Attachment(DuckDBConnection conn, ReentrantLock lock) {}

    private static final int ATTACHING = 0;
    private static final int QUEUED = 1;
    private static final int RUNNING = 2;
    private static final int ABANDONED = 3;

    private final Settings settings;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final AtomicReference<Attachment> base = new AtomicReference<>();
    private final ReentrantLock attachLock = new ReentrantLock();
    private volatile boolean closed;

    public TelemetryQueryClient(Settings settings) {
        this.settings = settings;
    }

    @Override
    public <T> T query(SqlQuery query, ResultSetMapper<T> mapper) {
        if (!settings.enabled()) throw UpstreamUnavailableException.telemetryDisabled();
        if (closed) throw UpstreamUnavailableException.telemetry("client closed", null);

        AtomicReference<Statement> running = new AtomicReference<>();
        AtomicReference<Attachment> used = new AtomicReference<>();
        // ATTACHING: taking the attach lock or running ATTACH (a hang here is an outage).
        // QUEUED: waiting on the current attachment's query lock behind another query.
        // RUNNING is claimed by the task once it holds the lock, ABANDONED by a caller that timed
        // out first. Every transition is a CAS, so exactly one side wins and a task can never run unobserved.
        AtomicInteger state = new AtomicInteger(ATTACHING);
        Future<T> future = executor.submit(() -> {
            Attachment a;
            while (true) {
                a = attachment();
                used.set(a);
                if (!state.compareAndSet(ATTACHING, QUEUED)) return null;   // abandoned while attaching
                a.lock().lockInterruptibly();    // waiting counts toward the caller's timeout
                if (base.get() == a) break;
                a.lock().unlock();               // dropped while queued: re-attach, bounded by the caller's timeout
                if (!state.compareAndSet(QUEUED, ATTACHING)) return null;
            }
            if (!state.compareAndSet(QUEUED, RUNNING)) {
                a.lock().unlock();               // the caller gave up while this task took the lock
                return null;
            }
            try (Connection conn = connection(a)) {
                SqlVariables.bind(conn, query.params());
                try (Statement st = conn.createStatement()) {
                    running.set(st);
                    try (ResultSet rs = st.executeQuery(query.sql())) {
                        return mapper.map(rs);
                    }
                }
            } catch (SQLException | UncheckedIOException e) {
                // drop the attachment BEFORE releasing its lock, so a task queued on it sees
                // base != a and re-attaches instead of running on a connection about to close
                invalidate(a);   // mapper bugs (other RuntimeExceptions) keep the attachment
                throw e;
            } finally {
                a.lock().unlock();
            }
        });
        try {
            return future.get(settings.timeout().toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            int phase;
            do {
                phase = state.get();
            } while (phase != RUNNING && phase != ABANDONED && !state.compareAndSet(phase, ABANDONED));
            if (phase == RUNNING) {
                cancelQuietly(running.get());
                invalidate(used.get());
            }
            future.cancel(true);
            String detail = "query timed out after " + settings.timeout().toMillis() + " ms ("
                    + (phase == RUNNING ? "running" : phase == QUEUED ? "queued" : "attach") + ")";
            // only a query that waited on a healthy attachment's lock is "queued"; a hung attach is an outage
            throw phase == QUEUED ? new TelemetryQueuedTimeoutException(detail, e) : UpstreamUnavailableException.telemetry(detail, e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            // SQL/IO failures already invalidated their attachment inside the task, under its lock
            throw UpstreamUnavailableException.telemetry(firstLine(cause), cause);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            future.cancel(true);
            throw UpstreamUnavailableException.telemetry("interrupted", e);
        }
    }

    /** For tests: the current attachment, or null. */
    Object currentAttachment() {
        return base.get();
    }

    /** For tests: the current attachment's query lock, or null. */
    ReentrantLock currentLock() {
        Attachment a = base.get();
        return a == null ? null : a.lock();
    }

    private Attachment attachment() throws SQLException, InterruptedException {
        Attachment a = base.get();
        if (a == null) {
            attachLock.lockInterruptibly();      // runs on the query VT, bounded by the caller's timeout
            try {
                a = base.get();
                if (a == null) {
                    a = new Attachment(attach(), new ReentrantLock());
                    base.set(a);
                }
            } finally {
                attachLock.unlock();
            }
        }
        return a;
    }

    private Connection connection(Attachment a) throws SQLException {
        Connection dup = (Connection) a.conn().duplicate();
        try (Statement st = dup.createStatement()) {
            st.execute("SET TimeZone = 'UTC'");   // SET is per connection
        } catch (SQLException | RuntimeException e) {
            closeQuietly(dup);
            throw e;
        }
        return dup;
    }

    /**
     * The Quack client speaks TLS to every host except localhost, but joxette-telemetry serves
     * Quack with {@code disable_ssl := true}; without DISABLE_SSL an attach to e.g.
     * {@code joxette-telemetry:9494} hangs in the TLS handshake until the query timeout.
     */
    static String attachStatement(Settings settings) {
        return "ATTACH 'quack:" + quote(settings.endpoint()) + "' AS " + ALIAS
                + " (TOKEN '" + quote(settings.token()) + "', DISABLE_SSL true)";
    }

    private DuckDBConnection attach() throws SQLException {
        DuckDBConnection c = (DuckDBConnection) DriverManager.getConnection("jdbc:duckdb:");
        try {
            for (String sql : List.of(
                    "SET TimeZone = 'UTC'",
                    "INSTALL quack",
                    "LOAD quack",
                    attachStatement(settings))) {
                try (Statement st = c.createStatement()) {
                    st.execute(sql);
                }
            }
            log.info("Telemetry query client attached quack:{}", settings.endpoint());
            return c;
        } catch (SQLException | RuntimeException e) {
            closeQuietly(c);
            throw e;
        }
    }

    /** Drops the attachment without blocking the caller; the next query re-attaches. */
    private void invalidate(Attachment failed) {
        if (failed != null && base.compareAndSet(failed, null) && !closed) {
            executor.execute(() -> closeQuietly(failed.conn()));
        }
    }

    @Override
    public void close() {
        closed = true;
        Attachment a = base.getAndSet(null);
        if (a != null) closeQuietly(a.conn());
        executor.shutdownNow();
    }

    private static void cancelQuietly(Statement st) {
        if (st == null) return;
        try {
            st.cancel();
        } catch (SQLException | RuntimeException ignored) {
            // best effort; the duplicated connection is closed when the abandoned task ends
        }
    }

    private static void closeQuietly(Connection c) {
        if (c == null) return;
        try {
            c.close();
        } catch (SQLException e) {
            log.debug("Closing telemetry connection failed: {}", e.getMessage());
        }
    }

    private static String firstLine(Throwable t) {
        String m = t.getMessage();
        if (m == null || m.isBlank()) return t.getClass().getSimpleName();
        int nl = m.indexOf('\n');
        return nl < 0 ? m : m.substring(0, nl);
    }

    private static String quote(String s) {
        return s.replace("'", "''");
    }
}
