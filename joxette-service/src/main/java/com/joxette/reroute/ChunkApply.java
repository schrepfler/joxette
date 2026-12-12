package com.joxette.reroute;

import com.joxette.compaction.RetentionService;
import com.joxette.config.JoxetteProperties;
import com.joxette.db.DuckDbErrors;
import com.joxette.db.SchemaManager;
import com.joxette.erasure.ErasureLedger;
import com.joxette.index.IndexedTopics;
import com.joxette.index.TopicIndexPlan;
import com.joxette.recording.CassetteBatchWriter;
import com.joxette.recording.DuckLakeWriteChannel;
import com.joxette.recording.MetadataColumn;
import com.joxette.replay.KafkaMessage;
import com.joxette.reroute.ChunkDiff.ChunkChanges;
import com.joxette.reroute.ChunkDiff.EntityDelete;
import com.joxette.reroute.ChunkDiff.EntityInsert;
import com.joxette.reroute.ChunkDiff.EntityUpdate;
import com.joxette.reroute.ChunkDiff.GeneralUpdate;
import com.joxette.reroute.ChunkDiff.MetadataRule;
import com.joxette.reroute.ChunkDiff.Skips;
import com.joxette.timeline.Deadline;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Applies one chunk (spec 11.5 step 4 under delta 5.3) as <b>one</b> write-channel maintenance task, on the drain's own
 * connection, so no append of this process commits while it runs: that is the pause. Inside the task:
 * {@code BEGIN}; {@link ChangeCheck} (a delete or update since the plan snapshot, or an expired plan snapshot, gives
 * {@link ApplyOutcome.Changed}); the erasure ledger, truncation watermarks, retention cutoffs and the metadata rule are
 * read on the drain connection, after the caller's locks (spec 11.7 "Order and proof"); {@link ChunkDiff}; deletes, then
 * one sorted {@code INSERT} per type, then in-place updates, then the general rows (metadata bound through
 * {@link MetadataColumn} as the writers bind it); {@code COMMIT}.
 *
 * <p><b>Budget.</b> The task checks its deadline (the budget, {@code pause-max}, from the moment the task starts) before
 * every write statement and before {@code COMMIT}: when what is left can't fit at the pace so far it rolls back and
 * returns {@link ApplyOutcome.TooSlow}. A single statement that outlives the budget plus the watchdog grace (1 s) is
 * cancelled by the job thread through {@link Statement#cancel()} of the running statement (DuckDB's interrupt), every
 * statement of the task being registered as it executes; the task then rolls back and returns {@code TooSlow(true)}.
 * {@code ChunkApplyTest.watchdogCancelsLongStatement} shows the drain connection stays usable afterwards. {@code COMMIT}
 * is never cancelled: the task marks itself ending (under the same monitor the watchdog's cancel takes) before it, and
 * runs it on the unwatched connection. A commit whose writes are done is not interrupted; the budget check before it
 * already bounds its expected time.
 *
 * <p><b>Lock lifetime.</b> The caller holds the locks (spec 11.5 lock order) and releases them only once the outcome is
 * known. If the task is still running {@code apply-end-wait} after the watchdog, {@link ApplyOutcome.Unfinished}
 * hands back its completion so the caller releases its locks when it ends. An interrupt of the waiting thread cancels
 * the running statement and does the same.
 */
@Component
public class ChunkApply {

    private static final Logger log = LoggerFactory.getLogger(ChunkApply.class);
    /** How often the watchdog re-issues the cancel while the task hasn't ended (a cancel can miss a statement start). */
    static final Duration CANCEL_REPEAT = Duration.ofMillis(50);
    static final Duration WATCHDOG_GRACE = Duration.ofSeconds(1);

    private final DuckLakeWriteChannel channel;
    private final ErasureLedger ledger;
    private final Clock clock;
    private final Duration watchdogGrace;
    private final Duration applyEndWait;
    private volatile Hook afterChangeCheck;
    private volatile CommitHook beforeCommit;

    @Autowired
    public ChunkApply(DuckLakeWriteChannel channel, ErasureLedger ledger, JoxetteProperties properties) {
        this(channel, ledger, Clock.systemUTC(), WATCHDOG_GRACE, properties.getReroute().getApplyEndWait());
    }

    /**
     * @param watchdogGrace how long a statement may outlive the budget before it is cancelled
     * @param applyEndWait  how long the job waits for the task to start, and to end after the watchdog
     */
    public ChunkApply(DuckLakeWriteChannel channel, ErasureLedger ledger, Clock clock, Duration watchdogGrace,
                      Duration applyEndWait) {
        this.channel = channel;
        this.ledger = ledger;
        this.clock = clock;
        this.watchdogGrace = watchdogGrace;
        this.applyEndWait = applyEndWait;
    }

    /**
     * One chunk's inputs, computed on the job connection.
     *
     * @param sources      the chunk's source messages (payloads of inserted rows)
     * @param plan         the pinned rules' index plan for the topic (null or empty: nothing indexed)
     * @param indexEnabled {@code joxette.index.enabled}
     * @param planSnapshot the snapshot S and the sources were read at (advance it with {@link ApplyOutcome.Applied#snapshotAfter()})
     * @param scope        what the job rewrites (spec 11.2); the statements write only that scope's columns
     */
    public record Input(String topic, DesiredRows.Desired desired, StoredRows stored,
                        List<ChunkSource.SourceMessage> sources, TopicIndexPlan plan, boolean indexEnabled,
                        long planSnapshot, RerouteScope scope) {
        public Input {
            sources = List.copyOf(sources);
            java.util.Objects.requireNonNull(scope, "scope");
        }

        /** Both scopes. */
        public Input(String topic, DesiredRows.Desired desired, StoredRows stored,
                     List<ChunkSource.SourceMessage> sources, TopicIndexPlan plan, boolean indexEnabled,
                     long planSnapshot) {
            this(topic, desired, stored, sources, plan, indexEnabled, planSnapshot, RerouteScope.BOTH);
        }
    }

    /** How the apply ended. Locks may be released once one of these (other than {@link Unfinished}) is returned. */
    public sealed interface ApplyOutcome {
        /**
         * Committed (or nothing to write, then rolled back). {@code snapshotAfter}: the snapshot after the commit (the
         * transaction's snapshot when nothing was written), the job's next plan snapshot; −1 when it could not be read.
         */
        record Applied(ChunkChanges changes, long snapshotAfter) implements ApplyOutcome {}

        /** An in-scope table had rows deleted or updated since the plan snapshot, or it expired: re-plan. */
        record Changed() implements ApplyOutcome {}

        /** Rolled back for the budget; {@code cancelled}: the watchdog cancelled a statement. Halve the chunk. */
        record TooSlow(boolean cancelled) implements ApplyOutcome {}

        /**
         * The apply lost a race to another writer and was rolled back (a DuckLake commit conflict, or a delete file a
         * concurrent flush removed): retry with backoff.
         */
        record Conflict(String message) implements ApplyOutcome {}

        /**
         * The task was still running {@code apply-end-wait} after its statement was cancelled (or the waiting thread was
         * interrupted): keep the locks until {@code ended} completes, then release them.
         */
        record Unfinished(CompletableFuture<ApplyOutcome> ended) implements ApplyOutcome {}
    }

    /** Test seam: runs inside the task's transaction after the change check, on the watched connection. */
    interface Hook {
        void run(Connection conn, Watched watched) throws Exception;
    }

    /** Executes a statement the watchdog can cancel. */
    interface Watched {
        void execute(String sql) throws SQLException;
    }

    void afterChangeCheck(Hook hook) {
        this.afterChangeCheck = hook;
    }

    /** Test seam: runs on the drain after the task marked itself ending, just before {@code COMMIT}. */
    interface CommitHook {
        void run(Run run) throws Exception;
    }

    void beforeCommit(CommitHook hook) {
        this.beforeCommit = hook;
    }

    /**
     * Applies the chunk; the caller holds the chunk's locks.
     *
     * @param budget the task's time budget ({@code pause-max}), measured from the task's start
     * @throws RejectedExecutionException the maintenance queue is full, or the task didn't start within
     *                                    {@code apply-end-wait}: nothing ran (an enqueue failure)
     * @throws IllegalStateException      the write channel is stopped
     * @throws InterruptedException       interrupted before the task started (it is withdrawn and never runs)
     * @throws SQLException               the apply failed for another reason; it was rolled back
     */
    public ApplyOutcome apply(Input input, ReroutePlanner.Chunk chunk, Duration budget)
            throws InterruptedException, SQLException {
        Run run = new Run();
        Hook hook = afterChangeCheck;
        DuckLakeWriteChannel.MaintenanceTask<ApplyOutcome> task = channel.submitMaintenance(
                "re-route " + input.topic() + " chunk at " + chunk.startIdx(),
                conn -> body(conn, run, input, budget, hook));
        return await(task, run, budget);
    }

    // ------------------------------------------------------------------------------------------------------------
    // The job thread: wait, watchdog
    // ------------------------------------------------------------------------------------------------------------

    private ApplyOutcome await(DuckLakeWriteChannel.MaintenanceTask<ApplyOutcome> task, Run run, Duration budget)
            throws InterruptedException, SQLException {
        long startBy = System.nanoTime() + applyEndWait.toNanos();
        while (true) {
            long now = System.nanoTime();
            long wait;
            long started = run.startedAt;
            if (started == 0) {
                if (now - startBy >= 0) {
                    if (task.cancelIfNotStarted()) {
                        throw new RejectedExecutionException("re-route chunk apply did not start within " + applyEndWait);
                    }
                    startBy = now + CANCEL_REPEAT.toNanos();   // it started meanwhile: wait for it to say so
                    continue;
                }
                wait = Math.min(startBy - now, CANCEL_REPEAT.toNanos());
            } else {
                long watchdogAt = started + budget.toNanos() + watchdogGrace.toNanos();
                long giveUpAt = watchdogAt + applyEndWait.toNanos();
                if (now - giveUpAt >= 0) {
                    log.warn("Re-route chunk apply still running {} after its statement was cancelled; its locks are "
                            + "released when it ends", applyEndWait);
                    return new ApplyOutcome.Unfinished(task.result());
                }
                if (now - watchdogAt >= 0) {
                    run.cancel();
                    wait = CANCEL_REPEAT.toNanos();
                } else {
                    wait = watchdogAt - now;
                }
            }
            try {
                return task.result().get(wait, TimeUnit.NANOSECONDS);
            } catch (TimeoutException e) {
                // next round
            } catch (InterruptedException e) {
                if (task.cancelIfNotStarted()) throw e;
                run.cancel();
                Thread.currentThread().interrupt();
                return new ApplyOutcome.Unfinished(task.result());
            } catch (ExecutionException e) {
                Throwable cause = e.getCause();
                if (cause instanceof SQLException se) throw se;
                if (cause instanceof RuntimeException re) throw re;
                if (cause instanceof Error err) throw err;
                throw new SQLException("re-route chunk apply failed", cause);
            }
        }
    }

    /** One apply's state shared by the drain (task) and the job thread (watchdog). */
    static final class Run {
        volatile long startedAt;
        volatile boolean cancelRequested;
        /**
         * Set (through {@link #markEnding}) before the task's {@code COMMIT} or final rollback: no cancel may land on
         * them.
         */
        volatile boolean ending;
        final AtomicReference<Statement> current = new AtomicReference<>();
        /** How often the watchdog (or an interrupt) asked to cancel, whether or not it was too late (tests). */
        final java.util.concurrent.atomic.AtomicInteger cancelCalls = new java.util.concurrent.atomic.AtomicInteger();

        /**
         * The check of {@link #ending} and the interrupt happen under this object's monitor, and {@link #markEnding}
         * takes it too: once {@code markEnding} returns, no cancel issued before it can still reach the connection
         * (DuckDB's interrupt is per connection, so a late one would hit whatever runs next, {@code COMMIT} included).
         */
        void cancel() {
            cancelCalls.incrementAndGet();
            synchronized (this) {
                if (ending) return;
                cancelRequested = true;
                Statement st = current.get();
                if (st == null) return;
                try {
                    st.cancel();   // DuckDB interrupt, only while this statement executes
                } catch (SQLException | RuntimeException ignored) {
                    // finished meanwhile, or the connection is gone
                }
            }
        }

        synchronized void markEnding() {
            ending = true;
        }

        /** {@code conn} with every statement registered in {@link #current} while it executes. */
        Connection watch(Connection conn) {
            return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(),
                    new Class<?>[]{Connection.class}, (proxy, m, args) -> {
                        Object r = invoke(conn, m, args);
                        if (r instanceof PreparedStatement ps) return watch(ps, PreparedStatement.class);
                        if (r instanceof Statement st) return watch(st, Statement.class);
                        return r;
                    });
        }

        private <S extends Statement> S watch(S statement, Class<S> type) {
            return type.cast(Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{type},
                    (proxy, m, args) -> {
                        if (!m.getName().startsWith("execute")) return invoke(statement, m, args);
                        if (cancelRequested) throw new SQLException("re-route chunk apply cancelled by its watchdog");
                        current.set(statement);
                        try {
                            return invoke(statement, m, args);
                        } finally {
                            current.set(null);
                        }
                    }));
        }

        private static Object invoke(Object target, Method m, Object[] args) throws Throwable {
            try {
                return m.invoke(target, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
        }
    }

    // ------------------------------------------------------------------------------------------------------------
    // The task, on the drain VT
    // ------------------------------------------------------------------------------------------------------------

    private ApplyOutcome body(Connection raw, Run run, Input in, Duration budget, Hook hook) throws SQLException {
        run.startedAt = System.nanoTime();
        Deadline deadline = Deadline.in(budget);
        Connection conn = run.watch(raw);
        try {
            execute(conn, "BEGIN TRANSACTION");
            if (ChangeCheck.changedSince(conn, in.planSnapshot(), inScopeTables(in))) {
                return end(raw, run, new ApplyOutcome.Changed());
            }
            if (hook != null) {
                hook.run(conn, sql -> execute(conn, sql));
            }
            long txnSnapshot = currentSnapshot(conn);
            Skips skips = readSkips(conn, in);
            ChunkChanges changes = ChunkDiff.of(in.desired(), in.stored(), skips, in.scope());
            if (changes.isEmpty()) {
                return end(raw, run, new ApplyOutcome.Applied(changes, txnSnapshot));
            }
            List<Step> steps = steps(in, changes, skips);
            long writesStarted = System.nanoTime();
            for (int i = 0; i <= steps.size(); i++) {
                if (!fits(deadline, writesStarted, i, steps.size() + 1 - i)) {
                    log.debug("Re-route chunk of {} too slow for its {} budget after {} of {} statements",
                            in.topic(), budget, i, steps.size() + 1);
                    return end(raw, run, new ApplyOutcome.TooSlow(false));
                }
                if (i == steps.size()) break;
                steps.get(i).run(conn);
            }
            run.markEnding();   // from here no cancel reaches the connection: COMMIT runs to its end
            // A cancel that got in before it (the watchdog fired during the last write) wins: roll back, never commit
            // on a connection an interrupt may have reached
            if (run.cancelRequested) return end(raw, run, new ApplyOutcome.TooSlow(true));
            CommitHook commitHook = beforeCommit;
            if (commitHook != null) commitHook.run(run);
            execute(raw, "COMMIT");
            log.debug("Re-route chunk of {} applied: {}", in.topic(), changes.counts());
            return new ApplyOutcome.Applied(changes, snapshotAfterCommit(raw));
        } catch (RollbackFailed e) {
            throw e;   // the transaction may still be open: fail the task, so runOn rolls back again
        } catch (Exception e) {
            run.markEnding();
            try {
                rollback(raw);
            } catch (RollbackFailed rf) {
                rf.addSuppressed(e);
                throw rf;
            }
            if (run.cancelRequested) return new ApplyOutcome.TooSlow(true);
            if (isRetryableConflict(e)) return new ApplyOutcome.Conflict(e.getMessage());
            if (e instanceof SQLException se) throw se;
            if (e instanceof RuntimeException re) throw re;
            throw new SQLException("re-route chunk apply failed", e);
        }
    }

    /**
     * A race lost to another writer, rolled back and safe to run again: a DuckLake commit conflict, or a delete file a
     * concurrent {@code ducklake_flush_inlined_data} removed while this transaction read the snapshot listing it (the
     * lock-free flushes of compaction runs and rebuilds). {@link ChangeCheck} ignores flushes and confirms flushed
     * deletes, so the retry re-checks correctly.
     */
    static boolean isRetryableConflict(Throwable e) {
        return DuckDbErrors.isCommitConflict(e) || DuckDbErrors.isRemovedDeleteFile(e);
    }

    /** Whether {@code left} more statements fit what is left of the budget at the pace of the {@code done} ones. */
    private static boolean fits(Deadline deadline, long writesStarted, int done, int left) {
        if (deadline.expired()) return false;
        if (done == 0) return true;
        long perStatement = (System.nanoTime() - writesStarted) / done;
        return perStatement * left <= deadline.remainingNanos();
    }

    private ApplyOutcome end(Connection raw, Run run, ApplyOutcome outcome) throws RollbackFailed {
        run.markEnding();
        rollback(raw);
        return outcome;
    }

    /**
     * The task's transaction could not be rolled back: it may still be open on the drain connection. Thrown out of the
     * task (never turned into an outcome), so {@code MaintenanceTask.runOn} rolls back again before the drain goes on
     * and the job sees a failure.
     */
    static final class RollbackFailed extends SQLException {
        RollbackFailed(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /** Rolls back the connection; a test seam makes it fail. */
    interface Rollback {
        void run(Connection conn) throws SQLException;
    }

    private volatile Rollback rollbackAction = Connection::rollback;

    void rollbackAction(Rollback action) {
        this.rollbackAction = action;
    }

    private static Set<String> inScopeTables(Input in) {
        Set<String> tables = new TreeSet<>();
        if (!in.stored().entityOnly()) tables.add(generalTable(in.topic()));
        for (String type : in.stored().routedTypes()) tables.add(entityTable(type));
        for (String type : in.stored().extraSourceTypes()) tables.add(entityTable(type));
        return tables;
    }

    /** Spec 11.7/11.8/11.6 inputs, read in the transaction on the drain connection after the caller's locks. */
    private Skips readSkips(Connection conn, Input in) throws SQLException {
        Instant now = clock.instant();
        Map<String, Set<String>> erased = new HashMap<>();
        Map<String, Instant> cutoffs = new HashMap<>();
        Map<String, Instant> truncations = new HashMap<>();
        Set<String> variant = new TreeSet<>();
        Map<String, Set<String>> ids = in.desired().entityRows().stream().collect(Collectors.groupingBy(
                DesiredRows.DesiredEntityRow::type, Collectors.mapping(DesiredRows.DesiredEntityRow::entityId,
                        Collectors.toSet())));
        for (String type : new TreeSet<>(in.stored().routedTypes())) {
            Set<String> candidates = ids.getOrDefault(type, Set.of());
            if (!candidates.isEmpty()) erased.put(type, ledger.erasedAmong(conn, type, candidates));
            RetentionService.entityRetentionCutoff(conn, type, now).ifPresent(c -> cutoffs.put(type, c));
            ErasureLedger.latestTruncation(conn, type).ifPresent(t -> truncations.put(type, t));
            if (MetadataColumn.of(conn, entityTable(type)) == MetadataColumn.VARIANT) variant.add(type);
        }
        TopicIndexPlan plan = in.plan();
        boolean write = in.indexEnabled() && plan != null && !plan.isEmpty()
                && IndexedTopics.stampWritten(conn, plan.stamp());
        boolean generalVariant = false;
        boolean generalIx = false;
        if (!in.stored().entityOnly()) {
            String general = generalTable(in.topic());
            generalVariant = MetadataColumn.of(conn, general) == MetadataColumn.VARIANT;
            generalIx = MetadataColumn.hasColumn(conn, general, SchemaManager.IX_STAMP_COLUMN);
        }
        return new Skips(erased, cutoffs, truncations, new MetadataRule(write, generalVariant, generalIx, variant));
    }

    // ------------------------------------------------------------------------------------------------------------
    // Statements
    // ------------------------------------------------------------------------------------------------------------

    private interface Step {
        void run(Connection conn) throws SQLException;
    }

    /** Deletes, inserts (one per type), updates (one per type), then the general rows. */
    private static List<Step> steps(Input in, ChunkChanges changes, Skips skips) {
        String schema = skips.metadata().write() ? in.plan().schema() : null;
        Map<Position, KafkaMessage> payloads = new HashMap<>();
        for (ChunkSource.SourceMessage s : in.sources()) payloads.put(s.pos(), s.msg());
        List<Step> steps = new ArrayList<>();
        byType(changes.deletes(), EntityDelete::type).forEach((type, rows) ->
                steps.add(conn -> deleteEntityRows(conn, in.topic(), type, rows)));
        byType(changes.inserts(), EntityInsert::type).forEach((type, rows) ->
                steps.add(conn -> insertEntityRows(conn, in.topic(), type, rows, payloads,
                        slot(skips.metadata().variantEntityTypes().contains(type), schema))));
        byType(changes.updates(), EntityUpdate::type).forEach((type, rows) ->
                steps.add(conn -> updateEntityRows(conn, in.topic(), type, rows, in.scope().index()
                        ? slot(skips.metadata().variantEntityTypes().contains(type), schema) : null)));
        if (!changes.generalUpdates().isEmpty()) {
            steps.add(conn -> updateGeneralRows(conn, in.topic(), changes.generalUpdates(), in.scope().messageTypes(),
                    in.scope().index() ? slot(skips.metadata().generalVariant(), schema) : null,
                    in.scope().index() && skips.metadata().generalIxStamp()));
        }
        return steps;
    }

    private static String slot(boolean variant, String schema) {
        return MetadataColumn.slotSql(variant ? MetadataColumn.VARIANT : MetadataColumn.OTHER, schema);
    }

    private static <T> Map<String, List<T>> byType(List<T> rows, Function<T, String> type) {
        Map<String, List<T>> out = new LinkedHashMap<>();
        for (T row : rows) out.computeIfAbsent(type.apply(row), t -> new ArrayList<>()).add(row);
        return out;
    }

    private static final String TS = "make_timestamptz(CAST(? AS BIGINT))";

    private static void deleteEntityRows(Connection conn, String topic, String type, List<EntityDelete> rows)
            throws SQLException {
        String table = entityTable(type);
        List<EntityDelete> distinct = List.copyOf(new LinkedHashSet<>(rows));
        StringBuilder sql = new StringBuilder("DELETE FROM lake.main.").append(table)
                .append(" WHERE topic = ? AND kafka_timestamp >= ").append(TS).append(" AND kafka_timestamp <= ")
                .append(TS).append(" AND EXISTS (SELECT 1 FROM (VALUES ");
        for (int i = 0; i < distinct.size(); i++) {
            if (i > 0) sql.append(", ");
            sql.append("(CAST(? AS INTEGER), CAST(? AS BIGINT), CAST(? AS BIGINT), CAST(? AS VARCHAR),"
                    + " CAST(? AS INTEGER), CAST(? AS BIGINT))");
        }
        sql.append(") AS d(p, o, ts, id, b, rec) WHERE d.p = ").append(table).append(".kafka_partition AND d.o = ")
                .append(table).append(".kafka_offset AND d.ts = epoch_us(").append(table).append(".kafka_timestamp)")
                .append(" AND d.id = ").append(table).append(".entity_id AND d.b = ").append(table).append(".bucket")
                .append(" AND d.rec = epoch_us(").append(table).append(".recorded_at))");
        try (PreparedStatement ps = conn.prepareStatement(sql.toString())) {
            int i = 1;
            ps.setString(i++, topic);
            ps.setLong(i++, distinct.stream().mapToLong(r -> r.pos().micros()).min().orElseThrow());
            ps.setLong(i++, distinct.stream().mapToLong(r -> r.pos().micros()).max().orElseThrow());
            for (EntityDelete r : distinct) {
                ps.setInt(i++, r.pos().partition());
                ps.setLong(i++, r.pos().offset());
                ps.setLong(i++, r.pos().micros());
                ps.setString(i++, r.entityId());
                ps.setInt(i++, r.bucket());
                ps.setLong(i++, micros(r.recordedAt()));
            }
            ps.executeUpdate();
        }
    }

    /** One INSERT per type, rows in (bucket, entity_id, kafka_timestamp, recorded_at) order, as the writers bind. */
    private static void insertEntityRows(Connection conn, String topic, String type, List<EntityInsert> rows,
                                         Map<Position, KafkaMessage> payloads, String slot) throws SQLException {
        StringBuilder sql = new StringBuilder("INSERT INTO lake.main.").append(entityTable(type))
                .append(" (recorded_at, entity_id, bucket, message_type, topic, kafka_offset, kafka_partition,"
                        + " kafka_timestamp, kafka_key, kafka_value, metadata, headers)"
                        + " SELECT recorded_at, entity_id, bucket, message_type, topic, kafka_offset, kafka_partition,"
                        + " kafka_timestamp, kafka_key, kafka_value, ").append(slot).append(", headers FROM (VALUES ");
        for (int i = 0; i < rows.size(); i++) {
            KafkaMessage msg = payload(payloads, rows.get(i).pos());
            if (i > 0) sql.append(", ");
            sql.append('(').append(TS).append(", CAST(? AS VARCHAR), CAST(? AS INTEGER), CAST(? AS VARCHAR),"
                    + " CAST(? AS VARCHAR), CAST(? AS BIGINT), CAST(? AS INTEGER), ").append(TS)
                    .append(", CAST(? AS BLOB), CAST(? AS BLOB), CAST(? AS VARCHAR), ")
                    .append(CassetteBatchWriter.headersToStructLiteral(msg.headers())).append(')');
        }
        sql.append(") AS v(recorded_at, entity_id, bucket, message_type, topic, kafka_offset, kafka_partition,"
                + " kafka_timestamp, kafka_key, kafka_value, md, headers)"
                + " ORDER BY bucket, entity_id, kafka_timestamp, recorded_at");
        try (PreparedStatement ps = conn.prepareStatement(sql.toString())) {
            int i = 1;
            for (EntityInsert r : rows) {
                KafkaMessage msg = payload(payloads, r.pos());
                ps.setLong(i++, micros(r.recordedAt()));
                ps.setString(i++, r.entityId());
                ps.setInt(i++, r.bucket());
                setNullable(ps, i++, r.messageType());
                ps.setString(i++, topic);
                ps.setLong(i++, r.pos().offset());
                ps.setInt(i++, r.pos().partition());
                ps.setLong(i++, r.pos().micros());
                setBytes(ps, i++, CassetteBatchWriter.keyBytes(msg.key()));
                setBytes(ps, i++, msg.value());
                setNullable(ps, i++, r.metadataJson());
            }
            ps.executeUpdate();
        }
    }

    /** @param slot the metadata expression, or null to leave {@code metadata} alone (scope {@code messageTypes} only) */
    private static void updateEntityRows(Connection conn, String topic, String type, List<EntityUpdate> rows,
                                         String slot) throws SQLException {
        String table = entityTable(type);
        StringBuilder sql = new StringBuilder("UPDATE lake.main.").append(table)
                .append(" SET message_type = v.mt").append(slot == null ? "" : ", metadata = " + slot)
                .append(" FROM (VALUES ");
        for (int i = 0; i < rows.size(); i++) {
            if (i > 0) sql.append(", ");
            sql.append("(CAST(? AS INTEGER), CAST(? AS BIGINT), CAST(? AS BIGINT), CAST(? AS VARCHAR),"
                    + " CAST(? AS INTEGER), CAST(? AS VARCHAR), CAST(? AS VARCHAR))");
        }
        sql.append(") AS v(p, o, ts, id, b, mt, md) WHERE ").append(table).append(".topic = ? AND ").append(table)
                .append(".kafka_timestamp >= ").append(TS).append(" AND ").append(table).append(".kafka_timestamp <= ")
                .append(TS).append(" AND ").append(table).append(".kafka_partition = v.p AND ").append(table)
                .append(".kafka_offset = v.o AND epoch_us(").append(table).append(".kafka_timestamp) = v.ts AND ")
                .append(table).append(".entity_id = v.id AND ").append(table).append(".bucket = v.b");
        try (PreparedStatement ps = conn.prepareStatement(sql.toString())) {
            int i = 1;
            for (EntityUpdate r : rows) {
                ps.setInt(i++, r.pos().partition());
                ps.setLong(i++, r.pos().offset());
                ps.setLong(i++, r.pos().micros());
                ps.setString(i++, r.entityId());
                ps.setInt(i++, r.bucket());
                setNullable(ps, i++, r.messageType());
                setNullable(ps, i++, r.metadataJson());
            }
            ps.setString(i++, topic);
            ps.setLong(i++, rows.stream().mapToLong(r -> r.pos().micros()).min().orElseThrow());
            ps.setLong(i, rows.stream().mapToLong(r -> r.pos().micros()).max().orElseThrow());
            ps.executeUpdate();
        }
    }

    /**
     * @param messageType whether {@code message_type} is written (scope {@code messageTypes})
     * @param slot        the metadata expression, or null to leave {@code metadata} (and {@code ix_stamp}) alone
     */
    private static void updateGeneralRows(Connection conn, String topic, List<GeneralUpdate> rows, boolean messageType,
                                          String slot, boolean ixStamp) throws SQLException {
        String table = generalTable(topic);
        List<String> sets = new ArrayList<>();
        if (messageType) sets.add("message_type = v.mt");
        if (slot != null) sets.add("metadata = " + slot);
        if (ixStamp) sets.add(SchemaManager.IX_STAMP_COLUMN + " = v.ix");
        StringBuilder sql = new StringBuilder("UPDATE lake.main.").append(table)
                .append(" SET ").append(String.join(", ", sets)).append(" FROM (VALUES ");
        for (int i = 0; i < rows.size(); i++) {
            if (i > 0) sql.append(", ");
            sql.append("(CAST(? AS INTEGER), CAST(? AS BIGINT), CAST(? AS BIGINT), CAST(? AS VARCHAR),"
                    + " CAST(? AS VARCHAR), CAST(? AS VARCHAR))");
        }
        sql.append(") AS v(p, o, ts, mt, md, ix) WHERE ").append(table).append(".kafka_timestamp >= ").append(TS)
                .append(" AND ").append(table).append(".kafka_timestamp <= ").append(TS).append(" AND ").append(table)
                .append(".kafka_partition = v.p AND ").append(table).append(".kafka_offset = v.o AND epoch_us(")
                .append(table).append(".kafka_timestamp) = v.ts");
        try (PreparedStatement ps = conn.prepareStatement(sql.toString())) {
            int i = 1;
            for (GeneralUpdate r : rows) {
                ps.setInt(i++, r.pos().partition());
                ps.setLong(i++, r.pos().offset());
                ps.setLong(i++, r.pos().micros());
                setNullable(ps, i++, r.messageType());
                setNullable(ps, i++, r.metadataJson());
                setNullable(ps, i++, r.ixStamp());
            }
            ps.setLong(i++, rows.stream().mapToLong(r -> r.pos().micros()).min().orElseThrow());
            ps.setLong(i, rows.stream().mapToLong(r -> r.pos().micros()).max().orElseThrow());
            ps.executeUpdate();
        }
    }

    // ------------------------------------------------------------------------------------------------------------

    private static KafkaMessage payload(Map<Position, KafkaMessage> payloads, Position pos) {
        KafkaMessage msg = payloads.get(pos);
        if (msg == null) throw new IllegalStateException("no source message at " + pos + " for an inserted row");
        return msg;
    }

    private static void execute(Connection conn, String sql) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }

    private static long currentSnapshot(Connection conn) throws SQLException {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery("SELECT id FROM lake.current_snapshot()")) {
            rs.next();
            return rs.getLong(1);
        }
    }

    /** Read on the raw connection, never cancelled: the commit has happened, whatever this read does. */
    private static long snapshotAfterCommit(Connection raw) {
        try {
            return currentSnapshot(raw);
        } catch (SQLException e) {
            log.warn("Re-route chunk committed but its snapshot could not be read: {}", e.getMessage());
            return -1;
        }
    }

    /**
     * Rolls back the task's transaction, if any; a second try covers a stray interrupt landing on the first. Throws
     * {@link RollbackFailed} when neither attempt is confirmed, so the open transaction is never left behind silently.
     */
    private void rollback(Connection raw) throws RollbackFailed {
        SQLException last = null;
        for (int attempt = 0; attempt < 2; attempt++) {
            try {
                rollbackAction.run(raw);
                return;
            } catch (SQLException e) {
                if (String.valueOf(e.getMessage()).contains("no transaction is active")) return;
                if (last != null) e.addSuppressed(last);
                last = e;
            }
        }
        throw new RollbackFailed("re-route chunk apply could not roll back its transaction: " + last.getMessage(), last);
    }

    private static void setNullable(PreparedStatement ps, int i, String value) throws SQLException {
        if (value == null) ps.setNull(i, Types.VARCHAR);
        else ps.setString(i, value);
    }

    private static void setBytes(PreparedStatement ps, int i, byte[] value) throws SQLException {
        if (value == null) ps.setNull(i, Types.BLOB);
        else ps.setBytes(i, value);
    }

    static long micros(Instant t) {
        return t.getEpochSecond() * 1_000_000L + t.getNano() / 1_000;
    }

    static String generalTable(String topic) {
        return "general_" + SchemaManager.normalize(topic);
    }

    static String entityTable(String type) {
        SchemaManager.validateEntityType(type);
        return "entity_" + type;
    }
}
