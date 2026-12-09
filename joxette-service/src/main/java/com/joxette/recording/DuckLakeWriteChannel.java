package com.joxette.recording;

import com.joxette.config.JoxetteProperties;
import com.joxette.db.DuckDbErrors;
import com.joxette.db.DuckDbSession;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.telemetry.PipelineObservations;
import com.softwaremill.jox.Channel;
import com.softwaremill.jox.ChannelClosed;
import com.softwaremill.jox.ChannelClosedException;
import com.softwaremill.jox.Select;
import io.micrometer.core.instrument.Counter;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import jakarta.annotation.PostConstruct;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * Serializes all DuckDB writes through a single virtual thread.
 *
 * <p>DuckDB allows only one writer at a time on a single connection. This component
 * owns the entire write path: every {@link WriteBatch} from every per-topic
 * {@link TopicRecorder} is enqueued on a bounded Jox channel and drained by a
 * dedicated virtual thread that holds the shared writer instances.
 *
 * <p>The bounded channel capacity is the backpressure valve: when full,
 * {@link #submit(WriteBatch)} blocks the calling Jox flow step, which slows Kafka
 * consumption and increases consumer lag rather than growing in-process buffers.
 *
 * <p>Upstream coalescing is handled by {@code Flow.batchWeighted} in
 * {@link TopicRecorder} before batches reach this channel, so the drain VT
 * already receives pre-merged batches when the writer is the bottleneck.
 *
 * <p>Reads (replay queries) are NOT routed through this write channel — they never
 * enqueue onto {@code Channel<WriteBatch>}. They still execute a separate
 * {@code Statement} on the shared connection, but that execution is wrapped in
 * {@code synchronized(duckDB)} exactly like the drain loop here, so reads and writes
 * (and reads and other reads) never run concurrently against the native handle.
 */
@Component
public class DuckLakeWriteChannel {

    private static final Logger log = LoggerFactory.getLogger(DuckLakeWriteChannel.class);

    enum SinkState { HEALTHY, DEGRADED, FAILED }

    private final Connection duckDbConnection;
    private final int capacity;
    private final CassetteRecordingBus bus;
    private final long writeRetryInitialMs;
    private final double writeRetryMultiplier;
    private final long writeRetryMaxMs;
    private final int writeRetryMaxAttempts;
    private final int quarantineAfterAttempts;

    private final AtomicReference<SinkState> sinkState = new AtomicReference<>(SinkState.HEALTHY);
    /** Callback invoked by drain VT when max retries are exhausted — signals actor to restart. */
    private volatile Consumer<Throwable> failureCallback;

    private Channel<WriteBatch> channel;
    /**
     * Lake maintenance that must not interleave with this process's appends (a GDPR erasure's scrub + delete): the
     * drain VT takes these ahead of the next batch and runs them on {@link #maintenanceConnection}. Never marked done
     * while the drain runs (a done clause ends a Jox select), only after the loop exits, when leftovers are failed.
     */
    private final Channel<MaintenanceTask<?>> maintenanceChannel = Channel.newBufferedChannel(16);
    /** The drain VT's own duplicate() for maintenance tasks; its monitor is never the shared connection's. */
    private Connection maintenanceConnection;
    private Thread drainThread;
    /**
     * Dispatches {@link CassetteRecordingBus#publish} off the drain VT so a slow
     * or blocked follow-subscriber can never delay the next batch's write. Bus
     * delivery is best-effort fanout for {@code follow=true} subscribers — it must
     * never sit on the write-serialization critical path that every recorder blocks
     * on in {@link #submit(WriteBatch)}.
     *
     * <p>Backed by a single persistent virtual thread (not a per-task executor):
     * {@code newVirtualThreadPerTaskExecutor()} gives no relative-order guarantee
     * across independently-scheduled tasks (confirmed empirically — see task
     * review), which would let same-topic {@code follow=true} deliveries arrive
     * out of cursor order. A single worker draining an internal FIFO queue keeps
     * publishes for the same topic strictly in submission order while still
     * running off the write-serialization critical path.
     */
    private final ExecutorService busPublishExecutor =
            Executors.newSingleThreadExecutor(Thread.ofVirtual().factory());

    /**
     * Tracks in-flight {@link WriteBatch}es by their completion future.
     * Used by {@link #awaitDrain(Set)} to block until batches for specific
     * partitions have been written.
     */
    private final Set<WriteBatch> inFlight = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean stopped = new AtomicBoolean(false);
    /**
     * Tracks consecutive non-retryable failures per "poison batch" identity (see
     * {@link #batchIdentity(WriteBatch)}) so a deterministically-failing batch can
     * be quarantined instead of looping forever across actor restarts. Only ever
     * touched by the single drain VT — no synchronization needed.
     */
    private final Map<String, Integer> nonTransientFailureCounts = new HashMap<>();
    /** topic → {@code joxette.write.commit_conflicts}. */
    private final Map<String, Counter> commitConflictCounters = new ConcurrentHashMap<>();

    /**
     * Prompt retries of a batch that lost a DuckLake commit race (another transaction deleted from or updated the table
     * it appends to), before the failure takes the normal transient path: up to this many lost races per batch, within
     * {@link #COMMIT_CONFLICT_BUDGET}, with jittered sleeps of at most {@link #COMMIT_CONFLICT_MAX_SLEEP_MS}. A conflict
     * means another transaction made progress, never an outage: the sink state does not change while retrying.
     */
    static final int COMMIT_CONFLICT_MAX_ATTEMPTS = 20;
    static final Duration COMMIT_CONFLICT_BUDGET = Duration.ofSeconds(5);
    static final long COMMIT_CONFLICT_MAX_SLEEP_MS = 200;
    private volatile int commitConflictMaxAttempts = COMMIT_CONFLICT_MAX_ATTEMPTS;
    private volatile Duration commitConflictBudget = COMMIT_CONFLICT_BUDGET;
    /** Why the sink is DEGRADED, for {@link SinkDegradedException}'s message. */
    private volatile String degradedReason = "object store unreachable";
    /** Runs each general INSERT; a test seam for injecting failures (set before {@link #start()}). */
    private CassetteBatchWriter.Execution generalWriteExecution = PreparedStatement::executeUpdate;

    void setGeneralWriteExecution(CassetteBatchWriter.Execution execution) {
        this.generalWriteExecution = execution;
    }

    /** Test seam: the commit-conflict retry budget. */
    void setCommitConflictBudget(int maxAttempts, Duration budget) {
        this.commitConflictMaxAttempts = maxAttempts;
        this.commitConflictBudget = budget;
    }

    /** How long {@link #submitMaintenance} waits for a free slot before failing fast. */
    static final Duration MAINTENANCE_ENQUEUE_TIMEOUT = Duration.ofSeconds(1);
    /**
     * {@code http_timeout} (seconds) of the maintenance connection: maintenance callers wait about 30 s, so a wedged
     * object-storage call must give up in that range rather than hold the drain (and every recorder) indefinitely.
     */
    static final int MAINTENANCE_HTTP_TIMEOUT_SECONDS = 30;

    public DuckLakeWriteChannel(Connection duckDbConnection,
                                 JoxetteProperties properties,
                                 CassetteRecordingBus bus,
                                 JoxetteMetrics joxetteMetrics) {
        this.duckDbConnection = duckDbConnection;
        this.capacity = properties.getThreading().getWriteChannelCapacity();
        this.writeRetryInitialMs = properties.getThreading().getWriteRetryInitialMs();
        this.writeRetryMultiplier = properties.getThreading().getWriteRetryMultiplier();
        this.writeRetryMaxMs = properties.getThreading().getWriteRetryMaxMs();
        this.writeRetryMaxAttempts = properties.getThreading().getWriteRetryMaxAttempts();
        this.quarantineAfterAttempts = properties.getThreading().getQuarantineAfterAttempts();
        this.bus = bus;
        this.joxetteMetrics = joxetteMetrics;
        this.index = properties.getIndex();
    }

    /** {@code joxette.index.*} settings: rows are counted only while the index is enabled. */
    private final JoxetteProperties.Index index;
    /** topic + outcome → {@code joxette.index.rows} counter. */
    private final Map<String, Counter> indexRowCounters = new ConcurrentHashMap<>();

    private final JoxetteMetrics joxetteMetrics;

    private volatile ObservationRegistry observationRegistry = ObservationRegistry.NOOP;

    @Autowired(required = false)
    public void setObservationRegistry(ObservationRegistry observationRegistry) {
        this.observationRegistry = observationRegistry;
    }

    /**
     * Starts the drain VT. Called once by Spring ({@code @PostConstruct}); public so tests outside the package can
     * start a channel they build. A second call throws.
     */
    @PostConstruct
    public synchronized void start() throws SQLException {
        if (drainThread != null) {
            throw new IllegalStateException("DuckLakeWriteChannel already started");
        }
        channel = Channel.newBufferedChannel(capacity);
        joxetteMetrics.registerWriteChannelDepthGauge(() -> inFlight.size());
        joxetteMetrics.registerSinkStateGauge(() -> sinkStateOrdinal(sinkState.get()));
        WriterSet writers = new WriterSet(duckDbConnection, generalWriteExecution);
        maintenanceConnection = duckDbConnection.unwrap(org.duckdb.DuckDBConnection.class).duplicate();
        try (java.sql.Statement set = maintenanceConnection.createStatement()) {
            // SET is per connection (as for the stream timeline's and reconciliation's duplicates)
            set.execute("SET http_timeout = " + MAINTENANCE_HTTP_TIMEOUT_SECONDS);
        }
        drainThread = Thread.ofVirtual()
                .name("joxette-write-drain")
                .start(() -> drain(writers));
        log.info("DuckLakeWriteChannel started (capacity={})", capacity);
    }

    public void stop() {
        if (!stopped.compareAndSet(false, true)) {
            return;
        }
        if (channel != null) {
            channel.done();
        }
        if (drainThread != null) {
            try {
                drainThread.join(10_000);
                if (drainThread.isAlive()) {
                    log.warn("Write drain thread did not stop within 10 s; interrupting");
                    drainThread.interrupt();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        busPublishExecutor.shutdown();
        try {
            if (!busPublishExecutor.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS)) {
                log.warn("Bus-publish executor did not stop within 5 s; forcing shutdown");
                busPublishExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            busPublishExecutor.shutdownNow();
        }
        log.info("DuckLakeWriteChannel stopped");
    }

    /** Registers the callback invoked when the drain VT exhausts max retries. */
    public void setFailureCallback(Consumer<Throwable> callback) {
        this.failureCallback = callback;
    }

    /** Returns the current sink health state. */
    public SinkState getSinkState() {
        return sinkState.get();
    }

    /** Returns true when the sink is healthy and accepting writes. */
    public boolean isHealthy() {
        return sinkState.get() == SinkState.HEALTHY;
    }

    /**
     * Resets a FAILED sink back to HEALTHY. Called by the actor supervisor after
     * restarting the sink — clears the failure state so consumers can resume.
     */
    public void resetSinkState() {
        SinkState prev = sinkState.getAndSet(SinkState.HEALTHY);
        if (prev != SinkState.HEALTHY) {
            log.info("DuckLakeWriteChannel: sink state reset to HEALTHY (was {})", prev);
        }
    }

    /**
     * Enqueues a batch and blocks until the drain VT has written it.
     *
     * <p>Throws {@link SinkDegradedException} immediately if the sink is in DEGRADED
     * state — callers must pause consumption and wait for {@link #isHealthy()} rather
     * than re-submitting. The batch is NOT enqueued in this case.
     *
     * <p>Blocking is intentional: it propagates backpressure into the Jox flow
     * pipeline so fast Kafka consumers do not outrun the DuckDB write path.
     */
    public WriteResult submit(WriteBatch batch) throws InterruptedException {
        SinkState state = sinkState.get();
        if (state == SinkState.DEGRADED) {
            throw new SinkDegradedException("Sink is DEGRADED (" + degradedReason + ") for topic " + batch.topic());
        }
        if (state == SinkState.FAILED) {
            throw new SinkDegradedException("Sink is FAILED (max retries exhausted) for topic " + batch.topic());
        }
        inFlight.add(batch);
        try {
            channel.send(batch);
        } catch (ChannelClosedException e) {
            inFlight.remove(batch);
            throw new IllegalStateException(
                    "Write channel is closed; cannot accept batch for topic " + batch.topic(), e);
        }
        try {
            return batch.result().join();
        } catch (java.util.concurrent.CompletionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException re) throw re;
            throw new RuntimeException("Write failed for topic " + batch.topic(), cause);
        } finally {
            inFlight.remove(batch);
        }
    }

    /**
     * Blocks until all in-flight batches whose partition set intersects
     * {@code revokedPartitions} have been written by the drain VT.
     *
     * <p>Pass {@code null} to drain all in-flight batches (classic protocol path).
     */
    public void awaitDrain(Collection<TopicPartition> revokedPartitions) {
        for (WriteBatch batch : inFlight) {
            boolean relevant = revokedPartitions == null
                    || batch.partitions().stream().anyMatch(revokedPartitions::contains);
            if (relevant) {
                try {
                    batch.result().join();
                } catch (Exception ignored) {
                }
            }
        }
    }

    // -----------------------------------------------------------------------
    // Drain loop
    // -----------------------------------------------------------------------

    private void drain(WriterSet writers) {
        try {
            while (true) {
                Object received;
                try {
                    // Maintenance first: it waits at most for the batch being written, never behind the queue.
                    received = Select.selectOrClosed(maintenanceChannel.receiveClause(), channel.receiveClause());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    log.info("Write drain thread interrupted; exiting");
                    break;
                }
                if (received instanceof ChannelClosed) {
                    log.debug("Write channel closed; drain loop exiting");
                    break;
                }
                if (received instanceof MaintenanceTask<?> task) {
                    runMaintenance(task);
                } else {
                    processBatch((WriteBatch) received, writers);
                }
            }
        } finally {
            failPendingMaintenance();
            writers.closeAll();
            try {
                if (maintenanceConnection != null) maintenanceConnection.close();
            } catch (SQLException e) {
                log.warn("Error closing the maintenance connection: {}", e.getMessage());
            }
            log.info("Write drain loop finished");
        }
    }

    /**
     * Runs one maintenance task. Whatever it throws completes its own future (exceptionally) and the drain goes on to
     * the next batch: a task's {@link Error} (an assertion, a {@link StackOverflowError}, a linkage error) must not stop
     * recording. Only a {@link VirtualMachineError} other than {@link StackOverflowError} (out of memory, an internal
     * JVM error) is rethrown and ends the drain, since nothing can be trusted to work after it.
     */
    private void runMaintenance(MaintenanceTask<?> task) {
        try {
            task.runOn(maintenanceConnection);
        } catch (VirtualMachineError fatal) {
            if (!(fatal instanceof StackOverflowError)) throw fatal;
            log.error("Maintenance task '{}' failed; the drain carries on", task.description, fatal);
        } catch (Throwable t) {
            log.error("Maintenance task '{}' failed; the drain carries on", task.description, t);
        }
    }

    private void failPendingMaintenance() {
        maintenanceChannel.done();
        while (true) {
            Object leftover;
            try {
                leftover = maintenanceChannel.receiveOrClosed();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            if (!(leftover instanceof MaintenanceTask<?> task)) return;
            task.fail(new IllegalStateException("Write channel stopped before '" + task.description + "' ran"));
        }
    }

    // -----------------------------------------------------------------------
    // Maintenance tasks
    // -----------------------------------------------------------------------

    /**
     * Queues {@code work} to run on the drain VT between two batch writes, on the drain's own duplicate() connection,
     * so no append of this process can commit while it runs (it cannot lose a DuckLake commit race to the recorders,
     * nor make them lose one). The work must manage its own transaction and leave the connection in autocommit; it
     * blocks every recorder while it runs, so it must be short. Other processes sharing the catalog, and this process's
     * compaction and retention connections, can still conflict with it: callers keep their conflict retry.
     *
     * <p>Wait on {@link MaintenanceTask#result()} with a bound; on timeout, {@link MaintenanceTask#cancelIfNotStarted()}
     * withdraws a task that hasn't started; a started one runs to completion.
     *
     * <p>Never blocks for long: when the maintenance queue has no free slot within {@link #MAINTENANCE_ENQUEUE_TIMEOUT}
     * the call fails fast with {@link java.util.concurrent.RejectedExecutionException}, so callers don't sit on their
     * locks behind a backlog.
     *
     * <p>Interrupted while queueing, the call can't tell whether the drain already took the task. A task that hasn't
     * started is withdrawn and the {@link InterruptedException} thrown: it never runs. One that has started is returned
     * with the thread's interrupt flag set, so the caller's wait on its result fails at once and takes the caller's
     * "still running" path (keeping its locks until the task ends) rather than believing nothing ran.
     *
     * @throws IllegalStateException when the channel is stopped
     * @throws java.util.concurrent.RejectedExecutionException when the queue stays full
     * @throws InterruptedException when interrupted before the task started (it is withdrawn)
     */
    public <T> MaintenanceTask<T> submitMaintenance(String description, DuckDbSession.SqlQuery<T> work)
            throws InterruptedException {
        MaintenanceTask<T> task = new MaintenanceTask<>(description, work);
        Object sent;
        try {
            sent = Select.selectOrClosedWithin(MAINTENANCE_ENQUEUE_TIMEOUT, Boolean.FALSE,
                    maintenanceChannel.sendClause(task, () -> Boolean.TRUE));
        } catch (InterruptedException e) {
            return afterInterruptedSubmit(task, e);
        }
        if (sent instanceof ChannelClosed) {
            throw new IllegalStateException("Write channel is stopped; cannot run '" + description + "'");
        }
        if (!Boolean.TRUE.equals(sent)) {
            throw new java.util.concurrent.RejectedExecutionException("Write-channel maintenance queue is full; '"
                    + description + "' was not queued");
        }
        return task;
    }

    /**
     * {@link #submitMaintenance} interrupted: withdraw the task and rethrow when it hasn't started; otherwise restore
     * the interrupt flag and hand the running task back.
     */
    static <T> MaintenanceTask<T> afterInterruptedSubmit(MaintenanceTask<T> task, InterruptedException e)
            throws InterruptedException {
        if (task.cancelIfNotStarted()) throw e;
        Thread.currentThread().interrupt();
        return task;
    }

    /** One queued maintenance unit: the work, its result, and whether it started. */
    public static final class MaintenanceTask<T> {
        private static final int NEW = 0, RUNNING = 1, CANCELLED = 2;
        private final String description;
        private final DuckDbSession.SqlQuery<T> work;
        private final CompletableFuture<T> result = new CompletableFuture<>();
        private final AtomicInteger state = new AtomicInteger(NEW);

        MaintenanceTask(String description, DuckDbSession.SqlQuery<T> work) {
            this.description = description;
            this.work = work;
        }

        public CompletableFuture<T> result() {
            return result;
        }

        /** True when the task was withdrawn before it started (it will never run); false once it is running or done. */
        public boolean cancelIfNotStarted() {
            if (!state.compareAndSet(NEW, CANCELLED)) return false;
            result.cancel(false);
            return true;
        }

        void runOn(Connection connection) {
            if (!state.compareAndSet(NEW, RUNNING)) return;   // withdrawn by its caller
            try {
                result.complete(work.run(connection));
            } catch (Throwable t) {
                DuckDbSession.rollbackQuietly(connection, "maintenance: " + description);
                result.completeExceptionally(t);
                if (t instanceof Error err) throw err;   // the drain decides (runMaintenance)
            }
        }

        void fail(Throwable t) {
            if (state.compareAndSet(NEW, CANCELLED)) result.completeExceptionally(t);
        }
    }

    /**
     * Wraps one drain-VT write in a {@code joxette.write} span, parented to the batch's
     * {@code joxette.batch} observation (a different thread — the parent is carried in
     * {@link WriteBatch#parent()}). Sub-batches from a poison split have the same parent.
     * Outcome comes from the result future, since processBatchUntraced does not throw
     * {@link Exception}s; a {@link Throwable} that does escape (an {@link Error}, or a
     * throwing failure callback) is recorded on the span and rethrown unchanged.
     */
    private void processBatch(WriteBatch batch, WriterSet writers) {
        Observation observation = PipelineObservations.write(observationRegistry, batch.topic(), batch.parent())
                .highCardinalityKeyValue(PipelineObservations.TABLES, PipelineObservations.tables(
                        batch.topic(),
                        !batch.generalRecords().isEmpty(),
                        batch.entityItems().stream()
                                .flatMap(item -> item.routes().stream())
                                .map(route -> route.entityType())
                                .toList()))
                .start();
        Throwable escaped = null;
        try (Observation.Scope ignored = observation.openScope()) {
            processBatchUntraced(batch, writers);
        } catch (Throwable t) {
            escaped = t;
            throw t;
        } finally {
            CompletableFuture<WriteResult> result = batch.result();
            if (result.isDone() && !result.isCompletedExceptionally()) {
                WriteResult written = result.join();
                observation.highCardinalityKeyValue("rows", Integer.toString(written.recordsWritten()));
                if (written.quarantined()) {
                    // Outcome stays "completed" (the batch is committed past); this flag is what
                    // tells a quarantined batch apart from a genuinely empty write.
                    observation.highCardinalityKeyValue("quarantined", "true");
                }
                observation.lowCardinalityKeyValue(PipelineObservations.OUTCOME, PipelineObservations.COMPLETED);
            } else {
                observation.lowCardinalityKeyValue(PipelineObservations.OUTCOME, PipelineObservations.FAILED);
                if (result.isCompletedExceptionally()) {
                    observation.error(result.exceptionNow());
                } else if (escaped != null) {
                    observation.error(escaped);
                }
            }
            observation.stop();
        }
    }

    private void processBatchUntraced(WriteBatch batch, WriterSet writers) {
        long delayMs = writeRetryInitialMs;
        int attempt = 0;
        int conflicts = 0;
        long firstConflictNanos = 0;
        // The general INSERT commits on its own (autocommit) before the entity INSERTs: once it succeeded, a retry
        // after an entity-side failure must not write the general rows again. Entity rows of one type that committed
        // before another type's INSERT failed are written again on retry; dedup on read removes those duplicates.
        IndexRowCounts generalRows = null;
        while (true) {
            try {
                int written = 0;
                // Counted only once this attempt has written everything (a retried or split attempt starts over)
                IndexRowCounts indexRows = new IndexRowCounts();
                // Index off ⇒ no schema ⇒ the writers' unindexed statement (NULL metadata), whatever the batch carries
                boolean indexing = index.isEnabled();
                String schema = indexing ? batch.metadataSchema() : null;

                if (!batch.generalRecords().isEmpty()) {
                    if (generalRows == null) {
                        CassetteBatchWriter gw = writers.generalWriterFor(batch.topic());
                        generalRows = gw.writeBatch(batch.generalRecords(), batch.generalMessageTypes(),
                                indexing ? batch.generalMetadata() : null, schema);
                    }
                    indexRows.addAll(generalRows);
                    written += batch.generalRecords().size();
                }

                if (!batch.entityItems().isEmpty()) {
                    indexRows.addAll(writers.entityWriter().writeBatch(batch.entityItems(), schema));
                    for (WriteBatch.EntityWriteItem item : batch.entityItems()) {
                        written += item.routes().size();
                    }
                }
                if (indexing) countIndexRows(batch.topic(), indexRows);

                if (attempt > 0) {
                    log.info("Write succeeded for topic '{}' after {} retries — sink recovering to HEALTHY",
                            batch.topic(), attempt);
                    sinkState.set(SinkState.HEALTHY);
                    degradedReason = "object store unreachable";
                }
                batch.result().complete(new WriteResult(batch.topic(), written, batch.sourceRecords().size()));
                // Dispatched in its OWN try/catch, deliberately outside the write-retry logic
                // above: batch.result() is already completed successfully at this point, so if
                // execute() itself throws (e.g. RejectedExecutionException — the drain thread
                // can still be mid-processBatch when stop() calls busPublishExecutor.shutdown()),
                // it must never fall into the surrounding catch (Exception e) block below. That
                // block re-enters the non-retryable-failure/quarantine path for an already-
                // successful, already-completed batch — which for a multi-partition batch would
                // re-run splitAndProcessByPartition and re-execute already-successful sub-writes,
                // and would pollute nonTransientFailureCounts either way.
                if (bus != null) {
                    // Index off: nothing was stored, so nothing is carried (indexRows is empty then)
                    final IndexRowCounts busIndexRows = indexRows;
                    try {
                        busPublishExecutor.execute(() -> {
                            try {
                                bus.publish(batch, busIndexRows);
                            } catch (RuntimeException be) {
                                log.warn("Recording bus publish failed for topic '{}': {}",
                                        batch.topic(), be.getMessage(), be);
                            }
                        });
                    } catch (java.util.concurrent.RejectedExecutionException ree) {
                        log.warn("Recording bus publish dispatch rejected for topic '{}' (shutting down?): {}",
                                batch.topic(), ree.getMessage());
                    }
                }
                return;

            } catch (Exception e) {
                boolean conflict = DuckDbErrors.isCommitConflict(e);
                if (conflict) {
                    conflicts++;
                    commitConflictCounters.computeIfAbsent(batch.topic(), joxetteMetrics::writeCommitConflicts)
                            .increment();
                    if (conflicts == 1) firstConflictNanos = System.nanoTime();
                }
                long conflictNanos = conflict ? System.nanoTime() - firstConflictNanos : 0;
                if (conflict && conflicts <= commitConflictMaxAttempts
                        && conflictNanos < commitConflictBudget.toNanos()) {
                    // Lost a commit race to a transaction that deleted from / updated this table (retention, a GDPR
                    // scrub from another process, compaction). Not an outage: retry promptly, sink state unchanged.
                    long jitterMs = ThreadLocalRandom.current().nextLong(5,
                            Math.min(COMMIT_CONFLICT_MAX_SLEEP_MS, 20L * conflicts) + 6);
                    log.debug("Write for topic '{}' lost a commit race (conflict {}/{}), retrying in {} ms: {}",
                            batch.topic(), conflicts, commitConflictMaxAttempts, jitterMs, rootMessage(e));
                    try {
                        Thread.sleep(jitterMs);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        batch.result().completeExceptionally(ie);
                        return;
                    }
                    continue;
                }
                if (!DuckDbErrors.isTransient(e)) {
                    if (batch.partitions().size() > 1) {
                        splitAndProcessByPartition(batch, writers, e);
                        return;
                    }
                    String identity = batchIdentity(batch);
                    int failures = nonTransientFailureCounts.merge(identity, 1, Integer::sum);
                    sinkState.set(SinkState.HEALTHY); // not a storage issue — stay healthy
                    if (failures >= quarantineAfterAttempts) {
                        nonTransientFailureCounts.remove(identity);
                        log.error("Quarantining permanently-failing batch for topic '{}' after {} non-retryable " +
                                        "attempts (identity={}, {} record(s) dropped) — committing past it so the " +
                                        "topic can make progress: {}",
                                batch.topic(), failures, identity, batch.sourceRecords().size(), e.getMessage(), e);
                        joxetteMetrics.batchesQuarantined(batch.topic()).increment();
                        joxetteMetrics.recordsQuarantined(batch.topic()).increment(batch.sourceRecords().size());
                        batch.result().complete(WriteResult.quarantined(batch.topic()));
                        return;
                    }
                    log.error("Non-retryable write failure for topic '{}' (attempt {}/{}, identity={}): {}",
                            batch.topic(), failures, quarantineAfterAttempts, identity, e.getMessage(), e);
                    batch.result().completeExceptionally(e);
                    return;
                }

                attempt++;
                // Transition to DEGRADED on first transient failure so consumers pause
                if (attempt == 1) {
                    if (conflict) {
                        degradedReason = "commit conflicts persisted";
                        log.warn("Sink DEGRADED for topic '{}': commit conflicts persisted ({} lost commit races over {} ms;"
                                        + " another transaction keeps changing the table) — consumers will pause: {}",
                                batch.topic(), conflicts, conflictNanos / 1_000_000, rootMessage(e));
                    } else {
                        degradedReason = "object store unreachable";
                        log.warn("Sink DEGRADED for topic '{}': object store unreachable — consumers will pause",
                                batch.topic());
                    }
                    sinkState.set(SinkState.DEGRADED);
                }

                // Escalate to FAILED after max attempts
                if (writeRetryMaxAttempts > 0 && attempt >= writeRetryMaxAttempts) {
                    log.error("Sink FAILED for topic '{}' after {} attempts — signalling supervisor restart: {}",
                            batch.topic(), attempt, rootMessage(e));
                    sinkState.set(SinkState.FAILED);
                    batch.result().completeExceptionally(e);
                    Consumer<Throwable> cb = failureCallback;
                    if (cb != null) {
                        cb.accept(e);
                    }
                    return;
                }

                log.warn("{} for topic '{}' (attempt {}/{}), retrying in {} ms: {}",
                        conflict ? "Commit conflict persisted" : "Transient object-store failure", batch.topic(), attempt,
                        writeRetryMaxAttempts < 0 ? "∞" : writeRetryMaxAttempts,
                        delayMs, rootMessage(e));
                try {
                    Thread.sleep(delayMs);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    batch.result().completeExceptionally(ie);
                    return;
                }
                delayMs = Math.min((long) (delayMs * writeRetryMultiplier), writeRetryMaxMs);
            }
        }
    }

    /**
     * Splits a multi-partition batch into per-partition sub-batches on a
     * non-retryable failure so a poison partition's records don't hold healthy
     * co-batched partitions hostage — either for writing or for quarantine
     * accounting. {@link #batchIdentity(WriteBatch)} on a whole multi-partition
     * batch is unstable across restarts (which partitions land together varies by
     * poll timing), so quarantine tracking only ever runs on single-partition
     * batches; this method is what gets us there.
     *
     * <p>Recursion into {@link #processBatch} terminates because every sub-batch
     * produced by {@link WriteBatch#splitByPartition()} has exactly one partition,
     * so the {@code batch.partitions().size() > 1} check at the top of
     * {@link #processBatch} can never be true for a sub-batch.
     */
    private void splitAndProcessByPartition(WriteBatch batch, WriterSet writers, Exception firstFailure) {
        log.warn("Non-retryable write failure for multi-partition batch on topic '{}' (partitions={}) — " +
                        "splitting into per-partition sub-batches to isolate the failure: {}",
                batch.topic(), batch.partitions(), firstFailure.getMessage());
        sinkState.set(SinkState.HEALTHY); // not a storage issue — same as the existing non-retryable branch
        int totalWritten = 0;
        int totalSourceWritten = 0;
        boolean anyQuarantined = false;
        Exception firstSubFailure = null;
        for (WriteBatch sub : batch.splitByPartition()) {
            processBatch(sub, writers); // recursive call; sub.partitions().size() == 1 so this cannot re-split
            try {
                WriteResult subResult = sub.result().join();
                totalWritten += subResult.recordsWritten();
                totalSourceWritten += subResult.sourceRecordsWritten();
                anyQuarantined |= subResult.quarantined();
            } catch (Exception subEx) {
                if (firstSubFailure == null) firstSubFailure = subEx;
            }
        }
        if (firstSubFailure != null) {
            batch.result().completeExceptionally(firstSubFailure);
        } else {
            batch.result().complete(new WriteResult(batch.topic(), totalWritten, totalSourceWritten, anyQuarantined));
        }
    }

    /**
     * {@code joxette.index.rows}: the rows of one successfully written (sub-)batch by what was stored. Quarantined
     * batches write nothing and are never counted; counters are looked up once per (topic, outcome).
     */
    private void countIndexRows(String topic, IndexRowCounts rows) {
        for (int i = 0; i < IndexRowCounts.OUTCOMES.length; i++) {
            long n = rows.count(i);
            if (n == 0) continue;
            String outcome = IndexRowCounts.OUTCOMES[i];
            indexRowCounters.computeIfAbsent(topic + '\u0000' + outcome, k -> joxetteMetrics.indexRows(topic, outcome))
                    .increment(n);
        }
    }

    private static String rootMessage(Throwable t) {
        Throwable cur = t;
        while (cur.getCause() != null) cur = cur.getCause();
        return cur.getMessage();
    }

    /**
     * Stable identity for a batch's underlying Kafka records, independent of the
     * {@link WriteBatch} object's own identity (a fresh instance is built on every
     * poll/restart). Two batches that both start at the same offset(s) on the same
     * partition(s) are treated as "the same poison batch" for quarantine purposes.
     */
    private static String batchIdentity(WriteBatch batch) {
        var mins = new TreeMap<>(batch.minOffsetsByPartition());
        StringBuilder sb = new StringBuilder(batch.topic()).append('#');
        boolean first = true;
        for (var e : mins.entrySet()) {
            if (!first) sb.append(',');
            first = false;
            sb.append(e.getKey()).append(':').append(e.getValue());
        }
        return sb.toString();
    }

    /** Numeric encoding for {@code joxette.sink.state} — see {@link JoxetteMetrics#registerSinkStateGauge}. */
    private static int sinkStateOrdinal(SinkState state) {
        return switch (state) {
            case HEALTHY -> 0;
            case DEGRADED -> 1;
            case FAILED -> 2;
        };
    }

    // -----------------------------------------------------------------------
    // Writer registry
    // -----------------------------------------------------------------------

    private static final class WriterSet {

        private static final Logger log = LoggerFactory.getLogger(WriterSet.class);

        private final Connection sharedConn;
        private final CassetteBatchWriter.Execution generalExecution;
        private final Map<String, CassetteBatchWriter> generalWriters = new HashMap<>();
        private EntityCassetteBatchWriter entityWriter;

        WriterSet(Connection sharedConn, CassetteBatchWriter.Execution generalExecution) {
            this.sharedConn = sharedConn;
            this.generalExecution = generalExecution;
        }

        CassetteBatchWriter generalWriterFor(String topic) throws SQLException {
            CassetteBatchWriter w = generalWriters.get(topic);
            if (w == null) {
                w = new CassetteBatchWriter(topic, sharedConn, generalExecution);
                generalWriters.put(topic, w);
            }
            return w;
        }

        EntityCassetteBatchWriter entityWriter() throws SQLException {
            if (entityWriter == null) {
                entityWriter = new EntityCassetteBatchWriter(sharedConn);
            }
            return entityWriter;
        }

        void closeAll() {
            generalWriters.forEach((topic, w) -> {
                try { w.close(); } catch (Exception e) {
                    log.warn("Error closing general writer for '{}': {}", topic, e.getMessage());
                }
            });
            generalWriters.clear();
            if (entityWriter != null) {
                try { entityWriter.close(); } catch (Exception e) {
                    log.warn("Error closing entity writer: {}", e.getMessage());
                }
                entityWriter = null;
            }
        }
    }
}
