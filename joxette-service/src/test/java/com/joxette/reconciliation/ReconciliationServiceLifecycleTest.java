package com.joxette.reconciliation;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.joxette.cluster.InstanceRegistry;
import com.joxette.compaction.CompactionLockManager;
import com.joxette.compaction.RunStatus;
import com.joxette.compaction.TriggerSource;
import com.joxette.config.JoxetteProperties;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.support.DuckDBTestSupport;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import tools.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ReconciliationServiceLifecycleTest {

    private Connection duckDB;
    private InstanceRegistry instanceRegistry;
    private Connection reconciliationConn;
    private ReconciliationService service;

    @BeforeEach
    void setUp() throws Exception {
        duckDB = DuckDBTestSupport.newConnection();
        DuckDBTestSupport.createGeneralCassetteTable(duckDB, "orders.events");
        DuckDBTestSupport.createEntityTable(duckDB, "order");

        instanceRegistry = DuckDBTestSupport.newInstanceRegistry(duckDB);
        JoxetteProperties props = new JoxetteProperties();
        // Public constructor (the package-private one used by CompactionServiceTest is only
        // accessible from com.joxette.compaction) — instanceId comes from instanceRegistry
        // itself; no joxette_instances row is needed since ReconciliationService never calls
        // cleanLocksForDeadInstances().
        CompactionLockManager lockManager = new CompactionLockManager(duckDB, props, instanceRegistry);

        reconciliationConn = ((org.duckdb.DuckDBConnection) duckDB).duplicate();
        service = new ReconciliationService(duckDB, reconciliationConn, props, lockManager,
                new JoxetteMetrics(new SimpleMeterRegistry()), new ObjectMapper());
    }

    @AfterEach
    void tearDown() throws Exception {
        if (reconciliationConn != null && !reconciliationConn.isClosed()) reconciliationConn.close();
        if (duckDB != null && !duckDB.isClosed()) duckDB.close();
    }

    @Test
    void beginRun_insertsRunningRow() throws Exception {
        ReconciliationRun run = service.beginRun(TriggerSource.MANUAL, null, false);

        assertThat(run.id()).isPositive();
        assertThat(run.status()).isEqualTo(RunStatus.RUNNING);
        assertThat(run.triggeredBy()).isEqualTo(TriggerSource.MANUAL);
        assertThat(service.isRunning()).isTrue();
    }

    @Test
    void beginRun_whileAlreadyRunning_throwsConflict() throws Exception {
        service.beginRun(TriggerSource.MANUAL, null, false);

        assertThatThrownBy(() -> service.beginRun(TriggerSource.MANUAL, null, false))
                .isInstanceOf(com.joxette.api.error.ConflictException.class)
                .hasMessageContaining("Reconciliation");
    }

    /**
     * {@code scanOrphanedFiles()} calls real DuckLake-only functions
     * ({@code ducklake_delete_orphaned_files}), which do not exist against
     * {@link DuckDBTestSupport}'s fake {@code ATTACH ':memory:' AS lake} (not a real
     * {@code ducklake:} catalog) — only {@code @SpringBootTest} + Testcontainers-RustFS
     * IT tests (e.g. {@code ReconciliationOrphanedFilesIT}) can exercise a real scan.
     * This test instead verifies the error-handling contract that IS reachable here:
     * a scan failure marks the run FAILED (not left RUNNING forever) and releases
     * both the local guard and the distributed lock.
     */
    @Test
    void executeRun_whenScanFails_marksRunFailedAndReleasesGuards() throws Exception {
        ReconciliationRun started = service.beginRun(TriggerSource.MANUAL, null, false);

        service.executeRun(started.id(), null, false);

        assertThat(service.isRunning()).isFalse();
        ReconciliationStatus status = service.getStatus();
        assertThat(status.running()).isFalse();
        assertThat(status.lastRun().id()).isEqualTo(started.id());
        assertThat(status.lastRun().status()).isEqualTo(RunStatus.FAILED);
        assertThat(status.lastRun().errorMessage()).isNotBlank();
        // tablesScanned is computed before the scan runs, so it survives the failure.
        assertThat(status.lastRun().tablesScanned()).isEqualTo(2); // general_orders_events + entity_order

        // The lock/guard release must have actually happened, not just been attempted —
        // a fresh beginRun() must succeed rather than throw ConflictException.
        ReconciliationRun next = service.beginRun(TriggerSource.MANUAL, null, false);
        assertThat(next.id()).isNotEqualTo(started.id());
    }

    /**
     * Diagnostic logging exists precisely so that when a run hangs (observed in
     * production: a stuck object-storage call froze the whole app and didn't even
     * respond to shutdown interruption), the last log line pinpoints which phase
     * was in flight. Since {@code scanOrphanedFiles()} fails immediately against
     * the fake harness (see the class javadoc on the sibling failure test), this
     * verifies only the "starting" line — the "complete" line for a real scan is
     * covered by the IT tests, which exercise real ducklake_ calls.
     */
    @Test
    void executeRun_logsRunStartAndPhaseStart_beforeScanFails() throws Exception {
        ch.qos.logback.classic.Logger logger =
                (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(ReconciliationService.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        Level savedLevel = logger.getLevel();
        logger.setLevel(Level.DEBUG);
        logger.addAppender(appender);
        try {
            ReconciliationRun started = service.beginRun(TriggerSource.MANUAL, null, false);

            service.executeRun(started.id(), null, false);

            List<String> messages = appender.list.stream().map(ILoggingEvent::getFormattedMessage).toList();
            assertThat(messages).anyMatch(m -> m.contains("Reconciliation run " + started.id() + " starting"));
            assertThat(messages).anyMatch(m -> m.contains("resolved 2 target table(s)"));
            assertThat(messages).anyMatch(m -> m.contains("starting orphaned-file scan"));
        } finally {
            logger.detachAppender(appender);
            logger.setLevel(savedLevel);
        }
    }

    @Test
    void updateRunRecord_writesAllBookkeepingFieldsBackCorrectly() throws Exception {
        ReconciliationRun started = service.beginRun(TriggerSource.MANUAL, List.of("orders.events"), true);

        service.updateRunRecord(started.id(), RunStatus.COMPLETED, 2, 3, 12345L, 1, 678L, 3, null, null);

        ReconciliationRun updated = service.getRunById(started.id());
        assertThat(updated.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(updated.targets()).containsExactly("orders.events");
        assertThat(updated.tablesScanned()).isEqualTo(2);
        assertThat(updated.orphanedFiles()).isEqualTo(3);
        assertThat(updated.orphanedBytes()).isEqualTo(12345L);
        assertThat(updated.missingFiles()).isEqualTo(1);
        assertThat(updated.missingBytes()).isEqualTo(678L);
        assertThat(updated.recoveredFiles()).isEqualTo(3);
        assertThat(updated.recoveryRequested()).isTrue();
        assertThat(updated.completedAt()).isNotNull();
    }

    @Test
    void getHistory_returnsRunsNewestFirst() throws Exception {
        // insertRunRecord/updateRunRecord bypass the running-flag/distributed-lock guard
        // entirely (that guard is beginRun/executeRun's concern, already covered by the
        // tests above) — appropriate here since this test only cares about ORDER BY
        // started_at DESC, not concurrency control.
        long firstId = service.insertRunRecord(TriggerSource.MANUAL, null, false);
        service.updateRunRecord(firstId, RunStatus.COMPLETED, 1, 0, 0, 0, 0, 0, null, null);
        long secondId = service.insertRunRecord(TriggerSource.SCHEDULED, List.of("orders.events"), false);
        service.updateRunRecord(secondId, RunStatus.COMPLETED, 1, 0, 0, 0, 0, 0, null, null);

        List<ReconciliationRun> history = service.getHistory(20);

        assertThat(history).hasSize(2);
        assertThat(history.get(0).id()).isEqualTo(secondId);
        assertThat(history.get(1).id()).isEqualTo(firstId);
    }

    @Test
    void executeRun_whenScanFails_emitsFailedReconciliationSpan() throws Exception {
        io.micrometer.observation.tck.TestObservationRegistry observations =
                io.micrometer.observation.tck.TestObservationRegistry.create();
        service.setObservationRegistry(observations);
        ReconciliationRun started = service.beginRun(TriggerSource.MANUAL, null, false);

        service.executeRun(started.id(), null, false);

        io.micrometer.observation.tck.TestObservationRegistryAssert.assertThat(observations)
                .hasObservationWithNameEqualTo("joxette.reconciliation").that()
                .hasBeenStopped()
                .hasLowCardinalityKeyValue("trigger", "manual")
                .hasLowCardinalityKeyValue("outcome", "failed")
                .hasHighCardinalityKeyValue("joxette.maintenance", "true")
                .hasHighCardinalityKeyValue("recovery_requested", "false")
                .hasHighCardinalityKeyValueWithKey("error_message");
    }

    @Test
    void executeRun_whenErrorEscapes_emitsFailedSpanAndRethrows() throws Exception {
        io.micrometer.observation.tck.TestObservationRegistry observations =
                io.micrometer.observation.tck.TestObservationRegistry.create();
        JoxetteProperties props = new JoxetteProperties();
        CompactionLockManager lockManager = new CompactionLockManager(duckDB, props, instanceRegistry);
        // Inject an Error (not an Exception) at the first step of the run, inside its try block.
        ReconciliationService erroring = new ReconciliationService(duckDB, reconciliationConn, props,
                lockManager, new JoxetteMetrics(new SimpleMeterRegistry()), new ObjectMapper()) {
            @Override
            List<String> resolveTargetTables(List<String> targets) {
                throw new AssertionError("boom");
            }
        };
        erroring.setObservationRegistry(observations);
        ReconciliationRun started = erroring.beginRun(TriggerSource.MANUAL, null, false);

        assertThatThrownBy(() -> erroring.executeRun(started.id(), null, false))
                .isInstanceOf(AssertionError.class)
                .hasMessage("boom");

        io.micrometer.observation.tck.TestObservationRegistryAssert.assertThat(observations)
                .hasObservationWithNameEqualTo("joxette.reconciliation").that()
                .hasBeenStopped()
                .hasLowCardinalityKeyValue("outcome", "failed");
    }

    @Test
    void executeRun_whenObservationHandlerThrowsOnStart_stillReleasesRunningAndLock() throws Exception {
        service.setObservationRegistry(com.joxette.support.ThrowingObservationRegistry.throwingOnStart());
        ReconciliationRun started = service.beginRun(TriggerSource.MANUAL, null, false);

        service.executeRun(started.id(), null, false);

        assertThat(service.isRunning()).isFalse();
        assertThat(service.getStatus().lastRun().status()).isEqualTo(RunStatus.FAILED);
        // The distributed lock was released too: a fresh run can begin.
        service.setObservationRegistry(io.micrometer.observation.ObservationRegistry.NOOP);
        ReconciliationRun next = service.beginRun(TriggerSource.MANUAL, null, false);
        assertThat(next.id()).isNotEqualTo(started.id());
    }
}
