package com.joxette.replay;

import com.joxette.api.error.ConflictException;
import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.compaction.CompactionLockManager;
import com.joxette.config.JoxetteProperties;
import com.joxette.erasure.ErasureLedger;
import com.joxette.management.ConfigRepository;
import com.joxette.recording.RecordingCoordinator;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.databind.ObjectMapper;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class CassetteLifecycleServiceLedgerTest {

    static final String TYPE = "order";

    @TempDir
    Path tempDir;

    Connection duckDB;
    CompactionLockManager locks;
    com.joxette.recording.DuckLakeWriteChannel writeChannel;
    CassetteLifecycleService service;
    ErasureLedger ledger;
    ConfigRepository config;

    @BeforeEach
    void setUp() throws Exception {
        duckDB = DuckDBTestSupport.newConnection();
        DuckDBTestSupport.createEntityTable(duckDB, TYPE);
        JoxetteProperties props = new JoxetteProperties();
        props.getCatalog().setPath(tempDir.resolve("joxette.ducklake").toString());
        config = new ConfigRepository(duckDB, props);
        config.upsertEntityType(TYPE, 16);
        RecordingCoordinator coordinator = mock(RecordingCoordinator.class);
        when(coordinator.activeTopics()).thenReturn(Set.of());
        locks = new CompactionLockManager(duckDB, props, DuckDBTestSupport.newInstanceRegistry(duckDB));
        writeChannel = new com.joxette.recording.DuckLakeWriteChannel(duckDB, props,
                new com.joxette.recording.CassetteRecordingBus(props),
                new com.joxette.metrics.JoxetteMetrics(new io.micrometer.core.instrument.simple.SimpleMeterRegistry()));
        writeChannel.start();
        service = new CassetteLifecycleService(duckDB, props, config, Optional.empty(), coordinator, new ObjectMapper(), locks,
                writeChannel, new com.joxette.index.EntityIndexScrubService(duckDB, locks));
        ledger = new ErasureLedger(duckDB, props);
        ledger.initialize();
        service.setErasureLedger(ledger);
    }

    @AfterEach
    void tearDown() throws Exception {
        writeChannel.stop();
        duckDB.close();
    }

    @Test
    void theErasureIsRecordedBeforeTheLocks_evenWhenTheDeleteIsRefused() throws Exception {
        String target = CompactionLockManager.targetForEntityType(TYPE);
        assertThat(locks.tryAcquireExclusive(target)).isTrue();
        try {
            assertThatThrownBy(() -> service.deleteEntityFromCassette(TYPE, "42")).isInstanceOf(ConflictException.class);
        } finally {
            locks.releaseExclusive(target);
        }
        assertThat(ledger.isErased(TYPE, "42")).isTrue();
        service.deleteEntityFromCassette(TYPE, "42");   // the repeat succeeds and stays one ledger row
        assertThat(count("SELECT count(*) FROM entity_erasures")).isEqualTo(1);
    }

    @Test
    void aTruncateWritesItsWatermark_takenBeforeTheDelete() throws Exception {
        Instant before = Instant.now().minusMillis(1);
        service.truncateEntityCassette(TYPE);
        Instant after = Instant.now();
        assertThat(ledger.latestTruncation(TYPE)).hasValueSatisfying(t -> assertThat(t).isAfter(before).isBeforeOrEqualTo(after));
    }

    @Test
    void anErasureTheLedgerCannotRecordIs503_andDeletesNothing() throws Exception {
        DuckDBTestSupport.insertEntityRow(duckDB, TYPE, "42", 0, null, "feed", 0, 1, Instant.now(), Instant.now(), "k", new byte[0]);
        service.setErasureLedger(new ErasureLedger(duckDB, new JoxetteProperties()) {
            @Override
            public void recordErasure(String entityType, String entityId) throws SQLException {
                throw new SQLException("simulated");
            }
        });
        assertThatThrownBy(() -> service.deleteEntityFromCassette(TYPE, "42"))
                .isInstanceOfSatisfying(UpstreamUnavailableException.class,
                        e -> assertThat(e.reason()).isEqualTo("erasure-not-recorded"));
        assertThat(count("SELECT count(*) FROM lake.main.entity_" + TYPE)).isEqualTo(1);
    }

    @Test
    void aTruncateWhoseWatermarkCannotBeWrittenIs503_andTheRepeatWritesIt() throws Exception {
        service.setErasureLedger(new ErasureLedger(duckDB, new JoxetteProperties()) {
            @Override
            public int recordTruncation(String entityType, Instant truncatedAt) throws SQLException {
                throw new SQLException("simulated");
            }
        });
        assertThatThrownBy(() -> service.truncateEntityCassette(TYPE))
                .isInstanceOfSatisfying(UpstreamUnavailableException.class,
                        e -> assertThat(e.reason()).isEqualTo("truncation-not-recorded"));
        service.setErasureLedger(ledger);
        service.truncateEntityCassette(TYPE);
        assertThat(ledger.latestTruncation(TYPE)).isPresent();
    }

    @Test
    void aRebuildRecordsItsStartAndEnd() throws Exception {
        service.rebuildKnownEntities();
        assertThat(count("SELECT count(*) FROM known_entities_rebuilds WHERE finished_at IS NOT NULL")).isEqualTo(1);
    }

    @Test
    void aRebuildThatFailsStillRecordsItsEnd() throws Exception {
        ConfigRepository failing = org.mockito.Mockito.spy(config);
        org.mockito.Mockito.doThrow(new SQLException("simulated")).when(failing).listEntityTypes();
        CassetteLifecycleService broken = new CassetteLifecycleService(duckDB, new JoxetteProperties(), failing,
                Optional.empty(), mock(RecordingCoordinator.class), new ObjectMapper(), locks, writeChannel,
                new com.joxette.index.EntityIndexScrubService(duckDB, locks));
        broken.setErasureLedger(ledger);
        assertThatThrownBy(broken::rebuildKnownEntities).isInstanceOf(SQLException.class);
        assertThat(count("SELECT count(*) FROM known_entities_rebuilds WHERE finished_at IS NOT NULL")).isEqualTo(1);
        assertThat(count("SELECT count(*) FROM known_entities_rebuilds WHERE finished_at IS NULL")).isZero();
    }

    /** The watermark predates the delete: the delete starts, time moves on, and the watermark is still at or before its start. */
    @Test
    void theTruncateWatermarkIsTakenBeforeTheDeleteAndWrittenAfterIt() throws Exception {
        java.util.concurrent.atomic.AtomicReference<Instant> deleteStarted = new java.util.concurrent.atomic.AtomicReference<>();
        java.util.concurrent.atomic.AtomicBoolean watermarkDuringDelete = new java.util.concurrent.atomic.AtomicBoolean();
        com.joxette.index.EntityIndexScrubService scrub = new com.joxette.index.EntityIndexScrubService(duckDB, locks) {
            @Override
            public long truncateEntityCassette(String type, java.util.Collection<String> mappedTopics,
                                               SqlAction afterDelete) throws SQLException {
                Instant start = Instant.now();
                deleteStarted.set(start);
                watermarkDuringDelete.set(ledger.latestTruncation(type).isPresent());
                org.awaitility.Awaitility.await().until(() -> Instant.now().isAfter(start.plusMillis(5)));
                return super.truncateEntityCassette(type, mappedTopics, afterDelete);
            }
        };
        CassetteLifecycleService hooked = new CassetteLifecycleService(duckDB, new JoxetteProperties(), config,
                Optional.empty(), mock(RecordingCoordinator.class), new ObjectMapper(), locks, writeChannel, scrub);
        hooked.setErasureLedger(ledger);
        hooked.truncateEntityCassette(TYPE);
        assertThat(watermarkDuringDelete).isFalse();
        assertThat(ledger.latestTruncation(TYPE)).hasValueSatisfying(t -> assertThat(t).isBeforeOrEqualTo(deleteStarted.get()));
    }

    /**
     * Review S4: the watermark is written after the delete but while the truncate still holds the entity type's lock, so
     * a re-route chunk can't take the lock in between and miss it. The lock is free again afterwards, also when the
     * watermark write fails (503, the delete stays committed).
     */
    @org.junit.jupiter.params.ParameterizedTest(name = "watermark write fails: {0}")
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void theTruncateWatermarkIsWrittenWhileTheLocksAreHeld(boolean fails) throws Exception {
        DuckDBTestSupport.insertEntityRow(duckDB, TYPE, "1", 0, null, "feed", 0, 1, Instant.now(), Instant.now(), "k", new byte[0]);
        String target = CompactionLockManager.targetForEntityType(TYPE);
        java.util.concurrent.atomic.AtomicReference<Boolean> lockFreeAtWatermark = new java.util.concurrent.atomic.AtomicReference<>();
        java.util.concurrent.atomic.AtomicReference<Long> rowsAtWatermark = new java.util.concurrent.atomic.AtomicReference<>();
        service.setErasureLedger(new ErasureLedger(duckDB, new JoxetteProperties()) {
            @Override
            public int recordTruncation(String entityType, Instant truncatedAt) throws SQLException {
                boolean free = locks.tryAcquireExclusive(target);
                if (free) locks.releaseExclusive(target);
                lockFreeAtWatermark.set(free);
                try {
                    rowsAtWatermark.set(count("SELECT count(*) FROM lake.main.entity_" + TYPE));
                } catch (Exception e) {
                    throw new SQLException(e);
                }
                if (fails) throw new SQLException("simulated");
                return super.recordTruncation(entityType, truncatedAt);
            }
        });

        if (fails) {
            assertThatThrownBy(() -> service.truncateEntityCassette(TYPE))
                    .isInstanceOfSatisfying(UpstreamUnavailableException.class,
                            e -> assertThat(e.reason()).isEqualTo("truncation-not-recorded"));
        } else {
            assertThat(service.truncateEntityCassette(TYPE)).isEqualTo(1);
            assertThat(ledger.latestTruncation(TYPE)).isPresent();
        }

        assertThat(lockFreeAtWatermark.get()).as("entity lock free while the watermark was written").isFalse();
        assertThat(rowsAtWatermark.get()).as("rows left when the watermark was written").isZero();
        assertThat(locks.tryAcquireExclusive(target)).as("lock released afterwards").isTrue();
        locks.releaseExclusive(target);
    }

    @Test
    void aTruncateOfATypeWithoutAConfigRowWarnsThatNoWatermarkWasWritten() throws Exception {
        ch.qos.logback.classic.Logger logger = (ch.qos.logback.classic.Logger) org.slf4j.LoggerFactory.getLogger(CassetteLifecycleService.class);
        ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent> logs = new ch.qos.logback.core.read.ListAppender<>();
        logs.start();
        logger.addAppender(logs);
        try (Statement st = duckDB.createStatement()) {
            st.execute("DELETE FROM entity_type_configs");
        }
        try {
            service.truncateEntityCassette(TYPE);
        } finally {
            logger.detachAppender(logs);
        }
        assertThat(ledger.latestTruncation(TYPE)).isEmpty();
        assertThat(logs.list).anyMatch(e -> e.getLevel() == ch.qos.logback.classic.Level.WARN
                && e.getFormattedMessage().contains("no truncation watermark"));
    }

    @Test
    void theGdprDeleteLogsNeverNameTheErasedId() throws Exception {
        ch.qos.logback.classic.Logger logger = (ch.qos.logback.classic.Logger) org.slf4j.LoggerFactory.getLogger(CassetteLifecycleService.class);
        ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent> logs = new ch.qos.logback.core.read.ListAppender<>();
        logs.start();
        logger.addAppender(logs);
        DuckDBTestSupport.insertEntityRow(duckDB, TYPE, "secret-id-77", 0, null, "feed", 0, 1, Instant.now(), Instant.now(), "k", new byte[0]);
        try {
            assertThat(service.deleteEntityFromCassette(TYPE, "secret-id-77")).isEqualTo(1);
        } finally {
            logger.detachAppender(logs);
        }
        assertThat(logs.list).isNotEmpty().noneMatch(e -> e.getFormattedMessage().contains("secret-id-77"));
    }

    /**
     * A restore brings back the lake rows of the snapshot, but never the deletion ledger: an erasure, a truncation, a
     * rebuild and a capability recorded after the snapshot survive it, and the ledger's install row is the live one.
     */
    @Test
    void aRestoreKeepsTheLiveDeletionLedger() throws Exception {
        Instant installedAt = instant("SELECT installed_at FROM entity_erasure_ledger_info");
        service.createSnapshot("before-erasure");

        try (Statement st = duckDB.createStatement()) {
            st.execute("UPDATE entity_erasure_ledger_info SET complete_from = TIMESTAMPTZ '2026-01-02 03:04:05+00'");
            st.execute("INSERT INTO node_capabilities VALUES ('node-1', ['deletion-ledger'], now())");
        }
        service.deleteEntityFromCassette(TYPE, "42");
        service.truncateEntityCassette(TYPE);
        service.rebuildKnownEntities();

        service.restoreSnapshot("before-erasure");

        assertThat(ledger.isErased(TYPE, "42")).isTrue();
        assertThat(ledger.latestTruncation(TYPE)).isPresent();
        assertThat(count("SELECT count(*) FROM known_entities_rebuilds")).isEqualTo(1);
        assertThat(count("SELECT count(*) FROM node_capabilities WHERE node = 'node-1'")).isEqualTo(1);
        assertThat(count("SELECT count(*) FROM entity_erasure_ledger_info")).isEqualTo(1);
        assertThat(instant("SELECT installed_at FROM entity_erasure_ledger_info")).isEqualTo(installedAt);
        assertThat(instant("SELECT complete_from FROM entity_erasure_ledger_info"))
                .isEqualTo(Instant.parse("2026-01-02T03:04:05Z"));
    }

    /** The restore warns how many erasures are newer than the snapshot (their data is back), by count only. */
    @Test
    void aRestoreWarnsAboutErasuresNewerThanTheSnapshot_byCountOnly() throws Exception {
        service.deleteEntityFromCassette(TYPE, "erased-before-1");
        service.createSnapshot("with-later-erasures");
        org.awaitility.Awaitility.await().until(() -> count(
                "SELECT count(*) FROM snapshots WHERE name = 'with-later-erasures' AND created_at < now()") == 1);
        service.deleteEntityFromCassette(TYPE, "erased-after-2");
        service.deleteEntityFromCassette(TYPE, "erased-after-3");

        ch.qos.logback.classic.Logger logger = (ch.qos.logback.classic.Logger) org.slf4j.LoggerFactory.getLogger(CassetteLifecycleService.class);
        ch.qos.logback.core.read.ListAppender<ch.qos.logback.classic.spi.ILoggingEvent> logs = new ch.qos.logback.core.read.ListAppender<>();
        logs.start();
        logger.addAppender(logs);
        try {
            service.restoreSnapshot("with-later-erasures");
        } finally {
            logger.detachAppender(logs);
        }

        assertThat(logs.list).filteredOn(e -> e.getLevel() == ch.qos.logback.classic.Level.WARN)
                .extracting(ch.qos.logback.classic.spi.ILoggingEvent::getFormattedMessage)
                .anySatisfy(m -> assertThat(m).contains("at least 2 erasure(s) recorded after snapshot 'with-later-erasures'"));
        assertThat(logs.list).noneMatch(e -> e.getFormattedMessage().contains("erased-"));
    }

    Instant instant(String sql) throws Exception {
        try (Statement st = duckDB.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getObject(1, java.time.OffsetDateTime.class).toInstant();
        }
    }

    long count(String sql) throws Exception {
        try (Statement st = duckDB.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }
}
