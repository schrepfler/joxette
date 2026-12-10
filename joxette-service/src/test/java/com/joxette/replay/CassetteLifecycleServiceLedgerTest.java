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

    long count(String sql) throws Exception {
        try (Statement st = duckDB.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }
}
