package com.joxette.erasure;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.joxette.config.JoxetteProperties;
import com.joxette.management.ConfigRepository;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ErasureLedgerTest {

    Connection conn;
    ListAppender<ILoggingEvent> logs;
    Logger logger;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        logger = (Logger) LoggerFactory.getLogger(ErasureLedger.class);
        logs = new ListAppender<>();
        logs.start();
        logger.addAppender(logs);
    }

    @AfterEach
    void tearDown() throws Exception {
        logger.detachAppender(logs);
        conn.close();
    }

    ErasureLedger ledger(String current, List<String> previous) throws Exception {
        JoxetteProperties props = new JoxetteProperties();
        props.getSecurity().setErasureLedgerKey(current);
        props.getSecurity().setErasureLedgerPreviousKeys(previous);
        ErasureLedger l = new ErasureLedger(conn, props);
        l.initialize();
        return l;
    }

    long count(String sql) throws Exception {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    @Test
    void anErasureIsRecordedOnceAndNeverStoresTheId() throws Exception {
        ErasureLedger l = ledger(ErasureLedgerKeysTest.K1, List.of());
        l.recordErasure("order", "42");
        l.recordErasure("order", "42");
        assertThat(count("SELECT count(*) FROM entity_erasures")).isEqualTo(1);
        assertThat(count("SELECT count(*) FROM entity_erasures WHERE key_id = 'k1' AND octet_length(id_digest) = 32")).isEqualTo(1);
        assertThat(l.isErased("order", "42")).isTrue();
        assertThat(l.isErased("order", "43")).isFalse();
        assertThat(l.isErased("payment", "42")).isFalse();
    }

    @Test
    void everyKnownKeyIsChecked_previousAndDerived() throws Exception {
        ledger("", List.of()).recordErasure("order", "1");                    // derived
        ledger(ErasureLedgerKeysTest.K0, List.of()).recordErasure("order", "2");   // k0
        ErasureLedger rotated = ledger(ErasureLedgerKeysTest.K1, List.of(ErasureLedgerKeysTest.K0));
        assertThat(rotated.isErased("order", "1")).isTrue();
        assertThat(rotated.isErased("order", "2")).isTrue();
        assertThat(rotated.unknownKeyIds()).isEmpty();
    }

    @Test
    void aKeyIdNoConfiguredKeyProvidesIsReported_byIdOnly() throws Exception {
        ledger(ErasureLedgerKeysTest.K0, List.of()).recordErasure("order", "2");
        logs.list.clear();
        ErasureLedger without = ledger(ErasureLedgerKeysTest.K1, List.of());
        assertThat(without.unknownKeyIds()).containsExactly("k0");
        assertThat(without.scanUnknownKeyIds(conn)).containsExactly("k0");
        assertThat(logs.list).anyMatch(e -> e.getLevel() == Level.WARN && e.getFormattedMessage().contains("k0"));
        assertThat(logs.list).noneMatch(e -> e.getFormattedMessage().contains("ISIj") || e.getFormattedMessage().contains("AQID"));
    }

    @Test
    void erasedAmongFindsIdsUnderEveryKnownKey_acrossPages_onTheGivenConnection() throws Exception {
        ledger("", List.of()).recordErasure("order", "id-7");                          // derived
        ledger(ErasureLedgerKeysTest.K0, List.of()).recordErasure("order", "id-1203");  // retired key
        ErasureLedger l = ledger(ErasureLedgerKeysTest.K1, List.of(ErasureLedgerKeysTest.K0));
        l.recordErasure("order", "id-999");
        l.recordErasure("payment", "id-8");   // another type
        java.util.Set<String> ids = new java.util.HashSet<>();
        for (int i = 0; i < 2_500; i++) ids.add("id-" + i);   // more than one lookup page

        try (Connection other = ((org.duckdb.DuckDBConnection) conn).duplicate()) {
            assertThat(l.erasedAmong(other, "order", ids)).containsExactlyInAnyOrder("id-7", "id-999", "id-1203");
            assertThat(l.erasedAmong(other, "order", java.util.Set.of())).isEmpty();
        }
    }

    @Test
    void withoutAKeyErasuresStillWork_andAWarnSaysSo() throws Exception {
        ErasureLedger l = ledger("", List.of());
        l.recordErasure("order", "42");
        assertThat(l.isErased("order", "42")).isTrue();
        assertThat(logs.list).anyMatch(e -> e.getLevel() == Level.WARN
                && e.getFormattedMessage().contains("joxette.security.erasure-ledger-key"));
    }

    @Test
    void installedAtIsWrittenOnce() throws Exception {
        ErasureLedger l = ledger("", List.of());
        Instant first = l.installedAt().orElseThrow();
        ledger("", List.of());
        assertThat(count("SELECT count(*) FROM entity_erasure_ledger_info")).isEqualTo(1);
        assertThat(l.installedAt()).contains(first);
    }

    @Test
    void truncationsAreKeptPerIncarnation() throws Exception {
        ConfigRepository config = new ConfigRepository(conn, new JoxetteProperties());
        config.upsertEntityType("order", 16);
        ErasureLedger l = ledger("", List.of());
        Instant at = Instant.parse("2026-12-10T10:00:00Z");
        assertThat(l.recordTruncation("order", at)).isEqualTo(1);
        assertThat(l.latestTruncation("order")).contains(at);
        config.deleteEntityType("order");
        config.upsertEntityType("order", 16);   // a new incarnation
        assertThat(l.latestTruncation("order")).isEmpty();
        assertThat(l.recordTruncation("nope", at)).isZero();
    }

    @Test
    void rebuildsRecordTheirStartAndEnd() throws Exception {
        ErasureLedger l = ledger("", List.of());
        Instant started = l.recordRebuildStart();
        assertThat(count("SELECT count(*) FROM known_entities_rebuilds WHERE finished_at IS NULL")).isEqualTo(1);
        l.recordRebuildEnd(started);
        assertThat(count("SELECT count(*) FROM known_entities_rebuilds WHERE finished_at IS NOT NULL")).isEqualTo(1);
    }

    @Test
    void aRebuildEndMatchesItsStartAtMicrosecondPrecision() throws Exception {
        ErasureLedger l = ledger("", List.of());
        Instant started = l.recordRebuildStart();
        l.recordRebuildEnd(started.plusNanos(700));   // a caller holding a nanosecond Instant still closes its row
        assertThat(count("SELECT count(*) FROM known_entities_rebuilds WHERE finished_at IS NOT NULL")).isEqualTo(1);
    }

    @Test
    void aFailingCapabilityWriteWarnsOnce_andItsRecoveryIsLogged() throws Exception {
        Logger capsLogger = (Logger) LoggerFactory.getLogger(NodeCapabilities.class);
        ListAppender<ILoggingEvent> capsLogs = new ListAppender<>();
        capsLogs.start();
        capsLogger.addAppender(capsLogs);
        try {
            NodeCapabilities caps = new NodeCapabilities(conn, "node-a", List.of(NodeCapabilities.DELETION_LEDGER));
            try (Statement st = conn.createStatement()) {
                st.execute("ALTER TABLE node_capabilities RENAME TO node_capabilities_away");
            }
            caps.publish();
            caps.publish();
            caps.publish();
            assertThat(capsLogs.list).filteredOn(e -> e.getLevel() == Level.WARN).hasSize(1);
            try (Statement st = conn.createStatement()) {
                st.execute("ALTER TABLE node_capabilities_away RENAME TO node_capabilities");
            }
            caps.publish();
            assertThat(capsLogs.list).filteredOn(e -> e.getLevel() == Level.INFO).hasSize(1);
            assertThat(count("SELECT count(*) FROM node_capabilities WHERE node = 'node-a'")).isEqualTo(1);
            caps.publish();
            assertThat(capsLogs.list).filteredOn(e -> e.getLevel().isGreaterOrEqual(Level.INFO)).hasSize(2);
        } finally {
            capsLogger.detachAppender(capsLogs);
        }
    }

    @Test
    void rowsOfNodesWithoutAnInstanceRowAreReaped() throws Exception {
        new NodeCapabilities(conn, "gone:1", List.of(NodeCapabilities.DELETION_LEDGER)).publish();
        new NodeCapabilities(conn, "me:2", List.of(NodeCapabilities.DELETION_LEDGER)).publish();
        DuckDBTestSupport.registerLiveInstance(conn, "live:3");
        new NodeCapabilities(conn, "live:3", List.of(NodeCapabilities.DELETION_LEDGER)).publish();
        assertThat(NodeCapabilities.reapStale(conn, "me:2")).isEqualTo(1);
        assertThat(count("SELECT count(*) FROM node_capabilities")).isEqualTo(2);
    }

    @Test
    void aNodeAdvertisesTheDeletionLedgerCapability() throws Exception {
        NodeCapabilities caps = new NodeCapabilities(conn, "node-a", List.of(NodeCapabilities.DELETION_LEDGER));
        caps.publish();
        caps.publish();
        assertThat(count("SELECT count(*) FROM node_capabilities WHERE node = 'node-a' "
                + "AND list_contains(capabilities, 'deletion-ledger')")).isEqualTo(1);
    }

    @Test
    void theSpringConstructorAdvertisesTheDeletionLedgerAndTaggingRulesV2() {
        assertThat(new NodeCapabilities(conn).capabilities())
                .containsExactly(NodeCapabilities.DELETION_LEDGER, NodeCapabilities.TAGGING_RULES_V2);
        assertThat(NodeCapabilities.TAGGING_RULES_V2).isEqualTo("tagging-rules-v2");
    }
}
