package com.joxette.replay;

import tools.jackson.databind.ObjectMapper;
import com.joxette.api.error.SnapshotVerificationException;
import com.joxette.config.JoxetteProperties;
import com.joxette.management.ConfigRepository;
import com.joxette.recording.RecordingCoordinator;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.stream.Stream;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for the recorder pause/resume exception-safety of
 * {@link CassetteLifecycleService#restoreSnapshot(String)}.
 *
 * <p>Covers the two failure modes identified in review of commit {@code 6bf8884}:
 * <ol>
 *   <li>{@link RecordingCoordinator#stopAll()} throwing must not skip the resume
 *       of already-paused topics — the pause set is captured before any stop
 *       attempt, and every topic in it is resumed in the {@code finally} block
 *       regardless of what happens in the {@code try}.</li>
 *   <li>A single {@link RecordingCoordinator#restartTopic(String)} failure during
 *       resume must not (a) skip resuming the remaining topics or (b) mask an
 *       exception the {@code try} block was already propagating (e.g. a
 *       {@link SnapshotVerificationException}).</li>
 * </ol>
 *
 * <p>Uses a real in-memory DuckDB connection (via {@link DuckDBTestSupport}) so
 * {@code createSnapshot}/{@code restoreSnapshot} exercise real {@code EXPORT
 * DATABASE}/{@code IMPORT DATABASE} SQL, but mocks {@link RecordingCoordinator}
 * (a plain Spring-managed class, not an actor) to inject per-topic failures.
 */
class CassetteLifecycleServiceRestoreResilienceTest {

    private static final String SNAPSHOT_NAME = "resilience-snap";
    private static final Set<String> PAUSED_TOPICS = Set.of("topic-a", "topic-b", "topic-c");

    @TempDir
    Path tempDir;

    private Connection duckDB;
    private RecordingCoordinator recordingCoordinator;
    private CassetteLifecycleService service;
    private ConfigRepository configRepo;

    @BeforeEach
    void setUp() throws SQLException {
        duckDB = DuckDBTestSupport.newConnection();
        DuckDBTestSupport.createGeneralCassetteTable(duckDB, "seed-topic");
        DuckDBTestSupport.insertCassetteRow(duckDB, "seed-topic", 0, 0L,
                Instant.parse("2024-01-01T00:00:00Z"), Instant.now(), "k1", "v1".getBytes());

        JoxetteProperties properties = new JoxetteProperties();
        properties.getCatalog().setPath(tempDir.resolve("joxette.ducklake").toString());

        configRepo = new ConfigRepository(duckDB, properties);
        recordingCoordinator = mock(RecordingCoordinator.class);
        when(recordingCoordinator.activeTopics()).thenReturn(PAUSED_TOPICS);

        service = new CassetteLifecycleService(
                duckDB, properties, configRepo, Optional.empty(),
                recordingCoordinator, new ObjectMapper(),
                new com.joxette.compaction.CompactionLockManager(duckDB, properties,
                        DuckDBTestSupport.newInstanceRegistry(duckDB)),
                mock(com.joxette.recording.DuckLakeWriteChannel.class),
                mock(com.joxette.index.EntityIndexScrubService.class));

        service.createSnapshot(SNAPSHOT_NAME);
    }

    @AfterEach
    void tearDown() throws SQLException {
        duckDB.close();
    }

    @Test
    void restoreSnapshot_whenStopAllThrows_stillResumesEveryPausedTopic() throws SQLException {
        // Regression test for the original bug: stopAll() was called BEFORE the
        // try block, so a throw here meant the finally-resume block never ran at all.
        doThrow(new RuntimeException("stopAll boom")).when(recordingCoordinator).stopAll();

        assertThatThrownBy(() -> service.restoreSnapshot(SNAPSHOT_NAME))
                .isInstanceOf(RuntimeException.class)
                .hasMessage("stopAll boom");

        for (String topic : PAUSED_TOPICS) {
            verify(recordingCoordinator, times(1)).restartTopic(topic);
        }
    }

    @Test
    void restoreSnapshot_whenOneTopicFailsToResume_othersStillResume() throws SQLException {
        doThrow(new RuntimeException("resume boom")).when(recordingCoordinator).restartTopic(eq("topic-b"));

        // No stored row_counts mismatch here — restore itself succeeds, so this
        // proves the per-topic resume failure is swallowed rather than propagated.
        service.restoreSnapshot(SNAPSHOT_NAME);

        for (String topic : PAUSED_TOPICS) {
            verify(recordingCoordinator, times(1)).restartTopic(topic);
        }
    }

    @Test
    void restoreSnapshot_whenReloadingALakeTableFails_existingRowsAreNotWiped() throws Exception {
        // The per-table restore is DELETE then INSERT … SELECT * FROM read_parquet(…).
        // Corrupting the snapshot's Parquet file makes the INSERT fail after the DELETE
        // has run; that DELETE must not be allowed to commit on its own.
        Path parquet = tempDir.resolve("snapshots").resolve(SNAPSHOT_NAME)
                .resolve("lake").resolve("general_seed_topic.parquet");
        Files.writeString(parquet, "not a parquet file");

        assertThatThrownBy(() -> service.restoreSnapshot(SNAPSHOT_NAME))
                .isInstanceOf(SQLException.class);

        assertThat(countRows("general_seed_topic")).isEqualTo(1L);
    }

    /**
     * A backup and the live table may disagree on {@code ix_stamp}: a backup taken before the column existed restores
     * into a migrated table with NULL stamps; a backup that has it restores into a table that lacks it (an older lake
     * snapshot restored, a failed migration) by adding the column first, keeping the backup's stamps.
     */
    @ParameterizedTest(name = "backup has ix_stamp: {0}")
    @ValueSource(booleans = {false, true})
    void restoreSnapshot_whenBackupAndTableDisagreeOnIxStamp(boolean backupHasIxStamp) throws Exception {
        try (Statement st = duckDB.createStatement()) {
            if (backupHasIxStamp) st.execute("UPDATE lake.main.general_seed_topic SET ix_stamp = 'snap'");
            else st.execute("ALTER TABLE lake.main.general_seed_topic DROP COLUMN ix_stamp");
        }
        service.createSnapshot("ix-stamp-snap");
        try (Statement st = duckDB.createStatement()) {
            if (backupHasIxStamp) {
                st.execute("ALTER TABLE lake.main.general_seed_topic DROP COLUMN ix_stamp");
            } else {
                st.execute("ALTER TABLE lake.main.general_seed_topic ADD COLUMN ix_stamp VARCHAR");
                st.execute("UPDATE lake.main.general_seed_topic SET ix_stamp = 'live'");
            }
        }

        service.restoreSnapshot("ix-stamp-snap");

        assertThat(countRows("general_seed_topic")).isEqualTo(1L);
        try (Statement st = duckDB.createStatement();
             ResultSet rs = st.executeQuery("SELECT ix_stamp FROM lake.main.general_seed_topic")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(1)).isEqualTo(backupHasIxStamp ? "snap" : null);
        }
    }

    @Test
    void restoreSnapshot_whenResumeFailsAfterVerificationFailure_originalExceptionSurvives() throws SQLException {
        // Corrupt the stored row_counts so verifyRestoredRowCounts() detects a
        // mismatch and throws SnapshotVerificationException from the try block.
        try (Statement st = duckDB.createStatement()) {
            st.execute("UPDATE snapshots SET row_counts = '{\"general_seed_topic\": 999}' " +
                    "WHERE name = '" + SNAPSHOT_NAME + "'");
        }
        // Every resume also fails — if the finally block's own exception could mask
        // the try block's exception, this test would see a resume RuntimeException
        // instead of the SnapshotVerificationException.
        doThrow(new RuntimeException("resume boom")).when(recordingCoordinator).restartTopic(org.mockito.ArgumentMatchers.anyString());

        assertThatThrownBy(() -> service.restoreSnapshot(SNAPSHOT_NAME))
                .isInstanceOf(SnapshotVerificationException.class);

        for (String topic : PAUSED_TOPICS) {
            verify(recordingCoordinator, times(1)).restartTopic(topic);
        }
    }

    /**
     * A snapshot taken before the tagging-rules rebuild (spec 9.1) holds the legacy {@code topic_message_type_matchers};
     * the restore migrates it at once, so tagging keeps working without a restart.
     */
    @Test
    void restoringASnapshotWithLegacyTaggingRulesMigratesThem() throws Exception {
        try (Statement st = duckDB.createStatement()) {
            st.execute("DROP TABLE topic_message_type_matchers");
            st.execute("""
                    CREATE TABLE topic_message_type_matchers (
                        topic VARCHAR NOT NULL, message_type VARCHAR NOT NULL, id_source VARCHAR NOT NULL,
                        id_expression VARCHAR NOT NULL, PRIMARY KEY (topic, message_type))""");
            st.execute("INSERT INTO topic_message_type_matchers VALUES ('a', 'Second', 'value', '$.s')");
            st.execute("INSERT INTO topic_message_type_matchers VALUES ('a', 'First', 'header', 'x-type')");
        }
        service.createSnapshot("legacy-tagging");
        com.joxette.db.SchemaManager.createConfigTables(duckDB);   // the live database is on the new shape again

        service.restoreSnapshot("legacy-tagging");

        assertThat(configRepo.listTopicMatchers("a"))
                .extracting(m -> m.messageType(), m -> m.ordinal(), m -> m.labelFrom(), m -> m.idExpression())
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple("Second", 0, com.joxette.management.LabelFrom.LITERAL, "$.s"),
                        org.assertj.core.groups.Tuple.tuple("First", 1, com.joxette.management.LabelFrom.LITERAL, "x-type"));
    }

    @org.junit.jupiter.params.ParameterizedTest(name = "[{index}] {0} -> stripped={1}")
    @org.junit.jupiter.params.provider.CsvSource(delimiter = '|', value = {
            "CREATE TABLE entity_erasures(entity_type VARCHAR);|true",
            "CREATE OR REPLACE TABLE main.node_capabilities(node VARCHAR);|true",
            "CREATE TABLE \"main\".\"entity_truncations\" (entity_type VARCHAR);|true",
            "CREATE INDEX ix ON known_entities_rebuilds(started_at);|true",
            "COPY entity_erasure_ledger_info FROM '/s/entity_erasure_ledger_info.csv' (FORMAT 'csv');|true",
            "COPY \"main\".\"entity_erasures\" FROM '/s/entity_erasures.csv' (FORMAT 'csv');|true",
            "CREATE OR REPLACE TABLE reroute_jobs(id VARCHAR PRIMARY KEY);|true",
            "COPY \"main\".\"reroute_jobs\" FROM '/s/reroute_jobs.csv' (FORMAT 'csv');|true",
            "CREATE TABLE reroute_jobs_old(id VARCHAR);|false",
            "CREATE TABLE entity_erasures_archive(x INTEGER);|false",
            "CREATE OR REPLACE TABLE topic_configs(topic VARCHAR);|false",
            "COPY snapshots FROM '/s/entity_erasures.csv' (FORMAT 'csv');|false",
            "CREATE SEQUENCE IF NOT EXISTS seq_entity_erasures START 1;|false"})
    void thePreservedTablesAreStrippedFromTheSnapshotSql(String statement, boolean stripped) throws Exception {
        Path dir = Files.createDirectories(tempDir.resolve("strip"));
        String other = "CREATE TABLE kept(x INTEGER);\n";
        Files.writeString(dir.resolve("schema.sql"), other + statement + "\n");
        Files.writeString(dir.resolve("load.sql"), statement + "\n" + other);

        CassetteLifecycleService.excludePreservedTablesFromRestore(dir);

        String expected = stripped ? other : null;
        assertThat(Files.readString(dir.resolve("schema.sql"))).isEqualTo(stripped ? expected : other + statement + "\n");
        assertThat(Files.readString(dir.resolve("load.sql"))).isEqualTo(stripped ? expected : statement + "\n" + other);
    }

    /**
     * Review S5: a restore leaves {@code reroute_jobs} as it is. A job that was active in the snapshot doesn't come back
     * active (it would have no runner and block its topic with 409 active-job), and jobs created after the snapshot stay.
     */
    @Test
    void aRestoreLeavesTheRerouteJobsAsTheyAre() throws Exception {
        insertJob("j1", "RUNNING");
        service.createSnapshot("with-jobs");
        try (Statement st = duckDB.createStatement()) {
            st.execute("UPDATE reroute_jobs SET status = 'SUCCEEDED' WHERE id = 'j1'");
        }
        insertJob("j2", "PENDING");

        service.restoreSnapshot("with-jobs");

        Map<String, String> jobs = new TreeMap<>();
        try (Statement st = duckDB.createStatement();
             ResultSet rs = st.executeQuery("SELECT id, status FROM reroute_jobs ORDER BY id")) {
            while (rs.next()) jobs.put(rs.getString(1), rs.getString(2));
        }
        assertThat(jobs).isEqualTo(Map.of("j1", "SUCCEEDED", "j2", "PENDING"));
    }

    private void insertJob(String id, String status) throws SQLException {
        try (java.sql.PreparedStatement ps = duckDB.prepareStatement("INSERT INTO reroute_jobs (id, topic, scope, "
                + "source_types, status, created_at) VALUES (?, 'feed', '[\"messageTypes\"]', '[]', ?, now())")) {
            ps.setString(1, id);
            ps.setString(2, status);
            ps.executeUpdate();
        }
    }

    /** A restore reads its snapshot but never writes to it: it can be repeated, and the backup stays as it was taken. */
    @Test
    void theSameSnapshotRestoresTwice_andItsFilesAreUnchanged() throws Exception {
        Path snapshotDir = tempDir.resolve("snapshots").resolve(SNAPSHOT_NAME);
        Map<Path, String> before = hashes(snapshotDir);

        service.restoreSnapshot(SNAPSHOT_NAME);
        service.restoreSnapshot(SNAPSHOT_NAME);

        assertThat(hashes(snapshotDir)).isEqualTo(before);
        assertThat(countRows("general_seed_topic")).isEqualTo(1L);
        // the staging copies are gone
        Path staging = tempDir.resolve(CassetteLifecycleService.RESTORE_STAGING_DIR);
        try (Stream<Path> left = Files.exists(staging) ? Files.list(staging) : Stream.empty()) {
            assertThat(left).isEmpty();
        }
    }

    @Test
    void eachRestoreStagesItsOwnCopyOfTheTopLevelFiles() throws Exception {
        Path snapshotDir = tempDir.resolve("snapshots").resolve(SNAPSHOT_NAME);
        Path staging = tempDir.resolve("staging");
        Path a = CassetteLifecycleService.stageSnapshotForImport(snapshotDir, staging);
        Path b = CassetteLifecycleService.stageSnapshotForImport(snapshotDir, staging);
        try {
            assertThat(a).isNotEqualTo(b);
            for (Path copy : List.of(a, b)) {
                assertThat(copy.resolve("schema.sql")).exists();
                assertThat(copy.resolve("load.sql")).exists();
                assertThat(copy.resolve("lake")).doesNotExist();
            }
        } finally {
            CassetteLifecycleService.deleteRecursively(a);
            CassetteLifecycleService.deleteRecursively(b);
        }
        assertThat(a).doesNotExist();
    }

    /** A copy a crashed restore left behind holds config rows (broker passwords, the ledger): startup and restores remove it. */
    @Test
    void leftoverStagingCopiesAreRemovedAtStartupAndBeforeARestore() throws Exception {
        Path staging = tempDir.resolve(CassetteLifecycleService.RESTORE_STAGING_DIR);
        Path leftover = Files.createDirectories(staging.resolve("crashed-123"));
        Files.writeString(leftover.resolve("broker_configs.csv"), "secret");

        service.clearRestoreStaging();
        assertThat(leftover).doesNotExist();

        Files.createDirectories(leftover);
        Files.writeString(leftover.resolve("broker_configs.csv"), "secret");
        service.restoreSnapshot(SNAPSHOT_NAME);
        try (Stream<Path> left = Files.list(staging)) {
            assertThat(left).isEmpty();
        }
    }

    @Test
    void aCopyThatFailsHalfwayIsRemoved() throws Exception {
        Path snapshotDir = Files.createDirectories(tempDir.resolve("half"));
        Files.writeString(snapshotDir.resolve("a.sql"), "x");
        Path unreadable = Files.writeString(snapshotDir.resolve("b.csv"), "y");
        assertThat(unreadable.toFile().setReadable(false)).isTrue();
        Path staging = tempDir.resolve("staging-half");
        try {
            assertThatThrownBy(() -> CassetteLifecycleService.stageSnapshotForImport(snapshotDir, staging))
                    .isInstanceOf(java.io.UncheckedIOException.class);
        } finally {
            unreadable.toFile().setReadable(true);
        }
        try (Stream<Path> left = Files.list(staging)) {
            assertThat(left).isEmpty();
        }
    }

    @Test
    void aStagingFailureStillResumesEveryPausedTopic() throws Exception {
        // the staging parent is a file: the copy can't be made
        Files.writeString(tempDir.resolve(CassetteLifecycleService.RESTORE_STAGING_DIR), "not a directory");

        assertThatThrownBy(() -> service.restoreSnapshot(SNAPSHOT_NAME)).isInstanceOf(java.io.UncheckedIOException.class);

        for (String topic : PAUSED_TOPICS) {
            verify(recordingCoordinator, times(1)).restartTopic(topic);
        }
        assertThat(countRows("general_seed_topic")).isEqualTo(1L);
    }

    private static Map<Path, String> hashes(Path dir) throws Exception {
        Map<Path, String> out = new TreeMap<>();
        try (Stream<Path> files = Files.walk(dir)) {
            for (Path f : files.filter(Files::isRegularFile).toList()) {
                byte[] digest = MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(f));
                out.put(dir.relativize(f), HexFormat.of().formatHex(digest));
            }
        }
        return out;
    }

    private long countRows(String table) throws SQLException {
        try (Statement st = duckDB.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM lake.main." + table)) {
            rs.next();
            return rs.getLong(1);
        }
    }
}
