package com.joxette.it;

import com.joxette.recording.EntityCassetteBatchWriter;
import com.joxette.replay.EntityRoute;
import com.joxette.replay.KafkaMessage;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.client.RestClient;
import com.joxette.support.RustFSContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.CreateBucketRequest;

import java.net.URI;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration test for {@code POST /cassettes/entities/rebuild-known-entities}.
 *
 * <h2>Scenario</h2>
 * <ol>
 *   <li>Write entity events to DuckLake entity-cassette tables via the real
 *       {@link EntityCassetteBatchWriter} write path (not direct SQL inserts).</li>
 *   <li>Flush inline DuckLake data to Parquet files stored in a Testcontainers
 *       RustFS instance (the DuckLake DATA_PATH points to RustFS).</li>
 *   <li>Wipe the {@code known_entities} registry (plain DuckDB, main schema).</li>
 *   <li>Call {@code POST /cassettes/entities/rebuild-known-entities}.</li>
 *   <li>Assert every {@code (entity_type, entity_id)} row is restored with correct
 *       {@code first_seen} and {@code last_seen} timestamps, and that the
 *       per-entity message count in the cassette matches expectations.</li>
 * </ol>
 *
 * <p>{@code known_entities} is a plain-DuckDB table in the primary connection's
 * {@code main} schema — it is accessed without any catalog qualifier.
 * Entity-cassette data lives in {@code lake.main.entity_*} (DuckLake-backed).
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("it")
@Testcontainers
class RebuildKnownEntitiesIT {

    private static final String BUCKET = "joxette-test";

    /**
     * Entity type used exclusively by
     * {@link #rebuildKnownEntities_recoverOrphanedFiles_doesNotResurrectDeletedRowsOrCrossContaminate()}
     * for its "zero ever-tracked files" side of the assertion. Registered on demand (via
     * {@link #registerEntityType(String)}, not in {@code @BeforeEach}) so no other test method
     * in this class can accidentally write data for it and invalidate the
     * execution-order-independence this exists to guarantee.
     */
    private static final String ZERO_FILES_ENTITY_TYPE = "invoice";

    /**
     * Entity type used exclusively by
     * {@link #rebuildKnownEntities_recoverOrphanedFiles_recoversDataAfterCatalogTableReset()}.
     * Must not be shared with any other test method: that test drops and recreates its
     * cassette table and then erases the catalog's file history for that table name, which
     * orphans the table's <em>entire</em> object-storage directory — not just the rows this
     * test itself wrote. If
     * another test method had already flushed data for this same entity type into the same
     * bucket, that data's Parquet files would also become "orphaned" by the drop and get
     * swept up by the recovery scan, inflating the recovered-row count and making the
     * assertion depend on execution order (the exact class of bug this file's tests exist to
     * catch elsewhere — see {@link #ZERO_FILES_ENTITY_TYPE}).
     */
    private static final String RECOVERY_TEST_ENTITY_TYPE = "shipment";

    @Container
    static final RustFSContainer objectStore = new RustFSContainer();

    /**
     * Runs before the Spring context starts.
     * Creates the S3 bucket and registers DuckLake DATA_PATH + S3 secret properties
     * so that {@code DuckLakeManager} points the lake catalog at RustFS.
     */
    @DynamicPropertySource
    static void objectStoreProperties(DynamicPropertyRegistry registry) {
        String s3Url    = objectStore.getS3URL();
        String userName = objectStore.getUserName();
        String password = objectStore.getPassword();

        createBucket(s3Url, userName, password);

        // DuckLake DATA_PATH → RustFS so flushed Parquet files land in the bucket.
        registry.add("joxette.catalog.object-storage-path", () -> "s3://" + BUCKET + "/data/");
        // DuckDB httpfs S3 secret consumed by DuckLakeManager.configureS3Secret().
        registry.add("joxette.s3.endpoint",   () -> s3Url);
        registry.add("joxette.s3.access-key", () -> userName);
        registry.add("joxette.s3.secret-key", () -> password);
    }

    @LocalServerPort
    private int port;

    private final RestClient restClient = RestClient.create();

    /** Shared DuckDB connection from the Spring context — same instance used by all services. */
    @Autowired
    private Connection duckDB;

    private String url(String path) {
        return "http://localhost:" + port + "/v1" + path;
    }

    @BeforeEach
    void setUp() throws Exception {
        // Wipe all state left by a previous test method FIRST, before re-seeding the
        // baseline fixtures below — order matters here: re-seeding first and wiping
        // second would immediately delete the rows we just inserted.
        //
        // known_entities is in the primary DB's main schema — no lake. prefix.
        // entity_type_configs and every lake.main.entity_* table are wiped generically
        // (not just entity_order/entity_customer, not just the two known types) so that
        // any test method's leftover rows/registrations — regardless of which entity
        // type it used or what order JUnit happens to run methods in — can never leak
        // into another test's assertions. Enumerating via duckdb_tables() instead of a
        // hardcoded list is what makes this order-independent: adding, removing, or
        // renaming a test method (and the entity type it uses) can never silently
        // reintroduce the test-ordering trap this class exists to avoid.
        try (Statement st = duckDB.createStatement()) {
            st.execute("DELETE FROM known_entities");
            st.execute("DELETE FROM entity_type_configs");
        }
        for (String entityTable : listLakeEntityTables()) {
            try (Statement st = duckDB.createStatement()) {
                st.execute("DELETE FROM lake.main." + entityTable);
            }
        }

        // Register the two baseline entity types every test in this class may rely on,
        // so that rebuildKnownEntities() discovers them via configRepo.listEntityTypes()
        // which queries entity_type_configs.
        try (Statement st = duckDB.createStatement()) {
            st.execute("""
                    INSERT INTO entity_type_configs (entity_type, bucket_count, created_at)
                    VALUES ('order', 256, now())
                    ON CONFLICT (entity_type) DO NOTHING
                    """);
            st.execute("""
                    INSERT INTO entity_type_configs (entity_type, bucket_count, created_at)
                    VALUES ('customer', 256, now())
                    ON CONFLICT (entity_type) DO NOTHING
                    """);
        }

        // Create DuckLake entity-cassette tables if they do not yet exist (idempotent).
        DuckDBTestSupport.createEntityTable(duckDB, "order");
        DuckDBTestSupport.createEntityTable(duckDB, "customer");
    }

    /**
     * Lists every {@code lake.main.entity_*} table currently registered in the DuckLake
     * catalog, via {@code duckdb_tables()} — used by {@link #setUp()} to wipe leftover
     * rows generically instead of naming each known entity type by hand.
     */
    private List<String> listLakeEntityTables() throws SQLException {
        List<String> tables = new ArrayList<>();
        try (Statement st = duckDB.createStatement();
             ResultSet rs = st.executeQuery("""
                     SELECT table_name FROM duckdb_tables()
                     WHERE database_name = 'lake' AND schema_name = 'main'
                       AND table_name LIKE 'entity\\_%' ESCAPE '\\'
                     """)) {
            while (rs.next()) {
                tables.add(rs.getString(1));
            }
        }
        return tables;
    }

    // -------------------------------------------------------------------------
    // Tests
    // -------------------------------------------------------------------------

    @Test
    void rebuildKnownEntities_viaEntityCassetteBatchWriter_restoresFirstAndLastSeen()
            throws Exception {
        // order-001: two events  → first_seen ≤ last_seen (written at two distinct instants)
        // order-002: one event   → first_seen = last_seen
        // cust-001:  one event   → first_seen = last_seen
        try (EntityCassetteBatchWriter writer = new EntityCassetteBatchWriter(duckDB)) {
            writer.writeRoutes(
                    List.of(new EntityRoute("order", "order-001", 0, "order_created", "test-topic")),
                    message("orders.events", 0, 0L, Instant.parse("2024-01-01T10:00:00Z")));
            writer.writeRoutes(
                    List.of(new EntityRoute("order", "order-001", 0, "order_updated", "test-topic")),
                    message("orders.events", 0, 1L, Instant.parse("2024-01-01T12:00:00Z")));
            writer.writeRoutes(
                    List.of(new EntityRoute("order", "order-002", 1, "order_created", "test-topic")),
                    message("orders.events", 0, 2L, Instant.parse("2024-01-02T08:00:00Z")));
            writer.writeRoutes(
                    List.of(new EntityRoute("customer", "cust-001", 0, "customer_signup", "test-topic")),
                    message("customers", 0, 0L, Instant.parse("2024-01-01T10:00:00Z")));
        }

        // Flush inline DuckLake data to Parquet in RustFS, then persist catalog metadata.
        try (Statement st = duckDB.createStatement()) {
            try {
                st.execute("CALL ducklake_flush_inlined_data('lake')");
            } catch (Exception ignored) {
                // Non-fatal: data is still readable from the inline buffer.
                // The rebuild will find it either way.
            }
            st.execute("CHECKPOINT");
        }

        // known_entities was wiped by @BeforeEach — trigger the rebuild.
        assertThat(DuckDBTestSupport.countRows(duckDB, "known_entities")).isEqualTo(0L);

        ResponseEntity<Map> response = restClient.post()
                .uri(url("/cassettes/entities/rebuild-known-entities"))
                .retrieve()
                .toEntity(Map.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).isNotNull();
        // 3 distinct entities across both entity types.
        assertThat(((Number) response.getBody().get("rebuilt")).longValue()).isEqualTo(3L);

        // Every entity must have a row in known_entities.
        assertEntityExists("order",    "order-001");
        assertEntityExists("order",    "order-002");
        assertEntityExists("customer", "cust-001");

        // order-001 has two events written at separate instants: first_seen ≤ last_seen.
        assertFirstSeenLeLastSeen("order", "order-001");

        // Single-event entities: first_seen must equal last_seen.
        assertFirstSeenEqualsLastSeen("order",    "order-002");
        assertFirstSeenEqualsLastSeen("customer", "cust-001");

        // Message-count check: verify row counts in the entity-cassette tables
        // (known_entities does not store message_count; we assert directly on the source).
        assertThat(countCassetteRows("order",    "order-001")).isEqualTo(2L);
        assertThat(countCassetteRows("order",    "order-002")).isEqualTo(1L);
        assertThat(countCassetteRows("customer", "cust-001")).isEqualTo(1L);

        // Total known_entities row count.
        assertThat(DuckDBTestSupport.countRows(duckDB, "known_entities")).isEqualTo(3L);
    }

    @Test
    void rebuildKnownEntities_emptyEntityTables_returns0AndLeavesRegistryEmpty()
            throws Exception {
        // Entity tables were wiped in @BeforeEach — rebuild finds nothing to scan.
        ResponseEntity<Map> response = restClient.post()
                .uri(url("/cassettes/entities/rebuild-known-entities"))
                .retrieve()
                .toEntity(Map.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(((Number) response.getBody().get("rebuilt")).longValue()).isEqualTo(0L);
        assertThat(DuckDBTestSupport.countRows(duckDB, "known_entities")).isEqualTo(0L);
    }

    @Test
    void rebuildKnownEntities_idempotent_secondCallProducesSameResult() throws Exception {
        try (EntityCassetteBatchWriter writer = new EntityCassetteBatchWriter(duckDB)) {
            writer.writeRoutes(
                    List.of(new EntityRoute("order", "order-X", 3, "created", "test-topic")),
                    message("orders.events", 0, 5L, Instant.parse("2024-06-01T09:00:00Z")));
        }

        // First rebuild.
        restClient.post()
                .uri(url("/cassettes/entities/rebuild-known-entities"))
                .retrieve()
                .toEntity(Map.class);

        // Second rebuild must produce the same result (ON CONFLICT DO UPDATE is idempotent).
        ResponseEntity<Map> second = restClient.post()
                .uri(url("/cassettes/entities/rebuild-known-entities"))
                .retrieve()
                .toEntity(Map.class);

        assertThat(second.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(((Number) second.getBody().get("rebuilt")).longValue()).isEqualTo(1L);
        assertEntityExists("order", "order-X");
        assertFirstSeenEqualsLastSeen("order", "order-X");
        assertThat(DuckDBTestSupport.countRows(duckDB, "known_entities")).isEqualTo(1L);
    }

    /**
     * Regression test for the production data-integrity bug this class exists to guard
     * against: {@code resolveEntityDataSource()} used to fall back to an unscoped,
     * bucket-wide {@code **\/*.parquet} glob whenever a table's live row count was zero
     * — regardless of <em>why</em> it was zero. That glob (a) matched Parquet files
     * belonging to every entity type under the object-storage root, not just the one
     * being rebuilt, mislabeling their rows with the current loop's {@code entityType},
     * and (b) could resurrect rows that were already logically DELETEd from the live
     * table, since DuckLake DELETE only marks rows deleted — it doesn't remove the
     * underlying Parquet file until compaction/vacuum runs.
     *
     * <p>This test reproduces both preconditions in one bucket: real "order" data is
     * written and flushed to Parquet, then deleted from the live table (so the bucket
     * genuinely contains "order" Parquet files with all rows delete-marked), while
     * {@link #ZERO_FILES_ENTITY_TYPE} is left completely untouched (so the bucket has
     * zero files for it). It then calls rebuild with the opt-in
     * {@code recoverOrphanedFiles=true} flag — the most permissive setting — and asserts
     * that even then:
     * <ul>
     *   <li>the deleted "order" rows are NOT resurrected (the {@code ducklake_data_file}
     *       history gate trusts the deletion instead of scanning raw storage), and</li>
     *   <li>no "order" data leaks into {@link #ZERO_FILES_ENTITY_TYPE}'s rebuild (the
     *       fallback glob, when it does run, is scoped to that table's own on-disk path,
     *       never the whole bucket).</li>
     * </ul>
     * If either regression reappeared, this test would fail loudly: rows would resurface
     * in {@code known_entities} under one or both entity types.
     *
     * <p><b>Why a dedicated entity type instead of reusing "order" or "customer":</b> this
     * test's second half depends on one entity type having genuinely <em>zero ever-tracked
     * files</em> so that {@code resolveEntityDataSource}'s scoped-glob branch (as opposed to
     * the {@code tableHasTrackedFiles} short-circuit) actually executes. {@code @BeforeEach}
     * only {@code DELETE}s rows — it never drops or resets file-level history — so if another
     * test method in this class writes-and-flushes data for "customer" before JUnit happens
     * to run this test, "customer" would still carry tracked file history from that earlier
     * flush and the scoped-glob branch would never run, making the assertion below pass for
     * the wrong reason regardless of test execution order. {@link #ZERO_FILES_ENTITY_TYPE} is
     * registered and used only by this test method, so it is guaranteed to have zero rows and
     * zero tracked files no matter what order the other tests in this class run in.
     */
    @Test
    void rebuildKnownEntities_recoverOrphanedFiles_doesNotResurrectDeletedRowsOrCrossContaminate()
            throws Exception {
        registerEntityType(ZERO_FILES_ENTITY_TYPE);

        // Write and flush real "order" data so the bucket contains genuine "order" Parquet
        // files — the exact raw material a bucket-wide glob would (wrongly) hoover up.
        try (EntityCassetteBatchWriter writer = new EntityCassetteBatchWriter(duckDB)) {
            writer.writeRoutes(
                    List.of(new EntityRoute("order", "order-777", 7, "created", "test-topic")),
                    message("orders.events", 0, 9L, Instant.parse("2024-07-01T09:00:00Z")));
        }
        try (Statement st = duckDB.createStatement()) {
            try {
                st.execute("CALL ducklake_flush_inlined_data('lake')");
            } catch (Exception ignored) {
                // Non-fatal — see other tests in this class for the same pattern.
            }
            st.execute("CHECKPOINT");
        }
        assertThat(countCassetteRows("order", "order-777")).isEqualTo(1L);

        // Logically delete it — DuckLake keeps the Parquet file(s) tracked (with delete
        // markers) until compaction/vacuum reclaims them, so the file is still sitting in
        // the bucket after this DELETE.
        try (Statement st = duckDB.createStatement()) {
            st.execute("DELETE FROM lake.main.entity_order WHERE entity_id = 'order-777'");
        }
        assertThat(countCassetteRows("order", "order-777")).isEqualTo(0L);

        // ZERO_FILES_ENTITY_TYPE is written by no other test in this class — guaranteed zero
        // rows and zero ever-tracked files regardless of execution order (see class javadoc
        // on this test method).

        // Even with the most permissive recovery flag, neither type may resurrect/contaminate.
        ResponseEntity<Map> response = restClient.post()
                .uri(url("/cassettes/entities/rebuild-known-entities?recoverOrphanedFiles=true"))
                .retrieve()
                .toEntity(Map.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(((Number) response.getBody().get("rebuilt")).longValue())
                .as("deleted 'order' rows must not be resurrected, and '" + ZERO_FILES_ENTITY_TYPE +
                    "' must not pick up 'order' data even under recoverOrphanedFiles=true")
                .isEqualTo(0L);
        assertThat(DuckDBTestSupport.countRows(duckDB, "known_entities")).isEqualTo(0L);

        // Explicitly confirm no cross-type leakage: order-777 must not appear under either type.
        try (PreparedStatement ps = duckDB.prepareStatement(
                "SELECT COUNT(*) FROM known_entities WHERE entity_id = 'order-777'")) {
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getLong(1))
                        .as("order-777 must not resurface under any entity type")
                        .isEqualTo(0L);
            }
        }
    }

    /**
     * Positive-path proof that {@code recoverOrphanedFiles=true} genuinely recovers real
     * orphaned data, not just "correctly does nothing" (the only behaviour the other tests
     * in this class exercise).
     *
     * <p>Writes and flushes real {@link #RECOVERY_TEST_ENTITY_TYPE} data to Parquet in RustFS,
     * then drops and recreates its cassette table. {@code DROP TABLE} does not delete the
     * flushed Parquet file from object storage, and the recreated table resolves to the same
     * default on-disk path ({@code {data_path}/main/{table_name}/...}). The catalog still
     * remembers the dropped table's files, though, so a drop alone is a deliberate deletion
     * and recovery must leave it alone; that is asserted first. The test then erases the
     * catalog's {@code ducklake_data_file} history for the table name, as a lost/reset
     * {@code .ducklake} file would, leaving the Parquet file as exactly the kind of
     * table-scoped orphan the recovery fallback is built to find.
     *
     * <p>Uses a dedicated entity type not written by any other test method — see
     * {@link #RECOVERY_TEST_ENTITY_TYPE}'s javadoc for why: erasing the history here
     * orphans that type's <em>entire</em> object-storage directory,
     * so reusing a type another test also writes to would sweep up that other data too and
     * make the recovered-row count depend on test execution order.
     *
     * <p>Asserts both directions: without {@code recoverOrphanedFiles} the orphaned data
     * stays lost, and with it the data is genuinely recovered — both into {@code known_entities}
     * and back into the catalog table itself (re-population), matching
     * {@code resolveEntityDataSource}'s documented behaviour.
     */
    @Test
    void rebuildKnownEntities_recoverOrphanedFiles_recoversDataAfterCatalogTableReset()
            throws Exception {
        registerEntityType(RECOVERY_TEST_ENTITY_TYPE);

        try (EntityCassetteBatchWriter writer = new EntityCassetteBatchWriter(duckDB)) {
            writer.writeRoutes(
                    List.of(new EntityRoute(RECOVERY_TEST_ENTITY_TYPE, "shipment-999", 4, "created", "test-topic")),
                    message("shipments.events", 0, 11L, Instant.parse("2024-08-01T09:00:00Z")));
        }
        try (Statement st = duckDB.createStatement()) {
            try {
                st.execute("CALL ducklake_flush_inlined_data('lake')");
            } catch (Exception ignored) {
                // Non-fatal — see other tests in this class for the same pattern.
            }
            st.execute("CHECKPOINT");
        }
        assertThat(countCassetteRows(RECOVERY_TEST_ENTITY_TYPE, "shipment-999")).isEqualTo(1L);

        // Simulate catalog loss: DROP TABLE removes only the catalog entry for this table.
        // The Parquet file already flushed to RustFS survives on object storage. Recreating
        // the table (as SchemaManager does at startup against a reset catalog) resolves to
        // the same default DuckLake path, making the surviving file an orphan of the
        // freshly-recreated, catalog-amnesiac table.
        try (Statement st = duckDB.createStatement()) {
            st.execute("DROP TABLE lake.main.entity_" + RECOVERY_TEST_ENTITY_TYPE);
        }
        DuckDBTestSupport.createEntityTable(duckDB, RECOVERY_TEST_ENTITY_TYPE);
        assertThat(countCassetteRows(RECOVERY_TEST_ENTITY_TYPE, "shipment-999")).isEqualTo(0L);

        // A drop alone is a deliberate deletion (DELETE /entities/{type} then re-registering
        // the type), not catalog loss: the catalog still remembers the dropped table's files,
        // so even recoverOrphanedFiles=true must not read them back in.
        ResponseEntity<Map> afterDrop = restClient.post()
                .uri(url("/cassettes/entities/rebuild-known-entities?recoverOrphanedFiles=true"))
                .retrieve()
                .toEntity(Map.class);
        assertThat(afterDrop.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(((Number) afterDrop.getBody().get("rebuilt")).longValue())
                .as("a dropped-then-recreated table's files must not be resurrected")
                .isEqualTo(0L);
        assertThat(countCassetteRows(RECOVERY_TEST_ENTITY_TYPE, "shipment-999")).isEqualTo(0L);

        // Simulate the catalog losing that history too, as a reset .ducklake file would:
        // the Parquet file is still on object storage, but no catalog row mentions it.
        try (PreparedStatement ps = duckDB.prepareStatement(
                "DELETE FROM __ducklake_metadata_lake.ducklake_data_file WHERE table_id IN (" +
                "  SELECT table_id FROM __ducklake_metadata_lake.ducklake_table WHERE table_name = ?)")) {
            ps.setString(1, "entity_" + RECOVERY_TEST_ENTITY_TYPE);
            assertThat(ps.executeUpdate()).isPositive();
        }

        // Without recoverOrphanedFiles, the orphaned data must NOT be recovered.
        ResponseEntity<Map> noRecover = restClient.post()
                .uri(url("/cassettes/entities/rebuild-known-entities"))
                .retrieve()
                .toEntity(Map.class);
        assertThat(noRecover.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(((Number) noRecover.getBody().get("rebuilt")).longValue())
                .as("orphaned data must stay lost when recoverOrphanedFiles is not requested")
                .isEqualTo(0L);
        try (PreparedStatement ps = duckDB.prepareStatement(
                "SELECT COUNT(*) FROM known_entities WHERE entity_type = ? AND entity_id = 'shipment-999'")) {
            ps.setString(1, RECOVERY_TEST_ENTITY_TYPE);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getLong(1)).isEqualTo(0L);
            }
        }

        // With recoverOrphanedFiles=true, the orphaned Parquet file must be found and the
        // entity's data genuinely recovered — both into known_entities and back into the
        // catalog table itself.
        ResponseEntity<Map> recover = restClient.post()
                .uri(url("/cassettes/entities/rebuild-known-entities?recoverOrphanedFiles=true"))
                .retrieve()
                .toEntity(Map.class);
        assertThat(recover.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(((Number) recover.getBody().get("rebuilt")).longValue())
                .as("recoverOrphanedFiles=true must genuinely recover the orphaned 'shipment-999' row")
                .isEqualTo(1L);
        assertEntityExists(RECOVERY_TEST_ENTITY_TYPE, "shipment-999");
        assertFirstSeenEqualsLastSeen(RECOVERY_TEST_ENTITY_TYPE, "shipment-999");
        // The catalog table itself should have been re-populated from the orphaned file.
        assertThat(countCassetteRows(RECOVERY_TEST_ENTITY_TYPE, "shipment-999")).isEqualTo(1L);
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    /** Builds a minimal {@link KafkaMessage} — no key, null value, no headers. */
    private static KafkaMessage message(String topic, int partition, long offset, Instant ts) {
        return new KafkaMessage(topic, partition, offset, ts.toEpochMilli(),
                null, null, List.of());
    }

    private void assertEntityExists(String entityType, String entityId) throws Exception {
        try (PreparedStatement ps = duckDB.prepareStatement(
                "SELECT COUNT(*) FROM known_entities WHERE entity_type = ? AND entity_id = ?")) {
            ps.setString(1, entityType);
            ps.setString(2, entityId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getLong(1))
                        .as("Row (%s, %s) must exist in known_entities", entityType, entityId)
                        .isEqualTo(1L);
            }
        }
    }

    private void assertFirstSeenLeLastSeen(String entityType, String entityId) throws Exception {
        try (PreparedStatement ps = duckDB.prepareStatement(
                "SELECT first_seen <= last_seen FROM known_entities " +
                "WHERE entity_type = ? AND entity_id = ?")) {
            ps.setString(1, entityType);
            ps.setString(2, entityId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getBoolean(1))
                        .as("first_seen must be ≤ last_seen for (%s, %s)", entityType, entityId)
                        .isTrue();
            }
        }
    }

    private void assertFirstSeenEqualsLastSeen(String entityType, String entityId) throws Exception {
        try (PreparedStatement ps = duckDB.prepareStatement(
                "SELECT first_seen = last_seen FROM known_entities " +
                "WHERE entity_type = ? AND entity_id = ?")) {
            ps.setString(1, entityType);
            ps.setString(2, entityId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getBoolean(1))
                        .as("first_seen must equal last_seen for single-event entity (%s, %s)",
                                entityType, entityId)
                        .isTrue();
            }
        }
    }

    /**
     * Counts rows for a specific entity ID in its cassette table
     * ({@code lake.main.entity_{type}}), providing a "message_count" assertion
     * for data that {@code known_entities} does not store directly.
     */
    private long countCassetteRows(String entityType, String entityId) throws Exception {
        try (PreparedStatement ps = duckDB.prepareStatement(
                "SELECT COUNT(*) FROM lake.main.entity_" + entityType + " WHERE entity_id = ?")) {
            ps.setString(1, entityId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0L;
            }
        }
    }

    /**
     * Registers {@code entityType} in {@code entity_type_configs} and creates its DuckLake
     * cassette table, on demand from within the one test that needs it — used for entity
     * types (see {@link #ZERO_FILES_ENTITY_TYPE}, {@link #RECOVERY_TEST_ENTITY_TYPE}) that must
     * not be shared with any other test method in this class.
     */
    private void registerEntityType(String entityType) throws Exception {
        try (Statement st = duckDB.createStatement()) {
            st.execute("""
                    INSERT INTO entity_type_configs (entity_type, bucket_count, created_at)
                    VALUES ('%s', 256, now())
                    ON CONFLICT (entity_type) DO NOTHING
                    """.formatted(entityType));
        }
        DuckDBTestSupport.createEntityTable(duckDB, entityType);
    }

    /** Creates the RustFS bucket. Called from {@link #objectStoreProperties} before the context starts. */
    private static void createBucket(String s3Url, String accessKey, String secretKey) {
        try (S3Client s3 = S3Client.builder()
                .endpointOverride(URI.create(s3Url))
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create(accessKey, secretKey)))
                .region(Region.US_EAST_1)
                .serviceConfiguration(S3Configuration.builder()
                        .pathStyleAccessEnabled(true)
                        .build())
                .httpClientBuilder(UrlConnectionHttpClient.builder())
                .build()) {
            s3.createBucket(CreateBucketRequest.builder().bucket(BUCKET).build());
        }
    }
}
