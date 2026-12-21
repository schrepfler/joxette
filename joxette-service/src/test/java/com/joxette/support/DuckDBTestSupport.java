package com.joxette.support;

import com.joxette.replay.HeadersHelper;

import java.sql.*;
import java.time.Instant;

/**
 * Utility for creating and seeding an in-memory DuckDB connection in tests.
 *
 * <h2>Schema layout</h2>
 * <p>Matches production exactly:
 * <ul>
 *   <li>A secondary in-memory DuckDB database is ATTACHed as {@code lake}, giving
 *       three-part name support: {@code lake.main.<table>}.</li>
 *   <li>Config and compaction tables ({@code topic_configs}, {@code entity_type_configs},
 *       {@code entity_source_mappings}, {@code entity_source_matchers},
 *       {@code known_entities}, {@code compaction_history}, {@code snapshots}) live in
 *       the primary connection's {@code main} schema — matching
 *       {@code SchemaManager.createConfigTables()}.</li>
 *   <li>Cassette tables ({@code general_{topic}}, {@code entity_{type}}) live in
 *       {@code lake.main} — matching {@code SchemaManager.createGeneralCassetteTable()}
 *       and {@code SchemaManager.createEntityCassetteTable()}.</li>
 * </ul>
 *
 * <h2>Column types</h2>
 * <ul>
 *   <li>{@code headers} is {@code STRUCT(key VARCHAR, value VARCHAR)[]} — UTF-8 strings,
 *       matching the production write path in {@code CassetteBatchWriter}.</li>
 *   <li>{@code kafka_value} and {@code kafka_key} are both {@code BLOB}, matching
 *       {@code SchemaManager}. Kafka keys are decoded as UTF-8 bytes on write and
 *       read back verbatim.</li>
 * </ul>
 *
 * <p>Each call to {@link #newConnection()} returns a fresh, isolated pair of
 * in-memory databases.  Close the connection in {@code @AfterEach} to release resources.
 */
public final class DuckDBTestSupport {

    private DuckDBTestSupport() {}

    // -------------------------------------------------------------------------
    // Connection factory
    // -------------------------------------------------------------------------

    /**
     * Opens a new in-memory DuckDB connection, attaches a second in-memory database
     * as {@code lake}, registers header macros, and creates all tables matching the
     * production schema.
     */
    public static Connection newConnection() throws SQLException {
        Connection conn = DriverManager.getConnection("jdbc:duckdb:");
        // Attach a second in-memory DB as 'lake' so three-part names (lake.main.*)
        // resolve correctly — mirroring how DuckLake is attached in production.
        try (Statement st = conn.createStatement()) {
            st.execute("ATTACH ':memory:' AS lake");
        }
        HeadersHelper.registerMacros(conn);
        initSchema(conn);
        return conn;
    }

    /**
     * Opens an in-memory DuckDB connection with a real DuckLake catalog attached as
     * {@code lake}, catalog and Parquet files both under {@code dir}. Unlike
     * {@link #newConnection()}, DuckLake-only DDL ({@code PARTITIONED BY},
     * {@code SORTED BY}, table options) and the {@code ducklake_*} functions work here.
     *
     * <p>For cost measurements on object storage, {@code -Djoxette.test.s3-endpoint=host:port} puts the Parquet files
     * in a fresh folder of {@code s3://joxette-data/} at that endpoint instead (path style, no TLS), with the key and
     * secret from the {@code S3_KEY} / {@code S3_SECRET} environment variables. Meant for one perf test at a time.
     */
    public static Connection newDuckLakeConnection(java.nio.file.Path dir) throws SQLException {
        Connection conn = DriverManager.getConnection("jdbc:duckdb:");
        String s3Endpoint = System.getProperty("joxette.test.s3-endpoint");
        try (Statement st = conn.createStatement()) {
            st.execute("INSTALL ducklake");
            st.execute("LOAD ducklake");
            String dataPath = dir.resolve("files") + "/";
            if (s3Endpoint != null && !s3Endpoint.isBlank()) {
                st.execute("INSTALL httpfs");
                st.execute("LOAD httpfs");
                // getenv() exists only in the DuckDB CLI: read the variables here
                java.util.function.Function<String, String> lit =
                        v -> "'" + java.util.Objects.requireNonNull(System.getenv(v), v + " is unset").replace("'", "''") + "'";
                st.execute("CREATE SECRET test_s3 (TYPE s3, KEY_ID " + lit.apply("S3_KEY") + ", SECRET "
                        + lit.apply("S3_SECRET") + ", ENDPOINT '" + s3Endpoint.replace("'", "") + "', URL_STYLE 'path',"
                        + " USE_SSL false, REGION 'us-east-1')");
                dataPath = "s3://joxette-data/test-" + java.util.UUID.randomUUID() + "/";
            }
            st.execute("ATTACH 'ducklake:" + dir.resolve("catalog.ducklake") + "' AS lake (DATA_PATH '"
                    + dataPath + "')");
        } catch (SQLException e) {
            conn.close();
            throw e;
        }
        return conn;
    }

    /** Writes every inlined row of the {@code lake} catalog out to Parquet files. */
    public static void flushInlinedData(Connection conn) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute("CALL ducklake_flush_inlined_data('lake')");
        }
    }

    // -------------------------------------------------------------------------
    // Schema DDL
    // -------------------------------------------------------------------------

    /**
     * Creates all tables in the supplied connection, matching the production schema
     * created by {@code SchemaManager}.
     *
     * <p>Config tables go in {@code main} (plain DuckDB).
     * Cassette tables go in {@code lake.main} (simulates DuckLake).
     */
    public static void initSchema(Connection conn) throws SQLException {
        try (Statement st = conn.createStatement()) {

            // -----------------------------------------------------------------
            // Config tables — main schema (plain DuckDB, unqualified)
            // -----------------------------------------------------------------

            st.execute("""
                    CREATE TABLE IF NOT EXISTS topic_configs (
                        topic           VARCHAR PRIMARY KEY,
                        mode            VARCHAR NOT NULL
                                          CHECK (mode IN ('general', 'entity_only', 'both')),
                        paused          BOOLEAN NOT NULL DEFAULT false,
                        start_from      VARCHAR NOT NULL DEFAULT 'latest',
                        retention_days  INTEGER,
                        broker_id       VARCHAR,
                        created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
                        updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
                    )""");

            st.execute("""
                    CREATE TABLE IF NOT EXISTS entity_type_configs (
                        entity_type    VARCHAR PRIMARY KEY,
                        bucket_count   INTEGER NOT NULL DEFAULT 256,
                        retention_days INTEGER,
                        created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
                    )""");

            st.execute("CREATE SEQUENCE IF NOT EXISTS seq_entity_source_mappings START 1");
                    st.execute("""
                    CREATE TABLE IF NOT EXISTS entity_source_mappings (
                        id          INTEGER PRIMARY KEY
                                      DEFAULT nextval('seq_entity_source_mappings'),
                        entity_type VARCHAR NOT NULL,
                        topic       VARCHAR NOT NULL,
                        mode        VARCHAR NOT NULL DEFAULT 'entity_only',
                        created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
                        UNIQUE (entity_type, topic)
                    )""");

            st.execute("CREATE SEQUENCE IF NOT EXISTS seq_entity_source_matchers START 1");
            st.execute(com.joxette.db.SchemaManager.ENTITY_SOURCE_MATCHERS_DDL.formatted("entity_source_matchers"));
            for (String ddl : com.joxette.db.SchemaManager.INDEX_CONFIG_DDL) st.execute(ddl);
            for (String ddl : com.joxette.db.SchemaManager.ERASURE_LEDGER_DDL) st.execute(ddl);
            st.execute(com.joxette.db.SchemaManager.REROUTE_JOBS_DDL);

            // Known-entities registry: plain DuckDB in main so ON CONFLICT is enforced
            st.execute("""
                    CREATE TABLE IF NOT EXISTS known_entities (
                        entity_type       VARCHAR   NOT NULL,
                        entity_id         VARCHAR   NOT NULL,
                        first_seen        TIMESTAMPTZ NOT NULL,
                        last_seen         TIMESTAMPTZ NOT NULL,
                        message_count     BIGINT    NOT NULL DEFAULT 0,
                        source_topics     VARCHAR[] NOT NULL DEFAULT [],
                        last_message_type VARCHAR,
                        PRIMARY KEY (entity_type, entity_id)
                    )""");

            st.execute("CREATE SEQUENCE IF NOT EXISTS seq_reconciliation_history START 1");
            st.execute("""
                    CREATE TABLE IF NOT EXISTS reconciliation_history (
                        id                 INTEGER     PRIMARY KEY
                                             DEFAULT nextval('seq_reconciliation_history'),
                        started_at         TIMESTAMPTZ NOT NULL,
                        completed_at       TIMESTAMPTZ,
                        status             VARCHAR     NOT NULL
                                             CHECK (status IN ('running', 'completed', 'failed')),
                        triggered_by       VARCHAR     NOT NULL,
                        targets            VARCHAR[],
                        tables_scanned     INTEGER     NOT NULL DEFAULT 0,
                        orphaned_files     INTEGER     NOT NULL DEFAULT 0,
                        orphaned_bytes     BIGINT      NOT NULL DEFAULT 0,
                        missing_files      INTEGER     NOT NULL DEFAULT 0,
                        missing_bytes      BIGINT      NOT NULL DEFAULT 0,
                        recovered_files    INTEGER     NOT NULL DEFAULT 0,
                        recovery_requested BOOLEAN     NOT NULL DEFAULT false,
                        details            JSON,
                        error_message      VARCHAR
                    )
                    """);

            st.execute("CREATE SEQUENCE IF NOT EXISTS seq_compaction_history START 1");
            st.execute("""
                    CREATE TABLE IF NOT EXISTS compaction_history (
                        id              INTEGER PRIMARY KEY
                                          DEFAULT nextval('seq_compaction_history'),
                        started_at      TIMESTAMPTZ NOT NULL,
                        completed_at    TIMESTAMPTZ,
                        status          VARCHAR NOT NULL,
                        triggered_by    VARCHAR NOT NULL DEFAULT 'unknown',
                        targets         VARCHAR[],
                        entity_buckets_compacted     INTEGER NOT NULL DEFAULT 0,
                        general_partitions_compacted INTEGER NOT NULL DEFAULT 0,
                        files_processed BIGINT  NOT NULL DEFAULT 0,
                        files_created   BIGINT  NOT NULL DEFAULT 0,
                        error_message   VARCHAR
                    )""");

            st.execute("""
                    CREATE TABLE IF NOT EXISTS snapshots (
                        name        VARCHAR     NOT NULL PRIMARY KEY,
                        created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
                        size_bytes  BIGINT,
                        row_counts  JSON
                    )""");

            st.execute("""
                    CREATE TABLE IF NOT EXISTS compaction_locks (
                        target      VARCHAR     NOT NULL PRIMARY KEY,
                        instance_id VARCHAR     NOT NULL,
                        acquired_at TIMESTAMPTZ NOT NULL,
                        expires_at  TIMESTAMPTZ NOT NULL
                    )""");

            st.execute("CREATE SEQUENCE IF NOT EXISTS seq_topic_message_type_matchers START 1");
            st.execute(com.joxette.db.SchemaManager.TOPIC_MESSAGE_TYPE_MATCHERS_DDL.formatted("topic_message_type_matchers"));

            st.execute("""
                    CREATE TABLE IF NOT EXISTS broker_configs (
                        broker_id               VARCHAR PRIMARY KEY,
                        bootstrap_servers       VARCHAR NOT NULL,
                        security_protocol       VARCHAR NOT NULL DEFAULT 'PLAINTEXT',
                        sasl_mechanism          VARCHAR,
                        sasl_username           VARCHAR,
                        sasl_password           VARCHAR,
                        ssl_truststore_path     VARCHAR,
                        ssl_truststore_password VARCHAR,
                        ssl_keystore_path       VARCHAR,
                        ssl_keystore_password   VARCHAR,
                        created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
                        updated_at              TIMESTAMPTZ NOT NULL DEFAULT now()
                    )""");

            // Instance registry — tracks running Joxette processes.
            // Column layout matches SchemaManager.initSchema() production DDL exactly
            // (recording_enabled / compaction_enabled flags, not the older 'roles' array
            // column dropped by SchemaManager.migrateJoxetteInstances()) — InstanceRegistry's
            // SELECT/INSERT statements query these column names directly.
            st.execute("""
                    CREATE TABLE IF NOT EXISTS joxette_instances (
                        instance_id        VARCHAR     NOT NULL PRIMARY KEY,
                        recording_enabled  BOOLEAN     NOT NULL DEFAULT true,
                        compaction_enabled BOOLEAN     NOT NULL DEFAULT true,
                        catalog_backend    VARCHAR     NOT NULL,
                        started_at         TIMESTAMPTZ NOT NULL,
                        last_heartbeat     TIMESTAMPTZ NOT NULL,
                        kafka_assignments  JSON,
                        node_roles         VARCHAR
                    )""");

            st.execute("CREATE SEQUENCE IF NOT EXISTS seq_retention_history START 1");
            st.execute("""
                    CREATE TABLE IF NOT EXISTS retention_history (
                        id                     INTEGER     PRIMARY KEY
                                                 DEFAULT nextval('seq_retention_history'),
                        started_at             TIMESTAMPTZ NOT NULL,
                        completed_at           TIMESTAMPTZ,
                        status                 VARCHAR     NOT NULL
                                                 CHECK (status IN ('running', 'completed', 'failed')),
                        triggered_by           VARCHAR     NOT NULL,
                        entity_rows_deleted    BIGINT      NOT NULL DEFAULT 0,
                        general_rows_deleted   BIGINT      NOT NULL DEFAULT 0,
                        known_entities_deleted BIGINT      NOT NULL DEFAULT 0,
                        error_message          VARCHAR
                    )""");

            st.execute("""
                    CREATE TABLE IF NOT EXISTS transform_presets (
                        name        VARCHAR     NOT NULL PRIMARY KEY,
                        description VARCHAR,
                        steps       JSON        NOT NULL,
                        fragments   JSON,
                        created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
                        updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
                    )""");

            st.execute("""
                    CREATE TABLE IF NOT EXISTS stream_definitions (
                        id          VARCHAR     NOT NULL PRIMARY KEY
                                      CHECK (id ~ '^[a-z][a-z0-9_-]*$'),
                        name        VARCHAR     NOT NULL,
                        entity_type VARCHAR     NOT NULL,
                        entity_id   VARCHAR,
                        definition  JSON        NOT NULL,
                        created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
                        updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
                    )""");

            st.execute("""
                    CREATE TABLE IF NOT EXISTS sol_recipes (
                    id         VARCHAR     NOT NULL PRIMARY KEY
                                 CHECK (id ~ '^[a-z][a-z0-9_-]*$'),
                    name       VARCHAR     NOT NULL,
                    template   VARCHAR     NOT NULL,
                    applies_to VARCHAR[]   NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
                )""");

            st.execute("""
                    CREATE TABLE IF NOT EXISTS export_jobs (
                        id              VARCHAR     NOT NULL PRIMARY KEY,
                        entity_type     VARCHAR     NOT NULL,
                        entity_ids      VARCHAR[]   NOT NULL,
                        from_ts         TIMESTAMPTZ,
                        to_ts           TIMESTAMPTZ,
                        message_types   VARCHAR[],
                        output_format   VARCHAR     NOT NULL
                                          CHECK (output_format IN ('parquet', 'ndjson')),
                        status          VARCHAR     NOT NULL DEFAULT 'pending'
                                          CHECK (status IN ('pending', 'running', 'completed', 'failed')),
                        output_path     VARCHAR,
                        row_count       BIGINT,
                        error_message   VARCHAR,
                        created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
                        started_at      TIMESTAMPTZ,
                        completed_at    TIMESTAMPTZ
                    )""");
        }
    }

    // -------------------------------------------------------------------------
    // DuckLake-schema cassette tables (lake.main.*)
    // -------------------------------------------------------------------------

    /**
     * The {@code ix_stamp} {@code CassetteBatchWriter} writes for a row with this metadata JSON: its {@code stamp} when the
     * metadata is non-NULL and skipped nothing (no {@code skipped} member, or an empty one), else NULL.
     */
    public static String ixStampOf(String metadataJson) {
        if (metadataJson == null) return null;
        tools.jackson.databind.JsonNode md = tools.jackson.databind.json.JsonMapper.builder().build().readTree(metadataJson);
        tools.jackson.databind.JsonNode skipped = md.get("skipped");
        if (skipped != null && !skipped.isNull() && !skipped.isEmpty()) return null;
        tools.jackson.databind.JsonNode stamp = md.get("stamp");
        return stamp == null || stamp.isNull() ? null : stamp.asString();
    }

    /**
     * Creates the general cassette table {@code lake.main.general_{normalizedTopic}}.
     *
     * <p>Column names and types match {@code SchemaManager.createGeneralCassetteTable()}.
     * No PRIMARY KEY — deduplication is handled at query time via QUALIFY ROW_NUMBER().
     */
    public static void createGeneralCassetteTable(Connection conn, String topic) throws SQLException {
        String tableName = "general_" + normalizeTopicName(topic);
        try (Statement st = conn.createStatement()) {
            st.execute(String.format("""
                    CREATE TABLE IF NOT EXISTS lake.main.%s (
                        recorded_at     TIMESTAMPTZ NOT NULL,
                        kafka_offset    BIGINT      NOT NULL,
                        kafka_partition INTEGER     NOT NULL,
                        kafka_timestamp TIMESTAMPTZ NOT NULL,
                        kafka_key       BLOB,
                        kafka_value     BLOB,
                        metadata        VARCHAR,
                        ix_stamp        VARCHAR,
                        headers         STRUCT(key VARCHAR, value VARCHAR)[],
                        message_type    VARCHAR
                    )""", tableName));
        }
    }

    /**
     * Creates the entity cassette table {@code lake.main.entity_{type}}.
     *
     * <p>Column names and types match {@code SchemaManager.createEntityCassetteTable()}.
     * No PRIMARY KEY — deduplication at query time via QUALIFY ROW_NUMBER().
     */
    public static void createEntityTable(Connection conn, String type) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute(String.format("""
                    CREATE TABLE IF NOT EXISTS lake.main.entity_%s (
                        recorded_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
                        entity_id       VARCHAR     NOT NULL,
                        bucket          INTEGER     NOT NULL,
                        message_type    VARCHAR,
                        topic           VARCHAR     NOT NULL,
                        kafka_offset    BIGINT      NOT NULL,
                        kafka_partition INTEGER     NOT NULL,
                        kafka_timestamp TIMESTAMPTZ NOT NULL,
                        kafka_key       BLOB,
                        kafka_value     BLOB,
                        metadata        VARCHAR,
                        headers         STRUCT(key VARCHAR, value VARCHAR)[]
                    )""", type));
        }
    }

    // -------------------------------------------------------------------------
    // Data helpers
    // -------------------------------------------------------------------------

    /**
     * Inserts a row into {@code lake.main.general_{normalizedTopic}}.
     *
     * <p>Column names match the production schema:
     * {@code kafka_partition}, {@code kafka_offset}, {@code kafka_timestamp},
     * {@code kafka_key}, {@code kafka_value}.
     */
    public static void insertCassetteRow(Connection conn,
            String topic, int partition, long offset,
            Instant timestamp, Instant recordedAt,
            String key, byte[] value) throws SQLException {
        insertCassetteRow(conn, topic, partition, offset, timestamp, recordedAt, key, value, null);
    }

    /** Overload that also sets {@code message_type}. */
    public static void insertCassetteRow(Connection conn,
            String topic, int partition, long offset,
            Instant timestamp, Instant recordedAt,
            String key, byte[] value, String messageType) throws SQLException {
        String tableName = "lake.main.general_" + normalizeTopicName(topic);
        try (PreparedStatement ps = conn.prepareStatement(String.format("""
                INSERT INTO %s
                    (recorded_at, kafka_offset, kafka_partition, kafka_timestamp,
                     kafka_key, kafka_value, metadata, headers, message_type)
                VALUES (?, ?, ?, ?, ?, ?, NULL, [], ?)
                """, tableName))) {
            ps.setTimestamp(1, Timestamp.from(recordedAt));
            ps.setLong(2, offset);
            ps.setInt(3, partition);
            ps.setTimestamp(4, Timestamp.from(timestamp));
            ps.setBytes(5, key == null ? null : key.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            ps.setBytes(6, value);
            ps.setString(7, messageType);
            ps.executeUpdate();
        }
    }

    /**
     * The bucket the recorder would have assigned {@code entityId}, using the same
     * {@code entity_type_configs.bucket_count} lookup (default 256) the replay path uses.
     * Per-entity reads prune to this bucket, so a row inserted at any other bucket is
     * invisible to them.
     */
    public static int bucketOf(Connection conn, String entityType, String entityId) throws SQLException {
        int buckets = 256;
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT bucket_count FROM entity_type_configs WHERE entity_type = ?")) {
            ps.setString(1, entityType);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) buckets = rs.getInt(1);
            }
        }
        return com.joxette.replay.MessageRouter.computeBucket(entityType, entityId, buckets);
    }

    /**
     * Inserts a row into {@code lake.main.entity_{type}}.
     */
    public static void insertEntityRow(Connection conn,
            String entityType, String entityId, int entityBucket, String messageType,
            String topic, int partition, long offset,
            Instant timestamp, Instant recordedAt,
            String key, byte[] value) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(String.format("""
                INSERT INTO lake.main.entity_%s
                    (recorded_at, entity_id, bucket, message_type, topic,
                     kafka_offset, kafka_partition, kafka_timestamp,
                     kafka_key, kafka_value, metadata, headers)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, [])
                """, entityType))) {
            ps.setTimestamp(1, Timestamp.from(recordedAt));
            ps.setString(2, entityId);
            ps.setInt(3, entityBucket);
            ps.setString(4, messageType);
            ps.setString(5, topic);
            ps.setLong(6, offset);
            ps.setInt(7, partition);
            ps.setTimestamp(8, Timestamp.from(timestamp));
            ps.setBytes(9, key == null ? null : key.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            ps.setBytes(10, value);
            ps.executeUpdate();
        }
    }

    /** Counts rows in any table by fully-qualified name (e.g. {@code lake.main.entity_order}). */
    public static long countRows(Connection conn, String qualifiedTable) throws SQLException {
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM " + qualifiedTable)) {
            return rs.next() ? rs.getLong(1) : 0;
        }
    }

    // -------------------------------------------------------------------------
    // InstanceRegistry fixtures — for CompactionLockManager liveness-driven tests
    // -------------------------------------------------------------------------

    /**
     * Builds a minimal, real {@link com.joxette.cluster.InstanceRegistry} backed by
     * {@code conn}. Only {@link com.joxette.cluster.InstanceRegistry#listAll()} (and,
     * transitively, {@code getInstanceId()}) are exercised by
     * {@code CompactionLockManager} in tests — {@code initialize()} /
     * {@code sendHeartbeat()} / {@code deregister()}, which need a real
     * {@code DuckLakeManager} and {@code RecordingCoordinator}, are never called here,
     * so those constructor dependencies are safely left {@code null}.
     */
    public static com.joxette.cluster.InstanceRegistry newInstanceRegistry(Connection conn) {
        return new com.joxette.cluster.InstanceRegistry(
                conn, null, null, null, null, new tools.jackson.databind.ObjectMapper(), null);
    }

    /**
     * Inserts (or refreshes) a {@code joxette_instances} row for {@code instanceId}
     * with a fresh {@code last_heartbeat}, so that
     * {@link com.joxette.cluster.InstanceRegistry#listAll()} reports it with status
     * {@code "alive"} (see {@code InstanceRegistry.ALIVE_THRESHOLD} — 90 seconds).
     * Simulates a running, heartbeating Joxette process without needing the full
     * registry lifecycle.
     */
    public static void registerLiveInstance(Connection conn, String instanceId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("""
                INSERT INTO joxette_instances
                    (instance_id, catalog_backend, started_at, last_heartbeat)
                VALUES (?, 'EMBEDDED_DUCKDB', now(), now())
                ON CONFLICT (instance_id) DO UPDATE SET last_heartbeat = now()
                """)) {
            ps.setString(1, instanceId);
            ps.executeUpdate();
        }
    }

    /** As {@link #registerLiveInstance(Connection, String)}, with {@code node_roles} set (comma-separated). */
    public static void registerLiveInstance(Connection conn, String instanceId, String nodeRoles) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("""
                INSERT INTO joxette_instances
                    (instance_id, catalog_backend, started_at, last_heartbeat, node_roles)
                VALUES (?, 'EMBEDDED_DUCKDB', now(), now(), ?)
                ON CONFLICT (instance_id) DO UPDATE SET last_heartbeat = now(), node_roles = EXCLUDED.node_roles
                """)) {
            ps.setString(1, instanceId);
            ps.setString(2, nodeRoles);
            ps.executeUpdate();
        }
    }

    /**
     * Inserts (or refreshes) a {@code joxette_instances} row for {@code instanceId}
     * with {@code last_heartbeat} backdated by {@code age}, simulating an instance
     * whose heartbeat has aged by a controlled, arbitrary amount — without waiting real
     * wall-clock time. Used to test heartbeat-age thresholds (e.g.
     * {@code CompactionLockManager.cleanLocksForDeadInstances()}'s
     * {@code dead-instance-threshold-minutes}) directly, independent of
     * {@code InstanceRegistry}'s own 90-second {@code ALIVE_THRESHOLD}.
     */
    public static void registerInstanceWithHeartbeatAge(Connection conn, String instanceId, java.time.Duration age)
            throws SQLException {
        Instant backdatedHeartbeat = Instant.now().minus(age);
        try (PreparedStatement ps = conn.prepareStatement("""
                INSERT INTO joxette_instances
                    (instance_id, catalog_backend, started_at, last_heartbeat)
                VALUES (?, 'EMBEDDED_DUCKDB', ?, ?)
                ON CONFLICT (instance_id) DO UPDATE SET last_heartbeat = EXCLUDED.last_heartbeat
                """)) {
            ps.setString(1, instanceId);
            ps.setTimestamp(2, Timestamp.from(backdatedHeartbeat));
            ps.setTimestamp(3, Timestamp.from(backdatedHeartbeat));
            ps.executeUpdate();
        }
    }

    /** Turns {@code <qualifiedTable>.metadata} into VARIANT (call before inserting rows), as production tables are. */
    public static void variantMetadata(Connection conn, String qualifiedTable) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute("ALTER TABLE " + qualifiedTable + " ALTER COLUMN metadata SET DATA TYPE VARIANT");
        }
    }

    /**
     * A general row whose metadata is {@code from_json(metadataJson, schema)::VARIANT} (NULL when metadataJson is null),
     * with one optional header, and the {@code ix_stamp} the writer would set ({@link #ixStampOf}). {@code schema} is a
     * test constant, inlined like the production writer does.
     */
    public static void insertIndexedRow(Connection conn, String topic, int partition, long offset, Instant timestamp,
                                        String key, String valueJson, String headerKey, String headerValue,
                                        String metadataJson, String schema) throws SQLException {
        String table = "lake.main.general_" + normalizeTopicName(topic);
        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO " + table
                + " (recorded_at, kafka_offset, kafka_partition, kafka_timestamp, kafka_key, kafka_value, metadata, headers, message_type,"
                + " ix_stamp) VALUES (?, ?, ?, ?, ?, ?, from_json(?, '" + schema + "')::VARIANT,"
                + " CASE WHEN ? IS NULL THEN [] ELSE [{'key': ?, 'value': ?}] END, NULL, ?)")) {
            ps.setTimestamp(1, Timestamp.from(timestamp.plusMillis(5)));
            ps.setLong(2, offset);
            ps.setInt(3, partition);
            ps.setTimestamp(4, Timestamp.from(timestamp));
            ps.setBytes(5, key == null ? null : key.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            ps.setBytes(6, valueJson == null ? null : valueJson.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            ps.setString(7, metadataJson);
            ps.setString(8, headerKey);
            ps.setString(9, headerKey);
            ps.setString(10, headerValue);
            ps.setString(11, ixStampOf(metadataJson));   // as CassetteBatchWriter sets it
            ps.executeUpdate();
        }
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    /** Normalises a topic name to {@code [a-z0-9_]}. */
    private static String normalizeTopicName(String topic) {
        return topic.toLowerCase().replaceAll("[^a-z0-9_]", "_");
    }

    /**
     * Runs a {@code ducklake_merge_adjacent_files} / {@code ducklake_rewrite_data_files}
     * call and returns the summed {@code files_processed} (0 when it returns no rows).
     */
    public static long filesProcessed(Connection conn, String maintenanceSql) throws SQLException {
        long total = 0;
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery(maintenanceSql)) {
            while (rs.next()) total += rs.getLong("files_processed");
        }
        return total;
    }

    /** Live data files DuckLake tracks for {@code lake.main.<table>}. */
    public static long dataFileCount(Connection conn, String table) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT count(*) FROM ducklake_list_files('lake', ?)")) {
            ps.setString(1, table);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }
}
