package com.joxette.db;

import com.joxette.config.JoxetteProperties;
import com.joxette.config.JoxetteProperties.Bootstrap.EntityEntry;
import com.joxette.config.JoxetteProperties.Bootstrap.TopicEntry;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Creates all application tables and DuckDB macros at startup.
 *
 * <p>Execution order (all idempotent):
 * <ol>
 *   <li>Probe VARIANT support through a DuckLake round-trip; fall back to JSON.</li>
 *   <li>Create plain-DuckDB config tables in the {@code main} schema.</li>
 *   <li>Register DuckDB scalar macros for Kafka header manipulation.</li>
 *   <li>Create DuckLake-backed tables (general cassettes, entity cassettes,
 *       {@code known_entities}) in {@code lake.main}.</li>
 * </ol>
 *
 * <p>This bean depends on {@link DuckLakeManager}, so Spring guarantees that the
 * DuckLake catalog is fully attached before any table DDL runs.
 *
 * <h3>Table naming</h3>
 * <ul>
 *   <li>General cassette: {@code lake.main.general_<normalized_topic>}</li>
 *   <li>Entity cassette:  {@code lake.main.entity_<normalized_type>}</li>
 *   <li>known_entities:   {@code lake.main.known_entities}</li>
 * </ul>
 * Topic and entity-type names are normalised to {@code [a-z0-9_]} before use.
 */
@Component("dbSchemaManager")
public class SchemaManager {

    private static final Logger log = LoggerFactory.getLogger(SchemaManager.class);

    /** Sort order DuckLake applies when it flushes inlined rows and merges files. */
    static final String GENERAL_SORTED_BY = "kafka_timestamp, kafka_partition, kafka_offset";
    static final String ENTITY_SORTED_BY  = "entity_id, kafka_timestamp, recorded_at";

    /**
     * Time partitions follow {@code recorded_at} because that is what RetentionService's
     * DELETE filters on: once a cutoff passes a partition boundary, DuckLake retires that
     * partition's files whole — no delete files, nothing to rewrite. General tables use
     * days; entity tables use months, because they already fan out into one directory per
     * bucket and daily partitions would multiply small files by 256.
     */
    static final String GENERAL_PARTITIONED_BY = "epoch_day(recorded_at)";
    static final String ENTITY_PARTITIONED_BY  = "bucket, epoch_month(recorded_at)";

    /**
     * {@code entity_source_matchers}: matchers of one (entity type, topic) in evaluation order. {@code id} is the matcher's
     * stable API identity, {@code ordinal} its 0-based position, kept dense ({@code 0..n-1}) because every
     * {@code ConfigRepository} matcher write rewrites the pair's whole list; {@code message_type} is a label only (NULL = the
     * general row's label). {@code %s} is the table name (the migration builds {@code entity_source_matchers_v2}).
     */
    public static final String ENTITY_SOURCE_MATCHERS_DDL = """
            CREATE TABLE IF NOT EXISTS %s (
                id            INTEGER PRIMARY KEY DEFAULT nextval('seq_entity_source_matchers'),
                entity_type   VARCHAR NOT NULL,
                topic         VARCHAR NOT NULL,
                ordinal       INTEGER NOT NULL CHECK (ordinal >= 0),
                message_type  VARCHAR,
                id_source     VARCHAR NOT NULL DEFAULT 'value' CHECK (id_source IN ('key', 'value', 'header')),
                id_expression VARCHAR,
                created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
                UNIQUE (entity_type, topic, ordinal)
            )
            """;

    /**
     * Matcher-editor spec 9.1: ordered tagging rules. {@code ordinal} is the evaluation order (dense), {@code id} the API
     * identity; {@code message_type} is the literal label, NULL unless {@code label_from = 'literal'}.
     */
    public static final String TOPIC_MESSAGE_TYPE_MATCHERS_DDL = """
            CREATE TABLE IF NOT EXISTS %s (
                id            INTEGER PRIMARY KEY DEFAULT nextval('seq_topic_message_type_matchers'),
                topic         VARCHAR NOT NULL,
                ordinal       INTEGER NOT NULL CHECK (ordinal >= 0),
                message_type  VARCHAR,
                label_from    VARCHAR NOT NULL DEFAULT 'literal' CHECK (label_from IN ('literal', 'value', 'firstKey')),
                id_source     VARCHAR NOT NULL CHECK (id_source IN ('key', 'value', 'header')),
                id_expression VARCHAR,
                UNIQUE (topic, ordinal),
                CHECK ((label_from = 'literal') = (message_type IS NOT NULL))
            )
            """;

    /**
     * Spec 6.1: per-topic indexed fields and the stamp registry (plain DuckDB, never deleted with a topic). A stamp is
     * registered on every router reload; {@code written_from} is set (once) when a reload runs with
     * {@code joxette.index.enabled}, i.e. rows may carry the stamp from then on. NULL: the index never wrote it (the
     * scrubs skip such topics, see {@code IndexedTopics}). The ALTER migrates release-A catalogs.
     */
    public static final List<String> INDEX_CONFIG_DDL = List.of("""
            CREATE TABLE IF NOT EXISTS topic_indexed_fields (
                topic       VARCHAR NOT NULL,
                name        VARCHAR NOT NULL,
                ordinal     INTEGER NOT NULL,
                source      VARCHAR NOT NULL CHECK (source IN ('key', 'value', 'header')),
                expression  VARCHAR,
                type        VARCHAR NOT NULL CHECK (type IN ('string', 'long', 'double', 'boolean', 'timestamp')),
                created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
                updated_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
                PRIMARY KEY (topic, name),
                UNIQUE (topic, ordinal)
            )""", """
            CREATE TABLE IF NOT EXISTS metadata_index_stamps (
                stamp         VARCHAR PRIMARY KEY,
                topic         VARCHAR NOT NULL,
                config        JSON    NOT NULL,
                first_used_at TIMESTAMPTZ NOT NULL,
                written_from  TIMESTAMPTZ
            )""", """
            ALTER TABLE metadata_index_stamps ADD COLUMN IF NOT EXISTS written_from TIMESTAMPTZ""");

    /**
     * Matcher-editor spec 11.7/11.8 (P1): the deletion ledger. Plain DuckDB tables of the process's config database: the
     * guarantee is single-process until the shared coordination state of spec 19. Digests are keyed HMACs, never the id.
     * Keep each column on one line, with no multi-line string defaults: the snapshot-restore stripper
     * ({@code CassetteLifecycleService.excludePreservedTablesFromRestore}) drops these tables' CREATE/COPY line by line.
     */
    public static final List<String> ERASURE_LEDGER_DDL = List.of("""
            CREATE TABLE IF NOT EXISTS entity_erasures (
                entity_type  VARCHAR NOT NULL,
                key_id       VARCHAR NOT NULL,
                id_digest    BLOB    NOT NULL,
                erased_at    TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (entity_type, key_id, id_digest)
            )""", """
            CREATE TABLE IF NOT EXISTS entity_erasure_ledger_info (
                installed_at  TIMESTAMPTZ NOT NULL,
                complete_from TIMESTAMPTZ
            )""", """
            CREATE TABLE IF NOT EXISTS node_capabilities (
                node          VARCHAR PRIMARY KEY,
                capabilities  VARCHAR[] NOT NULL,
                updated_at    TIMESTAMPTZ NOT NULL
            )""", """
            CREATE TABLE IF NOT EXISTS entity_truncations (
                entity_type  VARCHAR NOT NULL,
                incarnation  TIMESTAMPTZ NOT NULL,
                truncated_at TIMESTAMPTZ NOT NULL
            )""", """
            CREATE TABLE IF NOT EXISTS known_entities_rebuilds (
                started_at  TIMESTAMPTZ NOT NULL,
                finished_at TIMESTAMPTZ
            )""");

    /**
     * Re-route jobs (spec 11.12): a plain config table of the process's database. {@code scope}, {@code source_types},
     * {@code pinned}, {@code progress}, {@code counts} and {@code error} are JSON; {@code from_ts}/{@code to_ts} are NULL
     * for a whole-topic job. A snapshot restore leaves it as it is ({@link #RESTORE_PRESERVED_TABLES}): keep each column
     * on one line, as for {@link #ERASURE_LEDGER_DDL}.
     */
    public static final String REROUTE_JOBS_DDL = """
            CREATE TABLE IF NOT EXISTS reroute_jobs (
                id                          VARCHAR PRIMARY KEY,
                topic                       VARCHAR NOT NULL,
                from_ts                     TIMESTAMPTZ,
                to_ts                       TIMESTAMPTZ,
                whole_topic                 BOOLEAN NOT NULL DEFAULT FALSE,
                scope                       JSON NOT NULL,
                source_types                JSON NOT NULL,
                status                      VARCHAR NOT NULL,
                node                        VARCHAR,
                created_at                  TIMESTAMPTZ NOT NULL,
                started_at                  TIMESTAMPTZ,
                finished_at                 TIMESTAMPTZ,
                pinned                      JSON,
                progress                    JSON,
                counts                      JSON,
                known_entities_approximate  BOOLEAN NOT NULL DEFAULT FALSE,
                known_entities_stale        BOOLEAN NOT NULL DEFAULT FALSE,
                confirm_pre_ledger_erasures BOOLEAN NOT NULL DEFAULT FALSE,
                cancel_requested            BOOLEAN NOT NULL DEFAULT FALSE,
                error                       JSON
            )""";

    /**
     * The deletion-ledger tables of {@link #ERASURE_LEDGER_DDL}. A snapshot restore leaves them as they are (they are
     * stripped from the snapshot's {@code schema.sql} / {@code load.sql}): the ledger records what happened after the
     * snapshot too, which is exactly what a restore must not roll back.
     */
    public static final java.util.Set<String> DELETION_LEDGER_TABLES = java.util.Set.of(
            "entity_erasures", "entity_erasure_ledger_info", "node_capabilities", "entity_truncations",
            "known_entities_rebuilds");

    /**
     * The plain tables a snapshot restore leaves as they are: the deletion ledger ({@link #DELETION_LEDGER_TABLES}) and
     * {@code reroute_jobs}. Job rows describe this process's runs: a restore must neither drop jobs that ran after the
     * snapshot nor bring back a job that was active in it with no runner behind it (which would block new jobs on its
     * topic with {@code 409 active-job}).
     */
    public static final java.util.Set<String> RESTORE_PRESERVED_TABLES;

    static {
        java.util.Set<String> preserved = new java.util.TreeSet<>(DELETION_LEDGER_TABLES);
        preserved.add("reroute_jobs");
        RESTORE_PRESERVED_TABLES = java.util.Set.copyOf(preserved);
    }

    private final DuckLakeManager duckLakeManager;
    private final JoxetteProperties properties;

    /** Set during init; other beans may read this after the context is ready. */
    private boolean variantSupported;

    /** Set by the probe: from_json-built object members shred with min/max stats (spec 9). */
    private boolean variantShredding;

    private static final String PROBE_ALIAS = "joxette_variant_probe";

    private static final String PROBE_SCHEMA =
            "{\"entities\":{\"e\":\"VARCHAR\"},\"fields\":{\"n\":\"BIGINT\",\"s\":\"VARCHAR\"},\"stamp\":\"VARCHAR\"}";

    /** Flat copy of the row's metadata stamp (general tables only); see docs/metadata-index.md. */
    public static final String IX_STAMP_COLUMN = "ix_stamp";

    /**
     * The assignment a metadata scrub appends after {@code SET metadata = NULL}: {@code ", ix_stamp = NULL"} when the
     * general table has the column, else empty (a table the migration could not alter; its rows are read through the
     * decode arm). A row must never keep a stamp whose members are gone. Looked up on {@code conn}, the connection the
     * scrub runs on, so it sees the same catalog state (and transaction).
     *
     * @param generalTable table name without schema, e.g. {@code general_orders}
     */
    public static String clearIxStampAssignment(Connection conn, String generalTable) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT count(*) FROM duckdb_columns()"
                + " WHERE database_name = 'lake' AND schema_name = 'main' AND table_name = ? AND column_name = ?")) {
            ps.setString(1, generalTable);
            ps.setString(2, IX_STAMP_COLUMN);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getLong(1) > 0 ? ", " + IX_STAMP_COLUMN + " = NULL" : "";
            }
        }
    }

    public SchemaManager(DuckLakeManager duckLakeManager, JoxetteProperties properties) {
        this.duckLakeManager = duckLakeManager;
        this.properties      = properties;
    }

    @PostConstruct
    public void initialize() throws SQLException {
        Connection conn    = duckLakeManager.getConnection();
        String    catalog  = duckLakeManager.getCatalogName();

        variantSupported = probeVariant(conn, catalog);
        log.info("VARIANT type through DuckLake Parquet: {} (object shredding with stats: {})",
                variantSupported ? "supported" : "not supported (using JSON)", variantShredding ? "yes" : "no");

        createConfigTables(conn);
        registerMacros(conn);

        if (!isCatalogAttached(conn, catalog)) {
            throw new SQLException(
                "DuckLake catalog '" + catalog + "' is not attached. " +
                "Check that the ducklake extension loaded successfully and that the ATTACH statement " +
                "in DuckLakeManager did not fail silently (look for earlier WARN/ERROR log lines).");
        }
        createLakeTables(conn, catalog);
        migrateGeneralCassetteTables(conn, catalog);
        migrateEntityCassetteTables(conn, catalog);

        log.info("Schema initialisation complete");
    }

    // -------------------------------------------------------------------------
    // VARIANT probe
    // -------------------------------------------------------------------------

    /**
     * Tests whether VARIANT objects survive a DuckLake Parquet round-trip and shred with per-member stats.
     *
     * <p>The probe never touches the real catalog: it attaches a throwaway DuckLake catalog in a temp directory
     * (alias {@code joxette_variant_probe}, {@code DATA_INLINING_ROW_LIMIT 0} so rows are written to Parquet and
     * carry file stats), inserts two objects built with {@code from_json(?, schema)::VARIANT} (a quoted literal
     * cast to VARIANT stores a VARCHAR scalar and proves nothing), checks {@code variant_typeof} and member
     * round-trip, then reads that catalog's {@code ducklake_file_variant_stats} (sets {@link #isVariantShredding()}).
     * In {@code finally} it detaches the catalog and deletes the temp directory. Other nodes sharing the real
     * catalog are unaffected, and no option, snapshot or file is written to it.
     *
     * <p>The {@code catalog} argument is only used for the guard that the real catalog is attached (the app cannot
     * run without it); the probe itself does not use it. Returns {@code false} on any failure (temp dir, attach,
     * SQL, unexpected values) with a WARN, except that an environmental failure (no writable
     * {@code java.io.tmpdir}, throwaway ATTACH fails) keeps VARIANT and only reports shredding false; it never throws SQL errors, so startup cannot fail here.
     */
    private boolean probeVariant(Connection conn, String catalog) {
        if (!isCatalogAttached(conn, catalog)) {
            log.warn("DuckLake catalog '{}' is not attached; skipping VARIANT probe, falling back to JSON", catalog);
            return false;
        }

        variantShredding = false;
        Path tmp = null;
        boolean attached = false;
        try {
            try {
                tmp = createProbeDir();
            } catch (IOException | RuntimeException e) {
                return environmentalFailure("could not create a temp directory", e);
            }
            String lakeFile = tmp.resolve("p.ducklake").toString().replace("'", "''");
            String dataPath = (tmp.resolve("files") + "/").replace("'", "''");
            try {
                exec(conn, "ATTACH 'ducklake:" + lakeFile + "' AS " + PROBE_ALIAS
                        + " (DATA_PATH '" + dataPath + "', DATA_INLINING_ROW_LIMIT 0)");
            } catch (SQLException e) {
                try { conn.rollback(); } catch (SQLException ignored) { /* the connection stays usable */ }
                return environmentalFailure("could not attach the throwaway probe catalog", e);
            }
            attached = true;
            String probeTable = PROBE_ALIAS + ".main.t";
            exec(conn, "CREATE TABLE " + probeTable + " (m VARIANT)");

            String row = "from_json(?, '" + probeSchema() + "')::VARIANT";
            try (PreparedStatement ps = conn.prepareStatement(
                    "INSERT INTO " + probeTable + " SELECT " + row + " UNION ALL SELECT " + row)) {
                ps.setString(1, "{\"entities\":{\"e\":\"a\"},\"fields\":{\"n\":1,\"s\":\"x\"},\"stamp\":\"p\"}");
                ps.setString(2, "{\"entities\":{\"e\":\"b\"},\"fields\":{\"n\":2,\"s\":\"y\"},\"stamp\":\"p\"}");
                ps.executeUpdate();
            }

            List<Long> roundTripped = new ArrayList<>();
            try (Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery("SELECT variant_typeof(m) AS t, CAST(m.fields.n AS BIGINT) AS n FROM "
                         + probeTable + " ORDER BY n")) {
                while (rs.next()) {
                    String type = rs.getString("t");
                    if (type == null || !type.startsWith("OBJECT")) {
                        log.warn("VARIANT probe: a from_json object was stored as {}; falling back to JSON", type);
                        return false;
                    }
                    roundTripped.add(rs.getLong("n"));
                }
            }
            if (!roundTripped.equals(List.of(1L, 2L))) {
                log.warn("VARIANT probe: members did not round-trip (got {}); falling back to JSON", roundTripped);
                return false;
            }
            variantShredding = probeShredding(conn);
            if (!variantShredding) {
                log.warn("VARIANT probe: values round-trip but object members are not shredded with stats; the metadata "
                        + "index is still written (correct values, no row-group skipping)");
            }
            return true;

        } catch (SQLException | RuntimeException e) {
            log.warn("VARIANT probe failed ({}); falling back to JSON for flexible columns", e.getMessage());
            variantShredding = false;
            try {
                conn.rollback();
            } catch (SQLException rollbackEx) {
                log.debug("Rollback after VARIANT probe failed: {}", rollbackEx.getMessage());
            }
            return false;
        } finally {
            if (attached) {
                try {
                    exec(conn, "DETACH " + PROBE_ALIAS);
                } catch (SQLException e) {
                    log.warn("Could not detach the VARIANT probe catalog ({})", e.getMessage());
                }
            }
            if (tmp != null) {
                deleteRecursively(tmp);
            }
        }
    }

    /** Overridable in tests: the from_json schema of the probe's values. */
    String probeSchema() {
        return PROBE_SCHEMA;
    }

    /** Overridable in tests: where the throwaway probe catalog lives. */
    Path createProbeDir() throws IOException {
        return Files.createTempDirectory("joxette-variant-probe-");
    }

    /**
     * A probe that cannot even set up its throwaway catalog says nothing against VARIANT, so it keeps the
     * default (VARIANT, the confirmed-working type) and only reports shredding as unknown.
     */
    private boolean environmentalFailure(String what, Exception e) {
        variantShredding = false;
        log.warn("VARIANT probe {} ({}); keeping VARIANT for new cassette tables and reporting shredding as false. "
                + "java.io.tmpdir must be writable for the probe", what, e.getMessage());
        return true;
    }

    private static void deleteRecursively(Path dir) {
        try (var walk = Files.walk(dir)) {
            walk.sorted(java.util.Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException e) {
                    log.warn("Could not delete VARIANT probe file {}: {}", p, e.getMessage());
                }
            });
        } catch (IOException e) {
            log.warn("Could not clean up the VARIANT probe directory {}: {}", dir, e.getMessage());
        }
        if (Files.exists(dir)) {
            log.warn("VARIANT probe left its temp directory behind: {}", dir);
        }
    }

    /** Spec 9 step 3: per-member stats rows with the declared shredded types and the expected min/max. */
    private boolean probeShredding(Connection conn) {
        String meta = "__ducklake_metadata_" + PROBE_ALIAS;
        String sql = "SELECT s.variant_path, s.shredded_type, s.min_value, s.max_value"
                + " FROM " + meta + ".ducklake_file_variant_stats s"
                + " JOIN " + meta + ".ducklake_data_file df ON df.data_file_id = s.data_file_id"
                + " JOIN " + meta + ".ducklake_table t ON t.table_id = df.table_id"
                + " WHERE t.table_name = 't' AND t.end_snapshot IS NULL AND df.end_snapshot IS NULL";
        Map<String, String[]> stats = new HashMap<>();
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            while (rs.next()) {
                stats.put(rs.getString(1), new String[]{rs.getString(2), rs.getString(3), rs.getString(4)});
            }
        } catch (SQLException e) {
            log.warn("VARIANT probe: could not read ducklake_file_variant_stats ({})", e.getMessage());
            try { conn.rollback(); } catch (SQLException ignored) { /* the connection stays usable */ }
            return false;
        }
        String[] n = stats.get("\"fields\".\"n\"");
        String[] e = stats.get("\"entities\".\"e\"");
        return n != null && "int64".equals(n[0]) && "1".equals(n[1]) && "2".equals(n[2])
                && e != null && "varchar".equals(e[0]) && "a".equals(e[1]) && "b".equals(e[2]);
    }

    /** Whether from_json-built VARIANT objects shred with per-member stats (Parquet row-group skipping works). */
    public boolean isVariantShredding() {
        return variantShredding;
    }

    /**
     * Returns {@code true} if {@code catalogName} appears in {@code duckdb_databases()}.
     * Uses a fresh {@link Statement} so a failure here cannot leave a pending-query state
     * that would corrupt subsequent DDL on the shared connection.
     */
    private boolean isCatalogAttached(Connection conn, String catalogName) {
        try (Statement stmt = conn.createStatement();
             var rs = stmt.executeQuery(
                 "SELECT database_name FROM duckdb_databases() WHERE database_name = '" + catalogName + "'")) {
            return rs.next();
        } catch (SQLException e) {
            log.debug("Could not query duckdb_databases(): {}", e.getMessage());
            return false;
        }
    }

    // -------------------------------------------------------------------------
    // Config tables (plain DuckDB, main schema)
    // -------------------------------------------------------------------------

    /**
     * Creates the config tables and runs their migrations, in startup order. Idempotent: a snapshot restore runs it
     * again after {@code IMPORT DATABASE}, so restored tables of an older shape are migrated before anything reads them.
     * Callers on the shared connection hold its monitor.
     */
    public static void createConfigTables(Connection conn) throws SQLException {
        try (Statement stmt = conn.createStatement()) {

            stmt.execute("""
                CREATE TABLE IF NOT EXISTS topic_configs (
                    topic          VARCHAR PRIMARY KEY,
                    mode           VARCHAR NOT NULL
                                     CHECK (mode IN ('general', 'entity_only', 'both')),
                    paused         BOOLEAN NOT NULL DEFAULT false,
                    start_from     VARCHAR NOT NULL DEFAULT 'latest',
                    retention_days INTEGER,
                    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
                    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
                )
                """);
            stmt.execute("ALTER TABLE topic_configs ADD COLUMN IF NOT EXISTS retention_days INTEGER");
            stmt.execute("ALTER TABLE topic_configs ADD COLUMN IF NOT EXISTS start_from VARCHAR DEFAULT 'latest'");

            stmt.execute("""
                CREATE TABLE IF NOT EXISTS entity_type_configs (
                    entity_type    VARCHAR PRIMARY KEY,
                    bucket_count   INTEGER NOT NULL DEFAULT 256,
                    retention_days INTEGER,
                    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
                )
                """);
            stmt.execute("ALTER TABLE entity_type_configs ADD COLUMN IF NOT EXISTS retention_days INTEGER");

            stmt.execute("CREATE SEQUENCE IF NOT EXISTS seq_entity_source_mappings START 1");

            stmt.execute("""
                CREATE TABLE IF NOT EXISTS entity_source_mappings (
                    id          INTEGER PRIMARY KEY
                                  DEFAULT nextval('seq_entity_source_mappings'),
                    entity_type VARCHAR NOT NULL,
                    topic       VARCHAR NOT NULL,
                    mode        VARCHAR NOT NULL DEFAULT 'entity_only'
                                  CHECK (mode IN ('entity_only', 'both')),
                    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
                    UNIQUE (entity_type, topic)
                )
                """);

            stmt.execute("CREATE SEQUENCE IF NOT EXISTS seq_entity_source_matchers START 1");

            // One row per matcher; evaluation order is `ordinal` (first id wins). See ENTITY_SOURCE_MATCHERS_DDL.
            stmt.execute(ENTITY_SOURCE_MATCHERS_DDL.formatted("entity_source_matchers"));

            // Known-entities registry: plain DuckDB so ON CONFLICT is enforced.
            stmt.execute("""
                CREATE TABLE IF NOT EXISTS known_entities (
                    entity_type  VARCHAR NOT NULL,
                    entity_id    VARCHAR NOT NULL,
                    first_seen   TIMESTAMPTZ NOT NULL,
                    last_seen    TIMESTAMPTZ NOT NULL,
                    PRIMARY KEY (entity_type, entity_id)
                )
                """);

            stmt.execute("CREATE SEQUENCE IF NOT EXISTS seq_compaction_history START 1");

            stmt.execute("""
                CREATE TABLE IF NOT EXISTS compaction_history (
                    id              INTEGER PRIMARY KEY
                                      DEFAULT nextval('seq_compaction_history'),
                    started_at      TIMESTAMPTZ NOT NULL,
                    completed_at    TIMESTAMPTZ,
                    status          VARCHAR NOT NULL
                                      CHECK (status IN ('running', 'completed', 'failed')),
                    triggered_by    VARCHAR NOT NULL DEFAULT 'unknown',
                    targets         VARCHAR[],
                    entity_buckets_compacted     INTEGER NOT NULL DEFAULT 0,
                    general_partitions_compacted INTEGER NOT NULL DEFAULT 0,
                    files_processed BIGINT  NOT NULL DEFAULT 0,
                    files_created   BIGINT  NOT NULL DEFAULT 0,
                    error_message   VARCHAR
                )
                """);

            stmt.execute("""
                CREATE TABLE IF NOT EXISTS snapshots (
                    name        VARCHAR     NOT NULL PRIMARY KEY,
                    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
                    size_bytes  BIGINT,
                    row_counts  JSON
                )
                """);

            // Distributed compaction lock table — one row per in-progress target.
            // Shared across Joxette instances when using an external catalog (PostgreSQL, Quack).
            // In embedded-DuckDB mode it provides intra-process protection as a bonus.
            stmt.execute("""
                CREATE TABLE IF NOT EXISTS compaction_locks (
                    target      VARCHAR     NOT NULL PRIMARY KEY,
                    instance_id VARCHAR     NOT NULL,
                    acquired_at TIMESTAMPTZ NOT NULL,
                    expires_at  TIMESTAMPTZ NOT NULL
                )
                """);

            stmt.execute("CREATE SEQUENCE IF NOT EXISTS seq_topic_message_type_matchers START 1");
            // Ordered tagging rules (spec 9.1); a release-before-P2 table is rebuilt by migrateTopicMessageTypeMatchers.
            stmt.execute(TOPIC_MESSAGE_TYPE_MATCHERS_DDL.formatted("topic_message_type_matchers"));

            stmt.execute("CREATE SEQUENCE IF NOT EXISTS seq_retention_history START 1");

            stmt.execute("""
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
                )
                """);

            stmt.execute("CREATE SEQUENCE IF NOT EXISTS seq_reconciliation_history START 1");

            stmt.execute("""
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

            // Named transform pipeline presets (plain DuckDB, not DuckLake).
            // Steps are stored as a JSON array that is deserialised at read time.
            stmt.execute("""
                CREATE TABLE IF NOT EXISTS transform_presets (
                    name        VARCHAR     NOT NULL PRIMARY KEY,
                    description VARCHAR,
                    steps       JSON        NOT NULL,
                    fragments   JSON,
                    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
                    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
                )
                """);
            stmt.execute("ALTER TABLE transform_presets ADD COLUMN IF NOT EXISTS fragments JSON");

            // Named derived stream definitions (plain DuckDB, not DuckLake).
            // The full StreamDefinition is stored as a JSON blob in `definition`
            // so the schema stays stable as new fields are added.
            stmt.execute("""
                CREATE TABLE IF NOT EXISTS stream_definitions (
                    id          VARCHAR     NOT NULL PRIMARY KEY
                                  CHECK (id ~ '^[a-z][a-z0-9_-]*$'),
                    name        VARCHAR     NOT NULL,
                    entity_type VARCHAR     NOT NULL,
                    entity_id   VARCHAR,
                    definition  JSON        NOT NULL,
                    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
                    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
                )
                """);

            // Instance-wide SOL recipe templates (user-saved; built-ins live in code).
            stmt.execute("""
                CREATE TABLE IF NOT EXISTS sol_recipes (
                    id         VARCHAR     NOT NULL PRIMARY KEY
                                 CHECK (id ~ '^[a-z][a-z0-9_-]*$'),
                    name       VARCHAR     NOT NULL,
                    template   VARCHAR     NOT NULL,
                    applies_to VARCHAR[]   NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
                )
                """);

            stmt.execute(REROUTE_JOBS_DDL);

            stmt.execute("""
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
                )
                """);

            stmt.execute("""
                CREATE TABLE IF NOT EXISTS broker_configs (
                    broker_id               VARCHAR PRIMARY KEY
                        CHECK (broker_id ~ '^[a-z][a-z0-9_-]*$'),
                    bootstrap_servers       VARCHAR NOT NULL,
                    security_protocol       VARCHAR NOT NULL DEFAULT 'PLAINTEXT'
                        CHECK (security_protocol IN ('PLAINTEXT','SASL_PLAINTEXT','SASL_SSL','SSL')),
                    sasl_mechanism          VARCHAR,
                    sasl_username           VARCHAR,
                    sasl_password           VARCHAR,
                    ssl_truststore_path     VARCHAR,
                    ssl_truststore_password VARCHAR,
                    ssl_keystore_path       VARCHAR,
                    ssl_keystore_password   VARCHAR,
                    created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
                    updated_at              TIMESTAMPTZ NOT NULL DEFAULT now()
                )
                """);

            stmt.execute("ALTER TABLE topic_configs ADD COLUMN IF NOT EXISTS broker_id VARCHAR");

            // Instance registry: tracks running Joxette processes for cluster-wide observability.
            // In embedded DuckDB mode this table holds one row; in Quack/PostgreSQL mode it is
            // shared across all processes.  Rows are reaped on startup and deleted on clean shutdown.
            stmt.execute("""
                CREATE TABLE IF NOT EXISTS joxette_instances (
                    instance_id        VARCHAR     NOT NULL PRIMARY KEY,
                    recording_enabled  BOOLEAN     NOT NULL DEFAULT true,
                    compaction_enabled BOOLEAN     NOT NULL DEFAULT true,
                    catalog_backend    VARCHAR     NOT NULL,
                    started_at         TIMESTAMPTZ NOT NULL,
                    last_heartbeat     TIMESTAMPTZ NOT NULL,
                    kafka_assignments  JSON,
                    node_roles         VARCHAR
                )
                """);

            for (String ddl : INDEX_CONFIG_DDL) stmt.execute(ddl);
            for (String ddl : ERASURE_LEDGER_DDL) stmt.execute(ddl);

            log.debug("Config tables ready");
        }

        // Migration: add columns introduced after the initial schema version.
        // Must run AFTER the outer Statement is closed — DuckDB does not allow two
        // active statements on the same connection simultaneously; opening a second
        // Statement while the outer try-with-resources Statement is still open leaves
        // the connection in a "pending query" state and silently drops the ALTER TABLE.
        migrateEntitySourceMatchers(conn);
        migrateTopicMessageTypeMatchers(conn);
        migrateCompactionHistory(conn);
        migrateKnownEntities(conn);
        migrateJoxetteInstances(conn);
        migrateSnapshots(conn);
    }

    // -------------------------------------------------------------------------
    // DuckDB scalar macros
    // -------------------------------------------------------------------------

    /**
     * Registers four scalar macros for working with Kafka headers.
     *
     * <p>Headers are stored as {@code STRUCT(key VARCHAR, value BLOB)[]}.
     *
     * <ul>
     *   <li>{@code headers_get(headers, key)}      – first value for {@code key}, or NULL</li>
     *   <li>{@code headers_get_all(headers, key)}  – all values for {@code key} as BLOB[]</li>
     *   <li>{@code headers_put(headers, key, val)} – appends a new header entry</li>
     *   <li>{@code headers_to_map(headers)}        – converts to MAP(VARCHAR, BLOB);
     *       last value wins for duplicate keys</li>
     * </ul>
     */
    private void registerMacros(Connection conn) throws SQLException {
        try (Statement stmt = conn.createStatement()) {

            stmt.execute("""
                CREATE OR REPLACE MACRO headers_get(headers, hkey) AS
                    list_filter(headers, lambda h : h.key = hkey)[1].value
                """);

            stmt.execute("""
                CREATE OR REPLACE MACRO headers_get_all(headers, hkey) AS
                    list_transform(list_filter(headers, lambda h : h.key = hkey), lambda h : h.value)
                """);

            stmt.execute("""
                CREATE OR REPLACE MACRO headers_put(headers, hkey, hvalue) AS
                    list_append(headers, {'key': hkey, 'value': hvalue})
                """);

            stmt.execute("""
                CREATE OR REPLACE MACRO headers_to_map(headers) AS
                    MAP(
                        list_transform(headers, lambda h : h.key),
                        list_transform(headers, lambda h : h.value)
                    )
                """);

            log.debug("DuckDB macros registered: headers_get, headers_get_all, headers_put, headers_to_map");
        }
    }

    // -------------------------------------------------------------------------
    // DuckLake-backed tables (cassettes + known_entities)
    // -------------------------------------------------------------------------

    private void createLakeTables(Connection conn, String catalog) throws SQLException {
        String flexType = variantSupported ? "VARIANT" : "JSON";

        List<TopicEntry> topics = properties.getBootstrap().getTopics();
        int topicTableCount = 0;
        if (topics != null) {
            for (TopicEntry t : topics) {
                String mode = t.getMode();
                if ("general".equals(mode) || "both".equals(mode)) {
                    String tbl = "general_" + normalize(t.getTopic());
                    createGeneralCassetteTable(conn, catalog, tbl, flexType);
                    topicTableCount++;
                }
            }
        }

        List<EntityEntry> entities = properties.getBootstrap().getEntities();
        int entityTableCount = 0;
        if (entities != null) {
            for (EntityEntry e : entities) {
                String tbl = "entity_" + normalize(e.getType());
                createEntityCassetteTable(conn, catalog, tbl, flexType);
                entityTableCount++;
            }
        }
        log.info("Bootstrap DuckLake tables: {} general cassette table(s), {} entity cassette table(s)",
                topicTableCount, entityTableCount);
    }

    /**
     * Records every raw Kafka message from a topic verbatim.
     * {@code metadata} holds any decoded JSON/VARIANT envelope for ad-hoc queries.
     */
    private void createGeneralCassetteTable(Connection conn, String catalog,
                                             String tableName, String flexType)
            throws SQLException {
        exec(conn, generalCassetteDdl(catalog, tableName, flexType));
        log.debug("DuckLake table ready: {}.main.{}", catalog, tableName);
    }

    /**
     * Columns DuckLake records no min/max bounds for (row counts are still kept). Only
     * columns nothing filters on: kafka_key stays because the transform pushdown filters
     * on {@code $.key}. VARIANT columns ({@code metadata}) can't skip stats at all.
     */
    static final String PAYLOAD_COLUMNS_WITHOUT_STATS = "'kafka_value', 'headers'";

    /**
     * DDL for a general cassette table. Sort order is declared in the CREATE itself
     * (DuckLake 1.1), so the table never exists without it. Inline {@code SORTED BY}
     * takes no {@code ASC}: ascending is the default and the keyword is a parser error.
     */
    public static String generalCassetteDdl(String catalog, String tableName, String flexType) {
        return String.format("""
            CREATE TABLE IF NOT EXISTS %s.main.%s (
                recorded_at     TIMESTAMPTZ NOT NULL,
                kafka_offset    BIGINT      NOT NULL,
                kafka_partition INTEGER     NOT NULL,
                kafka_timestamp TIMESTAMPTZ NOT NULL,
                kafka_key       BLOB,
                kafka_value     BLOB,
                metadata        %s,
                ix_stamp        VARCHAR,
                headers         STRUCT(key VARCHAR, value VARCHAR)[],
                message_type    VARCHAR
            )
            PARTITIONED BY (%s)
            SORTED BY (%s)
            WITH (skip_stats_columns = [%s])
            """, catalog, tableName, flexType, GENERAL_PARTITIONED_BY, GENERAL_SORTED_BY,
                PAYLOAD_COLUMNS_WITHOUT_STATS);
    }

    /**
     * Records Kafka messages for a specific entity type, partitioned by bucket and month.
     * {@code bucket} = {@code hash(entity_id) mod bucket_count} for even distribution.
     */
    private void createEntityCassetteTable(Connection conn, String catalog,
                                            String tableName, String flexType)
            throws SQLException {
        exec(conn, entityCassetteDdl(catalog, tableName, flexType));
        log.debug("DuckLake table ready: {}.main.{}", catalog, tableName);
    }

    /**
     * DDL for an entity cassette table. Partitioning and sort order are declared in the
     * CREATE itself (DuckLake 1.1), so every file the table ever gets is laid out by
     * them — there is no window, and no swallowed ALTER failure, that leaves a table
     * writing unpartitioned files.
     */
    public static String entityCassetteDdl(String catalog, String tableName, String flexType) {
        return String.format("""
            CREATE TABLE IF NOT EXISTS %s.main.%s (
                recorded_at     TIMESTAMPTZ NOT NULL,
                entity_id       VARCHAR     NOT NULL,
                bucket          INTEGER     NOT NULL,
                message_type    VARCHAR,
                topic           VARCHAR     NOT NULL,
                kafka_offset    BIGINT      NOT NULL,
                kafka_partition INTEGER     NOT NULL,
                kafka_timestamp TIMESTAMPTZ NOT NULL,
                kafka_key       BLOB,
                kafka_value     BLOB,
                metadata        %s,
                headers         STRUCT(key VARCHAR, value VARCHAR)[]
            )
            PARTITIONED BY (%s)
            SORTED BY (%s)
            WITH (skip_stats_columns = [%s])
            """, catalog, tableName, flexType, ENTITY_PARTITIONED_BY, ENTITY_SORTED_BY,
                PAYLOAD_COLUMNS_WITHOUT_STATS);
    }

    // -------------------------------------------------------------------------
    // Dynamic general cassette table management (called at runtime from TopicController)
    // -------------------------------------------------------------------------

    /**
     * Creates the {@code <catalog>.main.general_{normalized_topic}} cassette table for
     * a single topic if it does not yet exist. Idempotent – safe to call when the table
     * already exists.
     *
     * <p>Mirrors the per-table creation logic {@link #createLakeTables(Connection, String)}
     * runs in bulk for {@code joxette.bootstrap.topics} at startup, but for a topic
     * registered dynamically after startup (e.g. via {@code POST /topics}), which
     * {@code createLakeTables()} never sees.
     *
     * <p>{@code duckLakeManager.getConnection()} returns the same singleton
     * {@link Connection} bean shared by every other DB-touching class (see
     * {@code DuckDBConfig}) — e.g. the {@code duckDB} field
     * {@link com.joxette.replay.CassetteLifecycleService} holds its long-lived
     * {@code rebuildKnownEntities()} lock on. DDL execution here is wrapped in
     * {@code synchronized(conn)} against that identical object so a
     * {@code POST /topics}/{@code PUT /topics/{t}} request racing a rebuild-in-progress
     * (or any other synchronized DB access) can never issue a concurrent
     * {@code Statement} against the shared native {@code duckdb_connection} handle.
     */
    public void createGeneralTable(String topic) throws SQLException {
        Connection conn    = duckLakeManager.getConnection();
        String    catalog  = duckLakeManager.getCatalogName();
        String    flexType = variantSupported ? "VARIANT" : "JSON";
        String    tableName = "general_" + normalize(topic);
        synchronized (conn) {
            createGeneralCassetteTable(conn, catalog, tableName, flexType);
        }
        log.info("General cassette table created/verified: {}.main.{}", catalog, tableName);
    }

    // -------------------------------------------------------------------------
    // Dynamic entity table management (called at runtime from EntityController)
    // -------------------------------------------------------------------------

    /**
     * Creates the {@code <catalog>.main.entity_{type}} cassette table if it does not
     * yet exist. Idempotent – safe to call when the table already exists.
     *
     * <p>DDL execution is wrapped in {@code synchronized(conn)} against the same shared
     * connection instance other classes synchronize on as {@code duckDB} — see
     * {@link #createGeneralTable(String)} for why.
     */
    public void createEntityTable(String type) throws SQLException {
        validateEntityType(type);
        Connection conn    = duckLakeManager.getConnection();
        String    catalog  = duckLakeManager.getCatalogName();
        String    flexType = variantSupported ? "VARIANT" : "JSON";
        synchronized (conn) {
            createEntityCassetteTable(conn, catalog, "entity_" + type, flexType);
        }
        log.info("Entity cassette table created/verified: {}.main.entity_{}", catalog, type);
    }

    /**
     * Drops the {@code <catalog>.main.entity_{type}} cassette table.
     * Destructive and irreversible – callers must confirm intent before invoking.
     *
     * <p>DDL execution is wrapped in {@code synchronized(conn)} against the same shared
     * connection instance other classes synchronize on as {@code duckDB} — see
     * {@link #createGeneralTable(String)} for why.
     */
    public void dropEntityTable(String type) throws SQLException {
        validateEntityType(type);
        Connection conn   = duckLakeManager.getConnection();
        String    catalog = duckLakeManager.getCatalogName();
        synchronized (conn) {
            exec(conn, "DROP TABLE IF EXISTS " + catalog + ".main.entity_" + type);
        }
        log.info("Entity cassette table dropped: {}.main.entity_{}", catalog, type);
    }

    /**
     * Guards against SQL injection in dynamically constructed table names.
     * Entity type names must match {@code [a-z][a-z0-9_]*}.
     */
    public static void validateEntityType(String type) {
        if (type == null || !type.matches("[a-z][a-z0-9_]*")) {
            throw com.joxette.api.error.ValidationException.field("entityType",
                "must match [a-z][a-z0-9_]* (got '%s')".formatted(type));
        }
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    /**
     * Spec 4.3: rebuilds {@code entity_source_matchers} once with {@code ordinal} and without
     * {@code UNIQUE (entity_type, topic, message_type)} — DuckDB can't drop a UNIQUE with ALTER. Today's implicit order
     * ({@code id}) becomes the ordinal, so routing doesn't change; ids are kept and the sequence continues. A legacy
     * {@code id_source = 'headers'} (first schema) is copied as {@code 'header'}. Runs only when the table has no
     * {@code ordinal} column, in one transaction on the shared connection; any other row the new CHECKs reject rolls
     * the whole rebuild back.
     */
    static void migrateEntitySourceMatchers(Connection conn) throws SQLException {
        synchronized (conn) {
            if (hasColumn(conn, "entity_source_matchers", "ordinal")) return;
            boolean autoCommit = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try (Statement st = conn.createStatement()) {
                st.execute("DROP TABLE IF EXISTS entity_source_matchers_v2");
                st.execute(ENTITY_SOURCE_MATCHERS_DDL.formatted("entity_source_matchers_v2"));
                st.execute("""
                        INSERT INTO entity_source_matchers_v2
                            (id, entity_type, topic, ordinal, message_type, id_source, id_expression, created_at)
                        SELECT id, entity_type, topic,
                               CAST(row_number() OVER (PARTITION BY entity_type, topic ORDER BY id) - 1 AS INTEGER),
                               message_type,
                               CASE WHEN id_source = 'headers' THEN 'header' ELSE id_source END,
                               id_expression, created_at
                        FROM entity_source_matchers
                        """);
                st.execute("DROP TABLE entity_source_matchers");
                st.execute("ALTER TABLE entity_source_matchers_v2 RENAME TO entity_source_matchers");
                conn.commit();
                log.info("entity_source_matchers migrated: explicit ordinal, message_type is a label only");
            } catch (SQLException e) {
                conn.rollback();
                throw e;
            } finally {
                conn.setAutoCommit(autoCommit);
            }
        }
    }

    /**
     * Spec 9.1: rebuilds {@code topic_message_type_matchers} once with ids, {@code ordinal} and {@code label_from}; today's
     * order ({@code rowid}) becomes the ordinal, ids rise with (topic, ordinal), every rule is literal (so tagging doesn't
     * change) and a blank expression becomes NULL (a value/header rule stored that way is validated on its next save).
     * Runs only when the table has no {@code ordinal}, in one transaction on the shared connection.
     */
    static void migrateTopicMessageTypeMatchers(Connection conn) throws SQLException {
        synchronized (conn) {
            if (hasColumn(conn, "topic_message_type_matchers", "ordinal")) return;
            // ConfigTransactions.run: rollback on any failure, and a failed COMMIT resynchronises the driver.
            ConfigTransactions.run(conn, () -> {
                try (Statement st = conn.createStatement()) {
                    st.execute("CREATE SEQUENCE IF NOT EXISTS seq_topic_message_type_matchers START 1");
                    st.execute("DROP TABLE IF EXISTS topic_message_type_matchers_v2");
                    st.execute(TOPIC_MESSAGE_TYPE_MATCHERS_DDL.formatted("topic_message_type_matchers_v2"));
                    // A blank expression (key rules had to store '' while the column was NOT NULL) becomes NULL;
                    // any other expression is copied byte for byte.
                    st.execute("""
                            INSERT INTO topic_message_type_matchers_v2
                                (topic, ordinal, message_type, label_from, id_source, id_expression)
                            SELECT topic, CAST(row_number() OVER (PARTITION BY topic ORDER BY rowid) - 1 AS INTEGER),
                                   message_type, 'literal', id_source,
                                   CASE WHEN trim(id_expression) = '' THEN NULL ELSE id_expression END
                            FROM topic_message_type_matchers ORDER BY topic, rowid
                            """);
                    st.execute("DROP TABLE topic_message_type_matchers");
                    st.execute("ALTER TABLE topic_message_type_matchers_v2 RENAME TO topic_message_type_matchers");
                }
            });
            log.info("topic_message_type_matchers migrated: ids, explicit ordinal, label_from");
        }
    }

    /** Whether {@code main.<table>} of the attached main database has {@code column}. */
    static boolean hasColumn(Connection conn, String table, String column) throws SQLException {
        try (java.sql.PreparedStatement ps = conn.prepareStatement("""
                SELECT count(*) FROM information_schema.columns
                WHERE table_catalog = current_database() AND table_schema = 'main' AND table_name = ? AND column_name = ?
                """)) {
            ps.setString(1, table);
            ps.setString(2, column);
            try (var rs = ps.executeQuery()) {
                return rs.next() && rs.getLong(1) > 0;
            }
        }
    }

    /**
     * Idempotent migration: adds columns to {@code compaction_history} that did
     * not exist in the original lake-schema version of the table.
     * Each ALTER TABLE is attempted individually; failures are swallowed so a
     * column that already exists does not abort startup.
     */
    private static void migrateCompactionHistory(Connection conn) {
        String[][] migrations = {
            { "triggered_by",    "ALTER TABLE compaction_history ADD COLUMN IF NOT EXISTS triggered_by VARCHAR DEFAULT 'unknown'" },
            { "targets",         "ALTER TABLE compaction_history ADD COLUMN IF NOT EXISTS targets VARCHAR[]" },
            { "entity_buckets_compacted",     "ALTER TABLE compaction_history ADD COLUMN IF NOT EXISTS entity_buckets_compacted INTEGER DEFAULT 0" },
            { "general_partitions_compacted", "ALTER TABLE compaction_history ADD COLUMN IF NOT EXISTS general_partitions_compacted INTEGER DEFAULT 0" },
            { "files_processed",  "ALTER TABLE compaction_history ADD COLUMN IF NOT EXISTS files_processed BIGINT DEFAULT 0" },
            { "files_created",    "ALTER TABLE compaction_history ADD COLUMN IF NOT EXISTS files_created BIGINT DEFAULT 0" },
            { "error_message",   "ALTER TABLE compaction_history ADD COLUMN IF NOT EXISTS error_message VARCHAR" },
        };
        for (String[] m : migrations) {
            try (Statement st = conn.createStatement()) {
                st.execute(m[1]);
                log.debug("compaction_history migration applied: {}", m[0]);
            } catch (SQLException e) {
                // DDL failed for an unexpected reason — reset connection state so subsequent
                // migrations are not poisoned by DuckDB's "pending query" error.
                log.warn("compaction_history migration failed ({}): {}", m[0], e.getMessage());
                try { conn.rollback(); } catch (SQLException re) {
                    log.debug("rollback after failed migration: {}", re.getMessage());
                }
            }
        }
    }

    /**
     * Adds {@code message_type VARCHAR} to every existing
     * {@code <catalog>.main.general_*} DuckLake table that was created before
     * this column was introduced.
     *
     * <p>Uses {@code duckdb_tables()} to discover tables, then issues
     * {@code ALTER TABLE … ADD COLUMN IF NOT EXISTS} for each. Errors per table
     * are swallowed (column may already exist, or DuckLake version may differ).
     */
    /**
     * Idempotent migration: adds {@code message_count}, {@code source_topics},
     * and {@code last_message_type} to {@code known_entities}.
     */
    private static void migrateKnownEntities(Connection conn) {
        // DuckDB does not support NOT NULL or DEFAULT [] on ADD COLUMN for existing tables.
        // Nulls are handled defensively in KnownEntitiesRepository and mapEntityInfo.
        String[][] migrations = {
            { "message_count",      "ALTER TABLE known_entities ADD COLUMN IF NOT EXISTS message_count BIGINT DEFAULT 0" },
            { "source_topics",      "ALTER TABLE known_entities ADD COLUMN IF NOT EXISTS source_topics VARCHAR[]" },
            { "last_message_type",  "ALTER TABLE known_entities ADD COLUMN IF NOT EXISTS last_message_type VARCHAR" },
        };
        for (String[] m : migrations) {
            try (Statement st = conn.createStatement()) {
                st.execute(m[1]);
                log.debug("known_entities migration applied: {}", m[0]);
            } catch (SQLException e) {
                log.warn("known_entities migration failed ({}): {}", m[0], e.getMessage());
                try { conn.rollback(); } catch (SQLException re) {
                    log.debug("rollback after failed known_entities migration: {}", re.getMessage());
                }
            }
        }
    }

    private static void migrateJoxetteInstances(Connection conn) {
        // Replace the old roles VARCHAR[] column with two boolean capability flags.
        String[][] migrations = {
            { "drop_roles",
              "ALTER TABLE joxette_instances DROP COLUMN IF EXISTS roles" },
            { "add_recording_enabled",
              "ALTER TABLE joxette_instances ADD COLUMN IF NOT EXISTS recording_enabled BOOLEAN DEFAULT true" },
            { "add_compaction_enabled",
              "ALTER TABLE joxette_instances ADD COLUMN IF NOT EXISTS compaction_enabled BOOLEAN DEFAULT true" },
            // Comma-separated effective roles (NodeRoles). Not named "roles": drop_roles above
            // removes that legacy column on every startup.
            { "add_node_roles",
              "ALTER TABLE joxette_instances ADD COLUMN IF NOT EXISTS node_roles VARCHAR" },
        };
        for (String[] m : migrations) {
            try (Statement st = conn.createStatement()) {
                st.execute(m[1]);
                log.debug("joxette_instances migration applied: {}", m[0]);
            } catch (SQLException e) {
                log.debug("joxette_instances migration skipped ({}): {}", m[0], e.getMessage());
                try { conn.rollback(); } catch (SQLException re) {
                    log.debug("rollback after joxette_instances migration: {}", re.getMessage());
                }
            }
        }
    }

    /**
     * Idempotent migration: adds {@code row_counts JSON} to {@code snapshots},
     * used by {@code CassetteLifecycleService} to verify restored data against
     * the counts recorded at snapshot-creation time.
     *
     * <p>A brand-new install already has this column via the {@code CREATE TABLE IF NOT
     * EXISTS snapshots (...)} statement above — the {@code IF NOT EXISTS} guard here makes
     * this a no-op in that case. This migration exists solely to backfill the column on
     * existing installs whose {@code snapshots} table predates {@code row_counts}.
     */
    private static void migrateSnapshots(Connection conn) {
        try (Statement st = conn.createStatement()) {
            st.execute("ALTER TABLE snapshots ADD COLUMN IF NOT EXISTS row_counts JSON");
            log.debug("snapshots migration applied: row_counts");
        } catch (SQLException e) {
            log.warn("snapshots migration failed (row_counts): {}", e.getMessage());
            try { conn.rollback(); } catch (SQLException re) {
                log.debug("rollback after snapshots migration: {}", re.getMessage());
            }
        }
    }

    private void migrateGeneralCassetteTables(Connection conn, String catalog) {
        List<String> tableNames = new ArrayList<>();
        try (Statement stmt = conn.createStatement();
             var rs = stmt.executeQuery(
                     "SELECT table_name FROM duckdb_tables()" +
                     " WHERE database_name = '" + catalog + "'" +
                     " AND schema_name = 'main'" +
                     " AND table_name LIKE 'general_%'")) {
            while (rs.next()) {
                tableNames.add(rs.getString("table_name"));
            }
        } catch (SQLException e) {
            log.warn("Could not list general cassette tables for migration: {}", e.getMessage());
            return;
        }

        for (String tableName : tableNames) {
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("ALTER TABLE " + catalog + ".main." + tableName +
                             " ADD COLUMN IF NOT EXISTS message_type VARCHAR");
                log.debug("Migrated general cassette table {}.main.{}: added message_type", catalog, tableName);
            } catch (SQLException e) {
                log.debug("Migration skipped for {}.main.{} ({})", catalog, tableName, e.getMessage());
            }
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("ALTER TABLE " + catalog + ".main." + tableName +
                             " ADD COLUMN IF NOT EXISTS " + IX_STAMP_COLUMN + " VARCHAR");
            } catch (SQLException e) {
                log.warn("Could not add {} to {}.main.{}: {}", IX_STAMP_COLUMN, catalog, tableName, e.getMessage());
            }
            dropColumnIfExists(conn, catalog + ".main." + tableName, "kafka_value_str");
        }
    }

    private void migrateEntityCassetteTables(Connection conn, String catalog) {
        List<String> tableNames = new ArrayList<>();
        try (Statement stmt = conn.createStatement();
             var rs = stmt.executeQuery(
                     "SELECT table_name FROM duckdb_tables()" +
                     " WHERE database_name = '" + catalog + "'" +
                     " AND schema_name = 'main'" +
                     " AND table_name LIKE 'entity_%'")) {
            while (rs.next()) {
                tableNames.add(rs.getString("table_name"));
            }
        } catch (SQLException e) {
            log.warn("Could not list entity cassette tables for migration: {}", e.getMessage());
            return;
        }
        for (String tableName : tableNames) {
            dropColumnIfExists(conn, catalog + ".main." + tableName, "kafka_value_str");
        }
    }

    private void dropColumnIfExists(Connection conn, String qualifiedTable, String column) {
        try (Statement stmt = conn.createStatement();
             var rs = stmt.executeQuery(
                     "SELECT count(*) FROM duckdb_columns()" +
                     " WHERE CONCAT(database_name, '.', schema_name, '.', table_name) = '" + qualifiedTable + "'" +
                     " AND column_name = '" + column + "'")) {
            if (!rs.next() || rs.getLong(1) == 0) return;
        } catch (SQLException e) {
            log.debug("Could not check column existence {}.{}: {}", qualifiedTable, column, e.getMessage());
            return;
        }
        try (Statement stmt = conn.createStatement()) {
            stmt.execute("ALTER TABLE " + qualifiedTable + " DROP COLUMN " + column);
            log.info("Dropped column {}.{} (no longer used)", qualifiedTable, column);
        } catch (SQLException e) {
            log.warn("Could not drop column {}.{}: {}", qualifiedTable, column, e.getMessage());
        }
    }

    /**
     * True if {@code tableName} has any physical Parquet file that predates
     * bucket partitioning being declared on it — i.e. a file with no row in
     * DuckLake's internal {@code ducklake_file_partition_value} tracking
     * table. Pure catalog-metadata query, no object-store I/O.
     *
     * <p>Used by {@code EntityReplayService} to decide whether the fast bucket-glob
     * file-count path is safe. Tables declare their partitioning in the CREATE, so
     * this is {@code false} for every table created by this version.
     *
     * <p>Queries DuckLake's internal metadata schema (not a documented
     * app-facing API) — throws {@link SQLException} if unavailable (e.g. not
     * a real DuckLake-backed catalog), so every caller must handle that
     * explicitly rather than receiving a silently-wrong boolean.
     */
    public static boolean hasUnpartitionedFiles(Connection duckDB, String tableName) throws SQLException {
        String sql =
                "SELECT EXISTS (" +
                "  SELECT 1 FROM __ducklake_metadata_lake.ducklake_data_file df " +
                "  JOIN __ducklake_metadata_lake.ducklake_table t ON t.table_id = df.table_id " +
                "  WHERE t.table_name = ? AND t.end_snapshot IS NULL AND df.end_snapshot IS NULL " +
                "  AND NOT EXISTS (" +
                "    SELECT 1 FROM __ducklake_metadata_lake.ducklake_file_partition_value fpv " +
                "    WHERE fpv.data_file_id = df.data_file_id" +
                "  )" +
                ")";
        try (java.sql.PreparedStatement ps = duckDB.prepareStatement(sql)) {
            ps.setString(1, tableName);
            try (var rs = ps.executeQuery()) {
                return rs.next() && rs.getBoolean(1);
            }
        }
    }

    private void exec(Connection conn, String sql) throws SQLException {
        try (Statement stmt = conn.createStatement()) {
            stmt.execute(sql);
        }
    }

    /** Converts a topic/entity name to a safe SQL identifier: {@code [a-z0-9_]}. */
    public static String normalize(String name) {
        return name.toLowerCase().replaceAll("[^a-z0-9_]", "_");
    }

    /**
     * Lists every {@code lake.main.general_*}/{@code entity_*} cassette table
     * currently registered in the DuckLake catalog, sorted by name.
     *
     * <p>Shared by every caller that needs to enumerate cassette tables generically
     * rather than naming them by hand (e.g. {@code ReconciliationService},
     * {@code HealthController}'s flushed-bytes gauge) — enumerating via
     * {@code duckdb_tables()} means adding, removing, or renaming a topic/entity
     * type is picked up automatically.
     */
    public static java.util.List<String> listCassetteTableNames(Connection conn) throws SQLException {
        java.util.List<String> tables = new java.util.ArrayList<>();
        synchronized (conn) {
            try (Statement st = conn.createStatement();
                 var rs = st.executeQuery("""
                         SELECT table_name FROM duckdb_tables()
                         WHERE database_name = 'lake' AND schema_name = 'main'
                           AND (table_name LIKE 'general\\_%' ESCAPE '\\'
                                OR table_name LIKE 'entity\\_%' ESCAPE '\\')
                         ORDER BY table_name
                         """)) {
                while (rs.next()) tables.add(rs.getString(1));
            }
        }
        return tables;
    }

    /** Whether VARIANT type was confirmed to round-trip through DuckLake Parquet. */
    public boolean isVariantSupported() {
        return variantSupported;
    }
}
