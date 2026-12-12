package com.joxette.config;

import com.joxette.db.CatalogBackend;
import org.duckdb.DuckDBConnection;
import org.jooq.DSLContext;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.util.unit.DataSize;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * Provides the single shared DuckDB {@link Connection} bean.
 *
 * <p>DuckDB always runs embedded in-process as the query engine, regardless of
 * which DuckLake catalog backend is active.  The catalog backend (embedded file,
 * Quack server, or PostgreSQL) is determined solely from the URI scheme of
 * {@code joxette.catalog.path} and affects only the {@code ATTACH} statement
 * issued by {@link com.joxette.db.DuckLakeManager} — <strong>not</strong> this
 * connection.
 *
 * <h2>Connection strategy by backend</h2>
 * <dl>
 *   <dt>{@code :memory:}</dt>
 *   <dd>In-memory DuckDB — ephemeral; used only in unit and integration tests.</dd>
 *
 *   <dt>{@link CatalogBackend#EMBEDDED_DUCKDB} (local file)</dt>
 *   <dd>Opens a sibling {@code .db} file derived from the catalog path
 *       (e.g. {@code ./data/joxette.ducklake} → {@code ./data/joxette.db}).
 *       DuckDB does not allow a file already open as the main database to be
 *       re-ATTACHed as a named catalog, so the two files must be distinct.</dd>
 *
 *   <dt>{@link CatalogBackend#QUACK} / {@link CatalogBackend#POSTGRESQL}</dt>
 *   <dd>Opens {@value #REMOTE_BACKEND_CONFIG_DB_PATH} for the config-table schema
 *       ({@code topic_configs}, {@code entity_type_configs}, etc.).  These tables
 *       are local to each Joxette process and are never stored in the remote
 *       DuckLake catalog.  The default path matches the file that Stage 1
 *       (embedded DuckDB with default settings) would have created, so a Stage
 *       1 → Stage 2 migration requires no extra file-copy step when the default
 *       catalog path is used.</dd>
 * </dl>
 *
 * <p>DuckDB serialises writes internally, and reads must be serialised too: the JDBC
 * driver wraps a single native {@code duckdb_connection} handle that is not safe for
 * concurrent {@code Statement} execution regardless of whether the statements are reads
 * or writes. Every DB-touching class (read and write paths alike) wraps its statement
 * execution in {@code synchronized(duckDB)} against this same bean.
 */
@Configuration
public class DuckDBConfig {

    private static final Logger log = LoggerFactory.getLogger(DuckDBConfig.class);

    /**
     * Local config-table database used when the DuckLake catalog backend is
     * remote (Quack or PostgreSQL).
     *
     * <p>Matches the file produced by a default Stage 1 deployment
     * ({@code ./data/joxette.ducklake} → {@code ./data/joxette.db}), so
     * Stage 1 → Stage 2 migration with default settings is seamless.
     */
    public static final String REMOTE_BACKEND_CONFIG_DB_PATH = "./data/joxette.db";

    /**
     * Opens (or creates) the main DuckDB database file used for config tables and jOOQ.
     *
     * <p>The connection is closed by Spring's {@code @Bean(destroyMethod)} on
     * application shutdown, giving DuckDB a chance to flush WAL data.
     */
    @Primary
    @Bean(destroyMethod = "close")
    public Connection duckDbConnection(JoxetteProperties properties) throws SQLException {
        String catalogPath = properties.getCatalog().getPath();

        // Special case: in-memory DuckDB (unit tests / ephemeral mode).
        if (":memory:".equals(catalogPath)) {
            log.debug("Opening in-memory DuckDB connection (catalog path is ':memory:')");
            return withMemoryLimit(DriverManager.getConnection("jdbc:duckdb:"), properties);
        }

        CatalogBackend backend = CatalogBackend.detect(catalogPath);
        String mainDbPath = resolveMainDbPath(catalogPath, backend);

        log.info("DuckDB config-table database: '{}' (catalog backend: {})", mainDbPath, backend);

        // Ensure the parent directory exists before DuckDB tries to open the file.
        Path parent = Path.of(mainDbPath).getParent();
        if (parent != null) {
            parent.toFile().mkdirs();
        }

        return withMemoryLimit(DriverManager.getConnection("jdbc:duckdb:" + mainDbPath), properties);
    }

    /**
     * Applies {@code joxette.catalog.memory-limit} as DuckDB's {@code memory_limit}. The setting
     * is global to the database instance, so every {@code duplicate()} of this connection shares
     * it. Unset leaves DuckDB's default (80 % of RAM, in addition to the JVM heap).
     */
    static Connection withMemoryLimit(Connection connection, JoxetteProperties properties) throws SQLException {
        DataSize limit = properties.getCatalog().getMemoryLimit();
        if (limit == null) {
            return connection;
        }
        long megabytes = limit.toMegabytes();
        if (megabytes < 1) {
            connection.close();
            throw new IllegalArgumentException(
                    "joxette.catalog.memory-limit must be at least 1MB, got " + limit);
        }
        try (Statement st = connection.createStatement()) {
            st.execute("SET memory_limit = '" + megabytes + "MiB'");
        } catch (SQLException e) {
            connection.close();
            throw e;
        }
        log.info("DuckDB memory_limit set to {} MiB (joxette.catalog.memory-limit)", megabytes);
        return connection;
    }

    /**
     * Compaction's own connection to the same DuckDB database instance as
     * {@link #duckDbConnection}, obtained via {@link DuckDBConnection#duplicate()}.
     *
     * <p>ATTACHed catalogs, loaded extensions, and secrets ({@code CREATE SECRET}) are
     * instance-level state in DuckDB, so this connection sees the {@code lake} DuckLake
     * catalog and the {@code joxette_s3} secret exactly as the main connection does —
     * {@code duplicate()} exists precisely to open an additional connection to the same
     * instance without re-reading configuration.
     *
     * <p>The reason this exists at all: {@code CALL ducklake_merge_adjacent_files(...)}
     * can block for a very long time deep inside an httpfs retry against a
     * non-responding object store, and neither {@code Statement.cancel()} nor
     * interrupting the calling thread unblocks it (verified with a standalone spike
     * against duckdb_jdbc 1.5.5.1 — both simply hang alongside the stuck statement).
     * Every other DB-touching class serialises on {@code synchronized(duckDB)} against
     * the <em>main</em> connection object; giving {@link com.joxette.compaction.CompactionService}
     * a different connection object means a hang inside a merge call can only ever hold
     * <em>this</em> monitor, never the one recording, replay, and health checks depend on.
     */
    @Bean(destroyMethod = "close")
    public Connection compactionDuckDbConnection(Connection duckDbConnection) throws SQLException {
        return ((DuckDBConnection) duckDbConnection).duplicate();
    }

    /**
     * Retention's own connection to the same instance, for the same reason as
     * {@link #compactionDuckDbConnection}: its lake DELETEs, {@code ducklake_rewrite_data_files}
     * and {@code CHECKPOINT} reach object storage and must not hold the shared monitor.
     * Separate from compaction's so a merge stuck in httpfs doesn't stall retention too.
     */
    @Bean(destroyMethod = "close")
    public Connection retentionDuckDbConnection(Connection duckDbConnection) throws SQLException {
        return ((DuckDBConnection) duckDbConnection).duplicate();
    }

    /**
     * Reconciliation's own connection: its bucket-wide orphan scan, {@code glob()} listings,
     * {@code parquet_file_metadata} sizing and {@code ducklake_add_data_files} all reach
     * object storage. As a bonus, {@code SET http_timeout} is per-connection, so its
     * temporary timeout override no longer applies to anything else.
     */
    @Bean(destroyMethod = "close")
    public Connection reconciliationDuckDbConnection(Connection duckDbConnection) throws SQLException {
        return ((DuckDBConnection) duckDbConnection).duplicate();
    }

    /**
     * Connection for health checks and catalog metrics ({@code /health}, the catalog
     * health indicator, Prometheus gauges). On the shared connection they either raced
     * other statements on the one native handle (when run unlocked to avoid stalling) or
     * waited behind whatever held its monitor — so a long write made liveness probes and
     * scrapes time out. Here they lock only each other.
     */
    @Bean(destroyMethod = "close")
    public Connection healthDuckDbConnection(Connection duckDbConnection) throws SQLException {
        return ((DuckDBConnection) duckDbConnection).duplicate();
    }

    /**
     * Parent of the stream timeline's per-query duplicates ({@code StreamQueryExecutor}).
     * Stream reads (density, events, follow probes) reach object storage, so they never run
     * on the shared connection: each query duplicates this connection, which only ever locks
     * its own monitor around {@code duplicate()}.
     */
    @Bean(destroyMethod = "close")
    public Connection streamsDuckDbConnection(Connection duckDbConnection) throws SQLException {
        return ((DuckDBConnection) duckDbConnection).duplicate();
    }

    /**
     * Re-route jobs' connection (planning, reading chunks, computing desired rows): their scans of whole windows reach
     * object storage and their temporary tables ({@code rr_positions}, {@code rr_stored_<type>}) live per connection,
     * so they run here, synchronized on this connection, never on the shared monitor. {@code http_timeout} = 30 s
     * (per connection) so a wedged object-storage call gives up instead of holding the job.
     */
    @Bean(destroyMethod = "close")
    public Connection rerouteDuckDbConnection(Connection duckDbConnection) throws SQLException {
        Connection connection = ((DuckDBConnection) duckDbConnection).duplicate();
        try (Statement st = connection.createStatement()) {
            st.execute("SET http_timeout = " + REROUTE_HTTP_TIMEOUT_SECONDS);
        } catch (SQLException e) {
            connection.close();
            throw e;
        }
        return connection;
    }

    /** {@code http_timeout} (seconds) of {@link #rerouteDuckDbConnection}. */
    static final int REROUTE_HTTP_TIMEOUT_SECONDS = 30;

    /**
     * jOOQ {@link DSLContext} backed by the shared DuckDB connection.
     *
     * <p>{@link SQLDialect#DUCKDB} enables DuckDB-specific SQL rendering
     * (e.g. {@code TIMESTAMPTZ}, {@code BLOB}, array/struct literals) and correct
     * handling of DuckDB's sequence and type system in generated queries.
     */
    @Bean
    public DSLContext dslContext(Connection duckDbConnection) {
        return DSL.using(duckDbConnection, SQLDialect.DUCKDB);
    }

    /**
     * Resolves the local DuckDB file path for the config-table schema.
     *
     * <ul>
     *   <li>{@link CatalogBackend#EMBEDDED_DUCKDB}: strips {@code .ducklake} and appends
     *       {@code .db}, keeping both files in the same directory without extra config.</li>
     *   <li>{@link CatalogBackend#QUACK} / {@link CatalogBackend#POSTGRESQL}: returns
     *       {@value #REMOTE_BACKEND_CONFIG_DB_PATH}.</li>
     * </ul>
     */
    public static String resolveMainDbPath(String catalogPath, CatalogBackend backend) {
        return switch (backend) {
            case EMBEDDED_DUCKDB -> catalogPath.replaceAll("\\.ducklake$", "") + ".db";
            case QUACK, POSTGRESQL -> REMOTE_BACKEND_CONFIG_DB_PATH;
        };
    }
}
