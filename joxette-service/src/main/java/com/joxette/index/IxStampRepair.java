package com.joxette.index;

import com.joxette.compaction.CompactionLockManager;
import com.joxette.db.DuckDbErrors;
import com.joxette.db.SchemaManager;
import com.joxette.lifecycle.BackgroundTaskRegistry;
import org.duckdb.DuckDBConnection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Startup repair of rows an older node scrubbed: during a rolling upgrade (or after a rollback and a second upgrade) a
 * node that predates {@code ix_stamp} serves a GDPR delete, entity truncate or entity-type delete with
 * {@code SET metadata = NULL} only, leaving the row's {@code ix_stamp}. Arm I ({@code g.ix_stamp IN (S)}) would then
 * read that row's NULL members instead of decoding it. This clears {@code ix_stamp} wherever {@code metadata} is NULL:
 * <pre>UPDATE lake.main.general_&lt;t&gt; SET ix_stamp = NULL WHERE ix_stamp IS NOT NULL AND metadata IS NULL</pre>
 * on every general table that has the column and whose topic has a written stamp ({@link IndexedTopics}; a topic the
 * index never wrote to has no {@code ix_stamp} to clear, and is neither locked nor scanned). Idempotent: a repeat finds
 * nothing.
 *
 * <p>Runs once per start, in the background ({@link BackgroundTaskRegistry}) after {@link ApplicationReadyEvent}, on its
 * own {@code duplicate()} of the shared connection ({@code http_timeout} 30 s), never on the shared one: it never blocks
 * startup or recording. Each table is rewritten under compaction's lock for it; a table a merge holds is skipped, and a
 * commit conflict with a concurrent append is retried ({@link #ATTEMPTS}). Any failure is logged at WARN and the repair
 * runs again at the next start.
 */
@Component
public class IxStampRepair {

    private static final Logger log = LoggerFactory.getLogger(IxStampRepair.class);

    static final int ATTEMPTS = 5;
    private static final long RETRY_BASE_DELAY_MS = 100;
    static final String TASK_NAME = "ix-stamp-repair";

    private final Connection duckDB;
    private final CompactionLockManager compactionLocks;
    private final BackgroundTaskRegistry tasks;

    public IxStampRepair(Connection duckDB, CompactionLockManager compactionLocks, BackgroundTaskRegistry tasks) {
        this.duckDB = duckDB;
        this.compactionLocks = compactionLocks;
        this.tasks = tasks;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void onReady() {
        try {
            tasks.submit(TASK_NAME, this::runQuietly);
        } catch (IllegalStateException e) {
            log.debug("ix_stamp repair not started: {}", e.getMessage());
        }
    }

    private void runQuietly() {
        try {
            repairOnOwnConnection();
        } catch (Exception e) {
            log.warn("ix_stamp repair failed, it runs again at the next start: {}", e.toString());
        }
    }

    /**
     * Runs the repair on a fresh {@code duplicate()} of the shared connection.
     *
     * @return rows cleared per table (tables that were skipped are absent)
     */
    public Map<String, Long> repairOnOwnConnection() throws SQLException {
        try (Connection lake = duckDB.unwrap(DuckDBConnection.class).duplicate()) {
            try (Statement st = lake.createStatement()) {
                st.execute("SET http_timeout = " + EntityIndexScrubService.HTTP_TIMEOUT_SECONDS);
            }
            synchronized (lake) {
                return repair(lake, compactionLocks);
            }
        }
    }

    /** The repair on {@code conn}. Rows cleared per table repaired; a table a merge holds is skipped. */
    static Map<String, Long> repair(Connection conn, CompactionLockManager locks) throws SQLException {
        Map<String, Long> cleared = new LinkedHashMap<>();
        for (String table : candidateTables(conn)) {
            String target = CompactionLockManager.targetForLakeTable(table).orElseThrow();
            if (!locks.tryAcquireExclusive(target)) {
                log.info("ix_stamp repair skipped {}: compaction holds it; it runs again at the next start", table);
                continue;
            }
            try {
                long n = clear(conn, table);
                cleared.put(table, n);
                if (n > 0) {
                    log.warn("ix_stamp repair: cleared ix_stamp on {} row(s) of {} whose metadata was scrubbed without it"
                            + " (an older node's GDPR delete, truncate or type delete)", n, table);
                } else {
                    log.debug("ix_stamp repair: {} needs nothing", table);
                }
            } finally {
                locks.releaseExclusive(target);
            }
        }
        return cleared;
    }

    /** General tables with an {@code ix_stamp} column whose topic has a written stamp. */
    static List<String> candidateTables(Connection conn) throws SQLException {
        Set<String> stamped = IndexedTopics.stampedGeneralTables(conn);
        List<String> tables = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement("SELECT table_name FROM duckdb_columns()"
                + " WHERE database_name = 'lake' AND schema_name = 'main' AND starts_with(table_name, 'general_')"
                + " AND column_name = ? ORDER BY table_name")) {
            ps.setString(1, SchemaManager.IX_STAMP_COLUMN);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String table = rs.getString(1);
                    if (stamped.contains(table) && table.matches("general_[a-z0-9_]+")) tables.add(table);
                }
            }
        }
        return tables;
    }

    private static long clear(Connection conn, String table) throws SQLException {
        String sql = "UPDATE lake.main." + table + " SET " + SchemaManager.IX_STAMP_COLUMN + " = NULL WHERE "
                + SchemaManager.IX_STAMP_COLUMN + " IS NOT NULL AND metadata IS NULL";
        for (int attempt = 1; ; attempt++) {
            try (Statement st = conn.createStatement()) {
                return st.executeUpdate(sql);
            } catch (SQLException e) {
                if (!DuckDbErrors.isCommitConflict(e) || attempt >= ATTEMPTS) throw e;
                long delay = RETRY_BASE_DELAY_MS << (attempt - 1);
                log.info("ix_stamp repair of {} conflicted with a concurrent write (attempt {}/{}), retrying in {} ms",
                        table, attempt, ATTEMPTS, delay);
                try {
                    Thread.sleep(delay);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw e;
                }
            }
        }
    }
}
