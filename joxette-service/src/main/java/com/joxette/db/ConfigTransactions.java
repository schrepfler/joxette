package com.joxette.db;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;

/** One explicit transaction on the shared connection for config list rewrites. */
public final class ConfigTransactions {

    @FunctionalInterface
    public interface SqlWork {
        void run() throws SQLException;
    }

    private ConfigTransactions() {}

    /**
     * True when {@code e} is DuckDB's write-write conflict: another transaction (another connection to the same config
     * database) changed or deleted the same rows and has not committed, or committed first.
     */
    public static boolean isWriteConflict(SQLException e) {
        return messageContains(e, "Conflict on", "write-write conflict");
    }

    /**
     * A PRIMARY KEY / UNIQUE violation, e.g. two writers that both started from an empty list inserting ordinal 0. Across
     * connections DuckDB reports it at COMMIT ("Failed to commit: PRIMARY KEY or UNIQUE constraint violation: duplicate
     * key …"); within one, at the statement ("Constraint Error: Duplicate key … violates primary key constraint").
     */
    public static boolean isConstraintViolation(SQLException e) {
        return messageContains(e, "Constraint Error", "constraint violation", "Duplicate key", "duplicate key",
                "violates primary key", "violates unique");
    }

    /** Under {@code If-Match}, both mean a concurrent writer won: 412 {@code concurrent-write}. */
    public static boolean lostRace(SQLException e) {
        return isWriteConflict(e) || isConstraintViolation(e);
    }

    private static boolean messageContains(Throwable e, String... needles) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            String m = t.getMessage();
            if (m == null) continue;
            for (String n : needles) if (m.contains(n)) return true;
        }
        return false;
    }

    /**
     * Runs {@code work} in one transaction under {@code synchronized (duckDB)}: autocommit off, commit, rollback on any
     * failure, autocommit restored. Inside an already-open transaction (a nested call) it just runs {@code work}. DuckDB
     * (duckdb_jdbc 2.0.1) accepts delete-then-reinsert of the same PRIMARY KEY/UNIQUE values within one transaction.
     *
     * <p>Any failure rolls back, an {@link Error} included (in this driver {@code setAutoCommit(true)} COMMITs an open
     * transaction, so skipping the rollback would persist the partial work). The failure thrown is always the first one
     * ({@code work}'s or the COMMIT's), unchanged; a failing rollback or autocommit restore is attached as suppressed. DuckDB ends the transaction itself when a COMMIT fails (e.g. a UNIQUE violation
     * against another connection's committed rows), but the driver still believes one is running and would then neither
     * roll back nor start the next transaction, leaving the connection silently non-transactional; {@link #rollback}
     * resynchronises it.
     */
    public static void run(Connection duckDB, SqlWork work) throws SQLException {
        synchronized (duckDB) {
            if (!duckDB.getAutoCommit()) {
                work.run();
                return;
            }
            duckDB.setAutoCommit(false);
            Throwable failure = null;
            try {
                work.run();
                duckDB.commit();
            } catch (Throwable e) {   // Errors too: restoring autocommit below would otherwise COMMIT the partial work
                failure = e;
                rollback(duckDB, e);
                throw e;               // precise rethrow: SQLException or unchecked, unchanged
            } finally {
                try {
                    duckDB.setAutoCommit(true);
                } catch (SQLException restoreFailure) {
                    if (failure == null) throw restoreFailure;
                    failure.addSuppressed(restoreFailure);
                }
            }
        }
    }

    /**
     * Rolls back; when DuckDB has no transaction left (a failed COMMIT ended it) the driver's ROLLBACK fails and its
     * "transaction running" flag stays set, so start one explicitly and roll that back, which clears the flag.
     */
    private static void rollback(Connection duckDB, Throwable failure) {
        try {
            duckDB.rollback();
            return;
        } catch (SQLException noTransaction) {
            // fall through: resynchronise the driver with DuckDB
        }
        try (Statement s = duckDB.createStatement()) {
            s.execute("BEGIN TRANSACTION");
        } catch (SQLException alreadyRunning) {
            // DuckDB still had one: the ROLLBACK below ends it
        }
        try {
            duckDB.rollback();
        } catch (SQLException rollbackFailure) {
            failure.addSuppressed(rollbackFailure);
        }
    }
}
