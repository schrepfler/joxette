package com.joxette.db;

import java.sql.Connection;
import java.sql.SQLException;

/** One explicit transaction on the shared connection for config list rewrites. */
public final class ConfigTransactions {

    @FunctionalInterface
    public interface SqlWork {
        void run() throws SQLException;
    }

    private ConfigTransactions() {}

    /**
     * Runs {@code work} in one transaction under {@code synchronized (duckDB)}: autocommit off, commit, rollback on any
     * failure, autocommit restored. Inside an already-open transaction (a nested call) it just runs {@code work}. DuckDB
     * (duckdb_jdbc 2.0.1) accepts delete-then-reinsert of the same PRIMARY KEY/UNIQUE values within one transaction.
     */
    public static void run(Connection duckDB, SqlWork work) throws SQLException {
        synchronized (duckDB) {
            if (!duckDB.getAutoCommit()) {
                work.run();
                return;
            }
            duckDB.setAutoCommit(false);
            try {
                work.run();
                duckDB.commit();
            } catch (SQLException | RuntimeException e) {
                try {
                    duckDB.rollback();
                } catch (SQLException rollbackFailure) {
                    e.addSuppressed(rollbackFailure);
                }
                throw e;
            } finally {
                duckDB.setAutoCommit(true);
            }
        }
    }
}
