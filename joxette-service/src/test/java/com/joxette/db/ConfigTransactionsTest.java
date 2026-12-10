package com.joxette.db;

import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ConfigTransactionsTest {

    Connection a;
    Connection b;

    @BeforeEach
    void setUp() throws Exception {
        a = DriverManager.getConnection("jdbc:duckdb:");
        b = ((DuckDBConnection) a).duplicate();
        try (Statement s = a.createStatement()) {
            s.execute("CREATE TABLE t (k VARCHAR PRIMARY KEY)");
        }
    }

    @AfterEach
    void tearDown() throws Exception {
        b.close();
        a.close();
    }

    private static void insert(Connection c, String k) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO t VALUES (?)")) {
            ps.setString(1, k);
            ps.executeUpdate();
        }
    }

    private long count() throws SQLException {
        try (Statement s = b.createStatement(); ResultSet rs = s.executeQuery("SELECT count(*) FROM t")) {
            rs.next();
            return rs.getLong(1);
        }
    }

    /**
     * DuckDB checks UNIQUE across transactions at COMMIT and ends the transaction when that fails, while the JDBC driver
     * still believes one is running: the commit's own error must surface (not the restore's "no transaction is active"),
     * and the connection must stay transactional afterwards.
     */
    @Test
    void aFailedCommitSurfacesItsCauseAndLeavesTheConnectionTransactional() throws Exception {
        assertThatThrownBy(() -> ConfigTransactions.run(a, () -> {
            insert(a, "p");
            insert(b, "p");   // autocommit on b: commits first, so a's COMMIT fails
        })).isInstanceOf(SQLException.class)
                .satisfies(e -> assertThat(ConfigTransactions.isConstraintViolation((SQLException) e)).isTrue());
        assertThat(a.getAutoCommit()).isTrue();

        assertThatThrownBy(() -> ConfigTransactions.run(a, () -> {
            insert(a, "x");
            throw new IllegalStateException("roll back");
        })).isInstanceOf(IllegalStateException.class);
        assertThat(count()).as("x rolled back: the second run was a real transaction").isEqualTo(1);

        ConfigTransactions.run(a, () -> insert(a, "y"));
        assertThat(count()).isEqualTo(2);
    }

    /**
     * An {@link Error} thrown from {@code work} must roll back too: restoring autocommit in this driver COMMITs an open
     * transaction, which would otherwise persist the partial work. The original error is rethrown unchanged.
     */
    @Test
    void anErrorFromWorkRollsBackAndIsRethrownUnchanged() throws Exception {
        AssertionError boom = new AssertionError("boom");
        assertThatThrownBy(() -> ConfigTransactions.run(a, () -> {
            insert(a, "partial");
            throw boom;
        })).isSameAs(boom);
        assertThat(boom.getSuppressed()).isEmpty();
        assertThat(a.getAutoCommit()).isTrue();
        assertThat(count()).as("the partial insert was rolled back, not committed").isZero();

        ConfigTransactions.run(a, () -> insert(a, "next"));
        assertThat(count()).isEqualTo(1);
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', value = {
            "TransactionContext Error: Failed to commit: PRIMARY KEY or UNIQUE constraint violation: duplicate key \"p, 0\"|false|true",
            "Constraint Error: Duplicate key \"id: 3\" violates primary key constraint|false|true",
            "TransactionContext Error: Conflict on tuple deletion!|true|false",
            "TransactionContext Error: Catalog write-write conflict on alter with \"t\"|true|false",
            "TransactionContext Error: cannot commit - no transaction is active|false|false",
            "IO Error: could not open file|false|false",
    })
    void classifiesDuckDbMessages(String message, boolean writeConflict, boolean constraint) {
        SQLException e = new SQLException(message);
        assertThat(ConfigTransactions.isWriteConflict(e)).isEqualTo(writeConflict);
        assertThat(ConfigTransactions.isConstraintViolation(e)).isEqualTo(constraint);
        assertThat(ConfigTransactions.lostRace(e)).isEqualTo(writeConflict || constraint);
    }
}
