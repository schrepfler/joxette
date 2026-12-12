package com.joxette.config;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.util.unit.DataSize;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for compaction's dedicated DuckDB connection.
 *
 * <p>Before this, {@link CompactionService} shared the single {@code Connection} bean
 * used by every other read/write path, all serialised via {@code synchronized(duckDB)}
 * on that same object. A merge call blocked deep in an httpfs retry (verified via a
 * standalone spike: neither {@code Statement.cancel()} nor an interrupt from another
 * thread unblocks it) held that monitor forever, wedging the entire application —
 * recording, replay, and health checks included — until process restart.
 *
 * <p>{@link DuckDBConfig#compactionDuckDbConnection} gives compaction its own
 * connection to the same database instance via {@code DuckDBConnection#duplicate()},
 * so a hang there can no longer hold the monitor everything else depends on.
 */
class DuckDBConfigTest {

    private final DuckDBConfig config = new DuckDBConfig();

    private JoxetteProperties inMemoryProperties() {
        JoxetteProperties props = new JoxetteProperties();
        props.getCatalog().setPath(":memory:");
        return props;
    }

    @Test
    void compactionConnection_isADistinctObject_thatSeesTheSameCatalogState() throws SQLException {
        Connection main = config.duckDbConnection(inMemoryProperties());
        Connection compaction = config.compactionDuckDbConnection(main);
        try {
            assertThat(compaction).isNotSameAs(main);

            try (Statement st = main.createStatement()) {
                st.execute("CREATE TABLE probe (id INTEGER)");
                st.execute("INSERT INTO probe VALUES (1)");
            }
            try (Statement st = compaction.createStatement();
                 ResultSet rs = st.executeQuery("SELECT count(*) FROM probe")) {
                rs.next();
                assertThat(rs.getInt(1)).isEqualTo(1);
            }
        } finally {
            compaction.close();
            main.close();
        }
    }

    /** Re-route jobs' connection: a duplicate of the same instance whose http_timeout (per connection) is 30 s. */
    @Test
    void rerouteConnection_isADuplicate_withItsOwnHttpTimeout() throws SQLException {
        Connection main = config.duckDbConnection(inMemoryProperties());
        Connection reroute = config.rerouteDuckDbConnection(main);
        try {
            assertThat(reroute).isNotSameAs(main);
            try (Statement st = main.createStatement()) {
                st.execute("CREATE TABLE probe (id INTEGER)");
            }
            assertThat(scalar(reroute, "SELECT count(*) FROM probe")).isEqualTo("0");
            assertThat(scalar(reroute, "SELECT current_setting('http_timeout')")).isEqualTo("30");
        } finally {
            reroute.close();
            main.close();
        }
    }

    private static String scalar(Connection c, String sql) throws SQLException {
        try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getString(1);
        }
    }

    /**
     * The actual property that matters: everything outside compaction synchronizes on
     * the main connection object, and {@link com.joxette.compaction.CompactionService}
     * synchronizes on the dedicated one — so holding one monitor for a long time must
     * never delay work guarded by the other.
     */
    @Test
    void holdingTheCompactionConnectionMonitor_doesNotBlockTheMainConnection() throws Exception {
        Connection main = config.duckDbConnection(inMemoryProperties());
        Connection compaction = config.compactionDuckDbConnection(main);
        CountDownLatch holding = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Thread holder = new Thread(() -> {
            synchronized (compaction) {
                holding.countDown();
                try {
                    release.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                    // test teardown
                }
            }
        });
        try {
            holder.start();
            assertThat(holding.await(2, TimeUnit.SECONDS))
                    .as("holder thread should have acquired the compaction connection's monitor")
                    .isTrue();

            long start = System.nanoTime();
            synchronized (main) {
                try (Statement st = main.createStatement()) {
                    st.execute("SELECT 1");
                }
            }
            long elapsedMs = (System.nanoTime() - start) / 1_000_000;

            assertThat(elapsedMs)
                    .as("a query guarded by the main connection's monitor must not wait on "
                            + "the compaction connection's monitor")
                    .isLessThan(500);
        } finally {
            release.countDown();
            holder.join();
            compaction.close();
            main.close();
        }
    }

    private static long memoryLimitBytes(Connection connection) throws SQLException {
        try (Statement st = connection.createStatement();
             ResultSet rs = st.executeQuery(
                     "SELECT current_setting('memory_limit')")) {
            rs.next();
            return parseDuckDbSize(rs.getString(1));
        }
    }

    /** DuckDB reports e.g. "8.0 GiB" / "512.0 MiB". */
    private static long parseDuckDbSize(String value) {
        String[] parts = value.trim().split("\\s+");
        double n = Double.parseDouble(parts[0]);
        long unit = switch (parts[1]) {
            case "KiB" -> 1L << 10;
            case "MiB" -> 1L << 20;
            case "GiB" -> 1L << 30;
            case "TiB" -> 1L << 40;
            default -> throw new IllegalArgumentException(value);
        };
        return Math.round(n * unit);
    }

    @ParameterizedTest
    @CsvSource({"8GB, 8589934592", "512MB, 536870912"})
    void memoryLimit_isAppliedToTheDatabaseInstance_andSeenByDuplicates(String limit, long expectedBytes)
            throws SQLException {
        JoxetteProperties props = inMemoryProperties();
        props.getCatalog().setMemoryLimit(DataSize.parse(limit));
        Connection main = config.duckDbConnection(props);
        Connection duplicate = config.compactionDuckDbConnection(main);
        try {
            assertThat(memoryLimitBytes(main)).isEqualTo(expectedBytes);
            assertThat(memoryLimitBytes(duplicate)).isEqualTo(expectedBytes);
        } finally {
            duplicate.close();
            main.close();
        }
    }

    @Test
    void memoryLimit_unset_keepsDuckDbsDefault() throws SQLException {
        Connection reference = java.sql.DriverManager.getConnection("jdbc:duckdb:");
        Connection main = config.duckDbConnection(inMemoryProperties());
        try {
            assertThat(memoryLimitBytes(main)).isEqualTo(memoryLimitBytes(reference));
        } finally {
            main.close();
            reference.close();
        }
    }

    @Test
    void memoryLimit_belowOneMegabyte_isRejected() {
        JoxetteProperties props = inMemoryProperties();
        props.getCatalog().setMemoryLimit(DataSize.ofKilobytes(512));
        assertThatThrownBy(() -> config.duckDbConnection(props))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("joxette.catalog.memory-limit");
    }
}
