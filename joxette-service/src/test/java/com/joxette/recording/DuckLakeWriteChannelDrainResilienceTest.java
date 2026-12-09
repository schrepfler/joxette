package com.joxette.recording;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.joxette.config.JoxetteProperties;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.support.DuckDBTestSupport;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The drain VT keeps recording through two kinds of trouble, deterministically (failures injected through
 * {@link CassetteBatchWriter}'s execution seam and through a maintenance task):
 * <ul>
 *   <li>a write that loses DuckLake commit races is retried within the conflict budget without leaving HEALTHY; past
 *       the budget it degrades, logged as persisting commit conflicts, not as an object-store outage;</li>
 *   <li>a maintenance task that throws an {@link Error} fails only its own future; the drain keeps going.</li>
 * </ul>
 */
class DuckLakeWriteChannelDrainResilienceTest {

    static final String TOPIC = "drain.resilience";
    static final String GENERAL = "lake.main.general_drain_resilience";
    static final int PER_BATCH = 5;
    static final String CONFLICT = "TransactionContext Error: Failed to commit: Transaction conflict - attempting to"
            + " insert into table with index \"general_drain_resilience\" but another transaction has deleted inlined data";

    Connection conn;
    DuckLakeWriteChannel channel;
    SimpleMeterRegistry meters;
    ListAppender<ILoggingEvent> channelLog;
    final AtomicInteger conflictsToInject = new AtomicInteger();

    @BeforeEach
    void setUp() throws SQLException {
        conn = DuckDBTestSupport.newConnection();
        DuckDBTestSupport.createGeneralCassetteTable(conn, TOPIC);
        JoxetteProperties props = new JoxetteProperties();
        props.getThreading().setWriteRetryInitialMs(10);
        props.getThreading().setWriteRetryMaxMs(10);
        meters = new SimpleMeterRegistry();
        channel = new DuckLakeWriteChannel(conn, props, new CassetteRecordingBus(props), new JoxetteMetrics(meters));
        channel.setGeneralWriteExecution(ps -> {
            if (conflictsToInject.getAndDecrement() > 0) throw new SQLException(CONFLICT);
            ps.executeUpdate();
        });
        channelLog = new ListAppender<>();
        channelLog.start();
        ((Logger) LoggerFactory.getLogger(DuckLakeWriteChannel.class)).addAppender(channelLog);
    }

    @AfterEach
    void tearDown() throws SQLException {
        ((Logger) LoggerFactory.getLogger(DuckLakeWriteChannel.class)).detachAppender(channelLog);
        if (channel != null) channel.stop();
        if (conn != null) conn.close();
    }

    static WriteBatch batch(long firstOffset) {
        List<ConsumerRecord<String, byte[]>> records = new ArrayList<>();
        for (int i = 0; i < PER_BATCH; i++) {
            records.add(new ConsumerRecord<>(TOPIC, 0, firstOffset + i, "k",
                    ("{\"n\":" + (firstOffset + i) + "}").getBytes(StandardCharsets.UTF_8)));
        }
        return WriteBatch.of(TOPIC, records, records, new ArrayList<>(Collections.nCopies(PER_BATCH, (String) null)),
                List.of());
    }

    long rows() throws SQLException {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery("SELECT count(*) FROM " + GENERAL)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    double conflictsCounted() {
        Counter c = meters.find("joxette.write.commit_conflicts").tag("topic", TOPIC).counter();
        return c == null ? 0 : c.count();
    }

    List<String> warnings() {
        return channelLog.list.stream().filter(e -> e.getLevel().isGreaterOrEqual(Level.WARN))
                .map(ILoggingEvent::getFormattedMessage).toList();
    }

    /** Up to the attempt budget, lost commit races are retried at once: counted, never DEGRADED, the rows written once. */
    @ParameterizedTest(name = "{0} conflict(s), budget {1} attempts")
    @CsvSource({"1, 3", "3, 3", "20, 20"})
    void conflictsWithinTheBudget_areRetried_withoutDegradingTheSink(int conflicts, int budgetAttempts) throws Exception {
        channel.setCommitConflictBudget(budgetAttempts, Duration.ofSeconds(30));
        channel.start();
        conflictsToInject.set(conflicts);

        WriteResult result = channel.submit(batch(0));

        assertThat(result.recordsWritten()).isEqualTo(PER_BATCH);
        assertThat(rows()).isEqualTo(PER_BATCH);
        assertThat(conflictsCounted()).isEqualTo(conflicts);
        assertThat(channel.getSinkState()).isEqualTo(DuckLakeWriteChannel.SinkState.HEALTHY);
        assertThat(warnings()).as("no DEGRADED, no outage").isEmpty();
    }

    /**
     * Past the budget (attempts, or time: a zero time budget retries nothing) the batch takes the transient path: the
     * sink degrades, logged as persisting commit conflicts rather than an unreachable object store, then recovers.
     */
    @ParameterizedTest(name = "{0} conflict(s), budget {1} attempts / {2} ms")
    @CsvSource({"4, 3, 30000", "1, 20, 0"})
    void conflictsPastTheBudget_degrade_reportedAsCommitConflicts(int conflicts, int budgetAttempts, long budgetMs)
            throws Exception {
        channel.setCommitConflictBudget(budgetAttempts, Duration.ofMillis(budgetMs));
        channel.start();
        conflictsToInject.set(conflicts);

        WriteResult result = channel.submit(batch(0));

        assertThat(result.recordsWritten()).isEqualTo(PER_BATCH);
        assertThat(rows()).isEqualTo(PER_BATCH);
        assertThat(warnings()).anyMatch(w -> w.contains("DEGRADED") && w.contains("commit conflicts persisted"))
                .noneMatch(w -> w.contains("object store unreachable"));
        assertThat(conflictsCounted()).as("every lost race is still counted").isEqualTo(conflicts);
        assertThat(channel.getSinkState()).as("recovered").isEqualTo(DuckLakeWriteChannel.SinkState.HEALTHY);
    }

    static Stream<Error> errors() {
        return Stream.of(new AssertionError("boom"), new StackOverflowError("deep"), new LinkageError("link"));
    }

    /** M3: an {@link Error} from a maintenance task fails that task only; the drain keeps running tasks and batches. */
    @ParameterizedTest(name = "{0}")
    @MethodSource("errors")
    void aMaintenanceTaskThrowingAnError_failsItsFutureOnly_andTheDrainKeepsGoing(Error error) throws Exception {
        channel.start();
        DuckLakeWriteChannel.MaintenanceTask<Object> failing = channel.submitMaintenance("test: throws", c -> {
            throw error;
        });
        assertThatThrownBy(() -> failing.result().get(10, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class)
                .hasCause(error);

        DuckLakeWriteChannel.MaintenanceTask<Long> next = channel.submitMaintenance("test: next", c -> {
            try (PreparedStatement ps = c.prepareStatement("SELECT 41 + 1"); ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        });
        assertThat(next.result().get(10, TimeUnit.SECONDS)).isEqualTo(42L);
        assertThat(channel.submit(batch(0)).recordsWritten()).isEqualTo(PER_BATCH);
    }
}
