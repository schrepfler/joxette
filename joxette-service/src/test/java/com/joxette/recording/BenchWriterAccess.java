package com.joxette.recording;

import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.function.Function;

/**
 * Test-side access for the index read-cost benchmark ({@code com.joxette.bench.lake}) to {@link CassetteBatchWriter}'s
 * package-private seams: the
 * execution of the writer's INSERT ({@link CassetteBatchWriter.Execution}), so more statements can run in its transaction.
 */
public final class BenchWriterAccess {

    private BenchWriterAccess() {}

    /** Runs the writer's prepared INSERT ({@code insert}) on the writer's own connection ({@code writerConn}). */
    @FunctionalInterface
    public interface AroundInsert {
        void run(Connection writerConn, Insert insert) throws SQLException;
    }

    /** The writer's INSERT; returns the update count. */
    @FunctionalInterface
    public interface Insert {
        int execute() throws SQLException;
    }

    /** The production INSERT, executed as production does. */
    public static final AroundInsert PLAIN = (c, insert) -> insert.execute();

    /**
     * A general cassette writer for {@code topic}, as {@link CassetteBatchWriter#CassetteBatchWriter(String, Connection,
     * Function)}, plus its INSERT run through {@code around}.
     */
    public static CassetteBatchWriter generalWriter(String topic, Connection conn,
                                                    Function<ConsumerRecord<String, byte[]>, Instant> recordedAt,
                                                    AroundInsert around) throws SQLException {
        CassetteBatchWriter.Execution execution = ps -> around.run(ps.getConnection(), ps::executeUpdate);
        return new CassetteBatchWriter(topic, conn, execution, recordedAt);
    }
}
