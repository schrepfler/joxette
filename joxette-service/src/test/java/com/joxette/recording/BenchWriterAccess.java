package com.joxette.recording;

import com.joxette.index.IndexedMetadata;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.function.Function;

/**
 * Test-side access for the index read-cost benchmark ({@code com.joxette.bench.lake}) to {@link CassetteBatchWriter}'s
 * package-private seams: one extra VARCHAR column in the same INSERT ({@link CassetteBatchWriter.ExtraColumn}), and the
 * execution of that INSERT ({@link CassetteBatchWriter.Execution}), so more statements can run in its transaction.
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
     * Function)}, plus: with {@code extraColumn} non-null, that VARCHAR column in the same INSERT, bound per row to
     * {@code extraValue} of the metadata the row is stored with (null = NULL metadata); and its INSERT run through
     * {@code around}.
     */
    public static CassetteBatchWriter generalWriter(String topic, Connection conn,
                                                    Function<ConsumerRecord<String, byte[]>, Instant> recordedAt,
                                                    String extraColumn, Function<IndexedMetadata, String> extraValue,
                                                    AroundInsert around) throws SQLException {
        CassetteBatchWriter.ExtraColumn extra = extraColumn == null ? null
                : new CassetteBatchWriter.ExtraColumn(extraColumn, extraValue);
        CassetteBatchWriter.Execution execution = ps -> around.run(ps.getConnection(), ps::executeUpdate);
        return new CassetteBatchWriter(topic, conn, execution, recordedAt, extra);
    }
}
