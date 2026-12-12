package com.joxette.bench.lake;

import com.joxette.db.SchemaManager;
import com.joxette.index.IndexedMetadata;
import com.joxette.recording.BenchWriterAccess;
import com.joxette.recording.CassetteBatchWriter;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * L2's write path (spec 6.1): the general cassette table gets a flat {@code ix_stamp VARCHAR} column, filled in the same
 * INSERT as the row by the production {@link CassetteBatchWriter} through its extra-column seam
 * ({@link BenchWriterAccess}): the statement is the production one with one more bound column, so batches, snapshots and
 * file boundaries are L1's. The value is the stamp of the metadata the row is stored with when nothing is skipped, else
 * NULL (also when the row's metadata is NULL, including the writer's NULL-metadata retry).
 */
public final class IxStampWriter {

    public static final String COLUMN = "ix_stamp";

    private static final Pattern METADATA_COLUMN = Pattern.compile("(?m)^(\\s*)metadata(\\s+)VARIANT,$");

    private IxStampWriter() {}

    /** {@link SchemaManager#generalCassetteDdl} (VARIANT metadata) with {@code ix_stamp VARCHAR} after {@code metadata}. */
    public static String ddl(String table) {
        String ddl = SchemaManager.generalCassetteDdl("lake", table, "VARIANT");
        if (ddl.contains(COLUMN)) return ddl; // production's DDL carries ix_stamp itself since the schema task
        Matcher m = METADATA_COLUMN.matcher(ddl);
        if (!m.find()) throw new IllegalStateException("no metadata VARIANT column in the general DDL:\n" + ddl);
        String out = m.replaceFirst("$0\n$1" + COLUMN + "$2VARCHAR,");
        if (METADATA_COLUMN.matcher(out).results().count() != 1) {
            throw new IllegalStateException("more than one metadata column in the general DDL:\n" + ddl);
        }
        return out;
    }

    /** The row's {@code ix_stamp}: the stamp when metadata is stored and nothing in it is skipped, else NULL. */
    public static String stampOf(IndexedMetadata stored) {
        return stored != null && stored.issues().isEmpty() ? stored.stamp() : null;
    }

    /** The production general writer for {@code topic}, with {@code ix_stamp} in its INSERT. */
    public static CassetteBatchWriter writer(String topic, Connection conn,
                                             Function<ConsumerRecord<String, byte[]>, Instant> recordedAt)
            throws SQLException {
        return BenchWriterAccess.generalWriter(topic, conn, recordedAt, COLUMN, IxStampWriter::stampOf,
                BenchWriterAccess.PLAIN);
    }
}
