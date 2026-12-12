package com.joxette.recording;

import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.index.IndexedMetadata;
import com.joxette.index.TopicIndexPlan;
import com.joxette.management.IdSource;
import com.joxette.support.DuckDBTestSupport;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/** When a failed indexed INSERT is retried with NULL metadata, and when the error propagates with the metadata. */
class CassetteBatchWriterMetadataFallbackTest {

    static final String TOPIC = "fallback";
    static final TopicIndexPlan PLAN = TopicIndexPlan.build(TOPIC, List.of(), List.of(
            new IndexedFieldConfig("n", IdSource.VALUE, "$.n", IndexedFieldType.LONG)));

    Connection conn;
    final AtomicInteger executions = new AtomicInteger();

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        try (Statement st = conn.createStatement()) {
            st.execute("""
                    CREATE TABLE lake.main.general_fallback (
                        recorded_at TIMESTAMPTZ NOT NULL, kafka_offset BIGINT NOT NULL, kafka_partition INTEGER NOT NULL,
                        kafka_timestamp TIMESTAMPTZ NOT NULL, kafka_key VARCHAR, kafka_value BLOB, metadata VARIANT, ix_stamp VARCHAR,
                        headers STRUCT(key VARCHAR, value VARCHAR)[], message_type VARCHAR,
                        CHECK (kafka_key != 'POISON'))""");
        }
    }

    @AfterEach
    void tearDown() throws Exception {
        conn.close();
    }

    /** A writer whose first {@code failures} executions throw {@code failure} instead of running. */
    CassetteBatchWriter writer(int failures, String failure) throws SQLException {
        return new CassetteBatchWriter(TOPIC, conn, ps -> {
            if (executions.incrementAndGet() <= failures) throw new SQLException(failure);
            ps.executeUpdate();
        });
    }

    static List<ConsumerRecord<String, byte[]>> records(String key) {
        return List.of(new ConsumerRecord<>(TOPIC, 0, 0, key, "{\"n\":1}".getBytes(StandardCharsets.UTF_8)));
    }

    static List<String> nulls(int n) {
        return new ArrayList<>(Collections.nCopies(n, (String) null));
    }

    static IndexedMetadata md() {
        return IndexedMetadata.of(PLAN, Map.of(), Map.of("n", 1L), Map.of());
    }

    long rows(String where) throws Exception {
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT count(*) FROM lake.main.general_fallback WHERE " + where)) {
            rs.next();
            return rs.getLong(1);
        }
    }

    /** Transient or unknown (treated as transient): no NULL retry; the channel's next attempt stores the metadata. */
    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {
            "TransactionContext Error: Failed to commit: write-write conflict on table general_fallback",
            "IO Error: connection reset",
            "Out of Memory Error: could not allocate block"})
    void transientError_propagatesWithoutANullRetry_andTheNextAttemptStoresMetadata(String message) throws Exception {
        try (CassetteBatchWriter writer = writer(1, message)) {
            SQLException e = catchThrowableOfType(SQLException.class,
                    () -> writer.writeBatch(records("k"), nulls(1), List.of(md()), PLAN.schema()));
            assertThat(e.getMessage()).isEqualTo(message);
            assertThat(e.getSuppressed()).isEmpty();
            assertThat(executions.get()).isEqualTo(1);
            assertThat(rows("true")).isZero();

            IndexRowCounts counts = writer.writeBatch(records("k"), nulls(1), List.of(md()), PLAN.schema());

            assertThat(counts.indexed()).isEqualTo(1);
            assertThat(rows("metadata IS NOT NULL")).isEqualTo(1);
        }
    }

    @Test
    void castError_isRetriedOnceWithNullMetadata_andCountedNone() throws Exception {
        IndexedMetadata broken = new IndexedMetadata(PLAN.stamp(), Map.of(), Map.of(), Map.of(), Map.of(), "{not json");
        try (CassetteBatchWriter writer = writer(0, null)) {
            IndexRowCounts counts = writer.writeBatch(records("k"), nulls(1), List.of(broken), PLAN.schema());

            assertThat(executions.get()).isEqualTo(2);
            assertThat(counts.none()).isEqualTo(1);
            assertThat(rows("metadata IS NULL")).isEqualTo(1);
        }
    }

    /** A constraint (or catalog) error is not one metadata can cause: thrown at once, no second attempt. */
    @Test
    void constraintError_isThrownWithoutANullRetry() throws Exception {
        try (CassetteBatchWriter writer = writer(0, null)) {
            SQLException e = catchThrowableOfType(SQLException.class,
                    () -> writer.writeBatch(records("POISON"), nulls(1), List.of(md()), PLAN.schema()));

            assertThat(e.getMessage()).startsWith("Constraint Error");
            assertThat(e.getSuppressed()).isEmpty();
            assertThat(executions.get()).isEqualTo(1);
        }
    }

    enum IxCase { INDEXED, SKIPPED_FIELDS, INDEX_OFF, NULL_METADATA_RETRY }

    /** ix_stamp is the stored metadata's stamp, NULL unless metadata is stored with nothing skipped. */
    @ParameterizedTest(name = "{0}")
    @EnumSource(IxCase.class)
    void ixStamp_followsTheStoredMetadata(IxCase c) throws Exception {
        IndexedMetadata skipped = IndexedMetadata.of(PLAN, Map.of(), Map.of(),
                Map.of("n", com.joxette.index.FieldIssue.INVALID));
        IndexedMetadata broken = new IndexedMetadata(PLAN.stamp(), Map.of(), Map.of(), Map.of(), Map.of(), "{not json");
        try (CassetteBatchWriter writer = writer(0, null)) {
            switch (c) {
                case INDEXED -> writer.writeBatch(records("k"), nulls(1), List.of(md()), PLAN.schema());
                case SKIPPED_FIELDS -> writer.writeBatch(records("k"), nulls(1), List.of(skipped), PLAN.schema());
                case INDEX_OFF -> writer.writeBatch(records("k"), nulls(1));
                case NULL_METADATA_RETRY -> writer.writeBatch(records("k"), nulls(1), List.of(broken), PLAN.schema());
            }
        }
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT ix_stamp, metadata IS NULL FROM lake.main.general_fallback")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(1)).isEqualTo(c == IxCase.INDEXED ? PLAN.stamp() : null);
            assertThat(rs.getBoolean(2)).isEqualTo(c == IxCase.INDEX_OFF || c == IxCase.NULL_METADATA_RETRY);
        }
    }

    @ParameterizedTest(name = "ixStampOf {0}")
    @EnumSource(IxCase.class)
    void ixStampOf_unit(IxCase c) {
        IndexedMetadata skipped = IndexedMetadata.of(PLAN, Map.of(), Map.of(),
                Map.of("n", com.joxette.index.FieldIssue.INVALID));
        IndexedMetadata in = switch (c) {
            case INDEXED -> md();
            case SKIPPED_FIELDS -> skipped;
            default -> null;
        };
        assertThat(CassetteBatchWriter.ixStampOf(in)).isEqualTo(c == IxCase.INDEXED ? PLAN.stamp() : null);
    }
}
