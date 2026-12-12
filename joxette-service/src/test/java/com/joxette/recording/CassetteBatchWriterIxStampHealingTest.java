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
import org.junit.jupiter.params.ParameterizedTest;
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

import static org.assertj.core.api.Assertions.assertThat;

/** A general table that lacks {@code ix_stamp} never loses records: the writer adds the column or omits it. */
class CassetteBatchWriterIxStampHealingTest {

    static final String TOPIC = "healing";
    static final TopicIndexPlan PLAN = TopicIndexPlan.build(TOPIC, List.of(), List.of(
            new IndexedFieldConfig("n", IdSource.VALUE, "$.n", IndexedFieldType.LONG)));

    Connection conn;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        try (Statement st = conn.createStatement()) {
            st.execute("""
                    CREATE TABLE lake.main.general_healing (
                        recorded_at TIMESTAMPTZ NOT NULL, kafka_offset BIGINT NOT NULL, kafka_partition INTEGER NOT NULL,
                        kafka_timestamp TIMESTAMPTZ NOT NULL, kafka_key BLOB, kafka_value BLOB, metadata VARIANT,
                        headers STRUCT(key VARCHAR, value VARCHAR)[], message_type VARCHAR)""");
        }
    }

    @AfterEach
    void tearDown() throws Exception {
        conn.close();
    }

    static List<ConsumerRecord<String, byte[]>> records(long offset) {
        return List.of(new ConsumerRecord<>(TOPIC, 0, offset, "k", "{\"n\":1}".getBytes(StandardCharsets.UTF_8)));
    }

    static List<String> nulls() {
        return new ArrayList<>(Collections.nCopies(1, (String) null));
    }

    void write(CassetteBatchWriter w, long offset) throws SQLException {
        w.writeBatch(records(offset), nulls(), List.of(IndexedMetadata.of(PLAN, Map.of(), Map.of("n", 1L), Map.of())),
                PLAN.schema());
    }

    boolean hasColumn() throws Exception {
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT count(*) FROM duckdb_columns() WHERE database_name='lake'"
                     + " AND table_name='general_healing' AND column_name='ix_stamp'")) {
            rs.next();
            return rs.getLong(1) == 1;
        }
    }

    /** {@code ix_stamp} (or NULL) of the rows by offset, as "offset:stamp". */
    List<String> stamps() throws Exception {
        List<String> out = new ArrayList<>();
        String col = hasColumn() ? "ix_stamp" : "NULL";
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT kafka_offset, " + col + " FROM lake.main.general_healing ORDER BY 1")) {
            while (rs.next()) out.add(rs.getLong(1) + ":" + rs.getString(2));
        }
        return out;
    }

    @ParameterizedTest(name = "first write at offset {0}")
    @ValueSource(longs = {0, 5})
    void tableWithoutTheColumn_getsItAdded_andRowsCarryTheStamp(long offset) throws Exception {
        try (CassetteBatchWriter w = new CassetteBatchWriter(TOPIC, conn)) {
            write(w, offset);
        }
        assertThat(hasColumn()).isTrue();
        assertThat(stamps()).containsExactly(offset + ":" + PLAN.stamp());
    }

    @ParameterizedTest(name = "indexed={0}")
    @ValueSource(booleans = {true, false})
    void columnCannotBeAdded_everyRowIsStoredWithoutIt(boolean indexed) throws Exception {
        try (CassetteBatchWriter w = new CassetteBatchWriter(TOPIC, conn)) {
            w.ddlRunner = sql -> { throw new SQLException("Catalog Error: simulated ALTER failure"); };
            for (long o = 0; o < 3; o++) {
                if (indexed) write(w, o);
                else w.writeBatch(records(o), nulls());
            }
        }
        assertThat(hasColumn()).isFalse();
        assertThat(stamps()).containsExactly("0:null", "1:null", "2:null");
    }

    @ParameterizedTest(name = "alter works again={0}")
    @ValueSource(booleans = {true, false})
    void columnDroppedUnderTheWriter_binderErrorRechecksOnce_andRetries(boolean alterWorks) throws Exception {
        try (CassetteBatchWriter w = new CassetteBatchWriter(TOPIC, conn)) {
            write(w, 0);
            try (Statement st = conn.createStatement()) {
                st.execute("ALTER TABLE lake.main.general_healing DROP COLUMN ix_stamp");
            }
            if (!alterWorks) w.ddlRunner = sql -> { throw new SQLException("Catalog Error: simulated ALTER failure"); };
            write(w, 1);
        }
        assertThat(hasColumn()).isEqualTo(alterWorks);
        // row 0's stamp went with the dropped column either way; row 1 is stored, with its stamp only once re-added
        assertThat(stamps()).containsExactly("0:null", "1:" + (alterWorks ? PLAN.stamp() : "null"));
    }
}
