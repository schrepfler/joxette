package com.joxette.recording;

import com.joxette.config.JoxetteProperties;
import com.joxette.db.SchemaManager;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.index.IndexedMetadata;
import com.joxette.index.MessageIndexer;
import com.joxette.index.ParsedValue;
import com.joxette.index.TopicIndexPlan;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.IdSource;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.EntityRoute;
import com.joxette.replay.KafkaMessage;
import com.joxette.support.DuckDBTestSupport;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Real DuckLake (file catalog, inlining off): metadata round-trips as typed objects with per-member stats (spec 13). */
class IndexedCassetteWriteTest {

    static final TopicIndexPlan PLAN = TopicIndexPlan.build("feed",
            List.of(new TopicIndexPlan.EntityRule("fixture", List.of(new MatcherConfig(7, 0, null, IdSource.VALUE, "$.fixtureId")))),
            List.of(new IndexedFieldConfig("status", IdSource.VALUE, "$.status", IndexedFieldType.STRING),
                    new IndexedFieldConfig("sportId", IdSource.VALUE, "$.sportId", IndexedFieldType.LONG)));
    static final String[] VALUES = {
            "{\"fixtureId\":\"f1\",\"status\":\"LIVE\",\"sportId\":10}",
            "{\"fixtureId\":\"f2\",\"status\":\"OPEN\",\"sportId\":\"05\"}",
            "{\"fixtureId\":\"f3\",\"status\":{\"x\":1},\"sportId\":30}"};

    @TempDir Path dir;
    Connection conn;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newDuckLakeConnection(dir);
        try (Statement st = conn.createStatement()) {
            st.execute("CALL lake.set_option('data_inlining_row_limit', 0)");
            st.execute(SchemaManager.generalCassetteDdl("lake", "general_feed", "VARIANT"));
            st.execute(SchemaManager.entityCassetteDdl("lake", "entity_fixture", "VARIANT"));
            st.execute(SchemaManager.generalCassetteDdl("lake", "general_legacy", "JSON"));
        }
    }

    @AfterEach
    void tearDown() throws Exception {
        conn.close();
    }

    record Batch(List<ConsumerRecord<String, byte[]>> records, List<IndexedMetadata> metadata,
                 List<WriteBatch.EntityWriteItem> items) {}

    static Batch batch(String topic, long firstOffset) {
        MessageIndexer indexer = new MessageIndexer(new EntityIdExtractor());
        List<ConsumerRecord<String, byte[]>> records = new ArrayList<>();
        List<IndexedMetadata> metadata = new ArrayList<>();
        List<WriteBatch.EntityWriteItem> items = new ArrayList<>();
        for (int i = 0; i < VALUES.length; i++) {
            byte[] value = VALUES[i].getBytes(StandardCharsets.UTF_8);
            KafkaMessage m = new KafkaMessage(topic, 0, firstOffset + i, 0, "k", value, List.of());
            MessageIndexer.Evaluation ev = indexer.evaluate(m, new ParsedValue(value), PLAN,
                    JoxetteProperties.Index.ConflictCheck.ALL, 64, true, null);
            records.add(new ConsumerRecord<>(topic, 0, firstOffset + i, "k", value));
            metadata.add(ev.metadata());
            String id = ev.winners().get("fixture").id();
            items.add(new WriteBatch.EntityWriteItem(List.of(new EntityRoute("fixture", id, 0, null, topic)), m, ev.metadata()));
        }
        return new Batch(records, metadata, items);
    }

    static List<String> types(int n) {
        List<String> t = new ArrayList<>();
        for (int i = 0; i < n; i++) t.add(null);
        return t;
    }

    void write(String topic, String table, long firstOffset) throws Exception {
        Batch b = batch(topic, firstOffset);
        try (CassetteBatchWriter general = new CassetteBatchWriter(topic, conn);
             EntityCassetteBatchWriter entity = new EntityCassetteBatchWriter(conn)) {
            general.writeBatch(b.records(), types(b.records().size()), b.metadata(), PLAN.schema());
            if (table.equals("general_feed")) entity.writeBatch(b.items(), PLAN.schema());
        }
    }

    @Test
    void metadata_roundTripsAsTypedObjects() throws Exception {
        write("feed", "general_feed", 0);
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT variant_typeof(metadata) AS t, CAST(metadata.entities.fixture AS VARCHAR) AS f,"
                     + " CAST(metadata.fields.\"sportId\" AS BIGINT) AS n, CAST(metadata.stamp AS VARCHAR) AS s,"
                     + " CAST(metadata.skipped AS VARCHAR[]) AS k FROM lake.main.general_feed ORDER BY kafka_offset")) {
            List<String> skipped = new ArrayList<>();
            List<Long> sports = new ArrayList<>();
            while (rs.next()) {
                assertThat(rs.getString("t")).startsWith("OBJECT");
                assertThat(rs.getString("s")).isEqualTo(PLAN.stamp());
                sports.add(rs.getLong("n"));
                java.sql.Array k = rs.getArray("k");
                skipped.add(k == null ? "-" : String.join(",", java.util.Arrays.stream((Object[]) k.getArray()).map(String::valueOf).toList()));
            }
            assertThat(sports).containsExactly(10L, 5L, 30L);
            assertThat(skipped).containsExactly("-", "sportId", "status");
        }
    }

    @ParameterizedTest(name = "{0}.{1}: {2} {3}..{4}")
    @CsvSource({
            "general_feed,   \"entities\".\"fixture\", varchar, f1, f3",
            "general_feed,   \"matched\".\"fixture\",  int64,   7,  7",
            "entity_fixture, \"matched\".\"fixture\",  int64,   7,  7",
            "general_feed,   \"fields\".\"sportId\",   int64,   5,  30",
            "general_feed,   \"fields\".\"status\",    varchar, LIVE, OPEN",
            "entity_fixture, \"fields\".\"sportId\",   int64,   5,  30"})
    void everyDeclaredMember_hasStats_evenWithACoercedValue(String table, String path, String type, String min, String max)
            throws Exception {
        write("feed", "general_feed", 0);
        assertThat(stats(table, path)).containsExactly(type, min, max);
    }

    @Test
    void stats_surviveMergingFiles() throws Exception {
        write("feed", "general_feed", 0);
        write("feed", "general_feed", 10);
        try (Statement st = conn.createStatement()) {
            st.execute("CALL ducklake_merge_adjacent_files('lake', 'general_feed')");
        }
        assertThat(stats("general_feed", "\"fields\".\"sportId\"")).containsExactly("int64", "5", "30");
    }

    /** A table created as JSON by an earlier probe fallback stores the same JSON text, bound as {@code ?::JSON}. */
    @Test
    void aJsonTable_storesTheMetadataJsonText() throws Exception {
        write("legacy", "general_legacy", 0);
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT json_extract_string(metadata, '$.entities.fixture'),"
                     + " json_extract(metadata, '$.fields.sportId')::BIGINT FROM lake.main.general_legacy ORDER BY kafka_offset")) {
            List<String> rows = new ArrayList<>();
            while (rs.next()) rows.add(rs.getString(1) + ":" + rs.getLong(2));
            assertThat(rows).containsExactly("f1:10", "f2:5", "f3:30");
        }
    }

    List<String> stats(String table, String path) throws Exception {
        try (PreparedStatement ps = conn.prepareStatement("SELECT s.shredded_type, min(s.min_value), max(s.max_value)"
                + " FROM __ducklake_metadata_lake.ducklake_file_variant_stats s"
                + " JOIN __ducklake_metadata_lake.ducklake_data_file df ON df.data_file_id = s.data_file_id"
                + " JOIN __ducklake_metadata_lake.ducklake_table t ON t.table_id = df.table_id"
                + " WHERE t.table_name = ? AND t.end_snapshot IS NULL AND df.end_snapshot IS NULL AND s.variant_path = ?"
                + " GROUP BY s.shredded_type")) {
            ps.setString(1, table);
            ps.setString(2, path);
            try (ResultSet rs = ps.executeQuery()) {
                List<String> out = new ArrayList<>();
                while (rs.next()) out.addAll(List.of(rs.getString(1), rs.getString(2), rs.getString(3)));
                return out;
            }
        }
    }
}
