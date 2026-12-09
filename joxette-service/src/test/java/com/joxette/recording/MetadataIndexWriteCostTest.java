package com.joxette.recording;

import com.joxette.db.SchemaManager;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.index.IndexedMetadata;
import com.joxette.index.TopicIndexPlan;
import com.joxette.management.IdSource;
import com.joxette.support.DuckDBTestSupport;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Spec 13 performance guard: run with -Djoxette.perf=true; prints write time (on a shallow stack) and size per member count. */
@EnabledIfSystemProperty(named = "joxette.perf", matches = "true")
class MetadataIndexWriteCostTest {

    @ParameterizedTest(name = "{0} members")
    @ValueSource(ints = {0, 3, 10})
    void tenBatchesOf10kRows(int members, @TempDir Path dir) throws Exception {
        List<IndexedFieldConfig> fields = new ArrayList<>();
        for (int i = 0; i < members; i++) fields.add(new IndexedFieldConfig("f" + i, IdSource.VALUE, "$.f" + i, IndexedFieldType.LONG));
        TopicIndexPlan plan = TopicIndexPlan.build("perf", List.of(), fields);
        try (Connection conn = DuckDBTestSupport.newDuckLakeConnection(dir)) {
            try (Statement st = conn.createStatement()) {
                st.execute("CALL lake.set_option('data_inlining_row_limit', 0)");
                st.execute(SchemaManager.generalCassetteDdl("lake", "general_perf", "VARIANT"));
            }
            long nanos = 0;
            try (CassetteBatchWriter writer = new CassetteBatchWriter("perf", conn)) {
                for (int b = 0; b < 10; b++) {
                    List<ConsumerRecord<String, byte[]>> records = new ArrayList<>();
                    List<String> types = new ArrayList<>();
                    List<IndexedMetadata> metadata = new ArrayList<>();
                    for (int r = 0; r < 10_000; r++) {
                        long offset = b * 10_000L + r;
                        records.add(new ConsumerRecord<>("perf", 0, offset, "k", ("{\"n\":" + r + "}").getBytes(StandardCharsets.UTF_8)));
                        types.add(null);
                        Map<String, Object> values = new LinkedHashMap<>();
                        for (int i = 0; i < members; i++) values.put("f" + i, offset + i);
                        metadata.add(members == 0 ? null : IndexedMetadata.of(plan, Map.of(), values, Map.of()));
                    }
                    nanos += onFreshThread(() -> {
                        long start = System.nanoTime();
                        writer.writeBatch(records, types, members == 0 ? null : metadata, members == 0 ? null : plan.schema());
                        return System.nanoTime() - start;
                    });
                }
            }
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT sum(file_size_bytes) FROM __ducklake_metadata_lake.ducklake_data_file")) {
                rs.next();
                System.out.printf("metadata index cost: %d members, %d ms for 100k rows, %d bytes%n",
                        members, nanos / 1_000_000, rs.getLong(1));
            }
        }
    }

    /**
     * Runs {@code timed} on a new virtual thread, like the write channel's drain VT: the indexed statement's prepare cost
     * grows with the caller's stack depth (see MetadataColumn), so timing it under JUnit's deep stack overstates it ~2x.
     */
    static long onFreshThread(java.util.concurrent.Callable<Long> timed) throws Exception {
        long[] out = new long[1];
        Exception[] failure = new Exception[1];
        Thread t = Thread.ofVirtual().start(() -> {
            try {
                out[0] = timed.call();
            } catch (Exception e) {
                failure[0] = e;
            }
        });
        t.join();
        if (failure[0] != null) throw failure[0];
        return out[0];
    }
}
