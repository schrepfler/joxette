package com.joxette.recording;

import com.joxette.config.JoxetteProperties;
import com.joxette.index.FieldIssue;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.index.IndexedMetadata;
import com.joxette.index.TopicIndexPlan;
import com.joxette.management.IdSource;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.replay.EntityRoute;
import com.joxette.replay.KafkaMessage;
import com.joxette.support.DuckDBTestSupport;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code joxette.index.rows} is counted where rows are written: per successfully written, non-quarantined (sub-)batch,
 * with rows whose metadata could not be stored counted as {@code none}; with the index off nothing index-related exists.
 */
class DuckLakeWriteChannelIndexRowsTest {

    static final String TOPIC = "idx.rows";
    static final String TABLE = "idx_rows";
    static final TopicIndexPlan PLAN = TopicIndexPlan.build(TOPIC, List.of(), List.of(
            new IndexedFieldConfig("n", IdSource.VALUE, "$.n", IndexedFieldType.LONG)));

    Connection duckDB;
    DuckLakeWriteChannel channel;
    CassetteRecordingBus bus;
    SimpleMeterRegistry registry;

    void start(boolean indexEnabled, int quarantineAfter, String metadataType) throws Exception {
        duckDB = DuckDBTestSupport.newConnection();
        try (Statement st = duckDB.createStatement()) {
            st.execute("""
                    CREATE TABLE lake.main.general_%s (
                        recorded_at TIMESTAMPTZ NOT NULL, kafka_offset BIGINT NOT NULL, kafka_partition INTEGER NOT NULL,
                        kafka_timestamp TIMESTAMPTZ NOT NULL, kafka_key VARCHAR, kafka_value BLOB, metadata %s, ix_stamp VARCHAR,
                        headers STRUCT(key VARCHAR, value VARCHAR)[], message_type VARCHAR,
                        CHECK (kafka_key != 'POISON'))""".formatted(TABLE, metadataType));
            st.execute("""
                    CREATE TABLE lake.main.entity_thing (
                        recorded_at TIMESTAMPTZ NOT NULL, entity_id VARCHAR NOT NULL, bucket INTEGER NOT NULL,
                        message_type VARCHAR, topic VARCHAR NOT NULL, kafka_offset BIGINT NOT NULL,
                        kafka_partition INTEGER NOT NULL, kafka_timestamp TIMESTAMPTZ NOT NULL, kafka_key VARCHAR,
                        kafka_value BLOB, metadata %s, headers STRUCT(key VARCHAR, value VARCHAR)[])""".formatted(metadataType));
        }
        JoxetteProperties props = new JoxetteProperties();
        props.getIndex().setEnabled(indexEnabled);
        props.getThreading().setQuarantineAfterAttempts(quarantineAfter);
        registry = new SimpleMeterRegistry();
        bus = new CassetteRecordingBus(props);
        channel = new DuckLakeWriteChannel(duckDB, props, bus, new JoxetteMetrics(registry));
        channel.start();
    }

    @AfterEach
    void tearDown() throws Exception {
        if (channel != null) channel.stop();
        if (duckDB != null && !duckDB.isClosed()) duckDB.close();
    }

    static ConsumerRecord<String, byte[]> rec(int partition, long offset, String key) {
        return new ConsumerRecord<>(TOPIC, partition, offset, key, ("{\"n\":" + offset + "}").getBytes(StandardCharsets.UTF_8));
    }

    static IndexedMetadata indexed(long n) {
        return IndexedMetadata.of(PLAN, Map.of(), Map.of("n", n), Map.of());
    }

    static IndexedMetadata partial() {
        return IndexedMetadata.of(PLAN, Map.of(), Map.of(), Map.of("n", FieldIssue.INVALID));
    }

    /** General rows [indexed, partial, null] on partition 0; one entity route per record with the same metadata. */
    static WriteBatch mixedOutcomes(boolean withIndex) {
        List<ConsumerRecord<String, byte[]>> records = List.of(rec(0, 0, "a"), rec(0, 1, "b"), rec(0, 2, null));
        records.get(1).headers().add("h", "v".getBytes(StandardCharsets.UTF_8));   // VALUES rows of mixed header shapes
        List<IndexedMetadata> metadata = withIndex ? java.util.Arrays.asList(indexed(0), partial(), null) : null;
        List<WriteBatch.EntityWriteItem> items = new ArrayList<>();
        for (int i = 0; i < records.size(); i++) {
            ConsumerRecord<String, byte[]> r = records.get(i);
            KafkaMessage m = new KafkaMessage(TOPIC, r.partition(), r.offset(), 0, r.key(), r.value(),
                    i == 1 ? List.of(new KafkaMessage.Header("h", "v".getBytes(StandardCharsets.UTF_8))) : List.of());
            items.add(new WriteBatch.EntityWriteItem(List.of(new EntityRoute("thing", "t" + i, 0, null, TOPIC)), m,
                    metadata == null ? null : metadata.get(i)));
        }
        return WriteBatch.of(TOPIC, records, records, nulls(3), items, metadata, withIndex ? PLAN : null);
    }

    static List<String> nulls(int n) {
        return new ArrayList<>(Collections.nCopies(n, (String) null));
    }

    double rows(String outcome) {
        Counter c = registry.find("joxette.index.rows").tag("topic", TOPIC).tag("outcome", outcome).counter();
        return c == null ? 0 : c.count();
    }

    long nonNullMetadata(String table) throws Exception {
        try (Statement st = duckDB.createStatement();
             ResultSet rs = st.executeQuery("SELECT count(*) FROM lake.main." + table + " WHERE metadata IS NOT NULL")) {
            rs.next();
            return rs.getLong(1);
        }
    }

    @ParameterizedTest(name = "metadata {0}: {1} indexed, {2} partial, {3} none, {4} stored per table")
    @CsvSource({
            "VARIANT, 2, 2, 2, 2",
            "JSON,    0, 0, 6, 0",   // spec 9: only a VARIANT column gets the index
            "VARCHAR, 0, 0, 6, 0"})
    void rowsAreCountedByWhatWasStored(String metadataType, double indexed, double partial, double none, long stored)
            throws Exception {
        start(true, 3, metadataType);
        WriteResult result = channel.submit(mixedOutcomes(true));

        assertThat(result.recordsWritten()).isEqualTo(6);
        assertThat(rows("indexed")).isEqualTo(indexed);
        assertThat(rows("partial")).isEqualTo(partial);
        assertThat(rows("none")).isEqualTo(none);
        assertThat(nonNullMetadata("general_" + TABLE)).isEqualTo(stored);
        assertThat(nonNullMetadata("entity_thing")).isEqualTo(stored);
    }

    @Test
    void variantColumn_storesTypedObjects() throws Exception {
        start(true, 3, "VARIANT");
        channel.submit(mixedOutcomes(true));
        try (Statement st = duckDB.createStatement();
             ResultSet rs = st.executeQuery("SELECT variant_typeof(metadata), CAST(metadata.fields.n AS BIGINT)"
                     + " FROM lake.main.general_" + TABLE + " WHERE kafka_offset = 0")) {
            rs.next();
            assertThat(rs.getString(1)).startsWith("OBJECT");
            assertThat(rs.getLong(2)).isZero();
        }
    }

    @ParameterizedTest(name = "batch carries an index plan: {0}")
    @ValueSource(booleans = {false, true})
    void indexOff_writesNullMetadata_andRegistersNoIndexMeters(boolean planAttached) throws Exception {
        start(false, 3, "VARIANT");
        WriteResult result = channel.submit(mixedOutcomes(planAttached));

        assertThat(result.recordsWritten()).isEqualTo(6);
        assertThat(nonNullMetadata("general_" + TABLE)).isZero();
        assertThat(nonNullMetadata("entity_thing")).isZero();
        assertThat(registry.find("joxette.index.rows").meters()).isEmpty();
        assertThat(registry.find("joxette.index.build").meters()).isEmpty();
        assertThat(registry.find("joxette.index.field.issues").meters()).isEmpty();
    }

    /** A cast error on one row's metadata must not fail the batch: its statement's rows are stored with NULL. */
    @Test
    void metadataThatCannotBeCast_isStoredNull_andCountedNone() throws Exception {
        start(true, 3, "VARIANT");
        IndexedMetadata broken = new IndexedMetadata(PLAN.stamp(), Map.of(), Map.of(), Map.of(), Map.of(), "{not json");
        List<ConsumerRecord<String, byte[]>> records = List.of(rec(0, 0, "a"), rec(0, 1, "b"));
        KafkaMessage m = new KafkaMessage(TOPIC, 0, 1, 0, "b", records.get(1).value(), List.of());
        List<WriteBatch.EntityWriteItem> items = List.of(new WriteBatch.EntityWriteItem(
                List.of(new EntityRoute("thing", "t1", 0, null, TOPIC)), m, broken));
        WriteBatch batch = WriteBatch.of(TOPIC, records, records, nulls(2), items,
                List.of(indexed(0), broken), PLAN);

        WriteResult result = channel.submit(batch);

        assertThat(result.quarantined()).isFalse();
        assertThat(result.recordsWritten()).isEqualTo(3);
        assertThat(rows("none")).isEqualTo(3);
        assertThat(rows("indexed")).isZero();
        assertThat(nonNullMetadata("general_" + TABLE)).isZero();
        assertThat(nonNullMetadata("entity_thing")).isZero();
    }

    /** The live stream never claims a row is indexed when the stored row is not: bus metadata == stored metadata. */
    @ParameterizedTest(name = "metadata column {0}: {1} general / {1} entity rows carry metadata on the bus")
    @CsvSource({"VARIANT, 2", "JSON, 0", "VARCHAR, 0"})
    void busCarriesMetadata_onlyForRowsStoredNonNull(String metadataType, int carried) throws Exception {
        start(true, 3, metadataType);
        var topicSub = bus.subscribeTopic(TOPIC);
        var typeSub = bus.subscribeEntityType("thing", 1);

        channel.submit(mixedOutcomes(true));

        org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(5)).untilAsserted(() -> {
            assertThat(topicSub.queue()).hasSize(3);
            assertThat(typeSub.queue()).hasSize(3);
        });
        assertThat(topicSub.queue().stream().filter(r -> r.indexMetadata() != null).count()).isEqualTo(carried);
        assertThat(typeSub.queue().stream().filter(r -> r.indexMetadata() != null).count()).isEqualTo(carried);
        assertThat(nonNullMetadata("general_" + TABLE)).isEqualTo(carried);
    }

    @Test
    void busCarriesNoMetadata_whenTheStatementFellBackToNull() throws Exception {
        start(true, 3, "VARIANT");
        var topicSub = bus.subscribeTopic(TOPIC);
        var typeSub = bus.subscribeEntityType("thing", 1);
        IndexedMetadata broken = new IndexedMetadata(PLAN.stamp(), Map.of(), Map.of(), Map.of(), Map.of(), "{not json");
        List<ConsumerRecord<String, byte[]>> records = List.of(rec(0, 0, "a"));
        KafkaMessage m = new KafkaMessage(TOPIC, 0, 0, 0, "a", records.get(0).value(), List.of());
        channel.submit(WriteBatch.of(TOPIC, records, records, nulls(1), List.of(new WriteBatch.EntityWriteItem(
                List.of(new EntityRoute("thing", "t0", 0, null, TOPIC)), m, broken)), List.of(broken), PLAN));

        org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(5)).untilAsserted(() -> {
            assertThat(topicSub.queue()).hasSize(1);
            assertThat(typeSub.queue()).hasSize(1);
        });
        assertThat(topicSub.queue().peek().indexMetadata()).isNull();
        assertThat(typeSub.queue().peek().indexMetadata()).isNull();
    }

    /** Split by partition: the healthy partition's rows are counted, the quarantined partition's are not. */
    @Test
    void partialQuarantine_countsOnlyTheWrittenPartition() throws Exception {
        start(true, 1, "VARIANT");
        List<ConsumerRecord<String, byte[]>> records = List.of(
                rec(0, 0, "POISON"), rec(1, 0, "h0"), rec(1, 1, "h1"), rec(1, 2, "h2"));
        WriteBatch batch = WriteBatch.of(TOPIC, records, records, nulls(4), List.of(),
                List.of(indexed(0), indexed(0), indexed(1), partial()), PLAN);

        WriteResult result = channel.submit(batch);

        assertThat(result.recordsWritten()).isEqualTo(3);
        assertThat(rows("indexed")).isEqualTo(2);
        assertThat(rows("partial")).isEqualTo(1);
        assertThat(rows("none")).isZero();
    }

    @Test
    void wholeBatchQuarantined_countsNothing() throws Exception {
        start(true, 1, "VARIANT");
        List<ConsumerRecord<String, byte[]>> records = List.of(rec(0, 0, "POISON"));
        WriteResult result = channel.submit(WriteBatch.of(TOPIC, records, records, nulls(1), List.of(),
                List.of(indexed(0)), PLAN));

        assertThat(result.quarantined()).isTrue();
        assertThat(registry.find("joxette.index.rows").meters()).isEmpty();
    }

    /** The indexed statement (SELECT … FROM VALUES) stores timestamps exactly as the unindexed one (direct VALUES). */
    @Test
    void indexedAndUnindexedStatements_storeTheSameTimestamps() throws Exception {
        start(true, 3, "VARIANT");
        long ts = 1_700_000_000_123L;
        for (boolean indexed : new boolean[]{true, false}) {
            long offset = indexed ? 0 : 1;
            ConsumerRecord<String, byte[]> r = new ConsumerRecord<>(TOPIC, 0, offset, ts,
                    org.apache.kafka.common.record.TimestampType.CREATE_TIME, -1, -1, "k", new byte[]{1},
                    new org.apache.kafka.common.header.internals.RecordHeaders(), java.util.Optional.empty());
            KafkaMessage m = new KafkaMessage(TOPIC, 0, offset, ts, "k", new byte[]{1}, List.of());
            List<WriteBatch.EntityWriteItem> items = List.of(new WriteBatch.EntityWriteItem(
                    List.of(new EntityRoute("thing", "t", 0, null, TOPIC)), m, indexed ? indexed(1) : null));
            channel.submit(WriteBatch.of(TOPIC, List.of(r), List.of(r), nulls(1), items,
                    indexed ? List.of(indexed(1)) : null, indexed ? PLAN : null));
        }
        long now = System.currentTimeMillis();
        for (String table : List.of("general_" + TABLE, "entity_thing")) {
            try (Statement st = duckDB.createStatement();
                 ResultSet rs = st.executeQuery("SELECT kafka_offset, epoch_ms(kafka_timestamp), epoch_ms(recorded_at),"
                         + " metadata IS NOT NULL, kafka_key, kafka_value FROM lake.main." + table + " ORDER BY kafka_offset")) {
                for (long offset = 0; offset < 2; offset++) {
                    assertThat(rs.next()).isTrue();
                    assertThat(rs.getLong(1)).isEqualTo(offset);
                    assertThat(rs.getLong(2)).as(table + " kafka_timestamp").isEqualTo(ts);
                    assertThat(rs.getLong(3)).as(table + " recorded_at").isBetween(now - 60_000, now);
                    assertThat(rs.getBoolean(4)).isEqualTo(offset == 0);
                    assertThat(rs.getString(5)).isEqualTo("k");
                    assertThat(rs.getBytes(6)).containsExactly(1);
                }
            }
        }
    }
}
