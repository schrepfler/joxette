package com.joxette.streams;

import com.joxette.config.JoxetteProperties;
import com.joxette.db.SchemaManager;
import com.joxette.index.FieldExtractor;
import com.joxette.index.FieldValue;
import com.joxette.index.IndexConfigRepository;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.index.ParsedValue;
import com.joxette.index.StampRegistry;
import com.joxette.index.TopicIndexPlan;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.IdSource;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.recording.EntityCassetteBatchWriter;
import com.joxette.recording.WriteBatch;
import com.joxette.replay.CursorSigningKeyTestExtension;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.EntityRecord;
import com.joxette.replay.EntityReplayService;
import com.joxette.replay.HeadersHelper;
import com.joxette.replay.KafkaMessage;
import com.joxette.replay.MessageRouter;
import com.joxette.replay.RouteDecision;
import com.joxette.streams.StreamSequenceLoader.LoadOptions;
import com.joxette.streams.StreamSequenceLoader.LoadedSequence;
import com.joxette.support.DuckDBTestSupport;
import com.joxette.timeline.SqlQuery;
import com.joxette.timeline.StampRegistryLoader;
import com.joxette.timeline.StreamQueryExecutor;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.duckdb.DuckDBConnection;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code ix_} dims of a SOL load never depend on the index: rows whose stamp holds every referenced field and skipped
 * nothing are read from {@code metadata.fields}, every other row (older stamp without the field, a skipped field, NULL
 * metadata, reads off, a table without VARIANT metadata) through {@link FieldExtractor}; either way each record's dims
 * equal {@link FieldExtractor#extract} on the message as it was recorded, absent when the extractor reports
 * {@code absent} or an issue, or when the record's topic doesn't define the field.
 *
 * <p>Written through the production path (router snapshot → index plan → entity writer) in three phases: index off
 * (NULL metadata), index on with {@code region} only (a stamp without {@code sportId}), then {@code sportId} added on
 * topic A (today's stamp).
 */
@ExtendWith(CursorSigningKeyTestExtension.class)
class SolIndexFieldExactnessTest {

    static final String A = "feed.a";
    static final String B = "feed.b";
    static final String TYPE = "fixture";
    static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");

    static final IndexedFieldConfig SPORT = new IndexedFieldConfig("sportId", IdSource.VALUE, "$.fixture.sportId",
            IndexedFieldType.LONG);
    /** Further types on A, so every arm I cast is checked against the extractor's class. */
    static final IndexedFieldConfig AT = new IndexedFieldConfig("at", IdSource.VALUE, "$.at", IndexedFieldType.TIMESTAMP);
    static final IndexedFieldConfig SCORE = new IndexedFieldConfig("score", IdSource.VALUE, "$.score",
            IndexedFieldType.DOUBLE);
    static final IndexedFieldConfig LIVE = new IndexedFieldConfig("live", IdSource.VALUE, "$.live", IndexedFieldType.BOOLEAN);
    static final IndexedFieldConfig REGION = new IndexedFieldConfig("region", IdSource.HEADER, "region",
            IndexedFieldType.STRING);

    /** topic, value, region header bytes (null = no header). */
    record Message(String topic, byte[] value, byte[] region) {}

    static Message m(String topic, String json, String region) {
        return new Message(topic, json == null ? null : json.getBytes(StandardCharsets.UTF_8),
                region == null ? null : region.getBytes(StandardCharsets.UTF_8));
    }

    /** Written once per phase; every message routes to entity f1 or f2 by its {@code fixture-id} header. */
    static final List<Message> CORPUS = List.of(
            m(A, "{\"fixture\":{\"sportId\":10},\"at\":\"2026-12-07T10:00:00.123456Z\",\"score\":1.5,\"live\":true}",
                    "eu"),
            m(A, "{\"fixture\":{\"sportId\":-4},\"at\":\"2026-12-07T11:00:00+01:00\",\"score\":-0.25,\"live\":false}",
                    "ap"),
            m(A, "{\"fixture\":{\"sportId\":\"05\"}}", "us"),                   // coerced: skipped
            m(A, "{\"fixture\":{}}", null),                                     // both absent
            m(A, "{\"fixture\":", "eu"),                                        // invalid JSON: issue
            new Message(A, "{\"fixture\":{\"sportId\":7}}".getBytes(StandardCharsets.UTF_8),
                    new byte[]{(byte) 0xFF, 0x01}),                             // binary header: stored base64
            m(B, "{\"fixture\":{\"sportId\":3}}", "apac"),                      // sportId not defined on B
            m(A, "{\"fixture\":{\"sportId\":1e21}}", "eu"),                     // not a long: issue
            m(A, null, "eu"),                                                   // no value
            m(A, "{\"fixture\":{\"sportId\":1,\"sportId\":2}}", "eu"),          // duplicate key: issue
            m(B, "{\"x\":1}", "latam"));

    static final Map<String, Map<String, IndexedFieldConfig>> IX = Map.of(
            A, Map.of("ix_sportId", SPORT, "ix_region", REGION, "ix_at", AT, "ix_score", SCORE, "ix_live", LIVE),
            B, Map.of("ix_region", REGION));

    enum Run {
        READS_ON("VARIANT", true),
        READS_OFF("VARIANT", false),
        JSON_METADATA("JSON", true);

        final String metadataType;
        final boolean readEnabled;

        Run(String metadataType, boolean readEnabled) {
            this.metadataType = metadataType;
            this.readEnabled = readEnabled;
        }
    }

    @TempDir Path dir;

    @ParameterizedTest
    @EnumSource(Run.class)
    void ixDimsEqualTheExtractorOnTheRecordedMessage(Run run) throws Exception {
        Connection conn = DuckDBTestSupport.newDuckLakeConnection(dir);
        HeadersHelper.registerMacros(conn);
        DuckDBTestSupport.initSchema(conn);
        JoxetteProperties props = new JoxetteProperties();
        props.getCatalog().setPath(dir.resolve("joxette.ducklake").toString());
        try (Statement st = conn.createStatement()) {
            st.execute(SchemaManager.entityCassetteDdl("lake", "entity_" + TYPE, run.metadataType));
        }
        ConfigRepository config = new ConfigRepository(conn, props);
        IndexConfigRepository index = new IndexConfigRepository(conn, props);
        config.upsertEntityType(TYPE, 16);
        for (String topic : List.of(A, B)) {
            config.upsertTopic(topic, "entity_only", false);
            config.upsertSource(TYPE, topic, "entity_only", List.of(new MatcherConfig(null, IdSource.HEADER, "fixture-id")));
            index.replaceFields(topic, List.of(REGION));
        }
        MessageRouter router = new MessageRouter(config, new EntityIdExtractor(),
                new JoxetteMetrics(new SimpleMeterRegistry()), index, props);

        Map<String, Message> recorded = new LinkedHashMap<>();
        write(conn, router, 0, recorded);                     // phase 1: index off, NULL metadata
        props.getIndex().setEnabled(true);
        write(conn, router, 100, recorded);                   // phase 2: region only
        DuckDBTestSupport.flushInlinedData(conn);
        index.replaceFields(A, List.of(SPORT, REGION, AT, SCORE, LIVE));
        router.reload();
        write(conn, router, 200, recorded);                   // phase 3: today's stamp on A
        props.getIndex().setReadEnabled(run.readEnabled);

        Connection base = ((DuckDBConnection) conn).duplicate();
        try (StreamQueryExecutor executor = new StreamQueryExecutor(base, Duration.ofSeconds(30), 2)) {
            List<String> statements = new ArrayList<>();
            StreamSequenceLoader.Statements recording = new StreamSequenceLoader.Statements() {
                @Override
                public <T> T run(SqlQuery q, StreamQueryExecutor.RowMapper<T> mapper, Duration budget) {
                    statements.add(q.sql());
                    return executor.query(q, mapper);
                }
            };
            StreamSequenceLoader loader = new StreamSequenceLoader(
                    new EntityReplayService(DSL.using(conn, SQLDialect.DUCKDB), conn, props), recording, ms -> {},
                    new StampRegistry(new StampRegistryLoader(executor)), props.getIndex());

            if (run == Run.READS_ON) {
                // the index path has work to do: some rows hold today's stamp with nothing skipped
                try (Statement st = conn.createStatement();
                     ResultSet rs = st.executeQuery("SELECT count(*) FROM lake.main.entity_" + TYPE
                             + " WHERE metadata IS NOT NULL AND metadata.skipped IS NULL"
                             + " AND metadata.fields.\"sportId\" IS NOT NULL")) {
                    rs.next();
                    assertThat(rs.getLong(1)).isPositive();
                }
            }

            for (SolFieldPlan plan : List.of(new SolFieldPlan(true, List.of(), IX),
                    new SolFieldPlan(false, List.of(), IX), new SolFieldPlan(false, List.of("x"), IX))) {
                statements.clear();
                List<LoadedSequence> loaded = loader.loadEntities(TYPE, List.of("f1", "f2"),
                        new LoadOptions(null, null, null), plan);
                assertThat(loaded).extracting(LoadedSequence::entityId).containsExactly("f1", "f2");
                int n = 0;
                for (LoadedSequence s : loaded) {
                    assertThat(s.ixDims()).hasSameSizeAs(s.records());
                    for (int i = 0; i < s.records().size(); i++) {
                        EntityRecord r = s.records().get(i);
                        Message original = recorded.get(r.topic() + "/" + r.offset());
                        assertThat(s.ixDims().get(i)).as("%s %s/%d", plan.key(), r.topic(), r.offset())
                                .isEqualTo(expected(r.topic(), r.offset(), original));
                        n++;
                    }
                }
                assertThat(n).isEqualTo(3 * CORPUS.size());
                assertThat(String.join("\n", statements).contains("metadata.fields"))
                        .as("index read in %s", run).isEqualTo(run == Run.READS_ON);
            }
        } finally {
            base.close();
            conn.close();
        }
    }

    /** What the extractor gives on the message as recorded: absent members when absent or not a faithful copy. */
    static Map<String, Object> expected(String topic, long offset, Message original) {
        Map<String, Object> out = new LinkedHashMap<>();
        KafkaMessage msg = kafka(original, offset);
        IX.getOrDefault(topic, Map.of()).forEach((name, field) -> {
            FieldValue v = FieldExtractor.extract(field, msg, new ParsedValue(original.value()));
            if (!v.skipped() && v.value() != null) out.put(name, v.value());
        });
        return out;
    }

    static KafkaMessage kafka(Message c, long offset) {
        List<KafkaMessage.Header> headers = new ArrayList<>();
        headers.add(new KafkaMessage.Header("fixture-id",
                ("f" + (1 + offset % 2)).getBytes(StandardCharsets.UTF_8)));
        if (c.region() != null) headers.add(new KafkaMessage.Header("region", c.region()));
        return new KafkaMessage(c.topic(), (int) (offset % 3), offset, T0.plusSeconds(offset).toEpochMilli(),
                "k" + offset, c.value(), List.copyOf(headers));
    }

    /**
     * Routes the corpus through one snapshot, as {@code TopicRecorder.buildWriteBatch} does, and writes each topic's
     * entity rows as one batch with that topic's index schema.
     */
    static void write(Connection conn, MessageRouter router, long base, Map<String, Message> recorded) throws Exception {
        MessageRouter.RoutingSnapshot routing = router.snapshot();
        Map<String, List<WriteBatch.EntityWriteItem>> byTopic = new LinkedHashMap<>();
        for (int i = 0; i < CORPUS.size(); i++) {
            Message c = CORPUS.get(i);
            long offset = base + i;
            KafkaMessage msg = kafka(c, offset);
            RouteDecision d = routing.route(msg);
            assertThat(d.entityRoutes()).as("routed %d", offset).isNotEmpty();
            byTopic.computeIfAbsent(c.topic(), t -> new ArrayList<>())
                    .add(new WriteBatch.EntityWriteItem(d.entityRoutes(), msg, d.metadata()));
            recorded.put(c.topic() + "/" + offset, c);
        }
        for (Map.Entry<String, List<WriteBatch.EntityWriteItem>> e : byTopic.entrySet()) {
            TopicIndexPlan plan = routing.plan(e.getKey());
            try (EntityCassetteBatchWriter writer = new EntityCassetteBatchWriter(conn)) {
                writer.writeBatch(e.getValue(), router.indexEnabled() && !plan.isEmpty() ? plan.schema() : null);
            }
        }
    }
}
