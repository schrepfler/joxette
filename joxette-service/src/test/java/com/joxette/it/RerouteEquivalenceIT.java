package com.joxette.it;

import com.joxette.config.JoxetteProperties;
import com.joxette.db.SchemaManager;
import com.joxette.index.IndexConfigRepository;
import com.joxette.management.ConfigRepository;
import com.joxette.replay.MessageRouter;
import com.joxette.reroute.PinnedRules;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.client.RestClient;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * End-to-end re-route jobs (spec 2026-12-12 §8): a topic recorded under rules R1, then R2 saved through the editors'
 * REST endpoints and a {@code wholeTopic} job run through {@code POST /v1/reroute-jobs}, is compared with a fresh topic
 * that recorded the same messages under R2 from the start. Everything runs in one process on the embedded catalog with
 * a real Kafka, real recorders and the real write channel.
 *
 * <p>R1 → R2 on the {@code ord} type swaps its two matchers and changes the second one's path ({@code $.order.id} →
 * {@code $.order.ref}); {@code cus} keeps one unchanged matcher. R2 adds a tagging rule in front of the existing one and a
 * second indexed field. The two topics share the entity tables (one entity type per mode), so entity rows are compared
 * per topic and {@code known_entities} is snapshotted after the job and cleared before the fresh topic records.
 *
 * <p>Compared: every column but {@code recorded_at} (and {@code first_seen}/{@code last_seen}), order-insensitive.
 * Values that name the topic by construction are normalised after checking them: the topic column and
 * {@code source_topics}, the stamp (a hash over the topic name and matcher ids, checked to be the topic's current stamp)
 * and {@code metadata.matched} (a matcher id, replaced by its ordinal in the topic's list). Metadata is compared as
 * parsed JSON.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("it")
@Testcontainers
class RerouteEquivalenceIT {

    static final String LEDGER_KEY = "k1:AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA=";
    static final String[] KINDS = {"created", "paid", "shipped"};
    static final JsonMapper JSON = JsonMapper.builder().build();
    static final java.nio.file.Path DATA_DIR = tempDir();
    static final List<String> TERMINAL = List.of("SUCCEEDED", "FAILED", "CANCELLED", "SUPERSEDED", "INTERRUPTED");

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("apache/kafka-native:4.0.2"));

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("joxette.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("joxette.index.enabled", () -> "true");
        // The embedded file catalog (what "single process" means) with Parquet on local disk: the profile's
        // in-memory catalog and s3:// data path aren't the deployment re-route jobs run on
        registry.add("joxette.catalog.path", () -> DATA_DIR.resolve("joxette.ducklake").toString());
        registry.add("joxette.catalog.object-storage-path", () -> DATA_DIR.resolve("data").toAbsolutePath() + "/");
        registry.add("joxette.security.erasure-ledger-key", () -> LEDGER_KEY);
        registry.add("joxette.reroute.chunk-messages", () -> "16");      // several chunks on the small fixtures
        registry.add("joxette.reroute.pause-max", () -> "10s");          // never "too slow" on a busy machine
        registry.add("joxette.reroute.pause-min-gap", () -> "10ms");
        registry.add("joxette.reroute.poll-interval", () -> "20ms");
        registry.add("joxette.reroute.conflict-backoff", () -> "10ms");
        registry.add("joxette.reroute.config-sync-timeout", () -> "30s");
        registry.add("joxette.reroute.lock-wait", () -> "30s");
    }

    static java.nio.file.Path tempDir() {
        try {
            return java.nio.file.Files.createTempDirectory("reroute-it");
        } catch (java.io.IOException e) {
            throw new IllegalStateException(e);
        }
    }

    @LocalServerPort int port;
    @Autowired Connection duckDB;
    @Autowired MessageRouter router;
    @Autowired ConfigRepository config;
    @Autowired IndexConfigRepository index;
    @Autowired JoxetteProperties props;

    private final RestClient rest = RestClient.create();

    // ==================================================================================================== tests

    @ParameterizedTest
    @ValueSource(strings = {"general", "both", "entity_only"})
    void equalsFreshIngest(String mode) throws Exception {
        Instant base = Instant.now().minus(Duration.ofDays(2)).truncatedTo(ChronoUnit.SECONDS);
        Map<String, Object> job = equivalence(new Case("eq_" + mode, mode, 1), fixture(mode, 40, 1, base, Duration.ofSeconds(7)));
        Map<String, Object> counts = map(job.get("counts"));
        if (!mode.equals("general")) assertThat(num(counts.get("idsChanged"))).isPositive();
        if (!mode.equals("entity_only")) assertThat(num(counts.get("generalRowsUpdated"))).isPositive();
        assertThat(num(map(job.get("progress")).get("chunksDone"))).as("several chunks").isGreaterThan(1);
    }

    @Test
    void segmentsWithLoweredCap() throws Exception {
        JoxetteProperties.Reroute r = props.getReroute();
        long cap = r.getMaxWindowMessages();
        int chunk = r.getChunkMessages();
        r.setMaxWindowMessages(500);
        r.setChunkMessages(250);
        try {
            // 2 000 messages over two days: 1 000 per epoch day, so each day is split by position order as well
            Instant base = Instant.now().minus(Duration.ofDays(3)).truncatedTo(ChronoUnit.DAYS);
            List<Msg> msgs = fixture("both", 2000, 1, base, Duration.ofMillis(86_400));
            Map<String, Object> job = equivalence(new Case("seg", "both", 1), msgs);
            Map<String, Object> segment = map(map(job.get("progress")).get("segment"));
            assertThat(num(segment.get("count"))).as("segments").isGreaterThanOrEqualTo(4);
            assertThat(num(map(job.get("counts")).get("messagesRead"))).isEqualTo(msgs.size());
        } finally {
            r.setMaxWindowMessages(cap);
            r.setChunkMessages(chunk);
        }
    }

    @Test
    void erasedIdIsNotRecreated() throws Exception {
        Case c = new Case("er", "both", 2);
        List<Msg> msgs = fixture("both", 21, 2, Instant.now().minus(Duration.ofDays(1)), Duration.ofSeconds(3));
        c.createTopic(c.a);
        c.configure(c.a, false);
        produce(c.a, msgs);
        awaitRecorded(c, c.a, msgs, false);

        // k7's orderId is o0 under both rule sets; k0's is o0 under R1 only (R2: its order.ref r0)
        assertThat(entityIds(c.ord, c.a, "k7")).containsExactly("o0");
        assertThat(entityIds(c.ord, c.a, "k0")).containsExactly("o0");
        ResponseEntity<String> erased = rest.delete().uri(url("/cassettes/entities/" + c.ord + "/o0"))
                .retrieve().toEntity(String.class);
        assertThat(erased.getStatusCode().value()).isEqualTo(200);
        assertThat(entityIds(c.ord, c.a, "k7")).isEmpty();

        c.saveR2(c.a);
        Map<String, Object> job = runWholeTopic(c.a);

        assertThat(num(map(job.get("counts")).get("skippedErased"))).isEqualTo(1);
        assertThat(scalar("SELECT count(*) FROM lake.main.entity_" + c.ord + " WHERE entity_id = 'o0'")).isZero();
        assertThat(scalar("SELECT count(*) FROM known_entities WHERE entity_type = ? AND entity_id = 'o0'", c.ord))
                .isZero();
        assertThat(query("SELECT metadata IS NULL, ix_stamp IS NULL FROM " + c.general(c.a)
                + " WHERE decode(kafka_key) = 'k7'")).containsExactly(List.of(true, true));
        // the rest is rebuilt: k0 now belongs to r0, and k7 still has its customer row
        assertThat(entityIds(c.ord, c.a, "k0")).containsExactly("r0");
        assertThat(query("SELECT CAST(metadata.entities." + c.ord + " AS VARCHAR) FROM " + c.general(c.a)
                + " WHERE decode(kafka_key) = 'k0'")).containsExactly(List.of("r0"));
        assertThat(entityIds(c.cus, c.a, "k7")).containsExactly("c2");
        assertThat(entityIds(c.ord, c.a, "k1")).containsExactly("o1");
    }

    @Test
    void truncatedRowsStayGone() throws Exception {
        Case c = new Case("tr", "both", 2);
        Instant base = Instant.now().minus(Duration.ofDays(1));
        List<Msg> first = fixture("both", 12, 2, base, Duration.ofSeconds(3));
        List<Msg> second = renamed(fixture("both", 12, 2, base.plus(Duration.ofHours(1)), Duration.ofSeconds(3)), "n");
        c.createTopic(c.a);
        c.configure(c.a, false);
        produce(c.a, first);
        awaitRecorded(c, c.a, first, false);

        ResponseEntity<String> truncated = rest.post().uri(url("/cassettes/entities/" + c.ord + "/truncate"))
                .retrieve().toEntity(String.class);
        assertThat(truncated.getStatusCode().value()).isEqualTo(200);
        assertThat(scalar("SELECT count(*) FROM lake.main.entity_" + c.ord)).isZero();

        produce(c.a, second);
        // a truncate keeps known_entities, so the registry no longer adds up to the rows: wait for the rows only
        awaitRecorded(c, c.a, first.size() + second.size(), entityRows(second, false) + 12, false);
        c.saveR2(c.a);
        Map<String, Object> job = runWholeTopic(c.a);

        // each of the 12 core messages of the first batch has an R2 ord id (o / r), none of them comes back
        assertThat(num(map(job.get("counts")).get("skippedTruncated"))).isEqualTo(12);
        assertThat(scalar("SELECT count(*) FROM lake.main.entity_" + c.ord + " WHERE NOT starts_with(decode(kafka_key), 'n')"))
                .isZero();
        // their general rows lose the index (kx and kz have no R2 ord id, so nothing of theirs was skipped)
        assertThat(scalar("SELECT count(*) FROM " + c.general(c.a) + " WHERE NOT starts_with(decode(kafka_key), 'n')"
                + " AND decode(kafka_key) NOT IN ('kx', 'kz') AND (metadata IS NOT NULL OR ix_stamp IS NOT NULL)")).isZero();
        assertThat(scalar("SELECT count(*) FROM " + c.general(c.a) + " WHERE decode(kafka_key) IN ('kx', 'kz')"
                + " AND metadata IS NOT NULL")).isEqualTo(2);
        // the second batch is rebuilt under R2 (n0: R1 o0, R2 r0), the untouched type keeps the first batch
        assertThat(entityIds(c.ord, c.a, "n0")).containsExactly("r0");
        assertThat(scalar("SELECT count(*) FROM lake.main.entity_" + c.ord)).isEqualTo(12);
        assertThat(scalar("SELECT count(*) FROM lake.main.entity_" + c.cus)).isEqualTo(24);
        // the job's known_entities rebuild counts only what is left
        assertThat(scalar("SELECT sum(message_count) FROM known_entities WHERE entity_type = ?", c.ord)).isEqualTo(12);
        assertThat(scalar("SELECT count(*) FROM known_entities k WHERE entity_type = ? AND message_count <> (SELECT"
                + " count(*) FROM lake.main.entity_" + c.ord + " e WHERE e.entity_id = k.entity_id)", c.ord)).isZero();
    }

    @Test
    void expiredRowsAreNotRestored() throws Exception {
        Case c = new Case("ex", "both", 2);
        Instant base = Instant.now().minus(Duration.ofDays(1));
        List<Msg> old = fixture("both", 12, 2, base, Duration.ofSeconds(3));
        List<Msg> recent = renamed(fixture("both", 12, 2, base.plus(Duration.ofHours(1)), Duration.ofSeconds(3)), "n");
        List<Msg> all = new ArrayList<>(old);
        all.addAll(recent);
        c.createTopic(c.a);
        c.configure(c.a, false);
        produce(c.a, all);
        awaitRecorded(c, c.a, all, false);

        // The first batch was recorded 10 days ago: recorded_at is the only clock retention reads (test setup).
        for (String table : List.of(c.general(c.a), "lake.main.entity_" + c.ord, "lake.main.entity_" + c.cus)) {
            exec("UPDATE " + table + " SET recorded_at = recorded_at - INTERVAL 10 DAY"
                    + " WHERE NOT starts_with(decode(kafka_key), 'n')");
        }
        rest.put().uri(url("/entities/" + c.ord + "/retention")).body(Map.of("days", 5)).retrieve().toBodilessEntity();
        rest.post().uri(url("/compaction/trigger-retention")).retrieve().toBodilessEntity();
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> assertThat(
                scalar("SELECT count(*) FROM lake.main.entity_" + c.ord + " WHERE NOT starts_with(decode(kafka_key), 'n')"))
                .isZero());

        c.saveR2(c.a);
        Map<String, Object> job = runWholeTopic(c.a);

        // the 12 core messages of the old batch have an R2 ord id; the two extras have none
        assertThat(num(map(job.get("counts")).get("skippedExpired"))).isEqualTo(12);
        assertThat(scalar("SELECT count(*) FROM lake.main.entity_" + c.ord + " WHERE NOT starts_with(decode(kafka_key), 'n')"))
                .isZero();
        assertThat(scalar("SELECT count(*) FROM " + c.general(c.a) + " WHERE NOT starts_with(decode(kafka_key), 'n')"))
                .as("general rows outlive the entity rows").isEqualTo(old.size());
        assertThat(scalar("SELECT count(*) FROM " + c.general(c.a) + " WHERE NOT starts_with(decode(kafka_key), 'n')"
                + " AND decode(kafka_key) NOT IN ('kx', 'kz') AND (metadata IS NOT NULL OR ix_stamp IS NOT NULL)")).isZero();
        assertThat(entityIds(c.ord, c.a, "n0")).containsExactly("r0");
        assertThat(scalar("SELECT count(*) FROM lake.main.entity_" + c.ord)).isEqualTo(12);
    }

    /**
     * Starting a Quack catalog inside the IT is impractical (beta server, its own process), so the catalog kind is
     * switched on the live properties bean, which the service's gate reads per request, and restored afterwards.
     */
    @Test
    void refusedOnQuackCatalog() throws Exception {
        Case c = new Case("qk", "general", 1);
        c.createTopic(c.a);
        String path = props.getCatalog().getPath();
        props.getCatalog().setPath("quack://localhost:9999/joxette-catalog");
        Response refused;
        try {
            refused = submitWholeTopic(c.a);
        } finally {
            props.getCatalog().setPath(path);
        }
        assertThat(refused.status()).isEqualTo(409);
        JsonNode body = JSON.readTree(refused.body());
        assertThat(body.path("errorCode").asString()).isEqualTo("ERR_CONFLICT");
        assertThat(body.path("reason").asString()).isEqualTo("multi-process-catalog");
        assertThat(rest.get().uri(url("/reroute-jobs?topic=" + c.a)).retrieve().body(List.class)).isEmpty();
        // the same request on the embedded catalog is accepted
        Response accepted = submitWholeTopic(c.a);
        assertThat(accepted.status()).isEqualTo(202);
        awaitJob(JSON.readTree(accepted.body()).path("id").asString(), "SUCCEEDED");
    }

    // ============================================================================================ equivalence

    /**
     * Records {@code msgs} into topic A under R1, saves R2, runs a whole-topic job, then records them into the fresh
     * topic B under R2 and requires equal general rows, entity rows and {@code known_entities}. Returns the job.
     */
    private Map<String, Object> equivalence(Case c, List<Msg> msgs) throws Exception {
        c.createTopic(c.a);
        c.configure(c.a, false);
        produce(c.a, msgs);
        awaitRecorded(c, c.a, msgs, false);
        Snapshot before = snapshot(c, c.a);

        c.saveR2(c.a);
        Map<String, Object> job = runWholeTopic(c.a);
        Snapshot rebuilt = snapshot(c, c.a);

        // B records into the same entity tables; known_entities starts empty for it, as in a fresh lake
        exec("DELETE FROM known_entities WHERE entity_type IN (?, ?)", c.ord, c.cus);
        c.createTopic(c.b);
        c.configure(c.b, true);
        produce(c.b, msgs);
        awaitRecorded(c, c.b, msgs, true);
        Snapshot fresh = snapshot(c, c.b);

        assertThat(fresh.general()).as("fixture recorded (general)").hasSize(c.writesGeneral() ? msgs.size() : 0);
        if (c.writesEntities()) assertThat(fresh.entity()).as("fixture recorded (entity)").isNotEmpty();
        assertThat(before).as("R1 and R2 record differently, so the comparison means something").isNotEqualTo(fresh);

        assertThat(rebuilt.general()).as("general rows").containsExactlyInAnyOrderElementsOf(fresh.general());
        assertThat(rebuilt.entity()).as("entity rows").containsExactlyInAnyOrderElementsOf(fresh.entity());
        assertThat(rebuilt.known()).as("known_entities").containsExactlyInAnyOrderElementsOf(fresh.known());
        return job;
    }

    record Snapshot(List<List<Object>> general, List<List<Object>> entity, List<List<Object>> known) {}

    private Snapshot snapshot(Case c, String topic) throws Exception {
        String stamp = router.currentStamp(topic);
        assertThat(stamp).as("index plan of " + topic).isNotNull();
        Map<String, Map<Long, Integer>> ordinals = new HashMap<>();
        for (String type : List.of(c.ord, c.cus)) {
            Map<Long, Integer> byId = new HashMap<>();
            List<List<Object>> ids = query("SELECT id FROM entity_source_matchers WHERE entity_type = ? AND topic = ?"
                    + " ORDER BY ordinal", type, topic);
            for (int i = 0; i < ids.size(); i++) byId.put(((Number) ids.get(i).get(0)).longValue(), i);
            ordinals.put(type, byId);
        }
        Normalizer norm = new Normalizer(topic, stamp, ordinals);

        List<List<Object>> general = new ArrayList<>();
        if (c.writesGeneral()) general = rows(c.general(topic), "", List.of(), norm, null);

        List<List<Object>> entity = new ArrayList<>();
        List<List<Object>> known = new ArrayList<>();
        if (c.writesEntities()) {
            for (String type : List.of(c.ord, c.cus)) {
                entity.addAll(rows("lake.main.entity_" + type, " WHERE topic = ?", List.of(topic), norm, type));
            }
            for (List<Object> r : query("SELECT * EXCLUDE (first_seen, last_seen) FROM known_entities"
                    + " WHERE entity_type IN (?, ?)", c.ord, c.cus)) {
                List<Object> out = new ArrayList<>(r);
                Object topics = out.get(3);
                List<Object> list = new ArrayList<>(Arrays.asList((Object[]) ((Array) topics).getArray()));
                for (Object t : list) assertThat(t).as("source_topics").isEqualTo(topic);
                out.set(3, list.stream().map(t -> "<topic>").toList());
                known.add(out);
            }
        }
        return new Snapshot(general, entity, known);
    }

    /** Every column but recorded_at, as text, metadata parsed; {@code type} (entity rows) is prepended. */
    private List<List<Object>> rows(String table, String where, List<Object> params, Normalizer norm, String type)
            throws Exception {
        String bare = table.substring(table.lastIndexOf('.') + 1);
        List<String> columns = query("SELECT column_name FROM duckdb_columns() WHERE database_name = 'lake'"
                + " AND schema_name = 'main' AND table_name = ? ORDER BY column_index", bare)
                .stream().map(r -> (String) r.getFirst()).filter(n -> !n.equals("recorded_at")).toList();
        StringBuilder sql = new StringBuilder("SELECT ");
        for (int i = 0; i < columns.size(); i++) {
            String col = columns.get(i);
            if (i > 0) sql.append(", ");
            sql.append(col.equals("metadata") ? "CAST(metadata AS JSON)::VARCHAR" : "CAST(\"" + col + "\" AS VARCHAR)");
        }
        sql.append(" FROM ").append(table).append(where);
        List<List<Object>> out = new ArrayList<>();
        for (List<Object> r : query(sql.toString(), params.toArray())) {
            Map<String, Object> row = new LinkedHashMap<>();
            if (type != null) row.put("<type>", type);
            for (int i = 0; i < columns.size(); i++) row.put(columns.get(i), norm.column(columns.get(i), (String) r.get(i)));
            out.add(List.of(row));
        }
        return out;
    }

    /** Replaces what names the topic, after checking it; parses metadata into canonical Java values. */
    record Normalizer(String topic, String stamp, Map<String, Map<Long, Integer>> ordinals) {
        Object column(String name, String value) {
            if (value == null) return null;
            switch (name) {
                case "topic" -> {
                    assertThat(value).isEqualTo(topic);
                    return "<topic>";
                }
                case "ix_stamp" -> {
                    assertThat(value).as("ix_stamp").isEqualTo(stamp);
                    return "<stamp>";
                }
                case "metadata" -> {
                    @SuppressWarnings("unchecked")
                    Map<String, Object> m = (Map<String, Object>) canonical(JSON.readTree(value));
                    if (m.containsKey("stamp")) {
                        assertThat(m.get("stamp")).as("metadata.stamp").isEqualTo(stamp);
                        m.put("stamp", "<stamp>");
                    }
                    if (m.get("matched") instanceof Map<?, ?> matched) {
                        Map<String, Object> byOrdinal = new TreeMap<>();
                        matched.forEach((type, id) -> {
                            Integer ordinal = ordinals.get((String) type).get(((BigDecimal) id).longValueExact());
                            assertThat(ordinal).as("matcher id %s of %s on %s", id, type, topic).isNotNull();
                            byOrdinal.put((String) type, ordinal);
                        });
                        m.put("matched", byOrdinal);
                    }
                    return m;
                }
                default -> {
                    return value;
                }
            }
        }
    }

    /** Objects as sorted maps without null members, numbers by value. */
    static Object canonical(JsonNode n) {
        if (n == null || n.isNull()) return null;
        if (n.isObject()) {
            Map<String, Object> m = new TreeMap<>();
            for (Map.Entry<String, JsonNode> e : n.properties()) {
                Object v = canonical(e.getValue());
                if (v != null) m.put(e.getKey(), v);
            }
            return m;
        }
        if (n.isArray()) {
            List<Object> l = new ArrayList<>();
            for (JsonNode e : n) l.add(canonical(e));
            return l;
        }
        if (n.isNumber()) {
            BigDecimal d = n.decimalValue().stripTrailingZeros();
            return d.signum() == 0 ? BigDecimal.ZERO : d;
        }
        if (n.isBoolean()) return n.booleanValue();
        return n.asString();
    }

    // ================================================================================================ fixture

    record Msg(int partition, long timestamp, String key, String value, List<String[]> headers) {}

    /**
     * {@code n} messages: every one has a customer id; by {@code i % 3} an order id that R2 re-attributes (orderId and
     * order.ref: the swap makes ref win), one it keeps (orderId and order.id) or one only R2 finds (order.ref); every
     * fifth a refundId (R2's new tagging rule). Outside entity_only, also a message only R1 attributes and one nothing
     * matches (entity_only can't store those: they would be kept-unmatched or never recorded).
     */
    static List<Msg> fixture(String mode, int n, int partitions, Instant base, Duration step) {
        List<Msg> out = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            StringBuilder v = new StringBuilder("{\"customerId\":\"c").append(i % 5).append('"');
            switch (i % 3) {
                case 0 -> v.append(",\"orderId\":\"o").append(i).append("\",\"order\":{\"ref\":\"r").append(i % 4).append("\"}");
                case 1 -> v.append(",\"orderId\":\"o").append(i % 7).append("\",\"order\":{\"id\":\"x").append(i).append("\"}");
                default -> v.append(",\"order\":{\"ref\":\"r").append(i % 4).append("\"}");
            }
            if (i % 5 == 0) v.append(",\"refundId\":\"rf").append(i).append('"');
            v.append(",\"kind\":\"").append(KINDS[i % 3]).append("\",\"status\":\"S").append(i % 3)
                    .append("\",\"amount\":").append(i * 1.5).append('}');
            List<String[]> headers = new ArrayList<>();
            headers.add(new String[]{"trace", "t" + i});
            if (i % 4 == 0) {
                headers.add(new String[]{"dup", "a"});
                headers.add(new String[]{"dup", "b"});
            }
            out.add(new Msg(i % partitions, base.plus(step.multipliedBy(i)).toEpochMilli(), "k" + i, v.toString(), headers));
        }
        if (!mode.equals("entity_only")) {
            long ts = base.plus(step.multipliedBy(n)).toEpochMilli();
            out.add(new Msg(0, ts, "kx", "{\"order\":{\"id\":\"x99\"},\"kind\":\"paid\",\"status\":\"S9\"}", List.of()));
            out.add(new Msg(partitions - 1, ts + 1, "kz", "{\"note\":\"nothing\"}", List.of()));
        }
        return out;
    }

    /** The same messages with keys {@code <prefix>0…}. */
    static List<Msg> renamed(List<Msg> msgs, String prefix) {
        return msgs.stream().map(m -> new Msg(m.partition(), m.timestamp(), prefix + m.key().substring(1), m.value(),
                m.headers())).toList();
    }

    void produce(String topic, List<Msg> msgs) throws Exception {
        try (KafkaProducer<String, byte[]> producer = new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class))) {
            for (Msg m : msgs) {
                ProducerRecord<String, byte[]> rec = new ProducerRecord<>(topic, m.partition(), m.timestamp(), m.key(),
                        m.value().getBytes(StandardCharsets.UTF_8));
                for (String[] h : m.headers()) rec.headers().add(h[0], h[1].getBytes(StandardCharsets.UTF_8));
                producer.send(rec);
            }
            producer.flush();
        }
    }

    /** As {@link #awaitRecorded(Case, String, int, Long, boolean)} with the entity rows {@code msgs} give. */
    void awaitRecorded(Case c, String topic, List<Msg> msgs, boolean r2) {
        awaitRecorded(c, topic, msgs.size(), c.writesEntities() ? entityRows(msgs, r2) : null, true);
    }

    /**
     * {@code expected} messages recorded on {@code topic}: the general table (or, for entity_only, the distinct positions
     * of the entity tables) holds them; with {@code entityRows} the topic has that many entity rows; with
     * {@code registry} the known_entities upserts are done (the registry's counts add up to the topic's entity rows).
     */
    void awaitRecorded(Case c, String topic, int expected, Long entityRows, boolean registry) {
        await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
            if (c.writesGeneral()) {
                assertThat(scalar("SELECT count(*) FROM " + c.general(topic))).isEqualTo(expected);
            } else {
                assertThat(scalar("SELECT count(*) FROM (SELECT DISTINCT kafka_partition, kafka_offset FROM ("
                        + "SELECT kafka_partition, kafka_offset FROM lake.main.entity_" + c.ord + " WHERE topic = ?"
                        + " UNION ALL SELECT kafka_partition, kafka_offset FROM lake.main.entity_" + c.cus
                        + " WHERE topic = ?))", topic, topic)).isEqualTo(expected);
            }
            if (c.writesEntities() && (registry || entityRows != null)) {
                long rows = scalar("SELECT (SELECT count(*) FROM lake.main.entity_" + c.ord + " WHERE topic = ?)"
                        + " + (SELECT count(*) FROM lake.main.entity_" + c.cus + " WHERE topic = ?)", topic, topic);
                if (entityRows != null) assertThat(rows).as("entity rows").isEqualTo(entityRows);
                if (registry) assertThat(scalar("SELECT coalesce(sum(message_count), 0) FROM known_entities WHERE entity_type IN (?, ?)"
                        + " AND list_contains(source_topics, ?)", c.ord, c.cus, topic)).isEqualTo(rows);
            }
        });
    }

    /**
     * The entity rows recording {@code msgs} writes: one cus row per customerId, one ord row per message R1 (orderId,
     * then order.id) or R2 (order.ref, then orderId) finds an id in. Only used to know when recording is complete.
     */
    static long entityRows(List<Msg> msgs, boolean r2) {
        long rows = 0;
        for (Msg m : msgs) {
            JsonNode v = JSON.readTree(m.value());
            if (v.has("customerId")) rows++;
            boolean ord = r2 ? v.path("order").has("ref") || v.has("orderId") : v.has("orderId") || v.path("order").has("id");
            if (ord) rows++;
        }
        return rows;
    }

    // ================================================================================================ the case

    /** Topics {@code rq_<name>_a} (rebuilt) and {@code _b} (fresh), entity types {@code rq_<name>_ord/_cus}. */
    final class Case {
        final String mode, a, b, ord, cus;
        final int partitions;

        Case(String name, String mode, int partitions) {
            this.mode = mode;
            this.partitions = partitions;
            this.a = "rq_" + name + "_a";
            this.b = "rq_" + name + "_b";
            this.ord = "rq_" + name + "_ord";
            this.cus = "rq_" + name + "_cus";
        }

        boolean writesGeneral() {
            return !mode.equals("entity_only");
        }

        boolean writesEntities() {
            return !mode.equals("general");
        }

        String general(String topic) {
            return "lake.main.general_" + SchemaManager.normalize(topic);
        }

        void createTopic(String topic) throws Exception {
            try (AdminClient admin = AdminClient.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                    kafka.getBootstrapServers()))) {
                admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1))).all().get(10, TimeUnit.SECONDS);
            }
            rest.post().uri(url("/topics")).body(Map.of("topic", topic, "mode", mode, "startFrom", "earliest"))
                    .retrieve().toBodilessEntity();
        }

        /** R1, or with {@code r2} the final rules directly (the fresh topic). Waits until the router routes them. */
        void configure(String topic, boolean r2) throws Exception {
            if (writesEntities()) {
                for (String type : List.of(ord, cus)) {
                    if (config.findEntityType(type).isEmpty()) {
                        rest.post().uri(url("/entities")).body(Map.of("type", type, "buckets", 8))
                                .retrieve().toBodilessEntity();
                    }
                }
                List<Map<String, Object>> ordMatchers = r2
                        ? List.of(matcher("$.order.ref"), matcher("$.orderId"))
                        : List.of(matcher("$.orderId"), matcher("$.order.id"));
                rest.post().uri(url("/entities/" + ord + "/sources"))
                        .body(Map.of("topic", topic, "mode", mode, "matchers", ordMatchers)).retrieve().toBodilessEntity();
                rest.post().uri(url("/entities/" + cus + "/sources"))
                        .body(Map.of("topic", topic, "mode", mode, "matchers", List.of(matcher("$.customerId"))))
                        .retrieve().toBodilessEntity();
            }
            List<Map<String, Object>> tagging = new ArrayList<>();
            if (r2) tagging.add(refundRule());
            tagging.add(kindRule(null));
            rest.put().uri(url("/topics/" + topic + "/matchers")).body(tagging).retrieve().toBodilessEntity();
            rest.put().uri(url("/topics/" + topic + "/index/fields")).body(r2 ? List.of(status(), amount()) : List.of(status()))
                    .retrieve().toBodilessEntity();
            awaitRouted(topic);
        }

        /** R2 through the editors' endpoints, each a conditional save on the version just read. */
        void saveR2(String topic) throws Exception {
            if (writesEntities()) {
                String path = "/entities/" + ord + "/sources/" + topic + "/matchers";
                ResponseEntity<String> current = rest.get().uri(url(path)).retrieve().toEntity(String.class);
                JsonNode ms = JSON.readTree(current.getBody()).path("matchers");
                assertThat(ms.size()).isEqualTo(2);
                Map<String, Object> m1 = new HashMap<>(matcher("$.orderId"));
                m1.put("id", ms.get(0).path("id").asInt());
                Map<String, Object> m2 = new HashMap<>(matcher("$.order.ref"));   // was $.order.id
                m2.put("id", ms.get(1).path("id").asInt());
                rest.put().uri(url(path)).header("If-Match", current.getHeaders().getETag())
                        .body(List.of(m2, m1)).retrieve().toBodilessEntity();
            }
            String tagPath = "/topics/" + topic + "/matchers";
            ResponseEntity<String> tags = rest.get().uri(url(tagPath)).retrieve().toEntity(String.class);
            int kindId = JSON.readTree(tags.getBody()).get(0).path("id").asInt();
            rest.put().uri(url(tagPath)).header("If-Match", tags.getHeaders().getETag())
                    .body(List.of(refundRule(), kindRule(kindId))).retrieve().toBodilessEntity();
            String fieldsVersion = JSON.readTree(rest.get().uri(url("/topics/" + topic + "/index")).retrieve()
                    .body(String.class)).path("fieldsVersion").asString();
            rest.put().uri(url("/topics/" + topic + "/index/fields")).header("If-Match", "\"" + fieldsVersion + "\"")
                    .body(List.of(status(), amount())).retrieve().toBodilessEntity();
            awaitRouted(topic);
        }

        /** The router's tables equal the stored rules (saves reach it through an async config event). */
        void awaitRouted(String topic) {
            await().atMost(Duration.ofSeconds(20)).pollInterval(Duration.ofMillis(50)).until(() ->
                    PinnedRules.capture(router, topic).stillCurrent(router, config, index));
        }
    }

    static Map<String, Object> matcher(String path) {
        return Map.of("idSource", "value", "idExpression", path);
    }

    static Map<String, Object> refundRule() {
        return Map.of("messageType", "refund", "labelFrom", "literal", "idSource", "value", "idExpression", "$.refundId");
    }

    static Map<String, Object> kindRule(Integer id) {
        Map<String, Object> m = new HashMap<>(Map.of("labelFrom", "value", "idSource", "value", "idExpression", "$.kind"));
        if (id != null) m.put("id", id);
        return m;
    }

    static Map<String, Object> status() {
        return Map.of("name", "status", "source", "value", "expression", "$.status", "type", "string");
    }

    static Map<String, Object> amount() {
        return Map.of("name", "amount", "source", "value", "expression", "$.amount", "type", "double");
    }

    // ================================================================================================ jobs

    record Response(int status, String body) {}

    Response submitWholeTopic(String topic) {
        return rest.post().uri(url("/reroute-jobs"))
                .body(Map.of("topic", topic, "wholeTopic", true, "confirmPreLedgerErasures", true))
                .exchange((req, res) -> new Response(res.getStatusCode().value(),
                        new String(res.getBody().readAllBytes(), StandardCharsets.UTF_8)));
    }

    Map<String, Object> runWholeTopic(String topic) throws Exception {
        Response r = submitWholeTopic(topic);
        assertThat(r.status()).as(r.body()).isEqualTo(202);
        return awaitJob(JSON.readTree(r.body()).path("id").asString(), "SUCCEEDED");
    }

    Map<String, Object> awaitJob(String id, String status) {
        Map<String, Object>[] last = new Map[1];
        await().atMost(Duration.ofSeconds(120)).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
            last[0] = map(rest.get().uri(url("/reroute-jobs/" + id)).retrieve().body(Map.class));
            Object now = last[0].get("status");
            if (!status.equals(now) && TERMINAL.contains(now)) throw new IllegalStateException("job ended " + last[0]);
            assertThat(now).isEqualTo(status);
        });
        return last[0];
    }

    // ================================================================================================ helpers

    List<String> entityIds(String type, String topic, String key) throws Exception {
        return query("SELECT entity_id FROM lake.main.entity_" + type + " WHERE topic = ? AND decode(kafka_key) = ?"
                + " ORDER BY entity_id", topic, key).stream().map(r -> (String) r.getFirst()).toList();
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> map(Object o) {
        return (Map<String, Object>) Objects.requireNonNull(o);
    }

    static long num(Object o) {
        return ((Number) o).longValue();
    }

    long scalar(String sql, Object... params) throws Exception {
        return ((Number) query(sql, params).getFirst().getFirst()).longValue();
    }

    void exec(String sql, Object... params) throws Exception {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement(sql)) {
                for (int i = 0; i < params.length; i++) ps.setObject(i + 1, params[i]);
                ps.execute();
            }
        }
    }

    /** Every statement on the shared connection runs under its monitor, as the application's own do. */
    List<List<Object>> query(String sql, Object... params) throws Exception {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement(sql)) {
                for (int i = 0; i < params.length; i++) ps.setObject(i + 1, params[i]);
                try (ResultSet rs = ps.executeQuery()) {
                    int cols = rs.getMetaData().getColumnCount();
                    List<List<Object>> out = new ArrayList<>();
                    while (rs.next()) {
                        List<Object> row = new ArrayList<>();
                        for (int c = 1; c <= cols; c++) row.add(rs.getObject(c));
                        out.add(row);
                    }
                    return out;
                }
            }
        }
    }

    private String url(String path) {
        return "http://localhost:" + port + "/v1" + path;
    }
}
