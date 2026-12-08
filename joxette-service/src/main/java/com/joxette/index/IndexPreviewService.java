package com.joxette.index;

import com.joxette.api.error.ResourceNotFoundException;
import com.joxette.api.error.ValidationException;
import com.joxette.config.JoxetteProperties;
import com.joxette.db.SchemaManager;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig;
import com.joxette.management.IdSource;
import com.joxette.management.TopicConfig;
import com.joxette.management.TopicMode;
import com.joxette.replay.CassetteRecord;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.KafkaMessage;
import com.joxette.replay.MessageRouter;
import com.joxette.replay.TopicReplayService;
import com.joxette.timeline.SqlQuery;
import com.joxette.timeline.StreamQueryExecutor;
import com.joxette.timeline.StreamSql;
import io.swagger.v3.oas.annotations.media.Schema;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Spec 6.4 preview: evaluates a candidate index config (fields and/or per-type matcher lists, the current config for
 * anything omitted) against supplied messages or the newest sampled ones. Writes nothing: no config table, no matcher,
 * no stamp registration, no catalog row.
 *
 * <p>Sampled messages are read on the stream timeline's pool ({@code streamQueryExecutor}: per-query
 * {@code duplicate()}s of {@code streamsDuckDbConnection}, 10 s timeout including queue wait, 503 on timeout), never on
 * the shared connection. Config is read the usual way (small metadata reads). Per-request work is bounded by
 * {@link #MAX_MESSAGES} supplied messages of at most {@link #MAX_VALUE_CHARS} characters each, or
 * {@link #MAX_SAMPLE} sampled rows whose values together stop the sample at {@link #MAX_SAMPLE_BYTES}; the candidate is
 * bounded by the index caps (fields per topic, members) and {@link ConfigRepository#MAX_MATCHERS_PER_SOURCE}.
 */
@Service
public class IndexPreviewService {

    public static final int MAX_MESSAGES = 100;
    public static final int MAX_SAMPLE = 2000;
    public static final int DEFAULT_SAMPLE = 200;
    /** Per supplied message value. */
    public static final int MAX_VALUE_CHARS = 1 << 20;
    /** The sample stops early (newest first) once the values read reach this many bytes. */
    public static final long MAX_SAMPLE_BYTES = 64L << 20;

    // schema names: the matcher preview (MatcherPreviewController) already owns PreviewRequest/PreviewResponse

    @Schema(name = "IndexPreviewHeader")
    public record PreviewHeader(String key, String value) {}
    @Schema(name = "IndexPreviewMessage")
    public record PreviewMessage(String key, String value, List<PreviewHeader> headers) {}
    /** A candidate matcher; {@code id} (optional) is an existing matcher's id, kept in {@code matched} and the stamp. */
    @Schema(name = "IndexPreviewMatcher")
    public record PreviewMatcher(Integer id, String messageType, String idSource, String idExpression) {
        public PreviewMatcher(String messageType, String idSource, String idExpression) {
            this(null, messageType, idSource, idExpression);
        }
    }
    @Schema(name = "IndexPreviewRequest")
    public record PreviewRequest(List<TopicIndexController.FieldRequest> fields, Map<String, List<PreviewMatcher>> entities,
                                 List<PreviewMessage> messages, Instant from, Instant to, Integer sample) {}
    @Schema(name = "IndexPreviewConflict")
    public record ConflictView(String type, int winnerOrdinal, String winnerId, int ordinal, String id) {}
    @Schema(name = "IndexPreviewMessageResult")
    public record MessageResult(int partition, long offset, Instant timestamp, Map<String, String> entities,
                                Map<String, Long> matched, Map<String, Object> fields, List<String> skipped,
                                List<ConflictView> conflicts) {}
    @Schema(name = "IndexPreviewMatcherHits")
    public record MatcherHits(String type, int ordinal, long hits) {}
    @Schema(name = "IndexPreviewResponse")
    public record PreviewResponse(String stamp, List<MessageResult> messages, List<MatcherHits> matcherHits,
                                  Map<String, Long> fieldSkips) {}

    private final ConfigRepository config;
    private final MessageRouter router;
    private final MessageIndexer indexer;
    private final StreamQueryExecutor executor;
    private final JoxetteProperties properties;

    public IndexPreviewService(ConfigRepository config, MessageRouter router, EntityIdExtractor extractor,
                               @Qualifier("streamQueryExecutor") StreamQueryExecutor executor, JoxetteProperties properties) {
        this.config = config;
        this.router = router;
        this.indexer = new MessageIndexer(extractor);
        this.executor = executor;
        this.properties = properties;
    }

    public PreviewResponse preview(String topic, PreviewRequest req) throws SQLException {
        TopicConfig tc = config.findTopic(topic).orElseThrow(() -> ResourceNotFoundException.topic(topic));
        if (req == null) throw ValidationException.field("body", "is required");
        TopicIndexPlan candidate = candidate(topic, req);
        List<KafkaMessage> messages = req.messages() != null ? supplied(topic, req.messages()) : sampled(topic, tc, req);

        List<MessageResult> results = new ArrayList<>(messages.size());
        Map<String, TreeMap<Integer, Long>> hits = new TreeMap<>();
        Map<String, Long> skips = new TreeMap<>();
        for (KafkaMessage m : messages) {
            // ALL with a cadence of 1: every later matcher runs, so every conflict in the sample is reported
            MessageIndexer.Evaluation ev = indexer.evaluate(m, new ParsedValue(m.value()), candidate,
                    JoxetteProperties.Index.ConflictCheck.ALL, 1, true, null);
            Map<String, String> entities = new TreeMap<>();
            Map<String, Long> matched = new TreeMap<>();
            ev.winners().forEach((type, w) -> {
                hits.computeIfAbsent(type, t -> new TreeMap<>()).merge(w.ordinal(), 1L, Long::sum);
                entities.put(type, w.id());
                if (w.matcher().id() != null) matched.put(type, w.matcher().id().longValue());
            });
            IndexedMetadata md = ev.metadata();
            Map<String, Object> fields = md == null ? Map.of() : md.jsonFields();
            List<String> skipped = md == null ? List.of() : md.skipped();
            skipped.forEach(f -> skips.merge(f, 1L, Long::sum));
            results.add(new MessageResult(m.partition(), m.offset(), Instant.ofEpochMilli(m.timestampMs()), entities,
                    matched, fields, skipped, ev.conflicts().stream()
                    .map(c -> new ConflictView(c.entityType(), c.winnerOrdinal(), c.winnerId(), c.ordinal(), c.id()))
                    .toList()));
        }
        List<MatcherHits> matcherHits = new ArrayList<>();
        hits.forEach((type, byOrdinal) -> byOrdinal.forEach((ordinal, n) -> matcherHits.add(new MatcherHits(type, ordinal, n))));
        return new PreviewResponse(candidate.stamp(), results, matcherHits, skips);
    }

    private TopicIndexPlan candidate(String topic, PreviewRequest req) throws SQLException {
        TopicIndexPlan current = router.snapshot().plan(topic);
        List<IndexedFieldConfig> fields;
        if (req.fields() == null) {
            fields = current.fields();
        } else {
            if (req.fields().stream().anyMatch(f -> f == null)) {
                throw ValidationException.field("fields", "must not contain null entries");
            }
            fields = req.fields().stream().map(TopicIndexController::toField).toList();
        }
        Map<String, List<EntitySourceConfig.MatcherConfig>> rules = new TreeMap<>();
        for (TopicIndexPlan.EntityRule r : current.entities()) rules.put(r.entityType(), r.matchers());
        if (req.entities() != null) {
            for (Map.Entry<String, List<PreviewMatcher>> e : req.entities().entrySet()) {
                String type = e.getKey();
                List<PreviewMatcher> list = e.getValue();
                if (type == null || !TopicIndexPlan.ENTITY_TYPE.matcher(type).matches()) {
                    throw ValidationException.field("entities", "entity type must match " + TopicIndexPlan.ENTITY_TYPE.pattern()
                            + " (got '" + type + "')");
                }
                if (list == null || list.isEmpty()) {
                    rules.remove(type);
                    continue;
                }
                if (list.stream().anyMatch(p -> p == null)) {
                    throw ValidationException.field("entities", "matcher lists must not contain null entries");
                }
                List<EntitySourceConfig.MatcherConfig> matchers = list.stream()
                        .map(p -> new EntitySourceConfig.MatcherConfig(p.id(), null, p.messageType(), source(p.idSource()),
                                p.idExpression()))
                        .toList();
                ConfigRepository.validateMatchers(matchers);
                checkIds(type, topic, matchers);
                rules.put(type, matchers);
            }
        }
        IndexValidation.validate(fields, new IndexValidation.Context(List.of(), List.of(), rules.keySet(), Map.of(),
                properties.getIndex().getMaxFieldsPerTopic(), properties.getIndex().getMaxMembers()));
        List<TopicIndexPlan.EntityRule> entityRules = new ArrayList<>();
        rules.forEach((type, matchers) -> entityRules.add(new TopicIndexPlan.EntityRule(type, matchers)));
        try {
            return TopicIndexPlan.build(topic, entityRules, fields);
        } catch (IllegalArgumentException e) {
            // the checks above cover build()'s rules; this keeps any future one a 400, never a 500
            throw ValidationException.field("entities", e.getMessage());
        }
    }

    /** A candidate's ids must be the (type, topic) pair's own existing matchers, each listed once. */
    private void checkIds(String type, String topic, List<EntitySourceConfig.MatcherConfig> matchers) throws SQLException {
        if (matchers.stream().allMatch(m -> m.id() == null)) return;
        Set<Integer> own = new HashSet<>();
        for (EntitySourceConfig.MatcherConfig m : config.listMatchers(type, topic)) own.add(m.id());
        Set<Integer> listed = new HashSet<>();
        for (EntitySourceConfig.MatcherConfig m : matchers) {
            if (m.id() == null) continue;
            if (!own.contains(m.id())) {
                throw ValidationException.field("entities", "matcher id " + m.id() + " does not belong to " + type + "/" + topic);
            }
            if (!listed.add(m.id())) {
                throw ValidationException.field("entities", "matcher id " + m.id() + " is listed more than once");
            }
        }
    }

    private static IdSource source(String raw) {
        try {
            return raw == null ? IdSource.VALUE : IdSource.fromValue(raw);
        } catch (IllegalArgumentException e) {
            throw ValidationException.field("idSource", "must be key, value or header (got '" + raw + "')");
        }
    }

    private static List<KafkaMessage> supplied(String topic, List<PreviewMessage> messages) {
        if (messages.size() > MAX_MESSAGES) throw ValidationException.field("messages", "at most " + MAX_MESSAGES);
        List<KafkaMessage> out = new ArrayList<>(messages.size());
        long now = System.currentTimeMillis();
        for (int i = 0; i < messages.size(); i++) {
            PreviewMessage p = messages.get(i);
            if (p == null) throw ValidationException.field("messages", "must not contain null entries");
            if (p.value() != null && p.value().length() > MAX_VALUE_CHARS) {
                throw ValidationException.field("messages", "message " + i + ": value longer than " + MAX_VALUE_CHARS + " characters");
            }
            List<KafkaMessage.Header> headers = new ArrayList<>();
            if (p.headers() != null) {
                for (PreviewHeader h : p.headers()) {
                    if (h == null || h.key() == null) throw ValidationException.field("messages", "message " + i + ": header without a key");
                    headers.add(new KafkaMessage.Header(h.key(), h.value() == null ? new byte[0] : h.value().getBytes(StandardCharsets.UTF_8)));
                }
            }
            out.add(new KafkaMessage(topic, 0, i, now, p.key(),
                    p.value() == null ? null : p.value().getBytes(StandardCharsets.UTF_8), headers));
        }
        return out;
    }

    private List<KafkaMessage> sampled(String topic, TopicConfig tc, PreviewRequest req) {
        if (req.from() == null || req.to() == null || !req.from().isBefore(req.to())) {
            throw ValidationException.field("from", "from and to (from < to) are required when no messages are supplied");
        }
        int sample = req.sample() == null ? DEFAULT_SAMPLE : req.sample();
        if (sample < 1 || sample > MAX_SAMPLE) throw ValidationException.field("sample", "must be between 1 and " + MAX_SAMPLE);
        if (tc.mode() == TopicMode.ENTITY_ONLY) {
            throw ValidationException.field("messages", "topic '" + topic + "' has no general cassette to sample; supply messages");
        }
        String tableName = "general_" + SchemaManager.normalize(topic);
        boolean exists = executor.query(new SqlQuery("SELECT count(*) FROM duckdb_tables() WHERE database_name = 'lake' "
                + "AND schema_name = 'main' AND table_name = CAST(? AS VARCHAR)", List.of(tableName)),
                rs -> rs.next() && rs.getLong(1) > 0);
        if (!exists) return List.of();   // nothing recorded yet
        // the identifier comes from a registered topic, normalized to [a-z0-9_]
        SqlQuery q = new SqlQuery("SELECT kafka_partition, kafka_offset, epoch_ms(kafka_timestamp) AS ts_ms, "
                + StreamSql.KEY_TEXT + " AS key_text, kafka_value, headers FROM lake.main." + tableName
                + " WHERE kafka_timestamp >= make_timestamptz(CAST(? AS BIGINT)) AND kafka_timestamp < make_timestamptz(CAST(? AS BIGINT))"
                + " ORDER BY kafka_timestamp DESC, kafka_partition, kafka_offset LIMIT CAST(? AS INTEGER)",
                List.of(StreamSql.micros(req.from()), StreamSql.micros(req.to()), sample));
        return executor.query(q, rs -> {
            List<KafkaMessage> out = new ArrayList<>();
            long bytes = 0;
            while (bytes < MAX_SAMPLE_BYTES && rs.next()) {
                List<KafkaMessage.Header> headers = new ArrayList<>();
                // stored header values are text (base64 when the original bytes weren't UTF-8)
                for (CassetteRecord.Header h : TopicReplayService.mapHeaders(rs.getObject("headers"))) {
                    headers.add(new KafkaMessage.Header(h.key(), h.value() == null ? new byte[0] : h.value().getBytes(StandardCharsets.UTF_8)));
                }
                byte[] value = rs.getBytes("kafka_value");
                if (value != null) bytes += value.length;
                out.add(new KafkaMessage(topic, rs.getInt("kafka_partition"), rs.getLong("kafka_offset"), rs.getLong("ts_ms"),
                        rs.getString("key_text"), value, headers));
            }
            return out;
        });
    }
}
