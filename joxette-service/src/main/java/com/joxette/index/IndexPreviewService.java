package com.joxette.index;

import com.joxette.api.error.ConflictException;
import com.joxette.api.error.JoxetteException;
import com.joxette.api.error.ResourceNotFoundException;
import com.joxette.api.error.SampleExpiredException;
import com.joxette.api.error.ValidationException;
import com.joxette.config.JoxetteProperties;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig;
import com.joxette.management.EntityTypeConfig;
import com.joxette.management.IdSource;
import com.joxette.management.LabelFrom;
import com.joxette.management.TopicConfig;
import com.joxette.management.TopicMatcherConfig;
import com.joxette.management.TopicMode;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.KafkaMessage;
import com.joxette.replay.MessageRouter;
import com.joxette.replay.TaggingLabels;
import com.joxette.timeline.CancelToken;
import com.joxette.timeline.Deadline;
import com.joxette.timeline.QueryCancelledException;
import com.joxette.timeline.StreamQueryExecutor;
import io.swagger.v3.oas.annotations.media.Schema;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Pattern;

/**
 * Spec 6.4 / matcher-editor spec 7.2 preview: evaluates a candidate index config (fields and/or per-type matcher lists,
 * the current config for anything omitted) against supplied messages or sampled recorded ones. Writes nothing: no
 * config table, no matcher, no stamp registration, no catalog row.
 *
 * <p>Sampling ({@link PreviewSampler}) runs on the stream timeline's pool ({@code streamQueryExecutor}: per-query
 * {@code duplicate()}s of {@code streamsDuckDbConnection}), never on the shared connection: {@code newest} (a top-N,
 * with or without a window) or {@code even} (every k-th row of a window), one row per Kafka position, all statements
 * under one {@link #SAMPLING_BUDGET} deadline. Config is read the usual way (small metadata reads). Per-request work is
 * bounded by {@link #MAX_MESSAGES} supplied messages of at most {@link #MAX_VALUE_CHARS} characters each, or
 * {@link #MAX_SAMPLE} sampled rows whose values together stop the sample at {@link #MAX_SAMPLE_BYTES}; the candidate is
 * bounded by the index caps (fields per topic, members) and {@link ConfigRepository#MAX_MATCHERS_PER_SOURCE}.
 * Evaluation has its own wall-clock budget ({@link #EVALUATION_BUDGET}) checked before each message; when it runs out,
 * or the sample stops at the byte cap, the response carries what was evaluated with {@code truncated} and its reason.
 *
 * <p>Omitted parts of the candidate come from the stored config (what ingest routes: the topic's entity sources when its
 * mode writes entity rows, and its indexed fields), not from the router's index plan, which is empty for a topic whose
 * plan failed ({@code currentPlanUsable=false}). Conflicts are always checked in mode {@code all} on every message,
 * whatever {@code joxette.index.conflict-check} ingest uses (echoed as {@code conflictCheck}).
 *
 * <p>{@code winners} per message: {@code {<type>: <position>}}, the 0-based position of the deciding matcher in the
 * type's evaluated list (the candidate's order for a type in the request, the stored ordinal order for an omitted one).
 *
 * <p>Tagging (matcher-editor spec 9.2): {@code messageTypes} is a draft of the topic's tagging rules (omitted: the stored
 * rules), labelled per message with {@link TaggingLabels#label} over the message's single parse, as ingest does;
 * {@code messageTypeOrdinal} is the deciding rule's 0-based list position and {@code typeHits} counts wins per position.
 * The draft is not part of the sample (a {@code sampleId} is re-evaluated under any draft).
 */
@Service
public class IndexPreviewService {

    public static final int MAX_MESSAGES = 100;
    public static final int MAX_SAMPLE = 2000;
    public static final int DEFAULT_SAMPLE = 200;
    /** Per supplied message value. */
    public static final int MAX_VALUE_CHARS = 1 << 20;
    /** The sample's values stop (newest) or thin (even) at this many bytes. */
    public static final long MAX_SAMPLE_BYTES = 64L << 20;
    /** Wall-clock budget for evaluating the messages. */
    public static final Duration EVALUATION_BUDGET = Duration.ofSeconds(10);
    /** One caller deadline for the sampling queries and the stored-id compare. */
    public static final Duration SAMPLING_BUDGET = Duration.ofSeconds(10);
    public static final String TRUNCATED_TIME = "time";
    public static final String TRUNCATED_BYTES = "bytes";
    public static final String SPREAD_NEWEST = "newest";
    public static final String SPREAD_EVEN = "even";
    /** Spec 7.2 Supersede: the editor session a preview belongs to (a UUID, any case). */
    public static final String SESSION_HEADER = "X-Joxette-Preview-Session";
    private static final Pattern SESSION =
            Pattern.compile("[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}");
    /** {@code suggest.kind} of discriminator suggestions (spec 6.2, P2). */
    public static final String SUGGEST_MESSAGE_TYPE = "messageType";
    /** Suggestions are skipped when less than this is left of the evaluation budget. */
    static final Duration SUGGESTION_RESERVE = Duration.ofSeconds(1);
    /** Window bounds outside years 1..9999 overflow the microsecond conversion or DuckDB's timestamps: a 400. */
    static final Instant MIN_BOUND = Instant.parse("0001-01-01T00:00:00Z");
    static final Instant MAX_BOUND = Instant.parse("9999-12-31T23:59:59.999999Z");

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
    /**
     * {@code type}: id suggestions for that entity type (P1); {@code kind: "messageType"}: discriminators for tagging rules
     * (P2). Not both; any other {@code kind} is a 400.
     */
    @Schema(name = "IndexPreviewSuggest", description = "type: id suggestions for that entity type; kind \"messageType\": "
            + "discriminator suggestions for tagging rules; not both")
    public record SuggestRequest(String type, @Schema(allowableValues = {SUGGEST_MESSAGE_TYPE}) String kind) {}
    /**
     * A draft tagging rule (spec 9.1/9.2); {@code id} (optional) is one of the topic's stored rules' ids. Validated as the
     * {@code PUT …/matchers} entry is: {@code idSource} is required, {@code labelFrom} defaults to {@code literal}.
     */
    @Schema(name = "IndexPreviewTaggingRule")
    public record PreviewTaggingRule(Integer id, String messageType,
                                     @Schema(allowableValues = {"literal", "value", "firstKey"}) String labelFrom,
                                     String idSource, String idExpression) {}
    /** {@code hits}: messages whose label the rule at 0-based list position {@code ordinal} decided. */
    @Schema(name = "IndexPreviewTypeHits")
    public record TypeHits(int ordinal, long hits) {}
    @Schema(name = "IndexPreviewRequest", description = "messageTypes: draft tagging rules in evaluation order (omitted: "
            + "the topic's stored rules); not part of the sample, so a sampleId is re-evaluated under any draft")
    public record PreviewRequest(List<TopicIndexController.FieldRequest> fields, Map<String, List<PreviewMatcher>> entities,
                                 List<PreviewMessage> messages, Instant from, Instant to, Integer sample, String spread,
                                 String sampleId, Boolean compare, SuggestRequest suggest,
                                 List<PreviewTaggingRule> messageTypes) {
        public PreviewRequest(List<TopicIndexController.FieldRequest> fields, Map<String, List<PreviewMatcher>> entities,
                              List<PreviewMessage> messages, Instant from, Instant to, Integer sample) {
            this(fields, entities, messages, from, to, sample, null, null, null, null, null);
        }

        public PreviewRequest(List<TopicIndexController.FieldRequest> fields, Map<String, List<PreviewMatcher>> entities,
                              List<PreviewMessage> messages, Instant from, Instant to, Integer sample, String spread,
                              String sampleId, Boolean compare, SuggestRequest suggest) {
            this(fields, entities, messages, from, to, sample, spread, sampleId, compare, suggest, null);
        }
    }
    @Schema(name = "IndexPreviewConflict")
    public record ConflictView(String type, int winnerOrdinal, String winnerId, int ordinal, String id) {}
    /** What is stored for a sampled message: its general row's message_type, and (compare) its entity ids per type. */
    @Schema(name = "IndexPreviewStored")
    public record StoredView(String messageType, Map<String, List<String>> entities) {}
    /** {@code winners}: per type, the 0-based position of the deciding matcher in that type's evaluated list. */
    @Schema(name = "IndexPreviewMessageResult", description = "winners: per entity type, the 0-based position of the "
            + "deciding matcher in that type's evaluated list (the request's order, or the stored ordinal order for an "
            + "omitted type); stored: what is stored for a sampled message (null for supplied messages); messageType: "
            + "the (draft) tagging rules' label, null when no rule labels the message; messageTypeOrdinal: the 0-based list "
            + "position of the deciding rule; fieldIssues: why each field in skipped was skipped (coerced | invalid | "
            + "non_scalar | too_long | duplicate_key)")
    public record MessageResult(int partition, long offset, Instant timestamp, Map<String, String> entities,
                                Map<String, Long> matched, Map<String, Object> fields, List<String> skipped,
                                List<ConflictView> conflicts, boolean indexFailed, Map<String, Integer> winners,
                                StoredView stored, String storedIn, String messageType, Integer messageTypeOrdinal,
                                Map<String, String> fieldIssues) {}
    @Schema(name = "IndexPreviewMatcherHits")
    public record MatcherHits(String type, int ordinal, long hits) {}
    /** A condition the write would refuse (409) or that makes ingest ignore part of the candidate; preview still answers 200. */
    @Schema(name = "IndexPreviewWarning")
    public record Warning(String field, String reason) {}
    @Schema(name = "IndexPreviewCompareTotals")
    public record CompareTotals(long changed, long gained, long lost) {}
    /** {@code status}: ok | timeout | unavailable; {@code perType} only for types compared. */
    @Schema(name = "IndexPreviewCompare")
    public record CompareView(String status, Map<String, CompareTotals> perType) {}
    @Schema(name = "IndexPreviewAgreement")
    public record Agreement(int ordinal, int agreeing, int compared) {}
    /**
     * An id suggestion (P1: {@code labelFrom}, {@code purity} and {@code entropy} null) or a discriminator (P2, group
     * {@code (all)}, {@code agreesWith} null, {@code nameHint} false): a {@code value} rule on (source, expression), or a
     * {@code firstKey} rule (source {@code value}, expression null), with {@code purity} when the sample has at least two
     * stored message types, else {@code entropy}; see {@link PreviewSuggester#discriminators}.
     */
    @Schema(name = "IndexPreviewSuggestion", description = "labelFrom, purity, entropy: discriminator suggestions only "
            + "(suggest.kind messageType). labelFrom value: the rule labels a message with the value at (source, expression); "
            + "firstKey: with the first key of the value's top-level object (expression null). purity (with at least two "
            + "stored message types): the share of messages whose value maps, by majority, to their own stored type; else "
            + "entropy: Shannon entropy of the value distribution divided by log2 of the distinct count")
    public record Suggestion(String source, String expression, String group, int groupSize, int present, int distinct,
                             Agreement agreesWith, boolean nameHint,
                             @Schema(allowableValues = {"value", "firstKey"}) String labelFrom, Double purity, Double entropy) {}
    @Schema(name = "IndexPreviewResponse", description = "suggestionsTruncated: suggestions skipped, less than 1 s of the "
            + "evaluation budget was left; suggestionsCapped: a candidate cap (per message, per group or per request) "
            + "dropped fields (of uncovered messages for id suggestions), so a suggestion may be missing; typeHits: per "
            + "tagging rule position that decided at least one evaluated message, its count")
    public record PreviewResponse(String stamp, List<MessageResult> messages, List<MatcherHits> matcherHits,
                                  Map<String, Long> fieldSkips, boolean truncated, String truncatedReason,
                                  boolean indexEnabled, boolean currentPlanUsable, String conflictCheck,
                                  List<Warning> warnings, Long windowTotal, String sampleId, String sampledFrom,
                                  Instant sampledAt, CompareView compare, List<Suggestion> suggestions,
                                  boolean suggestionsTruncated, boolean suggestionsCapped, List<TypeHits> typeHits) {}

    /**
     * {@code remainingMillis} is what is left of the budget. Suggestions are collected per message while evaluating (a
     * {@link PreviewSuggester.Accumulator}); no parse tree outlives its message (a sample holds up to 64 MiB of values).
     */
    record Evaluated(List<MessageResult> messages, List<MatcherHits> matcherHits, Map<String, Long> fieldSkips,
                     boolean timedOut, long remainingMillis, List<TypeHits> typeHits) {}

    private final ConfigRepository config;
    private final IndexConfigRepository index;
    private final MessageRouter router;
    private final MessageIndexer indexer;
    private final EntityIdExtractor extractor;
    private final StreamQueryExecutor executor;
    private final JoxetteProperties properties;
    private final Clock clock;
    private final Duration budget;
    private final PreviewSampler sampler;
    private final PreviewSampleCache cache;
    private final PreviewSessions sessions;

    @Autowired
    public IndexPreviewService(ConfigRepository config, IndexConfigRepository index, MessageRouter router,
                               EntityIdExtractor extractor,
                               @Qualifier("streamQueryExecutor") StreamQueryExecutor executor, JoxetteProperties properties) {
        this(config, index, router, extractor, executor, properties, Clock.systemUTC(), EVALUATION_BUDGET, MAX_SAMPLE_BYTES);
    }

    /** Tests: an injectable clock, evaluation budget and sample byte cap. */
    IndexPreviewService(ConfigRepository config, IndexConfigRepository index, MessageRouter router, EntityIdExtractor extractor,
                        StreamQueryExecutor executor, JoxetteProperties properties, Clock clock, Duration budget,
                        long maxSampleBytes) {
        this.config = config;
        this.index = index;
        this.router = router;
        this.indexer = new MessageIndexer(extractor, false);   // a failed build is flagged per message, never logged
        this.extractor = extractor;
        this.executor = executor;
        this.storedLookup = (type, topic, messages, deadline, token) ->
                PreviewCompare.storedIds(executor, type, topic, messages, deadline, token);
        this.properties = properties;
        this.clock = clock;
        this.budget = budget;
        this.sampler = new PreviewSampler(executor, maxSampleBytes, clock);
        this.cache = new PreviewSampleCache(properties.getIndex().getPreview().getSampleCacheBytes().toBytes(),
                PreviewSampleCache.TTL, clock);
        this.sessions = new PreviewSessions(clock);
    }

    public PreviewResponse preview(String topic, PreviewRequest req) throws SQLException {
        return preview(topic, req, null);
    }

    /**
     * {@code session} (the {@value #SESSION_HEADER} header, optional): a newer request of the same session cancels this
     * one's evaluation (409 {@code superseded}) and attaches to (same topic, source and spec) or cancels its in-flight
     * sampling.
     */
    public PreviewResponse preview(String topic, PreviewRequest req, String session) throws SQLException {
        if (session != null && !SESSION.matcher(session).matches()) {
            throw ValidationException.field(SESSION_HEADER, "must be a UUID");
        }
        TopicConfig tc = config.findTopic(topic).orElseThrow(() -> ResourceNotFoundException.topic(topic));
        if (req == null) throw ValidationException.field("body", "is required");
        boolean supplied = req.messages() != null;
        boolean samplingParams = req.from() != null || req.to() != null || req.sample() != null || req.spread() != null;
        if (supplied && (samplingParams || req.sampleId() != null)) {
            throw ValidationException.field("messages", "send either messages or from/to/sample/spread/sampleId, not both");
        }
        if (req.sampleId() != null && samplingParams) {
            throw ValidationException.field("sampleId", "send either sampleId or from/to/sample/spread, not both");
        }
        List<TopicIndexPlan.EntityRule> stored = storedRules(topic, tc);   // read once: the candidate and the sample source
        TopicIndexPlan candidate = candidate(topic, tc, req, stored);
        List<Warning> warnings = warnings(topic, tc, candidate);
        List<TopicMatcherConfig> tagging = taggingCandidate(topic, req);
        // every 400 (and the 410 of an expired sampleId) comes before superseding the session's running request
        List<PreviewSampler.SampledMessage> suppliedMessages = supplied ? supplied(topic, req.messages()) : null;
        SampleSpec spec = supplied || req.sampleId() != null ? null : spec(req);
        PreviewSampleCache.Entry entry = req.sampleId() != null ? cached(topic, tc, req.sampleId()) : null;
        boolean compare = Boolean.TRUE.equals(req.compare());
        String suggestType = req.suggest() == null ? null : req.suggest().type();
        if (suggestType != null && !TopicIndexPlan.ENTITY_TYPE.matcher(suggestType).matches()) {
            throw ValidationException.field("suggest.type", "must match " + TopicIndexPlan.ENTITY_TYPE.pattern());
        }
        String suggestKind = req.suggest() == null ? null : req.suggest().kind();
        if (suggestKind != null && !SUGGEST_MESSAGE_TYPE.equals(suggestKind)) {
            throw ValidationException.field("suggest.kind", "must be " + SUGGEST_MESSAGE_TYPE);
        }
        if (suggestKind != null && suggestType != null) {
            throw ValidationException.field("suggest", "send either type or kind, not both");
        }
        // the candidate's types and the ones the draft names (an emptied type has no rules left: its stored ids are "lost")
        Set<String> compareTypes = new TreeSet<>(candidate.entityTypes());
        if (req.entities() != null) compareTypes.addAll(req.entities().keySet());
        CancelToken evaluation = sessions.beginEvaluation(session);
        // one caller deadline for sampling and compare (spec 7.8); a sampleId request has it whole for a missing compare
        Deadline deadline = Deadline.in(SAMPLING_BUDGET);
        PreviewSampler.Sample sample;
        String sampleId = null;
        if (spec == null) {
            sessions.cancelSampling(session);   // no sampling wanted any more (spec 7.2: the mode changed)
            sample = supplied ? new PreviewSampler.Sample(suppliedMessages, false, null, null, null) : entry.sample();
            if (entry != null) sampleId = entry.id();
        } else {
            String kind = sourceKind(tc);
            String key = spec.key(kind);
            PreviewSampler.Source source = source(topic, tc, stored);
            try {
                // the session key names the topic: a session previewing two topics never shares their samples. Compare
                // runs as part of the sampling (same deadline and token), so requests attached to it share it too.
                entry = sessions.sample(session, topic + "|" + key, deadline, token -> {
                    PreviewSampleCache.Entry e = cache.put(topic, kind, key, sampleWith(source, spec, deadline, token));
                    if (compare) {
                        try {
                            storedIds(e, compareTypes, topic, deadline, token, token);
                        } catch (QueryCancelledException cancelled) {
                            cache.remove(e.id());   // nobody received its id
                            throw cancelled;
                        }
                    }
                    return e;
                });
            } catch (QueryCancelledException e) {
                throw superseded();
            }
            sample = entry.sample();
            sampleId = entry.id();
        }
        Map<String, PreviewCompare.Stored> storedIds = null;
        if (compare && entry != null) {
            // kept with the sample: only types the sampling didn't compare (a sample taken without compare, or another
            // draft's types) are looked up here, before evaluating, with a token of their own: a superseded request still
            // finishes (and keeps) the lookup the next request of the session waits for, bounded by its deadline
            try {
                storedIds = storedIds(entry, compareTypes, topic, deadline, new CancelToken(), evaluation);
            } catch (QueryCancelledException e) {   // superseded while waiting for another request's lookup
                throw superseded();
            }
        }
        if (evaluation.isCancelled()) throw superseded();
        // spec 7.2: suggestions are computed inside the evaluation budget, per message as it is evaluated
        PreviewSuggester.Accumulator suggester = suggestType == null ? null
                : new PreviewSuggester.Accumulator(suggestType, draftKeys(candidate, suggestType), evaluation);
        PreviewSuggester.Discriminators discriminators = suggestKind == null ? null
                : new PreviewSuggester.Discriminators(discriminatorKeys(tagging), evaluation);
        Evaluated ev = evaluate(candidate, sample.messages(), tagging, evaluation, suggester, discriminators);
        List<Suggestion> suggestions = List.of();
        boolean suggestionsTruncated = false;
        boolean suggestionsCapped = false;
        if (suggester != null || discriminators != null) {
            suggestionsCapped = suggester != null ? suggester.capped() : discriminators.capped();
            if (ev.remainingMillis() < SUGGESTION_RESERVE.toMillis()) {
                suggestionsTruncated = true;   // less than 1 s of the budget left (spec 7.2)
            } else {
                suggestions = suggester != null ? suggester.suggestions() : discriminators.suggestions();
            }
        }
        CompareView compareView = null;
        if (storedIds != null) {
            Compared c = compare(storedIds, ev);
            compareView = c.view();
            ev = c.evaluated();
        }
        return response(candidate, topic, sample, ev, warnings, sampleId, compareView, suggestions, suggestionsTruncated,
                suggestionsCapped);
    }

    /** Looks up the stored ids of one type for a sample (a seam for tests; {@link PreviewCompare#storedIds} otherwise). */
    @FunctionalInterface
    interface StoredLookup {
        PreviewCompare.Stored lookup(String type, String topic, List<PreviewSampler.SampledMessage> messages, Deadline deadline,
                                     CancelToken token);
    }

    private volatile StoredLookup storedLookup;

    /** Tests. */
    void storedLookup(StoredLookup lookup) {
        this.storedLookup = lookup;
    }

    /** Tests: the sample cache's entry count. */
    int cachedSamples() {
        return cache.size();
    }

    /**
     * The stored ids per type for the entry's sample, each looked up at most once per sample (spec 7.8) with
     * {@code lookupToken}; {@code waiter} stops waiting for another request's lookup of the same type.
     */
    private Map<String, PreviewCompare.Stored> storedIds(PreviewSampleCache.Entry entry, Set<String> types, String topic,
                                                        Deadline deadline, CancelToken lookupToken, CancelToken waiter) {
        StoredLookup lookup = storedLookup;
        Map<String, PreviewCompare.Stored> byType = new TreeMap<>();
        for (String type : types) {
            byType.put(type, entry.stored(type, deadline, waiter,
                    () -> lookup.lookup(type, topic, entry.sample().messages(), deadline, lookupToken)));
        }
        return byType;
    }

    private record Compared(CompareView view, Evaluated evaluated) {}

    /**
     * Per type compared, over the evaluated messages: changed = stored ids and the draft id not among them, gained = none
     * stored and a draft id, lost = stored ids and no draft id. The first non-ok type's status (by type name) is the
     * overall status; its totals and per-message ids are omitted. Per message {@code stored.entities} lists the compared
     * types' ids.
     */
    private static Compared compare(Map<String, PreviewCompare.Stored> storedIds, Evaluated ev) {
        String status = PreviewCompare.OK;
        Map<String, PreviewCompare.Stored> byType = new TreeMap<>();
        for (Map.Entry<String, PreviewCompare.Stored> e : storedIds.entrySet()) {
            if (!e.getValue().status().equals(PreviewCompare.OK)) {
                if (status.equals(PreviewCompare.OK)) status = e.getValue().status();
                continue;
            }
            byType.put(e.getKey(), e.getValue());
        }
        Map<String, long[]> totals = new TreeMap<>();
        byType.keySet().forEach(type -> totals.put(type, new long[3]));
        List<MessageResult> withStored = new ArrayList<>(ev.messages().size());
        for (MessageResult mr : ev.messages()) {
            PreviewSampler.Pos pos = new PreviewSampler.Pos(mr.partition(), mr.offset());
            Map<String, List<String>> stored = new TreeMap<>();
            for (Map.Entry<String, PreviewCompare.Stored> e : byType.entrySet()) {
                List<String> ids = e.getValue().ids().getOrDefault(pos, List.of());
                stored.put(e.getKey(), ids);
                String draft = mr.entities().get(e.getKey());
                long[] t = totals.get(e.getKey());
                if (!ids.isEmpty() && draft != null && !ids.contains(draft)) t[0]++;
                if (ids.isEmpty() && draft != null) t[1]++;
                if (!ids.isEmpty() && draft == null) t[2]++;
            }
            String messageType = mr.stored() == null ? null : mr.stored().messageType();
            withStored.add(new MessageResult(mr.partition(), mr.offset(), mr.timestamp(), mr.entities(), mr.matched(),
                    mr.fields(), mr.skipped(), mr.conflicts(), mr.indexFailed(), mr.winners(),
                    new StoredView(messageType, stored), mr.storedIn(), mr.messageType(), mr.messageTypeOrdinal(),
                    mr.fieldIssues()));
        }
        Map<String, CompareTotals> perType = new TreeMap<>();
        totals.forEach((type, t) -> perType.put(type, new CompareTotals(t[0], t[1], t[2])));
        return new Compared(new CompareView(status, perType),
                new Evaluated(withStored, ev.matcherHits(), ev.fieldSkips(), ev.timedOut(), ev.remainingMillis(),
                        ev.typeHits()));
    }

    /** The cached sample {@code sampleId}: 410 when this node doesn't hold it, 400 for another topic or source. */
    PreviewSampleCache.Entry cached(String topic, TopicConfig tc, String sampleId) {
        PreviewSampleCache.Entry e = cache.get(sampleId);
        if (e == null) throw new SampleExpiredException(sampleId);
        if (!e.topic().equals(topic) || !e.source().equals(sourceKind(tc))) {
            throw ValidationException.field("sampleId", "belongs to another topic or sample source; request a new sample");
        }
        return e;
    }

    private PreviewResponse response(TopicIndexPlan candidate, String topic, PreviewSampler.Sample sample, Evaluated ev,
                                     List<Warning> warnings, String sampleId, CompareView compare,
                                     List<Suggestion> suggestions, boolean suggestionsTruncated,
                                     boolean suggestionsCapped) {
        String reason = ev.timedOut() ? TRUNCATED_TIME : sample.bytesTruncated() ? TRUNCATED_BYTES : null;
        JoxetteProperties.Index cfg = properties.getIndex();
        return new PreviewResponse(candidate.stamp(), ev.messages(), ev.matcherHits(), ev.fieldSkips(), reason != null,
                reason, cfg.isEnabled(), router.snapshot().hasPlan(topic), cfg.getConflictCheck().name().toLowerCase(Locale.ROOT),
                warnings, sample.windowTotal(), sampleId, sample.sampledFrom(), sample.sampledAt(), compare, suggestions,
                suggestionsTruncated, suggestionsCapped, ev.typeHits());
    }

    /** A newer preview of the same session replaced this one (spec 7.2 Supersede); the UI ignores it. */
    static JoxetteException superseded() {
        return new ConflictException("A newer preview of this editor session replaced this request").withReason("superseded");
    }

    /** The (source, expression) pairs the candidate already uses for {@code type}: never suggested. */
    static Set<PreviewSuggester.Key> draftKeys(TopicIndexPlan candidate, String type) {
        Set<PreviewSuggester.Key> keys = new HashSet<>();
        for (TopicIndexPlan.EntityRule rule : candidate.entities()) {
            if (!rule.entityType().equals(type)) continue;
            for (EntitySourceConfig.MatcherConfig m : rule.matchers()) {
                String expression = switch (m.idSource()) {
                    case KEY -> null;
                    case HEADER -> m.idExpression() == null ? null : m.idExpression().trim();
                    case VALUE -> PreviewSuggester.normalisePath(m.idExpression());
                };
                keys.add(new PreviewSuggester.Key(m.idSource().getValue(), expression));
            }
        }
        return keys;
    }

    /**
     * The tagging rules of the draft (or the stored ones) that discriminator suggestions repeat: {@code value} rules by
     * (source, expression), the expression spelled as {@link #draftKeys} spells it, and a {@code firstKey} rule. Literal
     * rules exclude nothing (a {@code value} rule on the same field labels differently).
     */
    static Set<PreviewSuggester.DKey> discriminatorKeys(List<TopicMatcherConfig> tagging) {
        Set<PreviewSuggester.DKey> keys = new HashSet<>();
        for (TopicMatcherConfig r : tagging) {
            if (r.labelFrom() == LabelFrom.FIRST_KEY) {
                keys.add(new PreviewSuggester.DKey("value", null, PreviewSuggester.FIRST_KEY));
            } else if (r.labelFrom() == LabelFrom.VALUE && r.idSource() != null) {
                String expression = switch (r.idSource()) {
                    case KEY -> null;
                    case HEADER -> r.idExpression() == null ? null : r.idExpression().trim();
                    case VALUE -> PreviewSuggester.normalisePath(r.idExpression());
                };
                keys.add(new PreviewSuggester.DKey(r.idSource().getValue(), expression, PreviewSuggester.VALUE));
            }
        }
        return keys;
    }

    /** Supplied messages (no stored view), no tagging rules. */
    Evaluated evaluate(TopicIndexPlan candidate, List<KafkaMessage> messages) {
        return evaluate(candidate, messages.stream().map(m -> new PreviewSampler.SampledMessage(m, null, null, false)).toList(),
                new CancelToken());
    }

    /** Evaluates in order until done, the budget runs out (checked before each message) or {@code token} is cancelled. */
    Evaluated evaluate(TopicIndexPlan candidate, List<PreviewSampler.SampledMessage> messages, CancelToken token) {
        return evaluate(candidate, messages, List.of(), token, null);
    }

    /** As {@link #evaluate(TopicIndexPlan, List, CancelToken)}, labelling each message with {@code tagging}. */
    Evaluated evaluate(TopicIndexPlan candidate, List<PreviewSampler.SampledMessage> messages, List<TopicMatcherConfig> tagging,
                       CancelToken token) {
        return evaluate(candidate, messages, tagging, token, null);
    }

    /**
     * {@code tagging}: the (draft) tagging rules, labelled with {@link TaggingLabels#label} over the message's one parse;
     * {@code suggester} (optional) receives each evaluated message with the candidate's id for its type.
     */
    Evaluated evaluate(TopicIndexPlan candidate, List<PreviewSampler.SampledMessage> messages, List<TopicMatcherConfig> tagging,
                       CancelToken token, PreviewSuggester.Accumulator suggester) {
        return evaluate(candidate, messages, tagging, token, suggester, null);
    }

    /** As above; {@code discriminators} (optional) receives each evaluated message with its stored type. */
    Evaluated evaluate(TopicIndexPlan candidate, List<PreviewSampler.SampledMessage> messages, List<TopicMatcherConfig> tagging,
                       CancelToken token, PreviewSuggester.Accumulator suggester,
                       PreviewSuggester.Discriminators discriminators) {
        long start = clock.millis();
        long budgetMs = budget.toMillis();
        boolean timedOut = false;
        List<MessageResult> results = new ArrayList<>(messages.size());
        Map<String, TreeMap<Integer, Long>> hits = new TreeMap<>();
        TreeMap<Integer, Long> typeHits = new TreeMap<>();
        Map<String, Long> skips = new TreeMap<>();
        for (PreviewSampler.SampledMessage s : messages) {
            if (token.isCancelled()) throw superseded();
            if (clock.millis() - start >= budgetMs) {
                timedOut = true;
                break;
            }
            KafkaMessage m = s.message();
            ParsedValue parsed = new ParsedValue(m.value());
            // ALL with a cadence of 1: every later matcher runs, so every conflict in the sample is reported
            MessageIndexer.Evaluation ev = indexer.evaluate(m, parsed, candidate,
                    JoxetteProperties.Index.ConflictCheck.ALL, 1, true, null);
            Map<String, String> entities = new TreeMap<>();
            Map<String, Long> matched = new TreeMap<>();
            Map<String, Integer> winners = new TreeMap<>();
            ev.winners().forEach((type, w) -> {
                hits.computeIfAbsent(type, t -> new TreeMap<>()).merge(w.ordinal(), 1L, Long::sum);
                entities.put(type, w.id());
                winners.put(type, w.ordinal());
                if (w.matcher().id() != null) matched.put(type, w.matcher().id().longValue());
            });
            // the router's own labelling (one parse, never logs values): preview and ingest cannot diverge
            TaggingLabels.Result label = TaggingLabels.label(extractor, m, parsed, tagging, false);
            if (label != null) typeHits.merge(label.ordinal(), 1L, Long::sum);
            IndexedMetadata md = ev.metadata();
            Map<String, Object> fields = md == null ? Map.of() : md.jsonFields();
            List<String> skipped = md == null ? List.of() : md.skipped();
            Map<String, String> fieldIssues = new TreeMap<>();
            if (md != null) md.issues().forEach((f, issue) -> fieldIssues.put(f, issue.tag()));
            skipped.forEach(f -> skips.merge(f, 1L, Long::sum));
            StoredView stored = s.recorded() ? new StoredView(s.storedMessageType(), null) : null;
            results.add(new MessageResult(m.partition(), m.offset(), Instant.ofEpochMilli(m.timestampMs()), entities,
                    matched, fields, skipped, ev.conflicts().stream()
                    .map(c -> new ConflictView(c.entityType(), c.winnerOrdinal(), c.winnerId(), c.ordinal(), c.id()))
                    .toList(), ev.indexFailed(), winners, stored, s.storedIn(), label == null ? null : label.label(),
                    label == null ? null : label.ordinal(), fieldIssues));
            if (suggester != null) {
                String type = suggester.type();
                String group = s.storedMessageType() == null ? PreviewSuggester.NO_TYPE : s.storedMessageType();
                suggester.add(m, parsed, group, entities.get(type), winners.get(type));
            }
            if (discriminators != null) discriminators.add(m, parsed, s.storedMessageType());
        }
        List<MatcherHits> matcherHits = new ArrayList<>();
        hits.forEach((type, byOrdinal) -> byOrdinal.forEach((ordinal, n) -> matcherHits.add(new MatcherHits(type, ordinal, n))));
        List<TypeHits> typeHitList = new ArrayList<>(typeHits.size());
        typeHits.forEach((ordinal, n) -> typeHitList.add(new TypeHits(ordinal, n)));
        return new Evaluated(results, matcherHits, skips, timedOut, budgetMs - (clock.millis() - start), typeHitList);
    }

    /**
     * Non-fatal: the write's 409 conditions for the candidate's fields (type stability, sibling types; same context as
     * {@code PUT …/index/fields}) and entity rules on a topic whose mode writes no entity rows.
     */
    private List<Warning> warnings(String topic, TopicConfig tc, TopicIndexPlan candidate) throws SQLException {
        List<Warning> out = new ArrayList<>();
        if (!tc.mode().writesEntities() && !candidate.entities().isEmpty()) {
            out.add(new Warning("entities", "topic '" + topic + "' has mode " + tc.mode().getValue()
                    + ", which writes no entity rows: ingest routes none of the candidate's entity types "
                    + candidate.entityTypes() + " from it"));
        }
        for (IndexValidation.Conflict c : IndexValidation.conflicts(candidate.fields(),
                IndexValidation.context(topic, config, index, properties))) {
            out.add(new Warning("fields." + c.field(), c.reason()));
        }
        return out;
    }

    /** What ingest routes for the topic now, from the stored config (the router's own builder rules). */
    private List<TopicIndexPlan.EntityRule> storedRules(String topic, TopicConfig tc) throws SQLException {
        List<TopicIndexPlan.EntityRule> rules = new ArrayList<>();
        if (!tc.mode().writesEntities()) return rules;
        for (EntityTypeConfig etc : config.listEntityTypes()) {
            for (EntitySourceConfig src : config.listSources(etc.entityType())) {
                if (src.topic().equals(topic)) rules.add(new TopicIndexPlan.EntityRule(etc.entityType(), src.matchers()));
            }
        }
        return rules;
    }

    private TopicIndexPlan candidate(String topic, TopicConfig tc, PreviewRequest req, List<TopicIndexPlan.EntityRule> stored)
            throws SQLException {
        List<IndexedFieldConfig> fields;
        if (req.fields() == null) {
            fields = index.listFields(topic);
        } else {
            if (req.fields().stream().anyMatch(f -> f == null)) {
                throw ValidationException.field("fields", "must not contain null entries");
            }
            fields = req.fields().stream().map(TopicIndexController::toField).toList();
        }
        Map<String, List<EntitySourceConfig.MatcherConfig>> rules = new TreeMap<>();
        for (TopicIndexPlan.EntityRule r : stored) rules.put(r.entityType(), r.matchers());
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
                List<EntitySourceConfig.MatcherConfig> matchers = new ArrayList<>(list.size());
                for (int i = 0; i < list.size(); i++) {
                    PreviewMatcher p = list.get(i);
                    try {
                        matchers.add(new EntitySourceConfig.MatcherConfig(p.id(), null, p.messageType(), source(p.idSource()),
                                p.idExpression()));
                    } catch (ValidationException ve) {
                        throw ValidationException.at("entities." + type + "[" + i + "].idSource", ve);
                    }
                }
                validateIndexed(type, matchers);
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
        for (int i = 0; i < matchers.size(); i++) {
            EntitySourceConfig.MatcherConfig m = matchers.get(i);
            if (m.id() == null) continue;
            String field = "entities." + type + "[" + i + "].id";
            if (!own.contains(m.id())) {
                throw ValidationException.field(field, "matcher id " + m.id() + " does not belong to " + type + "/" + topic);
            }
            if (!listed.add(m.id())) {
                throw ValidationException.field(field, "matcher id " + m.id() + " is listed more than once");
            }
        }
    }

    /** {@link ConfigRepository#validateMatchers} with the error's {@code field} naming the list position (spec 5.4). */
    private static void validateIndexed(String type, List<EntitySourceConfig.MatcherConfig> matchers) {
        String at = "entities." + type;
        try {
            if (matchers.size() > ConfigRepository.MAX_MATCHERS_PER_SOURCE) ConfigRepository.validateMatchers(matchers);
        } catch (ValidationException e) {
            throw ValidationException.at(at, e);
        }
        for (int i = 0; i < matchers.size(); i++) {
            try {
                ConfigRepository.validateEntry(matchers.get(i));
            } catch (ValidationException e) {
                throw ValidationException.at(at + "[" + i + "]." + e.errors().getFirst().get("field"), e);
            }
        }
        int duplicate = ConfigRepository.duplicateOf(matchers);
        if (duplicate >= 0) {
            try {
                ConfigRepository.validateMatchers(matchers);
            } catch (ValidationException e) {
                boolean key = matchers.get(duplicate).idSource() == IdSource.KEY;   // no expression to point at
                throw ValidationException.at(at + "[" + duplicate + "]" + (key ? "" : ".idExpression"), e);
            }
        }
    }

    /**
     * The draft tagging rules (spec 9.2), validated as {@code PUT …/matchers} validates its body, with errors naming
     * {@code messageTypes[<i>].<field>} (spec 5.4); omitted: the stored rules (what ingest labels with now).
     */
    private List<TopicMatcherConfig> taggingCandidate(String topic, PreviewRequest req) throws SQLException {
        List<PreviewTaggingRule> draft = req.messageTypes();
        if (draft == null) return config.listTopicMatchers(topic);
        if (draft.stream().anyMatch(p -> p == null)) throw ValidationException.field("messageTypes", "must not contain null entries");
        if (draft.size() > ConfigRepository.MAX_TAGGING_RULES) {
            throw ValidationException.field("messageTypes", "at most " + ConfigRepository.MAX_TAGGING_RULES + " tagging rules per topic");
        }
        List<TopicMatcherConfig> rules = new ArrayList<>(draft.size());
        for (int i = 0; i < draft.size(); i++) {
            PreviewTaggingRule p = draft.get(i);
            try {
                TopicMatcherConfig r = ConfigRepository.normalizeTaggingRule(new TopicMatcherConfig(topic, p.id(), i,
                        p.messageType(), LabelFrom.fromWire(p.labelFrom()), taggingSource(p.idSource()), p.idExpression()));
                ConfigRepository.validateTaggingRule(r);
                rules.add(r);
            } catch (ValidationException e) {
                throw ValidationException.at("messageTypes[" + i + "]." + e.errors().getFirst().get("field"), e);
            }
        }
        checkTaggingIds(topic, rules);
        int duplicate = ConfigRepository.taggingDuplicateOf(rules);
        if (duplicate >= 0) {
            try {
                ConfigRepository.validateTaggingRules(rules);
            } catch (ValidationException e) {
                // key-sourced and firstKey rules have no expression to point at: the duplicate is the whole entry
                TopicMatcherConfig d = rules.get(duplicate);
                boolean expression = d.idSource() != IdSource.KEY && d.labelFrom() != LabelFrom.FIRST_KEY;
                throw ValidationException.at("messageTypes[" + duplicate + "]" + (expression ? ".idExpression" : ""), e);
            }
        }
        return rules;
    }

    /** A draft's ids must be the topic's own stored rules, each listed once (as {@code PUT …/matchers} checks). */
    private void checkTaggingIds(String topic, List<TopicMatcherConfig> rules) throws SQLException {
        if (rules.stream().allMatch(r -> r.id() == null)) return;
        Set<Integer> own = new HashSet<>();
        for (TopicMatcherConfig r : config.listTopicMatchers(topic)) own.add(r.id());
        Set<Integer> listed = new HashSet<>();
        for (int i = 0; i < rules.size(); i++) {
            Integer id = rules.get(i).id();
            if (id == null) continue;
            String field = "messageTypes[" + i + "].id";
            if (!own.contains(id)) throw ValidationException.field(field, "rule id " + id + " does not belong to topic " + topic);
            if (!listed.add(id)) throw ValidationException.field(field, "rule id " + id + " is listed more than once");
        }
    }

    /** As the tagging write: a missing source is a 400, never defaulted (the entity-matcher preview defaults to value). */
    private static IdSource taggingSource(String raw) {
        if (raw == null) throw ValidationException.field("idSource", "is required (key, value or header)");
        return source(raw);
    }

    private static IdSource source(String raw) {
        try {
            return raw == null ? IdSource.VALUE : IdSource.fromValue(raw);
        } catch (IllegalArgumentException e) {
            throw ValidationException.field("idSource", "must be key, value or header (got '" + raw + "')");
        }
    }

    private static List<PreviewSampler.SampledMessage> supplied(String topic, List<PreviewMessage> messages) {
        if (messages.size() > MAX_MESSAGES) throw ValidationException.field("messages", "at most " + MAX_MESSAGES);
        List<PreviewSampler.SampledMessage> out = new ArrayList<>(messages.size());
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
            out.add(new PreviewSampler.SampledMessage(new KafkaMessage(topic, 0, i, now, p.key(),
                    p.value() == null ? null : p.value().getBytes(StandardCharsets.UTF_8), headers), null, null, false));
        }
        return out;
    }

    /**
     * The sample source of {@code topic}: its general table, or for an entity_only topic (no general table) the entity
     * tables of the types it is routed to now ({@code stored}, the stored rules); only messages that matched an entity
     * when recorded are there, and rows in a type the topic no longer feeds are not sampled.
     */
    PreviewSampler.Source source(String topic, TopicConfig tc, List<TopicIndexPlan.EntityRule> stored) {
        if (tc.mode() == TopicMode.ENTITY_ONLY) {
            return PreviewSampler.Source.entity(topic, stored.stream().map(TopicIndexPlan.EntityRule::entityType).toList());
        }
        try {
            return PreviewSampler.Source.general(topic);
        } catch (IllegalArgumentException e) {
            // a topic name that normalizes to no table name: a 400, never a 500
            throw ValidationException.field("messages", "topic '" + topic + "' has no general cassette to sample; supply messages");
        }
    }

    /** The kind of {@link #source}: {@code general} or {@code entity} (a sampleId is bound to it). */
    static String sourceKind(TopicConfig tc) {
        return tc.mode() == TopicMode.ENTITY_ONLY ? "entity" : "general";
    }

    /** The spec of a sampling request: spread, window and size (also the sample cache's key part). */
    record SampleSpec(String spread, Instant from, Instant to, int sample) {
        String key(String sourceKind) {
            return sourceKind + "|" + spread + "|" + from + "|" + to + "|" + sample;
        }
    }

    SampleSpec spec(PreviewRequest req) {
        String spread = req.spread() == null ? SPREAD_NEWEST : req.spread();
        if (!spread.equals(SPREAD_NEWEST) && !spread.equals(SPREAD_EVEN)) {
            throw ValidationException.field("spread", "must be newest or even (got '" + spread + "')");
        }
        int sample = req.sample() == null ? DEFAULT_SAMPLE : req.sample();
        if (sample < 1 || sample > MAX_SAMPLE) throw ValidationException.field("sample", "must be between 1 and " + MAX_SAMPLE);
        checkBound("from", req.from());
        checkBound("to", req.to());
        boolean window = req.from() != null || req.to() != null;
        if (window && (req.from() == null || req.to() == null || !req.from().isBefore(req.to()))) {
            throw ValidationException.field("from", "from and to (from < to) are both required when either is set");
        }
        if (spread.equals(SPREAD_EVEN) && !window) {
            throw ValidationException.field("from", "from and to are required for spread even");
        }
        return new SampleSpec(spread, req.from(), req.to(), sample);
    }

    private static void checkBound(String field, Instant t) {
        if (t != null && (t.isBefore(MIN_BOUND) || t.isAfter(MAX_BOUND))) {
            throw ValidationException.field(field, "must be between " + MIN_BOUND + " and " + MAX_BOUND + " (got " + t + ")");
        }
    }

    /** The one dispatch on the spread (the session's shared sampling uses it too, Task P1-9). */
    PreviewSampler.Sample sampleWith(PreviewSampler.Source source, SampleSpec spec, Deadline deadline, CancelToken token) {
        return spec.spread().equals(SPREAD_EVEN)
                ? sampler.even(source, spec.from(), spec.to(), spec.sample(), deadline, token)
                : sampler.newest(source, spec.from(), spec.to(), spec.sample(), deadline, token);
    }
}
