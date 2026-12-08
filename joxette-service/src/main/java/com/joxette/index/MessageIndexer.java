package com.joxette.index;

import com.joxette.config.JoxetteProperties;
import com.joxette.management.EntitySourceConfig;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.KafkaMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;

/**
 * Evaluates one message against a {@link TopicIndexPlan} on one shared parse (spec 5.3–5.5): per entity type the
 * matchers run in ordinal order and the first present id wins; later matchers run for the conflict check per the
 * configured mode (in {@code all}, expensive value matchers only on the sampled cadence); with {@code withMetadata}
 * the indexed fields are extracted and the {@link IndexedMetadata} built,
 * including the winning matchers' ids ({@code matched}).
 *
 * <p>One message can never fail its batch: a matcher that throws, however unexpectedly, is a failed extraction (skipped,
 * reported while its type has no winner, exactly as today), and a metadata build that throws leaves the message
 * routed but metadata-less ({@link Evaluation#indexFailed()}), with a WARN at most once a minute per topic.
 */
public final class MessageIndexer {

    private static final Logger log = LoggerFactory.getLogger(MessageIndexer.class);
    private static final long FAILURE_WARN_INTERVAL_NANOS = TimeUnit.MINUTES.toNanos(1);

    public record Winner(int ordinal, String id, EntitySourceConfig.MatcherConfig matcher) {}

    public record Conflict(String entityType, int winnerOrdinal, String winnerId, int ordinal, String id) {}

    /**
     * {@code metadata} is null when not asked for, when the plan is empty, or when building it threw
     * ({@code indexFailed}: the message is still routed by {@code winners} and recorded with NULL metadata).
     */
    public record Evaluation(Map<String, Winner> winners, List<Conflict> conflicts, IndexedMetadata metadata,
                             boolean indexFailed) {
        public Evaluation(Map<String, Winner> winners, List<Conflict> conflicts, IndexedMetadata metadata) {
            this(winners, conflicts, metadata, false);
        }
    }

    /** Called for a matcher that threw while its type had no winner yet (today's logged failures). */
    @FunctionalInterface
    public interface FailureListener {
        void failed(String entityType, EntitySourceConfig.MatcherConfig matcher, String reason);
    }

    private final EntityIdExtractor extractor;
    /** False for the preview: a failed build is reported per message there, never logged. */
    private final boolean warnOnIndexFailure;
    /** topic → System.nanoTime() of its last index-failure WARN. */
    private final ConcurrentMap<String, Long> lastFailureWarn = new ConcurrentHashMap<>();

    public MessageIndexer(EntityIdExtractor extractor) {
        this(extractor, true);
    }

    /** {@code warnOnIndexFailure=false}: a metadata build that throws is only flagged ({@link Evaluation#indexFailed()}). */
    public MessageIndexer(EntityIdExtractor extractor, boolean warnOnIndexFailure) {
        this.extractor = extractor;
        this.warnOnIndexFailure = warnOnIndexFailure;
    }

    public Evaluation evaluate(KafkaMessage message, ParsedValue parsed, TopicIndexPlan plan,
                               JoxetteProperties.Index.ConflictCheck check, int sampleEvery,
                               boolean withMetadata, FailureListener failures) {
        // spec 5.4: the sampled cadence; in `all` mode it still gates later matchers that are expensive to evaluate
        boolean onCadence = Math.floorMod(message.offset(), Math.max(1, sampleEvery)) == 0;
        Map<String, Winner> winners = new LinkedHashMap<>();
        List<Conflict> conflicts = new ArrayList<>(0);
        for (TopicIndexPlan.EntityRule rule : plan.entities()) {
            Winner winner = null;
            List<EntitySourceConfig.MatcherConfig> matchers = rule.matchers();
            for (int i = 0; i < matchers.size(); i++) {
                if (winner != null && check == JoxetteProperties.Index.ConflictCheck.OFF) break;
                EntitySourceConfig.MatcherConfig m = matchers.get(i);
                if (winner != null && !checkLater(check, onCadence, m)) continue;
                boolean deciding = winner == null;
                EntityIdExtractor.Extraction ex = extract(message, parsed, m, deciding && failures != null);
                if (ex.failed()) {
                    if (deciding && failures != null) failures.failed(rule.entityType(), m, ex.failureReason());
                    continue;
                }
                if (ex.value().isEmpty()) continue;
                String id = ex.value().get();
                if (deciding) {
                    winner = new Winner(i, id, m);
                    winners.put(rule.entityType(), winner);
                } else if (!id.equals(winner.id())) {
                    conflicts.add(new Conflict(rule.entityType(), winner.ordinal(), winner.id(), i, id));
                }
            }
        }
        if (!withMetadata || plan.isEmpty()) {
            return new Evaluation(winners, conflicts, null);
        }
        try {
            return new Evaluation(winners, conflicts, metadata(message, parsed, plan, winners));
        } catch (RuntimeException e) {
            if (warnOnIndexFailure) warnIndexFailure(message, e);
            return new Evaluation(winners, conflicts, null, true);
        }
    }

    /**
     * Whether a later (non-deciding) matcher runs for the conflict check. {@code all}: a key, header or simple-path value
     * matcher (one lookup on the shared parse) always; any other value matcher (deep scan, filter, function: a re-parse
     * and a walk) only on the sampled cadence. {@code sampled}: every matcher on the cadence only.
     */
    private boolean checkLater(JoxetteProperties.Index.ConflictCheck check, boolean onCadence,
                               EntitySourceConfig.MatcherConfig m) {
        return switch (check) {
            case ALL -> onCadence || extractor.isTreeEvaluable(m.idSource(), m.idExpression());
            case SAMPLED -> onCadence;
            case OFF -> false;
        };
    }

    /** The extractor catches what it expects; anything else is a failed extraction too, never an exception. */
    private EntityIdExtractor.Extraction extract(KafkaMessage message, ParsedValue parsed,
                                                 EntitySourceConfig.MatcherConfig m, boolean logFailures) {
        try {
            return extractor.extractDetailed(message, parsed, m.idSource(), m.idExpression(), logFailures);
        } catch (RuntimeException e) {
            // the reason goes to the FailureListener (the router's WARN); the stack trace is kept at DEBUG
            log.debug("Entity-id extraction threw unexpectedly for topic '{}' partition {} offset {} (source {}, "
                    + "expression '{}')", message.topic(), message.partition(), message.offset(), m.idSource(),
                    m.idExpression(), e);
            return new EntityIdExtractor.Extraction(Optional.empty(), true, e.toString());
        }
    }

    private static IndexedMetadata metadata(KafkaMessage message, ParsedValue parsed, TopicIndexPlan plan,
                                            Map<String, Winner> winners) {
        // entities and matched are filled from the same winner, so a matched type always has its entity id
        Map<String, String> entities = new TreeMap<>();
        Map<String, Long> matched = new TreeMap<>();
        winners.forEach((type, w) -> {
            entities.put(type, w.id());
            // spec 5.4: the winning matcher's stable id, never its ordinal or label
            if (w.matcher().id() != null) matched.put(type, w.matcher().id().longValue());
        });
        Map<String, Object> values = new LinkedHashMap<>();
        Map<String, FieldIssue> issues = new LinkedHashMap<>();
        for (IndexedFieldConfig f : plan.fields()) {
            FieldValue v = FieldExtractor.extract(f, message, parsed);
            if (v.value() != null) values.put(f.name(), v.value());
            if (v.issue() != null) issues.put(f.name(), v.issue());
        }
        return IndexedMetadata.of(plan, entities, matched, values, issues);
    }

    private void warnIndexFailure(KafkaMessage message, RuntimeException e) {
        long now = System.nanoTime();
        boolean[] warn = {false};
        lastFailureWarn.compute(message.topic(), (topic, last) -> {
            if (last != null && now - last < FAILURE_WARN_INTERVAL_NANOS) return last;
            warn[0] = true;
            return now;
        });
        if (warn[0]) {
            log.warn("Metadata index build failed for topic '{}' partition {} offset {}; the message is recorded "
                            + "without metadata (further failures on this topic are not logged for a minute)",
                    message.topic(), message.partition(), message.offset(), e);
        }
    }
}
