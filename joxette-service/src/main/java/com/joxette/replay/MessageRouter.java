package com.joxette.replay;

import com.joxette.config.JoxetteProperties;
import com.joxette.management.RuleListVersion;
import com.joxette.index.ConflictReporter;
import com.joxette.index.IndexConfigRepository;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.MessageIndexer;
import com.joxette.index.ParsedValue;
import com.joxette.index.TopicIndexPlan;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig;
import com.joxette.management.EntityTypeConfig;
import com.joxette.management.IdSource;
import com.joxette.management.TopicMatcherConfig;
import com.joxette.management.TopicMode;
import com.joxette.metrics.JoxetteMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.DependsOn;
import org.springframework.stereotype.Component;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

/**
 * Routes each {@link KafkaMessage} to its target cassette destinations based
 * on configuration loaded from the {@link ConfigRepository} (DuckDB).
 *
 * <h2>Routing model</h2>
 * <p>Each entity type has one or more source-topic mappings.  Each source
 * mapping has a list of {@link EntitySourceConfig.MatcherConfig}s — one per
 * message variant that can carry the entity's ID (e.g. a {@code fixture}
 * entity may be referenced by {@code marketSet}, {@code resultSet},
 * {@code coverage}, etc. messages, all on the same topic).
 *
 * <p>Each topic carries a {@link TopicIndexPlan}: its entity rules (types sorted by
 * name, matchers in {@code ordinal} order) and indexed fields. Per message the value
 * is parsed at most once ({@link ParsedValue}) and evaluated by {@link MessageIndexer}:
 * per entity type the first matcher that yields an ID wins and produces an
 * {@link EntityRoute} carrying its {@code messageType} (an unlabelled matcher takes
 * the general row's label); later matchers run only for the conflict check
 * ({@code joxette.index.conflict-check}), which never changes routing. With
 * {@code joxette.index.enabled} the same evaluation builds the message's
 * {@link RouteDecision#metadata()}. Recorders route a batch through one
 * {@link #snapshot()}, so one batch sees one config.
 *
 * <h2>General-cassette routing</h2>
 * <p>Enabled when:
 * <ul>
 *   <li>the topic-level mode is {@code "general"} or {@code "both"}, OR</li>
 *   <li>any matching source mapping has mode {@code "both"}.</li>
 * </ul>
 *
 * <h2>Bucket assignment</h2>
 * <p>{@code bucket = Math.floorMod(hash(entityType, entityId), buckets)}.
 *
 * <h2>Config lifecycle</h2>
 * <p>Routing tables are loaded from the DB once at startup via
 * {@link #reload()}.  Call {@link #reload()} again after any REST API change
 * to entity types or source mappings (e.g. from {@code EntityController}).
 */
@Component
@DependsOn("managementConfigRepository")
public class MessageRouter {

    private static final Logger log = LoggerFactory.getLogger(MessageRouter.class);

    /** At most one plan WARN (failure, member cap) per topic per interval (reloads can come in bursts). */
    private static final long PLAN_WARN_INTERVAL_NANOS = TimeUnit.MINUTES.toNanos(10);

    private final ConfigRepository configRepo;
    private final EntityIdExtractor extractor;
    private final JoxetteMetrics metrics;
    /** Null in unit tests built with the 3-arg constructor: no indexed fields, no stamp registry. */
    private final IndexConfigRepository indexRepo;
    private final JoxetteProperties.Index index;
    private final MessageIndexer indexer;
    private final ConflictReporter conflicts;
    private final List<Runnable> reloadListeners = new CopyOnWriteArrayList<>();
    /** kind + topic → System.nanoTime() of its last plan WARN. */
    private final ConcurrentMap<String, Long> lastPlanWarn = new ConcurrentHashMap<>();
    /**
     * stamp → canonical config of every registration confirmed in this process. Stamps are never deleted from the
     * registry, so a confirmed one needs no INSERT + SELECT on the next reload. Guarded by {@code this} (reload()).
     */
    private final Map<String, String> confirmedStamps = new HashMap<>();
    /** Stamps marked written ({@code IndexConfigRepository#markStampWritten}) in this process. Guarded by {@code this}. */
    private final java.util.Set<String> markedStamps = new java.util.HashSet<>();

    /** Snapshot of routing state, replaced atomically on reload(). */
    private volatile RoutingTables tables;

    public MessageRouter(ConfigRepository configRepo, EntityIdExtractor extractor, JoxetteMetrics metrics) {
        this(configRepo, extractor, metrics, null, new JoxetteProperties());
    }

    // Constructor injection of IndexConfigRepository guarantees its @PostConstruct bootstrap seeding completes before the
    // first reload(); don't make this dependency lazy.
    @Autowired
    public MessageRouter(ConfigRepository configRepo, EntityIdExtractor extractor, JoxetteMetrics metrics,
                         IndexConfigRepository indexRepo, JoxetteProperties properties) {
        this.configRepo = configRepo;
        this.extractor  = extractor;
        this.metrics    = metrics;
        this.indexRepo  = indexRepo;
        this.index      = properties.getIndex();
        this.indexer    = new MessageIndexer(extractor);
        this.conflicts  = new ConflictReporter(metrics, index.getConflictWarnInterval());
        try {
            reload();
        } catch (SQLException e) {
            log.warn("MessageRouter: initial config load from DB failed ({}); starting with empty routing tables", e.getMessage());
            this.tables = RoutingTables.EMPTY;
        }
    }

    /** Whether writers fill the metadata index (joxette.index.enabled). */
    public boolean indexEnabled() {
        return index.isEnabled();
    }

    /** Runs after every successful reload (readers drop their cached stamp registry). */
    public void addReloadListener(Runnable listener) {
        reloadListeners.add(listener);
    }

    /**
     * Reloads all routing configuration from the database. The new tables, including each topic's
     * {@link TopicIndexPlan}, are built fully, every non-empty plan's stamp is registered (spec 7.3), and only then is
     * the snapshot published: a stamp always exists in the registry before any row carries it.
     *
     * <p>Per topic, not per reload: a topic whose plan cannot be built (e.g. an entity type the index cannot name) or
     * whose stamp cannot be registered (a collision, a failed insert) routes exactly as before, records NULL metadata,
     * and is counted ({@code joxette.index.plan.failures}) with a rate-limited WARN; every other topic reloads normally.
     *
     * @throws SQLException if reading the routing or field config fails; the previous snapshot then stays
     */
    public synchronized void reload() throws SQLException {
        Map<String, TopicMode> topicModes = new HashMap<>();
        for (var tc : configRepo.listTopics()) {
            topicModes.put(tc.topic(), tc.mode());
        }

        Map<String, Integer> entityBuckets = new HashMap<>();
        for (EntityTypeConfig etc : configRepo.listEntityTypes()) {
            entityBuckets.put(etc.entityType(), etc.buckets());
        }

        Map<String, List<EntitySourceEntry>> topicSourceEntries = new HashMap<>();
        for (EntityTypeConfig etc : configRepo.listEntityTypes()) {
            for (EntitySourceConfig src : configRepo.listSources(etc.entityType())) {
                topicSourceEntries
                        .computeIfAbsent(src.topic(), k -> new ArrayList<>())
                        .add(new EntitySourceEntry(etc.entityType(), src.mode(), src.matchers()));
            }
        }

        Map<String, List<TopicMatcherConfig>> topicMatchers = new HashMap<>();
        for (TopicMatcherConfig m : configRepo.listAllTopicMatchers()) {
            topicMatchers.computeIfAbsent(m.topic(), k -> new ArrayList<>()).add(m);
        }

        Map<String, List<IndexedFieldConfig>> fields = indexRepo == null ? Map.of() : indexRepo.listAllFields();
        Set<String> planTopics = new TreeSet<>(topicModes.keySet());
        planTopics.addAll(topicSourceEntries.keySet());
        planTopics.addAll(fields.keySet());
        Map<String, TopicIndexPlan> routing = new HashMap<>();
        Map<String, TopicIndexPlan> plans = new HashMap<>();
        for (String topic : planTopics) {
            List<TopicIndexPlan.EntityRule> rules = new ArrayList<>();
            if (topicModes.getOrDefault(topic, TopicMode.GENERAL).writesEntities()) {
                for (EntitySourceEntry e : topicSourceEntries.getOrDefault(topic, List.of())) {
                    rules.add(new TopicIndexPlan.EntityRule(e.entityType(), e.matchers()));
                }
            }
            TopicIndexPlan plan;
            try {
                plan = TopicIndexPlan.build(topic, rules, fields.getOrDefault(topic, List.of()));
            } catch (RuntimeException e) {
                planFailure(topic, "invalid", e.getMessage());
                routing.put(topic, routingOnly(topic, rules));
                continue;
            }
            if (plan.members() > index.getMaxMembers() && planWarnDue("members", topic)) {
                log.warn("MessageRouter: topic '{}' has {} metadata members (entity types + fields), over joxette.index.max-members={} "
                        + "(not logged again for this topic for 10 minutes)", topic, plan.members(), index.getMaxMembers());
            }
            // registered whatever the switch says; marked written only while the index is enabled (the scrubs key on it)
            boolean writing = index.isEnabled();
            if (indexRepo != null && !plan.isEmpty() && (!plan.canonicalConfig().equals(confirmedStamps.get(plan.stamp()))
                    || writing && !markedStamps.contains(plan.stamp()))) {
                try {
                    indexRepo.registerStamp(plan.stamp(), plan.topic(), plan.canonicalConfig());
                    if (writing) indexRepo.markStampWritten(plan.stamp());
                    confirmedStamps.put(plan.stamp(), plan.canonicalConfig());
                    if (writing) markedStamps.add(plan.stamp());
                } catch (SQLException | RuntimeException e) {
                    planFailure(topic, "stamp", e.getMessage());
                    routing.put(topic, plan);
                    continue;
                }
            }
            routing.put(topic, plan);
            plans.put(topic, plan);
        }

        Set<String> pinTopics = new TreeSet<>(planTopics);
        pinTopics.addAll(topicMatchers.keySet());
        Map<String, TopicPin> pins = new HashMap<>();
        for (String topic : pinTopics) {
            pins.put(topic, buildPin(topic, topicModes, entityBuckets, topicSourceEntries, topicMatchers, fields, plans));
        }

        this.tables = new RoutingTables(
                Map.copyOf(topicModes),
                Map.copyOf(entityBuckets),
                Map.copyOf(topicSourceEntries),
                Map.copyOf(topicMatchers),
                Map.copyOf(routing),
                Map.copyOf(plans),
                Map.copyOf(pins),
                (this.tables == null ? 0L : this.tables.generation()) + 1);
        for (Runnable listener : reloadListeners) {
            // a throwing listener must not escape reload(): the config watcher actors calling it would stop
            try {
                listener.run();
            } catch (RuntimeException e) {
                log.warn("MessageRouter: reload listener {} failed; the new routing tables are published anyway", listener, e);
            }
        }

        log.info("MessageRouter: loaded {} topic mode(s), {} entity source mapping(s), {} topic matcher(s), {} indexed topic(s)",
                topicModes.size(),
                topicSourceEntries.values().stream().mapToInt(List::size).sum(),
                topicMatchers.values().stream().mapToInt(List::size).sum(),
                plans.values().stream().filter(p -> !p.isEmpty()).count());
    }

    /** A topic's routing inputs as of one routing generation (see {@link RoutingSnapshot#pinnable}). */
    /** A {@link RouteDecision} plus the entity types whose winning matcher is unnamed (inherits the general label). */
    public record DetailedRoute(RouteDecision decision, Set<String> unnamedWinners) {}

    public record TopicPin(long generation, String mode, String stamp, Map<String, Integer> bucketCounts,
                           Map<String, String> versions) {}

    private TopicPin buildPin(String topic, Map<String, TopicMode> modes, Map<String, Integer> buckets,
                              Map<String, List<EntitySourceEntry>> sources, Map<String, List<TopicMatcherConfig>> tagging,
                              Map<String, List<IndexedFieldConfig>> fields, Map<String, TopicIndexPlan> plans) {
        return buildPin(topic, modes, buckets, sources, tagging, fields, plans,
                this.tables == null ? 1L : this.tables.generation() + 1);
    }

    private static TopicPin buildPin(String topic, Map<String, TopicMode> modes, Map<String, Integer> buckets,
                                     Map<String, List<EntitySourceEntry>> sources,
                                     Map<String, List<TopicMatcherConfig>> tagging,
                                     Map<String, List<IndexedFieldConfig>> fields, Map<String, TopicIndexPlan> plans,
                                     long generation) {
        Map<String, Integer> bucketCounts = new TreeMap<>();
        Map<String, String> versions = new TreeMap<>();
        for (EntitySourceEntry e : sources.getOrDefault(topic, List.of())) {
            bucketCounts.put(e.entityType(), buckets.getOrDefault(e.entityType(), 0));
            versions.put("entity:" + e.entityType(), RuleListVersion.entityMatchers(e.matchers()));
        }
        versions.put("tagging", RuleListVersion.taggingRules(tagging.getOrDefault(topic, List.of())));
        versions.put("index", RuleListVersion.indexedFields(fields.getOrDefault(topic, List.of())));
        TopicIndexPlan plan = plans.get(topic);
        return new TopicPin(generation, modes.getOrDefault(topic, TopicMode.GENERAL).getValue(),
                plan == null || plan.isEmpty() ? null : plan.stamp(), Map.copyOf(bucketCounts), Map.copyOf(versions));
    }

    /**
     * The entity rules of a topic whose index plan can't be built, sorted by entity type like a built plan, without the
     * index's name validation: routing never depended on it. Never registered, never handed to a writer.
     */
    private static TopicIndexPlan routingOnly(String topic, List<TopicIndexPlan.EntityRule> rules) {
        List<TopicIndexPlan.EntityRule> sorted = rules.stream()
                .sorted(Comparator.comparing(TopicIndexPlan.EntityRule::entityType)).toList();
        return new TopicIndexPlan(topic, sorted, List.of(), null, null, null);
    }

    private void planFailure(String topic, String reason, String detail) {
        metrics.indexPlanFailures(topic, reason).increment();
        if (planWarnDue("failure", topic)) {
            log.warn("MessageRouter: metadata index plan for topic '{}' not usable ({}: {}); the topic routes as before "
                    + "and records without metadata (further failures for this topic are not logged for 10 minutes)",
                    topic, reason, detail);
        }
    }

    /** True at most once per {@code kind} and topic per {@link #PLAN_WARN_INTERVAL_NANOS}. */
    private boolean planWarnDue(String kind, String topic) {
        long now = System.nanoTime();
        boolean[] due = {false};
        lastPlanWarn.compute(kind + '\u0000' + topic, (k, last) -> {
            if (last != null && now - last < PLAN_WARN_INTERVAL_NANOS) return last;
            due[0] = true;
            return now;
        });
        return due[0];
    }

    /**
     * The generation of the published routing tables: 0 before the first reload, +1 per successful {@link #reload()}.
     * Compared as a lower bound (a batch routed under generation g saw at least the rules of reload g).
     */
    public long generation() {
        return tables.generation();
    }

    /** The current routing tables, fixed for one batch (spec 5.1): a reload never splits a batch across two configs. */
    public RoutingSnapshot snapshot() {
        return new RoutingSnapshot(tables);
    }

    /** One batch's view of the routing tables. Not thread-safe: use it from one thread. */
    public final class RoutingSnapshot {
        private final RoutingTables t;
        private long metadataNanos;

        private RoutingSnapshot(RoutingTables t) {
            this.t = t;
        }

        /** The routing generation this snapshot was taken at. */
        public long generation() {
            return t.generation();
        }

        /**
         * What the tables of this snapshot route {@code topic} by, consistent with {@link #generation()}: the topic's
         * mode, current stamp, bucket counts of the entity types it feeds and the rule-list versions
         * ({@code entity:<type>}, {@code tagging}, {@code index}). A topic without any config yields the empty values.
         */
        public TopicPin pinnable(String topic) {
            TopicPin pin = t.pins().get(topic);
            if (pin != null) return pin;
            return buildPin(topic, t.topicModes(), t.entityBuckets(), t.topicSourceEntries(), t.topicMatchers(),
                    Map.of(), t.plans(), t.generation());
        }

        public RouteDecision route(KafkaMessage message) {
            return route(message, new ParsedValue(message.value()));
        }

        /**
         * As {@link #route(KafkaMessage)}, also naming the entity types whose winning matcher has no label (their
         * {@code message_type} is the general row's label): re-route jobs need it for the scope rules (spec 11.2).
         */
        public DetailedRoute routeDetailed(KafkaMessage message) {
            Set<String> unnamed = new java.util.HashSet<>();
            RouteDecision d = MessageRouter.this.route(t, message, new ParsedValue(message.value()), this, unnamed);
            return new DetailedRoute(d, Set.copyOf(unnamed));
        }

        /** As {@link #route(KafkaMessage)} on a caller-supplied parse (tests use it to prove parse-once). */
        RouteDecision route(KafkaMessage message, ParsedValue parsed) {
            return MessageRouter.this.route(t, message, parsed, this);
        }

        /**
         * The topic's index plan in this snapshot: an empty plan for an unknown topic, or for one whose plan could not be
         * built or registered on the reload that made this snapshot.
         */
        public TopicIndexPlan plan(String topic) {
            TopicIndexPlan p = t.plans().get(topic);
            return p != null ? p : TopicIndexPlan.empty(topic);
        }

        /**
         * Whether the reload that made this snapshot built and registered a plan for {@code topic} (an empty one counts).
         * False for a topic whose plan failed (it routes without an index) or that this snapshot doesn't know.
         */
        public boolean hasPlan(String topic) {
            return t.plans().containsKey(topic);
        }

        /** Time spent building metadata in this snapshot's route() calls (joxette.index.build). */
        public long metadataNanos() {
            return metadataNanos;
        }
    }

    /**
     * Computes a {@link RouteDecision} for {@code message} on the current tables. Recorders route a whole batch through
     * one {@link #snapshot()} instead.
     */
    public RouteDecision route(KafkaMessage message) {
        return route(this.tables, message, new ParsedValue(message.value()), null);
    }

    private RouteDecision route(RoutingTables t, KafkaMessage message, ParsedValue parsed, RoutingSnapshot snapshot) {
        return route(t, message, parsed, snapshot, null);
    }

    private RouteDecision route(RoutingTables t, KafkaMessage message, ParsedValue parsed, RoutingSnapshot snapshot,
                                Set<String> unnamedWinners) {
        TopicMode topicMode = t.topicModes().getOrDefault(message.topic(), TopicMode.GENERAL);
        boolean routeToGeneral = topicMode.writesGeneral();
        if (topicMode.writesEntities()) {
            for (EntitySourceEntry entry : t.topicSourceEntries().getOrDefault(message.topic(), List.of())) {
                if (entry.mappingMode() == TopicMode.BOTH) routeToGeneral = true;   // per-mapping mode promotion
            }
        }
        TopicIndexPlan rules = t.routing().get(message.topic());
        TopicIndexPlan plan = t.plans().get(message.topic());
        boolean buildMetadata = index.isEnabled() && plan != null && !plan.isEmpty();
        MessageIndexer.Evaluation ev = null;
        if (rules != null && (!rules.entities().isEmpty() || buildMetadata)) {
            long start = buildMetadata ? System.nanoTime() : 0L;
            ev = indexer.evaluate(message, parsed, buildMetadata ? plan : rules, index.getConflictCheck(),
                    index.getConflictSampleEvery(), buildMetadata, (type, matcher, reason) -> {
                        log.warn("MessageRouter: entity-id extraction failed topic='{}' entityType='{}' " +
                                        "messageType='{}' source={} expression='{}': {}",
                                message.topic(), type, matcher.messageType(), matcher.idSource(), matcher.idExpression(), reason);
                        metrics.entityExtractionFailures(message.topic(), type).increment();
                    });
            if (buildMetadata && snapshot != null) snapshot.metadataNanos += System.nanoTime() - start;
            if (ev.indexFailed()) metrics.indexBuildFailures(message.topic()).increment();
            if (!ev.conflicts().isEmpty()) conflicts.report(message, ev.conflicts());
        }

        Label label = new Label(t, message, parsed, true);
        List<EntityRoute> entityRoutes = ev == null ? List.of() : routes(t, rules, ev, message, label, unnamedWinners);
        GeneralRoute generalRoute = routeToGeneral ? new GeneralRoute(label.get()) : null;
        if (generalRoute == null && entityRoutes.isEmpty()) {
            log.trace("No route for message topic='{}' partition={} offset={}",
                    message.topic(), message.partition(), message.offset());
        }
        return new RouteDecision(message, generalRoute, entityRoutes, ev == null ? null : ev.metadata());
    }

    /**
     * The entity types {@code topic} routes in the current tables, the live config readers compare a row's stamp with
     * (spec 8.3 attribution): empty when its mode doesn't write entities or it has no rules. Includes a topic whose
     * index plan failed (it still routes, with rules whose stamp isn't registered).
     */
    public Set<String> routedEntityTypes(String topic) {
        RoutingTables t = this.tables;
        TopicIndexPlan rules = t.routing().get(topic);
        if (!t.topicModes().getOrDefault(topic, TopicMode.GENERAL).writesEntities() || rules == null) return Set.of();
        return Set.copyOf(rules.entityTypes());
    }

    /**
     * The stamp {@code topic}'s rows are written with today (the live plan's), or null when the topic writes no index
     * metadata: no plan was built and registered for it, or the plan is empty. Readers use it for the {@code indexed}
     * hints (spec 8.4), since the newest registered stamp can be stale after a config revert or a failed plan.
     */
    public String currentStamp(String topic) {
        TopicIndexPlan plan = this.tables.plans().get(topic);
        return plan == null || plan.isEmpty() ? null : plan.stamp();
    }

    /**
     * The entity routes {@link #route} produces for {@code message}, without logging, counting failures or checking
     * conflicts. Read paths (the stream timeline) use it to attribute events with exactly the recorder's rules.
     */
    public List<EntityRoute> resolveEntityRoutes(KafkaMessage message) {
        RoutingTables t = this.tables;
        TopicMode topicMode = t.topicModes().getOrDefault(message.topic(), TopicMode.GENERAL);
        TopicIndexPlan rules = t.routing().get(message.topic());
        if (!topicMode.writesEntities() || rules == null || rules.entities().isEmpty()) return List.of();
        ParsedValue parsed = new ParsedValue(message.value());
        MessageIndexer.Evaluation ev = indexer.evaluate(message, parsed, rules, JoxetteProperties.Index.ConflictCheck.OFF,
                1, false, null);
        return routes(t, rules, ev, message, new Label(t, message, parsed, false), null);
    }

    /** @param unnamedWinners when non-null, collects the types whose winning matcher has no label */
    private static List<EntityRoute> routes(RoutingTables t, TopicIndexPlan rules, MessageIndexer.Evaluation ev,
                                            KafkaMessage message, Label label, Set<String> unnamedWinners) {
        List<EntityRoute> routes = new ArrayList<>();
        for (TopicIndexPlan.EntityRule rule : rules.entities()) {
            MessageIndexer.Winner w = ev.winners().get(rule.entityType());
            if (w == null) continue;
            // a matcher without a label (possible since matchers are keyed by id) takes the general row's label
            String messageType = w.matcher().messageType() != null ? w.matcher().messageType() : label.get();
            if (unnamedWinners != null && w.matcher().messageType() == null) unnamedWinners.add(rule.entityType());
            int bucketCount = t.entityBuckets().getOrDefault(rule.entityType(), 256);
            routes.add(new EntityRoute(rule.entityType(), w.id(), computeBucket(rule.entityType(), w.id(), bucketCount),
                    messageType, message.topic()));
        }
        return List.copyOf(routes);
    }

    /** The general row's label from the topic's tagging rules ({@link TaggingLabels}), computed at most once. */
    private final class Label {
        private final RoutingTables t;
        private final KafkaMessage message;
        private final ParsedValue parsed;
        private final boolean logFailures;
        private boolean computed;
        private String value;

        Label(RoutingTables t, KafkaMessage message, ParsedValue parsed, boolean logFailures) {
            this.t = t;
            this.message = message;
            this.parsed = parsed;
            this.logFailures = logFailures;
        }

        String get() {
            if (!computed) {
                computed = true;
                TaggingLabels.Result r = TaggingLabels.label(extractor, message, parsed,
                        t.topicMatchers().getOrDefault(message.topic(), List.of()), logFailures);
                value = r == null ? null : r.label();
            }
            return value;
        }
    }

    /**
     * Stable bucket assignment: {@code floorMod(hash(entityType, entityId), buckets)}.
     *
     * <p>Public because it is a read/write contract, not just a routing detail:
     * {@code bucket} is the entity table's DuckLake partition key, so every
     * per-entity read prunes to the partition this function names
     * (see {@code EntityReplayService.bucketPruningCondition}). Reader and writer
     * must derive the bucket the same way or reads silently miss rows.
     */
    public static int computeBucket(String entityType, String entityId, int buckets) {
        int hash = 31 * entityType.hashCode() + entityId.hashCode();
        return Math.floorMod(hash, buckets);
    }

    /** Internal transfer object grouping matchers for one (entity_type, topic) pair. */
    private record EntitySourceEntry(
            String entityType,
            TopicMode mappingMode,
            List<EntitySourceConfig.MatcherConfig> matchers) {}

    /**
     * Immutable snapshot of all routing tables, swapped atomically on reload. {@code routing}: per topic, the entity rules
     * the router applies (the topic's {@link TopicIndexPlan}, or for a topic whose plan could not be built, an
     * unvalidated routing-only one). {@code plans}: the usable index plans; a topic missing here records without metadata.
     */
    private record RoutingTables(
            Map<String, TopicMode> topicModes,
            Map<String, Integer> entityBuckets,
            Map<String, List<EntitySourceEntry>> topicSourceEntries,
            Map<String, List<TopicMatcherConfig>> topicMatchers,
            Map<String, TopicIndexPlan> routing,
            Map<String, TopicIndexPlan> plans,
            Map<String, TopicPin> pins,
            long generation) {

        static final RoutingTables EMPTY = new RoutingTables(Map.of(), Map.of(), Map.of(), Map.of(), Map.of(), Map.of(),
                Map.of(), 0L);
    }
}
