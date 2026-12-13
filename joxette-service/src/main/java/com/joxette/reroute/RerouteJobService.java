package com.joxette.reroute;

import com.joxette.api.error.ConflictException;
import com.joxette.api.error.PreconditionFailedException;
import com.joxette.api.error.ResourceNotFoundException;
import com.joxette.api.error.ValidationException;
import com.joxette.cluster.CompactionNodeAvailability;
import com.joxette.config.JoxetteProperties;
import com.joxette.db.CatalogBackend;
import com.joxette.erasure.ErasureLedger;
import com.joxette.index.IndexConfigRepository;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntityTypeConfig;
import com.joxette.management.RuleListVersion;
import com.joxette.management.TopicConfig;
import com.joxette.management.TopicMode;
import com.joxette.replay.MessageRouter;
import com.joxette.timeline.StreamService;
import com.joxette.timeline.StreamSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;

/**
 * Validates and stores re-route jobs and hands them to the {@link RerouteRunner} (spec 11.12, 5.1, 5.2, 5.7). The
 * rule pin is not taken here: the runner captures it when it claims the job, so {@code pinnedJson} stays null.
 *
 * <p>{@code confirmPreLedgerErasures} is needed when the window starts before the ledger's {@code installed_at} (or the
 * ledger has none); for {@code wholeTopic} the start is the source's oldest row (an empty source needs nothing).
 */
@Service
public class RerouteJobService {

    static final Set<String> SCOPES = Set.of("index", "messageTypes");

    private final RerouteJobRepository jobs;
    private final ConfigRepository config;
    private final IndexConfigRepository index;
    private final MessageRouter router;
    private final ErasureLedger ledger;
    private final CompactionNodeAvailability availability;
    private final JoxetteProperties props;
    private final RerouteRunner runner;
    private final StreamService streams;
    private final RerouteEstimator estimator;
    private final Object submitLock = new Object();

    @Autowired
    public RerouteJobService(RerouteJobRepository jobs, ConfigRepository config, IndexConfigRepository index,
                             MessageRouter router, ErasureLedger ledger, CompactionNodeAvailability availability,
                             JoxetteProperties props, RerouteRunner runner, StreamService streams,
                             RerouteEstimator estimator) {
        this.streams = streams;
        this.estimator = estimator;
        this.jobs = jobs;
        this.config = config;
        this.index = index;
        this.router = router;
        this.ledger = ledger;
        this.availability = availability;
        this.props = props;
        this.runner = runner;
    }

    public RerouteJob submit(RerouteRequest req) throws SQLException {
        if (req == null) throw ValidationException.field("body", "is required");
        String topic = req.topic();
        if (topic == null || topic.isBlank()) throw ValidationException.field("topic", "is required");
        Optional<TopicConfig> topicConfig = config.findTopic(topic);
        if (topicConfig.isEmpty()) throw ValidationException.field("topic", "unknown topic '" + topic + "'");
        TopicMode mode = topicConfig.get().mode();
        List<String> routed = routedTypes(topic);
        boolean indexable = !routed.isEmpty() || !index.listFields(topic).isEmpty();

        Set<String> scope = validateWindowAndScope(req, indexable);
        List<String> sourceTypes = req.sourceTypes() == null ? List.of() : List.copyOf(req.sourceTypes());
        if (!sourceTypes.isEmpty() && mode != TopicMode.ENTITY_ONLY) {
            throw ValidationException.field("sourceTypes", "is only allowed on an entity_only topic");
        }
        checkPreLedger(req, mode, routed);

        if (CatalogBackend.detect(props.getCatalog().getPath()) != CatalogBackend.EMBEDDED_DUCKDB) {
            throw new ConflictException("Re-route jobs need the embedded catalog (a single process); this deployment "
                    + "uses a shared catalog").withReason("multi-process-catalog");
        }
        if (!ledger.keys().configured()) {
            throw new ConflictException("No erasure-ledger key is configured (joxette.security.erasure-ledger-key); "
                    + "a re-route could undo erasures").withReason("erasure-ledger-key-unset");
        }
        if (!ledger.unknownKeyIds().isEmpty()) {
            throw new ConflictException("The erasure ledger holds key ids no configured key provides: "
                    + new java.util.TreeSet<>(ledger.unknownKeyIds())).withReason("erasure-ledger-key-missing");
        }
        availability.requireAvailableForTrigger();
        checkExpected(req.expected(), topic, routed);

        synchronized (submitLock) {
            Optional<RerouteJob> active = jobs.activeFor(topic);
            if (active.isPresent()) {
                throw new ConflictException("Topic '" + topic + "' already has an active re-route job: "
                        + active.get().id() + " (" + active.get().status() + ")").withReason("active-job");
            }
            RerouteJob job = new RerouteJob(UUID.randomUUID().toString(), topic, req.wholeTopic() ? null : req.from(),
                    req.wholeTopic() ? null : req.to(), req.wholeTopic(), scope, sourceTypes, RerouteStatus.PENDING,
                    null, Instant.now(), null, null, null, RerouteProgress.initial(), RerouteCounts.zero(), false,
                    false, req.confirmPreLedgerErasures(), false, null);
            jobs.insert(job);
            runner.start(job.id());
            return job;
        }
    }

    public RerouteJob get(String id) throws SQLException {
        return jobs.find(id).orElseThrow(() -> new ResourceNotFoundException("No re-route job " + id));
    }

    public List<RerouteJob> list(String topic, int limit) throws SQLException {
        if (limit < 1) throw ValidationException.field("limit", "must be at least 1");
        return jobs.list(topic == null || topic.isBlank() ? null : topic, limit);
    }

    /**
     * Sets {@code cancelRequested}. A job nothing is running ({@code PENDING}, {@code WAITING_CONFIG},
     * {@code INTERRUPTED}) goes straight to {@code CANCELLED}; a running one becomes {@code CANCELLING} and the runner
     * ends it.
     */
    public RerouteJob cancel(String id) throws SQLException {
        synchronized (submitLock) {
            RerouteJob job = get(id);
            if (job.status().terminal()) {
                throw new ConflictException("Re-route job " + id + " is already " + job.status())
                        .withReason("job-finished");
            }
            jobs.requestCancel(id);
            // Conditional: a runner that claimed the job meanwhile wins and its row stays as it wrote it.
            jobs.transition(id, Set.of(RerouteStatus.PENDING, RerouteStatus.WAITING_CONFIG, RerouteStatus.INTERRUPTED),
                    RerouteStatus.CANCELLED, Instant.now());
            // A running job shows CANCELLING until the runner ends it between chunks (spec 11.12)
            jobs.transition(id, Set.of(RerouteStatus.RUNNING, RerouteStatus.WAITING_LOCK, RerouteStatus.WAITING_SINK,
                    RerouteStatus.REBUILDING_KNOWN_ENTITIES), RerouteStatus.CANCELLING, null);
            return get(id);
        }
    }

    /** {@code INTERRUPTED} back to {@code PENDING}; 409 for any other status or when the pinned rules changed. */
    public RerouteJob resume(String id) throws SQLException {
        synchronized (submitLock) {
            RerouteJob job = get(id);
            if (job.status() != RerouteStatus.INTERRUPTED) {
                throw new ConflictException("Only an INTERRUPTED job can be resumed; job " + id + " is " + job.status())
                        .withReason("not-interrupted");
            }
            if (job.pinnedJson() != null
                    && !PinnedRules.fromJson(job.pinnedJson()).stillCurrent(router, config, index)) {
                throw new ConflictException("The rules this job pinned are no longer current; start a new job")
                        .withReason("superseded-rules");
            }
            if (!jobs.transition(id, Set.of(RerouteStatus.INTERRUPTED), RerouteStatus.PENDING, null)) {
                RerouteJob now = get(id);
                throw new ConflictException("Job " + id + " is " + now.status() + " now; it can't be resumed")
                        .withReason("not-interrupted");
            }
            runner.start(id);
            return get(id);
        }
    }

    // ------------------------------------------------------------------ validation

    private Set<String> validateWindowAndScope(RerouteRequest req, boolean indexable) {
        Set<String> requested = req.scope();
        checkWindow(req);
        if (req.wholeTopic()) {
            if (requested != null && !requested.isEmpty()) {
                throw ValidationException.field("scope", "must be absent with wholeTopic (it means every scope the topic supports)");
            }
            Set<String> all = new LinkedHashSet<>();
            if (indexable) all.add("index");
            all.add("messageTypes");
            return all;
        }
        if (requested == null || requested.isEmpty()) throw ValidationException.field("scope", "must not be empty");
        for (String s : requested) {
            if (!SCOPES.contains(s)) throw ValidationException.field("scope", "unknown scope '" + s + "' (index, messageTypes)");
        }
        if (requested.contains("index") && !indexable) {
            throw ValidationException.field("scope", "index needs entity rules or indexed fields on the topic");
        }
        return new LinkedHashSet<>(requested);
    }

    /** The window rules shared by a submit and an estimate. */
    private void checkWindow(RerouteRequest req) {
        if (req.wholeTopic()) {
            if (req.from() != null) throw ValidationException.field("from", "must be absent with wholeTopic");
            if (req.to() != null) throw ValidationException.field("to", "must be absent with wholeTopic");
            return;
        }
        if (req.from() == null) throw ValidationException.field("from", "is required unless wholeTopic is set");
        if (req.to() == null) throw ValidationException.field("to", "is required unless wholeTopic is set");
        if (!req.from().isBefore(req.to())) throw ValidationException.field("to", "must be after from");
        Duration max = props.getReroute().getMaxWindow();
        if (Duration.between(req.from(), req.to()).compareTo(max) > 0) {
            throw ValidationException.field("to", "the window is longer than joxette.reroute.max-window (" + max
                    + "); use wholeTopic to rebuild everything");
        }
    }

    /** What a job over this window would read, and how long that takes at the configured rate. */
    public record Estimate(long messages, long estimatedSeconds, long messagesPerHour) {}

    /**
     * Counts the messages the job's source holds in the window (or the whole topic) without touching the shared
     * connection: general-table rows (at-least-once duplicates included), or for an entity_only topic the distinct
     * positions across its entity tables; a source with no table yet counts 0. Same topic and window validation as a submit.
     */
    public Estimate estimate(RerouteRequest req) throws SQLException {
        if (req == null) throw ValidationException.field("body", "is required");
        String topic = req.topic();
        if (topic == null || topic.isBlank()) throw ValidationException.field("topic", "is required");
        Optional<TopicConfig> topicConfig = config.findTopic(topic);
        if (topicConfig.isEmpty()) throw ValidationException.field("topic", "unknown topic '" + topic + "'");
        TopicMode mode = topicConfig.get().mode();
        checkWindow(req);
        List<String> sourceTypes = req.sourceTypes() == null ? List.of() : List.copyOf(req.sourceTypes());
        if (!sourceTypes.isEmpty() && mode != TopicMode.ENTITY_ONLY) {
            throw ValidationException.field("sourceTypes", "is only allowed on an entity_only topic");
        }
        boolean entityOnly = mode == TopicMode.ENTITY_ONLY;
        List<String> types = new ArrayList<>();
        if (entityOnly) {
            types.addAll(routedTypes(topic));
            types.addAll(sourceTypes);
        }
        long messages = estimator.count(topic, entityOnly, types, req.wholeTopic() ? null : req.from(),
                req.wholeTopic() ? null : req.to());
        long rate = Math.max(1, props.getReroute().getEstimateMessagesPerHour());
        long seconds = Math.ceilDiv(Math.multiplyExact(messages, 3600L), rate);
        return new Estimate(messages, seconds, rate);
    }

    private void checkPreLedger(RerouteRequest req, TopicMode mode, List<String> routed) throws SQLException {
        if (req.confirmPreLedgerErasures()) return;
        Optional<Instant> installed = ledger.installedAt();
        Instant start;
        if (req.wholeTopic()) {
            start = oldestRow(req, mode, routed);
            if (start == null) return;   // an empty source has nothing an erasure could be undone for
        } else {
            start = req.from();
        }
        if (installed.isEmpty() || start.isBefore(installed.get())) {
            ValidationException e = ValidationException.field("confirmPreLedgerErasures",
                    "must be true: the window starts before the erasure ledger was installed"
                            + installed.map(i -> " (complete_from " + i + ")").orElse("")
                            + ", so earlier erasures may be undone");
            installed.ifPresent(i -> e.withExtension("completeFrom", i.toString()));
            throw e;
        }
    }

    /**
     * The oldest kafka_timestamp of the job's source through the timeline's range query: the general table, or for an
     * entity_only topic the routed and sourceTypes entity tables (whole tables, so rows of other topics can only make
     * it earlier, i.e. ask for the confirmation more often). Null when the source is empty.
     */
    private Instant oldestRow(RerouteRequest req, TopicMode mode, List<String> routed) {
        List<StreamSource> sources = new ArrayList<>();
        if (mode == TopicMode.ENTITY_ONLY) {
            Set<String> types = new java.util.TreeSet<>(routed);
            if (req.sourceTypes() != null) types.addAll(req.sourceTypes());
            for (String t : types) sources.add(new StreamSource.EntityType(t));
        } else {
            sources.add(new StreamSource.Topics(List.of(req.topic())));
        }
        Instant oldest = null;
        for (StreamSource src : sources) {
            Instant first = streams.range(src).from();
            if (first != null && (oldest == null || first.isBefore(oldest))) oldest = first;
        }
        return oldest;
    }

    private void checkExpected(RerouteRequest.Expected expected, String topic, List<String> routed) throws SQLException {
        if (expected == null) return;
        if (expected.matchersVersions() != null) {
            for (Map.Entry<String, String> e : new TreeMap<>(expected.matchersVersions()).entrySet()) {
                String current = RuleListVersion.entityMatchers(config.listMatchers(e.getKey(), topic));
                if (!Objects.equals(current, e.getValue())) {
                    throw PreconditionFailedException.listChanged("matchers of entity type '" + e.getKey() + "'", e.getValue(), current)
                            .withReason("stale-expected");
                }
            }
        }
        if (expected.rulesVersion() != null) {
            String current = RuleListVersion.taggingRules(config.listTopicMatchers(topic));
            if (!current.equals(expected.rulesVersion())) {
                throw PreconditionFailedException.listChanged("tagging rules", expected.rulesVersion(), current)
                        .withReason("stale-expected");
            }
        }
        if (expected.fieldsVersion() != null) {
            String current = RuleListVersion.indexedFields(index.listFields(topic));
            if (!current.equals(expected.fieldsVersion())) {
                throw PreconditionFailedException.listChanged("indexed fields", expected.fieldsVersion(), current)
                        .withReason("stale-expected");
            }
        }
    }

    /** Entity types with a source mapping for the topic. */
    private List<String> routedTypes(String topic) throws SQLException {
        List<String> out = new ArrayList<>();
        for (EntityTypeConfig t : config.listEntityTypes()) {
            if (config.listSources(t.entityType()).stream().anyMatch(s -> topic.equals(s.topic()))) out.add(t.entityType());
        }
        return out;
    }
}
