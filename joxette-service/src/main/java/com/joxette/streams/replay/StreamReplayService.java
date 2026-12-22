package com.joxette.streams.replay;

import com.joxette.api.error.ValidationException;
import com.joxette.management.KafkaTopicAdmin;
import com.joxette.replay.DedupPolicy;
import com.joxette.replay.EntityRecord;
import com.joxette.replay.EntityReplayService;
import com.joxette.replay.EntityReplayService.SessionStart;
import com.joxette.replay.FlowReplayEngine;
import com.joxette.replay.ReplayOutputMode;
import com.joxette.replay.ReplayProgress;
import com.joxette.replay.ReplayToTopicRequest;
import com.joxette.replay.SolOutput;
import com.joxette.replay.sink.kafka.KafkaRecordSinkFactory;
import com.joxette.replay.transform.ReplayMessage;
import com.joxette.replay.transform.ReplayMetadataInjector;
import com.joxette.replay.transform.TransformPipeline;
import com.joxette.replay.transform.TransformStep;
import com.joxette.sol.EntityRecordAdapter;
import com.joxette.sol.SolResultMapper;
import com.joxette.sol.SolResultMapper.Survivor;
import com.joxette.streams.SolFieldPlan;
import com.joxette.streams.SolIndexFields;
import com.joxette.streams.StreamDefinition;
import com.joxette.streams.StreamDefinition.SourceOptions;
import com.joxette.streams.StreamSequenceLoader;
import com.joxette.streams.StreamSequenceLoader.LoadOptions;
import com.joxette.streams.StreamSequenceLoader.LoadedSequence;
import com.sol.engine.Schedule;
import com.sol.engine.SolEngine;
import com.sol.engine.SolFieldRefs;
import com.sol.engine.SolOperation;
import com.sol.model.Event;
import com.sol.parser.SolParamException;
import com.sol.parser.SolParser;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Replays a named stream into Kafka on its SOL schedule.
 *
 * <p>Each entity session is loaded through {@link StreamSequenceLoader}, reshaped by the
 * stream's bound SOL program, mapped back to its records ({@link SolResultMapper}; synthetic
 * events are timed but not sent) and timed with {@link Schedule#of} over all final events — the same steps as the editor
 * preview, so the two cannot disagree. Sessions are merged lazily by {@link ScheduledMerge}
 * and sent by {@link FlowReplayEngine#sendScheduled}.
 *
 * <p>A single-entity replay starts its first message at once. A type-wide replay offsets each
 * session by its first timestamp's distance from the earliest session start in the window
 * (scaled by speed), so the first message goes out at once however late in the window the data
 * begins; it needs a bounded window of at most {@link #MAX_WINDOW}.
 */
@Service
public class StreamReplayService {

    public static final Duration MAX_WINDOW = Duration.ofDays(31);
    /**
     * Session starts fetched per page. Each page runs a GROUP BY over the whole window under the
     * shared connection's lock, so pages are large (a few hundred pages for millions of entities,
     * not tens of thousands); a page of about 100 B per entry is still one look-ahead page in memory
     * (about 1 MB).
     */
    static final int PAGE_SIZE = 10_000;

    /** A validated replay: everything {@link #execute} needs, with the SOL program bound. */
    public record Plan(
            String entityType,
            String entityId,
            LoadOptions options,
            List<SolOperation> operations,
            SolFieldPlan fieldPlan,
            List<TransformStep> storedSteps,
            ReplayToTopicRequest request,
            double speed) {

    }

    private final StreamSequenceLoader loader;
    private final EntityReplayService entities;
    private final ReplayMetadataInjector metadataInjector;
    private final Supplier<FlowReplayEngine> engine;
    /** The index fields of an entity type's sources; null = a replay loads no {@code ix_} dims. */
    private final SolIndexFields indexFields;

    @Autowired
    public StreamReplayService(StreamSequenceLoader loader, EntityReplayService entities,
                               ReplayMetadataInjector metadataInjector,
                               KafkaRecordSinkFactory sinkFactory, KafkaTopicAdmin topicAdmin,
                               SolIndexFields indexFields) {
        this(loader, entities, metadataInjector,
                () -> new FlowReplayEngine(null, null, sinkFactory.forBroker(null),
                        topic -> topicAdmin.partitionCount(null, topic)), indexFields);
    }

    public StreamReplayService(StreamSequenceLoader loader, EntityReplayService entities,
                               ReplayMetadataInjector metadataInjector, Supplier<FlowReplayEngine> engine) {
        this(loader, entities, metadataInjector, engine, null);
    }

    public StreamReplayService(StreamSequenceLoader loader, EntityReplayService entities,
                               ReplayMetadataInjector metadataInjector, Supplier<FlowReplayEngine> engine,
                               SolIndexFields indexFields) {
        this.loader = loader;
        this.entities = entities;
        this.metadataInjector = metadataInjector;
        this.engine = engine;
        this.indexFields = indexFields;
    }

    /** Validates and runs the replay on the calling thread; an interrupt stops it. */
    public void run(StreamDefinition def, StreamReplayRequest req, double speed, ReplayClock clock,
                    Consumer<ReplayProgress> progress) {
        execute(prepare(def, req, speed), clock, progress);
    }

    /**
     * Checks the stream and request and binds the SOL parameters, so every 400 is raised before
     * a replay starts.
     *
     * @throws ValidationException                  for the rejected stream shapes, windows, speeds and entity ids
     * @throws com.sol.parser.SolParamException     for bad {@code params}
     * @throws com.sol.parser.SolParseException     for a stored SOL text that no longer parses
     */
    public Plan prepare(StreamDefinition def, StreamReplayRequest req, double speed) {
        if (!(speed > 0) || !Double.isFinite(speed)) {
            throw ValidationException.field("speed", "must be greater than 0");
        }
        if (def.output() != null && def.output() != ReplayOutputMode.EVENTS) {
            throw ValidationException.field("output",
                    "a stream with output=" + def.output().getValue() + " cannot be replayed to Kafka (only events)");
        }
        if (def.solOutput() != null && def.solOutput() != SolOutput.EVENTS) {
            throw ValidationException.field("solOutput",
                    "a stream with solOutput=" + def.solOutput().getValue()
                            + " cannot be replayed to Kafka (only events)");
        }
        SourceOptions source = def.source();
        if (source != null && source.lastN() != null) {
            throw ValidationException.field("source.lastN", "lastN is not supported for a stream replay");
        }
        if (source != null && source.dedup() != null && source.dedup() != DedupPolicy.OFFSET) {
            throw ValidationException.field("source.dedup",
                    "dedup '" + source.dedup().getValue() + "' is not supported for a stream replay (only offset)");
        }
        if (req.entityId() != null && def.entityId() != null && !req.entityId().equals(def.entityId())) {
            throw ValidationException.field("entityId",
                    "the stream is bound to entity '" + def.entityId() + "'");
        }
        String entityId = req.entityId() != null ? req.entityId() : def.entityId();

        LoadOptions options = LoadOptions.of(source, req.from(), req.to());
        checkWindow(options, entityId == null);

        Map<String, Object> params = req.params() == null ? Map.of() : req.params();
        List<SolOperation> ops;
        if (def.sol() == null || def.sol().isBlank()) {
            if (!params.isEmpty()) {
                String name = params.keySet().iterator().next();
                throw new SolParamException(name, "unknown parameter " + name + " (the stream has no SOL)",
                        List.of());
            }
            ops = List.of();
        } else {
            ops = SolParser.parseProgram(def.sol()).bind(params);
        }
        List<TransformStep> steps = def.transform() == null ? List.of() : def.transform();
        // One plan per replay: the program is fixed. A replay sends whole records, so the payload stays full.
        SolFieldPlan fieldPlan = indexFields == null ? SolFieldPlan.FULL
                : SolFieldPlan.forReplay(SolFieldRefs.of(ops), indexFields.fieldsByTopic(def.entityType()));
        return new Plan(def.entityType(), entityId, options, ops, fieldPlan, steps, req.toReplayRequest(), speed);
    }

    private static void checkWindow(LoadOptions o, boolean typeWide) {
        String bounds = "a type-wide replay needs a window (from and to) of at most 31 days";
        if (typeWide && o.from() == null) {
            throw ValidationException.field("from", bounds);
        }
        if (typeWide && o.to() == null) {
            throw ValidationException.field("to", bounds);
        }
        if (o.from() != null && o.to() != null) {
            if (o.to().isBefore(o.from())) {
                throw ValidationException.field("to", "must not be before from");
            }
            if (typeWide && Duration.between(o.from(), o.to()).compareTo(MAX_WINDOW) > 0) {
                throw ValidationException.field("to", bounds);
            }
        }
    }

    /** Sessions the estimate schedules; the rest of a larger window is not examined. */
    public static final int ESTIMATE_SAMPLE = 500;

    /**
     * What a replay covers. {@code entities} and {@code messages} are exact counts of the window
     * (messages are rows, before SOL). The schedule figures come from the first
     * {@code min(entities, 500)} sessions by start: {@code sampledMatched} of the
     * {@code sampledEntities} examined would send a message, and the last of them goes out
     * {@code replayedMs} after the replay starts. {@code sampled} is true when the window had more
     * sessions than were examined.
     */
    public record ReplayEstimate(long entities, long messages, long sampledEntities, long sampledMatched,
                                 long replayedMs, boolean sampled) {}

    /** Validates like {@link #run} (same {@link #prepare}), then counts the window and times a sample. */
    public ReplayEstimate estimate(StreamDefinition def, StreamReplayRequest req, double speed)
            throws SQLException {
        Plan plan = prepare(def, req, speed);
        long entityCount;
        long messageCount;
        SessionSource base;
        if (plan.entityId() != null) {
            entityCount = 1;
            messageCount = loader.load(plan.entityType(), plan.entityId(), plan.options()).size();
            base = new SingleEntity(plan);
        } else {
            var count = entities.countWindow(plan.entityType(), plan.options().from(), plan.options().to(),
                    plan.options().messageTypes());
            entityCount = count.entities();
            messageCount = count.messages();
            base = new TypeWide(plan);
        }
        Sample sample = new Sample(base);
        ScheduledMerge merge = new ScheduledMerge(sample, null, plan.speed(), PAGE_SIZE);
        Duration last = Duration.ZERO;
        while (merge.hasNext()) {
            last = merge.next().offset();
        }
        return new ReplayEstimate(entityCount, messageCount, sample.examined, sample.matched, last.toMillis(),
                entityCount > ESTIMATE_SAMPLE);
    }

    /** Runs a prepared replay on the calling thread; an interrupt stops it without a completed event. */
    public void execute(Plan plan, ReplayClock clock, Consumer<ReplayProgress> progress) {
        TransformPipeline pipeline = new TransformPipeline(plan.storedSteps(), metadataInjector);
        String replayId = UUID.randomUUID().toString();
        Function<EntityRecord, List<EntityRecord>> stored = r -> pipeline.apply(new ReplayMessage(r), replayId)
                .stream().map(ReplayMessage::toEntityRecord).toList();

        SessionSource source = plan.entityId() != null ? new SingleEntity(plan) : new TypeWide(plan);
        // Offsets count from the first (earliest) session start, so the first message goes out at once
        // (spec §3); a single entity has one session.
        ScheduledMerge merge = new ScheduledMerge(source, null, plan.speed(), PAGE_SIZE);
        engine.get().sendScheduled(merge, plan.request(), clock, Instant.now(), stored, progress);
    }

    /** One session's messages: load, run the bound program, keep mapped events, schedule them. */
    List<ScheduledMessage> schedule(Plan plan, String entityId, Duration startOffset) {
        LoadedSequence loaded;
        try {
            loaded = loader.load(plan.entityType(), entityId, plan.options(), plan.fieldPlan());
        } catch (SQLException e) {
            throw new IllegalStateException("cannot load " + plan.entityType() + "/" + entityId, e);
        }
        List<EntityRecord> records = loaded.records();
        if (records.isEmpty()) {
            return List.of();
        }
        var result = SolEngine.execute(plan.operations(),
                EntityRecordAdapter.toSequence(entityId, records, loaded.ixDims()));
        // Time every final event, synthetic ones included (their pace still counts), exactly as
        // the preview does; then send only the events that map back to a record.
        List<Event> events = result.sequence().events();
        Schedule schedule = Schedule.of(events, plan.speed());
        Map<Event, Duration> offsets = new IdentityHashMap<>(events.size() * 2);
        for (int i = 0; i < events.size(); i++) {
            offsets.put(events.get(i), schedule.offsets().get(i));
        }
        List<Survivor> kept = SolResultMapper.survivors(result, records);
        List<ScheduledMessage> out = new ArrayList<>(kept.size());
        for (Survivor s : kept) {
            out.add(new ScheduledMessage(s.record(), startOffset.plus(offsets.get(s.event()))));
        }
        return out;
    }

    /** Stops a session source after {@link #ESTIMATE_SAMPLE} session starts and counts what is scheduled. */
    private static final class Sample implements SessionSource {
        private final SessionSource base;
        private long queued;
        long examined;
        long matched;

        Sample(SessionSource base) {
            this.base = base;
        }

        @Override
        public List<SessionStart> next(int limit) {
            long left = ESTIMATE_SAMPLE - queued;
            if (left <= 0) {
                return List.of();
            }
            List<SessionStart> page = base.next((int) Math.min(limit, left));
            queued += page.size();
            return page;
        }

        @Override
        public List<ScheduledMessage> schedule(SessionStart s, Duration startOffset) {
            List<ScheduledMessage> msgs = base.schedule(s, startOffset);
            examined++;
            if (!msgs.isEmpty()) {
                matched++;
            }
            return msgs;
        }
    }

    private final class SingleEntity implements SessionSource {
        private final Plan plan;
        private boolean done;

        SingleEntity(Plan plan) {
            this.plan = plan;
        }

        @Override
        public List<SessionStart> next(int limit) {
            if (done || limit < 1) {
                return List.of();
            }
            done = true;
            return List.of(new SessionStart(plan.entityId(), Instant.EPOCH));
        }

        @Override
        public List<ScheduledMessage> schedule(SessionStart s, Duration startOffset) {
            return StreamReplayService.this.schedule(plan, s.entityId(), startOffset);
        }
    }

    /** Pages the window's session starts in {@code (firstTs, entityId)} order. */
    private final class TypeWide implements SessionSource {
        private final Plan plan;
        private SessionStart after;

        TypeWide(Plan plan) {
            this.plan = plan;
        }

        @Override
        public List<SessionStart> next(int limit) {
            List<SessionStart> page;
            try {
                page = entities.sessionStarts(plan.entityType(), plan.options().from(), plan.options().to(),
                        plan.options().messageTypes(), after, limit);
            } catch (SQLException e) {
                throw new IllegalStateException("cannot list sessions of " + plan.entityType(), e);
            }
            if (!page.isEmpty()) {
                after = page.getLast();
            }
            return page;
        }

        @Override
        public List<ScheduledMessage> schedule(SessionStart s, Duration startOffset) {
            return StreamReplayService.this.schedule(plan, s.entityId(), startOffset);
        }
    }
}
