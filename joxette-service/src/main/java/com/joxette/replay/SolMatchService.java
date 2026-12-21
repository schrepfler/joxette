package com.joxette.replay;

import com.joxette.api.error.ValidationException;
import com.joxette.replay.CassetteRecord.Header;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.streams.SequencePageCache;
import com.joxette.streams.SequencePageCache.PageKey;
import com.joxette.streams.SequencePageCache.TotalKey;
import com.joxette.streams.SolFieldPlan;
import com.joxette.streams.SolIndexFields;
import com.joxette.streams.StreamSequenceLoader;
import com.joxette.streams.StreamSequenceLoader.LoadOptions;
import com.joxette.streams.StreamSequenceLoader.LoadedSequence;
import com.joxette.streams.StreamSequenceLoader.SequencePage;
import com.sol.engine.SolFieldRefs;
import com.sol.engine.SolOperation.PatternElement;
import com.sol.parser.SolProgram;
import com.joxette.sol.EntityRecordAdapter;
import com.joxette.sol.SolResultMapper;
import com.joxette.sol.SolResultMapper.RecordId;
import com.sol.engine.SolEngine;
import com.sol.engine.SolOperation;
import com.sol.engine.SolResult;
import com.sol.model.Event;
import com.sol.model.Sequence;
import com.sol.parser.SolParseException;
import com.sol.parser.SolParser;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import com.sol.model.Tag;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Runs a SOL (Sequence Operations Language) query over an entity cassette.
 *
 * <p>Loads the full ordered event sequence for one {@code (entityType, entityId)}
 * pair, converts it to the SOL model via {@link EntityRecordAdapter}, executes
 * the parsed query with {@link SolEngine}, and maps the result back to
 * {@link EntityRecord}s via {@link SolResultMapper}.
 */
@Service
public class SolMatchService {

    private static final Logger log = LoggerFactory.getLogger(SolMatchService.class);

    private final EntityReplayService entityReplayService;
    private final StreamSequenceLoader sequenceLoader;
    private final SolIndexFields indexFields;
    private final SequencePageCache pageCache;

    public SolMatchService(EntityReplayService entityReplayService, StreamSequenceLoader sequenceLoader,
                           SolIndexFields indexFields, SequencePageCache pageCache) {
        this.entityReplayService = entityReplayService;
        this.sequenceLoader = sequenceLoader;
        this.indexFields = indexFields;
        this.pageCache = pageCache;
    }

    /**
     * Executes a SOL query against a single entity's event sequence.
     *
     * @param entityType  entity type name
     * @param entityId    entity identifier
     * @param query       SOL query string
     * @param from        optional lower bound on {@code kafka_timestamp}
     * @param to          optional upper bound on {@code kafka_timestamp}
     * @return matched / transformed records plus metadata
     * @throws SolParseException if the query cannot be parsed
     * @throws SQLException      if the cassette cannot be read
     */
    public SolMatchResult match(
            String entityType,
            String entityId,
            String query,
            Instant from,
            Instant to
    ) throws SQLException {

        log.debug("SOL match entity={}/{} from={} to={} query={}", entityType, entityId, from, to, query);
        List<SolOperation> ops = SolParser.parse(query);

        List<EntityRecord> records = new ArrayList<>();
        entityReplayService.streamEntityEvents(entityType, entityId, from, to, records::add);

        Sequence sequence = EntityRecordAdapter.toSequence(entityId, records);
        SolResult result  = SolEngine.execute(ops, sequence);

        // Spans are re-based onto the returned records (see SolResultMapper.map) so a client
        // can draw them over `records` by index, and the coverage denominator matches.
        SolResultMapper.Mapped mapped = SolResultMapper.map(result, records);

        return new SolMatchResult(
                mapped.records(),
                result.matched(),
                result.unexpectedNulls().stream()
                      .map(u -> u.location() + ": " + u.reason())
                      .toList(),
                toSpans(mapped.tags()),
                mapped.records().size()
        );
    }

    /** Keeps the engine's insertion order: implicit tags (SEQ, MATCHED, …) first, then named tags. */
    static Map<String, TagSpan> toSpans(Map<String, Tag> tags) {
        Map<String, TagSpan> spans = new LinkedHashMap<>();
        tags.forEach((name, t) -> spans.put(name, new TagSpan(t.from(), t.to())));
        return spans;
    }

    /**
     * Runs the SOL query and returns ALL records with SOL match tags injected as headers.
     *
     * <p>For each event at index {@code i} in the sequence, the following headers are added:
     * <ul>
     *   <li>{@code __sol_match = "true"} if any named tag covers index {@code i}</li>
     *   <li>{@code __sol_tag:<name> = "true"} for each tag whose range covers index {@code i}</li>
     *   <li>{@code __sol_elapsed_ms:<name> = "<ms>"} on the last event of each tag span
     *       (duration from the first to the last event in the span)</li>
     * </ul>
     * Events not covered by any tag are returned unchanged.
     */
    public SolMatchResult annotate(
            String entityType,
            String entityId,
            String query,
            Instant from,
            Instant to
    ) throws SQLException {
        List<SolOperation> ops = SolParser.parse(query);

        List<EntityRecord> records = new ArrayList<>();
        entityReplayService.streamEntityEvents(entityType, entityId, from, to, records::add);

        Sequence sequence = EntityRecordAdapter.toSequence(entityId, records);
        SolResult result = SolEngine.execute(ops, sequence);

        Map<String, TagSpan> tagSpans = new LinkedHashMap<>();
        for (Map.Entry<String, Tag> entry : result.tags().entrySet()) {
            Tag t = entry.getValue();
            tagSpans.put(entry.getKey(), new TagSpan(t.from(), t.to()));
        }

        List<EntityRecord> annotated = new ArrayList<>(records.size());
        for (int i = 0; i < records.size(); i++) {
            EntityRecord r = records.get(i);
            List<Header> extraHeaders = buildSolHeaders(i, records, result.tags());
            if (extraHeaders.isEmpty()) {
                annotated.add(r);
            } else {
                List<Header> merged = new ArrayList<>();
                if (r.headers() != null) merged.addAll(r.headers());
                merged.addAll(extraHeaders);
                annotated.add(new EntityRecord(
                        r.entityId(), r.messageType(), r.topic(), r.partition(), r.offset(),
                        r.timestamp(), r.recordedAt(), r.key(), r.value(), merged));
            }
        }

        return new SolMatchResult(
                annotated,
                result.matched(),
                result.unexpectedNulls().stream()
                      .map(u -> u.location() + ": " + u.reason())
                      .toList(),
                tagSpans,
                sequence.size()
        );
    }

    private static List<Header> buildSolHeaders(int idx, List<EntityRecord> records, Map<String, Tag> tags) {
        List<Header> headers = new ArrayList<>();
        boolean coveredByAny = false;
        for (Map.Entry<String, Tag> entry : tags.entrySet()) {
            Tag tag = entry.getValue();
            if (idx >= tag.from() && idx < tag.to()) {
                coveredByAny = true;
                headers.add(header("__sol_tag:" + entry.getKey(), "true"));
                // Emit elapsed_ms on the last event of this tag span
                if (idx == tag.to() - 1 && tag.to() > tag.from()) {
                    Instant first = records.get(tag.from()).timestamp();
                    Instant last  = records.get(tag.to() - 1).timestamp();
                    long ms = Duration.between(first, last).toMillis();
                    headers.add(header("__sol_elapsed_ms:" + entry.getKey(), String.valueOf(ms)));
                }
            }
        }
        if (coveredByAny) headers.add(0, header("__sol_match", "true"));
        return headers;
    }

    private static Header header(String key, String value) {
        return new Header(key, Base64.getUrlEncoder().withoutPadding()
                .encodeToString(value.getBytes(StandardCharsets.UTF_8)));
    }

    // -----------------------------------------------------------------------
    // Batch matching across an entity type ("examples" view)
    // -----------------------------------------------------------------------

    public static final int DEFAULT_MAX_SEQUENCES = 500;
    public static final int DEFAULT_EXAMPLE_LIMIT = 25;

    /** Hard cap on events returned per example row — keeps payloads bounded. */
    static final int MAX_EXAMPLE_EVENTS = 80;

    /** Entities per loaded page. */
    static final int PAGE_SIZE = 100;

    /**
     * Runs a SOL program across many entity sequences of one type and aggregates per-pattern-element statistics plus a
     * bounded set of example rows.
     *
     * <p>Sequences come in pages of {@value #PAGE_SIZE} entities in {@code entity_id} order (only entities with events in
     * the window and types), loaded with only the fields the program references and cached in {@link SequencePageCache} (reused up to
     * {@code joxette.sol.preview-cache-max-age}, dropped when the type's rows are removed), until {@code maxSequences} are scanned. Counts, model, next events and sunburst come
     * from those pages. Examples (matched sequences first, unmatched ones fill the slots left over) are run again on
     * their entities' full records, and every example field comes from that run.
     *
     * <p>Model rows follow the last match operation's pattern: Prefix, each non-anchor
     * element, Suffix. A row's count is the number of matched sequences where that
     * element's segment is non-empty; median/p90 are over those segments' recorded time.
     */
    public SolBatchResult matchAcrossEntities(
            String entityType,
            SolProgram program,
            Map<String, ?> params,
            LoadOptions options,
            double speed,
            int maxSequences,
            int exampleLimit
    ) throws SQLException {
        if (!(speed > 0) || !Double.isFinite(speed)) {
            throw ValidationException.field("speed", "must be greater than 0");
        }
        log.debug("SOL batch entity={} maxSequences={} exampleLimit={} speed={}",
                entityType, maxSequences, exampleLimit, speed);
        List<SolOperation> ops = program.bind(params == null ? Map.of() : params);
        SolFieldRefs.Refs refs = SolFieldRefs.of(ops);
        Map<String, List<IndexedFieldConfig>> fields = indexFields.fieldsByTopic(entityType);
        SolFieldPlan plan = SolFieldPlan.forPreview(refs, fields);
        long entityTotal = pageCache.entityTotal(
                new TotalKey(entityType, options.from(), options.to(), options.messageTypes()),
                () -> sequenceLoader.countEntities(entityType, options));

        int total = 0;
        int matchedCount = 0;
        long originalSum = 0;
        long replayedSum = 0;
        int matchOp = -1;
        List<PatternElement> pattern = List.of();
        // slot 0 = prefix, 1..n = pattern elements, n+1 = suffix (sized lazily)
        Map<Integer, List<Long>> slotMs = new java.util.TreeMap<>();
        // matched sequences are shown first; unmatched ones only fill the slots left over
        List<String> matchedExamples = new ArrayList<>();
        List<String> unmatchedExamples = new ArrayList<>();
        SolSunburst.Builder sunburst = new SolSunburst.Builder();
        // element -> event -> following event -> count
        Map<Integer, Map<String, Map<String, Integer>>> nextCounts = new java.util.TreeMap<>();

        String after = null;
        while (total < maxSequences) {
            String afterId = after;
            SequencePage page = pageCache.page(
                    new PageKey(entityType, options.from(), options.to(), options.messageTypes(), plan.key(),
                            afterId),
                    () -> sequenceLoader.loadPage(entityType, options, plan, afterId, PAGE_SIZE));
            for (LoadedSequence loaded : page.sequences()) {
                if (total >= maxSequences) break;
                List<EntityRecord> records = loaded.records();
                if (records.isEmpty()) continue;
                total++;

                Sequence sequence = EntityRecordAdapter.toSequence(loaded.entityId(), records, loaded.ixDims());
                SolResult result = SolEngine.execute(ops, sequence);
                if (result.matchOperation() >= 0) {
                    matchOp = result.matchOperation();
                    pattern = SolSegments.patternOf(ops.get(matchOp));
                }
                SolSegments.Timed timed = SolSegments.compute(records, result, pattern, speed);
                if (result.matched()) {
                    matchedCount++;
                    originalSum += timed.originalTotalMs();
                    replayedSum += timed.replayedTotalMs();
                    List<Event> evs = result.sequence().events();
                    for (SolSegments.Segment seg : timed.segments()) {
                        if (seg.element() != null) {
                            for (int k = seg.from(); k < seg.to() && k < evs.size(); k++) {
                                String following = k + 1 < evs.size() ? evs.get(k + 1).name() : "(end)";
                                nextCounts.computeIfAbsent(seg.element(), x -> new java.util.TreeMap<>())
                                        .computeIfAbsent(evs.get(k).name(), x -> new java.util.TreeMap<>())
                                        .merge(following, 1, Integer::sum);
                            }
                        }
                        int slot = switch (seg.kind()) {
                            case "prefix" -> 0;
                            case "suffix" -> Integer.MAX_VALUE;
                            default -> seg.element() + 1;
                        };
                        slotMs.computeIfAbsent(slot, k -> new ArrayList<>()).add(seg.originalMs());
                    }
                    Paths paths = paths(result, timed, records, sequence);
                    sunburst.addReplayed(paths.replayed(), timed.originalTotalMs(), timed.replayedTotalMs());
                    sunburst.addRecorded(paths.recorded(), timed.originalTotalMs());
                }
                List<String> candidates = result.matched() ? matchedExamples : unmatchedExamples;
                if (candidates.size() < exampleLimit) candidates.add(loaded.entityId());
            }
            if (!page.hasMore()) break;
            after = page.lastEntityId();
        }

        SolSunburst.Trees trees = sunburst.build();
        List<String> chosen = new ArrayList<>(matchedExamples);
        for (String id : unmatchedExamples) {
            if (chosen.size() >= exampleLimit) break;
            chosen.add(id);
        }
        List<SolSequenceExample> examples = new ArrayList<>(chosen.size());
        if (!chosen.isEmpty()) {
            SolFieldPlan full = SolFieldPlan.forReplay(refs, fields);
            for (LoadedSequence loaded : sequenceLoader.loadEntities(entityType, chosen, options, full)) {
                if (loaded.records().isEmpty()) continue;
                examples.add(fullExample(loaded, ops, pattern, speed, sunburst));
            }
        }
        return new SolBatchResult(total, matchedCount,
                buildModel(pattern, matchedCount, slotMs), examples, originalSum, replayedSum, matchOp,
                buildNext(nextCounts), trees, entityTotal);
    }

    /** One example, from a run of the program on the entity's full records; paths stop at their last kept node. */
    private static SolSequenceExample fullExample(LoadedSequence loaded, List<SolOperation> ops,
                                                  List<PatternElement> pattern, double speed,
                                                  SolSunburst.Builder sunburst) {
        List<EntityRecord> records = loaded.records();
        Sequence sequence = EntityRecordAdapter.toSequence(loaded.entityId(), records, loaded.ixDims());
        SolResult result = SolEngine.execute(ops, sequence);
        List<PatternElement> own = result.matchOperation() >= 0
                ? SolSegments.patternOf(ops.get(result.matchOperation())) : pattern;
        SolSegments.Timed timed = SolSegments.compute(records, result, own, speed);
        List<Integer> sources = fullSources(result, records);
        List<Long> offsetsMs = fullOffsets(result, timed);
        List<Integer> pathNodes = List.of();
        List<Integer> recordedPathNodes = List.of();
        if (result.matched()) {
            Paths paths = paths(result, timed, records, sequence);
            pathNodes = sunburst.keptReplayed(sunburst.findReplayed(paths.replayed()));
            recordedPathNodes = sunburst.keptRecorded(sunburst.findRecorded(paths.recorded()));
        }
        return toExample(loaded.entityId(), result, timed, records, sequence, sources, offsetsMs, pathNodes,
                recordedPathNodes);
    }

    /** A matched sequence's replayed and recorded sunburst paths. */
    private record Paths(List<SolSunburst.Step> replayed, List<SolSunburst.Step> recorded) {}

    private static Paths paths(SolResult result, SolSegments.Timed timed, List<EntityRecord> records,
                               Sequence sequence) {
        List<Integer> sources = fullSources(result, records);
        List<Long> offsetsMs = fullOffsets(result, timed);
        List<RecordedEvent> recorded = fullRecorded(sequence, records);
        List<String> names = result.sequence().events().stream().map(Event::name).toList();
        return new Paths(
                SolSunburst.replayedSteps(names, timed.timestamps(), timed.segments(), offsetsMs, recorded.get(0).ts()),
                SolSunburst.recordedSteps(recorded, sources, timed.segments()));
    }

    private static List<RecordedEvent> fullRecorded(Sequence original, List<EntityRecord> records) {
        List<Event> origEvents = original.events();
        List<RecordedEvent> recorded = new ArrayList<>(records.size());
        for (int j = 0; j < records.size(); j++) {
            EntityRecord r = records.get(j);
            recorded.add(new RecordedEvent(origEvents.get(j).name(), r.timestamp(), r.topic(), r.partition(), r.offset()));
        }
        return recorded;
    }

    /** Reshaped event i -> index of the first record with its (topic, partition, offset); null if synthetic. */
    private static List<Integer> fullSources(SolResult result, List<EntityRecord> records) {
        Map<RecordId, Integer> byId = new java.util.HashMap<>();
        for (int j = 0; j < records.size(); j++) byId.putIfAbsent(RecordId.of(records.get(j)), j);
        List<Event> evs = result.sequence().events();
        List<Integer> sources = new ArrayList<>(evs.size());
        for (Event e : evs) {
            RecordId id = RecordId.of(e);
            sources.add(id == null ? null : byId.get(id));
        }
        return sources;
    }

    private static List<Long> fullOffsets(SolResult result, SolSegments.Timed timed) {
        int n = result.sequence().events().size();
        List<Long> offsetsMs = new ArrayList<>(n);
        for (int i = 0; i < n; i++) offsetsMs.add(timed.schedule().offsets().get(i).toMillis());
        return offsetsMs;
    }

    private static final int NEXT_PER_EVENT = 5;
    private static final int NEXT_EVENTS_PER_ELEMENT = 20;

    private static List<NextEvents> buildNext(Map<Integer, Map<String, Map<String, Integer>>> counts) {
        List<NextEvents> out = new ArrayList<>();
        counts.forEach((element, byEvent) -> {
            List<Map.Entry<String, Map<String, Integer>>> events = new ArrayList<>(byEvent.entrySet());
            events.sort(java.util.Comparator
                    .<Map.Entry<String, Map<String, Integer>>>comparingInt(
                            e -> -e.getValue().values().stream().mapToInt(Integer::intValue).sum())
                    .thenComparing(Map.Entry::getKey));
            for (var e : events.subList(0, Math.min(NEXT_EVENTS_PER_ELEMENT, events.size()))) {
                int total = e.getValue().values().stream().mapToInt(Integer::intValue).sum();
                List<Share> shares = e.getValue().entrySet().stream()
                        .sorted(Map.Entry.<String, Integer>comparingByValue().reversed()
                                .thenComparing(Map.Entry::getKey))
                        .limit(NEXT_PER_EVENT)
                        .map(n -> new Share(n.getKey(), n.getValue(), (double) n.getValue() / total))
                        .toList();
                out.add(new NextEvents(element, e.getKey(), shares));
            }
        });
        return out;
    }

    /** One example row: post-pipeline event names + spans indexing into them. */
    private static SolSequenceExample toExample(String entityId, SolResult result, SolSegments.Timed timed,
                                                List<EntityRecord> records, Sequence original,
                                                List<Integer> fullSources, List<Long> fullOffsets,
                                                List<Integer> pathNodes, List<Integer> recordedPathNodes) {
        List<String> names = result.sequence().events().stream()
                .map(Event::name)
                .toList();
        boolean truncated = names.size() > MAX_EXAMPLE_EVENTS;
        if (truncated) names = names.subList(0, MAX_EXAMPLE_EVENTS);
        List<Instant> timestamps = timed.timestamps().size() > MAX_EXAMPLE_EVENTS
                ? timed.timestamps().subList(0, MAX_EXAMPLE_EVENTS) : timed.timestamps();

        Map<String, TagSpan> spans = new LinkedHashMap<>();
        for (Map.Entry<String, Tag> e : result.tags().entrySet()) {
            String name = e.getKey();
            if (name.equals("SEQ") || name.equals("MATCHED")) continue;   // whole/region tags add noise
            Tag t = e.getValue();
            if (t.isEmpty() || t.from() >= MAX_EXAMPLE_EVENTS) continue;
            spans.put(name, new TagSpan(t.from(), Math.min(t.to(), MAX_EXAMPLE_EVENTS)));
        }
        List<SolSegments.Segment> segments = new ArrayList<>();
        for (SolSegments.Segment seg : timed.segments()) {
            if (seg.from() >= MAX_EXAMPLE_EVENTS) continue;
            segments.add(seg.to() <= MAX_EXAMPLE_EVENTS ? seg
                    : new SolSegments.Segment(seg.kind(), seg.label(), seg.element(), seg.from(), MAX_EXAMPLE_EVENTS,
                            seg.count(), seg.firstTs(), seg.lastTs(), seg.originalMs(), seg.replayedMs()));
        }
        // recorded (pre-SOL) events, capped separately from the reshaped ones
        List<RecordedEvent> recorded = fullRecorded(original, records);
        if (recorded.size() > MAX_EXAMPLE_EVENTS) recorded = recorded.subList(0, MAX_EXAMPLE_EVENTS);
        List<Integer> sources = fullSources.subList(0, Math.min(names.size(), fullSources.size()));
        List<Long> offsetsMs = fullOffsets.subList(0, Math.min(names.size(), fullOffsets.size()));
        return new SolSequenceExample(entityId, names, spans, result.matched(), truncated,
                segments, timestamps, timed.originalTotalMs(), timed.replayedTotalMs(),
                recorded, records.size() > MAX_EXAMPLE_EVENTS, sources, offsetsMs, pathNodes, recordedPathNodes,
                recordedKept(fullSources, recorded.size()));
    }

    /** One flag per shown recorded record: true when any reshaped event (full list) maps to it. */
    private static List<Boolean> recordedKept(List<Integer> fullSources, int shown) {
        List<Boolean> kept = new ArrayList<>(java.util.Collections.nCopies(shown, Boolean.FALSE));
        for (Integer j : fullSources) {
            if (j != null && j < shown) kept.set(j, Boolean.TRUE);
        }
        return kept;
    }

    private static List<ModelRow> buildModel(List<PatternElement> pattern, int matched,
                                             Map<Integer, List<Long>> slotMs) {
        if (matched == 0 || pattern.isEmpty() || slotMs.isEmpty()) return List.of();
        List<ModelRow> rows = new ArrayList<>();
        rows.add(row("Prefix", "prefix", null, null, null, slotMs.get(0)));
        for (int i = 0; i < pattern.size(); i++) {
            PatternElement el = pattern.get(i);
            if (el.isStartAnchor() || el.isEndAnchor()) continue;
            boolean tag = el.tagName() != null || el.eventNames().size() == 1 && el.excluded().isEmpty();
            String label = el.tagName() != null ? el.tagName() : tag ? el.eventNames().get(0) : null;
            rows.add(row(label, tag ? "tag" : "gap", i,
                    el.range() == null ? null : el.range().start(),
                    el.range() == null ? null : el.range().end(), slotMs.get(i + 1)));
        }
        rows.add(row("Suffix", "suffix", null, null, null, slotMs.get(Integer.MAX_VALUE)));
        return rows;
    }

    private static ModelRow row(String label, String kind, Integer element, Integer start, Integer end,
                                List<Long> ms) {
        if (ms == null || ms.isEmpty()) {
            return new ModelRow(label, "gap".equals(kind), 0, kind, element, start, end, null, null);
        }
        List<Long> sorted = ms.stream().sorted().toList();
        return new ModelRow(label, "gap".equals(kind), sorted.size(), kind, element, start, end,
                nearestRank(sorted, 0.5), nearestRank(sorted, 0.9));
    }

    private static long nearestRank(List<Long> sorted, double p) {
        int rank = (int) Math.ceil(p * sorted.size());
        return sorted.get(Math.max(1, rank) - 1);
    }

    /**
     * One row of the sequence model: a pattern element (or Prefix/Suffix) and how many
     * sequences have a non-empty segment for it.
     */
    public record ModelRow(String label, boolean gap, int count, String kind, Integer element,
                           Integer sourceStart, Integer sourceEnd,
                           Long medianOriginalMs, Long p90OriginalMs) {}

    /**
     * One example sequence for the examples pane. Spans and segments index into {@code events}; when
     * {@code truncated}, those starting past the cut are dropped and those crossing it end at it (a
     * cut segment's {@code count} and times still describe the whole segment).
     */
    public record SolSequenceExample(
            String entityId,
            List<String> events,
            Map<String, TagSpan> tags,
            boolean matched,
            boolean truncated,
            List<SolSegments.Segment> segments,
            List<Instant> timestamps,
            long originalTotalMs,
            long replayedTotalMs,
            List<RecordedEvent> recorded,
            boolean recordedTruncated,
            List<Integer> sources,
            List<Long> offsetsMs,
            List<Integer> pathNodes,
            List<Integer> recordedPathNodes,
            /** Per shown recorded record: whether any reshaped event (uncapped) replays it. */
            List<Boolean> recordedKept
    ) {}

    /** One recorded (pre-SOL) event of an example; {@code event} is the name SOL sees. */
    public record RecordedEvent(String event, Instant ts, String topic, int partition, long offset) {}

    /** Aggregate result of {@link #matchAcrossEntities}. */
    public record SolBatchResult(
            int totalSequences,
            int matchedSequences,
            List<ModelRow> model,
            List<SolSequenceExample> examples,
            long originalTotalMs,
            long replayedTotalMs,
            int matchOperation,
            List<NextEvents> next,
            SolSunburst.Trees sunburst,
            /** Entities with events in the window and types, of which {@code totalSequences} were scanned. */
            long entityTotal
    ) {}

    /** What follows {@code event} inside pattern {@code element}'s segment, over matched sequences. */
    public record NextEvents(int element, String event, List<Share> next) {}

    /** One following event with its count and share of all follow-ups of that (element, event). */
    public record Share(String event, int count, double share) {}

    /** A tag's half-open index range within the sequence. */
    public record TagSpan(int from, int to) {
        public int length() { return to - from; }
    }

    /** Result of a SOL match operation against one entity sequence. */
    public record SolMatchResult(
            List<EntityRecord> records,
            boolean matched,
            List<String> unexpectedNulls,
            /** Tag name → half-open span over {@code records} (indices into that list). */
            Map<String, TagSpan> tags,
            /** {@code records.size()} — the denominator for coverage bars. */
            int sequenceLength
    ) {}
}
