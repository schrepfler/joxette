package com.joxette.replay;

import com.joxette.api.error.ValidationException;
import com.joxette.replay.CassetteRecord.Header;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.streams.SequencePageCache;
import com.joxette.streams.SequencePageCache.PageKey;
import com.joxette.streams.SequencePageCache.PageLink;
import com.joxette.streams.SequencePageCache.PagePartial;
import com.joxette.streams.SequencePageCache.PartialKey;
import com.joxette.streams.SequencePageCache.TotalKey;
import com.joxette.streams.SolFieldPlan;
import com.joxette.streams.SolIndexFields;
import com.joxette.streams.SolParam;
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
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import com.sol.model.Tag;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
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
    private final int maxPageUnits;
    private final int maxGroupUnits;

    @Autowired
    public SolMatchService(EntityReplayService entityReplayService, StreamSequenceLoader sequenceLoader,
                           SolIndexFields indexFields, SequencePageCache pageCache) {
        this(entityReplayService, sequenceLoader, indexFields, pageCache, MAX_PAGE_UNITS, MAX_GROUP_UNITS);
    }

    /** With other unit limits (tests). */
    SolMatchService(EntityReplayService entityReplayService, StreamSequenceLoader sequenceLoader,
                    SolIndexFields indexFields, SequencePageCache pageCache, int maxPageUnits, int maxGroupUnits) {
        this.entityReplayService = entityReplayService;
        this.sequenceLoader = sequenceLoader;
        this.indexFields = indexFields;
        this.pageCache = pageCache;
        this.maxPageUnits = maxPageUnits;
        this.maxGroupUnits = maxGroupUnits;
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
     * {@code reached} is over every scanned sequence (see {@link ModelRow}), so the rows are there even when
     * nothing matched.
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

        // each page scans into a partial; their merge gives the totals one scan would
        List<SolScanPartial> partials = new ArrayList<>();
        int total = 0;
        String after = null;
        while (total < maxSequences) {
            String afterId = after;
            SequencePage page = pageCache.page(
                    new PageKey(entityType, options.from(), options.to(), options.messageTypes(), plan.key(),
                            afterId, options.sample()),
                    () -> sequenceLoader.loadPage(entityType, options, plan, afterId, PAGE_SIZE));
            SolScanPartial partial = SolScanPartial.scan(upTo(page.sequences(), maxSequences - total), ops, speed, 0);
            partials.add(partial);
            total += partial.scanned();
            if (!page.hasMore()) break;
            after = page.lastEntityId();
        }
        SolScanPartial.Merged merged = SolScanPartial.merge(partials);
        SolSunburst.Builder sunburst = merged.sunburst();
        SolSunburst.Trees trees = sunburst.build();

        // matched sequences are shown first; unmatched ones only fill the slots left over
        List<String> chosen = new ArrayList<>();
        for (SolScanPartial p : partials) {
            for (String id : p.matchedIds()) {
                if (chosen.size() >= exampleLimit) break;
                chosen.add(id);
            }
        }
        for (SolScanPartial p : partials) {
            for (String id : p.unmatchedIds()) {
                if (chosen.size() >= exampleLimit) break;
                chosen.add(id);
            }
        }
        List<SolSequenceExample> examples = new ArrayList<>(chosen.size());
        if (!chosen.isEmpty()) {
            SolFieldPlan full = SolFieldPlan.forReplay(refs, fields);
            for (LoadedSequence loaded : sequenceLoader.loadEntities(entityType, chosen, options, full)) {
                if (loaded.records().isEmpty()) continue;
                examples.add(fullExample(loaded, ops, merged.pattern(), speed, sunburst));
            }
        }
        return new SolBatchResult(merged.total(), merged.matched(), merged.model(), examples, merged.originalMs(),
                merged.replayedMs(), merged.matchOperation(), merged.next(), trees, entityTotal,
                SolParam.of(program), null, null);
    }

    /** Most entities one {@link #entityExamples} request takes. */
    static final int MAX_ENTITY_EXAMPLES = 20;

    /**
     * The given entities as examples, matched or not, in the order asked for; those without events in the window are
     * left out. Totals, model and sunburst are over these entities only, and nothing is scanned or cached.
     */
    public SolBatchResult entityExamples(String entityType, SolProgram program, Map<String, ?> params,
                                         LoadOptions options, double speed, List<String> entityIds) {
        if (entityIds.size() > MAX_ENTITY_EXAMPLES) {
            throw ValidationException.field("entityIds", "must have at most " + MAX_ENTITY_EXAMPLES + " ids");
        }
        List<SolOperation> ops = program.bind(params == null ? Map.of() : params);
        SolFieldPlan full = SolFieldPlan.forReplay(SolFieldRefs.of(ops), indexFields.fieldsByTopic(entityType));
        List<LoadedSequence> loaded = sequenceLoader.loadEntities(entityType, entityIds, options, full).stream()
                .filter(s -> !s.records().isEmpty()).toList();
        SolScanPartial.Merged merged = SolScanPartial.merge(List.of(SolScanPartial.scan(loaded, ops, speed, 0)));
        SolSunburst.Builder sunburst = merged.sunburst();
        SolSunburst.Trees trees = sunburst.build();
        List<SolSequenceExample> examples = loaded.stream()
                .map(s -> fullExample(s, ops, merged.pattern(), speed, sunburst)).toList();
        return new SolBatchResult(merged.total(), merged.matched(), merged.model(), examples, merged.originalMs(),
                merged.replayedMs(), merged.matchOperation(), merged.next(), trees, loaded.size(),
                SolParam.of(program), null, null);
    }

    /** Pages one page-mode request scans at most while they hold no row. */
    static final int MAX_PAGES_PER_REQUEST = 10;

    /**
     * One page-mode request of the preview: scans pages of {@value #PAGE_SIZE} entities after {@code cursor} (from the
     * start when null) until one holds a row (a matched entity, or any entity with {@code includeUnmatched}),
     * {@value #MAX_PAGES_PER_REQUEST} pages are scanned, or the window ends. Examples are that page's rows (matched
     * ones first), each from a run on the entity's full records. Totals, model, next events and sunburst are over every
     * page from the start up to the last one scanned: each page's {@link SolScanPartial} is cached per program
     * ({@link SequencePageCache#partial}) and merged, so they equal count mode over the same entities.
     *
     * <p>The cursor holds the last entity id of the previous request's last page and is bound to the type, window and
     * message types, not the program: a query edit continues from the same position.
     *
     * @param query   the text {@code program} was parsed from; with {@code params} and {@code speed} it keys the cached
     *                partials ({@link #programFingerprint})
     *
     * @throws com.joxette.api.error.InvalidCursorException a cursor of another type, window or types, or tampered
     */
    public SolBatchResult previewPage(String entityType, String query, SolProgram program, Map<String, ?> params,
                                      LoadOptions options, double speed, String cursor, boolean includeUnmatched)
            throws SQLException {
        if (!(speed > 0) || !Double.isFinite(speed)) {
            throw ValidationException.field("speed", "must be greater than 0");
        }
        String windowFingerprint = PreviewCursor.fingerprint(entityType, options.from(), options.to(),
                options.messageTypes(), options.sample());
        String start = cursor == null ? null : PreviewCursor.decode(cursor, windowFingerprint).lastEntityId();
        List<SolOperation> ops = program.bind(params == null ? Map.of() : params);
        SolFieldRefs.Refs refs = SolFieldRefs.of(ops);
        Map<String, List<IndexedFieldConfig>> fields = indexFields.fieldsByTopic(entityType);
        PageScan scan = new PageScan(entityType, options, SolFieldPlan.forPreview(refs, fields), ops,
                programFingerprint(query, params, speed), speed);
        long entityTotal = pageCache.entityTotal(
                new TotalKey(entityType, options.from(), options.to(), options.messageTypes()),
                () -> sequenceLoader.countEntities(entityType, options));

        List<SolScanPartial> partials = start == null ? new ArrayList<>() : scan.upTo(start);
        List<String> rows = List.of();
        PageLink last;
        int pagesScanned = 0;
        String after = start;
        while (true) {
            Scanned page = scan.page(after);
            partials.add(page.partial().withoutUnits());
            pagesScanned++;
            last = page.link();
            if (includeUnmatched) {
                rows = new ArrayList<>(page.partial().matchedIds());
                rows.addAll(page.partial().unmatchedIds());
            } else {
                rows = page.partial().matchedIds();
            }
            if (!rows.isEmpty() || !last.hasMore() || pagesScanned >= MAX_PAGES_PER_REQUEST) break;
            after = last.lastEntityId();
        }
        SolScanPartial.Merged merged = SolScanPartial.merge(partials);
        SolSunburst.Builder sunburst = merged.sunburst();
        SolSunburst.Trees trees = sunburst.build();

        List<SolSequenceExample> examples = new ArrayList<>(rows.size());
        if (!rows.isEmpty()) {
            SolFieldPlan full = SolFieldPlan.forReplay(refs, fields);
            for (LoadedSequence loaded : sequenceLoader.loadEntities(entityType, rows, options, full)) {
                if (loaded.records().isEmpty()) continue;
                examples.add(fullExample(loaded, ops, merged.pattern(), speed, sunburst));
            }
        }
        String nextCursor = last.hasMore()
                ? new PreviewCursor(last.lastEntityId(), windowFingerprint).encode() : null;
        return new SolBatchResult(merged.total(), merged.matched(), merged.model(), examples, merged.originalMs(),
                merged.replayedMs(), merged.matchOperation(), merged.next(), trees, entityTotal,
                SolParam.of(program), nextCursor, pagesScanned);
    }

    /** Most units ({@link SolScanPartial.Unit}) a cached page keeps; one with more has none for the table. */
    static final int MAX_PAGE_UNITS = 50_000;
    /** Most units one {@link #groups} answer covers. */
    static final int MAX_GROUP_UNITS = 200_000;

    /** Most pages one {@link #groups} call scans: 5,000 entities. */
    static final int MAX_GROUP_PAGES = 50;

    /**
     * The preview's scanned sequences grouped by a field ({@link SolGroups}). Scans whole pages of
     * {@value #PAGE_SIZE} entities until {@code maxSequences} (rounded up to pages, 1 to {@value #MAX_GROUP_PAGES} of
     * them) or the end. The pages' partials are those {@link #previewPage} caches, so another group or measure reads
     * no page again while they are cached. It stops before a page that would take it past {@value #MAX_GROUP_UNITS}
     * units, or that has more than {@value #MAX_PAGE_UNITS} itself ({@code unitLimitReached}): the answer covers the
     * pages before it, possibly none. No example rows are loaded.
     *
     * @param query   the text {@code program} was parsed from, as for {@link #previewPage}
     * @param groupBy a field, {@link SolGroups#MATCHED}, or null or blank for the default
     * @param measure a field, or null or blank for none
     * @param refresh scan the pages again that were scanned at least {@code joxette.sol.preview-cache-max-age} ago
     */
    public SolGroupsResult groups(String entityType, String query, SolProgram program, Map<String, ?> params,
                                  LoadOptions options, double speed, int maxSequences, String groupBy,
                                  String measure, boolean refresh) throws SQLException {
        if (!(speed > 0) || !Double.isFinite(speed)) {
            throw ValidationException.field("speed", "must be greater than 0");
        }
        List<SolOperation> ops = program.bind(params == null ? Map.of() : params);
        Map<String, List<IndexedFieldConfig>> fields = indexFields.fieldsByTopic(entityType);
        PageScan scan = new PageScan(entityType, options, SolFieldPlan.forPreview(SolFieldRefs.of(ops), fields), ops,
                programFingerprint(query, params, speed), speed);
        long entityTotal = pageCache.entityTotal(
                new TotalKey(entityType, options.from(), options.to(), options.messageTypes()),
                () -> sequenceLoader.countEntities(entityType, options));

        int pages = Math.clamp(Math.ceilDiv((long) maxSequences, PAGE_SIZE), 1, MAX_GROUP_PAGES);
        List<SolScanPartial> partials = new ArrayList<>();
        String after = null;
        boolean hasMore;
        int units = 0;
        boolean unitLimitReached = false;
        do {
            Scanned page = scan.page(after, refresh);
            units += page.partial().units().size();
            if (page.partial().unitsCut() || units > maxGroupUnits) {
                unitLimitReached = true;
                hasMore = true;
                break;
            }
            partials.add(page.partial());
            hasMore = page.link().hasMore();
            after = page.link().lastEntityId();
        } while (hasMore && partials.size() < pages);

        SolGroups.Result r = SolGroups.of(partials, SolGroups.Shape.of(ops), blankToNull(groupBy),
                blankToNull(measure));
        return new SolGroupsResult(r.unit(), r.hasMatch(), r.matchedFilterSkipped(), r.restored(),
                unitLimitReached, r.scanned(), entityTotal, r.empty(), r.remaining(), hasMore, r.fields(), r.groupBy(),
                r.measure(), r.all(), r.groups(), r.other(), r.otherValues());
    }

    private static String blankToNull(String s) {
        return s == null || s.isBlank() ? null : s;
    }

    /**
     * The key of a program's cached partials: the SHA-256 (hex) of the query text, the parameters sorted by name with
     * each value's type, and the speed. The text, not the bound operations' printed form, which drops literal types:
     * {@code = 1} and {@code = '1'} print alike but match differently.
     */
    static String programFingerprint(String query, Map<String, ?> params, double speed) {
        StringBuilder canonical = new StringBuilder();
        field(canonical, query);
        canonicalValue(canonical, params == null ? Map.of() : params);
        field(canonical, Double.toString(speed));
        try {
            byte[] digest = java.security.MessageDigest.getInstance("SHA-256")
                    .digest(canonical.toString().getBytes(StandardCharsets.UTF_8));
            return java.util.HexFormat.of().formatHex(digest);
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    /** A length-prefixed field, so no text can pose as a separator. */
    private static void field(StringBuilder out, String text) {
        out.append(text.length()).append(':').append(text);
    }

    /** A value with its type: maps sorted by key, lists in order, scalars as type name and text. */
    private static void canonicalValue(StringBuilder out, Object value) {
        switch (value) {
            case null -> out.append('N');
            case Map<?, ?> map -> {
                java.util.TreeMap<String, Object> sorted = new java.util.TreeMap<>();
                map.forEach((k, v) -> sorted.put(String.valueOf(k), v));
                out.append('M').append(sorted.size()).append('{');
                sorted.forEach((k, v) -> {
                    field(out, k);
                    canonicalValue(out, v);
                });
                out.append('}');
            }
            case List<?> list -> {
                out.append('L').append(list.size()).append('[');
                list.forEach(v -> canonicalValue(out, v));
                out.append(']');
            }
            default -> {
                out.append('S');
                field(out, value.getClass().getName());
                field(out, value.toString());
            }
        }
    }

    /** A page's partial for one program, and where the next page starts. */
    private record Scanned(SolScanPartial partial, PageLink link) {}

    /** Scans pages of one page-mode request through the page cache. */
    private final class PageScan {
        private final String entityType;
        private final LoadOptions options;
        private final SolFieldPlan plan;
        private final List<SolOperation> ops;
        private final String programFingerprint;
        private final double speed;

        PageScan(String entityType, LoadOptions options, SolFieldPlan plan, List<SolOperation> ops,
                 String programFingerprint, double speed) {
            this.entityType = entityType;
            this.options = options;
            this.plan = plan;
            this.ops = ops;
            this.programFingerprint = programFingerprint;
            this.speed = speed;
        }

        private PageKey key(String after) {
            return new PageKey(entityType, options.from(), options.to(), options.messageTypes(), plan.key(), after,
                    options.sample());
        }

        private SequencePage load(PageKey key) {
            return pageCache.page(key, () -> sequenceLoader.loadPage(entityType, options, plan, key.afterEntityId(),
                    PAGE_SIZE));
        }

        /**
         * The page after {@code after}: its partial and the link of the page load it was scanned from, both cached
         * together, so they always describe the same entities; the page is loaded only when the partial is missing.
         */
        Scanned page(String after) {
            return page(after, false);
        }

        /** {@link #page(String)}; with {@code refresh} a partial scanned at least the page max age ago is missing too. */
        Scanned page(String after, boolean refresh) {
            PageKey key = key(after);
            PagePartial cached = pageCache.partial(new PartialKey(key, programFingerprint), refresh, () -> {
                SequencePage page = load(key);
                return new PagePartial(SolScanPartial.scan(page.sequences(), ops, speed, maxPageUnits),
                        PageLink.of(page));
            });
            return new Scanned(cached.partial(), cached.link());
        }

        /**
         * The partials of the pages from the start through the one ending at {@code until}. Should the pages have
         * shifted since (entities recorded or removed), the page that crosses {@code until} is scanned only up to it,
         * so no entity is counted twice. They carry no units: the preview needs none, and a deep cursor covers many pages.
         */
        List<SolScanPartial> upTo(String until) {
            Comparator<String> order = options.pageOrder();
            List<SolScanPartial> out = new ArrayList<>();
            String after = null;
            while (true) {
                Scanned s = page(after);
                if (s.link().lastEntityId() == null) return out;
                if (order.compare(s.link().lastEntityId(), until) > 0) {
                    List<LoadedSequence> head = load(key(after)).sequences().stream()
                            .filter(q -> order.compare(q.entityId(), until) <= 0).toList();
                    out.add(SolScanPartial.scan(head, ops, speed, 0));
                    return out;
                }
                out.add(s.partial().withoutUnits());
                if (s.link().lastEntityId().equals(until) || !s.link().hasMore()) return out;
                after = s.link().lastEntityId();
            }
        }
    }

    /** The leading sequences of {@code page} that hold at most {@code limit} non-empty ones. */
    private static List<LoadedSequence> upTo(List<LoadedSequence> page, int limit) {
        int nonEmpty = 0;
        for (int i = 0; i < page.size(); i++) {
            if (page.get(i).records().isEmpty()) continue;
            if (nonEmpty++ == limit) return page.subList(0, i);
        }
        return page;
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
        return toExample(loaded.entityId(), result, timed, SolSegments.occurrences(result, own), records, sequence,
                sources, offsetsMs, pathNodes, recordedPathNodes);
    }

    /** A matched sequence's replayed and recorded sunburst paths. */
    record Paths(List<SolSunburst.Step> replayed, List<SolSunburst.Step> recorded) {}

    static Paths paths(SolResult result, SolSegments.Timed timed, List<EntityRecord> records,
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
    static List<Integer> fullSources(SolResult result, List<EntityRecord> records) {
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

    static List<NextEvents> buildNext(Map<Integer, Map<String, Map<String, Integer>>> counts) {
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
                                                List<SolSegments.Occurrence> allOccurrences,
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
        List<SolSegments.Occurrence> occurrences = new ArrayList<>();
        for (SolSegments.Occurrence o : allOccurrences) {
            if (o.from() >= MAX_EXAMPLE_EVENTS) continue;
            occurrences.add(o.to() <= MAX_EXAMPLE_EVENTS ? o
                    : new SolSegments.Occurrence(o.occurrence(), o.kind(), o.label(), o.element(), o.from(),
                            MAX_EXAMPLE_EVENTS));
        }
        List<SolResult.Piece> allPieces = result.pieces();
        List<PieceView> pieces = new ArrayList<>();
        for (SolResult.Piece p : allPieces) {
            if (p.from() >= MAX_EXAMPLE_EVENTS) continue;
            pieces.add(new PieceView(p.from(), Math.min(p.to(), MAX_EXAMPLE_EVENTS), fieldsOf(p.dims())));
        }
        Map<String, Object> fields = fieldsOf(result.sequence().dims());
        if (allPieces.size() > 1 && allPieces.getFirst().dims().containsKey("split_count")) {
            fields.put("split_count", allPieces.getFirst().dims().get("split_count"));
        }
        // recorded (pre-SOL) events, capped separately from the reshaped ones
        List<RecordedEvent> recorded = fullRecorded(original, records);
        if (recorded.size() > MAX_EXAMPLE_EVENTS) recorded = recorded.subList(0, MAX_EXAMPLE_EVENTS);
        List<Integer> sources = fullSources.subList(0, Math.min(names.size(), fullSources.size()));
        List<Long> offsetsMs = fullOffsets.subList(0, Math.min(names.size(), fullOffsets.size()));
        return new SolSequenceExample(entityId, names, spans, result.matched(), truncated,
                segments, timestamps, timed.originalTotalMs(), timed.replayedTotalMs(),
                recorded, records.size() > MAX_EXAMPLE_EVENTS, sources, offsetsMs, pathNodes, recordedPathNodes,
                recordedKept(fullSources, recorded.size()),
                fields, pieces, allPieces.size() - pieces.size(), occurrences);
    }

    /**
     * {@code dims} as example fields: without {@code entity_id} (the Entity column shows it) and hidden {@code #}
     * keys; numbers, booleans and strings as they are, any other value (duration, instant, list…) as its text.
     */
    private static Map<String, Object> fieldsOf(Map<String, Object> dims) {
        Map<String, Object> out = new LinkedHashMap<>();
        dims.forEach((k, v) -> {
            if (k.equals("entity_id") || k.startsWith("#")) return;
            out.put(k, v == null || v instanceof Number || v instanceof Boolean || v instanceof String ? v : v.toString());
        });
        return out;
    }

    /** One flag per shown recorded record: true when any reshaped event (full list) maps to it. */
    private static List<Boolean> recordedKept(List<Integer> fullSources, int shown) {
        List<Boolean> kept = new ArrayList<>(java.util.Collections.nCopies(shown, Boolean.FALSE));
        for (Integer j : fullSources) {
            if (j != null && j < shown) kept.set(j, Boolean.TRUE);
        }
        return kept;
    }

    static List<ModelRow> buildModel(List<PatternElement> pattern, int total, int matched,
                                             List<Integer> reachCounts, Map<Integer, List<Long>> slotMs) {
        if (total == 0 || pattern.isEmpty()) return List.of();
        List<ModelRow> rows = new ArrayList<>();
        rows.add(row("Prefix", "prefix", null, null, null, slotMs.get(0), total, true));
        int ordinal = 0; // among the non-anchor elements, as SolResult.reachedElements counts them
        for (int i = 0; i < pattern.size(); i++) {
            PatternElement el = pattern.get(i);
            if (el.isStartAnchor() || el.isEndAnchor()) continue;
            boolean tag = el.tagName() != null || el.eventNames().size() == 1 && el.excluded().isEmpty();
            String label = el.tagName() != null ? el.tagName() : tag ? el.eventNames().get(0) : null;
            int reached = 0;
            for (int k = ++ordinal; k < reachCounts.size(); k++) reached += reachCounts.get(k);
            rows.add(row(label, tag ? "tag" : "gap", i,
                    el.range() == null ? null : el.range().start(),
                    el.range() == null ? null : el.range().end(), slotMs.get(i + 1),
                    reached, el.quantifier().min() == 0));
        }
        rows.add(row("Suffix", "suffix", null, null, null, slotMs.get(Integer.MAX_VALUE), matched, true));
        return rows;
    }

    private static ModelRow row(String label, String kind, Integer element, Integer start, Integer end,
                                List<Long> ms, int reached, boolean optional) {
        if (ms == null || ms.isEmpty()) {
            return new ModelRow(label, "gap".equals(kind), 0, kind, element, start, end, null, null,
                    reached, optional);
        }
        List<Long> sorted = ms.stream().sorted().toList();
        return new ModelRow(label, "gap".equals(kind), sorted.size(), kind, element, start, end,
                nearestRank(sorted, 0.5), nearestRank(sorted, 0.9), reached, optional);
    }

    static long nearestRank(List<Long> sorted, double p) {
        int rank = (int) Math.ceil(p * sorted.size());
        return sorted.get(Math.max(1, rank) - 1);
    }

    /**
     * One row of the sequence model: a pattern element (or Prefix/Suffix) and how many
     * matched sequences have a non-empty segment for it ({@code count}).
     *
     * <p>{@code reached} is how many scanned sequences got at least to this element: some start position satisfies
     * the pattern's elements up to and including it. It is the scanned total for Prefix and the matched total for
     * Suffix, and never rises down the rows. {@code optional} rows allow zero events (Prefix, Suffix and elements
     * whose quantifier starts at 0), so they can't lose a sequence.
     */
    public record ModelRow(String label, boolean gap, int count, String kind, Integer element,
                           Integer sourceStart, Integer sourceEnd,
                           Long medianOriginalMs, Long p90OriginalMs,
                           int reached, boolean optional) {}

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
            List<Boolean> recordedKept,
            /** The final sequence's dims without {@code entity_id}, plus {@code split_count} when split. */
            Map<String, Object> fields,
            /** The split pieces (one {@code [0,n)} piece when unsplit); those starting past the cut are dropped. */
            List<PieceView> pieces,
            /** How many pieces start at or past the cut. */
            int piecesCut,
            /** Tag/gap spans of every later {@code match split} occurrence, cut like {@code segments}. */
            List<SolSegments.Occurrence> occurrences
    ) {}

    /** One split piece of an example: a range of {@code events} and that piece's dims without {@code entity_id}. */
    public record PieceView(int from, int to, Map<String, Object> fields) {}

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
            long entityTotal,
            /** The query's {@code param} declarations, in order, with their defaults (not the values sent). */
            @io.swagger.v3.oas.annotations.media.Schema(description = "The query's `param` declarations, in order, "
                    + "with the defaults it declares, not the values sent; empty without any")
            List<SolParam> params,
            /** Page mode: the cursor of the next page, null after the last; absent in count mode. */
            @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
            String nextCursor,
            /** Page mode: pages this request scanned (more than one when it skipped pages without rows). */
            @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
            Integer pagesScanned
    ) {}

    /**
     * The result of {@link #groups}: {@link SolGroups.Result}'s components, plus {@code entityTotal} (entities with
     * events in the window and types), {@code hasMore} (some of them are past the scanned pages) and
     * {@code unitLimitReached} (the scan stopped at the unit limit).
     */
    public record SolGroupsResult(String unit, boolean hasMatch, boolean matchedFilterSkipped, int restored,
            boolean unitLimitReached, int scanned, long entityTotal, int empty, int remaining,
            boolean hasMore,
            List<SolGroups.Field> fields, String groupBy, String measure, SolGroups.Row all, List<SolGroups.Row> groups, SolGroups.Row other, int otherValues) {}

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
