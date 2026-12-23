package com.joxette.replay;

import com.joxette.api.error.InvalidCursorException;
import com.joxette.api.error.ValidationException;
import com.joxette.replay.SolMatchService.SolBatchResult;
import com.joxette.replay.SolMatchService.SolGroupsResult;
import com.joxette.replay.SolMatchService.SolSequenceExample;
import com.joxette.streams.SequencePageCache;
import com.joxette.streams.SolIndexFields;
import com.joxette.streams.SolParam;
import com.joxette.streams.StreamSequenceLoader;
import com.joxette.streams.StreamSequenceLoader.LoadOptions;
import com.joxette.streams.StreamSequenceLoader.LoadedSequence;
import com.joxette.streams.StreamSequenceLoader.SequencePage;
import com.sol.parser.SolParser;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.sql.SQLException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntPredicate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.when;

/**
 * Page mode of {@link SolMatchService#previewPage}: one cursor page of rows per request, with running totals equal to
 * count mode over the same leading entities.
 */
@ExtendWith(CursorSigningKeyTestExtension.class)
class SolMatchServicePageTest {

    private static final Instant T0 = Instant.EPOCH;
    private static final String QUERY = "match H(home) >> C(click)* >> search";
    private static final LoadOptions OPTIONS = new LoadOptions(null, null, null);

    /** The page cache's clock (max age 60 s). */
    private final AtomicLong nanos = new AtomicLong();
    private StreamSequenceLoader loader;
    private SolMatchService service;

    /** entityId → event names, sorted by id as the loader serves them. */
    private final TreeMap<String, List<String>> sequences = new TreeMap<>();
    /** entityId → whether its records carry {@code {"status":"x"}}. */
    private final TreeMap<String, Boolean> flagged = new TreeMap<>();
    /** When set, every record's value instead of the flagged status. */
    private String valueJson;

    @BeforeEach
    void setUp() {
        loader = mock(StreamSequenceLoader.class);
        SolIndexFields indexFields = mock(SolIndexFields.class);
        when(indexFields.fieldsByTopic("order")).thenReturn(Map.of());
        service = new SolMatchService(mock(EntityReplayService.class), loader, indexFields,
                new SequencePageCache(Duration.ofSeconds(60), 64L << 20, nanos::get));

        when(loader.countEntities(eq("order"), any())).thenAnswer(inv -> (long) sequences.size());
        when(loader.loadPage(eq("order"), any(), any(), nullable(String.class), anyInt())).thenAnswer(inv -> {
            String after = inv.getArgument(3);
            int size = inv.getArgument(4);
            Comparator<String> order = inv.<LoadOptions>getArgument(1).pageOrder();
            List<String> ids = new ArrayList<>(sequences.keySet().stream().sorted(order)
                    .filter(id -> after == null || order.compare(id, after) > 0).toList());
            boolean more = ids.size() > size;
            if (more) ids = ids.subList(0, size);
            List<LoadedSequence> page = ids.stream().map(this::loaded).toList();
            return new SequencePage(page, ids.isEmpty() ? null : ids.getLast(), more);
        });
        when(loader.loadEntities(eq("order"), anyList(), any(), any())).thenAnswer(inv -> {
            List<String> ids = inv.getArgument(1);
            return ids.stream().filter(sequences::containsKey).map(this::loaded).toList();
        });
    }

    /** {@code n} entities; those for which {@code matches} holds match {@link #QUERY}, every other one is flagged. */
    private void entities(int n, IntPredicate matches) {
        for (int i = 0; i < n; i++) {
            String id = "e%04d".formatted(i);
            if (matches.test(i)) {
                List<String> names = new ArrayList<>(List.of("home"));
                for (int c = 0; c < i % 4; c++) names.add("click");
                names.add("search");
                sequences.put(id, names);
            } else {
                sequences.put(id, List.of("search", "home", "view"));
            }
            flagged.put(id, i % 2 == 0);
        }
    }

    private LoadedSequence loaded(String id) {
        List<String> names = sequences.get(id);
        List<EntityRecord> records = new ArrayList<>();
        long ts = 0;
        int seed = Math.floorMod(id.hashCode(), 1000);
        String json = valueJson != null ? valueJson
                : flagged.get(id) ? "{\"status\":\"x\"}" : "{\"status\":\"y\"}";
        String value = Base64.getUrlEncoder().withoutPadding().encodeToString(json.getBytes(StandardCharsets.UTF_8));
        for (int k = 0; k < names.size(); k++) {
            ts += 1 + (seed * 7L + k * 3L) % 11;
            records.add(new EntityRecord(id, names.get(k), "t", 0, k, T0.plusSeconds(ts), T0.plusSeconds(ts),
                    null, value, List.of()));
        }
        return new LoadedSequence(id, records, Collections.nCopies(records.size(), Map.of()));
    }

    private SolBatchResult page(String query, String cursor, boolean includeUnmatched) {
        try {
            return service.previewPage("order", query, SolParser.parseProgram(query), Map.of(), OPTIONS, 2.0, cursor,
                    includeUnmatched);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private SolBatchResult countMode(String query, int maxSequences) {
        try {
            return service.matchAcrossEntities("order", SolParser.parseProgram(query), Map.of(), OPTIONS, 2.0,
                    maxSequences, 5000);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void aSamplesPagesCoverEveryEntityOnceWithCountModesTotals() throws Exception {
        entities(250, i -> i % 3 == 0);
        LoadOptions sampled = new LoadOptions(null, null, null, 7);
        List<String> seen = new ArrayList<>();
        SolBatchResult r = null;
        do {
            r = service.previewPage("order", QUERY, SolParser.parseProgram(QUERY), Map.of(), sampled, 2.0,
                    r == null ? null : r.nextCursor(), true);
            seen.addAll(ids(r));
        } while (r.nextCursor() != null);

        assertThat(seen).containsExactlyInAnyOrderElementsOf(sequences.keySet());
        assertThat(seen.subList(0, 100)).isNotEqualTo(new ArrayList<>(sequences.keySet()).subList(0, 100));
        // the sunburst's nodes are numbered as they are met, so its order may differ
        SolBatchResult count = countMode(QUERY, 5000);
        assertThat(r.totalSequences()).isEqualTo(count.totalSequences());
        assertThat(r.matchedSequences()).isEqualTo(count.matchedSequences());
        assertThat(r.model()).isEqualTo(count.model());
        assertThat(r.next()).isEqualTo(count.next());

        String cursor = service.previewPage("order", QUERY, SolParser.parseProgram(QUERY), Map.of(), sampled, 2.0,
                null, true).nextCursor();
        assertThatThrownBy(() -> page(QUERY, cursor, true)).isInstanceOf(InvalidCursorException.class);
    }

    @Test
    void entityExamplesAreTheAskedOnesInOrderMatchedOrNot() {
        entities(5, i -> i % 2 == 0);

        SolBatchResult r = service.entityExamples("order", SolParser.parseProgram(QUERY), Map.of(), OPTIONS, 2.0,
                List.of("e0003", "gone", "e0002"));

        assertThat(r.examples()).extracting(SolSequenceExample::entityId, SolSequenceExample::matched)
                .containsExactly(tuple("e0003", false), tuple("e0002", true));
        assertThat(r.totalSequences()).isEqualTo(2);
        assertThat(r.nextCursor()).isNull();
        assertThatThrownBy(() -> service.entityExamples("order", SolParser.parseProgram(QUERY), Map.of(), OPTIONS, 2.0,
                Collections.nCopies(21, "e0001"))).isInstanceOf(ValidationException.class);
    }

    private static List<String> ids(SolBatchResult r) {
        return r.examples().stream().map(SolSequenceExample::entityId).toList();
    }

    private static void assertSameTotals(SolBatchResult page, SolBatchResult count) {
        assertThat(page.totalSequences()).isEqualTo(count.totalSequences());
        assertThat(page.matchedSequences()).isEqualTo(count.matchedSequences());
        assertThat(page.model()).isEqualTo(count.model());
        assertThat(page.next()).isEqualTo(count.next());
        assertThat(page.sunburst()).isEqualTo(count.sunburst());
        assertThat(page.originalTotalMs()).isEqualTo(count.originalTotalMs());
        assertThat(page.replayedTotalMs()).isEqualTo(count.replayedTotalMs());
        assertThat(page.matchOperation()).isEqualTo(count.matchOperation());
        assertThat(page.entityTotal()).isEqualTo(count.entityTotal());
    }

    @Test
    void bothModesListTheDeclaredParamsInOrder() {
        entities(3, i -> true);
        String declared = "param plan = 'pro'\nparam cap = 2h\n" + QUERY;
        List<SolParam> expected = List.of(new SolParam("plan", "string", "pro"),
                new SolParam("cap", "duration", "2h"));

        assertThat(page(declared, null, false).params()).isEqualTo(expected);
        assertThat(countMode(declared, 100).params()).isEqualTo(expected);
        assertThat(page(QUERY, null, false).params()).isEmpty();
        assertThat(countMode(QUERY, 100).params()).isEmpty();
    }

    @Test
    void pagesMatchCountMode() {
        entities(250, i -> i % 3 != 1);

        List<String> rows = new ArrayList<>();
        String cursor = null;
        for (int k = 1; k <= 3; k++) {
            SolBatchResult r = page(QUERY, cursor, false);
            SolBatchResult count = countMode(QUERY, Math.min(100 * k, 250));

            assertThat(r.pagesScanned()).isEqualTo(1);
            assertSameTotals(r, count);
            // a row is exactly count mode's example for the same entity, paths looked up in the same tree
            List<SolSequenceExample> sameIds = count.examples().stream()
                    .filter(e -> ids(r).contains(e.entityId())).toList();
            assertThat(r.examples()).isEqualTo(sameIds);
            assertThat(r.examples()).allMatch(SolSequenceExample::matched);
            rows.addAll(ids(r));
            cursor = r.nextCursor();
            assertThat(cursor == null).isEqualTo(k == 3);
        }
        List<String> matched = sequences.keySet().stream()
                .filter(id -> Integer.parseInt(id.substring(1)) % 3 != 1).toList();
        assertThat(rows).isEqualTo(matched).doesNotHaveDuplicates();
    }

    @Test
    void emptyPagesAreSkippedUpToTheFirstRow() {
        entities(1200, i -> i >= 500 && i < 600);

        SolBatchResult r = page(QUERY, null, false);

        assertThat(r.pagesScanned()).isEqualTo(6);
        assertThat(ids(r)).hasSize(100).first().isEqualTo("e0500");
        assertThat(r.nextCursor()).isNotNull();
        assertSameTotals(r, countMode(QUERY, 600));
    }

    @Test
    void aRequestStopsAfterTenEmptyPagesAndTheNextOneReachesTheEnd() {
        entities(1200, i -> false);

        SolBatchResult first = page(QUERY, null, false);
        assertThat(first.pagesScanned()).isEqualTo(10);
        assertThat(first.examples()).isEmpty();
        assertThat(first.nextCursor()).isNotNull();
        assertThat(first.totalSequences()).isEqualTo(1000);

        SolBatchResult second = page(QUERY, first.nextCursor(), false);
        assertThat(second.pagesScanned()).isEqualTo(2);
        assertThat(second.examples()).isEmpty();
        assertThat(second.nextCursor()).isNull();
        assertSameTotals(second, countMode(QUERY, 1200));
    }

    @Test
    void includeUnmatchedMakesEveryEntityOfThePageARowMatchedFirst() {
        entities(250, i -> i % 3 != 1);

        SolBatchResult r = page(QUERY, null, true);

        assertThat(r.pagesScanned()).isEqualTo(1);
        assertThat(r.examples()).hasSize(100);
        List<String> pageIds = new ArrayList<>(sequences.keySet()).subList(0, 100);
        List<String> expected = new ArrayList<>(pageIds.stream()
                .filter(id -> Integer.parseInt(id.substring(1)) % 3 != 1).toList());
        expected.addAll(pageIds.stream().filter(id -> Integer.parseInt(id.substring(1)) % 3 == 1).toList());
        assertThat(ids(r)).isEqualTo(expected);
        assertThat(r.examples().stream().map(SolSequenceExample::matched).toList())
                .isSortedAccordingTo((a, b) -> Boolean.compare(b, a));
    }

    @Test
    void aQueryEditKeepsTheCursorValid() {
        entities(250, i -> i % 3 != 1);
        String b = "match A(home) if A[0].status = 'x'";

        SolBatchResult first = page(QUERY, null, false);
        SolBatchResult second = page(b, first.nextCursor(), false);

        assertThat(second.pagesScanned()).isEqualTo(1);
        assertSameTotals(second, countMode(b, 200));
        assertThat(ids(second)).isNotEmpty().allMatch(id -> {
            int i = Integer.parseInt(id.substring(1));
            return i >= 100 && i < 200 && i % 2 == 0;
        });
    }

    @Test
    void earlierPagesAreMergedFromCachedPartials() {
        entities(250, i -> i % 3 != 1);
        SolBatchResult first = page(QUERY, null, false);
        int pageLoads = loadPageCalls();

        page(QUERY, first.nextCursor(), false);

        assertThat(loadPageCalls() - pageLoads).isEqualTo(1);   // only the new page
    }

    /**
     * Programs that differ only in a literal's type ({@code 1} vs {@code '1'}) print alike, but must not share
     * partials: each page answers with its own program's totals and rows.
     */
    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '`', value = {
            "{\"status\":\"1\"}    | 1    | '1'",
            "{\"status\":\"true\"} | true | 'true'",
            "{\"status\":\"null\"} | null | 'null'",
    })
    void programsDifferingOnlyInALiteralsTypeDontSharePartials(String json, String typed, String quoted) {
        entities(150, i -> true);
        valueJson = json;
        String a = "match A(home) if A[0].status = " + typed;
        String b = "match A(home) if A[0].status = " + quoted;

        SolBatchResult first = page(a, null, true);
        SolBatchResult second = page(b, null, true);

        assertSameTotals(first, countMode(a, 100));
        assertSameTotals(second, countMode(b, 100));
        assertThat(first.matchedSequences()).isNotEqualTo(second.matchedSequences());
        assertThat(second.examples().stream().map(SolSequenceExample::matched).toList())
                .isEqualTo(countMode(b, 100).examples().stream().map(SolSequenceExample::matched).toList());
    }

    @ParameterizedTest
    @CsvSource({"payment, , ", "order, 2026-01-01T00:00:00Z, "})
    void aCursorOfAnotherTypeOrWindowIsRejected(String type, Instant from, Instant to) {
        entities(250, i -> true);
        String foreign = new PreviewCursor("e0099", PreviewCursor.fingerprint(type, from, to, null)).encode();

        assertThatThrownBy(() -> page(QUERY, foreign, false)).isInstanceOf(InvalidCursorException.class);
        assertThat(loadPageCalls()).isZero();
    }

    private int loadPageCalls() {
        return (int) mockingDetails(loader).getInvocations().stream()
                .filter(i -> i.getMethod().getName().equals("loadPage")).count();
    }

    /**
     * Program B's partial of page 1 is scanned at t50 from the page loaded at t0; at t70 the page has expired but the
     * partial has not, and an entity recorded since sorts before the page's old last id. The next page must start after
     * the id the partial ends at, or entities are counted and shown twice.
     */
    @Test
    void aPartialOutlivingItsPageKeepsItsOwnBoundary() {
        entities(250, i -> true);
        String b = "match A(home) >> * >> search";

        page(QUERY, null, false);                       // t0: page 1 loaded
        advance(Duration.ofSeconds(50));
        page(b, null, false);                           // t50: B's partial of page 1, from the cached page
        advance(Duration.ofSeconds(20));                // t70: page 1 expired, B's partial not
        sequences.put("e0050a", List.of("home", "search"));
        flagged.put("e0050a", true);

        List<String> rows = new ArrayList<>();
        int total = 0;
        String cursor = null;
        do {
            SolBatchResult r = page(b, cursor, false);
            rows.addAll(ids(r));
            total = r.totalSequences();
            cursor = r.nextCursor();
        } while (cursor != null);

        assertThat(rows).doesNotHaveDuplicates();
        assertThat(total).isEqualTo(rows.size());       // every scanned entity matches: nothing counted twice
    }

    /**
     * An entity whose loaded records are empty (none of its events in the message types) is neither scanned, counted
     * nor a row, in page mode as in count mode: pages 1..n equal count mode over their non-empty sequences.
     */
    @Test
    void anEmptySequenceIsSkippedAsInCountMode() {
        entities(250, i -> i % 3 != 1);
        sequences.put("e0050", List.of());
        sequences.put("e0120", List.of());

        SolBatchResult first = page(QUERY, null, true);
        assertThat(first.totalSequences()).isEqualTo(99);
        assertThat(ids(first)).hasSize(99).doesNotContain("e0050");
        assertSameTotals(first, countMode(QUERY, 99));

        SolBatchResult second = page(QUERY, first.nextCursor(), true);
        assertThat(ids(second)).doesNotContain("e0120");
        assertSameTotals(second, countMode(QUERY, 198));

        SolBatchResult third = page(QUERY, second.nextCursor(), true);
        assertThat(third.nextCursor()).isNull();
        assertSameTotals(third, countMode(QUERY, 248));
    }

    private void advance(Duration d) {
        nanos.addAndGet(d.toNanos());
    }

    @Test
    void rowsAreNeverRepeatedAcrossRequests() {
        entities(1200, i -> i % 250 == 0);
        List<String> rows = new ArrayList<>();
        String cursor = null;
        int requests = 0;
        do {
            SolBatchResult r = page(QUERY, cursor, false);
            rows.addAll(ids(r));
            cursor = r.nextCursor();
            requests++;
        } while (cursor != null);

        assertThat(rows).containsExactly("e0000", "e0250", "e0500", "e0750", "e1000");
        assertThat(new HashSet<>(rows)).hasSize(5);
        assertThat(requests).isEqualTo(6);   // the last one scans the trailing page with no row
    }

    @Test
    void exampleCarriesFieldsPiecesAndOccurrences() {
        sequences.put("e0", List.of("x", "a", "b", "x", "a", "b", "x"));
        flagged.put("e0", true);

        SolSequenceExample ex = page("match split A(a) >> B(b)", null, false).examples().getFirst();

        assertThat(ex.matched()).isTrue();
        assertThat(ex.segments()).filteredOn(s -> s.kind().equals("tag"))
                .extracting(SolSegments.Segment::label, SolSegments.Segment::from, SolSegments.Segment::to)
                .containsExactly(tuple("A", 1, 2), tuple("B", 2, 3));
        assertThat(ex.fields()).containsEntry("split_count", 2L).doesNotContainKey("entity_id");
        assertThat(ex.pieces()).extracting(SolMatchService.PieceView::from, SolMatchService.PieceView::to)
                .containsExactly(tuple(0, 3), tuple(3, 6), tuple(6, 7));
        assertThat(ex.pieces()).allSatisfy(p -> assertThat(p.fields()).doesNotContainKey("entity_id"));
        assertThat(ex.pieces().get(1).fields()).containsEntry("split_index", 1L);
        assertThat(ex.piecesCut()).isZero();
        assertThat(ex.occurrences()).containsExactly(
                new SolSegments.Occurrence(1, "tag", "A", 0, 4, 5),
                new SolSegments.Occurrence(1, "tag", "B", 1, 5, 6));
    }

    @Test
    void piecesPastTheCapAreCounted() {
        List<String> names = new ArrayList<>(List.of("a", "b"));
        names.addAll(Collections.nCopies(80, "x"));
        names.addAll(List.of("a", "b", "x"));
        sequences.put("e0", names);
        flagged.put("e0", true);

        SolSequenceExample ex = page("match split A(a) >> B(b)", null, false).examples().getFirst();

        assertThat(ex.matched()).isTrue();
        assertThat(ex.pieces()).extracting(SolMatchService.PieceView::from, SolMatchService.PieceView::to)
                .containsExactly(tuple(0, 2), tuple(2, SolMatchService.MAX_EXAMPLE_EVENTS));
        assertThat(ex.piecesCut()).isEqualTo(1);
        assertThat(ex.occurrences()).isEmpty();
    }

    @Test
    void fieldValuesAreNumbersBooleansAndStringsOrText() {
        sequences.put("e0", List.of("a", "b"));
        flagged.put("e0", true);

        SolSequenceExample ex = page("match A(a)\nset n = 2\nset s = 'x'\nset on = true\nset d = 1s", null, false)
                .examples().getFirst();

        assertThat(ex.fields()).containsEntry("n", 2L).containsEntry("s", "x").containsEntry("on", true)
                .containsEntry("d", "PT1S").doesNotContainKey("entity_id");
        assertThat(ex.pieces().getFirst().fields()).containsEntry("d", "PT1S");
    }

    private SolGroupsResult groups(String query, int maxSequences, String groupBy, String measure) {
        return groups(query, maxSequences, groupBy, measure, false);
    }

    private SolGroupsResult groups(String query, int maxSequences, String groupBy, String measure, boolean refresh) {
        try {
            return service.groups("order", query, SolParser.parseProgram(query), Map.of(), OPTIONS, 2.0, maxSequences,
                    groupBy, measure, refresh);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    /** The service with small unit limits. */
    private void limitUnits(int perPage, int perAnswer) {
        SolIndexFields indexFields = mock(SolIndexFields.class);
        when(indexFields.fieldsByTopic("order")).thenReturn(Map.of());
        service = new SolMatchService(mock(EntityReplayService.class), loader, indexFields,
                new SequencePageCache(Duration.ofSeconds(60), 64L << 20, nanos::get), perPage, perAnswer);
    }

    /** 250 entities of three pieces each: 300 units on a whole page, 150 on the last. */
    @ParameterizedTest
    @CsvSource({
            // per page, per answer, asked, scanned, limit reached, has more
            "300, 750, 5000, 250, false, false",
            "300, 749, 5000, 200, true,  true",
            "300, 600, 200,  200, false, true",
            "300, 599, 200,  100, true,  true",
            "300, 299, 5000, 0,   true,  true",
            "299, 750, 5000, 0,   true,  true",
    })
    void groupsStopBeforeThePageThatPassesTheUnitLimit(int perPage, int perAnswer, int asked, int scanned,
                                                       boolean limitReached, boolean hasMore) {
        for (int i = 0; i < 250; i++) {
            sequences.put("e%04d".formatted(i), List.of("a", "a", "a"));
            flagged.put("e%04d".formatted(i), true);
        }
        limitUnits(perPage, perAnswer);

        SolGroupsResult r = groups("match split a", asked, null, null);

        assertThat(r.unitLimitReached()).isEqualTo(limitReached);
        assertThat(r.scanned()).isEqualTo(scanned);
        assertThat(r.all().units()).isEqualTo(3 * scanned);
        assertThat(r.hasMore()).isEqualTo(hasMore);
        assertThat(r.unit()).isEqualTo("piece");
        assertThat(r.groupBy()).isEqualTo("#matched");
        if (scanned == 0) {
            assertThat(r.groups()).isEmpty();
            assertThat(r.fields()).isEmpty();
            assertThat(r.all()).isEqualTo(new SolGroups.Row(null, 0, 0, null, null, 0, null, null));
        }
    }

    @Test
    void theUnitLimits() {
        assertThat(SolMatchService.MAX_PAGE_UNITS).isEqualTo(50_000);
        assertThat(SolMatchService.MAX_GROUP_UNITS).isEqualTo(200_000);
    }

    /** The previews need no units, so a request over many pages must not hold them. */
    @Test
    void thePreviewsMergePartialsWithoutUnits() {
        entities(250, i -> i % 3 != 1);
        String cursor = page(QUERY, null, false).nextCursor();
        try (var partials = mockStatic(SolScanPartial.class, CALLS_REAL_METHODS)) {
            page(QUERY, cursor, false);
            countMode(QUERY, 250);
            partials.verify(() -> SolScanPartial.merge(argThat(ps ->
                    ps.size() >= 2 && ps.stream().allMatch(p -> p.units().isEmpty()))), times(2));
        }
        // the cached ones keep theirs for the table
        assertThat(groups(QUERY, 200, null, null).all().units()).isEqualTo(200);
    }

    @ParameterizedTest
    @CsvSource({
            // seconds since the scan, refresh, pages read again
            "59, true,  0",
            "60, true,  3",
            "70, true,  3",
            "70, false, 0",
    })
    void aRefreshRescansPagesScannedBeforeTheMaxAge(int seconds, boolean refresh, int reloaded) {
        entities(250, i -> i % 3 != 1);
        groups(QUERY, 5000, null, null);
        sequences.put("e0000a", List.of("home", "search"));   // recorded since
        flagged.put("e0000a", true);
        int before = loadPageCalls();
        advance(Duration.ofSeconds(seconds));

        SolGroupsResult r = groups(QUERY, 5000, null, null, refresh);

        assertThat(loadPageCalls() - before).isEqualTo(reloaded);
        assertThat(r.scanned()).isEqualTo(reloaded > 0 ? 251 : 250);
        // the new scans replaced the old ones
        assertThat(groups(QUERY, 5000, null, null).scanned()).isEqualTo(r.scanned());
        assertThat(loadPageCalls() - before).isEqualTo(reloaded);
    }

    private int calls(String method) {
        return (int) mockingDetails(loader).getInvocations().stream()
                .filter(i -> i.getMethod().getName().equals(method)).count();
    }

    @ParameterizedTest
    @CsvSource({
            "150,        200, true",
            "100,        100, true",
            "101,        200, true",
            "200,        200, true",
            "201,        250, false",
            "5000,       250, false",
            "2147483647, 250, false",
            "0,          100, true",
            "-5,         100, true",
    })
    void groupsScanWholePagesUpToMaxSequencesOrTheEnd(int maxSequences, int scanned, boolean hasMore) {
        entities(250, i -> i % 3 != 1);

        SolGroupsResult r = groups(QUERY, maxSequences, null, null);

        assertThat(r.scanned()).isEqualTo(scanned);
        assertThat(r.hasMore()).isEqualTo(hasMore);
        assertThat(r.entityTotal()).isEqualTo(250);
        assertThat(r.scanned()).isEqualTo(countMode(QUERY, scanned).totalSequences());
    }

    @Test
    void groupsScanAtMostFiftyPages() {
        entities(5100, i -> false);

        SolGroupsResult r = groups(QUERY, Integer.MAX_VALUE, null, null);

        assertThat(r.scanned()).isEqualTo(5000);
        assertThat(r.hasMore()).isTrue();
        assertThat(loadPageCalls()).isEqualTo(50);
    }

    @Test
    void groupsAfterASkippedMatchedFilterCountTheMatchedAsCountModeDoes() {
        entities(250, i -> i % 3 != 1);
        String query = QUERY + "\nfilter MATCHED";

        SolGroupsResult r = groups(query, 5000, null, null);
        SolBatchResult count = countMode(query, 5000);

        assertThat(r.matchedFilterSkipped()).isTrue();
        assertThat(r.scanned()).isEqualTo(count.totalSequences());
        // over all pages; the skipped filter does apply to what is left
        assertThat(r.remaining()).isEqualTo(count.matchedSequences()).isLessThan(r.scanned());
        assertThat(r.all().units()).isEqualTo(250);
        assertThat(r.all().matched()).isEqualTo(count.matchedSequences());
        assertThat(r.groupBy()).isEqualTo("#matched");
        assertThat(r.groups()).extracting(SolGroups.Row::value, SolGroups.Row::units)
                .containsExactly(tuple(true, count.matchedSequences()), tuple(false, 250 - count.matchedSequences()));
    }

    @Test
    void anotherGroupAndMeasureReadNoPageAndNoEntity() {
        entities(250, i -> i % 3 != 1);
        String query = QUERY + "\nset first = SEQ[0].name\nset n = 2";

        SolGroupsResult first = groups(query, 5000, null, null);
        int pageLoads = loadPageCalls();
        advance(Duration.ofSeconds(70));   // the pages have expired; the partials have not
        SolGroupsResult second = groups(query, 5000, "n", "n");

        assertThat(pageLoads).isEqualTo(3);
        assertThat(loadPageCalls()).isEqualTo(pageLoads);
        assertThat(calls("loadEntities")).isZero();
        assertThat(first.groupBy()).isEqualTo("first");
        assertThat(second.groupBy()).isEqualTo("n");
        assertThat(second.measure()).isEqualTo("n");
        assertThat(second.all().sum()).isEqualTo(500.0);
    }

    @Test
    void groupsReuseThePartialsThePreviewScanned() {
        entities(250, i -> i % 3 != 1);
        String cursor = null;
        do {
            cursor = page(QUERY, cursor, false).nextCursor();
        } while (cursor != null);
        int pageLoads = loadPageCalls();
        int entityLoads = calls("loadEntities");
        advance(Duration.ofSeconds(70));

        SolGroupsResult r = groups(QUERY, 5000, null, null);

        assertThat(r.scanned()).isEqualTo(250);
        assertThat(loadPageCalls()).isEqualTo(pageLoads);
        assertThat(calls("loadEntities")).isEqualTo(entityLoads);
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"", "  "})
    void aBlankGroupByOrMeasureIsAbsent(String blank) {
        entities(10, i -> true);

        SolGroupsResult r = groups(QUERY, 500, blank, blank);

        assertThat(r.groupBy()).isEqualTo("#matched");
        assertThat(r.measure()).isNull();
    }

    @ParameterizedTest
    @ValueSource(doubles = {0, -1, Double.NaN, Double.POSITIVE_INFINITY})
    void groupsRejectABadSpeed(double speed) {
        assertThatThrownBy(() -> service.groups("order", QUERY, SolParser.parseProgram(QUERY), Map.of(), OPTIONS,
                speed, 500, null, null, false)).isInstanceOf(com.joxette.api.error.ValidationException.class);
    }
}
