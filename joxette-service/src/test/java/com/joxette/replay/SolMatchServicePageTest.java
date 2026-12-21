package com.joxette.replay;

import com.github.benmanes.caffeine.cache.Ticker;
import com.joxette.api.error.InvalidCursorException;
import com.joxette.replay.SolMatchService.SolBatchResult;
import com.joxette.replay.SolMatchService.SolSequenceExample;
import com.joxette.streams.SequencePageCache;
import com.joxette.streams.SolIndexFields;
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

import java.sql.SQLException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.IntPredicate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.mock;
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

    private StreamSequenceLoader loader;
    private SolMatchService service;

    /** entityId → event names, sorted by id as the loader serves them. */
    private final TreeMap<String, List<String>> sequences = new TreeMap<>();
    /** entityId → whether its records carry {@code {"status":"x"}}. */
    private final TreeMap<String, Boolean> flagged = new TreeMap<>();

    @BeforeEach
    void setUp() {
        loader = mock(StreamSequenceLoader.class);
        SolIndexFields indexFields = mock(SolIndexFields.class);
        when(indexFields.fieldsByTopic("order")).thenReturn(Map.of());
        service = new SolMatchService(mock(EntityReplayService.class), loader, indexFields,
                new SequencePageCache(64L << 20, Ticker.systemTicker()));

        when(loader.countEntities(eq("order"), any())).thenAnswer(inv -> (long) sequences.size());
        when(loader.loadPage(eq("order"), any(), any(), nullable(String.class), anyInt())).thenAnswer(inv -> {
            String after = inv.getArgument(3);
            int size = inv.getArgument(4);
            List<String> ids = new ArrayList<>(after == null ? sequences.keySet()
                    : sequences.tailMap(after, false).keySet());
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
        int seed = Integer.parseInt(id.substring(1));
        String json = flagged.get(id) ? "{\"status\":\"x\"}" : "{\"status\":\"y\"}";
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
            return service.previewPage("order", SolParser.parseProgram(query), Map.of(), OPTIONS, 2.0, cursor,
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
}
