package com.joxette.replay;

import com.joxette.replay.SolMatchService.SolBatchResult;
import com.joxette.replay.SolMatchService.SolSequenceExample;
import com.github.benmanes.caffeine.cache.Ticker;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.management.IdSource;
import com.joxette.streams.SequencePageCache;
import com.joxette.streams.SolIndexFields;
import com.joxette.streams.StreamSequenceLoader;
import com.joxette.streams.StreamSequenceLoader.LoadOptions;
import com.joxette.streams.StreamSequenceLoader.LoadedSequence;
import com.joxette.streams.StreamSequenceLoader.SequencePage;
import com.sol.parser.SolParser;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link SolMatchService#matchAcrossEntities} — the batch
 * "examples" matcher behind {@code POST /cassettes/entities/{type}/sol-examples}.
 *
 * <p>The loader's pages and full loads are stubbed so the aggregation logic
 * (totals, pattern-ordered model rows incl. Prefix/gap/Suffix, example shaping,
 * caps and truncation) and the page cache are exercised without a database.
 */
class SolMatchServiceBatchTest {

    private static final Instant T0 = Instant.EPOCH;
    private static final IndexedFieldConfig SPORT =
            new IndexedFieldConfig("sportId", IdSource.VALUE, "$.sportId", IndexedFieldType.LONG);

    private StreamSequenceLoader loader;
    private SolMatchService service;
    private SequencePageCache cache;

    /** entityId → ordered event-type names served by the stubbed narrow pages (sorted by id, as the loader does). */
    private final Map<String, List<String>> sequences = new TreeMap<>();
    /** entityId → records the full load returns instead of the narrow ones (none = the same records). */
    private final Map<String, List<EntityRecord>> fullRecords = new HashMap<>();

    @BeforeEach
    void setUp() {
        loader = mock(StreamSequenceLoader.class);
        SolIndexFields indexFields = mock(SolIndexFields.class);
        when(indexFields.fieldsByTopic("order")).thenReturn(Map.of("t", List.of(SPORT)));
        cache = new SequencePageCache(64L << 20, Ticker.systemTicker());
        service = new SolMatchService(mock(EntityReplayService.class), loader, indexFields, cache);

        when(loader.countEntities(eq("order"), any())).thenAnswer(inv -> (long) sequences.size());
        when(loader.loadPage(eq("order"), any(), any(), nullable(String.class), anyInt())).thenAnswer(inv -> {
            String after = inv.getArgument(3);
            int size = inv.getArgument(4);
            List<String> ids = new ArrayList<>(after == null ? sequences.keySet()
                    : ((TreeMap<String, List<String>>) sequences).tailMap(after, false).keySet());
            boolean more = ids.size() > size;
            if (more) ids = ids.subList(0, size);
            List<LoadedSequence> page = ids.stream().map(id -> loaded(id, narrow(id))).toList();
            return new SequencePage(page, ids.isEmpty() ? null : ids.getLast(), more);
        });
        when(loader.loadEntities(eq("order"), anyList(), any(), any())).thenAnswer(inv -> {
            List<String> ids = inv.getArgument(1);
            return ids.stream().filter(sequences::containsKey)
                    .map(id -> loaded(id, fullRecords.getOrDefault(id, narrow(id)))).toList();
        });
    }

    private List<EntityRecord> narrow(String entityId) {
        List<String> names = sequences.get(entityId);
        List<EntityRecord> out = new ArrayList<>();
        for (int i = 0; i < names.size(); i++) out.add(record(entityId, names.get(i), i));
        return out;
    }

    private static LoadedSequence loaded(String entityId, List<EntityRecord> records) {
        return new LoadedSequence(entityId, records, Collections.nCopies(records.size(), Map.of()));
    }

    private SolBatchResult run(String query, Map<String, Object> params, double speed, int max, int ex) {
        try {
            return service.matchAcrossEntities("order", SolParser.parseProgram(query), params,
                    new LoadOptions(null, null, null), speed, max, ex);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private SolBatchResult run(String query, int max) {
        return run(query, Map.of(), 1.0, max, 25);
    }

    private void stubEntities(String... ids) {
        for (String id : ids) sequences.putIfAbsent(id, List.of());
    }

    private void entities(int n) {
        for (int i = 0; i < n; i++) sequences.put("e%04d".formatted(i), List.of("home", "search"));
    }

    private static EntityRecord record(String entityId, String messageType, int i) {
        return new EntityRecord(entityId, messageType, "t", 0, i,
                T0.plusSeconds(i), T0.plusSeconds(i), null, null, List.of());
    }

    private List<String> pageCalls() {
        return mockingDetails(loader).getInvocations().stream()
                .filter(i -> i.getMethod().getName().equals("loadPage"))
                .map(i -> (String) i.getArgument(3))
                .toList();
    }

    @Test
    void walksPagesOf100UntilMaxSequences() {
        entities(300);

        SolBatchResult result = run("match home", 250);

        assertThat(result.totalSequences()).isEqualTo(250);
        assertThat(result.matchedSequences()).isEqualTo(250);
        assertThat(pageCalls()).containsExactly(null, "e0099", "e0199");
        verify(loader, times(3)).loadPage(eq("order"), any(), any(), nullable(String.class), eq(100));
    }

    @Test
    void theSameRequestAgainLoadsNoPage() {
        entities(300);
        SolBatchResult first = run("match home", 250);
        clearInvocations(loader);

        SolBatchResult second = run("match home", 250);

        assertThat(second.totalSequences()).isEqualTo(first.totalSequences());
        assertThat(second.examples()).hasSameSizeAs(first.examples());
        verify(loader, never()).loadPage(any(), any(), any(), any(), anyInt());
        verify(loader, never()).countEntities(any(), any());
    }

    @Test
    void aLargerRequestLoadsOnlyTheMissingPages() {
        entities(300);
        run("match home", 100);
        clearInvocations(loader);

        SolBatchResult result = run("match home", 200);

        assertThat(result.totalSequences()).isEqualTo(200);
        assertThat(pageCalls()).containsExactly("e0099");
    }

    @Test
    void aCommitWithinTheMaxAgeReusesThePages() {
        entities(50);
        run("match home", 100);
        sequences.put("e9999", List.of("home"));         // a recorder commit
        clearInvocations(loader);

        SolBatchResult result = run("match home", 100);

        assertThat(result.totalSequences()).isEqualTo(50);
        assertThat(pageCalls()).isEmpty();
        verify(loader, never()).countEntities(any(), any());
    }

    @Test
    void removedEntityRowsLoadThePagesAgain() {
        entities(50);
        run("match home", 100);
        cache.onEntityRowsRemoved(new com.joxette.erasure.EntityRowsRemoved("order"));
        clearInvocations(loader);

        run("match home", 100);

        assertThat(pageCalls()).containsExactly((String) null);
        verify(loader).countEntities(eq("order"), any());
    }

    @ParameterizedTest(name = "{1} after {0} reloads: {2}")
    @CsvSource(delimiter = '|', value = {
            "match home|match home >> *|false",
            "match A(home) if A.amount > 5|match B(home) >> * if B.amount > 1|false",
            "match A(home) if A.amount > 5|match A(home) if A.ix_sportId = 1|true",
            "match A(home)|match A(home) if A.status = 'x'|true"})
    void aQueryEditReloadsOnlyWhenItsFieldPlanChanges(String before, String after, boolean reloads) {
        entities(10);
        run(before, 100);
        clearInvocations(loader);

        run(after, 100);

        assertThat(pageCalls()).hasSize(reloads ? 1 : 0);
    }

    @Test
    void anIndexFieldReferenceLoadsItsColumn() {
        entities(10);

        run("match A(home) if A.ix_sportId = 1", 100);

        verify(loader).loadPage(eq("order"), any(),
                argThat(plan -> plan.ixNames().contains("ix_sportId") && !plan.fullPayload()), isNull(), eq(100));
        verify(loader).loadEntities(eq("order"), anyList(), any(),
                argThat(plan -> plan.fullPayload() && plan.ixNames().contains("ix_sportId")));
    }

    @Test
    void examplesComeFromTheFullLoadWhileCountsComeFromThePages() {
        sequences.put("e1", List.of("home", "search"));
        sequences.put("e2", List.of("home", "search"));
        fullRecords.put("e1", List.of(
                new EntityRecord("e1", "home", "full", 3, 30, T0, T0, null, "eyJhIjoxfQ", null),
                new EntityRecord("e1", "click", "full", 3, 31, T0.plusSeconds(1), T0, null, null, null),
                new EntityRecord("e1", "search", "full", 3, 32, T0.plusSeconds(5), T0, null, null, null)));

        SolBatchResult result = run("match home >> * >> search", Map.of(), 1.0, 100, 1);

        assertThat(result.totalSequences()).isEqualTo(2);
        assertThat(result.matchedSequences()).isEqualTo(2);
        assertThat(result.originalTotalMs()).isEqualTo(2000);   // two narrow sequences of 1 s each
        SolSequenceExample ex = result.examples().getFirst();
        assertThat(ex.entityId()).isEqualTo("e1");
        assertThat(ex.events()).containsExactly("home", "click", "search");
        assertThat(ex.recorded()).extracting(SolMatchService.RecordedEvent::topic).containsOnly("full");
        assertThat(ex.recorded()).extracting(SolMatchService.RecordedEvent::offset).containsExactly(30L, 31L, 32L);
        assertThat(ex.originalTotalMs()).isEqualTo(5000);
        verify(loader).loadEntities(eq("order"), eq(List.of("e1")), any(), any());
    }

    @Test
    void entityTotalComesFromCountEntities() {
        entities(300);

        SolBatchResult result = run("match home", 10);

        assertThat(result.totalSequences()).isEqualTo(10);
        assertThat(result.entityTotal()).isEqualTo(300);
    }

    @Test
    void aggregatesModelRowsInPatternOrderWithPrefixGapAndSuffix() {
        sequences.put("e1", List.of("home", "click", "search", "tail"));   // gap + suffix
        sequences.put("e2", List.of("home", "search"));                    // adjacent, no gap/suffix
        sequences.put("e3", List.of("intro", "home", "search"));           // prefix
        sequences.put("e4", List.of("click", "click"));                    // unmatched
        stubEntities("e1", "e2", "e3", "e4");

        SolBatchResult result = run("match home >> * >> search", Map.of(), 1.0, 100, 25);

        assertThat(result.totalSequences()).isEqualTo(4);
        assertThat(result.matchedSequences()).isEqualTo(3);

        // Prefix → home → (gap) → search → Suffix, with per-row sequence counts
        assertThat(result.model()).extracting(r -> r.gap() ? "·gap·" : r.label())
                .containsExactly("Prefix", "home", "·gap·", "search", "Suffix");
        assertThat(result.model()).extracting(SolMatchService.ModelRow::count)
                .containsExactly(1, 3, 1, 3, 1);
    }

    @Test
    void examplesCarryEventsSpansAndMatchedFlag() {
        sequences.put("e1", List.of("home", "click", "search"));
        sequences.put("e4", List.of("click", "click"));
        stubEntities("e1", "e4");

        SolBatchResult result = run("match home >> * >> search", Map.of(), 1.0, 100, 25);

        assertThat(result.examples()).hasSize(2);
        SolSequenceExample matched = result.examples().get(0);
        assertThat(matched.entityId()).isEqualTo("e1");
        assertThat(matched.matched()).isTrue();
        assertThat(matched.events()).containsExactly("home", "click", "search");
        assertThat(matched.tags()).containsKeys("home", "search");
        assertThat(matched.tags().get("home").from()).isZero();
        assertThat(matched.tags().get("search").from()).isEqualTo(2);
        // SEQ / MATCHED noise excluded from example spans
        assertThat(matched.tags()).doesNotContainKeys("SEQ", "MATCHED");

        SolSequenceExample unmatched = result.examples().get(1);
        assertThat(unmatched.matched()).isFalse();
        assertThat(unmatched.tags()).isEmpty();
    }

    @Test
    void sunburstCoversMatchedSequencesOnly() {
        sequences.put("e1", List.of("home", "click", "search"));
        sequences.put("e2", List.of("click"));
        stubEntities("e1", "e2");

        SolBatchResult result = run("match home >> * >> search", Map.of(), 1.0, 100, 25);

        assertThat(result.sunburst().replayed().count()).isEqualTo(1);
        assertThat(result.sunburst().recorded().count()).isEqualTo(1);
        assertThat(result.examples().get(0).pathNodes()).hasSize(3);
        assertThat(result.examples().get(0).recordedPathNodes()).hasSize(3);
        assertThat(result.examples().get(1).pathNodes()).isEmpty();
        assertThat(result.examples().get(1).recordedPathNodes()).isEmpty();
    }

    @Test
    void nextEventsPerElement() {
        sequences.put("e1", List.of("a", "b", "c"));
        sequences.put("e2", List.of("a", "b", "d"));
        stubEntities("e1", "e2");

        SolBatchResult result = run("match A(a) >> B(b) >> *", Map.of(), 1.0, 100, 25);

        SolMatchService.NextEvents b = result.next().stream()
                .filter(n -> n.element() == 1 && n.event().equals("b")).findFirst().orElseThrow();
        assertThat(b.next()).containsExactly(
                new SolMatchService.Share("c", 1, 0.5), new SolMatchService.Share("d", 1, 0.5));
    }

    @Test
    void respectsMaxSequencesAndExampleLimit() {
        sequences.put("e1", List.of("home", "search"));
        sequences.put("e2", List.of("home", "search"));
        sequences.put("e3", List.of("home", "search"));
        stubEntities("e1", "e2", "e3");

        SolBatchResult result = run("match home", Map.of(), 1.0, 2, 1);

        assertThat(result.totalSequences()).isEqualTo(2);   // maxSequences cap
        assertThat(result.examples()).hasSize(1);           // exampleLimit cap
    }

    @Test
    void matchedSequencesFillTheExamplesBeforeUnmatchedOnes() {
        sequences.put("a1", List.of("click"));
        sequences.put("a2", List.of("click"));
        sequences.put("a3", List.of("click"));
        sequences.put("m1", List.of("home", "search"));
        sequences.put("m2", List.of("home", "search"));
        stubEntities("a1", "a2", "a3", "m1", "m2");

        SolBatchResult result = run("match home >> search", Map.of(), 1.0, 100, 3);

        assertThat(result.examples()).extracting(SolSequenceExample::entityId)
                .containsExactly("m1", "m2", "a1");
        assertThat(result.examples()).extracting(SolSequenceExample::matched)
                .containsExactly(true, true, false);
    }

    @Test
    void longSequencesAreTruncatedAndOutOfRangeSpansDropped() {
        List<String> names = new ArrayList<>();
        for (int i = 0; i < 100; i++) names.add("step");
        names.add("finale");   // index 100 — beyond the 80-event example cap
        sequences.put("e1", names);
        stubEntities("e1");

        SolBatchResult result = run("match finale", Map.of(), 1.0, 100, 25);

        SolSequenceExample ex = result.examples().get(0);
        assertThat(ex.truncated()).isTrue();
        assertThat(ex.events()).hasSize(SolMatchService.MAX_EXAMPLE_EVENTS);
        // The finale span starts beyond the cap → dropped from the example
        assertThat(ex.tags()).doesNotContainKey("finale");
        // Segments are cut like the events: none starts past the cap, none ends past it
        assertThat(ex.segments()).isNotEmpty()
                .allSatisfy(seg -> assertThat(seg.to()).isLessThanOrEqualTo(SolMatchService.MAX_EXAMPLE_EVENTS))
                .noneSatisfy(seg -> assertThat(seg.kind()).isEqualTo("tag"));
        assertThat(ex.segments().getFirst().kind()).isEqualTo("prefix");
        assertThat(ex.segments().getFirst().count()).isEqualTo(100);   // count/times describe the whole segment
        // …but it still counts toward the aggregate model
        assertThat(result.model()).anySatisfy(r -> {
            if (!r.gap() && "finale".equals(r.label())) assertThat(r.count()).isEqualTo(1);
        });
    }

    @Test
    void modelRowsCarryElementPositionAndTiming() {
        sequences.put("e1", List.of("z", "a", "x", "y", "b", "w"));
        sequences.put("e2", List.of("a", "b"));
        stubEntities("e1", "e2");

        SolBatchResult r = run("match A(a) >> * >> B(b)", Map.of(), 1.0, 100, 25);

        assertThat(r.model()).extracting(SolMatchService.ModelRow::kind)
                .containsExactly("prefix", "tag", "gap", "tag", "suffix");
        var a = r.model().get(1);
        assertThat(a.label()).isEqualTo("A");
        assertThat(a.element()).isZero();
        assertThat(a.sourceStart()).isEqualTo(6);
        assertThat(a.sourceEnd()).isEqualTo(10);
        assertThat(a.count()).isEqualTo(2);
        assertThat(a.medianOriginalMs()).isEqualTo(0L);
        assertThat(a.p90OriginalMs()).isEqualTo(1000L);
        var gap = r.model().get(2);
        assertThat(gap.gap()).isTrue();
        assertThat(gap.element()).isEqualTo(1);
        assertThat(gap.count()).isEqualTo(1);
        assertThat(gap.medianOriginalMs()).isEqualTo(2000L);
        assertThat(r.model().get(3).count()).isEqualTo(2);
        assertThat(r.model().get(0).count()).isEqualTo(1);
        assertThat(r.model().get(4).count()).isEqualTo(1);
        assertThat(r.matchOperation()).isZero();
    }

    @Test
    void modelRowsCarryReach() {
        sequences.put("e1", List.of("a", "x", "b"));
        sequences.put("e2", List.of("a", "x"));
        sequences.put("e3", List.of("x"));
        stubEntities("e1", "e2", "e3");

        SolBatchResult r = run("match A(a) >> * >> B(b)", Map.of(), 1.0, 100, 25);

        assertThat(r.model()).extracting(SolMatchService.ModelRow::reached).containsExactly(3, 2, 2, 1, 1);
        assertThat(r.model()).extracting(SolMatchService.ModelRow::optional)
                .containsExactly(true, false, true, false, true);
    }

    @Test
    void modelHasReachWhenNothingMatched() {
        sequences.put("e1", List.of("a", "x"));
        stubEntities("e1");

        SolBatchResult r = run("match A(a) >> B(b)", Map.of(), 1.0, 100, 25);

        assertThat(r.matchedSequences()).isZero();
        assertThat(r.model()).extracting(SolMatchService.ModelRow::reached).containsExactly(1, 1, 0, 0);
        assertThat(r.model()).allSatisfy(m -> {
            assertThat(m.count()).isZero();
            assertThat(m.medianOriginalMs()).isNull();
        });
    }

    @Test
    void reachSkipsAnchors() {
        sequences.put("e1", List.of("a", "b"));
        sequences.put("e2", List.of("a", "x"));
        stubEntities("e1", "e2");

        SolBatchResult r = run("match start >> A(a) >> B(b)", Map.of(), 1.0, 100, 25);

        assertThat(r.model()).extracting(SolMatchService.ModelRow::kind)
                .containsExactly("prefix", "tag", "tag", "suffix");
        assertThat(r.model()).extracting(SolMatchService.ModelRow::reached).containsExactly(2, 2, 1, 1);
    }

    @Test
    void paramsAreBound() {
        sequences.put("e1", List.of("a", "b"));
        stubEntities("e1");
        String q = "param cap = 5s\nmatch A(a) >> B(b)\nset B.pace = $cap";

        assertThat(run(q, Map.of(), 1.0, 10, 5).replayedTotalMs()).isEqualTo(5000);
        assertThat(run(q, Map.of("cap", "1s"), 1.0, 10, 5).replayedTotalMs()).isEqualTo(1000);
    }

    @Test
    void speedHalvesReplayedTime() {
        sequences.put("e1", List.of("a", "x", "x", "x", "b"));
        stubEntities("e1");

        assertThat(run("match A(a)", Map.of(), 1.0, 10, 5).replayedTotalMs()).isEqualTo(4000);
        assertThat(run("match A(a)", Map.of(), 2.0, 10, 5).replayedTotalMs()).isEqualTo(2000);
    }

    @Test
    void examplesCarryRecordedSequenceAndIdentitySources() {
        sequences.put("e1", List.of("home", "click", "search"));
        stubEntities("e1");
        SolSequenceExample ex = run("match home >> * >> search", Map.of(), 1.0, 10, 5).examples().get(0);
        assertThat(ex.recorded()).extracting(SolMatchService.RecordedEvent::event)
                .containsExactly("home", "click", "search");
        assertThat(ex.recorded().get(1).offset()).isEqualTo(1);
        assertThat(ex.recorded().get(1).topic()).isEqualTo("t");
        assertThat(ex.sources()).containsExactly(0, 1, 2);
        assertThat(ex.offsetsMs()).containsExactly(0L, 1000L, 2000L);
        assertThat(ex.recordedTruncated()).isFalse();
        assertThat(ex.pathNodes()).hasSize(3);
        assertThat(ex.recordedPathNodes()).hasSize(3);
    }

    @Test
    void removedEventsLeaveGapsInSources() {
        sequences.put("e1", List.of("home", "click", "click", "search"));
        stubEntities("e1");
        SolSequenceExample ex = run("match home >> C(click)* >> search\nreplace C with null",
                Map.of(), 1.0, 10, 5).examples().get(0);
        assertThat(ex.events()).containsExactly("home", "search");
        assertThat(ex.sources()).containsExactly(0, 3);
        assertThat(ex.recorded()).hasSize(4);
    }

    @Test
    void syntheticEventsHaveNullSource() {
        sequences.put("e1", List.of("home", "search"));
        stubEntities("e1");
        SolSequenceExample ex = run("match H(home) >> search\nreplace H with H >> N(new_event)",
                Map.of(), 1.0, 10, 5).examples().get(0);
        assertThat(ex.events()).containsExactly("home", "new_event", "search");
        assertThat(ex.sources()).containsExactly(0, null, 1);
    }

    @Test
    void copiedEventsShareASource() {
        sequences.put("e1", List.of("home", "search"));
        stubEntities("e1");
        SolSequenceExample ex = run("match H(home) >> search\nreplace H with H >> H",
                Map.of(), 1.0, 10, 5).examples().get(0);
        assertThat(ex.sources()).containsExactly(0, 0, 1);
    }

    @Test
    void offsetsFollowSpeed() {
        sequences.put("e1", List.of("home", "click", "search"));
        stubEntities("e1");
        SolSequenceExample ex = run("match home >> * >> search", Map.of(), 2.0, 10, 5).examples().get(0);
        assertThat(ex.offsetsMs()).containsExactly(0L, 500L, 1000L);
    }

    @Test
    void recordedIsCappedSeparately() {
        List<String> names = new ArrayList<>(java.util.Collections.nCopies(100, "click"));
        names.add("search");
        sequences.put("e1", names);
        stubEntities("e1");
        SolSequenceExample ex = run("match click >> * >> search", Map.of(), 1.0, 10, 5).examples().get(0);
        assertThat(ex.recorded()).hasSize(80);
        assertThat(ex.recordedTruncated()).isTrue();
        assertThat(ex.events()).hasSize(80);
        assertThat(ex.sources()).hasSize(80);
        assertThat(ex.offsetsMs()).hasSize(80);
        assertThat(ex.sources().get(79)).isEqualTo(79);
    }

    @Test
    void recordedKeptCountsCopiesPastTheEventCap() {
        List<String> names = new ArrayList<>();
        names.add("home");
        names.addAll(java.util.Collections.nCopies(74, "click"));   // records 1..74
        names.add("search");                                           // record 75
        sequences.put("e1", names);
        stubEntities("e1");
        // 20 synthetic events after home push record 70's only copy to index 90, past the 80 cap
        StringBuilder synth = new StringBuilder("H");
        for (int i = 0; i < 20; i++) synth.append(" >> N").append(i).append("(s").append(i).append(")");
        SolSequenceExample ex = run("match H(home) >> * >> search\nreplace H with " + synth,
                Map.of(), 1.0, 10, 5).examples().get(0);
        assertThat(ex.sources()).hasSize(80).doesNotContain(70);
        assertThat(ex.recorded()).hasSize(76);
        assertThat(ex.recordedKept()).hasSize(76).containsOnly(true);
        assertThat(ex.recordedKept().get(70)).isTrue();
    }

    @Test
    void recordedKeptIsFalseForRemovedRecords() {
        sequences.put("e1", List.of("home", "click", "click", "search"));
        stubEntities("e1");
        SolSequenceExample ex = run("match home >> C(click)* >> search\nreplace C with null",
                Map.of(), 1.0, 10, 5).examples().get(0);
        assertThat(ex.recordedKept()).containsExactly(true, false, false, true);
    }

    @Test
    void prunedSunburstPathsStopAtTheLastKeptNode() {
        // 721 matched sequences: the sliver threshold is ceil(721 * 0.5 / 360) = 2, so each
        // distinct suffix event (count 1) is pruned while the shared "home" node stays.
        String[] ids = new String[721];
        for (int i = 0; i < ids.length; i++) {
            ids[i] = "e" + i;
            sequences.put(ids[i], List.of("home", "x" + i));
        }
        stubEntities(ids);
        SolBatchResult result = run("match home", Map.of(), 1.0, 1000, 25);
        assertThat(result.matchedSequences()).isEqualTo(721);
        SolSunburst.Node home = result.sunburst().replayed().children().getFirst();
        assertThat(result.sunburst().replayed().children()).hasSize(1);
        assertThat(home.count()).isEqualTo(721);
        assertThat(home.children()).isEmpty();
        assertThat(result.examples()).allSatisfy(ex -> {
            assertThat(ex.pathNodes()).containsExactly(home.id());
            assertThat(ex.recordedPathNodes()).hasSize(1);
        });
    }
}
