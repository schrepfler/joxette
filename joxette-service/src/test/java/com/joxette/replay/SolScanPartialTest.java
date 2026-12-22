package com.joxette.replay;

import com.github.benmanes.caffeine.cache.Ticker;
import com.joxette.replay.SolMatchService.SolBatchResult;
import com.joxette.replay.SolScanPartial.Unit;
import com.joxette.streams.SequencePageCache;
import com.joxette.streams.SolIndexFields;
import com.joxette.streams.StreamSequenceLoader;
import com.joxette.streams.StreamSequenceLoader.LoadOptions;
import com.joxette.streams.StreamSequenceLoader.LoadedSequence;
import com.joxette.streams.StreamSequenceLoader.SequencePage;
import com.sol.engine.SolOperation;
import com.sol.parser.SolParser;
import com.sol.parser.SolProgram;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * {@link SolScanPartial}: scanning sequences page by page and merging the partials gives exactly what one scan over
 * all of them gives, and what {@link SolMatchService#matchAcrossEntities} reports for the same sequences.
 */
class SolScanPartialTest {

    private static final Instant T0 = Instant.EPOCH;
    private static final String QUERY = "match H(home) >> C(click)* >> search\nreplace C with null";

    /** 300 entities in id order: page 1 mixed, page 2 matches nothing (and holds an empty one), page 3 all match. */
    private static final List<LoadedSequence> SEQUENCES = fixture();

    private static List<LoadedSequence> fixture() {
        List<LoadedSequence> out = new ArrayList<>();
        for (int i = 0; i < 300; i++) {
            String id = "e%04d".formatted(i);
            List<String> names;
            if (i < 100) {
                names = switch (i % 3) {
                    case 0 -> withClicks(i % 4);
                    case 1 -> List.of("search", "home");
                    default -> List.of("view", "home", "click", "search", "view");
                };
            } else if (i < 200) {
                names = i == 150 ? List.of() : List.of("search", "home", "view");
            } else {
                names = withClicks(i % 5);
            }
            out.add(loaded(id, names, i));
        }
        return List.copyOf(out);
    }

    private static List<String> withClicks(int clicks) {
        List<String> names = new ArrayList<>(List.of("home"));
        for (int c = 0; c < clicks; c++) names.add("click");
        names.add("search");
        return names;
    }

    private static LoadedSequence loaded(String id, List<String> names, int seed) {
        List<EntityRecord> records = new ArrayList<>();
        long ts = 0;
        for (int k = 0; k < names.size(); k++) {
            ts += 1 + (seed * 7L + k * 3L) % 11;
            records.add(new EntityRecord(id, names.get(k), "t", 0, k, T0.plusSeconds(ts), T0.plusSeconds(ts),
                    null, null, List.of()));
        }
        return new LoadedSequence(id, records, Collections.nCopies(records.size(), Map.of()));
    }

    static Stream<Arguments> splits() {
        return Stream.of(
                Arguments.of(List.of(300)),
                Arguments.of(List.of(100, 100, 100)),
                Arguments.of(List.of(100, 150, 50)));
    }

    @ParameterizedTest
    @MethodSource("splits")
    void mergedPartialsEqualOneScan(List<Integer> sizes) throws SQLException {
        List<SolOperation> ops = SolParser.parseProgram(QUERY).bind(Map.of());
        double speed = 2.0;
        List<SolScanPartial> partials = new ArrayList<>();
        int at = 0;
        for (int size : sizes) {
            partials.add(SolScanPartial.scan(SEQUENCES.subList(at, at + size), ops, speed));
            at += size;
        }
        SolScanPartial whole = SolScanPartial.scan(SEQUENCES, ops, speed);

        SolScanPartial.Merged split = SolScanPartial.merge(partials);
        SolScanPartial.Merged one = SolScanPartial.merge(List.of(whole));

        assertThat(split.total()).isEqualTo(one.total()).isEqualTo(299);
        assertThat(split.matched()).isEqualTo(one.matched()).isPositive().isLessThan(299);
        assertThat(split.originalMs()).isEqualTo(one.originalMs());
        assertThat(split.replayedMs()).isEqualTo(one.replayedMs());
        assertThat(split.matchOperation()).isEqualTo(one.matchOperation()).isZero();
        assertThat(split.pattern()).isEqualTo(one.pattern()).isNotEmpty();
        assertThat(split.model()).isEqualTo(one.model()).isNotEmpty();
        // reach never rises down the chain
        assertThat(split.model()).extracting(SolMatchService.ModelRow::reached)
                .isSortedAccordingTo(java.util.Comparator.reverseOrder());
        assertThat(split.next()).isEqualTo(one.next()).isNotEmpty();
        assertThat(split.sunburst().build()).isEqualTo(one.sunburst().build());
        assertThat(partials.stream().flatMap(p -> p.matchedIds().stream()).toList()).isEqualTo(whole.matchedIds());
        assertThat(partials.stream().flatMap(p -> p.unmatchedIds().stream()).toList())
                .isEqualTo(whole.unmatchedIds());

        SolBatchResult batch = countMode(SolParser.parseProgram(QUERY), speed);
        assertThat(batch.totalSequences()).isEqualTo(split.total());
        assertThat(batch.matchedSequences()).isEqualTo(split.matched());
        assertThat(batch.originalTotalMs()).isEqualTo(split.originalMs());
        assertThat(batch.replayedTotalMs()).isEqualTo(split.replayedMs());
        assertThat(batch.matchOperation()).isEqualTo(split.matchOperation());
        assertThat(batch.model()).isEqualTo(split.model());
        assertThat(batch.next()).isEqualTo(split.next());
        assertThat(batch.sunburst()).isEqualTo(split.sunburst().build());
    }

    // --- Units ---------------------------------------------------------------------------------------------------

    private static final String FILTERED = "match home >> search\nfilter MATCHED\nset first = SEQ[0].message_type";

    private static SolScanPartial scan(String query, double speed, LoadedSequence... sequences) {
        return SolScanPartial.scan(List.of(sequences), SolParser.parseProgram(query).bind(Map.of()), speed);
    }

    /** Records named and timed like {@code "home@0 click@10"} (seconds), all with {@code key}. */
    private static LoadedSequence at(String id, String key, String spec) {
        List<EntityRecord> records = new ArrayList<>();
        for (String s : spec.isEmpty() ? new String[0] : spec.split(" ")) {
            Instant ts = T0.plusSeconds(Long.parseLong(s.substring(s.indexOf('@') + 1)));
            records.add(new EntityRecord(id, s.substring(0, s.indexOf('@')), "t", 0, records.size(), ts, ts,
                    key, null, List.of()));
        }
        return new LoadedSequence(id, records, Collections.nCopies(records.size(), Map.of()));
    }

    /** For the units {@code filter MATCHED} is skipped: they keep the removed sequences as unmatched. */
    @Test
    void aSkippedMatchedFilterChangesOnlyTheUnits() {
        SolScanPartial p = scan(FILTERED, 2.0, SEQUENCES.toArray(LoadedSequence[]::new));

        assertThat(p.units()).hasSize(p.scanned()).hasSize(299);
        assertThat(p.units().stream().filter(Unit::matched)).hasSize(p.matched());
        assertThat(p.emptied()).isZero();
        // e0001 is [search, home]: unmatched, removed by the filter, yet it has the later set's field
        assertThat(p.units().get(1).matched()).isFalse();
        assertThat(p.units().get(1).fields()).containsExactly(Map.entry("first", "search"));

        // The rest is the ordinary run's: pinned from the code before units existed
        assertThat(p.matched()).isEqualTo(29);
        assertThat(p.originalMs()).isEqualTo(181_000);
        assertThat(p.replayedMs()).isEqualTo(90_500);
        assertThat(p.slots()).hasSize(58);
        assertThat(p.slots().stream().mapToLong(SolScanPartial.SlotDuration::ms).sum()).isEqualTo(181_000);
        assertThat(p.matchedIds()).hasSize(29).startsWith("e0000", "e0012", "e0024");
        assertThat(p.unmatchedIds()).hasSize(270);
        // and that of the same program without the filter
        SolScanPartial without = scan(FILTERED.replace("filter MATCHED\n", ""), 2.0,
                SEQUENCES.toArray(LoadedSequence[]::new));
        assertThat(p).usingRecursiveComparison().ignoringFields("restored", "remaining").isEqualTo(without);
        assertThat(p.remaining()).isEqualTo(29);
        assertThat(without.remaining()).isEqualTo(299);
        assertThat(p.restored()).isEqualTo(270);
        assertThat(without.restored()).isZero();
    }

    /** A match whose events were then removed fails {@code filter MATCHED} too, and its unit is kept as well. */
    @Test
    void aMatchedSequenceTheFilterRemovedKeepsItsUnit() {
        SolScanPartial p = scan("match H(home)\nreplace H with null\nfilter MATCHED\nset n = length(SEQ)", 1.0,
                at("e1", null, "home@0 view@5"));

        assertThat(p.matched()).isOne();
        assertThat(p.emptied()).isZero();
        assertThat(p.units()).containsExactly(new Unit(Map.of("n", 1L), true, 5_000L, 0L));
    }

    /** The stock recipe "Explore before or after a specific event" (ui/src/components/sol-recipes.ts). */
    private static final String EXPLORE =
            "match start >> PREFIX()* >> Target(event_name)\nset plan = SEQ[0].message_type\nreplace SEQ with PREFIX >> Target";

    /** {@code replace SEQ} empties a sequence without the pattern; no filter removed it, so it stays a unit. */
    @ParameterizedTest
    @CsvSource({
            "set plan,                 0",
            "'filter MATCHED\nset plan', 1",   // the unmatched one
    })
    void aSequenceEmptiedByAReplaceIsAUnitWithoutTimes(String set, int restored) {
        SolScanPartial p = scan(EXPLORE.replace("set plan", set), 1.0,
                at("e1", null, "start@0 x@10 event_name@30 y@50"), at("e2", null, "view@0 start@5"));

        assertThat(p.units()).containsExactly(
                new Unit(Map.of("plan", "start"), true, 50_000L, 30_000L),
                new Unit(Map.of("plan", "view"), false, null, null));
        assertThat(p.emptied()).isZero();
        assertThat(p.restored()).isEqualTo(restored);
        assertThat(p.matched()).isOne();
    }

    /** Passed the skipped filter, then lost its events: the first run already is the unit's. */
    @Test
    void aMatchedSequenceEmptiedAfterTheFilterIsNotRestored() {
        SolScanPartial p = scan("match home\nfilter MATCHED\nreplace SEQ with null", 1.0, at("e1", null, "home@0 b@5"));

        assertThat(p.units()).containsExactly(new Unit(Map.of(), true, null, null));
        assertThat(p.restored()).isZero();
        assertThat(p.emptied()).isZero();
    }

    static Stream<Arguments> restoredUnits() {
        return Stream.of(
                Arguments.of("match a\nfilter MATCHED", "b@0", 1, 1),
                // removed by the other filter as well, so it is no unit in either run
                Arguments.of("match a\nfilter MATCHED\nfilter length(SEQ) > 1", "b@0", 0, 0),
                Arguments.of("match split a\nmatch b\nfilter MATCHED", "a@0 c@1", 2, 2),
                // after a split the filter is not skipped
                Arguments.of("match split a\nfilter MATCHED", "a@0 b@1", 0, 0));
    }

    @ParameterizedTest
    @MethodSource("restoredUnits")
    void restoredCountsTheUnitsOnlyTheSkippedFilterRemoves(String query, String events, int units, int restored) {
        SolScanPartial p = scan(query, 1.0, at("e1", null, events));

        assertThat(p.units()).hasSize(units);
        assertThat(p.restored()).isEqualTo(restored);
    }

    @ParameterizedTest
    @ValueSource(strings = {"a@0 b@1 a@2", "b@0"})
    void aPieceWithoutEventsIsNoUnit(String events) {
        SolScanPartial p = scan("match split a\nreplace SEQ with null", 1.0, at("e1", null, events));

        assertThat(p.units()).isEmpty();
        assertThat(p.emptied()).isOne();
    }

    /** Past the limit a page keeps no units at all; everything else is as without a limit. */
    @ParameterizedTest
    @CsvSource({"5, false", "4, true", "0, true"})
    void aPageWithTooManyUnitsIsCut(int maxUnits, boolean cut) {
        List<LoadedSequence> sequences = List.of(at("e1", null, "a@0 a@1 a@2"), at("e2", null, "a@0 a@1"),
                at("e3", null, ""));
        List<SolOperation> ops = SolParser.parse("match split a");

        SolScanPartial p = SolScanPartial.scan(sequences, ops, 1.0, maxUnits);
        SolScanPartial all = SolScanPartial.scan(sequences, ops, 1.0);

        assertThat(p.unitsCut()).isEqualTo(cut);
        assertThat(p.units()).hasSize(cut ? 0 : 5);
        assertThat(all.units()).hasSize(5);
        assertThat(p).usingRecursiveComparison().ignoringFields("units", "unitsCut").isEqualTo(all);
    }

    /** Two of the four have an {@code a}; the first has two, so a split on it gives more pieces than entities. */
    private static final LoadedSequence[] TWO_OF_FOUR = {
            at("e1", null, "a@0 b@1 a@2"), at("e2", null, "a@0"), at("e3", null, "b@0"), at("e4", null, "c@0")};

    /** {@code remaining} follows the program as written, a skipped filter included; the other counts don't. */
    @ParameterizedTest
    @CsvSource({
            // query,                        remaining, units, emptied, restored
            "'match A(a)\nfilter MATCHED',       2, 4, 0, 2",
            "'match A(a)',                       4, 4, 0, 0",
            "'replace SEQ with null',            0, 4, 0, 0",
            // entities, not pieces: e1 gives two
            "'match split A(a)',                 4, 5, 0, 0",
            // a split sets no MATCHED tag, so as written this filter removes everything
            "'match split A(a)\nfilter MATCHED', 0, 0, 4, 0",
    })
    void remainingCountsTheSequencesTheQueryLeavesEventsIn(String query, int remaining, int units, int emptied,
                                                           int restored) {
        SolScanPartial p = scan(query, 1.0, TWO_OF_FOUR);

        assertThat(p.remaining()).isEqualTo(remaining);
        assertThat(p.scanned()).isEqualTo(4);
        assertThat(p.units()).hasSize(units);
        assertThat(p.emptied()).isEqualTo(emptied);
        assertThat(p.restored()).isEqualTo(restored);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    void remainingIsCountedInACutPage(int maxUnits) {
        SolScanPartial p = SolScanPartial.scan(List.of(TWO_OF_FOUR),
                SolParser.parse("match A(a)\nfilter MATCHED"), 1.0, maxUnits);

        assertThat(p.unitsCut()).isTrue();
        assertThat(p.remaining()).isEqualTo(2);
        assertThat(p.withoutUnits().remaining()).isEqualTo(2);
    }

    @Test
    void withoutUnitsKeepsEverythingElse() {
        SolScanPartial p = scan(FILTERED, 2.0, SEQUENCES.toArray(LoadedSequence[]::new));

        SolScanPartial bare = p.withoutUnits();

        assertThat(bare.units()).isEmpty();
        assertThat(bare).usingRecursiveComparison().ignoringFields("units").isEqualTo(p);
    }

    /** A long list set before a split is on every piece: it becomes text once. */
    @Test
    void aValueSharedByPiecesBecomesTextOnce() {
        String long501 = "x".repeat(501);
        SolScanPartial p = scan("match a\nset types = SEQ.message_type\nset k = SEQ[0].key\nmatch split a", 1.0,
                at("e1", long501, "a@0 a@1 a@2"));

        assertThat(p.units()).hasSize(3);
        for (String field : List.of("types", "k")) {
            Object first = p.units().getFirst().fields().get(field);
            assertThat(p.units()).allSatisfy(u -> assertThat(u.fields().get(field)).isSameAs(first));
        }
        assertThat(p.units().getFirst().fields().get("types")).isEqualTo("[a, a, a]");
    }

    @Test
    void sequencesLeftWithoutEventsCountAsEmptied() {
        SolScanPartial p = scan("filter length(SEQ) > 3", 1.0, at("e1", null, "a@0 b@1 c@2 d@3"),
                at("e2", null, "a@0"), at("e3", null, ""), at("e4", null, "a@0 b@1 c@2"));

        assertThat(p.scanned()).isEqualTo(3);
        assertThat(p.units()).containsExactly(new Unit(Map.of(), false, 3_000L, 3_000L));
        assertThat(p.emptied()).isEqualTo(2);
    }

    @Test
    void aSequenceUnitHasTheTimesOfItsExample() throws SQLException {
        SolProgram program = SolParser.parseProgram(QUERY);
        List<Unit> units = SolScanPartial.scan(SEQUENCES, program.bind(Map.of()), 2.0).units();
        List<String> ids = SEQUENCES.stream().filter(s -> !s.records().isEmpty()).map(LoadedSequence::entityId).toList();

        var examples = countMode(program, 2.0).examples();
        assertThat(examples).hasSize(25);
        for (var e : examples) {
            Unit u = units.get(ids.indexOf(e.entityId()));
            assertThat(List.of(u.originalMs(), u.replayedMs()))
                    .isEqualTo(List.of(e.originalTotalMs(), e.replayedTotalMs()));
        }
    }

    static Stream<Arguments> pieceTimes() {
        String split = "match split home >> click* >> search";
        String synthetic = "match H(home)\nreplace H with X(start)\nmatch split search";
        return Stream.of(
                // [home click search] [home search] [view]
                Arguments.of(split, "home@0 click@10 search@30 home@100 search@130 view@200",
                        List.of("true 30000 15000", "true 30000 15000", "false 0 0")),
                // the run before a match belongs to its piece
                Arguments.of(split, "view@0 home@20 search@30", List.of("true 30000 15000")),
                // the first event has no record: recorded time starts at the click, replayed time at the event
                Arguments.of(synthetic, "home@0 click@10 search@30 view@40", List.of("true 20000 15000", "false 0 0")),
                // never cut by the split, yet a piece of a split program
                Arguments.of(synthetic, "home@0 click@10 view@30", List.of("false 20000 15000")),
                Arguments.of(synthetic, "home@0 view@30", List.of("false 0 15000")),
                // a piece left without events is no unit
                Arguments.of(split + "\nfilter SEQ.split_index = 1", "home@0 search@30 home@100 search@130",
                        List.of("true 30000 15000")));
    }

    @ParameterizedTest
    @MethodSource("pieceTimes")
    void aPieceUnitRunsFromItsFirstToItsLastEvent(String query, String events, List<String> expected) {
        SolScanPartial p = scan(query, 2.0, at("e1", null, events));

        assertThat(p.units().stream().map(u -> u.matched() + " " + u.originalMs() + " " + u.replayedMs()))
                .containsExactlyElementsOf(expected);
        assertThat(p.emptied()).isZero();
    }

    static Stream<Arguments> fieldValues() {
        return Stream.of(
                Arguments.of("SEQ[-1].ts - SEQ[0].ts", "k", Duration.ofSeconds(5)),
                Arguments.of("SEQ.message_type", "k", "[a, b]"),
                Arguments.of("SEQ[0].ts", "k", "1970-01-01T00:00:00Z"),
                Arguments.of("length(SEQ)", "k", 2L),
                Arguments.of("length(SEQ) = 2", "k", true),
                Arguments.of("SEQ[0].nope", "k", null),
                Arguments.of("SEQ[0].key", "x".repeat(500), "x".repeat(500)),
                Arguments.of("SEQ[0].key", "x".repeat(501), "x".repeat(500) + "\u2026"),
                // never half a surrogate pair, which JSON can't carry
                Arguments.of("SEQ[0].key", "x".repeat(499) + "\uD83D\uDE00", "x".repeat(499) + "\u2026"));
    }

    @ParameterizedTest
    @MethodSource("fieldValues")
    void aUnitsFieldsAreItsSequenceDims(String expression, String key, Object expected) {
        SolScanPartial p = scan("match a\nset f = " + expression, 1.0, at("e1", key, "a@0 b@5"));

        Map<String, Object> fields = new java.util.HashMap<>();
        fields.put("f", expected);
        assertThat(p.units()).singleElement().extracting(Unit::fields).isEqualTo(fields);
    }

    @SuppressWarnings("unchecked")
    private static SolBatchResult countMode(SolProgram program, double speed) throws SQLException {
        StreamSequenceLoader loader = mock(StreamSequenceLoader.class);
        SolIndexFields indexFields = mock(SolIndexFields.class);
        when(indexFields.fieldsByTopic("order")).thenReturn(Map.of());
        when(loader.countEntities(eq("order"), any())).thenReturn((long) SEQUENCES.size());
        when(loader.loadPage(eq("order"), any(), any(), nullable(String.class), anyInt())).thenAnswer(inv -> {
            String after = inv.getArgument(3);
            int size = inv.getArgument(4);
            List<LoadedSequence> rest = SEQUENCES.stream()
                    .filter(s -> after == null || s.entityId().compareTo(after) > 0).toList();
            boolean more = rest.size() > size;
            List<LoadedSequence> page = more ? rest.subList(0, size) : rest;
            return new SequencePage(page, page.isEmpty() ? null : page.getLast().entityId(), more);
        });
        when(loader.loadEntities(eq("order"), anyList(), any(), any())).thenAnswer(inv -> {
            List<String> ids = inv.getArgument(1);
            return SEQUENCES.stream().filter(s -> ids.contains(s.entityId())).toList();
        });
        SolMatchService service = new SolMatchService(mock(EntityReplayService.class), loader, indexFields,
                new SequencePageCache(64L << 20, Ticker.systemTicker()));
        return service.matchAcrossEntities("order", program, Map.of(), new LoadOptions(null, null, null), speed,
                300, 25);
    }
}
