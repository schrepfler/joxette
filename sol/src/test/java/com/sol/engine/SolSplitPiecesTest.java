package com.sol.engine;

import com.sol.engine.SolResult.ElementSpan;
import com.sol.engine.SolResult.Piece;
import com.sol.model.Sequence;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.stream.Stream;

import static com.sol.SolFixtures.*;
import static org.junit.jupiter.api.Assertions.*;

class SolSplitPiecesTest {

    private static final String XABXABX = "x@0 a@1 b@2 x@3 a@4 b@5 x@6";
    private static final String SPLIT_AB = "match split A(a) >> B(b)";

    private static ElementSpan sp(int e, int from, int to) { return new ElementSpan(e, from, to); }

    /** Piece range plus its split_index / split_count, the dims these tests compare. */
    private static List<Object> shape(Piece p) {
        return List.of(p.from(), p.to(), p.dims().get("split_index"), p.dims().get("split_count"));
    }

    @Test
    void splitPiecesGroupTheRunBeforeEachMatchWithIt() {
        SolResult r = run(SPLIT_AB, events(XABXABX));

        assertEquals(List.of(
                        List.of(0, 3, 0L, 2L),
                        List.of(3, 6, 1L, 2L),
                        List.of(6, 7, 2L, 2L)),
                r.pieces().stream().map(SolSplitPiecesTest::shape).toList());
        assertEquals(List.of(
                        List.of(sp(0, 1, 2), sp(1, 2, 3)),
                        List.of(sp(0, 4, 5), sp(1, 5, 6))),
                r.occurrenceSpans());
        assertEquals(r.occurrenceSpans().getFirst(), r.elementSpans());
    }

    @Test
    void filterDroppingTheFirstPieceKeepsSpansOnTheirEvents() {
        SolResult r = run(SPLIT_AB + "\nfilter SEQ.split_index > 0", events(XABXABX));

        assertEquals(List.of("x", "a", "b", "x"), names(r));
        assertEquals(List.of(sp(0, 1, 2), sp(1, 2, 3)), r.elementSpans());
        assertEquals(List.of(List.of(sp(0, 1, 2), sp(1, 2, 3))), r.occurrenceSpans());
        assertEquals(List.of(List.of(0, 3, 1L, 2L), List.of(3, 4, 2L, 2L)),
                r.pieces().stream().map(SolSplitPiecesTest::shape).toList());
    }

    @Test
    void noSplitGivesOnePieceWithTheFinalDims() {
        SolResult r = run("match A(a)\nset tagged = 1", events(XABXABX));

        assertEquals(List.of(new Piece(0, 7, r.sequence().dims(), true)), r.pieces());
        assertEquals(1L, ((Number) r.pieces().getFirst().dims().get("tagged")).longValue());
        assertEquals(List.of(), r.occurrenceSpans());
    }

    @Test
    void combineAfterSplitGivesOnePiece() {
        SolResult r = run(SPLIT_AB + "\ncombine total = SEQ.split_count", events(XABXABX));

        assertEquals(List.of(new Piece(0, 7, r.sequence().dims(), true)), r.pieces());
        assertEquals(2L, ((Number) r.sequence().dim("total")).longValue());
    }

    @Test
    void aLaterPlainMatchClearsOccurrenceSpans() {
        SolResult r = run(SPLIT_AB + "\nmatch X(x)", events(XABXABX));

        assertEquals(List.of(), r.occurrenceSpans());
        assertEquals(3, r.pieces().size());
    }

    @ParameterizedTest(name = "{0} over {1}")
    @CsvSource(delimiter = '|', value = {
            "match split A(a) >> B(b)                        | x@0 a@1 b@2 x@3 a@4 b@5 x@6",
            "match split A(a)                             | a@0",
            "match split A(a)\\ncombine                    | a@0 a@1",
            "match split A(a) >> B(b)\\nfilter SEQ.split_index = 1 | x@0 a@1 b@2 x@3 a@4 b@5 x@6",
            "match split A(a)\\nmatch split B(a)           | a@0 a@1"})
    void hiddenDimsNeverLeak(String query, String seq) {
        SolResult r = run(query.replace("\\n", "\n"), events(seq));

        assertTrue(r.sequence().dims().keySet().stream().noneMatch(k -> k.startsWith("#")),
                r.sequence().dims().toString());
        for (Piece p : r.pieces())
            assertTrue(p.dims().keySet().stream().noneMatch(k -> k.startsWith("#")), p.dims().toString());
    }

    @Test
    void piecesCoverEveryEventInOrder() {
        SolResult r = run(SPLIT_AB, events(XABXABX));
        int next = 0;
        for (Piece p : r.pieces()) {
            assertEquals(next, p.from());
            next = p.to();
        }
        assertEquals(r.sequence().size(), next);
    }

    @Test
    void filterDroppingEveryMatchLeavesNoSpans() {
        SolResult r = run(SPLIT_AB + "\nfilter SEQ.split_index = 2", events("x@0 a@1 b@2 x@3 a@4 b@5 x@6 y@7 z@8"));

        assertEquals(List.of("x", "y", "z"), names(r));
        assertEquals(List.of(), r.occurrenceSpans());
        assertEquals(List.of(), r.elementSpans());
    }

    @Test
    void combineCarriesEveryOccurrenceSpan() {
        SolResult r = run(SPLIT_AB + "\ncombine", events(XABXABX));

        assertEquals(List.of(
                        List.of(sp(0, 1, 2), sp(1, 2, 3)),
                        List.of(sp(0, 4, 5), sp(1, 5, 6))),
                r.occurrenceSpans());
        assertEquals(List.of(sp(0, 1, 2), sp(1, 2, 3)), r.elementSpans());
    }

    @Test
    void replaceAfterSplitDropsTheChangedOccurrencesSpans() {
        SolResult r = run(SPLIT_AB + "\nreplace SEQ with Y(y)", events(XABXABX));

        assertEquals(List.of("y", "y", "y", "y", "y"), names(r));
        assertEquals(List.of(), r.occurrenceSpans());
        assertEquals(List.of(), r.elementSpans());
        // the rewritten occurrences still survive, as a plain match stays matched after a replace
        assertTrue(r.matched());
    }

    static Stream<Arguments> piecesOfOneSplitRunOnly() {
        return Stream.of(
                Arguments.of("second split over one-event pieces", "match split A(a)\nmatch split B(a)", "a@0 a@1",
                        List.of(List.of(0, 1), List.of(1, 2)),
                        List.of(List.of(sp(0, 0, 1)), List.of(sp(0, 1, 2)))),
                Arguments.of("non-matching pieces of an earlier split stand alone",
                        SPLIT_AB + "\nmatch split C(x)", XABXABX,
                        List.of(List.of(0, 1), List.of(1, 3), List.of(3, 4), List.of(4, 6), List.of(6, 7)),
                        List.of(List.of(sp(0, 0, 1)), List.of(sp(0, 3, 4)), List.of(sp(0, 6, 7)))));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource
    void piecesOfOneSplitRunOnly(String name, String query, String seq,
                                 List<List<Integer>> ranges, List<List<ElementSpan>> occurrences) {
        SolResult r = run(query, events(seq));

        assertEquals(ranges, r.pieces().stream().map(p -> List.of(p.from(), p.to())).toList());
        assertEquals(occurrences, r.occurrenceSpans());
    }

    @ParameterizedTest(name = "{0} over {1} -> matched={2}")
    @CsvSource(delimiter = '|', value = {
            "match split A(a) >> B(b)                              | x@0 a@1 b@2 x@3 a@4 b@5 x@6         | true",
            "match split Z(z)                                      | x@0 a@1 b@2                         | false",
            "match split A(a) >> B(b)\\nfilter SEQ.split_index = 2 | x@0 a@1 b@2 x@3 a@4 b@5 x@6 y@7 z@8 | false"})
    void splitMatchesWhenAnOccurrenceSurvives(String query, String seq, boolean matched) {
        SolResult r = run(query.replace("\\n", "\n"), events(seq));

        assertEquals(matched, r.matched());
        assertEquals(matched, !r.occurrenceSpans().isEmpty());
    }

    private static final String XABCBY = "x@0 a@1 b@2 c@3 b@4 y@5";

    @ParameterizedTest(name = "{0} over {1} -> {2}")
    @CsvSource(delimiter = '|', value = {
            "match split b                          | x@0 a@1 b@2 c@3 b@4 y@5 | true true false",
            "match a >> b                           | x@0 a@1 b@2 c@3 b@4 y@5 | true",
            "match z                                | x@0 a@1 b@2 c@3 b@4 y@5 | false",
            "set n = 1                              | x@0 a@1 b@2 c@3 b@4 y@5 | false",
            "match split b\\nmatch c                 | x@0 a@1 b@2 c@3 b@4 y@5 | false true false",
            "match split b\\nreplace b with q        | x@0 a@1 b@2 c@3 b@4 y@5 | true true false",
            "match split b\\ncombine                 | x@0 a@1 b@2 c@3 b@4 y@5 | true",
            // matched() reflects only the last sequence, the combined piece any of them
            "match split b\\nmatch a\\ncombine        | x@0 a@1 b@2 c@3 b@4 y@5 | true",
            // a match of no events is no match, as for matched()
            "match Z(z)*                            | x@0 a@1 b@2 c@3 b@4 y@5 | false"})
    void piecesSayWhetherTheyMatched(String query, String seq, String matched) {
        SolResult r = run(query.replace("\\n", "\n"), events(seq));

        assertEquals(Stream.of(matched.split(" ")).map(Boolean::valueOf).toList(),
                r.pieces().stream().map(Piece::matched).toList());
        for (Piece p : r.pieces())
            assertTrue(p.dims().keySet().stream().noneMatch(k -> k.startsWith("#")), p.dims().toString());
    }

    @Test
    void matchMarksDoNotSurviveOnTheInput() {
        Sequence input = events(XABCBY);
        run("match a\nfilter false", input);

        assertEquals(List.of(), input.dims().keySet().stream().filter(k -> k.startsWith("#")).toList());
        assertEquals(List.of(false), run("set n = 1", input).pieces().stream().map(Piece::matched).toList());
    }

    /** Only a filter removes a sequence; a replace can leave it without events. */
    @ParameterizedTest(name = "{0} over {1}")
    @CsvSource(delimiter = '|', value = {
            // the "Explore before or after a specific event" recipe
            "match start >> PREFIX()* >> Target(b)\\nreplace SEQ with PREFIX >> Target | y@9 start@10 x@11 b@12 c@13 | 4 | false",
            "match start >> PREFIX()* >> Target(b)\\nreplace SEQ with PREFIX >> Target | start@0 x@1     | 0 | false",
            "match a\\nreplace SEQ with null\\nfilter length(SEQ) = 0                 | a@0             | 0 | false",
            "match a\\nfilter MATCHED                                               | b@0             | 0 | true",
            "match a\\nreplace SEQ with null\\nfilter MATCHED                        | a@0             | 0 | true",
            "match split a\\nfilter MATCHED\\ncombine                               | a@0 b@1         | 0 | true",
            "match split a\\nfilter SEQ.split_index = 1                              | a@0 b@1         | 1 | false"})
    void removedSaysThatNoSequenceWasLeft(String query, String seq, int events, boolean removed) {
        SolResult r = run(query.replace("\\n", "\n"), events(seq));

        assertEquals(events, r.sequence().size());
        assertEquals(removed, r.removed());
    }
}
