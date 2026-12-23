package com.sol.engine;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.Arrays;
import java.util.List;

import static com.sol.SolFixtures.*;
import static org.junit.jupiter.api.Assertions.*;

/** A match after {@code match split} runs on every piece, and each piece keeps the tags of its own match. */
class SolPieceTagsTest {

    /** Pieces: {@code s x b}, {@code s b y}, {@code s y}: b sits elsewhere in each, and is missing in the last. */
    private static final String PIECES = "s@0 x@1 b@2 s@10 b@11 y@12 s@20 y@21";
    private static final String SPLIT = "match split S(s) >> R(^s)*\n";

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', textBlock = """
            replace B with null          | s x s y s y
            replace B with N(n)          | s x n s n y s y
            replace B with B >> B        | s x b b s b b y s y
            replace after(B) with null   | s x b s b s y
            replace before(B) with null  | b b y s y
            replace PREFIX with null     | b b y s y
            filter MATCHED               | s x b s b y
            filter length(PREFIX) = 1    | s b y
            """)
    void anEditUsesEachPiecesOwnTags(String edit, String expected) {
        assertEquals(List.of(expected.split(" ")), names(run(SPLIT + "match B(b)\n" + edit, events(PIECES))));
    }

    @Test
    void setWritesOnEachPiecesOwnTag() {
        SolResult r = run(SPLIT + "match B(b)\nset B.k = 1", events(PIECES));
        assertEquals(Arrays.asList(null, null, 1L, null, 1L, null, null, null), dims(r, "k"));
    }

    @Test
    void theResultShowsTheLastMatchedPiecesTagsWhereTheyAre() {
        SolResult r = run(SPLIT + "match B(b)", events(PIECES));
        assertTrue(r.matched());
        assertEquals(new com.sol.model.Tag("B", 4, 5), r.tags().get("B"));
        assertEquals(List.of(new SolResult.ElementSpan(0, 4, 5)), r.elementSpans());
        assertEquals(List.of(true, true, false), r.pieces().stream().map(SolResult.Piece::matched).toList());
    }

    @Test
    void aNewEventCanBeWrittenOnByItsName() {
        SolResult r = run("match A(a) >> B(b)\nreplace A with A >> Wait(pause)\nset Wait.pace = 30s", events("a@0 b@1"));
        assertEquals(List.of("a", "pause", "b"), names(r));
        assertEquals(Arrays.asList(null, s(30), null), dims(r, "pace"));
        assertEquals(new com.sol.model.Tag("B", 2, 3), r.tags().get("B"));
    }

    @Test
    void mergedEventsCarryWhatTheyReplaced() {
        SolResult r = run("match A(a)+\nset A.v = 2\nreplace A with (one) dims one.v = sum(A.v)", events("a@0 a@1 a@2 b@3"));
        assertEquals(List.of("one", "b"), names(r));
        assertEquals(6.0, ((Number) r.sequence().get(0).dim("v")).doubleValue());
        assertNull(r.sequence().get(1).dim("v"));
    }

    @Test
    void dimsReachOnlyTheReplacement() {
        SolResult r = run("match A(a)+\nreplace A with A[-1] dims A.k = 1", events("a@0 a@1 a@2 b@3"));
        assertEquals(Arrays.asList(1L, null), dims(r, "k"));
    }

    @Test
    void anInsertionAfterTheLastEventIsInTheSequence() {
        SolResult r = run("match A(a)\nreplace after(A) with N(n)\nset n = length(SEQ)", events("a@0"));
        assertEquals(new com.sol.model.Tag("SEQ", 0, 2), r.tags().get("SEQ"));
    }
}
