package com.sol.engine;

import com.sol.engine.SolResult.ElementSpan;
import com.sol.engine.SolResult.Piece;
import com.sol.model.Event;
import com.sol.model.Sequence;
import com.sol.model.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static com.sol.SolFixtures.*;
import static org.junit.jupiter.api.Assertions.*;

class SolCollapseTest {

    private static final String AXXXB = "a@0 x@1 x@2 x@3 b@4";

    private static List<Long> seconds(SolResult r) {
        return r.sequence().events().stream().map(e -> e.ts().getEpochSecond()).toList();
    }

    private static List<Integer> range(Tag t) {
        return List.of(t.from(), t.to());
    }

    private static ElementSpan sp(int element, int from, int to) {
        return new ElementSpan(element, from, to);
    }

    private static List<List<Integer>> ranges(SolResult r) {
        return r.pieces().stream().map(p -> List.of(p.from(), p.to())).toList();
    }

    @Test
    void keepsTheFirstOfEachRun() {
        SolResult r = run("collapse x", events("a@0 x@1 x@2 x@3 b@4 x@5 x@6"));

        assertEquals(List.of("a", "x", "b", "x"), names(r));
        assertEquals(List.of(0L, 1L, 4L, 5L), seconds(r));
    }

    @ParameterizedTest(name = "{0} over {1} -> {2}")
    @CsvSource(delimiter = '|', value = {
            "collapse x | a@0 a@1 x@2 x@3 | a a x",   // leaves other repeats
            "collapse x | x@0 X@1         | x X",     // names are compared exactly
            "collapse z | a@0 x@1 x@2     | a x x"})
    void removesOnlyRepeatsOfTheNamedEvent(String query, String seq, String expected) {
        assertEquals(List.of(expected.split(" ")), names(run(query, events(seq))));
    }

    @Test
    void anEmptySequenceStaysEmpty() {
        SolResult r = run("collapse x", new Sequence("s", List.of()));

        assertEquals(List.of(), names(r));
        assertFalse(r.removed());
    }

    @Test
    void keepsTheClock() {
        SolResult r = run("collapse x", events(AXXXB));

        assertEquals(s(3), r.sequence().get(-1).dim(Event.DIM_DT));
    }

    @Test
    void tagsShrink() {
        SolResult r = run("match A(x)+ >> b\ncollapse x", events(AXXXB));

        assertEquals(List.of("a", "x", "b"), names(r));
        assertEquals(List.of(1, 2), range(r.tags().get("A")));
        assertEquals(List.of(2, 3), range(r.tags().get("b")));
        assertEquals(List.of(1, 3), range(r.tags().get("MATCHED")));
        assertTrue(r.matched());
        assertEquals(List.of(sp(0, 1, 2), sp(1, 2, 3)), r.elementSpans());
    }

    @Test
    void aTagThatLosesAllIsEmptyAndTheQueryStaysMatched() {
        SolResult r = run("match x >> B(x)\ncollapse x", events("x@0 x@1"));

        assertEquals(List.of("x"), names(r));
        assertTrue(r.tags().get("B").isEmpty());
        assertTrue(r.matched());
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource({
            "x x b x x x c, 2",
            "a a b x x x c, 3",   // only the last sequence matches
            "x x x b a a a, 0"})  // only the first sequence matches
    void tagsOverSeveralSequencesShrinkWithTheOneThatMatched(String seq, int at) {
        String spec = seq.replace(" ", "@0 ") + "@0";

        SolResult r = run("match split X(b)\nmatch A(x)+\ncollapse x", events(spec));

        assertEquals(List.of(at, at + 1), range(r.tags().get("A")));
        assertEquals("x", r.sequence().get(at).name());
    }

    @Test
    void worksWithinEachPiece() {
        SolResult r = run("match split B(b)\ncollapse x", events("x@0 x@1 b@2 x@3 x@4 b@5"));

        assertEquals(List.of("x", "b", "x", "b"), names(r));
        assertEquals(List.of(List.of(0, 2), List.of(2, 4)), ranges(r));
        assertTrue(r.pieces().stream().allMatch(Piece::matched));
        assertEquals(List.of(List.of(sp(0, 1, 2)), List.of(sp(0, 3, 4))), r.occurrenceSpans());
    }

    @Test
    void aRunAcrossOnePiecesPartsIsOneRun() {
        Sequence input = new Sequence("s", List.of(
                new Event("x", Instant.ofEpochSecond(0), Map.of("n", 1L)),
                new Event("x", Instant.ofEpochSecond(1), Map.of("n", 2L))));

        SolResult r = run("match split X(x)\nif X[0].n = 2\ncollapse x", input);

        assertEquals(List.of(1L), dims(r, "n"));
        assertEquals(List.of(List.of(0, 1)), ranges(r));
        assertTrue(r.matched());
    }

    @ParameterizedTest(name = "{0} -> {1}")
    @CsvSource(delimiter = '|', value = {
            "match split X(x)\\ncollapse x          | x x",   // not across pieces
            "match split X(x)\\ncombine\\ncollapse x | x"})
    void aRunEndsAtAPieceBoundaryUntilCombine(String query, String expected) {
        SolResult r = run(query.replace("\\n", "\n"), events("x@0 x@1"));

        assertEquals(List.of(expected.split(" ")), names(r));
    }
}
