package com.sol.engine;

import com.sol.engine.SolResult.ElementSpan;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.stream.Stream;

import static com.sol.SolFixtures.*;
import static org.junit.jupiter.api.Assertions.*;

class ElementSpanTest {

    private static final String AXYBC = "a@0 x@1 y@2 b@3 c@4";

    private static ElementSpan sp(int e, int from, int to) { return new ElementSpan(e, from, to); }

    static Stream<Arguments> spans() {
        return Stream.of(
                Arguments.of("gap between tags", "match A(a) >> * >> B(b)", AXYBC,
                        0, List.of(sp(0, 0, 1), sp(1, 1, 3), sp(2, 3, 4))),
                Arguments.of("empty gap", "match A(a) >> * >> X(x)", "a@0 x@1",
                        0, List.of(sp(0, 0, 1), sp(1, 1, 1), sp(2, 1, 2))),
                Arguments.of("no match", "match Z(z)", AXYBC, 0, List.of()),
                Arguments.of("last match wins", "match A(a)\nfilter MATCHED\nmatch B(b)", AXYBC,
                        2, List.of(sp(0, 3, 4))),
                Arguments.of("split reports the first occurrence", "match split A(a)", "a@0 b@1 a@2",
                        0, List.of(sp(0, 0, 1))),
                Arguments.of("start anchor spans nothing", "match start >> A(a)", AXYBC,
                        0, List.of(sp(0, 0, 0), sp(1, 0, 1))),
                Arguments.of("no match operation", "filter SEQ.x = 1", AXYBC, -1, List.of()));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource
    void spans(String name, String query, String seq, int matchOperation, List<ElementSpan> expected) {
        SolResult r = run(query, events(seq));
        assertEquals(matchOperation, r.matchOperation());
        assertEquals(expected, r.elementSpans());
    }

    @org.junit.jupiter.api.Test
    void spansFollowAReplace() {
        SolResult r = run("match A(a) >> Gap()* >> B(b)\nreplace Gap with null", events(AXYBC));
        assertEquals(List.of(sp(0, 0, 1), sp(1, 1, 1), sp(2, 1, 2)), r.elementSpans());
    }

    @org.junit.jupiter.api.Test
    void hiddenTagsAreNotExposed() {
        SolResult r = run("match A(a) >> Gap()* >> B(b)\nreplace Gap with null", events(AXYBC));
        assertTrue(r.tags().keySet().stream().noneMatch(k -> k.startsWith("#")), r.tags().keySet().toString());
    }

    @org.junit.jupiter.api.Test
    void combineClearsSpans() {
        SolResult r = run("match A(a)\ncombine", events(AXYBC));
        assertTrue(r.elementSpans().isEmpty());
        assertEquals(0, r.matchOperation());
    }
}
