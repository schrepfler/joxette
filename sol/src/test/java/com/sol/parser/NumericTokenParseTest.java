package com.sol.parser;

import com.sol.SolFixtures;
import com.sol.engine.SolResult;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Indexes, quantifier bounds and integer literals: malformed ones are positioned parse errors, never NumberFormatException. */
class NumericTokenParseTest {

    @ParameterizedTest
    @ValueSource(strings = {
            "match A(a)\nfilter A[-1].x = 1",
            "match A(a)\nfilter A[-2:-1].x = 1",
            "match A(a)\nfilter A[-1:].x = 1",
            "match A(a)\nfilter A[:-1].x = 1",
            "match A(a){2,}",
            "match A(a){,3}",
            "match A(a){2}"})
    void validNumbersParse(String query) {
        assertDoesNotThrow(() -> SolParser.parseProgram(query));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "match A(a)\nfilter A[x].y = 1",
            "match A(a)\nfilter A[].y = 1",
            "match A(a)\nfilter A[1.5].y = 1",
            "match A(a)\nfilter A[1:x].y = 1",
            "match A(a)\nfilter A[99999999999].y = 1",
            "match A(a){x}",
            "match A(a){1,y}",
            "match A(a){}",
            "match A(a){99999999999}",
            "match A(a)\nfilter A.y = 99999999999999999999",
            "match {{t:tag}}"})
    void malformedNumbersArePositionedParseErrors(String query) {
        SolParseException e = assertThrows(SolParseException.class, () -> SolParser.parseProgram(query));
        assertTrue(e.position() >= 0, "position: " + e.position());
    }

    @Test
    void negativeIndexReadsFromTheEnd() {
        SolResult r = SolFixtures.run(
                "match A(a)+ >> B(b)\nset last = A[-1].ts\nset first = A[0].ts\nset tail = length(A[-1])",
                SolFixtures.events("a@1 a@2 a@3 b@4"));
        assertEquals(java.time.Instant.ofEpochSecond(3), r.sequence().dim("last"));
        assertEquals(java.time.Instant.ofEpochSecond(1), r.sequence().dim("first"));
        assertEquals(1L, ((Number) r.sequence().dim("tail")).longValue());
    }

    @Test
    void negativeIndexInACondition() {
        SolResult r = SolFixtures.run("match split Event() if Event[-1].dt > 10s\ncombine",
                SolFixtures.events("a@0 b@1 c@100"));
        assertEquals(List.of(2, 3), List.of(r.elementSpans().getFirst().from(), r.elementSpans().getFirst().to()));
    }
}
