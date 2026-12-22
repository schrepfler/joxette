package com.sol.engine;

import com.sol.model.Tag;
import com.sol.parser.SolParseException;
import com.sol.parser.SolParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.List;

import static com.sol.SolFixtures.*;
import static org.junit.jupiter.api.Assertions.*;

class SolReplaceIndexTest {

    private static final String SEQUENCE = "a@0 x1@1 x2@2 x3@3 b@4";
    /** {@code A} tags the three events between a and b. */
    private static final String MATCH = "match a >> A(x1 | x2 | x3)+\n";

    @ParameterizedTest(name = "replace A with {0} -> {1}")
    @CsvSource(delimiter = '|', value = {
            "A[-1]          | a x3 b          | 1",
            "A[0]           | a x1 b          | 1",
            "A[-2]          | a x2 b          | 1",
            "A[1:]          | a x2 x3 b       | 2",
            "A[:-1]         | a x1 x2 b       | 2",
            "A[0:2]         | a x1 x2 b       | 2",
            "A[:]           | a x1 x2 x3 b    | 3",
            "A[7]           | a b             | 0",
            "A[-7]          | a b             | 0",
            "A[2147483647]  | a b             | 0",
            "A[2:1]         | a b             | 0",
            "B(@A[0])       | a x1 b          | 1",
            "A[-1] >> A[0]  | a x3 x1 b       | 2",
            "A              | a x1 x2 x3 b    | 3",
            "B(@A)          | a x1 x2 x3 b    | 3"})
    void replacementTakesTheIndexedEvents(String replacement, String expected, int length) {
        SolResult r = run(MATCH + "replace A with " + replacement, events(SEQUENCE));

        assertEquals(List.of(expected.split(" ")), names(r));
        Tag a = r.tags().get("A");
        assertEquals(1, a.from());
        assertEquals(length, a.length());
    }

    @Test
    void keepsOnlyTheLastOfARunOfDuplicates() {
        SolResult r = run("match A(x){2,}\nreplace A with A[-1]", events("a@0 x@1 x@2 x@3 b@4"));

        assertEquals(List.of("a", "x", "b"), names(r));
        assertEquals(3, r.sequence().get(1).ts().getEpochSecond());
    }

    @ParameterizedTest(name = "{0} fails at {1}")
    @CsvSource({
            "A[],     2",
            "A[x],    2",
            "A[0,     3",
            "(e)[0],  3",
            "B(e)[0], 4",
            "B(@A[]), 5"})
    void malformedIndexesDoNotParse(String replacement, int position) {
        String before = MATCH + "replace A with ";

        SolParseException e = assertThrows(SolParseException.class, () -> SolParser.parse(before + replacement));

        assertEquals(before.length() + position, e.position());
    }

    @Test
    void anIndexCanBeFollowedByDims() {
        SolResult r = run(MATCH + "replace A with A[-1] dims kept = length(SEQ)", events(SEQUENCE));
        assertEquals(3L, r.sequence().dim("kept"));
    }
}
