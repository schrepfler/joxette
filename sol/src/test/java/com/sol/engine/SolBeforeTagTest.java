package com.sol.engine;

import com.sol.engine.SolResult.ElementSpan;
import com.sol.model.Event;
import com.sol.model.Sequence;
import com.sol.model.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static com.sol.SolFixtures.*;
import static org.junit.jupiter.api.Assertions.*;

class SolBeforeTagTest {

    private static final String ABCD = "a@0 b@60 c@160 d@170";
    private static final String MATCH = "match C(c)\n";

    private static List<Integer> range(Tag t) {
        return List.of(t.from(), t.to());
    }

    private static void assertNoDerivedTags(SolResult r) {
        assertTrue(r.tags().keySet().stream().noneMatch(Tag::isDerived), r.tags().toString());
    }

    @Test
    void beforeCoversTheEventsBeforeTheTag() {
        SolResult r = run(MATCH + "set out = length(before(C))", events(ABCD));
        assertEquals(2L, r.sequence().dim("out"));
    }

    @Test
    void setBeforePaceCapsTheStart() {
        SolResult r = run(MATCH + "set before(C).pace = least(before(C).dt, 30s)", events(ABCD));
        assertEquals(Arrays.asList(s(0), s(30), null, null), dims(r, "pace"));
    }

    @Test
    void beforeTheFirstEventIsEmpty() {
        SolResult r = run("match A(a)\nset out = length(before(A))", events(ABCD));
        assertEquals(0L, r.sequence().dim("out"));
    }

    @Test
    void beforeAMissingTagIsANoOp() {
        SolResult set = run(MATCH + "set before(Z).pace = 1s", events(ABCD));
        assertTrue(dims(set, "pace").stream().allMatch(v -> v == null));
        SolResult len = run(MATCH + "set out = length(before(Z))", events(ABCD));
        assertNull(len.sequence().dim("out"));
        assertFalse(len.unexpectedNulls().isEmpty());
    }

    @Test
    void replaceBeforeRemovesTheStart() {
        SolResult r = run("match M(m)\nreplace before(M) with null", events("a@0 b@60 m@160 c@170"));

        assertEquals(List.of("m", "c"), names(r));
        assertEquals(List.of(0, 1), range(r.tags().get("M")));
        assertEquals(Arrays.asList(s(0), s(10)), dims(r, Event.DIM_DT));
        assertNoDerivedTags(r);
    }

    @ParameterizedTest(name = "{0} over {1} -> {2}")
    @CsvSource(delimiter = '|', value = {
            "M(m)+   | a@0 m@1 m@2 c@3 | m m c",   // the tag's whole run stays
            "M(m)    | m@0 a@1         | m a",     // empty at the start of the sequence
            "M(z)    | a@0 m@1         | a m",     // failed match: the tag is missing
            "MATCHED | a@0 m@1         | a m"})
    void replaceBeforeRemovesOnlyWhatPrecedesTheTag(String pattern, String seq, String expected) {
        boolean matchedCase = pattern.equals("MATCHED");
        String query = matchedCase
                ? "match z\nreplace before(MATCHED) with null"
                : "match " + pattern + "\nreplace before(M) with null";

        assertEquals(List.of(expected.split(" ")), names(run(query, events(seq))));
    }

    @Test
    void anInsertionBeforeTheFirstEventStaysOutOfTheTag() {
        SolResult r = run("match M(m)\nreplace before(M) with (n)", events("m@5 a@6"));

        assertEquals(List.of("n", "m", "a"), names(r));
        assertEquals(List.of(1, 2), range(r.tags().get("M")));
        assertEquals(List.of(1, 2), range(r.tags().get("MATCHED")));
        assertEquals(List.of(new ElementSpan(0, 1, 2)), r.elementSpans());
        assertEquals(List.of(0, 3), range(r.tags().get("SEQ")));
        assertNoDerivedTags(r);
    }

    @Test
    void seqCopiedAfterAnInsertionBeforeTheFirstEventIsWhole() {
        SolResult r = run("match M(m)\nreplace before(M) with (n)\nreplace SUFFIX with SEQ", events("m@5 a@6"));

        assertEquals(List.of("n", "m", "n", "m", "a"), names(r));
    }

    @Test
    void anInsertionBeforeAnEmptyTagGoesInFrontOfItAndWhatFollowsIt() {
        SolResult r = run("match Z(z)* >> A(a)* >> C(c)* >> B(b)\nreplace before(A) with (n)\nset after(A).k = 1",
                events("b@0 d@1"));

        assertEquals(List.of("n", "b", "d"), names(r));
        assertEquals(Arrays.asList(null, 1L, 1L), dims(r, "k"));
        assertEquals(List.of(0, 0), range(r.tags().get("Z")));
        assertEquals(List.of(1, 1), range(r.tags().get("A")));
        assertEquals(List.of(1, 1), range(r.tags().get("C")));
        assertEquals(List.of(1, 2), range(r.tags().get("B")));
        assertEquals(List.of(new ElementSpan(0, 0, 0), new ElementSpan(1, 1, 1), new ElementSpan(2, 1, 1),
                new ElementSpan(3, 1, 2)), r.elementSpans());
    }

    @ParameterizedTest(name = "{0} -> kept: {1}")
    @CsvSource({
            "a@0 b@1 m@2 c@3, true",
            "a@0 m@1,         false"})
    void beforeCanBeFiltered(String seq, boolean kept) {
        SolResult r = run("match M(m)\nfilter length(before(M)) = 2", events(seq));
        assertEquals(!kept, r.removed());
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource({
            "match before(a)",
            "match before",
            "filter A[0].before = 1"})
    void beforeIsStillAName(String operation) {
        Sequence seq = new Sequence("s", List.of(
                new Event("a", Instant.ofEpochSecond(0)),
                new Event("before", Instant.ofEpochSecond(1), Map.of("before", 1L))));
        String query = operation.startsWith("filter") ? "match A(before)\n" + operation : operation;

        SolResult r = run(query, seq);

        assertTrue(r.matched());
        assertFalse(r.removed());
    }

    @Test
    void beforeInAReplacementIsANewEvent() {
        SolResult r = run("match A(a)\nreplace A with before(z)", events("a@0 b@1"));
        assertEquals(List.of("z", "b"), names(r));
    }
}
