package com.sol.engine;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static com.sol.SolFixtures.*;
import static org.junit.jupiter.api.Assertions.*;

class SolAfterTagTest {

    private static final String ABCD = "a@0 b@60 c@160 d@170";
    private static final String MATCH = "match A(a) >> B(b)\n";

    @Test
    void afterCoversTheEventsAfterTheTag() {
        SolResult r = run(MATCH + "set out = length(after(B))", events(ABCD));
        assertEquals(2L, r.sequence().dim("out"));
    }

    @Test
    void setAfterPaceCapsTheRest() {
        SolResult r = run(MATCH + "set after(B).pace = least(after(B).dt, 30s)", events(ABCD));
        assertEquals(Arrays.asList(null, null, s(30), s(10)), dims(r, "pace"));
    }

    @Test
    void afterTheLastEventIsEmpty() {
        SolResult r = run("match A(a) >> * >> D(d)\nset out = length(after(D))", events(ABCD));
        assertEquals(0L, r.sequence().dim("out"));
    }

    @Test
    void afterAMissingTagIsANoOp() {
        SolResult set = run(MATCH + "set after(Z).pace = 1s", events(ABCD));
        assertTrue(dims(set, "pace").stream().allMatch(v -> v == null));
        SolResult len = run(MATCH + "set out = length(after(Z))", events(ABCD));
        assertNull(len.sequence().dim("out"));
        assertFalse(len.unexpectedNulls().isEmpty());
    }

    @Test
    void replaceAfterRemovesTheRest() {
        SolResult r = run(MATCH + "replace after(B) with null", events(ABCD));
        assertEquals(List.of("a", "b"), names(r));
        assertTrue(r.tags().keySet().stream().noneMatch(k -> k.startsWith("after(")), r.tags().toString());
    }
}
