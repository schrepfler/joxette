package com.sol.engine;

import com.sol.parser.SolParseException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;

import static com.sol.SolFixtures.*;
import static org.junit.jupiter.api.Assertions.*;

class SolSetTargetTest {

    private static final String ABBC = "a@0 b@60 b@120 c@180";
    private static final String MATCH = "match A(a) >> B(b)+ >> C(c)\n";

    @Test
    void setTagDimSetsEveryEventOfTheTag() {
        SolResult r = run(MATCH + "set B.label = 'x'", events(ABBC));
        assertEquals(Arrays.asList(null, "x", "x", null), dims(r, "label"));
    }

    @Test
    void setSlicedTagDimSetsOnlyTheSlice() {
        SolResult r = run(MATCH + "set B[0].label = 'first'", events(ABBC));
        assertEquals(Arrays.asList(null, "first", null, null), dims(r, "label"));
    }

    @Test
    void setOnMissingTagIsANoOp() {
        SolResult r = run("match Z(z)\nset Z.label = 'x'", events(ABBC));
        assertTrue(dims(r, "label").stream().allMatch(v -> v == null));
    }

    @ParameterizedTest
    @ValueSource(strings = {"topic", "partition", "offset", "dt", "name", "ts"})
    void readOnlyDimsAreRejected(String d) {
        var setEx = assertThrows(SolParseException.class,
                () -> run("match A(a)\nset A." + d + " = 1", events("a@0")));
        assertTrue(setEx.getMessage().contains("read-only dimension '" + d + "'"), setEx.getMessage());
        var replaceEx = assertThrows(SolParseException.class,
                () -> run("match A(a)\nreplace A with A dims A." + d + " = 1", events("a@0")));
        assertTrue(replaceEx.getMessage().contains("read-only dimension '" + d + "'"), replaceEx.getMessage());
    }

    @Test
    void sequenceLevelDimOfAReservedNameIsAllowed() {
        SolResult r = run("match A(a)\nset topic = 'x'", events("a@0"));
        assertEquals("x", r.sequence().dim("topic"));
    }
}
