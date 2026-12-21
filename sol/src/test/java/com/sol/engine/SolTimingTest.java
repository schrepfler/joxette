package com.sol.engine;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Duration;
import java.util.List;
import java.util.stream.Stream;

import static com.sol.SolFixtures.*;
import static org.junit.jupiter.api.Assertions.*;

class SolTimingTest {

    private static final String ABC = "a@0 b@60 c@180";

    @Test
    void dtIsTheTimeSinceThePreviousEvent() {
        SolResult r = run("match A(a)", events(ABC));
        assertEquals(List.of(s(0), s(60), s(120)), dims(r, "dt"));
    }

    @Test
    void removingEventsKeepsTheClock() {
        SolResult r = run("match A(a) >> B(b) >> C(c)\nreplace B with null", events(ABC));
        assertEquals(List.of("a", "c"), names(r));
        assertEquals(s(180), r.sequence().get(1).dim("dt"));
    }

    @Test
    void aMovedEventGetsZeroDt() {
        SolResult r = run("match A(a) >> B(b) >> C(c)\nreplace C with C >> A\nreplace A with null",
                events(ABC));
        assertEquals(List.of("b", "c", "a"), names(r));
        assertEquals(List.of(s(0), s(120), s(0)), dims(r, "dt"));
    }

    static Stream<Arguments> paceCases() {
        return Stream.of(
                Arguments.of("2s", s(2)),
                Arguments.of("1500", Duration.ofMillis(1500)),
                Arguments.of("-5s", s(0)),
                Arguments.of("-20", s(0)),
                Arguments.of("null", null));
    }

    @ParameterizedTest(name = "pace = {0}")
    @MethodSource("paceCases")
    void paceIsCoercedOnSet(String expr, Duration expected) {
        SolResult r = run("match A(a) >> B(b)\nset B.pace = " + expr, events(ABC));
        assertEquals(expected, r.sequence().get(1).dim("pace"));
    }

    @Test
    void nonDurationPaceIsRecordedNotSet() {
        SolResult r = run("match A(a) >> B(b)\nset B.pace = 'x'", events(ABC));
        assertNull(r.sequence().get(1).dim("pace"));
        assertTrue(nullReasons(r).stream().anyMatch(m -> m.contains("pace")), nullReasons(r).toString());
    }

    @Test
    void paceSurvivesLaterOperations() {
        SolResult r = run("match A(a) >> B(b)\nset B.pace = 0s\nmatch C(c)\nfilter MATCHED", events(ABC));
        assertEquals(s(0), r.sequence().get(1).dim("pace"));
    }

    @Test
    void copiedEventsAreIndependent() {
        SolResult r = run("match A(a)\nreplace A with A >> A\nset A[0].pace = 1s", events("a@0"));
        assertEquals(2, r.sequence().size());
        assertEquals(s(1), r.sequence().get(0).dim("pace"));
        assertNull(r.sequence().get(1).dim("pace"));
        assertNotSame(r.sequence().get(0), r.sequence().get(1));
    }
}
