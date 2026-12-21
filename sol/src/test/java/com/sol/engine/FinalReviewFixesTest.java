package com.sol.engine;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;

import static com.sol.SolFixtures.*;
import static org.junit.jupiter.api.Assertions.*;

/** Regressions found by the phase-1 whole-branch review. */
class FinalReviewFixesTest {

    @Test
    void betweenBroadcastsOverATag() {
        SolResult r = run("match X(a)+\nset out = X.dt between 5s and 20s", events("a@0 a@10 a@40"));
        assertEquals(List.of(false, true, false), r.sequence().dim("out"));
    }

    @Test
    void tagsInsideAReplacedRangeNoLongerPointPastTheEnd() {
        SolResult r = run("match A(a) >> B(b) >> C(c)\nreplace after(A) with null\nset B.x = 1\nset y = length(B)",
                events("a@0 b@60 c@120"));
        assertEquals(List.of("a"), names(r));
        assertEquals(0L, r.sequence().dim("y"));
    }

    @Test
    void syntheticEventInAnEmptyRangeTakesItsNeighboursTime() {
        SolResult r = run("match A(a) >> B(b)\nreplace after(B) with N(x)", events("a@0 b@60"));
        assertEquals(List.of("a", "b", "x"), names(r));
        assertEquals(Duration.ZERO, r.sequence().get(2).dim("dt"));
        assertEquals(s(60), Schedule.of(r.sequence().events(), 1.0).total());
    }

    @Test
    void afterAFailedMatchIsMissing() {
        SolResult r = run("match Z(z)\nset after(MATCHED).pace = 0s", events("a@0 b@60"));
        assertTrue(dims(r, "pace").stream().allMatch(v -> v == null), dims(r, "pace").toString());
    }

    @Test
    void setWithAListOfAnotherLengthIsRecordedNotMisassigned() {
        SolResult r = run("match A(a) >> R(b)+\nset R.pace = SEQ.dt", events("a@0 b@60 b@120"));
        assertTrue(dims(r, "pace").stream().allMatch(v -> v == null), dims(r, "pace").toString());
        assertTrue(nullReasons(r).contains("length mismatch"), nullReasons(r).toString());
    }

    @Test
    void namedWildcardParses() {
        SolResult r = run("match A(a) >> Wander()* >> C(c)\nset Wander.pace = 0s", events("a@0 x@10 y@20 c@30"));
        assertEquals(Arrays.asList(null, s(0), s(0), null), dims(r, "pace"));
    }
}
