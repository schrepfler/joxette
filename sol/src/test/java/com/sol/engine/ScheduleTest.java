package com.sol.engine;

import com.sol.model.Event;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static com.sol.SolFixtures.*;
import static org.junit.jupiter.api.Assertions.*;

class ScheduleTest {

    /** Events at the given seconds; {@code paces} maps an index to its pace value. */
    private static List<Event> evs(long[] seconds, Map<Integer, Object> paces) {
        List<Event> out = new ArrayList<>();
        for (int i = 0; i < seconds.length; i++) {
            Event e = new Event("e", Instant.ofEpochSecond(seconds[i]));
            if (paces.containsKey(i)) e.setDim("pace", paces.get(i));
            out.add(e);
        }
        return out;
    }

    private static List<Duration> secs(long... v) {
        return java.util.Arrays.stream(v).mapToObj(Duration::ofSeconds).toList();
    }

    static Stream<Arguments> waits() {
        long[] base = {0, 10, 40};
        return Stream.of(
                Arguments.of("speed 1 keeps recorded gaps", evs(base, Map.of()), 1.0,
                        secs(0, 10, 30), secs(0, 10, 40)),
                Arguments.of("speed 2 halves", evs(base, Map.of()), 2.0,
                        secs(0, 5, 15), secs(0, 5, 20)),
                Arguments.of("pace overrides one event", evs(base, Map.of(2, s(1))), 1.0,
                        secs(0, 10, 1), secs(0, 10, 11)),
                Arguments.of("pace on the first event delays the start", evs(base, Map.of(0, s(3))), 1.0,
                        secs(3, 10, 30), secs(3, 13, 43)),
                Arguments.of("reorder clamps to zero", evs(new long[]{0, 40, 10}, Map.of()), 1.0,
                        secs(0, 40, 0), secs(0, 40, 40)),
                Arguments.of("number pace is milliseconds", evs(base, Map.of(1, 1500)), 1.0,
                        List.of(s(0), Duration.ofMillis(1500), s(30)),
                        List.of(s(0), Duration.ofMillis(1500), Duration.ofMillis(31500))),
                Arguments.of("negative pace is zero", evs(base, Map.of(1, s(-2))), 1.0,
                        secs(0, 0, 30), secs(0, 0, 30)),
                Arguments.of("non-duration pace is ignored", evs(base, Map.of(1, "x")), 1.0,
                        secs(0, 10, 30), secs(0, 10, 40)));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource
    void waits(String name, List<Event> events, double speed, List<Duration> waits, List<Duration> offsets) {
        Schedule sch = Schedule.of(events, speed);
        assertEquals(waits, sch.waits());
        assertEquals(offsets, sch.offsets());
        assertEquals(offsets.getLast(), sch.total());
    }

    @ParameterizedTest
    @ValueSource(doubles = {0, -1, Double.NaN, Double.POSITIVE_INFINITY})
    void rejectsBadSpeed(double speed) {
        assertThrows(IllegalArgumentException.class, () -> Schedule.of(List.of(), speed));
    }

    @Test
    void emptyScheduleIsZero() {
        Schedule sch = Schedule.of(List.of(), 1.0);
        assertEquals(List.of(), sch.waits());
        assertEquals(Duration.ZERO, sch.total());
    }

    private static List<Duration> scheduled(String query) {
        return Schedule.of(run(query, events("a@0 b@60 c@180")).sequence().events(), 1.0).waits();
    }

    @Test
    void filterKeepsTheClock() {
        assertEquals(secs(0, 180), scheduled("match A(a) >> B(b) >> C(c)\nreplace B with null"));
    }

    @Test
    void paceSurvivesALaterFilter() {
        assertEquals(secs(0, 1, 120), scheduled("match A(a) >> B(b)\nset B.pace = 1s\nfilter MATCHED"));
    }

    @Test
    void reorderClampsToZero() {
        assertEquals(secs(0, 120, 0),
                scheduled("match A(a) >> B(b) >> C(c)\nreplace C with C >> A\nreplace A with null"));
    }
}
