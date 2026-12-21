package com.sol.expr;

import com.sol.engine.SolResult;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.List;
import java.util.stream.Stream;

import static com.sol.SolFixtures.*;
import static org.junit.jupiter.api.Assertions.*;

class ExpressionArithmeticTest {

    /** X events at 0s, 10s, 40s: dt = [0s, 10s, 30s]. */
    private static SolResult eval(String expr) {
        return run("match X(a)+\nset out = " + expr, events("a@0 a@10 a@40"));
    }

    private static Object out(String expr) {
        return eval(expr).sequence().dim("out");
    }

    private static Duration ms(long m) { return Duration.ofMillis(m); }

    static Stream<Arguments> durationArithmetic() {
        return Stream.of(
                Arguments.of("2s * 3", s(6)),
                Arguments.of("3 * 2s", s(6)),
                Arguments.of("10s / 4", ms(2500)),
                Arguments.of("6s / 2s", 3.0),
                Arguments.of("1s + 500ms", ms(1500)),
                Arguments.of("2s - 5s", s(-3)),
                Arguments.of("1 + 2", 3.0));
    }

    @ParameterizedTest(name = "{0} = {1}")
    @MethodSource
    void durationArithmetic(String expr, Object expected) {
        assertEquals(expected, out(expr));
    }

    static Stream<Arguments> leastGreatest() {
        return Stream.of(
                Arguments.of("least(2s, 5s)", s(2)),
                Arguments.of("greatest(2s, 5s)", s(5)),
                Arguments.of("least(3, 1.5)", 1.5));
    }

    @ParameterizedTest(name = "{0} = {1}")
    @MethodSource
    void leastGreatest(String expr, Object expected) {
        Object v = out(expr);
        if (expected instanceof Double d) assertEquals(d, ((Number) v).doubleValue());
        else assertEquals(expected, v);
    }

    static Stream<Arguments> broadcasts() {
        return Stream.of(
                Arguments.of("X.dt / 10", List.of(s(0), s(1), s(3))),
                Arguments.of("least(X.dt, 20s)", List.of(s(0), s(10), s(20))),
                Arguments.of("X.dt > 5s", List.of(false, true, true)),
                Arguments.of("X.dt * 2", List.of(s(0), s(20), s(60))));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource
    void broadcasts(String expr, List<Object> expected) {
        assertEquals(expected, out(expr));
    }

    @Test
    void divisionByZeroIsRecorded() {
        SolResult r = eval("10s / 0");
        assertNull(r.sequence().dim("out"));
        assertFalse(r.unexpectedNulls().isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"'a' + 1", "2s + 1", "least(2s, 5)", "2s * 'x'"})
    void typeErrorsAreRecorded(String expr) {
        SolResult r = eval(expr);
        assertNull(r.sequence().dim("out"));
        assertTrue(nullReasons(r).stream().anyMatch(m -> m.startsWith("type error:")), nullReasons(r).toString());
    }

    @Test
    void lengthMismatchIsRecorded() {
        SolResult r = run("match X(a)+ >> Y(b)+\nset out = X.dt + Y.dt", events("a@0 a@10 b@20"));
        assertNull(r.sequence().dim("out"));
        assertTrue(nullReasons(r).contains("length mismatch"), nullReasons(r).toString());
    }

    @Test
    void setPaceFromBroadcastSetsEachEvent() {
        SolResult r = run("match X(a)+\nset X.pace = X.dt / 10", events("a@0 a@10 a@40"));
        assertEquals(List.of(s(0), s(1), s(3)), dims(r, "pace"));
    }
}
