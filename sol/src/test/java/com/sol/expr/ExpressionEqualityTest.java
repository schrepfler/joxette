package com.sol.expr;

import com.sol.engine.SolEngine;
import com.sol.engine.SolFieldRefs;
import com.sol.model.Event;
import com.sol.model.Sequence;
import com.sol.parser.SolParseException;
import com.sol.parser.SolParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ExpressionEqualityTest {

    private static boolean matches(String query, Map<String, ?> params) {
        Sequence seq = new Sequence("s", List.of(new Event("a", Instant.EPOCH, Map.of(
                "n", 5, "d", 5.0, "big", 9007199254740993L, "s", "pro", "nan", Double.NaN))));
        return SolEngine.execute(SolParser.parseProgram(query + "\nfilter MATCHED").bind(params), seq)
                .sequence().size() == 1;
    }

    @ParameterizedTest(name = "{0} -> {1}")
    @CsvSource(delimiter = '|', quoteCharacter = '"', value = {
            "A[0].n = 5 | true", "A[0].n = 5.0 | true", "A[0].d = 5 | true", "A[0].n != 5 | false",
            "A[0].n = 6 | false", "A[0].n != 6 | true", "A[0].big = 9007199254740992 | false",
            "A[0].s = 5 | false", "A[0].s != 5 | true", "A[0].nan = A[0].nan | true",
            "A[0].n in (4, 5) | true", "A[0].n in (4, 6) | false", "A[0].s in ('pro', 'free') | true",
            "A[0].s in ('pro') | true", "A[0].s in ('free') | false",
            "'a' in SEQ.name | true", "'a' in (SEQ.name) | true",
            "A[0].missing in ('pro') | false", "A[0].s in ('free', null) | false",
            // numbers compare by value inside an event-value list too
            "5 in SEQ.n | true", "5 in (A.n) | true", "6 in SEQ.n | false",
            "not A[0].s in ('free', 'x') | true", "not A[0].s in ('pro', 'x') | false",
            // brackets elsewhere still only group
            "A[0].n = (5) and (A[0].s = 'pro') | true"})
    void conditionMatches(String condition, boolean expected) {
        assertEquals(expected, matches("match A(a) if " + condition, Map.of()));
    }

    static Stream<Arguments> membershipValues() {
        return Stream.of(
                Arguments.of("A[0].s in ('free', null)", false),
                Arguments.of("A[0].missing in ('pro', 'x')", null),
                // a lone null in brackets stays unknown, as before lists existed
                Arguments.of("A[0].s in (A[0].missing)", null));
    }

    @ParameterizedTest(name = "{0} -> {1}")
    @MethodSource
    void membershipValues(String expr, Object expected) {
        var seq = new Sequence("s", List.of(new Event("a", Instant.EPOCH, Map.of("s", "pro"))));
        var result = SolEngine.execute(SolParser.parse("match A(a)\nset out = " + expr), seq);
        assertEquals(expected, result.sequence().dim("out"));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "not A[0].missing in ('a', 'b')", "not A[0].s in (A[0].missing)", "not A[0].missing = 'x'",
            "not A[0].missing", "-A[0].missing", "1 - -A[0].missing"})
    void notAndMinusOfNullAreNull(String expr) {
        var seq = new Sequence("s", List.of(new Event("a", Instant.EPOCH, Map.of("s", "pro"))));
        var result = SolEngine.execute(SolParser.parse("match A(a)\nset out = " + expr), seq);
        assertNull(result.sequence().dim("out"));
        assertEquals(List.of(), result.unexpectedNulls());
        assertFalse(matches("match A(a) if " + expr, Map.of()));
    }

    static Stream<Arguments> valuesEqual() {
        return Stream.of(
                Arguments.of(5, 5L, true),
                Arguments.of(BigInteger.valueOf(5), 5.0, true),
                Arguments.of(new BigDecimal("5.00"), 5L, true),
                Arguments.of((short) 5, 5.0f, true),
                Arguments.of(0.5f, 0.5, true),
                Arguments.of(0.0, -0.0, true),
                Arguments.of(9007199254740993L, 9007199254740992.0, false),
                Arguments.of(Long.MAX_VALUE, 0x1p63, false),
                Arguments.of(new BigInteger("9223372036854775808"), 0x1p63, true),
                Arguments.of(Double.POSITIVE_INFINITY, Double.POSITIVE_INFINITY, true),
                Arguments.of(Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, false),
                Arguments.of(Double.NaN, 5, false),
                Arguments.of("5", 5, false),
                Arguments.of(true, 1, false),
                Arguments.of("a", "a", true));
    }

    @ParameterizedTest(name = "{0} = {1} -> {2}")
    @MethodSource
    void valuesEqual(Object l, Object r, boolean expected) {
        assertEquals(expected, ExpressionEvaluator.valuesEqual(l, r));
        assertEquals(expected, ExpressionEvaluator.valuesEqual(r, l));
    }

    static Stream<Arguments> aParameterCanBeInAList() {
        return Stream.of(
                Arguments.of(Map.of(), true),
                Arguments.of(Map.of("p", "x"), false));
    }

    @ParameterizedTest(name = "{0} -> {1}")
    @MethodSource
    void aParameterCanBeInAList(Map<String, ?> params, boolean expected) {
        assertEquals(expected, matches("param p = 'pro'\nmatch A(a) if A[0].s in ('free', $p)", params));
    }

    @Test
    void fieldsInAListAreReferenced() {
        var refs = SolFieldRefs.of(SolParser.parse("match A(a) if A[0].s in (A[0].n, 'x')"));
        assertEquals(Set.of("s", "n"), refs.dims());
    }

    @ParameterizedTest
    @ValueSource(strings = {"()", "('a',)", "('a' 'b')", "('a', 'b'"})
    void malformedListsAreParseErrors(String list) {
        assertThrows(SolParseException.class, () -> SolParser.parse("match A(a) if A[0].s in " + list));
    }
}
