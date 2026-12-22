package com.sol.expr;

import com.sol.engine.SolEngine;
import com.sol.engine.SolOperation.SetOp;
import com.sol.engine.SolResult;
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

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class NestedFieldTest {

    private static final Map<String, Object> FULL = Map.of(
            "address", Map.of("city", "X", "geo", Map.of("lat", 45.8)),
            "items", List.of(Map.of("sku", "s1"), Map.of("sku", "s2")),
            "grid", List.of(List.of(1, 2), List.of(3, 4)),
            "plan", "pro");

    private static Sequence seq(List<Map<String, Object>> events) {
        List<Event> out = new java.util.ArrayList<>();
        for (Map<String, Object> dims : events) out.add(new Event("a", Instant.ofEpochSecond(out.size()), dims));
        return new Sequence("s", out);
    }

    private static SolResult run(String query, List<Map<String, Object>> events) {
        return SolEngine.execute(SolParser.parse(query), seq(events));
    }

    private static Object eval(String expr, List<Map<String, Object>> events) {
        return run("match A(a)+\nset r = " + expr, events).sequence().dim("r");
    }

    static Stream<Arguments> reads() {
        return Stream.of(
                Arguments.of("A[0].address.city", "X"),
                Arguments.of("A[0].address.geo.lat", 45.8),
                Arguments.of("A[0].address.geo", Map.of("lat", 45.8)),
                Arguments.of("A[0].items[0].sku", "s1"),
                Arguments.of("A[0].items[-1].sku", "s2"),
                Arguments.of("A[-1].items[-2].sku", "s1"),
                Arguments.of("A[0].grid[1][0]", 3),
                Arguments.of("SEQ[0].address.city", "X"),
                Arguments.of("A[0:1].address.city", "X"),
                Arguments.of("A[0].address.geo.lat + 1.5", 47.3),
                Arguments.of("if(A[0].address.city = 'X', A[0].items[1].sku, 'no')", "s2"),
                Arguments.of("A[0].address.city in ('X', 'Y')", true));
    }

    @ParameterizedTest(name = "{0} -> {1}")
    @MethodSource("reads")
    void readsBelowAField(String expr, Object expected) {
        assertEquals(expected, eval(expr, List.of(FULL)));
    }

    @ParameterizedTest(name = "{0} -> null, recorded: {1}")
    @CsvSource(delimiter = '|', value = {
            "A[0].items[5].sku   | true",
            "A[0].items[-3]      | true",
            "A[0].address.zip    | false", // like a missing top-level field
            "A[0].plan.x         | true",
            "A[0].plan[0]        | true",
            "A[0].address[0]     | true",
            "A[0].items.sku      | true",
            "A[0].missing.city   | true",
            "A[0].address.zip[0].x | true"})
    void aMissIsNull(String expr, boolean recorded) {
        SolResult result = run("match A(a)\nset r = " + expr, List.of(FULL));
        assertNull(result.sequence().dim("r"));
        assertEquals(recorded ? 1 : 0, result.unexpectedNulls().size(), () -> result.unexpectedNulls().toString());
    }

    @Test
    void aMissNamesThePath() {
        var nulls = run("match A(a)\nset r = A[0].items[5].sku", List.of(FULL)).unexpectedNulls();
        assertEquals("dim ref A[0].items[5].sku", nulls.getFirst().location());
        assertEquals("index out of range", nulls.getFirst().reason());
    }

    @ParameterizedTest
    @ValueSource(strings = {"A.address.city", "SEQ.address.city"})
    void withoutAnIndexThereIsOneValuePerEvent(String expr) {
        assertEquals(Arrays.asList("X", null), eval(expr, List.of(FULL, Map.of("plan", "free"))));
    }

    @Test
    void readsBelowAFieldOfAfter() {
        assertEquals("X", run("match A(a) >> B(a)\nset r = after(A)[0].address.city", List.of(Map.of(), FULL))
                .sequence().dim("r"));
    }

    @Test
    void sequenceFieldsAreReadTheSameWay() {
        var result = run("match A(a)+\nset r = A[0].address\nset city = SEQ.r.city\nset second = SEQ.r.city[0]",
                List.of(FULL));
        assertEquals("X", result.sequence().dim("city"));
        assertNull(result.sequence().dim("second"));
    }

    static Stream<Arguments> conditions() {
        return Stream.of(
                Arguments.of("match A(a) if A[0].address.city = 'X'\nfilter MATCHED", 1),
                Arguments.of("match A(a) if A[0].address.city = 'Y'\nfilter MATCHED", 0),
                Arguments.of("match A(a)\nfilter A[0].items[1].sku = 's2'", 1),
                Arguments.of("match A(a)\nfilter A[0].address.zip = 's2'", 0),
                Arguments.of("param c = 'X'\nmatch A(a)\nfilter A[0].address.city = $c", 1));
    }

    @ParameterizedTest(name = "{0} keeps {1}")
    @MethodSource("conditions")
    void worksInConditions(String query, int size) {
        assertEquals(size, run(query, List.of(FULL)).sequence().size());
    }

    @Test
    void worksInCombineAndReplaceDims() {
        // SEQ, not A: combine drops every tag before its aggregations run
        var combined = run("match split A(a)\ncombine top = max(SEQ.address.geo.lat)", List.of(FULL, FULL));
        assertEquals(45.8, combined.sequence().dim("top"));

        var replaced = run("match A(a)\nreplace A with A dims A.city = A[0].address.city", List.of(FULL));
        assertEquals("X", replaced.sequence().get(0).dim("city"));
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {
            "match A(a)\nset A[0].address^.city = 'Y'",
            "match A(a)\nset A.address^.geo.lat = 1",
            "match A(a)\nset A[0].items^[0] = 1",
            "match A(a)\nset after(A).address^.city = 'Y'",
            "match A(a)\nset SEQ.address ^.city = 'Y'",
            "match A(a)\nreplace A with A dims A[0].address^.city = 'Y'",
            "match A(a)\nreplace A with A dims A.x = 1, A.items^[0].sku = 'Y'"})
    void writingANestedFieldIsRefused(String marked) {
        int at = marked.indexOf('^');
        SolParseException e = assertThrows(SolParseException.class,
                () -> SolParser.parse(marked.replace("^", "")));
        assertEquals("cannot set a nested field", e.getMessage());
        assertEquals(at, e.position());
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"A[0].address.^", "A[0].address.^'city'", "A[0].address.^(city)", "A[0].items[^x]",
            "A[0].items[^]", "A[0].items[0^:1]", "A[0].address.geo.^1.5",
            "A[0].address.^$c", "A[0].items[0].^$c", "SEQ.address.^$"})
    void aMalformedPathIsAParseErrorAtTheOffendingToken(String marked) {
        String query = "match A(a)\nset r = " + marked;
        int at = query.indexOf('^');
        SolParseException e = assertThrows(SolParseException.class, () -> SolParser.parse(query.replace("^", "")));
        assertEquals(at, e.position());
    }

    @Test
    void timingTargetsAndDurationsStillParse() {
        var ops = SolParser.parse("match A(a)\nset after(A).pace = 2s\nset A[0:2].pace = 1.5s\nset x = 1.5");
        assertEquals(new SetOp("after(A).pace", new Expr.Literal(Duration.ofSeconds(2))), ops.get(1));
        assertEquals(new SetOp("A[0:2].pace", new Expr.Literal(Duration.ofMillis(1500))), ops.get(2));
        assertEquals(new SetOp("x", new Expr.Literal(1.5)), ops.get(3));
    }

    @Test
    void aFieldWithoutAPathIsUnchanged() {
        var ops = SolParser.parse("match A(a)\nset r = SEQ.name\nset q = A[-1].address.items[0]");
        assertEquals(new SetOp("r", new Expr.DimRef("SEQ", null, "name")), ops.get(1));
        assertEquals(new SetOp("q", new Expr.DimRef("A", -1, "address", List.of("items", 0))), ops.get(2));
    }

    @Test
    void aStoredListOfNestedValuesCanBeReadRepeatedly() {
        var result = run("match A(a)+\nset r = A.address.city", List.of(Map.of("plan", "free")));
        List<?> r = (List<?>) result.sequence().dim("r");
        for (int i = 0; i < 3; i++) assertNull(r.getFirst());
        assertEquals(0, result.unexpectedNulls().size());
    }
}
