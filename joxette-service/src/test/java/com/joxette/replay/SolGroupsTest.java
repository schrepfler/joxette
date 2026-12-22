package com.joxette.replay;

import com.joxette.replay.SolGroups.Field;
import com.joxette.replay.SolGroups.Result;
import com.joxette.replay.SolGroups.Row;
import com.joxette.replay.SolGroups.Shape;
import com.joxette.replay.SolScanPartial.Unit;
import com.sol.engine.SolOperation;
import com.sol.parser.SolParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

class SolGroupsTest {

    private static List<SolOperation> ops(String query) {
        return SolParser.parseProgram(query).bind(Map.of());
    }

    // --- Shape ---------------------------------------------------------------------------------------------------

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', value = {
            "match a >> b; filter MATCHED                       | true  | false | true",
            "match a; filter MATCHED; set p = SEQ[0].p          | true  | false | true",
            "match a; filter MATCHED; filter MATCHED            | true  | false | true",
            "match split a; match b; filter MATCHED             | true  | true  | true",
            "match a; filter MATCHED; match b                   | false | false | true",
            "match split a; filter MATCHED                      | false | true  | true",
            "match a; filter not MATCHED                        | false | false | true",
            "match a; filter MATCHED and length(SEQ) > 1        | false | false | true",
            "match split a; combine                             | false | false | true",
            "match split a; combine; match split b              | false | true  | true",
            "filter MATCHED                                     | false | false | false",
            "set n = 1                                          | false | false | false"})
    void shapeOfAProgram(String query, boolean skipped, boolean pieces, boolean hasMatch) {
        List<SolOperation> ops = ops(query.replace("; ", "\n"));
        Shape shape = Shape.of(ops);

        assertThat(shape.matchedFilterSkipped()).isEqualTo(skipped);
        assertThat(shape.pieces()).isEqualTo(pieces);
        assertThat(shape.hasMatch()).isEqualTo(hasMatch);
        if (skipped) {
            assertThat(shape.unitOps()).isEqualTo(
                    ops.stream().filter(op -> !(op instanceof SolOperation.FilterOp)).toList());
        } else {
            assertThat(shape.unitOps()).isEqualTo(ops);
        }
    }

    @Test
    void setFieldsAreTheSequenceFieldsInOrder() {
        List<SolOperation> ops = new ArrayList<>(ops("""
                match A(a)
                set z = 1
                set A.x = 2
                set b = 3
                set z = 4
                set entity_id = 5"""));
        ops.add(new SolOperation.SetOp("#hidden", new com.sol.expr.Expr.Literal(1)));

        assertThat(Shape.of(ops).setFields()).containsExactly("z", "b");
    }

    // --- Grouping ------------------------------------------------------------------------------------------------

    private static final Shape PLAIN = shape(false);

    private static Shape shape(boolean hasMatch, String... setFields) {
        return new Shape(hasMatch, false, false, List.of(), List.of(setFields));
    }

    private static Map<String, Object> fields(Object... namesAndValues) {
        Map<String, Object> out = new HashMap<>();
        for (int i = 0; i < namesAndValues.length; i += 2) out.put((String) namesAndValues[i], namesAndValues[i + 1]);
        return out;
    }

    private static Unit unit(Object... namesAndValues) {
        return new Unit(fields(namesAndValues), false, 0L, 0L);
    }

    /** One unit per value, in field {@code v}. */
    private static List<Unit> values(Object... values) {
        return Arrays.stream(values).map(v -> unit("v", v)).toList();
    }

    private static SolScanPartial partial(int emptied, List<Unit> units) {
        return partial(emptied, 0, units);
    }

    private static SolScanPartial partial(int emptied, int restored, List<Unit> units) {
        return new SolScanPartial(units.size() + emptied, 0, units.size(), 0, 0, -1, List.of(), List.of(), List.of(), List.of(),
                List.of(), List.of(), List.of(), units, emptied, restored, false);
    }

    private static Result group(Shape shape, String groupBy, String measure, List<Unit> units) {
        return SolGroups.of(List.of(partial(0, units)), shape, groupBy, measure);
    }

    /** Each group as {@code value:units}, the value with its type. */
    private static List<String> groups(Result r) {
        return r.groups().stream().map(g -> (g.value() == null ? "null"
                : g.value().getClass().getSimpleName() + " " + g.value()) + ":" + g.units()).toList();
    }

    static Stream<Arguments> groupings() {
        Unit absent = unit("other", 1);
        List<Unit> nulls = new ArrayList<>(values(null, "null", null));
        nulls.add(absent);
        return Stream.of(
                Arguments.of("by units, then value", values("b", "a", "c", "c"),
                        "text", List.of("String c:2", "String a:1", "String b:1")),
                Arguments.of("numbers numerically, null last", values(null, 10L, 9, 2.5, -1L),
                        "number", List.of("Long -1:1", "Double 2.5:1", "Long 9:1", "Long 10:1", "null:1")),
                Arguments.of("null and absent are one group, \"null\" another", nulls,
                        "text", List.of("null:3", "String null:1")),
                Arguments.of("1 and 1.0", values(1L, 1.0, 1, new BigDecimal("1.00"), 1.0f, BigInteger.ONE),
                        "number", List.of("Long 1:6")),
                Arguments.of("0, 0.0 and -0.0", values(0L, 0.0, -0.0), "number", List.of("Long 0:3")),
                Arguments.of("numbers with text", values(1L, "1", 1.0, "x"),
                        "text", List.of("String 1:3", "String x:1")),
                Arguments.of("booleans with text", values(true, "true"), "text", List.of("String true:2")),
                Arguments.of("booleans with numbers", values(true, 100L), "text",
                        List.of("String 100:1", "String true:1")),
                Arguments.of("booleans", values(true, false, null), "boolean",
                        List.of("Boolean false:1", "Boolean true:1", "null:1")),
                Arguments.of("null everywhere", values(null, null), "text", List.of("null:2")),
                Arguments.of("NaN is text after the numbers", values(Double.NaN, 3L, Double.NaN, null, null),
                        "number", List.of("String NaN:2", "null:2", "Long 3:1")),
                Arguments.of("integers a double can't hold", values((1L << 53) - 1, 1L << 53, -(1L << 53), 1e18),
                        "number", List.of("String -9007199254740992:1", "Long 9007199254740991:1",
                                "String 9007199254740992:1", "String 1000000000000000000:1")),
                Arguments.of("durations in ms", values(Duration.ofSeconds(10), Duration.ofSeconds(9), Duration.ofMillis(9_000)),
                        "duration", List.of("Long 9000:2", "Long 10000:1")));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("groupings")
    void groupsByValue(String name, List<Unit> units, String kind, List<String> expected) {
        Result r = group(PLAIN, "v", null, units);

        assertThat(groups(r)).isEqualTo(expected);
        assertThat(r.fields()).contains(new Field("v", kind));
        assertThat(r.other()).isNull();
        assertThat(r.otherValues()).isZero();
        assertThat(r.all().units()).isEqualTo(units.size());
    }

    /** One page's field is all numbers, the next page's holds text: both pages' values are keyed as text. */
    @Test
    void kindsAreDecidedOverAllPages() {
        Result r = SolGroups.of(List.of(partial(1, values(1L)), partial(2, values("1"))), PLAIN, "v", null);

        assertThat(groups(r)).containsExactly("String 1:2");
        assertThat(r.fields()).containsExactly(new Field("v", "text"));
        assertThat(r.scanned()).isEqualTo(5);
        assertThat(r.empty()).isEqualTo(3);
    }

    static Stream<Arguments> measures() {
        return Stream.of(
                Arguments.of("numbers", "v", values(1L, 2.5, null, Double.NaN, Double.POSITIVE_INFINITY), 2, 3.5, 1.75),
                Arguments.of("durations", "v", values(Duration.ofSeconds(1), Duration.ofSeconds(3), null), 2, 4000.0, 2000.0),
                Arguments.of("text", "v", values("1", "2"), 0, null, null),
                Arguments.of("mixed", "v", values(1L, "2"), 0, null, null),
                Arguments.of("booleans", "v", values(true), 0, null, null),
                Arguments.of("no number", "v", values(Double.NaN), 0, null, null),
                Arguments.of("unknown", "nope", values(1L), 0, null, null),
                Arguments.of("none", null, values(1L), 0, null, null));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("measures")
    void sumsAndAveragesTheMeasure(String name, String measure, List<Unit> units, int count, Double sum, Double average) {
        Result r = group(PLAIN, null, measure, units);

        assertThat(r.measure()).isEqualTo(measure);
        assertThat(r.all()).extracting(Row::measureCount, Row::sum, Row::average).containsExactly(count, sum, average);
    }

    @Test
    void aRowCountsMatchedUnitsAndTakesNearestRankMedians() {
        Result r = group(shape(true), "v", "n", List.of(
                new Unit(fields("v", "a", "n", 5L), true, 40L, 4L),
                new Unit(fields("v", "a", "n", 7L), false, 10L, 3L),
                new Unit(fields("v", "a"), true, 30L, 2L),
                new Unit(fields("v", "a"), true, 20L, 1L),
                new Unit(fields("v", "b"), false, 99L, 9L)));

        assertThat(r.groups()).containsExactly(
                new Row("a", 4, 3, 20L, 2L, 2, 12.0, 6.0),
                new Row("b", 1, 0, 99L, 9L, 0, null, null));
        assertThat(r.all()).isEqualTo(new Row(null, 5, 3, 30L, 3L, 2, 12.0, 6.0));
    }

    @ParameterizedTest
    @CsvSource({"200, 200, 0", "203, 200, 3"})
    void groupsPastTheLimitAreOneRowOverTheirUnits(int count, int shown, int otherValues) {
        // each value's units: the first 200 have two, any further one a single unit with its own times
        List<Unit> units = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            for (int k = 0; k < (i < 200 ? 2 : 1); k++) units.add(new Unit(fields("v", (long) i), i >= 201, (long) i, 2L * i));
        }
        Result r = group(PLAIN, "v", "v", units);

        assertThat(r.groups()).hasSize(shown);
        assertThat(r.otherValues()).isEqualTo(otherValues);
        if (otherValues == 0) {
            assertThat(r.other()).isNull();
        } else {
            double sum = LongStream.of(200, 201, 202).sum();
            assertThat(r.other()).isEqualTo(new Row(null, 3, 2, 201L, 402L, 3, sum, sum / 3));
        }
    }

    static Stream<Arguments> groupChoices() {
        return Stream.of(
                Arguments.of("first set field", shape(true, "b", "a"), null, "b", List.of("Long 2:1")),
                Arguments.of("first set field some unit has", shape(true, "gone", "b", "a"), null, "b", List.of("Long 2:1")),
                Arguments.of("no unit has a set field, a match", shape(true, "gone"), null, "#matched",
                        List.of("Boolean false:1")),
                Arguments.of("no unit has a set field, no match", shape(false, "gone"), null, null, List.of()),
                Arguments.of("matched without a match, no unit has a set field", shape(false, "gone"), "#matched", null,
                        List.of()),
                Arguments.of("matched", shape(true), null, "#matched", List.of("Boolean false:1")),
                Arguments.of("nothing", shape(false), null, null, List.of()),
                Arguments.of("asked for matched", shape(true, "b"), "#matched", "#matched", List.of("Boolean false:1")),
                Arguments.of("matched without a match", shape(false), "#matched", null, List.of()),
                Arguments.of("matched without a match, a set field", shape(false, "b"), "#matched", "b", List.of("Long 2:1")),
                Arguments.of("an unseen name", shape(true, "b"), "zzz", "zzz", List.of("null:1")));
    }

    static Stream<Arguments> groupChoicesWithDurations() {
        return Stream.of(
                Arguments.of("a later field that isn't a duration", shape(true, "wait", "plan"), "plan"),
                Arguments.of("matched before a duration", shape(true, "wait", "gap"), "#matched"),
                Arguments.of("the first duration without a match", shape(false, "gone", "wait", "gap"), "wait"),
                Arguments.of("durations mixed with text are text", shape(true, "wait", "mixed"), "mixed"));
    }

    /** Durations differ for almost every sequence, so they are the last choice. */
    @ParameterizedTest(name = "{0}")
    @MethodSource("groupChoicesWithDurations")
    void aDurationIsTheDefaultGroupOnlyWhenNothingElseFits(String name, Shape shape, String used) {
        Result r = group(shape, null, null, List.of(
                unit("wait", Duration.ofMillis(1200), "gap", Duration.ZERO, "plan", "pro", "mixed", Duration.ZERO),
                unit("wait", Duration.ofMillis(1240), "gap", null, "plan", null, "mixed", "x")));

        assertThat(r.groupBy()).isEqualTo(used);
    }

    /** An emptied sequence counts, but has no times. */
    @Test
    void mediansLeaveOutUnitsWithoutTimes() {
        Result r = group(shape(true), "v", null, List.of(
                new Unit(fields("v", "a"), true, 40L, 4L),
                new Unit(fields("v", "a"), false, null, null),
                new Unit(fields("v", "a"), false, null, null),
                new Unit(fields("v", "b"), false, null, null)));

        assertThat(r.groups()).containsExactly(
                new Row("a", 3, 1, 40L, 4L, 0, null, null),
                new Row("b", 1, 0, null, null, 0, null, null));
    }

    @Test
    void restoredUnitsAddUpOverThePages() {
        Result r = SolGroups.of(List.of(partial(0, 1, values(1L)), partial(2, 3, values(1L, 2L, 3L))), PLAIN, "v", null);

        assertThat(r.restored()).isEqualTo(4);
    }

    @Test
    void remainingAddsUpOverThePages() {
        Result r = SolGroups.of(List.of(partial(0, values(1L)), partial(2, values(1L, 2L, 3L))), PLAIN, "v", null);

        assertThat(r.remaining()).isEqualTo(4);
        assertThat(r.scanned()).isEqualTo(6);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("groupChoices")
    void picksTheGroup(String name, Shape shape, String asked, String used, List<String> expected) {
        Result r = group(shape, asked, null, List.of(unit("a", 1L, "b", 2L)));

        assertThat(r.groupBy()).isEqualTo(used);
        assertThat(groups(r)).isEqualTo(expected);
        assertThat(r.all().units()).isEqualTo(1);
    }

    @Test
    void fieldsComeInSetOrderThenByName() {
        Result r = group(shape(false, "z", "gone", "m"), null, null,
                List.of(unit("m", "x", "split_index", 0L, "z", true), unit("agg", Duration.ZERO)));

        assertThat(r.fields()).containsExactly(new Field("z", "boolean"), new Field("m", "text"),
                new Field("agg", "duration"), new Field("split_index", "number"));
    }

    @ParameterizedTest
    @CsvSource({"true, piece", "false, sequence"})
    void noUnitsGiveOnlyAnEmptyAllRow(boolean pieces, String unit) {
        Result r = SolGroups.of(List.of(partial(2, List.of())),
                new Shape(true, pieces, true, List.of(), List.of("a")), null, null);

        assertThat(r).isEqualTo(new Result(unit, true, true, 0, 2, 2, 0, List.of(), "#matched", null,
                new Row(null, 0, 0, null, null, 0, null, null), List.of(), null, 0));
    }
}
