package com.joxette.streams.hints;

import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.management.IdSource;
import com.joxette.streams.hints.SolHints.EventHints;
import com.joxette.streams.hints.SolHints.FieldHint;
import com.joxette.streams.hints.SolHints.ValueCount;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

class FieldHintSamplerTest {

    private static final String TOPIC = "orders.events";

    private static EventHints sample(List<String> messages) {
        FieldHintSampler s = new FieldHintSampler(Map.of());
        for (String m : messages) s.add(TOPIC, m == null ? null : m.getBytes(StandardCharsets.UTF_8));
        return s.result("checkout");
    }

    /** One message {@code {"f": value}} per JSON value; the hint of {@code f}. */
    private static FieldHint f(String... values) {
        return f(List.of(values));
    }

    private static FieldHint f(List<String> values) {
        return field(sample(values.stream().map(v -> "{\"f\":" + v + "}").toList()), "f");
    }

    private static FieldHint field(EventHints e, String name) {
        return e.fields().stream().filter(x -> x.name().equals(name)).findFirst()
                .orElseThrow(() -> new AssertionError("no field " + name));
    }

    private static List<String> names(EventHints e) {
        return e.fields().stream().map(FieldHint::name).toList();
    }

    private static String text(String s) {
        return '"' + s + '"';
    }

    // ---- kinds

    static Stream<Arguments> kinds() {
        return Stream.of(
                Arguments.of("text", List.of("\"pro\"")),
                Arguments.of("text", List.of("\"\"")),
                Arguments.of("number", List.of("3", "12.5")),
                Arguments.of("number", List.of("NaN")),
                Arguments.of("boolean", List.of("true", "false")),
                Arguments.of("list", List.of("[1]", "[]")),
                Arguments.of("mixed", List.of("\"5\"", "5")),
                Arguments.of("mixed", List.of("[1]", "1")),
                Arguments.of("mixed", List.of("{\"a\":1}", "1")),
                Arguments.of("number", List.of("null", "5")),
                Arguments.of("boolean", List.of("true", "null")),
                Arguments.of("list", List.of("null", "[]")),
                Arguments.of("text", List.of("null", "null")),
                Arguments.of("date", List.of("\"2026-12-01\"")),
                Arguments.of("date", List.of("\"2026-12-01T10:00:00Z\"", "null", "\"2026-12-01\"")),
                Arguments.of("date", List.of("\"2026-12-01T10:00:00.123+02:00\"")),
                Arguments.of("date", List.of("\"2026-12-01T10:00:00\"")),
                Arguments.of("text", List.of("\"20261201\"")),
                Arguments.of("text", List.of("\"2026-13-01\"")),
                Arguments.of("text", List.of("\"2026-12-01\"", "\"soon\"")),
                Arguments.of("text", List.of("\"soon\"", "\"2026-12-01\"")),
                Arguments.of("mixed", List.of("\"2026-12-01\"", "20261201")));
    }

    @ParameterizedTest(name = "{1} is {0}")
    @MethodSource("kinds")
    void kindOfAField(String kind, List<String> values) {
        assertThat(f(values).kind()).isEqualTo(kind);
    }

    @Test
    void aFieldThatIsOnlyEverAnObjectOrNullIsNoField() {
        assertThat(names(sample(List.of("{\"address\":{\"city\":\"Zagreb\"}}", "{\"address\":null}"))))
                .containsExactly("address.city");
    }

    // ---- presence

    @Test
    void presentIsTheShareOfSampledMessages() {
        EventHints e = sample(List.of("{\"a\":1,\"b\":1}", "{\"a\":2}", "{\"a\":null}", "{}"));
        assertThat(e.name()).isEqualTo("checkout");
        assertThat(e.sampled()).isEqualTo(4);
        assertThat(field(e, "a").present()).isCloseTo(0.75, within(1e-9));
        assertThat(field(e, "b").present()).isCloseTo(0.25, within(1e-9));
        assertThat(names(e)).containsExactly("a", "b");
    }

    @Test
    void brokenJsonNonObjectsAndMissingValuesCountAsSampled() {
        List<String> messages = new ArrayList<>(List.of("{\"a\":1}", "{\"a\":", "[{\"a\":1}]", "5", "", "{\"a\":1} x"));
        messages.add(null);
        EventHints e = sample(messages);
        assertThat(e.sampled()).isEqualTo(7);
        assertThat(field(e, "a").present()).isCloseTo(1 / 7.0, within(1e-9));
        assertThat(names(e)).containsExactly("a");
    }

    @Test
    void skippedMessagesAreNotSampled() {
        FieldHintSampler s = new FieldHintSampler(Map.of());
        s.add(TOPIC, "{\"a\":1}".getBytes(StandardCharsets.UTF_8));
        s.skip(TOPIC);
        assertThat(s.result("x").sampled()).isEqualTo(1);
        assertThat(field(s.result("x"), "a").present()).isEqualTo(1.0);
    }

    // ---- min and max

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "12.5 | 3 | 100 | 3 | 100",
            "0.5 | 940 | 12 | 0.5 | 940",
            "-2 | NaN | 1.5 | -2 | 1.5",
            "\"2026-12-01T10:00:00Z\" | \"2026-12-01T11:00:00+02:00\" | \"2026-12-01T09:30:00Z\" | 2026-12-01T11:00:00+02:00 | 2026-12-01T10:00:00Z",
            "\"2026-12-02\" | \"2026-12-01T23:00:00Z\" | \"2026-12-01\" | 2026-12-01 | 2026-12-02"})
    void minAndMaxCompareAsNumbersAndAsTime(String a, String b, String c, String min, String max) {
        FieldHint h = f(a, b, c);
        assertThat(h.min()).hasToString(min);
        assertThat(h.max()).hasToString(max);
        if (h.kind().equals("number")) assertThat(h.min()).isInstanceOf(Number.class);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"\"a\" | \"b\"", "true | false", "1 | \"b\"", "[1] | [2]", "NaN | NaN", "null | null"})
    void onlyNumbersAndDatesHaveARange(String a, String b) {
        FieldHint h = f(a, b);
        assertThat(h.min()).isNull();
        assertThat(h.max()).isNull();
    }

    // ---- values

    @Test
    void upToFiftyDistinctValuesGiveTheTenMostCommonByCountThenValue() {
        List<String> values = new ArrayList<>(IntStream.range(0, 50).mapToObj(i -> text("v%02d".formatted(i))).toList());
        values.addAll(List.of(text("v30"), text("v30"), text("v20"), text("v40")));
        Collections.reverse(values);
        FieldHint h = f(values);
        assertThat(h.distinct()).isEqualTo(50);
        assertThat(h.example()).isNull();
        assertThat(h.values()).containsExactly(new ValueCount("v30", 3), new ValueCount("v20", 2), new ValueCount("v40", 2),
                new ValueCount("v00", 1), new ValueCount("v01", 1), new ValueCount("v02", 1), new ValueCount("v03", 1),
                new ValueCount("v04", 1), new ValueCount("v05", 1), new ValueCount("v06", 1));
    }

    @Test
    void fiftyOneDistinctValuesGiveTheNewestAsAnExampleOnly() {
        FieldHint h = f(IntStream.range(0, 51).mapToObj(i -> text("v" + i)).toList());
        assertThat(h.distinct()).isEqualTo(51);
        assertThat(h.values()).isEmpty();
        assertThat(h.example()).isEqualTo("v0");
    }

    /** An example is text the editor may write into SOL, which reads no exponents and no integer beyond a long. */
    @ParameterizedTest
    @CsvSource({"1766412345.123,1766412345.123", "0.0001,0.0001", "-1766412345.5,-1766412345.5", "5.0,5", "1.5e10,15000000000",
            "1e17,100000000000000000", "9007199254740993,9007199254740993", "1e-9,1000", "99999999999999999999,1000", "NaN,1000"})
    void anExampleIsAPlainNumberSolCanRead(String newest, String example) {
        List<String> values = new ArrayList<>(List.of(newest));
        IntStream.range(1000, 1060).forEach(i -> values.add(String.valueOf(i)));
        FieldHint h = f(values);
        assertThat(h.values()).isEmpty();
        assertThat(h.example()).isEqualTo(example);
    }

    /** The range says what was seen, so it also holds numbers SOL can't write. */
    @Test
    void aRangeIsNotLimitedToNumbersSolCanWrite() {
        FieldHint h = f("1e-9", "99999999999999999999", "7");
        assertThat(h.min()).isEqualTo(1e-9);
        assertThat(h.max()).isEqualTo("99999999999999999999");
        assertThat(h.values()).containsExactly(new ValueCount(7L, 1));
    }

    @Test
    void numbersAreEqualByValueAsInSolAndKeepTheirType() {
        FieldHint h = f("5", "5.0", "10", "0.5", "null");
        assertThat(h.distinct()).isEqualTo(3);
        assertThat(h.values()).containsExactly(new ValueCount(5L, 2), new ValueCount(0.5, 1), new ValueCount(10L, 1));
        assertThat(f("true", "true", "false").values())
                .containsExactly(new ValueCount(true, 2), new ValueCount(false, 1));
    }

    @Test
    void anIntegerBeyond2To53IsAText() {
        FieldHint h = f("9007199254740993", "1");
        assertThat(h.values()).containsExactly(new ValueCount(1L, 1), new ValueCount("9007199254740993", 1));
        assertThat(h.max()).isEqualTo("9007199254740993");
    }

    /** Suggesting these would write SOL that doesn't parse or never matches. */
    @ParameterizedTest
    @ValueSource(strings = {"NaN", "1e300", "99999999999999999999", "1e-9"})
    void aNumberSolCannotWriteIsCountedButNoValue(String n) {
        FieldHint h = f(n, "7");
        assertThat(h.distinct()).isEqualTo(2);
        assertThat(h.values()).containsExactly(new ValueCount(7L, 1));
    }

    @Test
    void aBigIntegerInAMixedFieldIsNoValue() {
        assertThat(f("9007199254740993", "\"a\"").values()).containsExactly(new ValueCount("a", 1));
    }

    @Test
    void aTextOver128CharactersIsDistinctAndNeverReturned() {
        String fits = "a".repeat(128), tooLong = "b".repeat(129), other = "b".repeat(128) + "c";
        FieldHint h = f(text(tooLong), text(tooLong), text(other), text(fits));
        assertThat(h.distinct()).isEqualTo(3);
        assertThat(h.values()).containsExactly(new ValueCount(fits, 1));

        List<String> many = new ArrayList<>(IntStream.range(0, 60).mapToObj(i -> text(tooLong + i)).toList());
        assertThat(f(many).example()).isNull();
        many.add(text("short"));
        assertThat(f(many).example()).isEqualTo("short");
        assertThat(f("1" + "0".repeat(200)).toString()).doesNotContain("0".repeat(129));
    }

    @Test
    void aListHasNoValues() {
        FieldHint h = f("[1,2]", "[3]");
        assertThat(h.distinct()).isZero();
        assertThat(h.values()).isEmpty();
        assertThat(h.example()).isNull();
    }

    // ---- names

    @Test
    void nestedNamesAndOnlyTheFirstListElement() {
        EventHints e = sample(List.of(
                "{\"address\":{\"city\":\"Zagreb\",\"name\":\"home\"},\"items\":[{\"sku\":\"a\"},{\"other\":1}],\"tags\":[\"x\",5]}"));
        assertThat(names(e)).containsExactlyInAnyOrder("address.city", "address.name", "items", "items[0].sku", "tags", "tags[0]");
        assertThat(field(e, "tags[0]").values()).containsExactly(new ValueCount("x", 1));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "{\"a\":{\"b\":{\"c\":{\"d\":{\"e\":{\"f\":1}}}}}} | a.b.c.d.e.f",
            "{\"a\":{\"b\":{\"c\":{\"d\":{\"e\":[1]}}}}} | a.b.c.d.e;a.b.c.d.e[0]",
            "{\"a\":{\"b\":{\"c\":{\"d\":{\"e\":{\"f\":{\"g\":1}}}}}},\"z\":1} | z",
            "{\"a\":{\"b\":{\"c\":{\"d\":{\"e\":{\"f\":[1]}}}}}} | a.b.c.d.e.f"})
    void depthIsAtMostSix(String json, String expected) {
        assertThat(names(sample(List.of(json)))).containsExactlyInAnyOrder(expected.split(";"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"first-name", "a b", "", "1st", "a.b", "it's", "$x"})
    void aKeyThatIsNoPlainNameIsLeftOutWithEverythingBelow(String key) {
        assertThat(names(sample(List.of("{\"ok\":1,\"" + key + "\":{\"x\":1},\"o\":{\"" + key + "\":1}}"))))
                .containsExactly("ok");
    }

    /** SOL returns the built-in value, or the index field, for these; below the top level they are plain names. */
    @ParameterizedTest
    @ValueSource(strings = {"name", "key", "topic", "offset", "partition", "ts", "dt", "pace", "recorded_at", "entity_id",
            "message_type", "ix_tier"})
    void aTopLevelFieldHiddenByABuiltInOneIsLeftOutWithEverythingBelow(String key) {
        assertThat(names(sample(List.of("{\"ok\":1,\"" + key + "\":{\"x\":1},\"o\":{\"" + key + "\":1}}",
                "{\"" + key + "\":\"v\"}")))).containsExactlyInAnyOrder("ok", "o." + key);
    }

    @Test
    void atMostAHundredFieldsTheMostPresentOnes() {
        String rare = IntStream.range(0, 150).mapToObj(i -> "\"r" + i + "\":1").reduce((a, b) -> a + "," + b).orElseThrow();
        String common = IntStream.range(0, 99).mapToObj(i -> "\"z" + i + "\":1").reduce((a, b) -> a + "," + b).orElseThrow();
        EventHints e = sample(List.of("{" + rare + "," + common + "}", "{" + common + "}"));
        assertThat(e.fields()).hasSize(100);
        assertThat(names(e).subList(0, 99)).allMatch(n -> n.startsWith("z"));
        assertThat(names(e).get(99)).isEqualTo("r0");
    }

    /** Neither an object keyed by id nor a message keyed by id hides the common fields of older messages. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"{\"byId\":{%s}} | {\"plan\":\"pro\"} | plan", "{%s} | {\"a\":{\"b\":1}} | a.b"})
    void aNewMessageWithVeryManyPathsDoesNotHideCommonFields(String newest, String older, String name) {
        String many = IntStream.range(0, 1500).mapToObj(i -> "\"id" + i + "\":1").reduce((x, y) -> x + "," + y).orElseThrow();
        EventHints e = sample(List.of(newest.formatted(many), older, older, older));
        assertThat(names(e).getFirst()).isEqualTo(name);
        assertThat(field(e, name).present()).isEqualTo(0.75);
        assertThat(e.fields()).hasSize(100);
    }

    // ---- index fields

    private static IndexedFieldConfig ix(String name, IdSource source, String expression, IndexedFieldType type) {
        return new IndexedFieldConfig(name, source, expression, type);
    }

    private static EventHints indexed(List<IndexedFieldConfig> fields, String... messages) {
        FieldHintSampler s = new FieldHintSampler(Map.of(TOPIC, fields));
        for (String m : messages) s.add(TOPIC, m.getBytes(StandardCharsets.UTF_8));
        return s.result("checkout");
    }

    @Test
    void anIndexFieldOverTheValueHasThatFieldsStats() {
        EventHints e = indexed(List.of(ix("tier", IdSource.VALUE, "$.tier", IndexedFieldType.STRING)),
                "{\"tier\":\"gold\"}", "{\"tier\":\"gold\"}", "{\"tier\":\"free\"}", "{}");
        FieldHint tier = field(e, "tier");
        assertThat(field(e, "ix_tier")).isEqualTo(new FieldHint("ix_tier", "text", true, tier.present(), tier.distinct(),
                tier.values(), null, null, null));
        assertThat(tier.indexed()).isFalse();
        assertThat(tier.values()).containsExactly(new ValueCount("gold", 2), new ValueCount("free", 1));
    }

    @ParameterizedTest
    @CsvSource({"STRING,text", "LONG,number", "DOUBLE,number", "BOOLEAN,boolean", "TIMESTAMP,date"})
    void anIndexFieldHasItsDeclaredKind(IndexedFieldType type, String kind) {
        assertThat(field(indexed(List.of(ix("f", IdSource.VALUE, "$.f", type)), "{}"), "ix_f").kind()).isEqualTo(kind);
    }

    @ParameterizedTest
    @CsvSource({"HEADER,h", "KEY,"})
    void anIndexFieldNotReadFromTheValueHasOnlyNameAndKind(IdSource source, String expression) {
        assertThat(field(indexed(List.of(ix("n", source, expression, IndexedFieldType.LONG)), "{\"n\":1}"), "ix_n"))
                .isEqualTo(new FieldHint("ix_n", "number", true, 0, 0, List.of(), null, null, null));
    }

    @Test
    void anIndexFieldWinsOverAPayloadKeyOfItsName() {
        EventHints e = indexed(List.of(ix("tier", IdSource.VALUE, "$.tier", IndexedFieldType.STRING)),
                "{\"tier\":\"gold\",\"ix_tier\":\"payload\"}");
        assertThat(e.fields()).filteredOn(x -> x.name().equals("ix_tier")).singleElement()
                .satisfies(x -> assertThat(x.values()).containsExactly(new ValueCount("gold", 1)));
    }

    /** SOL holds an index timestamp as a time, which equals no text: no values to compare it with. */
    @Test
    void anIndexTimestampHasARangeButNoValues() {
        FieldHint h = field(indexed(List.of(ix("at", IdSource.VALUE, "$.at", IndexedFieldType.TIMESTAMP)),
                "{\"at\":\"2026-12-01T10:00:00Z\"}", "{\"at\":\"2026-12-01T11:30:00+02:00\"}"), "ix_at");
        assertThat(h.kind()).isEqualTo("date");
        assertThat(h.distinct()).isEqualTo(2);
        assertThat(h.values()).isEmpty();
        assertThat(h.example()).isEqualTo("2026-12-01T10:00:00Z");
        assertThat(h.min()).isEqualTo("2026-12-01T09:30:00Z");
        assertThat(h.max()).isEqualTo("2026-12-01T10:00:00Z");
    }

    @Test
    void onlyIndexFieldsOfTheEventsTopicsAreListedAlsoWhenEveryMessageWasSkipped() {
        FieldHintSampler s = new FieldHintSampler(Map.of(
                TOPIC, List.of(ix("a", IdSource.VALUE, "$.a", IndexedFieldType.LONG)),
                "other", List.of(ix("b", IdSource.VALUE, "$.b", IndexedFieldType.LONG))));
        s.skip(TOPIC);
        assertThat(names(s.result("x"))).containsExactly("ix_a");
        assertThat(s.result("x").sampled()).isZero();
    }

    @Test
    void indexFieldsAreKeptWhenThereAreOverAHundredFields() {
        String many = IntStream.range(0, 150).mapToObj(i -> "\"r" + i + "\":1").reduce((a, b) -> a + "," + b).orElseThrow();
        EventHints e = indexed(List.of(ix("h", IdSource.HEADER, "h", IndexedFieldType.STRING)), "{" + many + "}");
        assertThat(e.fields()).hasSize(100);
        assertThat(names(e)).contains("ix_h");
    }
}
