package com.joxette.replay;

import com.joxette.index.ParsedValue;
import com.joxette.management.IdSource;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/** The shared-parse path must give exactly the legacy (json-smart) result: routing doesn't change (spec 12, release A). */
class EntityIdExtractorSharedParseTest {

    final EntityIdExtractor extractor = new EntityIdExtractor();

    @ParameterizedTest(name = "{0} @ {1}")
    @CsvSource(delimiter = '|', value = {
            "{\"id\":\"abc\"}                     | $.id",
            "{\"id\":13375450}                    | $.id",
            "{\"id\":12345678901}                 | $.id",
            "{\"id\":12345678901234567890}        | $.id",
            "{\"id\":1.50}                        | $.id",
            "{\"id\":1e21}                        | $.id",
            "{\"id\":true}                        | $.id",
            "{\"id\":null}                        | $.id",
            "{\"id\":\"x\"}                       | $.missing",
            "{\"a\":{\"b\":[{\"c\":\"x\"}]}}      | $.a.b[0].c",
            "{\"a\":{\"b\":\"y\"},\"c\":{\"b\":1}} | $..b",
            "{\"o\":{\"x\":1}}                    | $.o",
            "{\"l\":[1,2]}                        | $.l",
            "{\"id\":\"a\",\"id\":\"b\"}          | $.id",
            "{\"id\":\"x\"} trailing              | $.id",
            "not json                             | $.id",
            "[{\"id\":\"q\"}]                     | $[0].id"})
    void sharedParse_equalsLegacy(String json, String path) {
        assertParity(json.getBytes(StandardCharsets.UTF_8), path);
    }

    /** A wider sweep: numbers at the int/long/BigInteger edges, unicode, escapes, odd paths, lenient-only JSON. */
    static Stream<Arguments> wideInputs() {
        return Stream.of(
                // numbers
                Arguments.of("{\"id\":0}", "$.id"),
                Arguments.of("{\"id\":-0}", "$.id"),
                Arguments.of("{\"id\":-17}", "$.id"),
                Arguments.of("{\"id\":2147483647}", "$.id"),
                Arguments.of("{\"id\":2147483648}", "$.id"),
                Arguments.of("{\"id\":-2147483649}", "$.id"),
                Arguments.of("{\"id\":9223372036854775807}", "$.id"),
                Arguments.of("{\"id\":9223372036854775808}", "$.id"),
                Arguments.of("{\"id\":-9223372036854775808}", "$.id"),
                Arguments.of("{\"id\":1.0}", "$.id"),
                Arguments.of("{\"id\":1E2}", "$.id"),
                Arguments.of("{\"id\":0.1}", "$.id"),
                Arguments.of("{\"id\":1e400}", "$.id"),
                Arguments.of("{\"id\":01}", "$.id"),
                // booleans / null / empty strings
                Arguments.of("{\"id\":false}", "$.id"),
                Arguments.of("{\"id\":\"\"}", "$.id"),
                Arguments.of("{\"a\":null}", "$.a.b"),
                // strings: unicode and escapes
                Arguments.of("{\"id\":\"ünïcödé-日本-🎉\"}", "$.id"),
                Arguments.of("{\"id\":\"\\u00e9\\u65e5\\ud83c\\udf89\"}", "$.id"),
                Arguments.of("{\"id\":\"a\\\"b\\\\c\\n\\t\\/\"}", "$.id"),
                Arguments.of("{\"id\":\"\\ud800\"}", "$.id"),
                Arguments.of("{\"id\":\"x\",\"g\":\"\\ud800\"}", "$.id"),
                Arguments.of("{\"id\":\"x\",\"g\":\"\\\\ud800\"}", "$.id"),
                Arguments.of("{\"ключ\":\"значение\"}", "$.ключ"),
                Arguments.of("{\"a b\":\"x\"}", "$['a b']"),
                Arguments.of("{\"a.b\":\"x\"}", "$['a.b']"),
                // nested paths, arrays, indices
                Arguments.of("{\"a\":{\"b\":{\"c\":{\"d\":42}}}}", "$.a.b.c.d"),
                Arguments.of("{\"l\":[\"x\",\"y\",\"z\"]}", "$.l[2]"),
                Arguments.of("{\"l\":[\"x\",\"y\",\"z\"]}", "$.l[-1]"),
                Arguments.of("{\"l\":[\"x\"]}", "$.l[5]"),
                Arguments.of("{\"l\":[[1,2],[3,4]]}", "$.l[1][0]"),
                Arguments.of("{\"l\":[]}", "$.l[0]"),
                Arguments.of("{\"l\":[1,2,3]}", "$.l[0:2]"),
                Arguments.of("{\"l\":[1,2,3]}", "$.l[*]"),
                Arguments.of("{\"l\":[1,2,3]}", "$.l.length()"),
                Arguments.of("{\"l\":[1,2,3]}", "$.l.sum()"),
                Arguments.of("{\"l\":[{\"t\":\"a\",\"v\":1},{\"t\":\"b\",\"v\":2}]}", "$.l[?(@.t=='b')].v"),
                Arguments.of("{\"o\":{}}", "$.o"),
                Arguments.of("{\"id\":\"x\"}", "$.id.deeper"),
                Arguments.of("{\"id\":\"x\"}", "$[0]"),
                Arguments.of("[1,2]", "$.id"),
                Arguments.of("\"just a string\"", "$"),
                Arguments.of("42", "$"),
                Arguments.of("true", "$"),
                Arguments.of("null", "$"),
                Arguments.of("null", "$.a"),
                Arguments.of("null", "$[0]"),
                Arguments.of("null", "$.a.b"),
                Arguments.of("null", "$['a']"),
                Arguments.of("  null  ", "$.a"),
                Arguments.of("{\"id\":\"x\"}", "$"),
                // duplicates
                Arguments.of("{\"id\":1,\"id\":2}", "$.id"),
                Arguments.of("{\"o\":{\"k\":1,\"k\":2},\"id\":\"x\"}", "$.id"),
                // lenient / invalid JSON and non-JSON values
                Arguments.of("{'id':'single'}", "$.id"),
                Arguments.of("{id:\"unquoted\"}", "$.id"),
                Arguments.of("{\"id\":\"x\",}", "$.id"),
                Arguments.of("{\"id\":\"x\"", "$.id"),
                Arguments.of("{\"id\":NaN}", "$.id"),
                Arguments.of("   {\"id\":\"ws\"}  \n", "$.id"),
                Arguments.of("{\"id\":\"x\"}{\"id\":\"y\"}", "$.id"),
                Arguments.of("plain text value", "$"),
                Arguments.of("12abc", "$"),
                Arguments.of("\uFEFF{\"id\":\"bom\"}", "$.id"));
    }

    @ParameterizedTest(name = "{0} @ {1}")
    @MethodSource("wideInputs")
    void sharedParse_equalsLegacy_wide(String json, String path) {
        assertParity(json.getBytes(StandardCharsets.UTF_8), path);
    }

    static Stream<Arguments> rawBytes() {
        return Stream.of(
                Arguments.of("invalid utf-8", new byte[]{'{', '"', 'i', 'd', '"', ':', '"', (byte) 0xC3, (byte) 0x28, '"', '}'}),
                Arguments.of("latin-1", "{\"id\":\"caf\u00e9\"}".getBytes(StandardCharsets.ISO_8859_1)),
                Arguments.of("binary", new byte[]{0, 1, 2, (byte) 0xFF}),
                Arguments.of("empty", new byte[0]));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("rawBytes")
    void sharedParse_equalsLegacy_rawBytes(String name, byte[] value) {
        assertParity(value, "$.id");
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource({"key, k-1, , k-1", "header, , x-id, h-1"})
    void nonValueSources_ignoreTheParse(String source, String key, String header, String expected) {
        KafkaMessage m = new KafkaMessage("t", 0, 0, 0, key, "not json".getBytes(StandardCharsets.UTF_8),
                List.of(new KafkaMessage.Header("x-id", "h-1".getBytes(StandardCharsets.UTF_8))));
        ParsedValue parsed = new ParsedValue(m.value());

        assertThat(extractor.extractDetailed(m, parsed, IdSource.fromValue(source), header, false).value()).contains(expected);
        assertThat(parsed.parseCount()).isZero();
    }

    /**
     * Proves which path answered: the shared tree holds a different document from the message bytes, so a simple id
     * comes from the tree, and every other result type (or an unusable tree) comes from the legacy re-parse.
     */
    @ParameterizedTest(name = "{0} @ {2} -> {3}")
    @CsvSource(delimiter = '|', value = {
            "{\"id\":\"tree\"}            | {\"id\":\"legacy\"}  | $.id | tree",
            "{\"id\":7}                    | {\"id\":8}           | $.id | 7",
            "{\"id\":12345678901}          | {\"id\":12345678902} | $.id | 12345678901",
            "{\"id\":true}                 | {\"id\":false}       | $.id | true",
            "{\"a b\":\"tree\"}           | {\"a b\":\"legacy\"} | $['a b'] | tree",
            "{\"l\":[\"p\",\"tree\"]}      | {\"l\":[\"p\",\"q\"]}  | $.l[-1] | tree",
            "{\"l\":[1,2,3]}               | {\"l\":[1]}          | $.l.length() | 1",
            "{\"l\":[\"tree\"]}            | {\"l\":[\"legacy\"]} | $.l[0:1] | [\"legacy\"]",
            "{\"a\":{\"b\":\"tree\"}}      | {\"a\":{\"b\":\"legacy\"}} | $..b | [\"legacy\"]",
            "{\"id\":1.5}                  | {\"id\":2.5}         | $.id | 2.5",
            "{\"id\":12345678901234567890} | {\"id\":\"legacy\"}  | $.id | legacy",
            "{\"o\":{\"x\":1}}             | {\"o\":\"legacy\"}   | $.o  | legacy",
            "{\"id\":\"a\",\"id\":\"b\"}   | {\"id\":\"legacy\"}  | $.id | legacy",
            "not json                       | {\"id\":\"legacy\"}  | $.id | legacy"})
    void simpleIds_comeFromTheSharedTree_othersFromTheLegacyParse(String treeJson, String messageJson, String path,
                                                                  String expected) {
        KafkaMessage m = new KafkaMessage("t", 0, 0, 0, null, messageJson.getBytes(StandardCharsets.UTF_8), List.of());
        ParsedValue parsed = new ParsedValue(treeJson.getBytes(StandardCharsets.UTF_8));

        assertThat(extractor.extractDetailed(m, parsed, IdSource.VALUE, path, false).value()).contains(expected);
    }

    /**
     * Jayway parses function parameters lazily with whichever provider evaluates first and caches them in the compiled
     * path; the shared path must never poison the legacy one. Shared runs FIRST on a fresh extractor.
     */
    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', value = {
            "$.concat($.a,\"-\",$.b)",
            "$.a.concat(\"-z\")",
            "$.l.length()",
            "$.l.first()",
            "$.l.last()",
            "$.l.sum()",
            "$.o[?(@.t == 'b')].v",
            "$.o[?(@.t == $.k)].v",
            "$.o[*].v",
            "$..v"})
    void sharedPathFirst_neverChangesTheLegacyResult(String path) {
        byte[] value = ("{\"a\":\"x\",\"b\":\"y\",\"k\":\"b\",\"l\":[\"p\",\"q\"],"
                + "\"o\":[{\"t\":\"a\",\"v\":1},{\"t\":\"b\",\"v\":2}]}").getBytes(StandardCharsets.UTF_8);
        KafkaMessage m = new KafkaMessage("t", 0, 0, 0, null, value, List.of());
        EntityIdExtractor.Extraction expected = new EntityIdExtractor().extractDetailed(m, IdSource.VALUE, path, false);

        EntityIdExtractor fresh = new EntityIdExtractor();
        EntityIdExtractor.Extraction shared = fresh.extractDetailed(m, new ParsedValue(value), IdSource.VALUE, path, false);
        EntityIdExtractor.Extraction legacyAfter = fresh.extractDetailed(m, IdSource.VALUE, path, false);

        assertThat(shared.value()).isEqualTo(expected.value());
        assertThat(shared.failed()).isEqualTo(expected.failed());
        assertThat(legacyAfter.value()).isEqualTo(expected.value());
        assertThat(legacyAfter.failed()).isEqualTo(expected.failed());
    }

    /** json-smart accepts 400 nesting levels and rejects 401; the shared parse must agree exactly. */
    @ParameterizedTest(name = "{0} levels, {1}")
    @CsvSource({"399, object", "400, object", "401, object", "450, object", "499, object",
            "399, array", "400, array", "401, array", "450, array", "499, array"})
    void nestingDepthBoundary_matchesLegacy(int levels, String kind) {
        assertParity(nested(levels, kind).getBytes(StandardCharsets.UTF_8), "$.id");
    }

    /** The shortcut is skipped (legacy answers) once the shared tree is deeper than json-smart's 400 levels. */
    @ParameterizedTest(name = "{0} levels, {1} -> {2}")
    @CsvSource({"400, object, tree", "401, object, legacy", "450, object, legacy",
            "400, array, tree", "401, array, legacy", "450, array, legacy"})
    void deepTrees_skipTheShortcut(int levels, String kind, String expected) {
        KafkaMessage m = new KafkaMessage("t", 0, 0, 0, null,
                "{\"id\":\"legacy\"}".getBytes(StandardCharsets.UTF_8), List.of());
        ParsedValue parsed = new ParsedValue(nested(levels, kind).replace("\"x\"", "\"tree\"").getBytes(StandardCharsets.UTF_8));

        assertThat(parsed.state()).isEqualTo(ParsedValue.State.OK);
        assertThat(extractor.extractDetailed(m, parsed, IdSource.VALUE, "$.id", false).value()).contains(expected);
    }

    /** {@code levels} containers in total, counting the outer object that holds the id. */
    static String nested(int levels, String kind) {
        String open = kind.equals("object") ? "{\"a\":" : "[";
        String close = kind.equals("object") ? "}" : "]";
        return "{\"id\":\"x\",\"n\":" + open.repeat(levels - 1) + "1" + close.repeat(levels - 1) + "}";
    }

    private void assertParity(byte[] value, String path) {
        KafkaMessage m = new KafkaMessage("t", 0, 0, 0, null, value, List.of());

        EntityIdExtractor.Extraction legacy = extractor.extractDetailed(m, IdSource.VALUE, path, false);
        ParsedValue parsed = new ParsedValue(m.value());
        EntityIdExtractor.Extraction shared = extractor.extractDetailed(m, parsed, IdSource.VALUE, path, false);

        assertThat(shared.value()).isEqualTo(legacy.value());
        assertThat(shared.failed()).isEqualTo(legacy.failed());
        assertThat(parsed.parseCount()).isLessThanOrEqualTo(1);
    }
}
