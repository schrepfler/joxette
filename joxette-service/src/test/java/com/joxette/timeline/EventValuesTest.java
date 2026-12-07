package com.joxette.timeline;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/** EventValues must agree with the SQL expressions, because follow events use it and history uses SQL. */
class EventValuesTest {

    static Connection duck;

    @BeforeAll
    static void open() throws Exception {
        duck = DriverManager.getConnection("jdbc:duckdb:");
    }

    @AfterAll
    static void close() throws Exception {
        duck.close();
    }

    static String duckJson(byte[] value, String path) throws Exception {
        try (PreparedStatement ps = duck.prepareStatement(
                "SELECT TRY(json_extract_string(TRY(decode(CAST(? AS BLOB))), CAST(? AS VARCHAR)))")) {
            ps.setBytes(1, value);
            ps.setString(2, path);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getString(1);
            }
        }
    }

    static String duckPreview(byte[] value) throws Exception {
        try (PreparedStatement ps = duck.prepareStatement(
                "SELECT left(COALESCE(TRY(decode(CAST(? AS BLOB))), base64(CAST(? AS BLOB))), 256)")) {
            ps.setBytes(1, value);
            ps.setBytes(2, value);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getString(1);
            }
        }
    }

    static Stream<Arguments> jsonCases() {
        String doc = "{\"a\":null,\"n\":1.50,\"i\":7,\"b\":true,\"o\":{\"x\": 1, \"y\":[1, 2]},\"s\":\"hi\",\"arr\":[{\"k\":\"v\"}]}";
        return Stream.of(
                Arguments.of(doc, "$.a"), Arguments.of(doc, "$.n"), Arguments.of(doc, "$.i"), Arguments.of(doc, "$.b"),
                Arguments.of(doc, "$.o"), Arguments.of(doc, "$.s"), Arguments.of(doc, "$.arr[0].k"),
                Arguments.of(doc, "$.missing"), Arguments.of(doc, "$.o.y[1]"), Arguments.of(doc, "$.s[0]"),
                Arguments.of("{\"d\":1,\"d\":2,\"i\":12345678901234567890123}", "$.d"), Arguments.of("{\"i\":12345678901234567890123}", "$.i"),
                Arguments.of("{\"n\":1.50}", "$.n"),
                Arguments.of("not json", "$.a"), Arguments.of("[1,2,3]", "$[2]"), Arguments.of("", "$.a"));
    }

    @ParameterizedTest
    @MethodSource("jsonCases")
    void jsonExtractStringMatchesDuckDb(String json, String path) throws Exception {
        byte[] value = json.getBytes(StandardCharsets.UTF_8);
        assertThat(EventValues.jsonExtractString(value, path)).isEqualTo(duckJson(value, path));
    }

    @Test
    void nonUtf8ValuesExtractNothing() throws Exception {
        byte[] value = {(byte) 0xff, (byte) 0xfe, '{', '}'};
        assertThat(EventValues.jsonExtractString(value, "$.a")).isNull();
        assertThat(duckJson(value, "$.a")).isNull();
    }

    static Stream<Arguments> previewCases() {
        return Stream.of(
                Arguments.of((Object) "short".getBytes(StandardCharsets.UTF_8)),
                Arguments.of((Object) "é".repeat(300).getBytes(StandardCharsets.UTF_8)),
                Arguments.of((Object) new byte[]{(byte) 0xff, 0x00, 0x10}));
    }

    @ParameterizedTest
    @MethodSource("previewCases")
    void previewMatchesDuckDb(byte[] value) throws Exception {
        assertThat(EventValues.preview(value)).isEqualTo(duckPreview(value));
    }

    @Test
    void dimensionsAndFiltersMatchTheSqlSemantics() {
        var f = new EventValues.Fields("orders", 3, null, "k1",
                "{\"s\":\"A\"}".getBytes(StandardCharsets.UTF_8),
                List.of(Map.entry("h", "1"), Map.entry("h", "2")));
        assertThat(EventValues.value(StreamDimension.TOPIC, f)).isEqualTo("orders");
        assertThat(EventValues.value(StreamDimension.PARTITION, f)).isEqualTo("3");
        assertThat(EventValues.value(new StreamDimension(StreamDimension.Kind.MESSAGE_TYPE, null), f)).isEqualTo(StreamLimits.NONE);
        assertThat(EventValues.value(new StreamDimension(StreamDimension.Kind.HEADER, "h"), f)).isEqualTo("1");
        assertThat(EventValues.value(new StreamDimension(StreamDimension.Kind.HEADER, "nope"), f)).isEqualTo(StreamLimits.NONE);
        assertThat(EventValues.value(new StreamDimension(StreamDimension.Kind.JSON, "$.s"), f)).isEqualTo("A");
        assertThat(EventValues.value(new StreamDimension(StreamDimension.Kind.KEY, null), f)).isEqualTo("k1");
        assertThat(EventValues.passes(List.of(StreamFilter.parse("hide:partition:3")), f)).isFalse();
        assertThat(EventValues.passes(List.of(StreamFilter.parse("hide:partition:4")), f)).isTrue();
        assertThat(EventValues.passes(List.of(StreamFilter.parse("hide:messageType:(none)")), f)).isFalse();
        assertThat(EventValues.passes(List.of(StreamFilter.parse("hide:header:nope:(none)")), f)).isFalse();
        assertThat(EventValues.passes(List.of(StreamFilter.parse("hide:header:h:(none)")), f)).isTrue();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "only:partition:3                       | true",
            "only:partition:4                       | false",
            "only:partition:4;only:partition:3      | true",
            "only:partition:3;only:topic:payments   | false",
            "only:partition:3;only:topic:orders     | true",
            "only:messageType:(none)                | true",
            "only:header:h:1                        | true",
            "only:header:h:2                        | false",
            "only:entity:order:o-1                  | true",
            "only:entity:order:o-2                  | false",
            "only:entity:fixture:(none)             | true",
            "only:partition:3;hide:key:k1           | false",
            "dim:partition:4                        | true",
    })
    void onlyFiltersAreOrEdWithinAKeyAndAndedAcrossKeys(String filters, boolean passes) {
        var f = new EventValues.Fields("orders", 3, null, "k1", "{\"s\":\"A\"}".getBytes(StandardCharsets.UTF_8),
                List.of(Map.entry("h", "1"), Map.entry("h", "2")), Map.of("order", "o-1"));
        List<StreamFilter> parsed = Arrays.stream(filters.split(";")).map(StreamFilter::parse).toList();
        assertThat(EventValues.passes(parsed, f)).isEqualTo(passes);
    }

    @Test
    void keyTextIsUtf8OrBase64() {
        assertThat(EventValues.keyText("k".getBytes(StandardCharsets.UTF_8))).isEqualTo("k");
        assertThat(EventValues.keyText(new byte[]{(byte) 0xff})).isEqualTo("/w==");
        assertThat(EventValues.keyText(null)).isNull();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"fixture | 42", "order | (none)"})
    void readsTheEntityOfATypeFromTheRoutes(String type, String expected) {
        EventValues.Fields f = new EventValues.Fields("t", 0, null, null, null, List.of(), Map.of("fixture", "42"));
        assertThat(EventValues.value(new StreamDimension(StreamDimension.Kind.ENTITY, type), f)).isEqualTo(expected);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "{\"a\":1}", "[1,2]", "123", "\"s\"", "not json", "{\"a\":", "''", "{\"a\":1} trailing",
    })
    void isJsonMatchesDuckDbsJsonValid(String text) throws Exception {
        byte[] value = text.getBytes(StandardCharsets.UTF_8);
        try (PreparedStatement ps = duck.prepareStatement("SELECT COALESCE(json_valid(TRY(decode(CAST(? AS BLOB)))), FALSE)")) {
            ps.setBytes(1, value);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                assertThat(EventValues.isJson(value)).as(text).isEqualTo(rs.getBoolean(1));
            }
        }
    }

    @Test
    void aValueThatIsNotUtf8IsNotJson() {
        assertThat(EventValues.isJson(new byte[]{(byte) 0xff, '{', '}'})).isFalse();
        assertThat(EventValues.isJson(null)).isFalse();
    }
}
