package com.joxette.index;

import com.joxette.management.IdSource;
import com.joxette.replay.KafkaMessage;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static com.joxette.index.FieldIssue.*;
import static com.joxette.index.IndexedFieldType.*;
import static org.assertj.core.api.Assertions.assertThat;

class FieldExtractorTest {

    static Arguments v(String json, IndexedFieldType type, Object value, FieldIssue issue) {
        return Arguments.of(json, type, value, issue);
    }

    static Stream<Arguments> valueCases() {
        String long1025 = "\"" + "x".repeat(1025) + "\"";
        String long1024 = "x".repeat(1024);
        return Stream.of(
                v("\"LIVE\"", STRING, "LIVE", null),
                v("10", STRING, "10", null),
                v("-0", STRING, "0", null),
                v("true", STRING, "true", null),
                v("1.50", STRING, "1.5", COERCED),
                v("12345678901234567890", STRING, "12345678901234567890", COERCED),
                v("{\"a\":1}", STRING, null, NON_SCALAR),
                v("[1]", STRING, null, NON_SCALAR),
                v(long1025, STRING, null, TOO_LONG),
                v("\"" + long1024 + "\"", STRING, long1024, null),
                v("10", LONG, 10L, null),
                v("-9223372036854775808", LONG, Long.MIN_VALUE, null),
                v("\"05\"", LONG, 5L, COERCED),
                v("\"abc\"", LONG, null, INVALID),
                v("\"99999999999999999999\"", LONG, null, INVALID),
                v("1.5", LONG, null, INVALID),
                v("99999999999999999999", LONG, null, INVALID),
                v("true", LONG, null, INVALID),
                v("{\"a\":1}", LONG, null, NON_SCALAR),
                v("1.5", DOUBLE, 1.5, null),
                v("10", DOUBLE, 10.0, null),
                v("\"2.5\"", DOUBLE, 2.5, COERCED),
                v("\"NaN\"", DOUBLE, null, INVALID),
                v("1e400", DOUBLE, null, INVALID),
                v("true", BOOLEAN, true, null),
                v("\"TRUE\"", BOOLEAN, true, COERCED),
                v("\"yes\"", BOOLEAN, null, INVALID),
                v("1", BOOLEAN, null, INVALID),
                v("\"2026-12-07T10:00:00+01:00\"", TIMESTAMP, LocalDateTime.parse("2026-12-07T09:00:00"), null),
                v("\"2026-12-07T10:00:00.123456Z\"", TIMESTAMP, LocalDateTime.parse("2026-12-07T10:00:00.123456"), null),
                v("\"2026-12-07T10:00:00\"", TIMESTAMP, LocalDateTime.parse("2026-12-07T10:00:00"), COERCED),
                v("86400000", TIMESTAMP, LocalDateTime.parse("1970-01-02T00:00:00"), COERCED),
                v("\"yesterday\"", TIMESTAMP, null, INVALID),
                // java.time parses 't' and 'z' case-insensitively, DuckDB's TIMESTAMPTZ cast does not
                v("\"2026-12-07t10:00:00z\"", TIMESTAMP, LocalDateTime.parse("2026-12-07T10:00:00"), COERCED),
                // Below microseconds TIMESTAMP truncates: the stored value is not the source's instant.
                v("\"2026-12-07T10:00:00.1234567Z\"", TIMESTAMP, LocalDateTime.parse("2026-12-07T10:00:00.123456"), COERCED),
                // Outside the years the text form round-trips (and LocalDateTime's range): never stored.
                v("\"+10000-01-01T00:00:00Z\"", TIMESTAMP, null, INVALID),
                v("9223372036854775807", TIMESTAMP, null, INVALID),
                v("null", STRING, null, null));
    }

    @ParameterizedTest(name = "{0} as {1} -> {2} / {3}")
    @MethodSource("valueCases")
    void valueSource_coercesPerTheSpecTable(String fieldJson, IndexedFieldType type, Object value, FieldIssue issue) {
        KafkaMessage m = message("{\"f\":" + fieldJson + "}", null, List.of());
        FieldValue fv = FieldExtractor.extract(new IndexedFieldConfig("f", IdSource.VALUE, "$.f", type), m, new ParsedValue(m.value()));

        assertThat(fv.value()).isEqualTo(value);
        assertThat(fv.issue()).isEqualTo(issue);
        assertThat(fv.skipped()).isEqualTo(issue != null);
    }

    static Stream<Arguments> documents() {
        return Stream.of(
                Arguments.of("missing path", "{\"g\":1}", "$.f", null, null),
                Arguments.of("nested array", "{\"a\":{\"b\":[{\"c\":\"x\"}]}}", "$.a.b[0].c", "x", null),
                Arguments.of("index past end", "{\"a\":[1]}", "$.a[3]", null, null),
                Arguments.of("index into an object", "{\"a\":{\"0\":1}}", "$.a[0]", null, null),
                Arguments.of("name into an array", "{\"a\":[1]}", "$.a.b", null, null),
                Arguments.of("duplicate key", "{\"f\":\"a\",\"f\":\"b\"}", "$.f", null, DUPLICATE_KEY),
                Arguments.of("duplicate key elsewhere", "{\"f\":\"a\",\"g\":{\"x\":1,\"x\":2}}", "$.f", null, DUPLICATE_KEY),
                // Jackson and DuckDB disagree on validity both ways: an unparsable value is skipped, never NULL-as-faithful
                Arguments.of("invalid json", "{\"f\":", "$.f", null, INVALID),
                Arguments.of("NaN elsewhere", "{\"f\":\"x\",\"g\":NaN}", "$.f", null, INVALID),
                Arguments.of("lone surrogate elsewhere", "{\"f\":\"x\",\"g\":\"\\ud800\"}", "$.f", null, INVALID),
                Arguments.of("escaped backslash before ud800", "{\"f\":\"x\",\"g\":\"\\\\ud800\"}", "$.f", "x", null),
                Arguments.of("empty value", "", "$.f", null, null));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("documents")
    void valueSource_documentShapes(String name, String json, String path, Object value, FieldIssue issue) {
        KafkaMessage m = message(json, null, List.of());
        FieldValue fv = FieldExtractor.extract(new IndexedFieldConfig("f", IdSource.VALUE, path, STRING), m, new ParsedValue(m.value()));

        assertThat(fv.value()).isEqualTo(value);
        assertThat(fv.issue()).isEqualTo(issue);
    }

    static Stream<Arguments> headerAndKey() {
        byte[] binary = {(byte) 0xC3, (byte) 0x28};
        return Stream.of(
                Arguments.of(IdSource.HEADER, "x-type", STRING, List.of(header("x-type", "Order".getBytes(StandardCharsets.UTF_8)),
                        header("x-type", "Second".getBytes(StandardCharsets.UTF_8))), null, "Order", null),
                Arguments.of(IdSource.HEADER, "x-bin", STRING, List.of(header("x-bin", binary)), null, "wyg=", null),
                Arguments.of(IdSource.HEADER, "x-empty", STRING, List.of(header("x-empty", new byte[0])), null, "", null),
                Arguments.of(IdSource.HEADER, "x-none", STRING, List.of(), null, null, null),
                Arguments.of(IdSource.HEADER, "x-n", LONG, List.of(header("x-n", "5".getBytes(StandardCharsets.UTF_8))), null, 5L, COERCED),
                Arguments.of(IdSource.HEADER, "x-b", BOOLEAN, List.of(header("x-b", "false".getBytes(StandardCharsets.UTF_8))), null, false, COERCED),
                Arguments.of(IdSource.HEADER, "x-long", STRING, List.of(header("x-long", "y".repeat(1025).getBytes(StandardCharsets.UTF_8))),
                        null, null, TOO_LONG),
                Arguments.of(IdSource.KEY, null, STRING, List.of(), "k-1", "k-1", null),
                // the writer stores the key's UTF-8 bytes, so a backslash key reads back as it is
                Arguments.of(IdSource.KEY, null, STRING, List.of(), "a\\x41b", "a\\x41b", null),
                Arguments.of(IdSource.KEY, null, STRING, List.of(), "trail\\", "trail\\", null),
                Arguments.of(IdSource.KEY, null, STRING, List.of(), "\u00e9", "\u00e9", null),
                // a lone surrogate has no UTF-8 form: the stored bytes hold '?', so the key text is not faithful
                Arguments.of(IdSource.KEY, null, STRING, List.of(), "a\ud800b", "a\ud800b", COERCED),
                Arguments.of(IdSource.KEY, null, DOUBLE, List.of(), "2.5", 2.5, COERCED),
                Arguments.of(IdSource.KEY, null, STRING, List.of(), null, null, null));
    }

    @ParameterizedTest(name = "{0} {1} {2}")
    @MethodSource("headerAndKey")
    void headerAndKeySources_matchTheStoredText(IdSource source, String expression, IndexedFieldType type,
                                                List<KafkaMessage.Header> headers, String key, Object value, FieldIssue issue) {
        KafkaMessage m = message("not json", key, headers);
        ParsedValue parsed = new ParsedValue(m.value());
        FieldValue fv = FieldExtractor.extract(new IndexedFieldConfig("f", source, expression, type), m, parsed);

        assertThat(fv.value()).isEqualTo(value);
        assertThat(fv.issue()).isEqualTo(issue);
        assertThat(parsed.parseCount()).isZero();
    }

    // ---------------------------------------------------------------------------------------------------------------
    // Faithful-copy parity with real DuckDB: a value that is not in `skipped` must read back, through the plan's
    // from_json schema and CAST(... AS VARCHAR), exactly as the timeline's decode expression returns it.
    // ---------------------------------------------------------------------------------------------------------------

    private static Connection conn;

    @BeforeAll
    static void open() throws SQLException {
        conn = DuckDBTestSupport.newConnection();
    }

    @AfterAll
    static void close() throws SQLException {
        conn.close();
    }

    static Stream<Arguments> parityCases() {
        List<String> scalars = List.of(
                "\"LIVE\"", "\"\"", "\"a\\u0000b\"", "\"\\\"q\\\" \\\\ \\n\\t\"", "\"\\u00e9\\ud83d\\ude00\"", "\"é😀\"",
                "\"05\"", "\"TRUE\"", "\"1.50\"", "\" 7\"",
                "10", "-0", "0", "-9223372036854775808", "9223372036854775807", "9223372036854775808",
                "12345678901234567890", "123456789012345678901234", "1.50", "1e21", "1E2", "-0.0", "0.1", "1.0E-7",
                "true", "false", "null", "{\"a\":1}", "[1,2]");
        return Stream.of(STRING, LONG, BOOLEAN)
                .flatMap(t -> scalars.stream().map(s -> Arguments.of(t, s)));
    }

    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("parityCases")
    void valueSource_nonSkippedValues_readBackAsTheDecodePathText(IndexedFieldType type, String fieldJson) throws SQLException {
        byte[] value = ("{\"f\":" + fieldJson + "}").getBytes(StandardCharsets.UTF_8);
        IndexedFieldConfig field = new IndexedFieldConfig("f", IdSource.VALUE, "$.f", type);
        FieldValue fv = FieldExtractor.extract(field, new KafkaMessage("t", 0, 0, 0, null, value, List.of()), new ParsedValue(value));

        String[] row = storedAndDecoded(field, fv, value, "$.f");
        if (!fv.skipped()) {
            assertThat(row[0]).as("stored text").isEqualTo(row[1]);
        }
    }

    static Stream<Arguments> restOfDocumentCases() {
        String deep = "[".repeat(600) + "]".repeat(600);
        String longNumber = "1".repeat(1100);
        List<String> docs = List.of(
                "{\"f\":\"x\",\"g\":NaN}", "{\"f\":\"x\",\"g\":Infinity}", "{\"f\":\"x\",\"g\":-Infinity}",
                "{\"f\":\"x\",}", "{\"f\":\"x\",\"d\":" + deep + "}", "{\"f\":\"x\",\"g\":" + longNumber + "}",
                "{\"f\":" + "1".repeat(1005) + "}", "{\"f\":\"x\",\"g\":\"\\ud800\"}", "{\"f\":\"x\",\"g\":\"\\udc00\"}",
                "{\"f\":\"x\",\"g\":\"\\ud800\\u0041\"}", "{\"f\":\"\\ud800\\u0041\"}", "{\"f\":\"x\",\"g\":\"\\\\ud800\"}",
                "{\"f\":\"\\\\ud800\"}", "{\"f\":\"x\",\"g\":\"\\ud83d\\ude00\"}", "{\"f\":\"x\"} ", "{\"f\":1,\"g\":NaN}",
                "{\"f\":true,\"g\":[1,]}");
        return Stream.of(STRING, LONG, BOOLEAN).flatMap(t -> docs.stream().map(d -> Arguments.of(t, d)));
    }

    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("restOfDocumentCases")
    void valueSource_theRestOfTheDocument_neverBreaksAFaithfulCopy(IndexedFieldType type, String doc) throws SQLException {
        byte[] value = doc.getBytes(StandardCharsets.UTF_8);
        IndexedFieldConfig field = new IndexedFieldConfig("f", IdSource.VALUE, "$.f", type);
        FieldValue fv = FieldExtractor.extract(field, new KafkaMessage("t", 0, 0, 0, null, value, List.of()), new ParsedValue(value));

        String[] row = storedAndDecoded(field, fv, value, "$.f");
        if (!fv.skipped()) {
            assertThat(row[0]).as("stored text").isEqualTo(row[1]);
        }
    }

    @Test
    void coercedFloats_underAStringField_reallyDifferFromWhatDuckDbPrints() throws SQLException {
        byte[] value = "{\"f\":1e21}".getBytes(StandardCharsets.UTF_8);
        IndexedFieldConfig field = new IndexedFieldConfig("f", IdSource.VALUE, "$.f", STRING);
        FieldValue fv = FieldExtractor.extract(field, new KafkaMessage("t", 0, 0, 0, null, value, List.of()), new ParsedValue(value));

        String[] row = storedAndDecoded(field, fv, value, "$.f");
        assertThat(fv.issue()).isEqualTo(COERCED);
        assertThat(row[0]).isNotEqualTo(row[1]);
    }

    /**
     * Every key the writer stores: it binds the key's UTF-8 bytes into the BLOB column (until the fix it bound the
     * key with setString, a VARCHAR -> BLOB cast that decoded {@code \xHH} escapes and failed the batch on non-ASCII
     * text or a dangling backslash, so backslash keys were skipped). No key is skipped any more, and every one reads
     * back through the plan's schema exactly as the read path's {@code KEY_TEXT} decodes the stored key.
     */
    @ParameterizedTest(name = "[{index}] {0}")
    @MethodSource("com.joxette.recording.CassetteBatchWriterTest#awkwardKeys")
    void keySource_everyKey_isIndexedAndReadsBackAsKeyText(String key) throws SQLException {
        IndexedFieldConfig field = new IndexedFieldConfig("f", IdSource.KEY, null, STRING);
        FieldValue fv = FieldExtractor.extract(field, new KafkaMessage("t", 0, 0, 0, key, null, List.of()), new ParsedValue(null));

        assertThat(fv.skipped()).as("skipped").isFalse();
        // Bound the way CassetteBatchWriter binds the key: its UTF-8 bytes into a BLOB column of an INSERT.
        try (var st = conn.createStatement()) {
            st.execute("CREATE OR REPLACE TEMP TABLE key_parity (k BLOB, m VARIANT)");
        }
        try (PreparedStatement ins = conn.prepareStatement("INSERT INTO key_parity VALUES (?, from_json(?, '"
                + plan(field).schema() + "')::VARIANT)")) {
            ins.setBytes(1, key == null ? null : key.getBytes(StandardCharsets.UTF_8));
            ins.setString(2, storedJson(field, fv));
            ins.executeUpdate();
        }
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT CAST(m.fields.f AS VARCHAR), " + com.joxette.timeline.StreamSql.KEY_TEXT.replace("kafka_key", "k")
                        + " FROM key_parity")) {
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getString(1)).as("stored text").isEqualTo(rs.getString(2));
                assertThat(rs.getString(2)).as("KEY_TEXT").isEqualTo(key);
            }
        }
    }

    private static TopicIndexPlan plan(IndexedFieldConfig field) {
        return TopicIndexPlan.build("t", List.of(), List.of(field));
    }

    private static String storedJson(IndexedFieldConfig field, FieldValue fv) {
        Map<String, Object> fields = new LinkedHashMap<>();
        if (fv.value() != null) fields.put(field.name(), fv.value());
        Map<String, FieldIssue> issues = fv.skipped() ? Map.of(field.name(), fv.issue()) : Map.of();
        return IndexedMetadata.of(plan(field), Map.of(), fields, issues).json();
    }

    /** [stored VARCHAR via from_json + VARIANT, the timeline's decode-path text]. */
    private static String[] storedAndDecoded(IndexedFieldConfig field, FieldValue fv, byte[] value, String path) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT CAST((from_json(?, '" + plan(field).schema()
                + "')::VARIANT).fields.f AS VARCHAR), TRY(json_extract_string(TRY(decode(?::BLOB)), ?))")) {
            ps.setString(1, storedJson(field, fv));
            ps.setBytes(2, value);
            ps.setString(3, path);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                return new String[]{rs.getString(1), rs.getString(2)};
            }
        }
    }

    static KafkaMessage.Header header(String key, byte[] value) {
        return new KafkaMessage.Header(key, value);
    }

    static KafkaMessage message(String json, String key, List<KafkaMessage.Header> headers) {
        return new KafkaMessage("t", 0, 0, 0, key, json.getBytes(StandardCharsets.UTF_8), headers);
    }
}
