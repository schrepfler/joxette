package com.joxette.replay;

import com.joxette.management.IdSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EntityIdExtractorTest {

    private EntityIdExtractor extractor;

    @BeforeEach
    void setUp() {
        extractor = new EntityIdExtractor();
    }

    // -----------------------------------------------------------------------
    // source = IdSource.KEY
    // -----------------------------------------------------------------------

    @Test
    void key_returnsMessageKey() {
        KafkaMessage msg = message("orders.events", "order-42", null);
        assertThat(extractor.extract(msg, IdSource.KEY, null)).hasValue("order-42");
    }

    @Test
    void key_emptyKeyReturnsEmpty() {
        KafkaMessage msg = message("orders.events", "", null);
        assertThat(extractor.extract(msg, IdSource.KEY, null)).isEmpty();
    }

    @Test
    void key_nullKeyReturnsEmpty() {
        KafkaMessage msg = message("orders.events", null, null);
        assertThat(extractor.extract(msg, IdSource.KEY, null)).isEmpty();
    }

    // -----------------------------------------------------------------------
    // source = IdSource.VALUE (JSONPath)
    // -----------------------------------------------------------------------

    @Test
    void value_extractsTopLevelField() {
        byte[] json = """
                {"order_id":"ORD-99","status":"pending"}
                """.getBytes(StandardCharsets.UTF_8);
        KafkaMessage msg = message("orders.events", null, json);
        assertThat(extractor.extract(msg, IdSource.VALUE, "$.order_id")).hasValue("ORD-99");
    }

    @Test
    void value_extractsNestedField() {
        byte[] json = """
                {"payment":{"order_id":"ORD-77","amount":100}}
                """.getBytes(StandardCharsets.UTF_8);
        KafkaMessage msg = message("payments.events", null, json);
        assertThat(extractor.extract(msg, IdSource.VALUE, "$.payment.order_id")).hasValue("ORD-77");
    }

    @Test
    void value_missingPathReturnsEmpty() {
        byte[] json = """
                {"status":"pending"}
                """.getBytes(StandardCharsets.UTF_8);
        KafkaMessage msg = message("orders.events", null, json);
        assertThat(extractor.extract(msg, IdSource.VALUE, "$.order_id")).isEmpty();
    }

    @Test
    void value_nullValueReturnsEmpty() {
        KafkaMessage msg = message("orders.events", null, null);
        assertThat(extractor.extract(msg, IdSource.VALUE, "$.order_id")).isEmpty();
    }

    @Test
    void value_emptyBytesReturnsEmpty() {
        KafkaMessage msg = message("orders.events", null, new byte[0]);
        assertThat(extractor.extract(msg, IdSource.VALUE, "$.order_id")).isEmpty();
    }

    @Test
    void value_invalidJsonReturnsEmpty() {
        byte[] notJson = "not-json".getBytes(StandardCharsets.UTF_8);
        KafkaMessage msg = message("orders.events", null, notJson);
        assertThat(extractor.extract(msg, IdSource.VALUE, "$.order_id")).isEmpty();
    }

    @Test
    void value_numericIdIsConvertedToString() {
        byte[] json = """
                {"order_id":12345}
                """.getBytes(StandardCharsets.UTF_8);
        KafkaMessage msg = message("orders.events", null, json);
        Optional<String> result = extractor.extract(msg, IdSource.VALUE, "$.order_id");
        assertThat(result).hasValue("12345");
    }

    // -----------------------------------------------------------------------
    // source = IdSource.HEADER
    // -----------------------------------------------------------------------

    @Test
    void header_returnsFirstMatchingHeader() {
        List<KafkaMessage.Header> headers = List.of(
                new KafkaMessage.Header("x-entity-id", "ENT-1".getBytes(StandardCharsets.UTF_8)),
                new KafkaMessage.Header("content-type", "application/json".getBytes(StandardCharsets.UTF_8))
        );
        KafkaMessage msg = messageWithHeaders("orders.events", headers);
        assertThat(extractor.extract(msg, IdSource.HEADER, "x-entity-id")).hasValue("ENT-1");
    }

    @Test
    void header_absentKeyReturnsEmpty() {
        List<KafkaMessage.Header> headers = List.of(
                new KafkaMessage.Header("content-type", "application/json".getBytes(StandardCharsets.UTF_8))
        );
        KafkaMessage msg = messageWithHeaders("orders.events", headers);
        assertThat(extractor.extract(msg, IdSource.HEADER, "x-entity-id")).isEmpty();
    }

    @Test
    void header_emptyHeaderListReturnsEmpty() {
        KafkaMessage msg = messageWithHeaders("orders.events", List.of());
        assertThat(extractor.extract(msg, IdSource.HEADER, "x-entity-id")).isEmpty();
    }

    // -----------------------------------------------------------------------
    // unknown source
    // -----------------------------------------------------------------------

    @Test
    void header_withANullValue_isAFailure_notAnException() {
        List<KafkaMessage.Header> headers = new java.util.ArrayList<>();
        headers.add(new KafkaMessage.Header("x-entity-id", null));
        headers.add(new KafkaMessage.Header("x-entity-id", "ENT-2".getBytes(StandardCharsets.UTF_8)));
        KafkaMessage msg = messageWithHeaders("orders.events", headers);

        EntityIdExtractor.Extraction result = extractor.extractDetailed(msg, IdSource.HEADER, "x-entity-id");

        assertThat(result.failed()).isTrue();
        assertThat(result.value()).isEmpty();
        assertThat(result.failureReason()).contains("x-entity-id");
        assertThat(extractor.extract(msg, IdSource.HEADER, "x-entity-id")).isEmpty();
    }

    static Stream<Arguments> headerValueCorpus() {
        return Stream.of(
                Arguments.of("ascii", "ENT-1".getBytes(StandardCharsets.UTF_8), "ENT-1"),
                Arguments.of("utf-8 multibyte", "\u00e9-\ud83d\ude00".getBytes(StandardCharsets.UTF_8), "\u00e9-\ud83d\ude00"),
                Arguments.of("invalid utf-8", new byte[]{(byte) 0xC3, (byte) 0x28}, "wyg="),
                Arguments.of("binary", new byte[]{0, 1, 2, (byte) 0xFF}, "AAEC/w=="),
                Arguments.of("empty", new byte[0], null),
                Arguments.of("blank", "  ".getBytes(StandardCharsets.UTF_8), null),
                Arguments.of("null", null, null));
    }

    /**
     * A header matcher's id is the header's stored text ({@code CassetteBatchWriter.decodeHeaderValue}: UTF-8 if valid,
     * else base64), the same text header fields, the timeline and the preview see. Valid UTF-8 is unchanged; a value
     * that is not UTF-8 used to become replacement characters ({@code new String(bytes, UTF_8)}) and is now base64.
     * A null value stays a failed extraction; an empty or blank one is no id (spec 7.9, as for keys), so a message
     * rebuilt from stored rows (a null value is stored as {@code ""}) routes as ingest did.
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("headerValueCorpus")
    void header_idIsTheStoredHeaderText(String name, byte[] value, String expected) {
        List<KafkaMessage.Header> headers = new java.util.ArrayList<>();
        headers.add(new KafkaMessage.Header("x-entity-id", value));
        KafkaMessage msg = messageWithHeaders("orders.events", headers);

        EntityIdExtractor.Extraction result = extractor.extractDetailed(msg, IdSource.HEADER, "x-entity-id", false);

        // The preview and re-route jobs rebuild headers from the stored text's UTF-8 bytes: same id as ingest.
        KafkaMessage stored = messageWithHeaders("orders.events", List.of(new KafkaMessage.Header("x-entity-id",
                com.joxette.recording.CassetteBatchWriter.decodeHeaderValue(value).getBytes(StandardCharsets.UTF_8))));
        assertThat(extractor.extract(stored, IdSource.HEADER, "x-entity-id")).isEqualTo(result.value());
        if (expected == null) {
            assertThat(result.failed()).isEqualTo(value == null);
            assertThat(result.value()).isEmpty();
            return;
        }
        assertThat(result.failed()).isFalse();
        assertThat(result.value()).hasValue(expected);
        assertThat(expected).isEqualTo(com.joxette.recording.CassetteBatchWriter.decodeHeaderValue(value));
        if (!"invalid utf-8".equals(name) && !"binary".equals(name)) {
            assertThat(expected).as("valid UTF-8 is decoded as before").isEqualTo(new String(value, StandardCharsets.UTF_8));
        }
    }

    @ParameterizedTest(name = "{0} {1} -> {2}")
    @org.junit.jupiter.params.provider.CsvSource(nullValues = "NULL", value = {
            "KEY, NULL, true", "HEADER, x-id, true", "VALUE, $.a.b, true", "VALUE, $.a[0], true",
            "VALUE, $..id, false", "VALUE, $.a[?(@.x)], false", "VALUE, $.a.length(), false", "VALUE, $.a[*], false",
            "VALUE, NULL, true"})
    void isTreeEvaluable_onlyForKeyHeaderAndSimplePaths(IdSource source, String expression, boolean expected) {
        assertThat(extractor.isTreeEvaluable(source, expression)).isEqualTo(expected);
    }

    @Test
    void unknownSourceThrows() {
        assertThatThrownBy(() -> IdSource.fromValue("payload"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    // -----------------------------------------------------------------------
    // extractDetailed — distinguishes extraction failures from "no match"
    // -----------------------------------------------------------------------

    static Stream<Arguments> detailedExtractionCases() {
        return Stream.of(
                Arguments.of(
                        // Note: a bare unquoted token like "not-json" does NOT trigger this —
                        // json-smart's lenient parser accepts it as a plain string literal, and
                        // JsonPath then throws PathNotFoundException (a normal "no match", not a
                        // failure) when the expression tries to navigate into it as an object.
                        // An unterminated/syntactically broken document is what genuinely fails
                        // to parse (InvalidJsonException). Verified against json-path 2.10.0.
                        "malformed JSON is a failure",
                        "{".getBytes(StandardCharsets.UTF_8),
                        "$.order_id",
                        true,   // expectFailed
                        false   // expectPresent
                ),
                Arguments.of(
                        "valid JSON with a missing path is NOT a failure",
                        "{\"status\":\"pending\"}".getBytes(StandardCharsets.UTF_8),
                        "$.order_id",
                        false,
                        false
                ),
                Arguments.of(
                        "valid JSON with a matching path succeeds",
                        "{\"order_id\":\"ORD-1\"}".getBytes(StandardCharsets.UTF_8),
                        "$.order_id",
                        false,
                        true
                )
        );
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("detailedExtractionCases")
    void extractDetailed_distinguishesFailureFromNoMatch(
            String description, byte[] json, String expression, boolean expectFailed, boolean expectPresent) {
        KafkaMessage msg = message("orders.events", null, json);
        EntityIdExtractor.Extraction result = extractor.extractDetailed(msg, IdSource.VALUE, expression);

        assertThat(result.failed()).isEqualTo(expectFailed);
        assertThat(result.value().isPresent()).isEqualTo(expectPresent);
        if (expectFailed) {
            assertThat(result.failureReason()).isNotBlank();
        }
    }

    // -----------------------------------------------------------------------
    // helpers
    // -----------------------------------------------------------------------

    private KafkaMessage message(String topic, String key, byte[] value) {
        return new KafkaMessage(topic, 0, 0L, System.currentTimeMillis(), key, value, List.of());
    }

    private KafkaMessage messageWithHeaders(String topic, List<KafkaMessage.Header> headers) {
        return new KafkaMessage(topic, 0, 0L, System.currentTimeMillis(), null, null, headers);
    }
}
