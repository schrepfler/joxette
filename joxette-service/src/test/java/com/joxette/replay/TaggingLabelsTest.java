package com.joxette.replay;

import com.joxette.config.JoxetteProperties;
import com.joxette.index.ParsedValue;
import com.joxette.management.ConfigRepository;
import com.joxette.management.IdSource;
import com.joxette.management.LabelFrom;
import com.joxette.management.TopicMatcherConfig;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.support.DuckDBTestSupport;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class TaggingLabelsTest {

    static final EntityIdExtractor EXTRACTOR = new EntityIdExtractor();

    static KafkaMessage msg(String value, KafkaMessage.Header... headers) {
        return new KafkaMessage("feed", 0, 0, 0, "k", value == null ? null : value.getBytes(StandardCharsets.UTF_8), List.of(headers));
    }

    static TaggingLabels.Result label(KafkaMessage m, TopicMatcherConfig... rules) {
        return TaggingLabels.label(EXTRACTOR, m, new ParsedValue(m.value()), List.of(rules), false);
    }

    static final TopicMatcherConfig FIRST_KEY = new TopicMatcherConfig("feed", 1, 0, null, LabelFrom.FIRST_KEY, IdSource.VALUE, null);
    static final TopicMatcherConfig FALLBACK = new TopicMatcherConfig("feed", 2, 1, "fallback", LabelFrom.LITERAL, IdSource.KEY, null);

    @ParameterizedTest(name = "{0} -> {1}")
    @CsvSource(delimiter = '|', nullValues = "NULL", value = {
            "{\"marketSet\":{\"a\":1},\"x\":2}|marketSet",
            "{\"b\":1,\"a\":2}|b",
            "{}|fallback",
            "[1,2]|fallback",
            "42|fallback",
            "not json|fallback",
            "{\"a\":{\"x\":1,\"x\":2}}|fallback",
            "{\"bad key\":1}|fallback",
            "NULL|fallback"})
    void firstKeyLabelsByTheFirstObjectKeyInDocumentOrder(String value, String expected) {
        assertThat(label(msg(value), FIRST_KEY, FALLBACK).label()).isEqualTo(expected);
    }

    @ParameterizedTest(name = "{0} -> {1}")
    @CsvSource(delimiter = '|', nullValues = "NULL", value = {
            "MarketSet|MarketSet",
            "com.example:Fixture/v2|com.example:Fixture/v2",
            "has space|fallback",
            "''|fallback"})
    void valueLabelsMustBeShortAndPlain(String header, String expected) {
        TopicMatcherConfig fromHeader = new TopicMatcherConfig("feed", 3, 0, null, LabelFrom.VALUE, IdSource.HEADER, "__TypeId__");
        KafkaMessage m = msg("{}", new KafkaMessage.Header("__TypeId__", header.getBytes(StandardCharsets.UTF_8)));
        assertThat(label(m, fromHeader, FALLBACK).label()).isEqualTo(expected);
    }

    @Test
    void aValueLabelLongerThan128CharactersFallsThrough() {
        TopicMatcherConfig fromValue = new TopicMatcherConfig("feed", 3, 0, null, LabelFrom.VALUE, IdSource.VALUE, "$.t");
        assertThat(label(msg("{\"t\":\"" + "a".repeat(129) + "\"}"), fromValue, FALLBACK).ordinal()).isEqualTo(1);
    }

    @Test
    void literalRulesKeepTheirMeaning_andNoMatchIsNull() {
        TopicMatcherConfig literal = new TopicMatcherConfig("feed", 4, 0, "order", LabelFrom.LITERAL, IdSource.VALUE, "$.orderId");
        assertThat(label(msg("{\"orderId\":\"1\"}"), literal).label()).isEqualTo("order");
        assertThat(label(msg("{}"), literal)).isNull();
    }

    @Test
    void theRouterLabelsGeneralRowsWithTheNewRules() throws Exception {
        try (Connection conn = DuckDBTestSupport.newConnection()) {
            ConfigRepository config = new ConfigRepository(conn, new JoxetteProperties());
            config.upsertTopic("feed", "general", false);
            config.replaceTaggingRules("feed", List.of(FIRST_KEY.withId(null)), null);
            MessageRouter router = new MessageRouter(config, EXTRACTOR, new JoxetteMetrics(new SimpleMeterRegistry()));
            router.reload();
            assertThat(router.route(msg("{\"resultSet\":{}}")).generalRoute().messageType()).isEqualTo("resultSet");
        }
    }
}
