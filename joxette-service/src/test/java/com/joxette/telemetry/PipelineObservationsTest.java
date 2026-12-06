package com.joxette.telemetry;

import io.opentelemetry.api.trace.SpanContext;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class PipelineObservationsTest {

    private static final String TRACE = "4bf92f3577b34da6a3ce929d0e0e4736";

    private static ConsumerRecord<String, byte[]> record(long offset, String traceparent) {
        RecordHeaders headers = new RecordHeaders();
        if (traceparent != null) {
            headers.add("traceparent", traceparent.getBytes(StandardCharsets.UTF_8));
        }
        return new ConsumerRecord<>("t", 0, offset, 0L, TimestampType.CREATE_TIME, -1, -1,
                "k", new byte[0], headers, Optional.empty());
    }

    @ParameterizedTest
    @CsvSource(nullValues = "NULL", value = {
            "00-" + TRACE + "-00f067aa0ba902b7-01, 1",
            "garbage,                                0",
            "NULL,                                   0"
    })
    void producerContexts_parsesValidTraceparentOnly(String header, int expected) {
        List<SpanContext> contexts = PipelineObservations.producerContexts(List.of(record(0, header)));

        assertThat(contexts).hasSize(expected);
        contexts.forEach(c -> assertThat(c.getTraceId()).isEqualTo(TRACE));
    }

    @Test
    void producerContexts_capsAtMaxLinks() {
        List<ConsumerRecord<String, byte[]>> records = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            records.add(record(i, "00-" + TRACE + "-%016x-01".formatted(i + 1)));
        }

        assertThat(PipelineObservations.producerContexts(records)).hasSize(PipelineObservations.MAX_LINKS);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "orders.events | true  | order;payment;order | entity_order,entity_payment,general_orders_events",
            "orders.events | false | order               | entity_order",
            "Audit.Log     | true  | ''                  | general_audit_log",
            "t             | false | ''                  | ''"
    })
    void tables_listsSortedDistinctLakeTables(String topic, boolean general, String entityTypes, String expected) {
        List<String> types = entityTypes.isEmpty() ? List.of() : List.of(entityTypes.split(";"));

        assertThat(PipelineObservations.tables(topic, general, types)).isEqualTo(expected);
    }
}
