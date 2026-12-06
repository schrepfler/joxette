package com.joxette.telemetry.read;

import com.joxette.api.error.ValidationException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetricSeriesQueryTest {

    static final Instant FROM = Instant.parse("2026-12-05T10:00:03Z");
    static final Instant TO = Instant.parse("2026-12-05T10:00:57Z");

    @Test
    void alignsFromDownAndToUpToTheStep() {
        MetricSeriesQuery q = MetricSeriesQuery.of("joxette.messages.written", "topic=orders", FROM, TO, 10L);

        assertThat(q.from()).isEqualTo(Instant.parse("2026-12-05T10:00:00Z"));
        assertThat(q.to()).isEqualTo(Instant.parse("2026-12-05T10:01:00Z"));
        assertThat(q.tags()).isEqualTo(Map.of("topic", "orders"));
    }

    @ParameterizedTest
    @CsvSource(nullValues = "NULL", value = {
            "NULL, step",
            "5,    step",
            "9,    step"
    })
    void rejectsAStepBelowTenSeconds(Long step, String field) {
        assertThatThrownBy(() -> MetricSeriesQuery.of("m", null, FROM, TO, step))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("'" + field + "'");
    }

    @Test
    void rejectsMoreThanTwoThousandPoints() {
        Instant from = Instant.parse("2026-12-05T00:00:00Z");
        assertThat(MetricSeriesQuery.of("m", null, from, from.plusSeconds(2000 * 10), 10L).stepSeconds()).isEqualTo(10);
        assertThatThrownBy(() -> MetricSeriesQuery.of("m", null, from, from.plusSeconds(2001 * 10), 10L))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("2001 points");
    }

    @Test
    void rejectsAnEmptyOrInvertedRange() {
        assertThatThrownBy(() -> MetricSeriesQuery.of("m", null, TO, FROM, 10L)).isInstanceOf(ValidationException.class);
        assertThatThrownBy(() -> MetricSeriesQuery.of("m", null, null, TO, 10L)).isInstanceOf(ValidationException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"topic", "topic=", "=x", "a=1,a=2", "bad key=x", "k=v=w", "k=a|b"})
    void rejectsMalformedTags(String tags) {
        assertThatThrownBy(() -> MetricSeriesQuery.parseTags(tags)).isInstanceOf(ValidationException.class);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "topic=orders,instance=host-1:42 | instance=host-1:42;topic=orders",
            "''                              | ''"
    })
    void parsesTagsSortedByKey(String raw, String expected) {
        StringBuilder sb = new StringBuilder();
        MetricSeriesQuery.parseTags(raw).forEach((k, v) -> sb.append(sb.isEmpty() ? "" : ";").append(k).append('=').append(v));
        assertThat(sb.toString()).isEqualTo(expected);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "bad name", "x'y"})
    void rejectsBadNames(String name) {
        assertThatThrownBy(() -> MetricSeriesQuery.requireName(name)).isInstanceOf(ValidationException.class);
    }

    @ParameterizedTest
    @ValueSource(longs = {86_401, Long.MAX_VALUE})
    void rejectsAStepAboveOneDay(long step) {
        assertThatThrownBy(() -> MetricSeriesQuery.of("m", null, FROM, TO, step))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("'step'");
    }

    @Test
    void acceptsAOneDayStep() {
        assertThat(MetricSeriesQuery.of("m", null, FROM, TO, 86_400L).stepSeconds()).isEqualTo(86_400);
    }

    @ParameterizedTest
    @CsvSource({
            "-1000000000-01-01T00:00:00Z, 2026-12-05T10:00:57Z",
            "2026-12-05T10:00:03Z,        +1000000000-12-31T23:59:59Z"
    })
    void rejectsRangesThatOverflowInsteadOfFailingWith500(Instant from, Instant to) {
        assertThatThrownBy(() -> MetricSeriesQuery.of("m", null, from, to, 10L))
                .isInstanceOf(ValidationException.class);
    }
}
