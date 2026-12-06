package com.joxette.telemetry.read;

import com.joxette.api.error.ValidationException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SeriesStreamRequestTest {

    @ParameterizedTest
    @CsvSource(delimiter = ';', value = {
            "joxette.messages.written|topic=orders|10 ; joxette.messages.written ; topic=orders                    ; 10",
            "joxette.consumer.lag||30                 ; joxette.consumer.lag     ; ''                              ; 30",
            "joxette.write|instance=host-1:42,topic=orders|60 ; joxette.write  ; instance=host-1:42,topic=orders ; 60"
    })
    void parsesNameTagsAndStep(String raw, String name, String tags, long step) {
        LiveKey.Series key = SeriesStreamRequest.parseKey(raw);

        assertThat(key).isEqualTo(new LiveKey.Series(name, MetricSeriesQuery.parseTags(tags), step));
        assertThat(SeriesStreamRequest.parseKey(SeriesStreamRequest.encode(key))).isEqualTo(key);
    }

    @ParameterizedTest
    @CsvSource(delimiter = ';', value = {
            "joxette.consumer.lag||10|sum ; SUM ; joxette.consumer.lag||10|sum",
            "joxette.consumer.lag||10|avg ; AVG ; joxette.consumer.lag||10",
            "joxette.write|topic=orders|30|max ; MAX ; joxette.write|topic=orders|30|max",
            "joxette.consumer.lag||10 ; AVG ; joxette.consumer.lag||10"
    })
    void parsesAnOptionalAggAsTheFourthPart(String raw, MetricSeriesQuery.SeriesAgg agg, String canonical) {
        LiveKey.Series key = SeriesStreamRequest.parseKey(raw);

        assertThat(key.agg()).isEqualTo(agg);
        assertThat(SeriesStreamRequest.encode(key)).isEqualTo(canonical);
        assertThat(SeriesStreamRequest.parseKey(canonical)).isEqualTo(key);
    }

    @Test
    void differentAggsAreDifferentKeys() {
        assertThat(SeriesStreamRequest.parseKey("m||10|sum")).isNotEqualTo(SeriesStreamRequest.parseKey("m||10"));
        assertThat(SeriesStreamRequest.parseKey("m||10|sum").label()).contains("sum");
    }

    @ParameterizedTest
    @ValueSource(strings = {"m||10|median", "m||10|", "m||10|sum|x"})
    void rejectsAnInvalidAggOrTooManyParts(String raw) {
        assertThatThrownBy(() -> SeriesStreamRequest.parseKey(raw))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("series");
    }

    @ParameterizedTest
    @ValueSource(strings = {"joxette.x|10", "joxette.x||5", "joxette.x||ten", "bad name||10", "joxette.x|topic|10",
            "a|b|c|d|e", "joxette.x|k=a|b|10", ""})
    void rejectsMalformedKeys(String raw) {
        assertThatThrownBy(() -> SeriesStreamRequest.parseKey(raw))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("'series'");
    }

    @Test
    void keepsEachDistinctValueOnceInRequestOrder() {
        assertThat(SeriesStreamRequest.parse(new String[] {"b||10", "a||10", "b||10"}).keySet())
                .containsExactly("b||10", "a||10");
    }

    @Test
    void requiresBetweenOneAndThirtyTwoSeries() {
        String[] max = IntStream.range(0, 32).mapToObj(i -> "m" + i + "||10").toArray(String[]::new);
        String[] tooMany = IntStream.range(0, 33).mapToObj(i -> "m" + i + "||10").toArray(String[]::new);

        assertThat(SeriesStreamRequest.parse(max)).hasSize(32);
        assertThatThrownBy(() -> SeriesStreamRequest.parse(tooMany)).isInstanceOf(ValidationException.class).hasMessageContaining("32");
        assertThatThrownBy(() -> SeriesStreamRequest.parse(null)).isInstanceOf(ValidationException.class);
        assertThatThrownBy(() -> SeriesStreamRequest.parse(new String[0])).isInstanceOf(ValidationException.class);
    }
}
