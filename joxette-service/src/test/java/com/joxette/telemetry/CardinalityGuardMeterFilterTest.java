package com.joxette.telemetry;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

class CardinalityGuardMeterFilterTest {

    @ParameterizedTest
    @ValueSource(strings = {"entity_id", "offset", "kafka_offset", "key"})
    void stripsForbiddenTagKeys(String forbidden) {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        registry.config().meterFilter(new CardinalityGuardMeterFilter(1000));

        Counter c = registry.counter("joxette.test", "topic", "t", forbidden, "v1");

        assertThat(c.getId().getTag(forbidden)).isNull();
        assertThat(c.getId().getTag("topic")).isEqualTo("t");
    }

    @Test
    void deniesTagSetsBeyondCapPerMeterName() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        registry.config().meterFilter(new CardinalityGuardMeterFilter(3));

        for (int i = 0; i < 10; i++) {
            registry.counter("joxette.capped", "topic", "t" + i).increment();
        }
        registry.counter("joxette.other", "topic", "x").increment();

        assertThat(registry.find("joxette.capped").counters()).hasSize(3);
        assertThat(registry.find("joxette.other").counters()).hasSize(1);
    }

    @Test
    void reRegisteringAnExistingTagSetIsNotCountedTwice() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        registry.config().meterFilter(new CardinalityGuardMeterFilter(1));

        registry.counter("joxette.same", "topic", "a").increment();
        registry.counter("joxette.same", "topic", "a").increment();

        assertThat(registry.find("joxette.same").counter().count()).isEqualTo(2.0);
    }
}
