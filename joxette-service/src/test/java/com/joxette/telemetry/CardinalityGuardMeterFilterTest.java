package com.joxette.telemetry;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;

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

    @Test
    void warnsOncePerMeterNameOnFirstDenial() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        registry.config().meterFilter(new CardinalityGuardMeterFilter(2));
        Logger logger = (Logger) LoggerFactory.getLogger(CardinalityGuardMeterFilter.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try {
            for (int i = 0; i < 10; i++) {
                registry.counter("joxette.capped", "topic", "t" + i).increment();
                registry.counter("joxette.capped.too", "topic", "t" + i).increment();
            }
        } finally {
            logger.detachAppender(appender);
        }

        assertThat(appender.list)
                .filteredOn(e -> e.getLevel() == Level.WARN)
                .extracting(ILoggingEvent::getFormattedMessage)
                .hasSize(2)
                .anyMatch(m -> m.contains("joxette.capped ") || m.contains("'joxette.capped'"))
                .anyMatch(m -> m.contains("joxette.capped.too"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"joxette.consumer.lag", "joxette.write.channel.depth", "joxette.sink.state"})
    void alertMetersAreExemptFromTheCapButStillStripped(String alertMeter) {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        registry.config().meterFilter(new CardinalityGuardMeterFilter(2));

        for (int i = 0; i < 10; i++) {
            Gauge.builder(alertMeter, () -> 1.0).tags("topic", "t" + i, "entity_id", "e" + i).register(registry);
        }

        assertThat(registry.find(alertMeter).gauges()).hasSize(10)
                .allSatisfy(g -> assertThat(g.getId().getTag("entity_id")).isNull());
    }
}
