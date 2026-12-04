package com.joxette.telemetry;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.core.spi.FilterReply;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class RateLimitedLoggerTurboFilterTest {

    private final AtomicReference<Instant> now = new AtomicReference<>(Instant.parse("2026-12-04T00:00:00Z"));
    private final Clock clock = new Clock() {
        @Override public ZoneOffset getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(java.time.ZoneId zone) { return this; }
        @Override public Instant instant() { return now.get(); }
    };
    private final LoggerContext ctx = new LoggerContext();
    private final RateLimitedLoggerTurboFilter filter = new RateLimitedLoggerTurboFilter(clock);

    private FilterReply decide(String logger, Level level) {
        Logger l = ctx.getLogger(logger);
        return filter.decide(null, l, level, "msg", null, null);
    }

    @Test
    void oneWarnPerLoggerPerMinute() {
        filter.start();
        String exporter = "io.opentelemetry.exporter.internal.http.HttpExporter";
        assertThat(decide(exporter, Level.ERROR)).isEqualTo(FilterReply.NEUTRAL);
        assertThat(decide(exporter, Level.ERROR)).isEqualTo(FilterReply.DENY);
        assertThat(decide("io.opentelemetry.exporter.other.Thing", Level.WARN)).isEqualTo(FilterReply.NEUTRAL);
        now.set(now.get().plus(Duration.ofSeconds(61)));
        assertThat(decide(exporter, Level.ERROR)).isEqualTo(FilterReply.NEUTRAL);
    }

    @ParameterizedTest
    @CsvSource({
            "io.opentelemetry.exporter.internal.http.HttpExporter, INFO,  DENY",
            "com.joxette.recording.TopicRecorder,                  ERROR, NEUTRAL",
            "com.joxette.recording.TopicRecorder,                  INFO,  NEUTRAL",
    })
    void onlyExporterLoggersAreAffected(String logger, String level, FilterReply expected) {
        filter.start();
        assertThat(decide(logger, Level.toLevel(level))).isEqualTo(expected);
        assertThat(decide(logger, Level.toLevel(level))).isEqualTo(expected);
    }
}
