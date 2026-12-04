package com.joxette.telemetry;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.turbo.TurboFilter;
import ch.qos.logback.core.spi.FilterReply;
import org.slf4j.Marker;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Limits the OTel SDK exporters' own failure logging to one WARN+ line per logger per
 * interval, so a down Collector does not flood the console every export cycle.
 * Below-WARN exporter chatter is dropped. All other loggers are untouched.
 */
public class RateLimitedLoggerTurboFilter extends TurboFilter {

    private final Clock clock;
    private final ConcurrentMap<String, Instant> lastLogged = new ConcurrentHashMap<>();
    private String loggerPrefix = "io.opentelemetry.exporter";
    private Duration interval = Duration.ofMinutes(1);

    public RateLimitedLoggerTurboFilter() {
        this(Clock.systemUTC());
    }

    RateLimitedLoggerTurboFilter(Clock clock) {
        this.clock = clock;
    }

    public void setLoggerPrefix(String loggerPrefix) { this.loggerPrefix = loggerPrefix; }

    public void setInterval(String iso8601) { this.interval = Duration.parse(iso8601); }

    @Override
    public FilterReply decide(Marker marker, Logger logger, Level level, String format, Object[] params, Throwable t) {
        if (logger == null || !logger.getName().startsWith(loggerPrefix)) return FilterReply.NEUTRAL;
        if (!level.isGreaterOrEqual(Level.WARN)) return FilterReply.DENY;
        Instant now = clock.instant();
        boolean[] allowed = {false};
        lastLogged.compute(logger.getName(), (k, prev) -> {
            if (prev == null || !now.isBefore(prev.plus(interval))) {
                allowed[0] = true;
                return now;
            }
            return prev;
        });
        return allowed[0] ? FilterReply.NEUTRAL : FilterReply.DENY;
    }
}
