package com.joxette.telemetry;

import ch.qos.logback.classic.LoggerContext;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.instrumentation.logback.appender.v1_0.OpenTelemetryAppender;
import org.slf4j.Logger;
import org.springframework.beans.factory.annotation.Autowired;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.util.function.Consumer;

/**
 * Optional logs pipeline (spec: "Optional logs pipeline (sub-project 2)"). When
 * {@code joxette.telemetry.otlp.logs.enabled=true}, attaches an {@link OpenTelemetryAppender}
 * to the root logger (alongside the console appender) and binds it to Boot's
 * {@link OpenTelemetry}, so each record carries the trace/span id of the open
 * observation. Records from {@code io.opentelemetry.*} loggers are not exported, to
 * avoid an export-failure feedback loop.
 */
@Component
@ConditionalOnProperty(name = "joxette.telemetry.otlp.logs.enabled", havingValue = "true")
public class OtelLogAppenderInstaller {

    static final String APPENDER_NAME = "OTEL";
    private static final Logger log = LoggerFactory.getLogger(OtelLogAppenderInstaller.class);

    private final OpenTelemetry openTelemetry;
    private final Consumer<OpenTelemetry> binder;

    @Autowired
    public OtelLogAppenderInstaller(OpenTelemetry openTelemetry) {
        this(openTelemetry, OpenTelemetryAppender::install);
    }

    OtelLogAppenderInstaller(OpenTelemetry openTelemetry, Consumer<OpenTelemetry> binder) {
        this.openTelemetry = openTelemetry;
        this.binder = binder;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void install() {
        // Telemetry must never stop Joxette from running: a failure here is logged and ignored.
        try {
            LoggerContext ctx = (LoggerContext) LoggerFactory.getILoggerFactory();
            ch.qos.logback.classic.Logger root = ctx.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
            if (root.getAppender(APPENDER_NAME) == null) {
                OpenTelemetryAppender appender = new OpenTelemetryAppender();
                appender.setName(APPENDER_NAME);
                appender.setContext(ctx);
                appender.addFilter(new ch.qos.logback.core.filter.Filter<>() {
                    @Override
                    public ch.qos.logback.core.spi.FilterReply decide(ch.qos.logback.classic.spi.ILoggingEvent e) {
                        return e.getLoggerName().startsWith("io.opentelemetry")
                                ? ch.qos.logback.core.spi.FilterReply.DENY
                                : ch.qos.logback.core.spi.FilterReply.NEUTRAL;
                    }
                });
                appender.start();
                root.addAppender(appender);
            }
            binder.accept(openTelemetry);
            log.info("OTLP log export enabled");
        } catch (RuntimeException | LinkageError e) {
            log.warn("OTLP log export could not be enabled; continuing without it", e);
        }
    }
}
