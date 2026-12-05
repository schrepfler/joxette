package com.joxette.telemetry;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Scope;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.logs.SdkLoggerProvider;
import io.opentelemetry.sdk.logs.export.SimpleLogRecordProcessor;
import io.opentelemetry.sdk.testing.exporter.InMemoryLogRecordExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import ch.qos.logback.classic.LoggerContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.context.PropertyPlaceholderAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.awaitility.Awaitility.await;

class OtelLogAppenderInstallerTest {

    private final InMemoryLogRecordExporter logs = InMemoryLogRecordExporter.create();

    @AfterEach
    void detachAppender() {
        // The installer attaches to the JVM-global root logger; don't leak it into other tests.
        LoggerContext ctx = (LoggerContext) LoggerFactory.getILoggerFactory();
        ctx.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME).detachAppender(OtelLogAppenderInstaller.APPENDER_NAME);
        io.opentelemetry.instrumentation.logback.appender.v1_0.OpenTelemetryAppender.install(OpenTelemetry.noop());
    }

    @Configuration
    static class Otel {
        final InMemoryLogRecordExporter exporter;
        Otel(InMemoryLogRecordExporter exporter) { this.exporter = exporter; }
        @Bean OpenTelemetry openTelemetry() {
            return OpenTelemetrySdk.builder()
                    .setTracerProvider(SdkTracerProvider.builder().build())
                    .setLoggerProvider(SdkLoggerProvider.builder()
                            .addLogRecordProcessor(SimpleLogRecordProcessor.create(exporter)).build())
                    .build();
        }
    }

    private ApplicationContextRunner runner() {
        return new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(PropertyPlaceholderAutoConfiguration.class))
                .withBean(InMemoryLogRecordExporter.class, () -> logs)
                .withUserConfiguration(Otel.class, OtelLogAppenderInstaller.class);
    }

    @Test
    void disabledByDefault() {
        runner().run(ctx -> assertThat(ctx).doesNotHaveBean(OtelLogAppenderInstaller.class));
    }

    @Test
    void whenEnabledLogsCarryTheCurrentTraceId() {
        runner().withPropertyValues("joxette.telemetry.otlp.logs.enabled=true").run(ctx -> {
            ctx.getBean(OtelLogAppenderInstaller.class).install();
            OpenTelemetry otel = ctx.getBean(OpenTelemetry.class);
            Span span = otel.getTracer("t").spanBuilder("joxette.write").startSpan();
            try (Scope ignored = span.makeCurrent()) {
                LoggerFactory.getLogger("com.joxette.it").warn("inside-span");
            } finally {
                span.end();
            }
            await().untilAsserted(() -> assertThat(logs.getFinishedLogRecordItems())
                    .filteredOn(r -> "inside-span".equals(r.getBodyValue().asString()))
                    .singleElement()
                    .extracting(r -> r.getSpanContext().getTraceId())
                    .isEqualTo(span.getSpanContext().getTraceId()));
        });
    }

    @Test
    void failingInstallDoesNotPropagate() {
        assertThatCode(() -> new OtelLogAppenderInstaller(OpenTelemetry.noop(), otel -> { throw new IllegalStateException("boom"); }).install()).doesNotThrowAnyException();
    }
}
