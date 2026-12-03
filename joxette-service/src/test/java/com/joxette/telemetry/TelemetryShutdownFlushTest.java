package com.joxette.telemetry;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.opentelemetry.context.Context;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.ReadWriteSpan;
import io.opentelemetry.sdk.trace.ReadableSpan;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.SpanProcessor;
import io.opentelemetry.sdk.trace.export.BatchSpanProcessor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.slf4j.LoggerFactory;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

class TelemetryShutdownFlushTest {

    @Test
    void flush_exportsBufferedSpans() {
        InMemorySpanExporter exporter = InMemorySpanExporter.create();
        SdkTracerProvider provider = SdkTracerProvider.builder()
                .addSpanProcessor(BatchSpanProcessor.builder(exporter).setScheduleDelay(Duration.ofHours(1)).build())
                .build();
        provider.get("test").spanBuilder("joxette.compaction").startSpan().end();
        assertThat(exporter.getFinishedSpanItems()).isEmpty();

        new TelemetryShutdownFlush(provider).flush();

        assertThat(exporter.getFinishedSpanItems()).extracting(s -> s.getName()).containsExactly("joxette.compaction");
    }

    static Stream<Arguments> unsuccessfulFlushes() {
        return Stream.of(
                Arguments.of("never completes", (Supplier<CompletableResultCode>) CompletableResultCode::new),
                Arguments.of("fails", (Supplier<CompletableResultCode>) CompletableResultCode::ofFailure),
                Arguments.of("throws", (Supplier<CompletableResultCode>) () -> {
                    throw new IllegalStateException("boom");
                }));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("unsuccessfulFlushes")
    void flush_neverThrowsAndWarnsWhenUnsuccessful(String label, Supplier<CompletableResultCode> result) {
        SdkTracerProvider provider = SdkTracerProvider.builder()
                .addSpanProcessor(new FlushOnlyProcessor(result))
                .build();
        Logger logger = (Logger) LoggerFactory.getLogger(TelemetryShutdownFlush.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try {
            long start = System.nanoTime();
            assertThatCode(() -> new TelemetryShutdownFlush(provider, Duration.ofMillis(100)).flush())
                    .doesNotThrowAnyException();
            assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(5));
            assertThat(appender.list).anyMatch(e -> e.getLevel() == Level.WARN);
        } finally {
            logger.detachAppender(appender);
        }
    }

    @Test
    void flushBeanDependsOnTracerProvider_soTheProviderOutlivesTheFlush() {
        new ApplicationContextRunner()
                .withUserConfiguration(TracerProviderConfig.class, TelemetryConfig.class)
                .run(ctx -> assertThat(ctx.getBeanFactory().getDependentBeans("sdkTracerProvider"))
                        .contains("telemetryShutdownFlush"));
    }

    @Test
    void flushBeanDependsOnOpenTelemetrySdk_whoseCloseShutsTheProviderDown() {
        new ApplicationContextRunner()
                .withUserConfiguration(TracerProviderConfig.class, TelemetryConfig.class)
                .run(ctx -> assertThat(ctx.getBeanFactory().getDependentBeans("openTelemetrySdk"))
                        .contains("telemetryShutdownFlush"));
    }

    @Test
    void flushBeanStartsWithoutATracerProvider() {
        new ApplicationContextRunner()
                .withUserConfiguration(TelemetryConfig.class)
                .run(ctx -> assertThatCode(() -> ctx.getBean(TelemetryShutdownFlush.class).flush())
                        .doesNotThrowAnyException());
    }

    @Configuration(proxyBeanMethods = false)
    static class TracerProviderConfig {
        @Bean
        SdkTracerProvider sdkTracerProvider() {
            return SdkTracerProvider.builder().build();
        }

        @Bean
        OpenTelemetrySdk openTelemetrySdk(SdkTracerProvider sdkTracerProvider) {
            return OpenTelemetrySdk.builder().setTracerProvider(sdkTracerProvider).build();
        }
    }

    private record FlushOnlyProcessor(Supplier<CompletableResultCode> result) implements SpanProcessor {
        @Override public void onStart(Context parentContext, ReadWriteSpan span) { }
        @Override public boolean isStartRequired() { return false; }
        @Override public void onEnd(ReadableSpan span) { }
        @Override public boolean isEndRequired() { return false; }
        @Override public CompletableResultCode forceFlush() { return result.get(); }
    }
}
