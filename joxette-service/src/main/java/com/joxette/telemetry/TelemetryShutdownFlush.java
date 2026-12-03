package com.joxette.telemetry;

import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * Flushes buffered spans at the very end of shutdown, so the last batch, write and maintenance
 * spans produced while recorders, the write channel and Pekko stop still export.
 *
 * <p>Called as the final step of {@code PekkoConfig.shutdown()} (its {@code @PreDestroy}), which
 * runs in the destroy phase after every SmartLifecycle bean has stopped — a lifecycle phase would
 * fire too early. {@code PekkoConfig} injects this bean non-lazily, and {@link TelemetryConfig}
 * resolves the {@link SdkTracerProvider} as a dependency of this bean, so Spring destroys
 * {@code PekkoConfig} first, then this bean, then the tracer provider: the provider is still open
 * when {@link #flush()} runs.
 *
 * <p>{@link #flush()} is bounded by a timeout and never throws; failures are logged at WARN.
 */
public class TelemetryShutdownFlush {

    private static final Logger log = LoggerFactory.getLogger(TelemetryShutdownFlush.class);
    static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(5);

    private final SdkTracerProvider tracerProvider;
    private final Duration timeout;

    public TelemetryShutdownFlush(SdkTracerProvider tracerProvider) {
        this(tracerProvider, DEFAULT_TIMEOUT);
    }

    TelemetryShutdownFlush(SdkTracerProvider tracerProvider, Duration timeout) {
        this.tracerProvider = tracerProvider;
        this.timeout = timeout;
    }

    /** Exports buffered spans, waiting at most the configured timeout. Never throws. */
    public void flush() {
        try {
            CompletableResultCode result = tracerProvider.forceFlush()
                    .join(timeout.toMillis(), TimeUnit.MILLISECONDS);
            if (!result.isDone()) {
                log.warn("Span flush on shutdown timed out after {} ms; buffered spans may be lost",
                        timeout.toMillis());
            } else if (!result.isSuccess()) {
                log.warn("Span flush on shutdown failed; buffered spans may be lost");
            }
        } catch (RuntimeException e) {
            log.warn("Span flush on shutdown threw; buffered spans may be lost: {}", e.toString());
        }
    }
}
