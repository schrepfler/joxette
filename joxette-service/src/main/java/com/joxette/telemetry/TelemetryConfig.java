package com.joxette.telemetry;

import io.opentelemetry.sdk.trace.SdkTracerProvider;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class TelemetryConfig {

    static final int MAX_TAG_SETS_PER_METER = 1000;

    @Bean
    CardinalityGuardMeterFilter cardinalityGuardMeterFilter() {
        return new CardinalityGuardMeterFilter(MAX_TAG_SETS_PER_METER);
    }

    /**
     * Boot 4.2 registers the {@link SdkTracerProvider} from an auto-configuration, which is processed
     * after user configuration, so {@code @ConditionalOnBean} here would be unreliable. An
     * {@link ObjectProvider} is resolved at instantiation time instead; when tracing is off the
     * fallback is an empty provider whose flush is a no-op.
     */
    @Bean
    TelemetryShutdownFlush telemetryShutdownFlush(ObjectProvider<SdkTracerProvider> tracerProvider) {
        return new TelemetryShutdownFlush(
                tracerProvider.getIfAvailable(() -> SdkTracerProvider.builder().build()));
    }
}
