package com.joxette.telemetry;

import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class TelemetryConfig {

    static final int MAX_TAG_SETS_PER_METER = 1000;

    @Bean
    CardinalityGuardMeterFilter cardinalityGuardMeterFilter() {
        return new CardinalityGuardMeterFilter(MAX_TAG_SETS_PER_METER);
    }

    /** Boot applies every {@code ObservationFilter} bean to the registry: the erased id of a GDPR delete stays out of spans. */
    @Bean
    ErasedEntityIdObservationFilter erasedEntityIdObservationFilter() {
        return new ErasedEntityIdObservationFilter();
    }

    static final String SHUTDOWN_FLUSH_BEAN = "telemetryShutdownFlush";

    /**
     * Boot 4.2 registers the {@link SdkTracerProvider} from an auto-configuration, which is processed
     * after user configuration, so {@code @ConditionalOnBean} here would be unreliable. An
     * {@link ObjectProvider} is resolved at instantiation time instead; when tracing is off the
     * fallback is an empty provider whose flush is a no-op.
     *
     * <p>Resolving through an {@link ObjectProvider} does not record a bean dependency, so it is
     * registered explicitly: Spring must destroy this bean (and {@code PekkoConfig}, which calls
     * {@link TelemetryShutdownFlush#flush()} from its {@code @PreDestroy}) before it closes the
     * tracer provider or the {@link OpenTelemetrySdk} that owns it.
     */
    @Bean(SHUTDOWN_FLUSH_BEAN)
    TelemetryShutdownFlush telemetryShutdownFlush(ObjectProvider<SdkTracerProvider> tracerProvider,
                                                  ConfigurableListableBeanFactory beanFactory) {
        SdkTracerProvider provider = tracerProvider.getIfAvailable();
        if (provider == null) {
            return new TelemetryShutdownFlush(SdkTracerProvider.builder().build());
        }
        // OpenTelemetrySdk is Closeable and its close() shuts the tracer provider down directly,
        // so it must also be destroyed after this bean, not just the provider itself.
        for (Class<?> type : new Class<?>[] {SdkTracerProvider.class, OpenTelemetrySdk.class}) {
            for (String name : beanFactory.getBeanNamesForType(type, false, false)) {
                beanFactory.registerDependentBean(name, SHUTDOWN_FLUSH_BEAN);
            }
        }
        return new TelemetryShutdownFlush(provider);
    }
}
