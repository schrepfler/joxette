package com.joxette.telemetry.read;

import com.joxette.config.JoxetteProperties;
import com.joxette.lifecycle.BackgroundTaskRegistry;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import tools.jackson.databind.ObjectMapper;

import java.time.Clock;

/** Read-side beans. Always present; with joxette.telemetry.query.enabled=false every read is a 503. */
@Configuration(proxyBeanMethods = false)
public class TelemetryReadConfig {

    @Bean(destroyMethod = "close")
    TelemetryQueryClient telemetryQueryClient(JoxetteProperties properties) {
        return new TelemetryQueryClient(TelemetryQueryClient.Settings.from(properties.getTelemetry().getQuery()));
    }

    @Bean
    TelemetryQueryService telemetryQueryService(TelemetryQueryClient client, ObjectMapper json) {
        return new TelemetryQueryService(client, new TelemetrySql(TelemetrySql.QUACK_PREFIX), json);
    }

    @Bean
    TelemetryLiveHub telemetryLiveHub(TelemetryQueryService queries, BackgroundTaskRegistry registry) {
        return new TelemetryLiveHub(queries, new VirtualThreadTickScheduler(registry), Clock.systemUTC(),
                TelemetryLiveHub.DEFAULT_TICK, TelemetryLiveHub.DEFAULT_IDLE_STOP);
    }
}
