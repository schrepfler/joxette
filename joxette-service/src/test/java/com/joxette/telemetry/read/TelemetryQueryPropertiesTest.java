package com.joxette.telemetry.read;

import com.joxette.config.JoxetteProperties;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class TelemetryQueryPropertiesTest {

    @Test
    void defaultsAreOffWithAFiveSecondTimeout() {
        JoxetteProperties.Telemetry.Query q = new JoxetteProperties().getTelemetry().getQuery();

        assertThat(q.isEnabled()).isFalse();
        assertThat(q.getEndpoint()).isEqualTo("localhost:9494");
        assertThat(q.getToken()).isEmpty();
        assertThat(q.getTimeout()).isEqualTo(Duration.ofSeconds(5));
    }

    @Test
    void bindsQueryAndOtlpProperties() {
        JoxetteProperties p = new Binder(new MapConfigurationPropertySource(Map.of(
                "joxette.telemetry.query.enabled", "true",
                "joxette.telemetry.query.endpoint", "joxette-telemetry:9494",
                "joxette.telemetry.query.token", "local-query-token-00001",
                "joxette.telemetry.query.timeout", "2s",
                "joxette.telemetry.otlp.enabled", "true",
                "joxette.telemetry.otlp.logs.enabled", "true")))
                .bind("joxette", JoxetteProperties.class).get();

        assertThat(p.getTelemetry().getQuery().isEnabled()).isTrue();
        assertThat(p.getTelemetry().getQuery().getEndpoint()).isEqualTo("joxette-telemetry:9494");
        assertThat(p.getTelemetry().getQuery().getToken()).isEqualTo("local-query-token-00001");
        assertThat(p.getTelemetry().getQuery().getTimeout()).isEqualTo(Duration.ofSeconds(2));
        assertThat(p.getTelemetry().getOtlp().isEnabled()).isTrue();
        assertThat(p.getTelemetry().getOtlp().getLogs().isEnabled()).isTrue();
        assertThat(TelemetryQueryClient.Settings.from(p.getTelemetry().getQuery()).toString())
                .doesNotContain("local-query-token-00001");
    }
}
