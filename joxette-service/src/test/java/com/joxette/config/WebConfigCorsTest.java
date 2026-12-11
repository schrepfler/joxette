package com.joxette.config;

import org.junit.jupiter.api.Test;
import org.springframework.web.cors.CorsConfiguration;
import org.springframework.web.servlet.config.annotation.CorsRegistry;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class WebConfigCorsTest {

    static class Probe extends CorsRegistry {
        Map<String, CorsConfiguration> configs() {
            return getCorsConfigurations();
        }
    }

    @Test
    void patchIsAllowedAndTheETagIsExposed() {
        Probe registry = new Probe();
        new WebConfig(List.of("http://localhost:5173"), java.time.Duration.ZERO).addCorsMappings(registry);
        CorsConfiguration c = registry.configs().get("/**");
        assertThat(c.getAllowedMethods()).contains("PATCH", "PUT", "DELETE");
        assertThat(c.getExposedHeaders()).contains("ETag");
    }
}
