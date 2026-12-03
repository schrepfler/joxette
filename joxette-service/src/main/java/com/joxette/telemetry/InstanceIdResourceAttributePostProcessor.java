package com.joxette.telemetry;

import com.joxette.cluster.InstanceRegistry;
import org.springframework.boot.EnvironmentPostProcessor;
import org.springframework.boot.SpringApplication;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.MapPropertySource;

import java.util.Map;

/**
 * Sets the OTel {@code service.instance.id} resource attribute to the same
 * {@code hostname:pid} id {@link InstanceRegistry} writes to {@code joxette_instances},
 * so telemetry joins to cluster state. Added last, so any explicit value wins.
 * Applies to both traces and Micrometer's OTLP registry, which read the property.
 */
public class InstanceIdResourceAttributePostProcessor implements EnvironmentPostProcessor {

    static final String KEY = "management.opentelemetry.resource-attributes.service.instance.id";

    @Override
    public void postProcessEnvironment(ConfigurableEnvironment environment, SpringApplication application) {
        if (environment.containsProperty(KEY)) {
            return;
        }
        environment.getPropertySources().addLast(new MapPropertySource(
                "joxetteInstanceIdResourceAttribute", Map.of(KEY, InstanceRegistry.localInstanceId())));
    }
}
