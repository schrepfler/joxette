package com.joxette.telemetry;

import com.joxette.cluster.InstanceRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.StandardEnvironment;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class InstanceIdResourceAttributePostProcessorTest {

    private static final String KEY = "management.opentelemetry.resource-attributes.service.instance.id";

    @Test
    void setsServiceInstanceIdToRegistryInstanceId() {
        StandardEnvironment env = new StandardEnvironment();

        new InstanceIdResourceAttributePostProcessor().postProcessEnvironment(env, new SpringApplication());

        assertThat(env.getProperty(KEY)).isEqualTo(InstanceRegistry.localInstanceId());
        assertThat(env.getProperty(KEY)).matches(".+:\\d+");
    }

    @Test
    void doesNotOverrideAnExplicitValue() {
        StandardEnvironment env = new StandardEnvironment();
        env.getPropertySources().addFirst(new MapPropertySource("explicit", Map.of(KEY, "pinned-id")));

        new InstanceIdResourceAttributePostProcessor().postProcessEnvironment(env, new SpringApplication());

        assertThat(env.getProperty(KEY)).isEqualTo("pinned-id");
    }
}
