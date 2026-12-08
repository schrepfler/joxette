package com.joxette.config;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.env.SystemEnvironmentPropertySource;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code joxette.roles} binds from {@code JOXETTE_ROLES} (comma-separated, as the Helm chart sets
 * it); unset, empty and {@code all} all mean every role, so local runs and docker compose behave
 * as before.
 */
class NodeRolesBindingTest {

    private static final Set<String> ALL = Set.of("recorder", "entity-router", "replay", "compaction");

    static Stream<Arguments> roles() {
        return Stream.of(
                Arguments.of(null, ALL),
                Arguments.of("", ALL),
                Arguments.of("all", ALL),
                Arguments.of("ALL", ALL),
                Arguments.of("compaction", Set.of("compaction")),
                Arguments.of("recorder,entity-router", Set.of("recorder", "entity-router")),
                Arguments.of(" Replay , compaction ", Set.of("replay", "compaction")),
                Arguments.of("recorder,all", ALL));
    }

    @ParameterizedTest(name = "JOXETTE_ROLES={0}")
    @MethodSource("roles")
    void bindsFromEnvironmentVariable(String envValue, Set<String> expected) {
        Map<String, Object> env = new HashMap<>();
        if (envValue != null) env.put("JOXETTE_ROLES", envValue);
        MutablePropertySources sources = new MutablePropertySources();
        sources.addFirst(new SystemEnvironmentPropertySource("env", env));

        JoxetteProperties props = new Binder(ConfigurationPropertySources.from(sources))
                .bind("joxette", JoxetteProperties.class)
                .orElseGet(JoxetteProperties::new);

        assertThat(props.effectiveRoles()).containsExactlyInAnyOrderElementsOf(expected);
        assertThat(props.hasRole(NodeRoles.COMPACTION)).isEqualTo(expected.contains("compaction"));
    }

    @ParameterizedTest(name = "joxette.roles={0}")
    @MethodSource("roles")
    void bindsFromYamlStyleProperty(String value, Set<String> expected) {
        Map<String, Object> map = new HashMap<>();
        if (value != null) map.put("joxette.roles", value);
        MutablePropertySources sources = new MutablePropertySources();
        sources.addFirst(new MapPropertySource("yaml", map));

        JoxetteProperties props = new Binder(ConfigurationPropertySources.from(sources))
                .bind("joxette", JoxetteProperties.class)
                .orElseGet(JoxetteProperties::new);

        assertThat(props.effectiveRoles()).containsExactlyInAnyOrderElementsOf(expected);
    }
}
