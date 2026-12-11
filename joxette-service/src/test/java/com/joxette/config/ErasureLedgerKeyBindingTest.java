package com.joxette.config;

import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The erasure ledger keys bind from the environment variables the docs name: {@code JOXETTE_SECURITY_ERASURELEDGERKEY}
 * (dots to underscores, dashes dropped — a name a shell can export) and, comma-separated,
 * {@code JOXETTE_SECURITY_ERASURELEDGERPREVIOUSKEYS}. Dummy values only: no real secret.
 */
class ErasureLedgerKeyBindingTest {

    @Test
    void theKeysBindFromTheirShellExportableEnvironmentVariables() {
        MutablePropertySources sources = new MutablePropertySources();
        // Named like the real one: Boot applies the environment-variable name mapping only to "systemEnvironment".
        sources.addFirst(new SystemEnvironmentPropertySource(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME, Map.of(
                "JOXETTE_SECURITY_ERASURELEDGERKEY", "k2:current-dummy",
                "JOXETTE_SECURITY_ERASURELEDGERPREVIOUSKEYS", "k1:old-dummy,k0:older-dummy")));

        JoxetteProperties props = new Binder(ConfigurationPropertySources.from(sources))
                .bind("joxette", JoxetteProperties.class)
                .orElseGet(JoxetteProperties::new);

        assertThat(props.getSecurity().getErasureLedgerKey()).isEqualTo("k2:current-dummy");
        assertThat(props.getSecurity().getErasureLedgerPreviousKeys()).containsExactly("k1:old-dummy", "k0:older-dummy");
    }
}
