package com.joxette.management;

import com.joxette.config.JoxetteProperties;
import com.joxette.db.SchemaManager;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class HealthControllerIndexTest {

    @ParameterizedTest(name = "enabled={0} supported={1} shredding={2}")
    @CsvSource({"true, true, true", "false, true, false", "false, false, false"})
    void indexHealth_reportsTheSettingAndTheProbe(boolean enabled, boolean supported, boolean shredding) {
        JoxetteProperties props = new JoxetteProperties();
        props.getIndex().setEnabled(enabled);
        SchemaManager schema = mock(SchemaManager.class);
        when(schema.isVariantSupported()).thenReturn(supported);
        when(schema.isVariantShredding()).thenReturn(shredding);

        assertThat(HealthController.indexHealth(props, schema))
                .isEqualTo(new HealthController.IndexHealth(enabled, supported, shredding));
        assertThat(HealthController.indexHealth(props, null))
                .isEqualTo(new HealthController.IndexHealth(enabled, false, false));
    }
}
