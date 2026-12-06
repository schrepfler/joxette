package com.joxette.telemetry.read;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class TelemetryQueryClientAttachTest {

    // Every IT attaches to localhost, where Quack never uses TLS; a real deployment attaches to a
    // service name, where it does unless told otherwise. Guard the option explicitly.
    @ParameterizedTest
    @ValueSource(strings = {"localhost:9494", "joxette-telemetry:9494", "10.0.0.7:9494"})
    void attachDisablesTlsForEveryHost(String endpoint) {
        var settings = new TelemetryQueryClient.Settings(true, endpoint, "local-query-token-00001", Duration.ofSeconds(5));

        assertThat(TelemetryQueryClient.attachStatement(settings))
                .isEqualTo("ATTACH 'quack:" + endpoint + "' AS tel (TOKEN 'local-query-token-00001', DISABLE_SSL true)");
    }
}
