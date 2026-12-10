package com.joxette.management;

import com.joxette.config.JoxetteProperties;
import com.joxette.erasure.ErasureLedger;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.sql.Connection;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class HealthControllerErasureLedgerTest {

    static final String K1 = "k1:AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA=";
    static final String K0 = "k0:ISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7PD0+P0A=";

    @Test
    void healthNamesKeyIdsAndUnknownKeyIds_neverSecrets() throws Exception {
        try (Connection conn = DuckDBTestSupport.newConnection()) {
            JoxetteProperties old = new JoxetteProperties();
            old.getSecurity().setErasureLedgerKey(K0);
            new ErasureLedger(conn, old).recordErasure("order", "1");
            JoxetteProperties props = new JoxetteProperties();
            props.getSecurity().setErasureLedgerKey(K1);
            ErasureLedger ledger = new ErasureLedger(conn, props);
            ledger.initialize();

            HealthController.ErasureLedgerHealth h = HealthController.erasureLedgerHealth(ledger);

            assertThat(h.keyConfigured()).isTrue();
            assertThat(h.currentKeyId()).isEqualTo("k1");
            assertThat(h.keyIds()).containsExactly("k1", "derived");
            assertThat(h.unknownKeyIds()).isEqualTo(List.of("k0"));
            String json = JsonMapper.builder().build().writeValueAsString(h);
            assertThat(json).doesNotContain("AQID").doesNotContain("ISIj");

            String runtime = JsonMapper.builder().build().writeValueAsString(
                    new ConfigController(props, new ConfigRepository(conn, props)).getRuntime());
            assertThat(runtime).doesNotContain("AQID").doesNotContain("erasure");
        }
    }

    @Test
    void withoutALedgerHealthOmitsIt() {
        assertThat(HealthController.erasureLedgerHealth(null)).isNull();
    }
}
