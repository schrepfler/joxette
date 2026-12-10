package com.joxette.erasure;

import com.joxette.config.JoxetteProperties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.HexFormat;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Digest vectors computed independently with Python's hmac module. */
class ErasureLedgerKeysTest {

    static final String K1 = "k1:AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA=";   // bytes 1..32
    static final String K0 = "k0:ISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7PD0+P0A=";   // bytes 33..64

    static JoxetteProperties.Security security(String current, List<String> previous) {
        JoxetteProperties.Security s = new JoxetteProperties().getSecurity();
        s.setErasureLedgerKey(current);
        s.setErasureLedgerPreviousKeys(previous);
        return s;
    }

    static String hex(byte[] b) {
        return HexFormat.of().formatHex(b);
    }

    @Test
    void withoutAKeyTheDerivedKeyIsUsed_andItsDigestIsStable() {
        ErasureLedgerKeys keys = ErasureLedgerKeys.from(security("", List.of()));
        assertThat(keys.configured()).isFalse();
        assertThat(keys.current().id()).isEqualTo("derived");
        assertThat(hex(keys.digest(keys.current(), "order", "42")))
                .isEqualTo("e9a5cb67ac3c80096141369ed2a0fa3014689cf9b7f31efe0374fdee997600d5");
    }

    @Test
    void configuredKeysDigestWithTheirSecrets_currentFirstDerivedLast() {
        ErasureLedgerKeys keys = ErasureLedgerKeys.from(security(K1, List.of(K0)));
        assertThat(keys.configured()).isTrue();
        assertThat(keys.all()).extracting(ErasureLedgerKeys.Key::id).containsExactly("k1", "k0", "derived");
        assertThat(hex(keys.digest(keys.all().get(0), "order", "42")))
                .isEqualTo("cd6a634d3796c37a6d3e1cd5ebfd64ec6da7b4bf24004ca2d7ec7942e1203b4f");
        assertThat(hex(keys.digest(keys.all().get(1), "order", "42")))
                .isEqualTo("aa26674005dcc2028ead37d84bf07d80e46ad185dec5e8ce8769c7d514d0fb1d");
        assertThat(keys.keyIds()).containsExactlyInAnyOrder("k1", "k0", "derived");
    }

    @ParameterizedTest
    @ValueSource(strings = {"nocolon", "Bad:AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA=",
            "derived:AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA=", "k1:not base64!", "k1:AQID"})
    void malformedKeysFailFastWithoutTheSecretInTheMessage(String raw) {
        assertThatThrownBy(() -> ErasureLedgerKeys.from(security(raw, List.of())))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("joxette.security.erasure-ledger-key")
                .satisfies(e -> assertThat(e.getMessage()).doesNotContain("AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA="));
    }

    @ParameterizedTest
    @ValueSource(strings = {"nocolon", "Bad:AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA=", "k0:AQID"})
    void aMalformedPreviousKeyNamesThePreviousKeysProperty(String raw) {
        assertThatThrownBy(() -> ErasureLedgerKeys.from(security(K1, List.of(raw))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("joxette.security.erasure-ledger-previous-keys")
                .satisfies(e -> assertThat(e.getMessage()).doesNotContain("AQID"));
    }

    /** A key id configured twice with different secrets fails, whether both are previous keys or one is the current key. */
    @ParameterizedTest
    @CsvSource({"current-and-previous, true", "two-previous, false"})
    void theSameKeyIdWithDifferentSecretsFails(String name, boolean clashWithCurrent) {
        String otherK1 = "k1:ISIjJCUmJygpKissLS4vMDEyMzQ1Njc4OTo7PD0+P0A=";
        List<String> previous = clashWithCurrent ? List.of(otherK1) : List.of(K0, "k0:" + K1.substring(3));
        assertThatThrownBy(() -> ErasureLedgerKeys.from(security(K1, previous)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("joxette.security.erasure-ledger-previous-keys")
                .hasMessageContaining(clashWithCurrent ? "'k1'" : "'k0'")
                .satisfies(e -> assertThat(e.getMessage()).doesNotContain("AQID").doesNotContain("ISIj"));
    }

    @Test
    void aPreviousKeyRepeatingTheCurrentKeyIsOneKey() {
        ErasureLedgerKeys keys = ErasureLedgerKeys.from(security(K1, List.of(K1)));
        assertThat(keys.all()).extracting(ErasureLedgerKeys.Key::id).containsExactly("k1", "derived");
    }

    @Test
    void aKeyHandsOutACopyOfItsSecret_andComparesByContent() {
        ErasureLedgerKeys keys = ErasureLedgerKeys.from(security(K1, List.of()));
        String before = hex(keys.digest(keys.current(), "order", "42"));
        keys.current().secret()[0] ^= 1;
        assertThat(hex(keys.digest(keys.current(), "order", "42"))).isEqualTo(before);
        ErasureLedgerKeys again = ErasureLedgerKeys.from(security(K1, List.of()));
        assertThat(again.current()).isEqualTo(keys.current()).hasSameHashCodeAs(keys.current());
        assertThat(ErasureLedgerKeys.from(security("k1:" + K0.substring(3), List.of())).current())
                .isNotEqualTo(keys.current());
    }

    @Test
    void aKeyNeverPrintsItsSecret() {
        ErasureLedgerKeys keys = ErasureLedgerKeys.from(security(K1, List.of()));
        assertThat(keys.current().toString()).contains("k1").doesNotContain("AQID");
    }
}
