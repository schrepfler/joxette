package com.joxette.config;

import com.joxette.management.ConfigController;
import com.joxette.management.ConfigRepository;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.sql.Connection;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JoxettePropertiesIndexTest {

    @Test
    void defaults_matchTheSpec() {
        JoxetteProperties.Index index = new JoxetteProperties().getIndex();
        assertThat(index.isEnabled()).isFalse();
        assertThat(index.isReadEnabled()).isFalse();
        assertThat(index.getConflictCheck()).isEqualTo(JoxetteProperties.Index.ConflictCheck.ALL);
        assertThat(index.getConflictSampleEvery()).isEqualTo(64);
        assertThat(index.getConflictWarnInterval()).isEqualTo(Duration.ofSeconds(60));
        assertThat(index.getMaxFieldsPerTopic()).isEqualTo(16);
        assertThat(index.getMaxMembers()).isEqualTo(32);
        assertThat(index.getPreview().getSampleCacheBytes())
                .isEqualTo(org.springframework.util.unit.DataSize.ofMegabytes(256));
    }

    @ParameterizedTest(name = "{0}={1} is rejected")
    @CsvSource({"conflictSampleEvery,0", "maxFieldsPerTopic,0", "maxFieldsPerTopic,33", "maxMembers,0"})
    void outOfRangeValues_areRejected(String property, int value) {
        JoxetteProperties.Index index = new JoxetteProperties().getIndex();
        assertThatThrownBy(() -> {
            switch (property) {
                case "conflictSampleEvery" -> index.setConflictSampleEvery(value);
                case "maxFieldsPerTopic" -> index.setMaxFieldsPerTopic(value);
                default -> index.setMaxMembers(value);
            }
        }).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("joxette.index");
    }

    @ParameterizedTest(name = "sample-cache-bytes={0} is rejected")
    @CsvSource({"0", "-1"})
    void aNonPositiveSampleCacheIsRejected(long bytes) {
        JoxetteProperties.Index.Preview preview = new JoxetteProperties().getIndex().getPreview();
        assertThatThrownBy(() -> preview.setSampleCacheBytes(org.springframework.util.unit.DataSize.ofBytes(bytes)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("joxette.index.preview.sample-cache-bytes");
    }

    @Test
    void runtimeConfig_reportsTheIndexSettings() throws Exception {
        var props = new JoxetteProperties();
        props.getIndex().setEnabled(true);
        props.getIndex().setReadEnabled(false);
        props.getIndex().setConflictCheck(JoxetteProperties.Index.ConflictCheck.SAMPLED);
        props.getIndex().setConflictSampleEvery(8);
        props.getIndex().setConflictWarnInterval(Duration.ofSeconds(5));
        props.getIndex().setMaxFieldsPerTopic(4);
        props.getIndex().setMaxMembers(10);
        try (Connection conn = DuckDBTestSupport.newConnection()) {
            var index = new ConfigController(props, new ConfigRepository(conn, props)).getRuntime().deployment().index();
            assertThat(index.enabled()).isTrue();
            assertThat(index.readEnabled()).isFalse();
            assertThat(index.conflictCheck()).isEqualTo("sampled");
            assertThat(index.conflictSampleEvery()).isEqualTo(8);
            assertThat(index.conflictWarnIntervalSeconds()).isEqualTo(5);
            assertThat(index.maxFieldsPerTopic()).isEqualTo(4);
            assertThat(index.maxMembers()).isEqualTo(10);
        }
    }
}
