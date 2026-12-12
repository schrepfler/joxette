package com.joxette.management;

import com.joxette.config.JoxetteProperties;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.Test;

import java.sql.Connection;

import static org.assertj.core.api.Assertions.assertThat;

class ConfigControllerRuntimeTest {

    @Test
    void runtime_reportsTheLiveInliningSettings() throws Exception {
        var props = new JoxetteProperties();
        props.getCompaction().getThreshold().setInlinedFlushRows(12_345);
        props.getCompaction().getEntity().setMaxFiles(777);
        try (Connection conn = DuckDBTestSupport.newConnection()) {
            var d = new ConfigController(props, new ConfigRepository(conn, props)).getRuntime().deployment();

            assertThat(d.compactionInlinedFlushRows()).isEqualTo(12_345);
            assertThat(d.inliningRowLimit()).isEqualTo(JoxetteProperties.Catalog.DEFAULT_INLINING_ROW_LIMIT);
            assertThat(d.compactionEntityMaxFiles()).isEqualTo(777);
            assertThat(RuntimeConfigResponse.DeploymentConfig.class.getRecordComponents())
                    .extracting(java.lang.reflect.RecordComponent::getName)
                    .noneMatch(name -> name.startsWith("inline"));
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
            "./data/joxette.ducklake,embedded",
            "quack://host:9999/cat,quack",
            "postgresql://pg:5432/cat?user=u,postgresql"})
    void runtime_reportsTheCatalogBackend(String path, String backend) throws Exception {
        var props = new JoxetteProperties();
        props.getCatalog().setPath(path);
        try (Connection conn = DuckDBTestSupport.newConnection()) {
            var d = new ConfigController(props, new ConfigRepository(conn, props)).getRuntime().deployment();
            assertThat(d.catalogBackend()).isEqualTo(backend);
        }
    }
}
