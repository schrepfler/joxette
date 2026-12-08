package com.joxette.db;

import com.joxette.config.JoxetteProperties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;

import static org.assertj.core.api.Assertions.assertThat;

/** Spec 9: the probe builds objects with from_json and checks ducklake_file_variant_stats, on a file-backed catalog. */
class VariantShreddingProbeTest {

    @Test
    void probe_onTheRealBuild_reportsSupportedAndShredding_andCleansUp(@TempDir Path dir) throws Exception {
        JoxetteProperties props = new JoxetteProperties();
        props.getCatalog().setPath(dir.resolve("catalog.ducklake").toString());
        props.getCatalog().setObjectStoragePath(dir.resolve("files") + "/");
        props.getCatalog().setAutoMigrate(false);
        props.getCatalog().setMetadataQueryLogging(false);
        try (Connection conn = DriverManager.getConnection("jdbc:duckdb:")) {
            DuckLakeManager lake = new DuckLakeManager(conn, props);
            lake.initialize();
            SchemaManager schema = new SchemaManager(lake, props);
            schema.initialize();

            assertThat(schema.isVariantSupported()).isTrue();
            assertThat(schema.isVariantShredding()).isTrue();
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT count(*) FROM duckdb_tables() WHERE table_name = '__variant_probe'")) {
                rs.next();
                assertThat(rs.getLong(1)).isZero();
            }
        }
    }
}
