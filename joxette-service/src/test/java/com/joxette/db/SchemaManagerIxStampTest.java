package com.joxette.db;

import com.joxette.config.JoxetteProperties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import static org.assertj.core.api.Assertions.assertThat;

/** {@code ix_stamp}: flat VARCHAR column after {@code metadata} on general cassette tables only. */
class SchemaManagerIxStampTest {

    private Connection conn;
    private DuckLakeManager duckLakeManager;
    private JoxetteProperties props;

    @BeforeEach
    void setUp() throws SQLException {
        conn = DriverManager.getConnection("jdbc:duckdb:");
        props = new JoxetteProperties();
        props.getCatalog().setPath(":memory:");
        props.getCatalog().setObjectStoragePath(null);
        props.getCatalog().setAutoMigrate(false);
        props.getCatalog().setMetadataQueryLogging(false);
        props.getCatalog().setInliningRowLimit(null);
        duckLakeManager = new DuckLakeManager(conn, props);
        duckLakeManager.initialize();
    }

    @AfterEach
    void tearDown() throws SQLException {
        if (conn != null) conn.close();
    }

    @Test
    void columnNameConstant() {
        assertThat(SchemaManager.IX_STAMP_COLUMN).isEqualTo("ix_stamp");
    }

    @Test
    void newGeneralTableHasIxStampAfterMetadata() throws SQLException {
        exec(SchemaManager.generalCassetteDdl("lake", "general_fresh", "VARIANT"));

        assertThat(columnType("general_fresh", "ix_stamp")).isEqualTo("VARCHAR");
        assertThat(columnPosition("general_fresh", "ix_stamp"))
                .isEqualTo(columnPosition("general_fresh", "metadata") + 1);
    }

    @Test
    void migrationAddsIxStampToExistingGeneralTables_andIsIdempotent() throws Exception {
        String ddl = SchemaManager.generalCassetteDdl("lake", "general_old", "VARIANT")
                .replace("    ix_stamp        VARCHAR,\n", "");
        assertThat(ddl).doesNotContain("ix_stamp");
        exec(ddl);
        assertThat(columnType("general_old", "ix_stamp")).isNull();

        SchemaManager sm = new SchemaManager(duckLakeManager, props);
        sm.initialize();
        assertThat(columnType("general_old", "ix_stamp")).isEqualTo("VARCHAR");

        sm.initialize();
        assertThat(columnType("general_old", "ix_stamp")).isEqualTo("VARCHAR");
    }

    @Test
    void entityTablesGetNoIxStamp() throws SQLException {
        exec(SchemaManager.entityCassetteDdl("lake", "entity_order", "VARIANT"));

        assertThat(columnType("entity_order", "ix_stamp")).isNull();
    }

    private void exec(String sql) throws SQLException {
        try (Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }

    private String columnType(String table, String column) throws SQLException {
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT data_type FROM duckdb_columns() WHERE database_name = 'lake'"
                     + " AND table_name = '" + table + "' AND column_name = '" + column + "'")) {
            return rs.next() ? rs.getString(1) : null;
        }
    }

    private int columnPosition(String table, String column) throws SQLException {
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT column_index FROM duckdb_columns() WHERE database_name = 'lake'"
                     + " AND table_name = '" + table + "' AND column_name = '" + column + "'")) {
            rs.next();
            return rs.getInt(1);
        }
    }
}
