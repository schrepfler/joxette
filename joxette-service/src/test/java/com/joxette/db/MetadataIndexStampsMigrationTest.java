package com.joxette.db;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A release-A catalog's {@code metadata_index_stamps} (no {@code written_from}) gains the column on startup; its stamps,
 * registered while the index was off, stay unmarked (NULL), so the scrubs keep ignoring their topics.
 */
class MetadataIndexStampsMigrationTest {

    Connection conn;

    @BeforeEach
    void setUp() throws SQLException {
        conn = DriverManager.getConnection("jdbc:duckdb:");
        try (Statement st = conn.createStatement()) {
            st.execute("""
                    CREATE TABLE metadata_index_stamps (stamp VARCHAR PRIMARY KEY, topic VARCHAR NOT NULL,
                        config JSON NOT NULL, first_used_at TIMESTAMPTZ NOT NULL)""");
            st.execute("INSERT INTO metadata_index_stamps VALUES ('00000000000000a1', 'feed', '{}', now())");
        }
    }

    @AfterEach
    void tearDown() throws SQLException {
        conn.close();
    }

    @Test
    void startupAddsWrittenFrom_leavingExistingStampsUnmarked_andIsIdempotent() throws SQLException {
        for (int run = 0; run < 2; run++) {
            try (Statement st = conn.createStatement()) {
                for (String ddl : SchemaManager.INDEX_CONFIG_DDL) st.execute(ddl);
            }
        }
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT stamp, written_from FROM metadata_index_stamps")) {
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(1)).isEqualTo("00000000000000a1");
            assertThat(rs.getObject(2)).isNull();
            assertThat(rs.next()).isFalse();
        }
    }
}
