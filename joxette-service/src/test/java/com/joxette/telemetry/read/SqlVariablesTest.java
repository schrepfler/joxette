package com.joxette.telemetry.read;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Instant;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SqlVariablesTest {

    Connection conn;

    @BeforeEach
    void open() throws Exception {
        conn = DriverManager.getConnection("jdbc:duckdb:");
    }

    @AfterEach
    void close() throws Exception {
        conn.close();
    }

    static Stream<Arguments> values() {
        return Stream.of(
                Arguments.of("orders'; DROP TABLE t; --", "orders'; DROP TABLE t; --", "VARCHAR"),
                Arguments.of(42L, "42", "BIGINT"),
                Arguments.of(7, "7", "BIGINT"),
                Arguments.of(2.5d, "2.5", "DOUBLE"),
                Arguments.of(true, "true", "BOOLEAN"),
                Arguments.of(Instant.parse("2026-12-05T10:00:00.123456Z"), "2026-12-05 10:00:00.123456", "TIMESTAMP"));
    }

    @ParameterizedTest
    @MethodSource("values")
    void bindsEachSupportedTypeAsATypedVariable(Object value, String expectedText, String expectedType) throws Exception {
        SqlVariables.bind(conn, Map.of("v", value));

        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT CAST(" + SqlVariables.ref("v") + " AS VARCHAR), typeof(" + SqlVariables.ref("v") + ")")) {
            rs.next();
            assertThat(rs.getString(1)).isEqualTo(expectedText);
            assertThat(rs.getString(2)).isEqualTo(expectedType);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"Bad", "1x", "x;y", "x'y", ""})
    void rejectsInvalidVariableNames(String name) {
        assertThatThrownBy(() -> SqlVariables.ref(name)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsUnsupportedTypes() {
        assertThatThrownBy(() -> SqlVariables.bind(conn, Map.of("v", new Object())))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"DROP TABLE x", "INSERT INTO t VALUES (1)", "ATTACH 'x' AS y", "  delete from t",
            "SELECTX 1", "withdraw 1", "SELECT 1; DROP TABLE t", "SELECT 1;"})
    void sqlQueryRejectsNonSelectStatements(String sql) {
        assertThatThrownBy(() -> new SqlQuery(sql, Map.of())).isInstanceOf(IllegalArgumentException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"SELECT 1", "  with x AS (SELECT 1) SELECT * FROM x", "select 1"})
    void sqlQueryAcceptsSelectAndWith(String sql) {
        assertThat(new SqlQuery(sql, Map.of()).sql()).isEqualTo(sql);
    }
}
