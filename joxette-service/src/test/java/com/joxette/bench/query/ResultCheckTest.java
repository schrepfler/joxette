package com.joxette.bench.query;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;

import static org.assertj.core.api.Assertions.assertThat;

/** Order-independent result fingerprints (spec 4, 6.5): row count plus the sum of per-row 64-bit hashes. */
class ResultCheckTest {

    static final String ROWS = "(1, 'a', '\\x01\\x02'::BLOB, [{'key': 'h', 'value': 'v'}]), "
            + "(2, NULL, NULL, []), (3, 'c', '\\xFF'::BLOB, NULL)";

    static ResultCheck.Fingerprint fingerprint(String sql) throws Exception {
        try (Connection c = DriverManager.getConnection("jdbc:duckdb:"); Statement st = c.createStatement();
             ResultSet rs = st.executeQuery(sql)) {
            return ResultCheck.of(rs);
        }
    }

    static String select(String rows, String order) {
        return "SELECT * FROM (VALUES " + rows + ") t(n, s, b, headers) ORDER BY n " + order;
    }

    @Test
    void sameRowsInTwoOrdersGiveEqualFingerprints() throws Exception {
        ResultCheck.Fingerprint asc = fingerprint(select(ROWS, "ASC"));
        ResultCheck.Fingerprint desc = fingerprint(select(ROWS, "DESC"));
        assertThat(asc).isEqualTo(desc);
        assertThat(asc.rows()).isEqualTo(3);
        assertThat(asc.hash()).hasSize(16).matches("[0-9a-f]{16}");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "(1, 'a', '\\x01\\x02'::BLOB, [{'key': 'h', 'value': 'v'}]), (2, 'x', NULL, []), (3, 'c', '\\xFF'::BLOB, NULL)",
            "(1, 'a', '\\x01\\x03'::BLOB, [{'key': 'h', 'value': 'v'}]), (2, NULL, NULL, []), (3, 'c', '\\xFF'::BLOB, NULL)",
            "(1, 'a', '\\x01\\x02'::BLOB, [{'key': 'h', 'value': 'w'}]), (2, NULL, NULL, []), (3, 'c', '\\xFF'::BLOB, NULL)",
            "(1, 'a', '\\x01\\x02'::BLOB, [{'key': 'h', 'value': 'v'}]), (2, NULL, NULL, []), (4, 'c', '\\xFF'::BLOB, NULL)"})
    void oneChangedCellChangesTheFingerprint(String changed) throws Exception {
        assertThat(fingerprint(select(changed, "ASC"))).isNotEqualTo(fingerprint(select(ROWS, "ASC")));
    }

    @Test
    void aDuplicatedRowIsNotTheSameAsTheRowOnce() throws Exception {
        assertThat(fingerprint(select(ROWS + ", (2, NULL, NULL, [])", "ASC"))).isNotEqualTo(fingerprint(select(ROWS, "ASC")));
    }

    @Test
    void indexOnlyColumnsAreLeftOut() throws Exception {
        ResultCheck.Fingerprint plain = fingerprint("SELECT 1 AS n, 'a' AS s");
        ResultCheck.Fingerprint withIndex = fingerprint(
                "SELECT 1 AS n, 'a' AS s, 'stamp' AS ix_stamp, '{}' AS ix_entities, '7' AS mx_fixture");
        assertThat(withIndex).isEqualTo(plain);
    }
}
