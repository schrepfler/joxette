package com.joxette.index;

import com.joxette.config.JoxetteProperties;
import com.joxette.management.IdSource;
import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class IndexConfigRepositoryTest {

    Connection conn;
    IndexConfigRepository repo;

    static final IndexedFieldConfig STATUS = new IndexedFieldConfig("status", IdSource.VALUE, "$.status", IndexedFieldType.STRING);
    static final IndexedFieldConfig SPORT = new IndexedFieldConfig("sportId", IdSource.VALUE, "$.fixture.sportId", IndexedFieldType.LONG);
    static final IndexedFieldConfig TYPE_ID = new IndexedFieldConfig("typeId", IdSource.HEADER, "__TypeId__", IndexedFieldType.STRING);

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        repo = new IndexConfigRepository(conn, new JoxetteProperties());
    }

    @AfterEach
    void tearDown() throws Exception {
        conn.close();
    }

    @Test
    void replaceFields_keepsListOrder_andReplacesTheWholeList() throws Exception {
        repo.replaceFields("feed", List.of(SPORT, STATUS, TYPE_ID));
        assertThat(repo.listFields("feed")).containsExactly(SPORT, STATUS, TYPE_ID);

        repo.replaceFields("feed", List.of(TYPE_ID, SPORT));
        assertThat(repo.listFields("feed")).containsExactly(TYPE_ID, SPORT);
        assertThat(repo.listAllFields()).containsOnlyKeys("feed");
    }

    @Test
    void registerStamp_isIdempotent_andListsNewestFirst() throws Exception {
        repo.registerStamp("00000000000000a1", "feed", "{\"algo\":1,\"topic\":\"feed\"}");
        repo.registerStamp("00000000000000a1", "feed", "{\"topic\":\"feed\",\"algo\":1}");   // same document, other key order
        repo.registerStamp("00000000000000b2", "feed", "{\"algo\":1,\"fields\":[],\"topic\":\"feed\"}");

        assertThat(repo.listStamps("feed")).extracting(IndexConfigRepository.StampRow::stamp)
                .containsExactly("00000000000000b2", "00000000000000a1");
        assertThat(repo.listStamps("other")).isEmpty();
    }

    /**
     * A stamp is registered whatever the index switch says; only marking it written (index enabled) makes its topic one
     * the scrubs consider ({@link IndexedTopics}). The first mark wins: re-marking keeps the original time.
     */
    @Test
    void markStampWritten_isWhatMakesATopicIndexed_andKeepsTheFirstTime() throws Exception {
        repo.registerStamp("00000000000000a1", "feed", "{\"algo\":1,\"topic\":\"feed\"}");
        repo.registerStamp("00000000000000b2", "other", "{\"algo\":1,\"topic\":\"other\"}");
        assertThat(IndexedTopics.stampedTopics(conn)).as("registered, never written").isEmpty();

        repo.markStampWritten("00000000000000a1");
        Object first = writtenFrom("00000000000000a1");
        repo.markStampWritten("00000000000000a1");

        assertThat(IndexedTopics.stampedTopics(conn)).containsExactly("feed");
        assertThat(first).isNotNull();
        assertThat(writtenFrom("00000000000000a1")).isEqualTo(first);
        assertThat(writtenFrom("00000000000000b2")).isNull();
    }

    Object writtenFrom(String stamp) throws SQLException {
        try (var ps = conn.prepareStatement("SELECT written_from FROM metadata_index_stamps WHERE stamp = ?")) {
            ps.setString(1, stamp);
            try (var rs = ps.executeQuery()) {
                rs.next();
                return rs.getObject(1);
            }
        }
    }

    @Test
    void registerStamp_withADifferentConfig_isACollision() throws Exception {
        repo.registerStamp("00000000000000a1", "feed", "{\"algo\":1,\"topic\":\"feed\"}");

        assertThatThrownBy(() -> repo.registerStamp("00000000000000a1", "feed", "{\"algo\":1,\"topic\":\"other\"}"))
                .isInstanceOf(SQLException.class).hasMessageContaining("collision");
    }

    @ParameterizedTest(name = "{0} -> {1}")
    @CsvSource({"string, VARCHAR", "long, BIGINT", "double, DOUBLE", "boolean, BOOLEAN", "timestamp, TIMESTAMP", "LONG, BIGINT"})
    void fieldTypes_mapToFromJsonTypes(String wire, String sqlType) {
        assertThat(IndexedFieldType.fromWire(wire).sqlType()).isEqualTo(sqlType);
    }
}
