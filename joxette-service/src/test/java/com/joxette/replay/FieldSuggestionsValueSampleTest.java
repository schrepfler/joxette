package com.joxette.replay;

import com.joxette.support.DuckDBTestSupport;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class FieldSuggestionsValueSampleTest {

    static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");
    static final String ORDER = "{\"order_id\":\"1\",\"customer\":{\"id\":\"c1\",\"tier\":\"gold\"}}";

    Connection conn;
    FieldSuggestionsService service;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        DuckDBTestSupport.createGeneralCassetteTable(conn, "orders");
        DuckDBTestSupport.createEntityTable(conn, "order");
        insertGeneral(1, ORDER.getBytes(StandardCharsets.UTF_8), "{\"entities\":{\"order\":\"1\"},\"stamp\":\"abc\"}");
        insertGeneral(2, "not json".getBytes(StandardCharsets.UTF_8), "{\"stamp\":\"abc\"}");
        insertGeneral(3, new byte[]{(byte) 0xC3, (byte) 0x28}, null);
        insertGeneral(4, "[1,2]".getBytes(StandardCharsets.UTF_8), null);
        DuckDBTestSupport.insertEntityRow(conn, "order", "1", 0, "Created", "orders", 0, 1, T0, T0, "k",
                ORDER.getBytes(StandardCharsets.UTF_8));
        service = new FieldSuggestionsService(DSL.using(conn, SQLDialect.DUCKDB), conn);
    }

    @AfterEach
    void tearDown() throws Exception {
        conn.close();
    }

    void insertGeneral(long offset, byte[] value, String metadata) throws Exception {
        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO lake.main.general_orders (recorded_at, kafka_offset,"
                + " kafka_partition, kafka_timestamp, kafka_key, kafka_value, metadata, headers, message_type)"
                + " VALUES (?, ?, 0, ?, NULL, ?, ?, [], NULL)")) {
            ps.setTimestamp(1, Timestamp.from(T0));
            ps.setLong(2, offset);
            ps.setTimestamp(3, Timestamp.from(T0.plusSeconds(offset)));
            ps.setBytes(4, value);
            ps.setString(5, metadata);
            ps.executeUpdate();
        }
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"topic", "entity"})
    void suggestsMessageFields_neverMetadataMembers(String source) {
        List<String> fields = "topic".equals(source) ? service.forTopic("orders", 50) : service.forEntityType("order", 50);

        assertThat(fields).contains("$.value.order_id", "$.value.customer.id", "$.value.customer.tier", "$.key")
                .doesNotContain("$.value.stamp", "$.value.entities.order", "$.value.entities");
    }
}
