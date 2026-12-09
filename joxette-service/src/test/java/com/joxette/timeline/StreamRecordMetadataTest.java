package com.joxette.timeline;

import com.joxette.replay.MessageRouter;
import com.joxette.support.DuckDBTestSupport;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

class StreamRecordMetadataTest {

    static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");

    Connection shared;
    StreamQueryExecutor executor;
    /** The executor's own duplicate(): StreamQueryExecutor.close() leaves it open, and it keeps the database (and its native threads) alive. */
    java.sql.Connection executorBase;
    StreamService service;

    @BeforeEach
    void setUp() throws Exception {
        shared = DuckDBTestSupport.newConnection();
        executorBase = ((DuckDBConnection) shared).duplicate();
        executor = new StreamQueryExecutor(executorBase, Duration.ofSeconds(5), 2);
        StreamSql sql = new StreamSql();
        service = new StreamService(new StreamCatalog(executor, sql), executor, sql, new EntityAttributor(mock(MessageRouter.class)));
        DuckDBTestSupport.createGeneralCassetteTable(shared, "feed");
        try (var st = shared.createStatement()) {
            st.execute("INSERT INTO topic_configs (topic, mode, paused) VALUES ('feed', 'general', false)");
        }
        insert(1, "{\"entities\":{\"fixture\":\"13\"},\"fields\":{\"sportId\":10},\"stamp\":\"9f2c4e1a07b3d6e5\",\"skipped\":[\"status\"]}");
        insert(2, null);
    }

    @AfterEach
    void tearDown() throws Exception {
        executor.close();
        executorBase.close();
        shared.close();
    }

    void insert(long offset, String metadata) throws Exception {
        try (PreparedStatement ps = shared.prepareStatement("INSERT INTO lake.main.general_feed (recorded_at, kafka_offset,"
                + " kafka_partition, kafka_timestamp, kafka_key, kafka_value, metadata, headers, message_type)"
                + " VALUES (?, ?, 0, ?, NULL, ?, ?, [], NULL)")) {
            ps.setTimestamp(1, Timestamp.from(T0));
            ps.setLong(2, offset);
            ps.setTimestamp(3, Timestamp.from(T0));
            ps.setBytes(4, "{}".getBytes(StandardCharsets.UTF_8));
            ps.setString(5, metadata);
            ps.executeUpdate();
        }
    }

    @ParameterizedTest(name = "offset {0} has metadata: {1}")
    @CsvSource({"1, true", "2, false"})
    @SuppressWarnings("unchecked")
    void record_returnsTheStoredMetadataOrNull(long offset, boolean present) {
        StreamRecord r = service.record(new StreamSource.Topics(List.of("feed")), "feed", 0, offset, T0);

        if (!present) {
            assertThat(r.metadata()).isNull();
            return;
        }
        assertThat(r.metadata()).containsEntry("stamp", "9f2c4e1a07b3d6e5");
        assertThat((Map<String, Object>) r.metadata().get("entities")).containsEntry("fixture", "13");
        assertThat((List<Object>) r.metadata().get("skipped")).containsExactly("status");
    }
}
