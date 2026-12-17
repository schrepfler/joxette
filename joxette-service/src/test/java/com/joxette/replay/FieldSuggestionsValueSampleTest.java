package com.joxette.replay;

import com.joxette.support.DuckDBTestSupport;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.api.error.ValidationException;
import com.joxette.index.IndexValidation;
import com.joxette.timeline.EventValues;
import com.joxette.timeline.StreamLimits;
import com.joxette.timeline.StreamQueryExecutor;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FieldSuggestionsValueSampleTest {

    static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");
    static final String ORDER = "{\"order_id\":\"1\",\"customer\":{\"id\":\"c1\",\"tier\":\"gold\"}}";

    Connection conn;
    FieldSuggestionsService service;
    StreamQueryExecutor executor;
    /** The executor's own duplicate(): StreamQueryExecutor.close() leaves it open, and it keeps the database (and its native threads) alive. */
    java.sql.Connection executorBase;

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
        executorBase = ((DuckDBConnection) conn).duplicate();
        executor = new StreamQueryExecutor(executorBase, Duration.ofSeconds(5), 2);
        service = new FieldSuggestionsService(DSL.using(conn, SQLDialect.DUCKDB), conn, executor);
    }

    @AfterEach
    void tearDown() throws Exception {
        executor.close();
        executorBase.close();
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

    @ParameterizedTest(name = "limit {0}")
    @ValueSource(ints = {0, -1, 5001})
    void rejectsLimitOutsideRange(int limit) {
        assertThatThrownBy(() -> service.forTopic("orders", limit)).isInstanceOf(ValidationException.class);
        assertThatThrownBy(() -> service.forEntityType("order", limit)).isInstanceOf(ValidationException.class);
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"{\"a.b\":1,\"ok\":2}", "{\"has space\":1,\"ok\":2}", "{\"q\\\"uote\":1,\"ok\":2}",
            "{\"1st\":1,\"ok\":2}", "{\"n\":{\"x.y\":1,\"ok\":2}}"})
    void skipsKeysThatCannotBeIndexed(String json) throws Exception {
        DuckDBTestSupport.createGeneralCassetteTable(conn, "keys");
        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO lake.main.general_keys (recorded_at, kafka_offset, kafka_partition,"
                + " kafka_timestamp, kafka_key, kafka_value, metadata, headers, message_type)"
                + " VALUES (?, 1, 0, ?, NULL, ?, NULL, [], NULL)")) {
            ps.setTimestamp(1, Timestamp.from(T0));
            ps.setTimestamp(2, Timestamp.from(T0));
            ps.setBytes(3, json.getBytes(StandardCharsets.UTF_8));
            ps.executeUpdate();
        }
        List<String> fields = service.forTopic("keys", 50);

        assertThat(fields).anyMatch(f -> f.startsWith("$.value.") && f.endsWith("ok"));
        assertThat(fields).noneMatch(f -> f.contains("a.b") || f.contains("space") || f.contains("uote")
                || f.contains("1st") || f.contains("x.y"));
    }

    @Test
    void samplingDoesNotNeedTheSharedMonitor() throws Exception {
        var held = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        Thread holder = Thread.ofPlatform().start(() -> {
            synchronized (conn) {
                held.countDown();
                try {
                    release.await();
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            }
        });
        try {
            held.await();
            var fields = CompletableFuture.supplyAsync(() -> service.forTopic("orders", 50)).get(5, TimeUnit.SECONDS);
            assertThat(fields).contains("$.value.order_id");
        } finally {
            release.countDown();
            holder.join();
        }
    }

    @Test
    void executorFailureSurfacesAsUnavailable_notAnEmptyList() {
        executor.close();

        assertThatThrownBy(() -> service.forTopic("orders", 50)).isInstanceOf(UpstreamUnavailableException.class);
    }

    @Test
    void unknownTopicYieldsEnvelopeOnly() {
        assertThat(service.forTopic("nope", 50)).contains("$.key").noneMatch(f -> f.startsWith("$.value."));
    }

    @Test
    void suggestsKeysValidInIndexExpressions_withinPathLimits() throws Exception {
        DuckDBTestSupport.createGeneralCassetteTable(conn, "mixed");
        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO lake.main.general_mixed (recorded_at, kafka_offset, kafka_partition,"
                + " kafka_timestamp, kafka_key, kafka_value, metadata, headers, message_type)"
                + " VALUES (?, 1, 0, ?, NULL, ?, NULL, [], NULL)")) {
            ps.setTimestamp(1, Timestamp.from(T0));
            ps.setTimestamp(2, Timestamp.from(T0));
            ps.setBytes(3, "{\"Header\":1,\"_id\":2,\"market-id\":3,\"a\":{\"b\":{\"c\":{\"d\":{\"e\":1}}}}}"
                    .getBytes(StandardCharsets.UTF_8));
            ps.executeUpdate();
        }
        List<String> fields = service.forTopic("mixed", 50);

        assertThat(fields).contains("$.value.Header", "$.value._id", "$.value.market-id");
        assertThat(fields).filteredOn(f -> f.startsWith("$.value.")).allSatisfy(f -> {
            String path = "$" + f.substring("$.value".length());
            assertThat(StreamLimits.JSON_PATH.matcher(path)).matches();
            assertThat(EventValues.steps(path)).hasSizeLessThanOrEqualTo(IndexValidation.MAX_PATH_DEPTH);
        });
    }
}
