package com.joxette.timeline;

import com.joxette.api.error.ResourceNotFoundException;
import com.joxette.api.error.ValidationException;
import com.joxette.support.DuckDBTestSupport;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StreamCatalogTest {

    static final Instant T0 = Instant.parse("2026-12-06T10:00:00Z");
    Connection shared;
    StreamQueryExecutor executor;
    /** The executor's own duplicate(): StreamQueryExecutor.close() leaves it open, and it keeps the database (and its native threads) alive. */
    java.sql.Connection executorBase;
    StreamCatalog catalog;

    @BeforeEach
    void setUp() throws Exception {
        shared = DuckDBTestSupport.newConnection();
        executorBase = ((DuckDBConnection) shared).duplicate();
        executor = new StreamQueryExecutor(executorBase, Duration.ofSeconds(5), 8);
        catalog = new StreamCatalog(executor, new StreamSql());
        try (var st = shared.createStatement()) {
            st.execute("INSERT INTO topic_configs (topic, mode, paused) VALUES "
                    + "('orders.events', 'both', false), ('audit', 'general', true), ('pay', 'entity_only', false)");
            st.execute("INSERT INTO entity_type_configs (entity_type, bucket_count) VALUES ('order', 64)");
            st.execute("INSERT INTO entity_source_mappings (entity_type, topic) VALUES ('order', 'orders.events'), ('order', 'pay')");
        }
    }

    @AfterEach
    void tearDown() throws Exception {
        executor.close();
        executorBase.close();
        shared.close();
    }

    static StreamQuery q(String topics, String entity) {
        return StreamQuery.of(topics, entity, null, null, null, null, null, T0, T0.plusSeconds(60));
    }

    @Test
    void resolvesRecordedTopicsWithTheirPausedState() {
        ResolvedSource src = catalog.resolve(q("orders.events,audit", null));
        assertThat(src.topics()).extracting(ResolvedSource.TopicTable::table)
                .containsExactly("lake.main.general_orders_events", "lake.main.general_audit");
        assertThat(src.paused()).isEqualTo(Map.of("orders.events", false, "audit", true));
    }

    @Test
    void anUnknownTopicIs404AndAnEntityOnlyTopicIs400() {
        assertThatThrownBy(() -> catalog.resolve(q("orders.events,nope", null))).isInstanceOf(ResourceNotFoundException.class);
        assertThatThrownBy(() -> catalog.resolve(q("pay", null)))
                .isInstanceOf(ValidationException.class).hasMessageContaining("entity_only");
    }

    @Test
    void resolvesAnEntityWithItsBucketAndRoutedTopics() {
        ResolvedSource src = catalog.resolve(q(null, "order:o-1"));
        assertThat(src.entity().bucket()).isEqualTo(com.joxette.replay.MessageRouter.computeBucket("order", "o-1", 64));
        assertThat(src.entity().routedTopics()).containsExactly("orders.events", "pay");
        assertThatThrownBy(() -> catalog.resolve(q(null, "nope:1"))).isInstanceOf(ResourceNotFoundException.class);
    }

    @Test
    void reportsLaneStates() {
        assertThat(catalog.laneStates(List.of("orders.events", "audit", "gone"))).isEqualTo(Map.of(
                "orders.events", LaneStatus.State.RECORDING, "audit", LaneStatus.State.PAUSED, "gone", LaneStatus.State.REMOVED));
        assertThat(catalog.entityTypesForTopics(List.of("pay"))).containsExactly("order");
    }

    @Test
    void aZeroBucketCountFallsBackToTheDefaultAndNegativePassesThrough() throws Exception {
        try (var st = shared.createStatement()) {
            st.execute("INSERT INTO entity_type_configs (entity_type, bucket_count) VALUES ('broken', 0)");
        }
        ResolvedSource src = catalog.resolve(q(null, "broken:x"));
        assertThat(src.entity().bucket()).isEqualTo(com.joxette.replay.MessageRouter.computeBucket("broken", "x", StreamCatalog.DEFAULT_BUCKETS));
    }

    @Test
    void aNegativeBucketCountIsNotRewritten() throws Exception {
        try (var st = shared.createStatement()) {
            st.execute("INSERT INTO entity_type_configs (entity_type, bucket_count) VALUES ('neg', -4)");
        }
        assertThat(catalog.resolve(q(null, "neg:x")).entity().bucket())
                .isEqualTo(com.joxette.replay.MessageRouter.computeBucket("neg", "x", -4));
    }
}
