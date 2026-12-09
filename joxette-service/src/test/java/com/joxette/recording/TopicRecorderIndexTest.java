package com.joxette.recording;

import com.joxette.config.JoxetteProperties;
import com.joxette.index.IndexConfigRepository;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.IdSource;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.MessageRouter;
import com.joxette.support.DuckDBTestSupport;
import com.softwaremill.jox.kafka.ConsumerSettings;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class TopicRecorderIndexTest {

    Connection conn;
    JoxetteProperties props;
    SimpleMeterRegistry registry;

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        props = new JoxetteProperties();
        registry = new SimpleMeterRegistry();
        ConfigRepository config = new ConfigRepository(conn, props);
        config.upsertTopic("feed", "both", false);
        config.upsertEntityType("fixture", 16);
        config.upsertSource("fixture", "feed", "both", List.of(new MatcherConfig(null, IdSource.VALUE, "$.fixtureId")));
        new IndexConfigRepository(conn, props).replaceFields("feed",
                List.of(new IndexedFieldConfig("status", IdSource.VALUE, "$.status", IndexedFieldType.STRING)));
    }

    @AfterEach
    void tearDown() throws Exception {
        conn.close();
    }

    TopicRecorder recorder() throws Exception {
        JoxetteMetrics metrics = new JoxetteMetrics(registry);
        MessageRouter router = new MessageRouter(new ConfigRepository(conn, props), new EntityIdExtractor(), metrics,
                new IndexConfigRepository(conn, props), props);
        ConsumerSettings<String, byte[]> settings = ConsumerSettings.defaults("index-test")
                .bootstrapServers("localhost:1")
                .keyDeserializer(new StringDeserializer())
                .valueDeserializer(new ByteArrayDeserializer());
        return new TopicRecorder("feed", settings, null, 10, 100, router, null, "latest", metrics);
    }

    static ConsumerRecord<String, byte[]> rec(long offset, String json) {
        return new ConsumerRecord<>("feed", 0, offset, "k", json.getBytes(StandardCharsets.UTF_8));
    }

    @ParameterizedTest(name = "index enabled={0}")
    @ValueSource(booleans = {false, true})
    void buildWriteBatch_attachesMetadataOnlyWhenEnabled(boolean enabled) throws Exception {
        props.getIndex().setEnabled(enabled);
        WriteBatch wb = recorder().buildWriteBatch(List.of(
                rec(1, "{\"fixtureId\":\"f1\",\"status\":\"LIVE\"}"),
                rec(2, "{\"fixtureId\":\"f2\",\"status\":[1]}")));

        assertThat(wb.indexPlan() != null).isEqualTo(enabled);
        assertThat(wb.entityItems()).hasSize(2);
        if (!enabled) {
            assertThat(wb.generalMetadataAt(0)).isNull();
            assertThat(wb.entityItems().getFirst().metadata()).isNull();
            assertThat(registry.find("joxette.index.build").meters()).isEmpty();
            assertThat(registry.find("joxette.index.field.issues").meters()).isEmpty();
            assertThat(registry.find("joxette.index.rows").meters()).isEmpty();
            return;
        }
        assertThat(wb.generalMetadataAt(0).json()).contains("\"fixture\":\"f1\"").contains("\"status\":\"LIVE\"");
        long matcherId = wb.indexPlan().entities().getFirst().matchers().getFirst().id();
        assertThat(wb.generalMetadataAt(0).json()).contains("\"matched\":{\"fixture\":" + matcherId + "}");
        assertThat(wb.entityItems().get(1).metadata()).isSameAs(wb.generalMetadataAt(1));
        assertThat(registry.get("joxette.index.field.issues").tag("topic", "feed").tag("field", "status")
                .tag("reason", "non_scalar").counter().count()).isEqualTo(1.0);
        assertThat(registry.get("joxette.index.build").tag("topic", "feed").timer().count()).isEqualTo(1);
    }
}
