package com.joxette.recording;

import com.joxette.index.ParsedValue;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig;
import com.joxette.management.EntityTypeConfig;
import com.joxette.management.IdSource;
import com.joxette.management.TopicConfig;
import com.joxette.management.TopicMatcherConfig;
import com.joxette.management.TopicMode;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.KafkaMessage;
import com.joxette.replay.MessageRouter;
import com.softwaremill.jox.kafka.ConsumerSettings;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.List;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;

/** Spec 5.1: a reload while a batch is being routed never splits that batch across two configs. */
class TopicRecorderRoutingSnapshotTest {

    private static final String TOPIC = "snapshot.topic";

    /** The general label is "V" + version; the test bumps the version mid-batch. */
    static final class VersionedConfig extends ConfigRepository {
        volatile int version = 1;

        VersionedConfig() { super(null, null); }

        @Override public List<TopicConfig> listTopics() {
            return List.of(new TopicConfig(TOPIC, TopicMode.GENERAL, false, false, null, "latest", null));
        }
        @Override public List<EntityTypeConfig> listEntityTypes() { return List.of(); }
        @Override public List<EntitySourceConfig> listSources(String type) { return List.of(); }
        @Override public List<TopicMatcherConfig> listAllTopicMatchers() {
            return List.of(new TopicMatcherConfig(TOPIC, "V" + version, IdSource.VALUE, "$.a"));
        }
    }

    /** Reloads the router with a new config version while the first message of a batch is being routed. */
    static final class ReloadingExtractor extends EntityIdExtractor {
        VersionedConfig config;
        MessageRouter router;
        boolean reloaded;

        @Override
        public Extraction extractDetailed(KafkaMessage message, ParsedValue parsed, IdSource source, String expression,
                                          boolean logFailures) {
            if (router != null && !reloaded) {
                reloaded = true;
                config.version = 2;
                try {
                    router.reload();
                } catch (SQLException e) {
                    throw new IllegalStateException(e);
                }
            }
            return super.extractDetailed(message, parsed, source, expression, logFailures);
        }
    }

    static List<ConsumerRecord<String, byte[]>> batch(long fromOffset) {
        return LongStream.range(fromOffset, fromOffset + 3)
                .mapToObj(o -> new ConsumerRecord<String, byte[]>(TOPIC, 0, o, null,
                        "{\"a\":1}".getBytes(StandardCharsets.UTF_8)))
                .toList();
    }

    @Test
    void aReloadDuringBuildWriteBatch_leavesTheBatchOnOneConfig_andTheNextBatchOnTheNewOne() {
        VersionedConfig config = new VersionedConfig();
        ReloadingExtractor extractor = new ReloadingExtractor();
        JoxetteMetrics metrics = new JoxetteMetrics(new SimpleMeterRegistry());
        MessageRouter router = new MessageRouter(config, extractor, metrics);
        extractor.config = config;
        extractor.router = router;
        TopicRecorder recorder = new TopicRecorder(TOPIC, ConsumerSettings.defaults("snapshot-test")
                        .valueDeserializer(new org.apache.kafka.common.serialization.ByteArrayDeserializer()), null, 100, 100,
                router, null, "latest", metrics);

        WriteBatch first = recorder.buildWriteBatch(batch(0));
        WriteBatch second = recorder.buildWriteBatch(batch(3));

        assertThat(extractor.reloaded).isTrue();
        assertThat(first.generalMessageTypes()).containsExactly("V1", "V1", "V1");
        assertThat(second.generalMessageTypes()).containsExactly("V2", "V2", "V2");
    }
}
