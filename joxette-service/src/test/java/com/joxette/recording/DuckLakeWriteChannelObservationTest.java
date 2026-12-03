package com.joxette.recording;

import com.joxette.config.JoxetteProperties;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.support.DuckDBTestSupport;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.Observation;
import io.micrometer.observation.tck.TestObservationRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static io.micrometer.observation.tck.TestObservationRegistryAssert.assertThat;
import static org.awaitility.Awaitility.await;

class DuckLakeWriteChannelObservationTest {

    private static final String TOPIC = "observation.write.topic";

    private Connection duckDB;
    private DuckLakeWriteChannel writeChannel;
    private TestObservationRegistry observations;

    @BeforeEach
    void setUp() throws Exception {
        duckDB = DuckDBTestSupport.newConnection();
        DuckDBTestSupport.createGeneralCassetteTable(duckDB, TOPIC);
        JoxetteProperties props = new JoxetteProperties();
        observations = TestObservationRegistry.create();
        writeChannel = new DuckLakeWriteChannel(duckDB, props, new CassetteRecordingBus(props),
                new JoxetteMetrics(new SimpleMeterRegistry()));
        writeChannel.setObservationRegistry(observations);
        writeChannel.start();
    }

    @AfterEach
    void tearDown() throws Exception {
        if (writeChannel != null) writeChannel.stop();
        if (duckDB != null && !duckDB.isClosed()) duckDB.close();
    }

    @Test
    void writeSpan_isChildOfBatchObservation_andRecordsRows() throws Exception {
        Observation batch = Observation.start("joxette.batch", observations);

        writeChannel.submit(generalBatch(3).withParent(batch));
        batch.stop();

        // submit() returns as soon as the result future completes; the drain VT stops the
        // write span just after that, so wait for it rather than asserting immediately.
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(observations).hasObservationWithNameEqualTo("joxette.write").that()
                        .hasBeenStopped()
                        .hasLowCardinalityKeyValue("topic", TOPIC)
                        .hasLowCardinalityKeyValue("outcome", "completed")
                        .hasHighCardinalityKeyValue("rows", "3")
                        .hasParentObservationContextMatching(ctx -> "joxette.batch".equals(ctx.getName())));
    }

    private static WriteBatch generalBatch(int count) {
        List<ConsumerRecord<String, byte[]>> records = new ArrayList<>(count);
        List<String> types = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            records.add(new ConsumerRecord<>(TOPIC, 0, i, 1_700_000_000_000L + i, TimestampType.CREATE_TIME,
                    -1, -1, "k" + i, ("payload-" + i).getBytes(StandardCharsets.UTF_8),
                    new RecordHeaders(), Optional.empty()));
            types.add(null);
        }
        return WriteBatch.of(TOPIC, records, records, types, List.of());
    }
}
