package com.joxette.recording;

import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.util.List;

/** Test access to a real {@link TopicRecorder}'s routing step from other packages. */
public final class RecorderAccess {

    private RecorderAccess() {}

    /** The {@link WriteBatch} the recorder builds for {@code records} (routing, index metadata), without I/O. */
    public static WriteBatch buildWriteBatch(TopicRecorder recorder, List<ConsumerRecord<String, byte[]>> records) {
        return recorder.buildWriteBatch(records);
    }

    /** Submits a batch built by {@link #buildWriteBatch} as the recorder does: write channel, then known_entities. */
    public static void submitWriteBatch(TopicRecorder recorder, WriteBatch batch) throws Exception {
        recorder.submitWriteBatch(batch);
    }
}
