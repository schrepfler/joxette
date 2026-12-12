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
}
