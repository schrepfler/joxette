package com.joxette.recording;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class WriteBatchParentTest {

    private static WriteBatch batch(int... partitions) {
        List<ConsumerRecord<String, byte[]>> records = new ArrayList<>();
        List<String> types = new ArrayList<>();
        long offset = 0;
        for (int p : partitions) {
            records.add(new ConsumerRecord<>("t", p, offset++, "k", new byte[0]));
            types.add("m"); // mergeWith uses List.copyOf, which rejects nulls
        }
        return WriteBatch.of("t", records, records, types, List.of());
    }

    @Test
    void of_hasNoParent() {
        assertThat(batch(0).parent()).isNull();
    }

    @Test
    void withParent_setsParentAndKeepsResultFuture() {
        Observation parent = Observation.createNotStarted("joxette.batch", ObservationRegistry.create());
        WriteBatch original = batch(0);

        WriteBatch traced = original.withParent(parent);

        assertThat(traced.parent()).isSameAs(parent);
        assertThat(traced.result()).isSameAs(original.result());
        assertThat(traced.sourceRecords()).isEqualTo(original.sourceRecords());
    }

    @Test
    void mergeWith_keepsFirstParent() {
        Observation first = Observation.createNotStarted("a", ObservationRegistry.create());
        Observation second = Observation.createNotStarted("b", ObservationRegistry.create());

        WriteBatch merged = batch(0).withParent(first).mergeWith(batch(0).withParent(second));

        assertThat(merged.parent()).isSameAs(first);
    }

    @Test
    void splitByPartition_propagatesParentToEverySubBatch() {
        Observation parent = Observation.createNotStarted("joxette.batch", ObservationRegistry.create());

        List<WriteBatch> subs = batch(0, 1, 2).withParent(parent).splitByPartition();

        assertThat(subs).hasSize(3).allSatisfy(sub -> assertThat(sub.parent()).isSameAs(parent));
    }
}
