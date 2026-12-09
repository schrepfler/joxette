package com.joxette.recording;

import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.index.IndexedMetadata;
import com.joxette.index.TopicIndexPlan;
import com.joxette.management.IdSource;
import com.joxette.replay.KafkaMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WriteBatchIndexTest {

    static TopicIndexPlan plan(String expression) {
        return TopicIndexPlan.build("feed", List.of(),
                List.of(new IndexedFieldConfig("status", IdSource.VALUE, expression, IndexedFieldType.STRING)));
    }

    static IndexedMetadata md(TopicIndexPlan p, String status) {
        return IndexedMetadata.of(p, Map.of(), Map.of("status", status), Map.of());
    }

    static ConsumerRecord<String, byte[]> rec(int partition, long offset) {
        return new ConsumerRecord<>("feed", partition, offset, null, new byte[0]);
    }

    @Test
    void splitByPartition_keepsMetadataAlignedWithItsRecord() {
        TopicIndexPlan p = plan("$.status");
        WriteBatch wb = WriteBatch.of("feed", List.of(rec(0, 1), rec(1, 2), rec(0, 3)), List.of(rec(0, 1), rec(1, 2), rec(0, 3)),
                java.util.Arrays.asList("a", "b", "c"), List.of(), List.of(md(p, "x1"), md(p, "x2"), md(p, "x3")), p);

        List<WriteBatch> parts = wb.splitByPartition();

        assertThat(parts.get(0).generalMetadataAt(1).fields()).containsEntry("status", "x3");
        assertThat(parts.get(1).generalMetadataAt(0).fields()).containsEntry("status", "x2");
        assertThat(parts.get(0).metadataSchema()).isEqualTo(p.schema());
    }

    @Test
    void withoutAnIndex_metadataIsNull_andMergingTwoStampsFails() {
        WriteBatch plain = WriteBatch.of("feed", List.of(rec(0, 1)), List.of(rec(0, 1)), List.of("a"), List.of());
        assertThat(plain.generalMetadataAt(0)).isNull();
        assertThat(plain.metadataSchema()).isNull();
        assertThat(new WriteBatch.EntityWriteItem(List.of(),
                new KafkaMessage("feed", 0, 1, 0, null, null, List.of())).metadata()).isNull();

        TopicIndexPlan a = plan("$.status");
        TopicIndexPlan b = plan("$.state");
        WriteBatch x = WriteBatch.of("feed", List.of(rec(0, 1)), List.of(rec(0, 1)), List.of("a"), List.of(), List.of(md(a, "1")), a);
        WriteBatch y = WriteBatch.of("feed", List.of(rec(0, 2)), List.of(rec(0, 2)), List.of("a"), List.of(), List.of(md(b, "2")), b);
        assertThatThrownBy(() -> x.mergeWith(y)).isInstanceOf(IllegalArgumentException.class);
        assertThat(x.mergeWith(x).generalMetadata()).hasSize(2);
    }
}
