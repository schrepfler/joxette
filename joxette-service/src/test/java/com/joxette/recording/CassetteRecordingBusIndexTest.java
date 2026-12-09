package com.joxette.recording;

import com.joxette.config.JoxetteProperties;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.index.IndexedMetadata;
import com.joxette.index.TopicIndexPlan;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.IdSource;
import com.joxette.replay.CassetteRecord;
import com.joxette.replay.EntityRecord;
import com.joxette.replay.EntityRoute;
import com.joxette.replay.KafkaMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class CassetteRecordingBusIndexTest {

    @Test
    void busRecords_carryTheMetadata_whichIsNeverSerialized() throws Exception {
        TopicIndexPlan plan = TopicIndexPlan.build("feed",
                List.of(new TopicIndexPlan.EntityRule("fixture", List.of(new MatcherConfig(null, IdSource.VALUE, "$.id")))),
                List.of(new IndexedFieldConfig("status", IdSource.VALUE, "$.s", IndexedFieldType.STRING)));
        IndexedMetadata md = IndexedMetadata.of(plan, Map.of("fixture", "f1"), Map.of("status", "LIVE"), Map.of());
        ConsumerRecord<String, byte[]> r = new ConsumerRecord<>("feed", 0, 1, "k", "{}".getBytes());
        KafkaMessage m = new KafkaMessage("feed", 0, 1, 0, "k", "{}".getBytes(), List.of());
        WriteBatch wb = WriteBatch.of("feed", List.of(r), List.of(r), java.util.Arrays.asList((String) null),
                List.of(new WriteBatch.EntityWriteItem(List.of(new EntityRoute("fixture", "f1", 0, null, "feed")), m, md)),
                List.of(md), plan);
        CassetteRecordingBus bus = new CassetteRecordingBus(new JoxetteProperties());
        var topicSub = bus.subscribeTopic("feed");
        var entitySub = bus.subscribeEntity("fixture", "f1");

        IndexRowCounts stored = new IndexRowCounts();
        stored.generalRowStored(0);
        stored.entityRowStored(wb.entityItems().get(0).routes().get(0));
        bus.publish(wb, stored);

        CassetteRecord cr = topicSub.queue().poll();
        EntityRecord er = entitySub.queue().poll();
        assertThat(cr.indexMetadata()).isEqualTo(md.json());
        assertThat(er.indexMetadata()).isEqualTo(md.json());
        String json = JsonMapper.builder().build().writeValueAsString(cr);
        assertThat(json).doesNotContain("indexMetadata").doesNotContain("\"stamp\"").doesNotContain("LIVE");
    }

    @Test
    void publishWithoutStoredCounts_carriesNoMetadata() {
        TopicIndexPlan plan = TopicIndexPlan.build("feed", List.of(), List.of(new IndexedFieldConfig("status", IdSource.VALUE, "$.s", IndexedFieldType.STRING)));
        IndexedMetadata md = IndexedMetadata.of(plan, Map.of(), Map.of("status", "LIVE"), Map.of());
        ConsumerRecord<String, byte[]> r = new ConsumerRecord<>("feed", 0, 1, "k", "{}".getBytes());
        WriteBatch wb = WriteBatch.of("feed", List.of(r), List.of(r), java.util.Arrays.asList((String) null), List.of(), List.of(md), plan);
        CassetteRecordingBus bus = new CassetteRecordingBus(new JoxetteProperties());
        var topicSub = bus.subscribeTopic("feed");

        bus.publish(wb);

        assertThat(topicSub.queue().poll().indexMetadata()).isNull();
    }
}
