package com.joxette.replay;

import com.joxette.management.ConfigRepository;
import com.joxette.management.KafkaTopicAdmin;
import org.springframework.stereotype.Component;

import java.sql.SQLException;
import java.util.LinkedHashSet;
import java.util.Set;

/** Creates the target topics of a replay-to-topic that do not exist yet. */
@Component
public class ReplayTargetTopics {

    private final KafkaTopicAdmin kafkaTopicAdmin;
    private final ConfigRepository configRepository;

    public ReplayTargetTopics(KafkaTopicAdmin kafkaTopicAdmin, ConfigRepository configRepository) {
        this.kafkaTopicAdmin = kafkaTopicAdmin;
        this.configRepository = configRepository;
    }

    /**
     * Creates every effective target topic for an entity replay, one per distinct resolved
     * target across all source topics of {@code entityType}, each with the max partition
     * count across those source topics.
     */
    public void ensureForEntity(ReplayToTopicRequest req, String entityType) throws SQLException {
        var sources = configRepository.listSources(entityType);
        Set<String> effectiveTargets = new LinkedHashSet<>();
        for (var src : sources) {
            effectiveTargets.add(ReplayEngine.resolveTargetTopic(req, src.topic()));
        }
        int maxPartitions = sources.stream()
                .mapToInt(s -> kafkaTopicAdmin.partitionCount(null, s.topic()))
                .max()
                .orElse(1);
        for (String target : effectiveTargets) {
            if (!kafkaTopicAdmin.exists(null, target)) {
                kafkaTopicAdmin.createTopic(null, target, maxPartitions, (short) 1);
            }
        }
    }
}
