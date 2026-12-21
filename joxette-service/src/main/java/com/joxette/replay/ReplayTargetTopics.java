package com.joxette.replay;

import com.joxette.api.error.ValidationException;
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

    /**
     * For {@code partitionStrategy: PRESERVE}, checks that every configured source topic of
     * {@code entityType} has as many partitions as its resolved target, so a mismatch is a 400
     * before a replay's stream opens. Call it after {@link #ensureForEntity}, once the targets
     * exist. Rows recorded from a topic that is no longer a source are still checked at send time.
     *
     * @throws ValidationException on the first source/target pair with different counts
     */
    public void checkPreserve(ReplayToTopicRequest req, String entityType) throws SQLException {
        if (req.partitionStrategy() != PartitionStrategy.PRESERVE) {
            return;
        }
        for (var src : configRepository.listSources(entityType)) {
            String target = ReplayEngine.resolveTargetTopic(req, src.topic());
            int sourceCount = kafkaTopicAdmin.partitionCount(null, src.topic());
            int targetCount = kafkaTopicAdmin.partitionCount(null, target);
            if (sourceCount != targetCount) {
                throw ValidationException.field("partitionStrategy",
                        "PRESERVE requires equal partition counts: source topic '" + src.topic() + "' has "
                                + sourceCount + ", target topic '" + target + "' has " + targetCount);
            }
        }
    }
}
