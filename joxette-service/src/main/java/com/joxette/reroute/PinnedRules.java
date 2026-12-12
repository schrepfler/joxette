package com.joxette.reroute;

import com.joxette.index.IndexConfigRepository;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig;
import com.joxette.management.EntityTypeConfig;
import com.joxette.management.RuleListVersion;
import com.joxette.management.TopicMode;
import com.joxette.replay.MessageRouter;
import tools.jackson.databind.json.JsonMapper;

import java.sql.SQLException;
import java.util.Map;
import java.util.TreeMap;

/**
 * The rules a re-route job runs under, captured when it is created (spec 11.12): the routing generation at capture
 * (a lower bound, not an equality), the topic's mode and current index stamp, the bucket counts of the entity types it
 * feeds, and the rule-list versions ({@code RuleListVersion}) of everything that decides its routing: {@code
 * entity:<type>} (the matcher list of each (type, topic) pair), {@code tagging} and {@code index}.
 *
 * <p>{@link #stillCurrent} compares those, never the generation, so a save on an unrelated topic does not end a job.
 */
public record PinnedRules(
        String topic, long generation, String mode, String stamp,
        Map<String, Integer> bucketCounts, Map<String, String> versions) {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    /** Everything comes from one router snapshot, so the generation and the rules it pins always agree. */
    public static PinnedRules capture(MessageRouter router, String topic) {
        MessageRouter.RoutingSnapshot snapshot = router.snapshot();
        MessageRouter.TopicPin pin = snapshot.pinnable(topic);
        return new PinnedRules(topic, snapshot.generation(), pin.mode(), pin.stamp(), pin.bucketCounts(), pin.versions());
    }

    /**
     * False once the topic's mode, stamp, routed types' bucket counts or any rule-list version differ from the pin,
     * in the router's current tables or (so a save supersedes before the reload lands) in storage. The generation is
     * not compared.
     */
    public boolean stillCurrent(MessageRouter router, ConfigRepository config, IndexConfigRepository index)
            throws SQLException {
        MessageRouter.TopicPin now = router.snapshot().pinnable(topic);
        if (!matches(now.mode(), now.bucketCounts(), now.versions())) return false;
        if (!java.util.Objects.equals(stamp, now.stamp())) return false;
        String storedMode = config.findTopic(topic).map(t -> t.mode().getValue()).orElse(TopicMode.GENERAL.getValue());
        Map<String, Integer> buckets = new TreeMap<>();
        Map<String, String> versions = new TreeMap<>();
        for (EntityTypeConfig type : config.listEntityTypes()) {
            for (EntitySourceConfig src : config.listSources(type.entityType())) {
                if (!topic.equals(src.topic())) continue;
                buckets.put(type.entityType(), type.buckets());
                versions.put("entity:" + type.entityType(), RuleListVersion.entityMatchers(
                        config.listMatchers(type.entityType(), topic)));
            }
        }
        versions.put("tagging", RuleListVersion.taggingRules(config.listTopicMatchers(topic)));
        versions.put("index", RuleListVersion.indexedFields(index.listFields(topic)));
        return matches(storedMode, buckets, versions);
    }

    /** Whether {@code pin} (a routing snapshot's view of the topic) routes by the pinned rules; the generation is ignored. */
    public boolean matches(MessageRouter.TopicPin pin) {
        return matches(pin.mode(), pin.bucketCounts(), pin.versions()) && java.util.Objects.equals(stamp, pin.stamp());
    }

    private boolean matches(String otherMode, Map<String, Integer> otherBuckets, Map<String, String> otherVersions) {
        return mode.equals(otherMode) && bucketCounts.equals(otherBuckets) && versions.equals(otherVersions);
    }

    public String toJson() {
        return JSON.writeValueAsString(this);
    }

    public static PinnedRules fromJson(String json) {
        return JSON.readValue(json, PinnedRules.class);
    }
}
