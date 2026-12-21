package com.joxette.streams.replay;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.joxette.replay.PartitionStrategy;
import com.joxette.replay.ReplayToTopicRequest;
import com.joxette.replay.ReplayTransformConfig;
import io.swagger.v3.oas.annotations.media.Schema;

import java.time.Instant;
import java.util.Map;

/**
 * Body of {@code POST /streams/{id}/replay-to-topic}: where the stream's messages go and
 * which window, entity and SOL parameters the replay uses.
 */
@Schema(description = "Replays a named stream into Kafka on its SOL schedule",
        example = """
            {
              "targetTopic": "orders-replay",
              "from": "2025-01-01T00:00:00Z",
              "to":   "2025-01-08T00:00:00Z",
              "params": {"cap": "30s"},
              "transforms": {"restamp": true}
            }""")
@JsonInclude(JsonInclude.Include.NON_NULL)
public record StreamReplayRequest(

        @Schema(description = "Target topic; omit (with no topicMappings) to replay each message to its source topic",
                example = "orders-replay")
        String targetTopic,

        @Schema(description = "Per-source-topic target overrides; absent topics fall back to targetTopic")
        Map<String, String> topicMappings,

        @Schema(description = "DEFAULT | PRESERVE | MODULO", defaultValue = "DEFAULT")
        PartitionStrategy partitionStrategy,

        @Schema(description = "Applied after the stream's stored transform steps: field substitutions, then "
                + "restamp (timestamp = replay start + the message's scheduled offset)")
        ReplayTransformConfig transforms,

        @Schema(description = "Window start (inclusive); overrides the stream's source.from. "
                + "A type-wide replay needs both bounds, at most 31 days apart.")
        Instant from,

        @Schema(description = "Window end (inclusive); overrides the stream's source.to")
        Instant to,

        @Schema(description = "Entity to replay when the stream binds none; omit for a type-wide replay. "
                + "Must equal the stream's entityId when it binds one.")
        String entityId,

        @Schema(description = "Values for the SOL program's `param` declarations")
        Map<String, Object> params
) {

    /** The routing and transform part as the shared replay-to-topic request. */
    public ReplayToTopicRequest toReplayRequest() {
        return new ReplayToTopicRequest(targetTopic, from, to, null, null, null,
                transforms, topicMappings, partitionStrategy);
    }
}
