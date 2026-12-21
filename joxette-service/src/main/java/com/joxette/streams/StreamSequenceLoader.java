package com.joxette.streams;

import com.joxette.api.error.ValidationException;
import com.joxette.replay.DedupPolicy;
import com.joxette.replay.EntityRecord;
import com.joxette.replay.EntityReplayService;
import com.joxette.replay.Order;
import com.joxette.replay.transform.TransformPipeline;
import org.springframework.stereotype.Component;

import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * The one place a SOL stream's entity sequence is loaded, so the preview and the replay
 * cannot disagree about which events a query sees.
 */
@Component
public class StreamSequenceLoader {

    /** Window and message-type filter of one load: the window {@code [from, to]} is inclusive at both ends. */
    public record LoadOptions(Instant from, Instant to, List<String> messageTypes) {

        public static LoadOptions of(StreamDefinition.SourceOptions s, Instant fromOverride, Instant toOverride) {
            if (s != null) {
                if (s.lastN() != null) {
                    throw new ValidationException("lastN is not supported for SOL streams");
                }
                if (s.dedup() != null && s.dedup() != DedupPolicy.OFFSET) {
                    throw new ValidationException("dedup '" + s.dedup().getValue()
                            + "' is not supported for SOL streams (only offset)");
                }
            }
            Instant from = fromOverride != null ? fromOverride : (s == null ? null : s.from());
            Instant to = toOverride != null ? toOverride : (s == null ? null : s.to());
            List<String> types = s == null ? null : s.messageTypes();
            return new LoadOptions(from, to, types == null || types.isEmpty() ? null : types);
        }
    }

    private final EntityReplayService entities;

    public StreamSequenceLoader(EntityReplayService entities) {
        this.entities = entities;
    }

    /** Loads one entity's events in ascending order with the identity pipeline. */
    public List<EntityRecord> load(String entityType, String entityId, LoadOptions o) throws SQLException {
        List<EntityRecord> out = new ArrayList<>();
        entities.streamEntityEvents(entityType, entityId, o.from(), o.to(), out::add,
                TransformPipeline.IDENTITY, "", Order.ASC, null, null, o.messageTypes());
        return out;
    }
}
