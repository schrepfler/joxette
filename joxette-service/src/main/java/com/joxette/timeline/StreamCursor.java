package com.joxette.timeline;

import com.joxette.api.error.InvalidCursorException;
import com.joxette.replay.CursorSignature;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

/**
 * Keyset position after the last returned event: (kafka_timestamp µs, topic, partition, offset), plus the entity id when
 * the rows come from an entity table (entity lanes: one row per entity of a message). Cursors without an entity id keep
 * the original {@code s1|} encoding; with one they are {@code s2|} (entity id last, so it may contain {@code |}).
 */
public record StreamCursor(long timestampMicros, String topic, int partition, long offset, String entityId) {

    /** Domain separation: a topic or entity cursor signed with the same key is not a valid stream cursor. */
    private static final String PREFIX = "s1|";
    private static final String ENTITY_PREFIX = "s2|";

    public StreamCursor(long timestampMicros, String topic, int partition, long offset) {
        this(timestampMicros, topic, partition, offset, null);
    }

    public String encode() {
        String raw = timestampMicros + "|" + partition + "|" + offset + "|" + topic + (entityId == null ? "" : "|" + entityId);
        String payload = Base64.getUrlEncoder().withoutPadding().encodeToString(raw.getBytes(StandardCharsets.UTF_8));
        return CursorSignature.sign((entityId == null ? PREFIX : ENTITY_PREFIX) + payload);
    }

    public static StreamCursor decode(String encoded) {
        try {
            String signed = CursorSignature.verify(encoded);
            boolean withEntity = signed.startsWith(ENTITY_PREFIX);
            if (!withEntity && !signed.startsWith(PREFIX)) throw new IllegalArgumentException("missing stream cursor prefix");
            String payload = signed.substring(PREFIX.length());
            String raw = new String(Base64.getUrlDecoder().decode(payload), StandardCharsets.UTF_8);
            // Kafka topic names cannot contain '|', so the topic ends at the next separator.
            int n = withEntity ? 5 : 4;
            String[] parts = raw.split("\\|", n);
            if (parts.length != n || parts[3].isEmpty()) throw new IllegalArgumentException("expected " + n + " parts");
            return new StreamCursor(Long.parseLong(parts[0]), parts[3], Integer.parseInt(parts[1]), Long.parseLong(parts[2]),
                    withEntity ? parts[4] : null);
        } catch (InvalidCursorException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new InvalidCursorException("Invalid stream cursor: " + encoded, e);
        }
    }
}
