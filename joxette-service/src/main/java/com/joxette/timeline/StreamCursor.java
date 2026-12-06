package com.joxette.timeline;

import com.joxette.api.error.InvalidCursorException;
import com.joxette.replay.CursorSignature;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

/** Keyset position after the last returned event: (kafka_timestamp µs, topic, partition, offset). */
public record StreamCursor(long timestampMicros, String topic, int partition, long offset) {

    /** Domain separation: a topic or entity cursor signed with the same key is not a valid stream cursor. */
    private static final String PREFIX = "s1|";

    public String encode() {
        String raw = timestampMicros + "|" + partition + "|" + offset + "|" + topic;
        String payload = Base64.getUrlEncoder().withoutPadding().encodeToString(raw.getBytes(StandardCharsets.UTF_8));
        return CursorSignature.sign(PREFIX + payload);
    }

    public static StreamCursor decode(String encoded) {
        try {
            String signed = CursorSignature.verify(encoded);
            if (!signed.startsWith(PREFIX)) throw new IllegalArgumentException("missing stream cursor prefix");
            String payload = signed.substring(PREFIX.length());
            String raw = new String(Base64.getUrlDecoder().decode(payload), StandardCharsets.UTF_8);
            String[] parts = raw.split("\\|", 4);
            if (parts.length != 4 || parts[3].isEmpty()) throw new IllegalArgumentException("expected 4 parts");
            return new StreamCursor(Long.parseLong(parts[0]), parts[3], Integer.parseInt(parts[1]), Long.parseLong(parts[2]));
        } catch (InvalidCursorException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new InvalidCursorException("Invalid stream cursor: " + encoded, e);
        }
    }
}
