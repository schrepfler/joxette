package com.joxette.timeline;

import com.joxette.api.error.InvalidCursorException;
import com.joxette.replay.CursorSignature;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

/** Keyset position after the last returned event: (kafka_timestamp µs, topic, partition, offset). */
public record StreamCursor(long timestampMicros, String topic, int partition, long offset) {

    public String encode() {
        String raw = timestampMicros + "|" + partition + "|" + offset + "|" + topic;
        String payload = Base64.getUrlEncoder().withoutPadding().encodeToString(raw.getBytes(StandardCharsets.UTF_8));
        return CursorSignature.sign(payload);
    }

    public static StreamCursor decode(String encoded) {
        try {
            String payload = CursorSignature.verify(encoded);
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
