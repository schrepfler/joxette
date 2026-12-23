package com.joxette.replay;

import com.joxette.api.error.InvalidCursorException;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;

/**
 * Position of a SOL preview scan: the last entity id of the previous page, bound to the query it came from by a
 * fingerprint of (entity type, from, to, message types, sample). Signed with {@link CursorSignature}, prefix {@code sp1|}.
 * The id is base64url-encoded so ids containing {@code |}, {@code .} or any unicode split unambiguously.
 */
public record PreviewCursor(String lastEntityId, String fingerprint) {

    /** Domain separation from topic, entity and stream cursors signed with the same key. */
    private static final String PREFIX = "sp1|";

    /** Null bounds are written as {@code -} and real instants as {@code @<iso>}, so they never collide. */
    public static String fingerprint(String entityType, Instant from, Instant to, List<String> messageTypes) {
        return fingerprint(entityType, from, to, messageTypes, null);
    }

    /** With the sample the pages are ordered by; without one the fingerprint is the four-argument one. */
    public static String fingerprint(String entityType, Instant from, Instant to, List<String> messageTypes,
                                     Integer sample) {
        StringBuilder sb = new StringBuilder();
        field(sb, entityType);
        field(sb, from == null ? "-" : "@" + from);
        field(sb, to == null ? "-" : "@" + to);
        List<String> types = messageTypes == null ? List.of() : messageTypes.stream().sorted().toList();
        sb.append(types.size()).append(';');
        types.forEach(t -> field(sb, t));
        if (sample != null) field(sb, "#" + sample);
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(sb.toString().getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest, 0, 12);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    private static void field(StringBuilder sb, String value) {
        String v = value == null ? "" : value;
        sb.append(v.length()).append(':').append(v).append(';');
    }

    public String encode() {
        String id = Base64.getUrlEncoder().withoutPadding().encodeToString(lastEntityId.getBytes(StandardCharsets.UTF_8));
        return CursorSignature.sign(PREFIX + id + "|" + fingerprint);
    }

    public static PreviewCursor decode(String encoded, String expectedFingerprint) {
        try {
            String signed = CursorSignature.verify(encoded);
            if (!signed.startsWith(PREFIX)) throw new IllegalArgumentException("missing preview cursor prefix");
            String[] parts = signed.substring(PREFIX.length()).split("\\|", -1);
            if (parts.length != 2) throw new IllegalArgumentException("expected 2 parts");
            String id = new String(Base64.getUrlDecoder().decode(parts[0]), StandardCharsets.UTF_8);
            if (!parts[1].equals(expectedFingerprint)) throw new IllegalArgumentException("cursor belongs to another query");
            return new PreviewCursor(id, parts[1]);
        } catch (InvalidCursorException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new InvalidCursorException("Invalid preview cursor: " + encoded, e);
        }
    }
}
