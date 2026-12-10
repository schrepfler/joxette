package com.joxette.erasure;

import com.joxette.config.JoxetteProperties;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Spec 11.7 ledger keys. Digest = HMAC-SHA-256(key, entity_type || 0x00 || entity_id). Keys are stable across restarts
 * and nodes (no random per-process key). Without a configured key a fixed derived key (id {@code derived}, secret =
 * SHA-256 of {@value #DERIVED_CONSTANT}) is used, so erasures are never blocked. Secrets are never logged or
 * serialised: {@link Key#toString()} names only the id, {@link Key#secret()} hands out a copy, and error messages name
 * the property and key id only.
 */
public final class ErasureLedgerKeys {

    public static final String DERIVED_KEY_ID = "derived";
    static final String DERIVED_CONSTANT = "joxette-erasure-ledger-v1";
    static final Pattern KEY_ID = Pattern.compile("[a-z0-9-]{1,32}");
    static final int MIN_SECRET_BYTES = 32;

    /** A ledger key; equal by id and secret content. */
    public record Key(String id, byte[] secret) {
        public Key {
            secret = secret.clone();
        }

        /** A copy: the key's own bytes can't be changed through it. */
        @Override
        public byte[] secret() {
            return secret.clone();
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof Key k && id.equals(k.id) && MessageDigest.isEqual(secret, k.secret);
        }

        @Override
        public int hashCode() {
            return 31 * id.hashCode() + Arrays.hashCode(secret);
        }

        @Override
        public String toString() {
            return "Key[" + id + "]";
        }
    }

    private final Key current;
    private final List<Key> all;
    private final boolean configured;

    private ErasureLedgerKeys(Key current, List<Key> all, boolean configured) {
        this.current = current;
        this.all = all;
        this.configured = configured;
    }

    /** Fails fast ({@link IllegalStateException}, key ids only in the message) on a malformed key. */
    public static ErasureLedgerKeys from(JoxetteProperties.Security security) {
        Key derived = new Key(DERIVED_KEY_ID, sha256(DERIVED_CONSTANT));
        String raw = security.getErasureLedgerKey();
        boolean configured = raw != null && !raw.isBlank();
        Key current = configured ? parse("joxette.security.erasure-ledger-key", raw) : derived;
        Map<String, Key> all = new LinkedHashMap<>();
        all.put(current.id(), current);
        for (String previous : security.getErasureLedgerPreviousKeys() == null ? List.<String>of()
                : security.getErasureLedgerPreviousKeys()) {
            if (previous == null || previous.isBlank()) continue;
            Key k = parse("joxette.security.erasure-ledger-previous-keys", previous);
            Key clash = all.putIfAbsent(k.id(), k);
            if (clash != null && !clash.equals(k)) {
                throw new IllegalStateException("joxette.security.erasure-ledger-previous-keys: key id '" + k.id()
                        + "' is configured twice with different secrets");
            }
        }
        all.putIfAbsent(DERIVED_KEY_ID, derived);
        return new ErasureLedgerKeys(current, List.copyOf(all.values()), configured);
    }

    static Key parse(String property, String raw) {
        int colon = raw.indexOf(':');
        if (colon <= 0) throw new IllegalStateException(property + " must be <keyId>:<base64 secret>");
        String id = raw.substring(0, colon).trim();
        if (!KEY_ID.matcher(id).matches() || id.equals(DERIVED_KEY_ID)) {
            throw new IllegalStateException(property + ": key id must match [a-z0-9-]{1,32} and not be 'derived'");
        }
        byte[] secret;
        try {
            secret = Base64.getDecoder().decode(raw.substring(colon + 1).trim());
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException(property + ": the secret of key '" + id + "' is not base64");
        }
        if (secret.length < MIN_SECRET_BYTES) {
            throw new IllegalStateException(property + ": the secret of key '" + id + "' must be at least "
                    + MIN_SECRET_BYTES + " bytes");
        }
        return new Key(id, secret);
    }

    public Key current() {
        return current;
    }

    /** Every key a digest may have been written with: the current one, the previous ones, then {@code derived}. */
    public List<Key> all() {
        return all;
    }

    public boolean configured() {
        return configured;
    }

    public Set<String> keyIds() {
        Set<String> ids = new LinkedHashSet<>();
        for (Key k : all) ids.add(k.id());
        return ids;
    }

    public byte[] digest(Key key, String entityType, String entityId) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key.secret, "HmacSHA256"));   // the field: no copy per digest
            mac.update(entityType.getBytes(StandardCharsets.UTF_8));
            mac.update((byte) 0);
            mac.update(entityId.getBytes(StandardCharsets.UTF_8));
            return mac.doFinal();
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("HmacSHA256 unavailable", e);
        }
    }

    private static byte[] sha256(String s) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8));
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }
}
