package com.joxette.timeline;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/** Walks sampled JSON values into per-path statistics for /timeline/fields. Not thread-safe; one per request. */
public final class JsonFieldSampler {

    public static final int MAX_DEPTH = 6;
    public static final int MAX_PATHS = 200;
    public static final int MAX_DISTINCT = 1000;
    public static final int SAMPLE_VALUES = 5;
    /** Leaves longer than this count toward distinct as a 64-bit hash only and are never returned as sample values. */
    public static final int MAX_SAMPLE_CHARS = 128;

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Pattern NAME = Pattern.compile("[A-Za-z_][A-Za-z0-9_-]{0,63}");

    private static final class Stats {
        int present;
        final Set<String> shortValues = new LinkedHashSet<>();
        final Set<Long> longHashes = new HashSet<>();
        boolean capped;

        int distinct() {
            return shortValues.size() + longHashes.size();
        }

        void add(String value) {
            if (capped) return;
            if (value.length() > MAX_SAMPLE_CHARS) {
                long h = hash(value);
                if (longHashes.contains(h)) return;
                if (distinct() == MAX_DISTINCT) { capped = true; return; }
                longHashes.add(h);
            } else {
                if (shortValues.contains(value)) return;
                if (distinct() == MAX_DISTINCT) { capped = true; return; }
                shortValues.add(value);
            }
        }

        private static long hash(String s) {
            try {
                byte[] d = java.security.MessageDigest.getInstance("SHA-256").digest(s.getBytes(java.nio.charset.StandardCharsets.UTF_8));
                return java.nio.ByteBuffer.wrap(d).getLong();
            } catch (java.security.NoSuchAlgorithmException e) {
                throw new IllegalStateException(e);
            }
        }
    }

    private final Map<String, Stats> paths = new LinkedHashMap<>();
    private int rows;

    /** One sampled value (null or unparsable JSON still counts as a sampled row). */
    public void add(String json) {
        rows++;
        if (json == null) return;
        JsonNode root;
        try {
            root = MAPPER.readTree(json);
        } catch (RuntimeException e) {
            return;
        }
        if (root == null || root.isMissingNode()) return;
        walk(root, "$", 0, new HashSet<>());
    }

    private void walk(JsonNode node, String path, int depth, Set<String> seen) {
        if (node.isObject()) {
            if (depth == MAX_DEPTH) return;
            for (Map.Entry<String, JsonNode> e : node.properties()) {
                if (NAME.matcher(e.getKey()).matches()) walk(e.getValue(), path + "." + e.getKey(), depth + 1, seen);
            }
        } else if (node.isArray()) {
            if (depth == MAX_DEPTH || node.isEmpty()) return;
            walk(node.get(0), path + "[0]", depth + 1, seen);
        } else {
            if (depth == 0 || !StreamLimits.JSON_PATH.matcher(path).matches()) return;
            Stats st = paths.get(path);
            if (st == null) {
                if (paths.size() == MAX_PATHS) return;
                st = new Stats();
                paths.put(path, st);
            }
            if (seen.add(path)) st.present++;
            st.add(node.isNull() ? StreamLimits.NONE : node.isString() ? node.asString() : node.toString());
        }
    }

    public List<FieldPath> result() {
        List<FieldPath> out = new ArrayList<>();
        for (Map.Entry<String, Stats> e : paths.entrySet()) {
            Stats st = e.getValue();
            out.add(new FieldPath(e.getKey(), rows == 0 ? 0 : (double) st.present / rows, st.distinct(),
                    st.shortValues.stream().limit(SAMPLE_VALUES).toList()));
        }
        out.sort(Comparator.comparingDouble(FieldPath::present).reversed().thenComparing(FieldPath::path));
        return out;
    }
}
