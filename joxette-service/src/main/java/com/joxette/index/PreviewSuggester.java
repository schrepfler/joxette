package com.joxette.index;

import com.joxette.replay.KafkaMessage;
import com.joxette.timeline.CancelToken;
import com.joxette.timeline.StreamLimits;
import tools.jackson.databind.JsonNode;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Matcher-editor spec 6.2 id suggestions, computed on the sample the server parsed. Candidates: scalar leaves of the
 * value at depth ≤ {@value #MAX_DEPTH} whose keys match {@link StreamLimits#SEGMENT} (arrays by their first element),
 * header keys matching {@code [A-Za-z0-9._-]{1,128}}, and the key.
 *
 * <p>Memory: the preview feeds an {@link Accumulator} one message at a time while it evaluates, so no parse tree outlives
 * its message. Per message at most {@value #MAX_CANDIDATES} candidates are taken; a value that can't be an id (not a
 * string or integer, or longer than {@value #MAX_ID_CHARS} characters) keeps no text ({@link #NOT_ID}); a candidate
 * stops collecting distinct values once one of its values isn't id-like; at most {@value #MAX_KEYS} distinct candidates
 * are tracked per request (the first seen). What stays is a 64-bit hash per distinct id-like value per (group,
 * candidate), in a primitive set (≤ 16 bytes each): at most 2000 × 128 of them.
 */
final class PreviewSuggester {

    static final String NO_TYPE = "(no type)";
    static final int MAX_DEPTH = 6;
    static final int PER_GROUP = 3;
    static final int TOTAL = 10;
    static final double AGREEMENT = 0.95;
    static final int MAX_ID_CHARS = 128;
    /** Candidates taken from one message (key and headers first, then the value's leaves in document order). */
    static final int MAX_CANDIDATES = 128;
    /** Distinct candidates tracked per request. */
    static final int MAX_KEYS = 1024;
    static final Pattern HEADER_KEY = Pattern.compile("[A-Za-z0-9._-]{1,128}");
    static final Pattern ISO = Pattern.compile("\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}(:\\d{2}(\\.\\d+)?)?(Z|[+-]\\d{2}:?\\d{2})?");
    /** A present value that can't be an id: no text kept. */
    static final Value NOT_ID = new Value("", false);

    /** One evaluated message: its stored-type group and the draft's id (null: uncovered) and deciding position. */
    record Item(KafkaMessage message, ParsedValue parsed, String group, String draftId, Integer draftOrdinal) {}

    /** {@code expression} is null for the key. */
    record Key(String source, String expression) {}

    /** {@code text} is empty when not {@code idLike}. */
    record Value(String text, boolean idLike) {}

    private static final class Stats {
        int present;
        boolean idLike = true;
        boolean allIso = true;
        /** 64-bit hashes of the values; null once a value isn't id-like (the candidate is dropped whatever else comes). */
        LongSet distinct = new LongSet();

        void add(Value v) {
            present++;
            if (!idLike) return;
            if (!v.idLike()) {
                idLike = false;
                distinct = null;
                return;
            }
            if (allIso) allIso = ISO.matcher(v.text()).matches();
            distinct.add(hash(v.text()));
        }
    }

    /** FNV-1a over the UTF-16 units, finalised with a 64-bit mix: distinct counts with negligible collisions. */
    static long hash(String text) {
        long h = 0xcbf29ce484222325L;
        for (int i = 0; i < text.length(); i++) {
            h ^= text.charAt(i);
            h *= 0x100000001b3L;
        }
        h ^= h >>> 33;
        h *= 0xff51afd7ed558ccdL;
        h ^= h >>> 33;
        return h;
    }

    /** An open-addressing set of longs (8 bytes per slot, at most half full): a distinct count without boxing. */
    static final class LongSet {
        private long[] slots = new long[8];
        private boolean hasZero;
        private int size;

        void add(long v) {
            if (v == 0) {
                if (!hasZero) {
                    hasZero = true;
                    size++;
                }
                return;
            }
            if ((size + 1) * 2 > slots.length) grow();
            if (insert(slots, v)) size++;
        }

        int size() {
            return size;
        }

        private static boolean insert(long[] table, long v) {
            int mask = table.length - 1;
            for (int i = (int) (v ^ (v >>> 32)) & mask; ; i = (i + 1) & mask) {
                if (table[i] == v) return false;
                if (table[i] == 0) {
                    table[i] = v;
                    return true;
                }
            }
        }

        private void grow() {
            long[] bigger = new long[slots.length * 2];
            for (long v : slots) if (v != 0) insert(bigger, v);
            slots = bigger;
        }
    }

    private record Ranked(IndexPreviewService.Suggestion suggestion, double share) {}

    private PreviewSuggester() {}

    /** Every candidate of one message with its value (non-null, non-blank), at most {@value #MAX_CANDIDATES}. */
    static Map<Key, Value> candidates(KafkaMessage m, ParsedValue parsed) {
        Map<Key, Value> out = new LinkedHashMap<>();
        if (m.key() != null && !m.key().isBlank()) out.put(new Key("key", null), idValue(m.key()));
        if (m.headers() != null) {
            for (KafkaMessage.Header h : m.headers()) {
                if (out.size() >= MAX_CANDIDATES) return out;
                if (h.key() == null || !HEADER_KEY.matcher(h.key()).matches() || h.value() == null) continue;
                if (h.value().length > MAX_ID_CHARS * 4) {   // more than 128 characters in any UTF-8
                    out.putIfAbsent(new Key("header", h.key()), NOT_ID);
                    continue;
                }
                String v = new String(h.value(), StandardCharsets.UTF_8);
                if (!v.isBlank()) out.putIfAbsent(new Key("header", h.key()), idValue(v));
            }
        }
        JsonNode root = parsed == null ? null : parsed.tree();
        if (root != null) walk(root, "$", 0, out);
        return out;
    }

    private static Value idValue(String text) {
        return text.length() <= MAX_ID_CHARS ? new Value(text, true) : NOT_ID;
    }

    private static void walk(JsonNode node, String path, int depth, Map<Key, Value> out) {
        if (out.size() >= MAX_CANDIDATES) return;
        if (node.isObject()) {
            if (depth >= MAX_DEPTH) return;
            for (Map.Entry<String, JsonNode> e : node.properties()) {
                if (out.size() >= MAX_CANDIDATES) return;
                if (StreamLimits.SEGMENT.matcher(e.getKey()).matches()) walk(e.getValue(), path + "." + e.getKey(), depth + 1, out);
            }
        } else if (node.isArray()) {
            if (depth >= MAX_DEPTH || node.isEmpty()) return;
            walk(node.get(0), path + "[0]", depth + 1, out);
        } else if (depth > 0 && !node.isNull()) {
            if (!node.isString() && !node.isIntegralNumber()) {
                out.put(new Key("value", path), NOT_ID);   // booleans and floats are never ids; never blank either
                return;
            }
            String text = node.asString();
            if (text == null || text.isBlank()) return;
            out.put(new Key("value", path), idValue(text));
        }
    }

    /** Id suggestions for {@code type} from the uncovered messages, ranked by agreement, name hint and presence. */
    static List<IndexPreviewService.Suggestion> ids(String type, List<Item> items, Set<Key> exclude) {
        Accumulator acc = new Accumulator(type, exclude, new CancelToken());
        for (Item it : items) acc.add(it.message(), it.parsed(), it.group(), it.draftId(), it.draftOrdinal());
        return acc.suggestions();
    }

    /**
     * Collects the statistics of one preview's messages as they are evaluated; not thread-safe (one per request).
     * Checks {@code token} per message and throws {@link IndexPreviewService#superseded()} once it is cancelled.
     */
    static final class Accumulator {
        private final String type;
        private final Set<Key> exclude;
        private final CancelToken token;
        /** Tracked candidates, also the canonical instance of each key. */
        private final Map<Key, Key> keys = new HashMap<>();
        private final Map<Key, int[]> agree = new HashMap<>();                 // [agreeing, compared] over covered messages
        private final Map<Key, Map<Integer, Integer>> agreeingOrdinals = new HashMap<>();
        private final Map<String, Group> groups = new LinkedHashMap<>();

        private static final class Group {
            int size;
            final Map<Key, Stats> stats = new LinkedHashMap<>();
        }

        Accumulator(String type, Set<Key> exclude, CancelToken token) {
            this.type = type;
            this.exclude = exclude;
            this.token = token;
        }

        String type() {
            return type;
        }

        /** {@code draftId} null: uncovered, counted in {@code group} ({@link #NO_TYPE} when null). */
        void add(KafkaMessage m, ParsedValue parsed, String group, String draftId, Integer draftOrdinal) {
            if (token.isCancelled()) throw IndexPreviewService.superseded();
            Map<Key, Value> values = candidates(m, parsed);
            if (draftId == null) {
                Group g = groups.computeIfAbsent(group == null ? NO_TYPE : group, x -> new Group());
                g.size++;
                for (Map.Entry<Key, Value> e : values.entrySet()) {
                    Key key = track(e.getKey());
                    if (key != null) g.stats.computeIfAbsent(key, k -> new Stats()).add(e.getValue());
                }
                return;
            }
            for (Map.Entry<Key, Value> e : values.entrySet()) {
                Key key = track(e.getKey());
                if (key == null) continue;
                int[] a = agree.computeIfAbsent(key, k -> new int[2]);
                a[1]++;
                if (e.getValue().idLike() && e.getValue().text().equals(draftId)) {
                    a[0]++;
                    agreeingOrdinals.computeIfAbsent(key, k -> new HashMap<>())
                            .merge(draftOrdinal == null ? 0 : draftOrdinal, 1, Integer::sum);
                }
            }
        }

        /** The canonical key, or null when it is excluded or {@value #MAX_KEYS} others are tracked already. */
        private Key track(Key key) {
            if (exclude.contains(key)) return null;
            Key known = keys.get(key);
            if (known != null) return known;
            if (keys.size() >= MAX_KEYS) return null;
            keys.put(key, key);
            return key;
        }

        List<IndexPreviewService.Suggestion> suggestions() {
            List<Map.Entry<String, Group>> ordered = new ArrayList<>(groups.entrySet());
            ordered.sort(Comparator.<Map.Entry<String, Group>>comparingInt(e -> -e.getValue().size)
                    .thenComparing(Map.Entry::getKey));
            List<IndexPreviewService.Suggestion> out = new ArrayList<>();
            for (Map.Entry<String, Group> group : ordered) {
                if (token.isCancelled()) throw IndexPreviewService.superseded();
                int size = group.getValue().size;
                List<Ranked> ranked = new ArrayList<>();
                for (Map.Entry<Key, Stats> e : group.getValue().stats.entrySet()) {
                    Key key = e.getKey();
                    Stats s = e.getValue();
                    if (s.present * 10L < size * 9L) continue;              // present in < 90 % of the group
                    if (!s.idLike || s.allIso) continue;
                    if (size >= 5 && s.distinct.size() < 2) continue;
                    int[] a = agree.getOrDefault(key, new int[2]);
                    double share = a[1] == 0 ? 0 : (double) a[0] / a[1];
                    IndexPreviewService.Agreement agreement = a[1] > 0 && share >= AGREEMENT
                            ? new IndexPreviewService.Agreement(mostCommon(agreeingOrdinals.get(key)), a[0], a[1]) : null;
                    ranked.add(new Ranked(new IndexPreviewService.Suggestion(key.source(), key.expression(), group.getKey(),
                            size, s.present, s.distinct.size(), agreement, nameHint(key, type)), share));
                }
                ranked.sort(Comparator.comparingDouble((Ranked r) -> -r.share())
                        .thenComparing(r -> !r.suggestion().nameHint())
                        .thenComparingInt(r -> -r.suggestion().present())
                        .thenComparing(r -> r.suggestion().source())
                        .thenComparing(r -> r.suggestion().expression() == null ? "" : r.suggestion().expression()));
                for (int i = 0; i < Math.min(PER_GROUP, ranked.size()); i++) {
                    if (out.size() == TOTAL) return out;
                    out.add(ranked.get(i).suggestion());
                }
            }
            return out;
        }
    }

    private static int mostCommon(Map<Integer, Integer> counts) {
        if (counts == null || counts.isEmpty()) return 0;
        return counts.entrySet().stream().max(Map.Entry.<Integer, Integer>comparingByValue()
                .thenComparing(Map.Entry.comparingByKey(Comparator.reverseOrder()))).orElseThrow().getKey();
    }

    /** The last segment is {@code id}, ends in {@code Id}/{@code _id}, or contains the entity type's name (case-insensitive). */
    static boolean nameHint(Key key, String type) {
        String segment = switch (key.source()) {
            case "key" -> "key";
            case "header" -> key.expression();
            default -> lastSegment(key.expression());
        };
        String lower = segment.toLowerCase(Locale.ROOT);
        return lower.equals("id") || segment.endsWith("Id") || lower.endsWith("_id")
                || lower.contains(type.toLowerCase(Locale.ROOT));
    }

    static String lastSegment(String path) {
        String p = path;
        while (p.endsWith("]")) p = p.substring(0, p.lastIndexOf('['));
        int dot = p.lastIndexOf('.');
        return dot < 0 ? p : p.substring(dot + 1);
    }
}
