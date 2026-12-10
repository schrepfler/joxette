package com.joxette.index;

import com.joxette.recording.CassetteBatchWriter;
import com.joxette.replay.KafkaMessage;
import com.joxette.timeline.CancelToken;
import com.joxette.timeline.StreamLimits;
import tools.jackson.databind.JsonNode;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Matcher-editor spec 6.2 id suggestions, computed on the sample the server parsed. Candidates: scalar leaves of the
 * value at depth ≤ {@value #MAX_DEPTH} whose keys match {@link StreamLimits#SEGMENT} (arrays by their first element),
 * header keys matching {@link StreamLimits#HEADER_KEY} (the first header of a name, its value decoded as
 * {@link CassetteBatchWriter#decodeHeaderValue} does), and the key.
 *
 * <p>Memory: the preview feeds an {@link Accumulator} one message at a time while it evaluates, so no parse tree outlives
 * its message. Per message at most {@value #MAX_CANDIDATES} candidates are taken, shallow leaves first; a value that
 * can't be an id (not a string or integer, or longer than {@value #MAX_ID_CHARS} characters) keeps no text
 * ({@link #NOT_ID}); a candidate stops collecting distinct values once one of its values isn't id-like; the accumulator
 * bounds the candidates it tracks (see there). What stays is a 64-bit hash per distinct id-like value per (group,
 * candidate), in a primitive set (≤ 16 bytes each): at most 2000 × 128 of them.
 */
final class PreviewSuggester {

    static final String NO_TYPE = "(no type)";
    static final int MAX_DEPTH = 6;
    static final int PER_GROUP = 3;
    static final int TOTAL = 10;
    static final double AGREEMENT = 0.95;
    static final int MAX_ID_CHARS = 128;
    /** Candidates taken from one message (key, headers, then the value's leaves breadth-first). */
    static final int MAX_CANDIDATES = 128;
    /** Candidates one group tracks (first seen in it). */
    static final int MAX_KEYS_PER_GROUP = 1024;
    /** Backstop: (group, candidate) pairs tracked per request. */
    static final int MAX_GROUP_KEYS_TOTAL = 16_384;
    /** Candidates whose agreement is tracked though no group tracks them (yet). */
    static final int MAX_AGREEMENT_ONLY_KEYS = 1024;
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

    /** Candidates of one message and whether {@value #MAX_CANDIDATES} cut some off. */
    record Candidates(Map<Key, Value> values, boolean capped) {}

    /** Every candidate of one message with its value (non-null, non-blank), at most {@value #MAX_CANDIDATES}. */
    static Map<Key, Value> candidates(KafkaMessage m, ParsedValue parsed) {
        return collect(m, parsed).values();
    }

    /**
     * The key, then headers, then the value's scalar leaves breadth-first (shallow leaves before deeper ones, document
     * order within a level), until {@value #MAX_CANDIDATES}.
     */
    static Candidates collect(KafkaMessage m, ParsedValue parsed) {
        Map<Key, Value> out = new LinkedHashMap<>();
        if (m.key() != null && !m.key().isBlank()) out.put(new Key("key", null), idValue(m.key()));
        if (m.headers() != null) {
            Set<String> seen = new HashSet<>();
            for (KafkaMessage.Header h : m.headers()) {
                if (h.key() == null || !StreamLimits.HEADER_KEY.matcher(h.key()).matches()) continue;
                // only the first header of a name counts, as EntityIdExtractor reads it (a null value fails there)
                if (!seen.add(h.key()) || h.value() == null) continue;
                Key key = new Key("header", h.key());
                if (out.size() >= MAX_CANDIDATES) return new Candidates(out, true);
                if (h.value().length > MAX_ID_CHARS * 4) {    // more than 128 characters in any decoding
                    out.put(key, NOT_ID);
                    continue;
                }
                String v = CassetteBatchWriter.decodeHeaderValue(h.value());   // the text a header matcher reads
                if (!v.isBlank()) out.put(key, idValue(v));
            }
        }
        JsonNode root = parsed == null ? null : parsed.tree();
        boolean capped = root != null && walk(root, out);
        return new Candidates(out, capped);
    }

    private static Value idValue(String text) {
        return text.length() <= MAX_ID_CHARS ? new Value(text, true) : NOT_ID;
    }

    private record Node(JsonNode node, String path, int depth) {}

    /** Breadth-first; true when {@value #MAX_CANDIDATES} stopped it with leaves left. */
    private static boolean walk(JsonNode root, Map<Key, Value> out) {
        ArrayDeque<Node> queue = new ArrayDeque<>();
        queue.add(new Node(root, "$", 0));
        while (!queue.isEmpty()) {
            Node n = queue.poll();
            JsonNode node = n.node();
            if (node.isObject()) {
                if (n.depth() >= MAX_DEPTH) continue;
                for (Map.Entry<String, JsonNode> e : node.properties()) {
                    if (StreamLimits.SEGMENT.matcher(e.getKey()).matches()) {
                        queue.add(new Node(e.getValue(), n.path() + "." + e.getKey(), n.depth() + 1));
                    }
                }
            } else if (node.isArray()) {
                if (n.depth() >= MAX_DEPTH || node.isEmpty()) continue;
                queue.add(new Node(node.get(0), n.path() + "[0]", n.depth() + 1));
            } else if (n.depth() > 0 && !node.isNull()) {
                Value v;
                if (!node.isString() && !node.isIntegralNumber()) {
                    v = NOT_ID;                                  // booleans and floats are never ids; never blank either
                } else {
                    String text = node.asString();
                    if (text == null || text.isBlank()) continue;
                    v = idValue(text);
                }
                if (out.size() >= MAX_CANDIDATES) return true;
                out.put(new Key("value", n.path()), v);
            }
        }
        return false;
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
     *
     * <p>Bounds: each group tracks at most {@value #MAX_KEYS_PER_GROUP} candidates (first seen in that group), all groups
     * together at most {@value #MAX_GROUP_KEYS_TOTAL}; an uncovered candidate dropped by either cap, or by the per-message
     * cap, sets {@link #capped()}. Covered messages update agreement for candidates some group tracks, plus at most
     * {@value #MAX_AGREEMENT_ONLY_KEYS} others (first seen), so dynamic keys of covered messages can't crowd out the
     * groups; a candidate's agreement counts the covered messages seen while it was tracked.
     */
    static final class Accumulator {
        private final String type;
        private final Set<Key> exclude;
        private final CancelToken token;
        /** Canonical instance of every tracked key. */
        private final Map<Key, Key> keys = new HashMap<>();
        /** Keys some group tracks. */
        private final Set<Key> grouped = new HashSet<>();
        private int groupKeys;
        private int agreementOnly;
        private final Map<Key, int[]> agree = new HashMap<>();                 // [agreeing, compared] over covered messages
        private final Map<Key, Map<Integer, Integer>> agreeingOrdinals = new HashMap<>();
        private final Map<String, Group> groups = new LinkedHashMap<>();
        private long dropped;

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

        /** True when a cap dropped a candidate of an uncovered message. */
        boolean capped() {
            return dropped > 0;
        }

        /** Uncovered messages cut by the per-message cap plus uncovered candidates no group could track. */
        long dropped() {
            return dropped;
        }

        /** {@code draftId} null: uncovered, counted in {@code group} ({@link #NO_TYPE} when null). */
        void add(KafkaMessage m, ParsedValue parsed, String group, String draftId, Integer draftOrdinal) {
            if (token.isCancelled()) throw IndexPreviewService.superseded();
            Candidates c = collect(m, parsed);
            if (draftId == null) {
                if (c.capped()) dropped++;
                Group g = groups.computeIfAbsent(group == null ? NO_TYPE : group, x -> new Group());
                g.size++;
                for (Map.Entry<Key, Value> e : c.values().entrySet()) {
                    if (exclude.contains(e.getKey())) continue;
                    Stats s = g.stats.get(e.getKey());
                    if (s == null) {
                        if (g.stats.size() >= MAX_KEYS_PER_GROUP || groupKeys >= MAX_GROUP_KEYS_TOTAL) {
                            dropped++;
                            continue;
                        }
                        Key key = canonical(e.getKey());
                        grouped.add(key);
                        groupKeys++;
                        s = new Stats();
                        g.stats.put(key, s);
                    }
                    s.add(e.getValue());
                }
                return;
            }
            for (Map.Entry<Key, Value> e : c.values().entrySet()) {
                Key key = e.getKey();
                if (exclude.contains(key)) continue;
                int[] a = agree.get(key);
                if (a == null) {
                    if (!grouped.contains(key)) {
                        if (agreementOnly >= MAX_AGREEMENT_ONLY_KEYS) continue;
                        agreementOnly++;
                    }
                    key = canonical(key);
                    a = new int[2];
                    agree.put(key, a);
                }
                a[1]++;
                if (e.getValue().idLike() && e.getValue().text().equals(draftId)) {
                    a[0]++;
                    agreeingOrdinals.computeIfAbsent(key, k -> new HashMap<>())
                            .merge(draftOrdinal == null ? 0 : draftOrdinal, 1, Integer::sum);
                }
            }
        }

        private Key canonical(Key key) {
            Key known = keys.putIfAbsent(key, key);
            return known == null ? key : known;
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

    private static final Pattern QUOTED_SEGMENT =
            Pattern.compile("\\[\\s*(['\"])(" + StreamLimits.SEGMENT.pattern() + ")\\1\\s*]");
    private static final Pattern WHITESPACE = Pattern.compile("\\s+");

    /**
     * A draft's value expression in the candidates' spelling, so it is recognised as already used: {@code ['seg']} and
     * {@code ["seg"]} become {@code .seg} when {@code seg} matches {@link StreamLimits#SEGMENT}, then whitespace is removed
     * unless a quoted key is left.
     */
    static String normalisePath(String expression) {
        if (expression == null) return null;
        String dotted = QUOTED_SEGMENT.matcher(expression.trim()).replaceAll(".$2");
        // a quote left means a key no candidate has (not a SEGMENT): its spaces are part of it
        return dotted.indexOf('\'') >= 0 || dotted.indexOf('"') >= 0 ? dotted : WHITESPACE.matcher(dotted).replaceAll("");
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
