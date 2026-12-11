package com.joxette.bench.data;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Stream;

/**
 * Derives a {@link ShapeProfile} from a seed NDJSON. The topic's rows carry no message type, so a message's type is the
 * label of the first matcher of {@code bench/fixture-index.yml} whose JSON path is present ({@value #UNMATCHED} when
 * none is). Values are only counted, never kept in the profile: the skeleton holds type names, statistics hold
 * counts, shares and sizes.
 */
public final class ShapeProfiler {

    public static final Duration BURST_GAP = Duration.ofSeconds(60);
    public static final int TOP_SHARES = 1000;
    public static final String UNMATCHED = "unmatched";
    /** Distinct values counted per path before giving up (the count then reads "at least"). */
    static final int DISTINCT_CAP = 200_000;
    static final int MAX_INDEX_DEPTH = 6;

    private static final ObjectMapper JSON = JsonMapper.builder().build();

    private ShapeProfiler() {}

    public static ShapeProfile derive(Path seedNdjson, String entityType) {
        FixtureIndex index = FixtureIndex.load();
        if (!index.entityType().equals(entityType)) {
            throw new IllegalArgumentException("fixture-index.yml is for entity type " + index.entityType());
        }
        return analyze(seedNdjson, index).profile();
    }

    /** One pass over the seed: everything the profile and the indexed-field choice need. */
    static Analysis analyze(Path seedNdjson, FixtureIndex index) {
        Analysis a = new Analysis(index);
        try (Stream<ConsumerRecord<String, byte[]>> records = SeedReader.records(seedNdjson)) {
            records.forEach(a::add);
        }
        return a;
    }

    /** A candidate indexed field: a leaf path (first array element only), its dominant type and cardinality. */
    public record Candidate(String path, String type, double presentShare, int distinctPerDay, boolean capped) {}

    static final class Analysis {
        final FixtureIndex index;
        final List<String> labels = new ArrayList<>();
        final List<String> expressions = new ArrayList<>();
        final List<List<Object>> matcherPaths = new ArrayList<>();
        final Map<String, TypeAcc> types = new LinkedHashMap<>();
        final Map<String, List<Long>> entityTimes = new HashMap<>();
        final Map<Long, Set<String>> entitiesPerMinute = new HashMap<>();
        final Map<String, int[]> headers = new TreeMap<>();          // key -> {count, nonLong}
        final Map<String, PathAcc> firstElementPaths = new HashMap<>();
        final Map<String, PathAcc> leafPaths = new TreeMap<>();
        long total;
        long entityMessages;
        long keyIsEntity;
        int maxPartition = -1;
        long minTs = Long.MAX_VALUE;
        long maxTs = Long.MIN_VALUE;

        Analysis(FixtureIndex index) {
            this.index = index;
            for (FixtureIndex.Matcher m : index.matchers()) {
                if (!"value".equalsIgnoreCase(m.source())) continue;
                labels.add(m.messageType());
                expressions.add(m.expression());
                matcherPaths.add(JsonPaths.parse(m.expression()));
            }
        }

        void add(ConsumerRecord<String, byte[]> r) {
            total++;
            maxPartition = Math.max(maxPartition, r.partition());
            minTs = Math.min(minTs, r.timestamp());
            maxTs = Math.max(maxTs, r.timestamp());
            for (Header h : r.headers()) {
                int[] c = headers.computeIfAbsent(h.key(), k -> new int[2]);
                c[0]++;
                if (h.value() == null || !isLong(new String(h.value(), StandardCharsets.UTF_8))) c[1]++;
            }
            JsonNode value = null;
            if (r.value() != null) {
                try {
                    value = JSON.readTree(r.value());
                } catch (RuntimeException e) {
                    value = null;
                }
            }
            String label = UNMATCHED;
            String entityPath = null;
            String entityId = null;
            if (value != null) {
                for (int i = 0; i < labels.size(); i++) {
                    JsonNode id = JsonPaths.at(value, matcherPaths.get(i));
                    if (id != null && !id.isContainer()) {
                        label = labels.get(i);
                        entityPath = expressions.get(i);
                        entityId = id.asString();
                        break;
                    }
                }
            }
            TypeAcc t = types.computeIfAbsent(label, TypeAcc::new);
            t.entityPath = entityPath;
            t.count++;
            t.sizes.add(r.value() == null ? 0 : r.value().length);
            if (value != null) {
                t.skeleton.merge(value);
                walkFirstElements(value, "$");
                walkLeaves(value, "$");
            }
            if (entityId != null) {
                entityMessages++;
                if (entityId.equals(r.key())) keyIsEntity++;
                entityTimes.computeIfAbsent(entityId, k -> new ArrayList<>()).add(r.timestamp());
                entitiesPerMinute.computeIfAbsent(r.timestamp() / 60_000, k -> new HashSet<>()).add(entityId);
            }
        }

        /** Leaf paths as the indexer would address them: arrays through their first element only. */
        private void walkFirstElements(JsonNode n, String path) {
            if (n.isObject()) {
                for (Map.Entry<String, JsonNode> e : n.properties()) walkFirstElements(e.getValue(), path + "." + e.getKey());
            } else if (n.isArray()) {
                if (!n.isEmpty()) walkFirstElements(n.get(0), path + "[0]");
            } else if (!n.isNull()) {
                firstElementPaths.computeIfAbsent(path, PathAcc::new).add(n);
            }
        }

        /** Every leaf, arrays as {@code [*]}: per-path cardinality for the generator's value pools. */
        private void walkLeaves(JsonNode n, String path) {
            if (n.isObject()) {
                for (Map.Entry<String, JsonNode> e : n.properties()) walkLeaves(e.getValue(), path + "." + e.getKey());
            } else if (n.isArray()) {
                for (JsonNode e : n) walkLeaves(e, path + "[*]");
            } else if (!n.isNull()) {
                leafPaths.computeIfAbsent(path, PathAcc::new).add(n);
            }
        }

        double spanDays() {
            long span = Math.max(maxTs - minTs, Duration.ofHours(1).toMillis());
            return span / (double) Duration.ofDays(1).toMillis();
        }

        List<Candidate> candidates() {
            Set<String> entityPaths = new HashSet<>(index.entityIdPaths());
            return firstElementPaths.values().stream()
                    .filter(p -> !entityPaths.contains(p.path) && JsonPaths.depth(p.path) <= MAX_INDEX_DEPTH)
                    .map(p -> new Candidate(p.path, p.dominantType(), round(p.present / (double) total, 6),
                            (int) Math.round(p.counts.size() / spanDays()), p.capped))
                    .sorted(Comparator.comparing(Candidate::presentShare).reversed().thenComparing(Candidate::path))
                    .toList();
        }

        /** The configured indexed field of that type, else the auto pick (see {@link #autoPick}). */
        FieldStatsChoice chosen(String type) {
            for (FixtureIndex.IndexedField f : index.indexedFields() == null ? List.<FixtureIndex.IndexedField>of() : index.indexedFields()) {
                if (f.type().equalsIgnoreCase(type) && "value".equalsIgnoreCase(f.source())) {
                    return new FieldStatsChoice(f.expression(), firstElementPaths.get(f.expression()));
                }
            }
            Candidate c = autoPick(type);
            return c == null ? null : new FieldStatsChoice(c.path(), firstElementPaths.get(c.path()));
        }

        /**
         * string: 10–1000 distinct values a day, the most present (ties: more distinct); long: not a fixture id, present
         * in at least 20 % of messages, the most distinct (ties: more present).
         */
        Candidate autoPick(String type) {
            List<Candidate> cs = candidates().stream().filter(c -> c.type().equals(type)).toList();
            if (type.equals("string")) {
                return cs.stream().filter(c -> c.distinctPerDay() >= 10 && c.distinctPerDay() <= 1000)
                        .max(Comparator.comparing(Candidate::presentShare).thenComparing(Candidate::distinctPerDay))
                        .orElse(null);
            }
            return cs.stream().filter(c -> c.presentShare() >= 0.2 && !c.path().toLowerCase().contains("fixtureid"))
                    .max(Comparator.comparing(Candidate::distinctPerDay).thenComparing(Candidate::presentShare))
                    .orElse(null);
        }

        ShapeProfile.FieldStats fieldStats(FieldStatsChoice choice, String type) {
            if (choice == null) return null;
            PathAcc p = choice.acc();
            if (p == null) return new ShapeProfile.FieldStats(choice.path(), type, 0, 0, new double[0]);
            double[] top = p.counts.values().stream().sorted(Comparator.reverseOrder()).limit(TOP_SHARES)
                    .mapToDouble(c -> round(c / (double) p.present, 6)).toArray();
            return new ShapeProfile.FieldStats(choice.path(), type, round(p.present / (double) total, 6),
                    (int) Math.round(p.counts.size() / spanDays()), top);
        }

        ShapeProfile profile() {
            List<ShapeProfile.TypeShape> shapes = types.values().stream()
                    .sorted(Comparator.comparingLong((TypeAcc t) -> t.count).reversed().thenComparing(t -> t.label))
                    .map(t -> new ShapeProfile.TypeShape(t.label, round(t.count / (double) total, 6),
                            t.skeleton.render(), percentiles(t.sizes), t.entityPath))
                    .toList();
            List<Integer> bursts = new ArrayList<>();
            for (List<Long> times : entityTimes.values()) {
                times.sort(null);
                int run = 1;
                for (int i = 1; i < times.size(); i++) {
                    if (times.get(i) - times.get(i - 1) <= BURST_GAP.toMillis()) {
                        run++;
                    } else {
                        bursts.add(run);
                        run = 1;
                    }
                }
                bursts.add(run);
            }
            double mean = bursts.stream().mapToInt(Integer::intValue).average().orElse(1);
            double var = bursts.stream().mapToDouble(b -> (b - mean) * (b - mean)).average().orElse(0);
            int buckets = 0;
            for (int b : bursts) buckets = Math.max(buckets, bucketOf(b) + 1);
            double[] burstShares = new double[buckets];
            for (int b : bursts) burstShares[bucketOf(b)]++;
            for (int k = 0; k < buckets; k++) burstShares[k] = round(burstShares[k] / bursts.size(), 6);
            double active = entitiesPerMinute.values().stream().mapToInt(Set::size).average().orElse(0);
            List<ShapeProfile.HeaderShape> hs = headers.entrySet().stream()
                    .map(e -> new ShapeProfile.HeaderShape(e.getKey(), e.getValue()[1] == 0 ? "long" : "string",
                            round(e.getValue()[0] / (double) total, 6)))
                    .toList();
            Map<String, ShapeProfile.LeafStats> leaves = new TreeMap<>();
            for (PathAcc p : leafPaths.values()) {
                leaves.put(p.path, new ShapeProfile.LeafStats((int) Math.max(1, Math.round(p.counts.size() / spanDays())),
                        (int) Math.round(p.chars / (double) Math.max(1, p.stringValues)),
                        Math.round(p.present / spanDays())));
            }
            return new ShapeProfile(shapes, maxPartition + 1, round(mean, 3), round(Math.sqrt(var), 3), burstShares,
                    (int) Math.round(entityTimes.size() / spanDays()), round(total / spanDays(), 1), round(active, 3),
                    entityMessages == 0 ? 0 : round(keyIsEntity / (double) entityMessages, 6), hs,
                    fieldStats(chosen("string"), "string"), fieldStats(chosen("long"), "long"), leaves,
                    "Derived by ShapeProfiler from " + total + " messages over " + round(spanDays(), 3) + " days."
                            + " Rows of this topic have NULL message_type: a message's type is the label of the first"
                            + " matcher (bench/fixture-index.yml) whose JSON path is present, '" + UNMATCHED + "' if none."
                            + " Skeletons hold type names only; arrays hold one merged element skeleton.");
        }
    }

    record FieldStatsChoice(String path, PathAcc acc) {}

    static final class TypeAcc {
        final String label;
        final Skeleton skeleton = new Skeleton();
        final IntList sizes = new IntList();
        String entityPath;
        long count;

        TypeAcc(String label) { this.label = label; }
    }

    /** Value counts of one path; values are held only while profiling, the profile keeps counts. */
    static final class PathAcc {
        final String path;
        final Map<String, Integer> counts = new HashMap<>();
        final Map<String, Integer> typeCounts = new HashMap<>();
        long present;
        long chars;
        long stringValues;
        boolean capped;

        PathAcc(String path) { this.path = path; }

        void add(JsonNode n) {
            present++;
            String type = typeName(n);
            typeCounts.merge(type, 1, Integer::sum);
            String v = n.asString();
            if (n.isString()) {
                chars += v.length();
                stringValues++;
            }
            if (counts.size() < DISTINCT_CAP || counts.containsKey(v)) {
                counts.merge(v, 1, Integer::sum);
            } else {
                capped = true;
            }
        }

        String dominantType() {
            return typeCounts.entrySet().stream().max(Map.Entry.comparingByValue()).map(Map.Entry::getKey).orElse("null");
        }
    }

    /** A merged skeleton node: type counts, object fields, one array element. */
    static final class Skeleton {
        final Map<String, Integer> typeCounts = new HashMap<>();
        final Map<String, Skeleton> fields = new LinkedHashMap<>();
        Skeleton element;

        void merge(JsonNode n) {
            String type = typeName(n);
            typeCounts.merge(type, 1, Integer::sum);
            if (n.isObject()) {
                for (Map.Entry<String, JsonNode> e : n.properties()) {
                    fields.computeIfAbsent(e.getKey(), k -> new Skeleton()).merge(e.getValue());
                }
            } else if (n.isArray()) {
                if (element == null) element = new Skeleton();
                for (JsonNode e : n) element.merge(e);
            }
        }

        JsonNode render() {
            String type = typeCounts.entrySet().stream()
                    .filter(e -> !e.getKey().equals("null") || typeCounts.size() == 1)
                    .max(Map.Entry.comparingByValue()).map(Map.Entry::getKey).orElse("null");
            JsonNodeFactory f = JsonNodeFactory.instance;
            return switch (type) {
                case "object" -> {
                    ObjectNode o = f.objectNode();
                    fields.forEach((k, v) -> o.set(k, v.render()));
                    yield o;
                }
                case "array" -> {
                    ArrayNode arr = f.arrayNode();
                    if (element != null && !element.typeCounts.isEmpty()) arr.add(element.render());
                    yield arr;
                }
                default -> f.stringNode(type);
            };
        }
    }

    /** Burst size bucket: 0 for 1, b for 2^(b-1)+1 .. 2^b. */
    static int bucketOf(int size) {
        return size <= 1 ? 0 : 32 - Integer.numberOfLeadingZeros(size - 1);
    }

    static String typeName(JsonNode n) {
        if (n.isObject()) return "object";
        if (n.isArray()) return "array";
        if (n.isBoolean()) return "bool";
        if (n.isIntegralNumber()) return "long";
        if (n.isNumber()) return "double";
        if (n.isNull()) return "null";
        return "string";
    }

    static boolean isLong(String s) {
        try {
            Long.parseLong(s);
            return true;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    static int[] percentiles(IntList sizes) {
        int[] sorted = sizes.toSortedArray();
        int[] out = new int[ShapeProfile.SIZE_PERCENTILES.length];
        for (int i = 0; i < out.length; i++) {
            if (sorted.length == 0) continue;
            int rank = (int) Math.ceil(ShapeProfile.SIZE_PERCENTILES[i] / 100.0 * sorted.length) - 1;
            out[i] = sorted[Math.clamp(rank, 0, sorted.length - 1)];
        }
        return out;
    }

    static double round(double v, int places) {
        double f = Math.pow(10, places);
        return Math.round(v * f) / f;
    }

    static final class IntList {
        int[] a = new int[16];
        int n;

        void add(int v) {
            if (n == a.length) a = Arrays.copyOf(a, n * 2);
            a[n++] = v;
        }

        int[] toSortedArray() {
            int[] s = Arrays.copyOf(a, n);
            Arrays.sort(s);
            return s;
        }
    }
}
