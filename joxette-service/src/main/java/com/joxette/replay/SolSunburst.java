package com.joxette.replay;

import com.joxette.replay.SolMatchService.RecordedEvent;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Prefix trees of matched sessions, one over the replayed (post-SOL) sequences and one over the
 * recorded ones, for the sunburst chart. Pure: no I/O.
 */
public final class SolSunburst {

    public static final int MAX_DEPTH = 12;
    /**
     * Narrowest arc kept, in degrees. Must match the client's {@code MIN_ARC_RAD} (0.5°,
     * {@code ui/src/components/stream/sunburstLayout.ts}): a child thinner than that at the
     * full circle is never drawn, so it is pruned from the payload.
     */
    static final double MIN_ARC_DEG = 0.5;
    private static final String GAP_NAME = "\u22EF";

    private SolSunburst() {}

    /** One step of a path. {@code tag} is the label when {@code kind} is {@code tag}, else null. */
    public record Step(String name, String kind, Integer element, String tag,
                       long originalMs, Long replayedMs) {}

    public record Node(int id, String name, String kind, Integer element, int count,
                       long originalMsSum, Long replayedMsSum, Map<String, Integer> reaches,
                       List<Node> children) {}

    public record Trees(Node replayed, Node recorded) {}

    /** Steps of the replayed (post-SOL) sequence: prefix/suffix events one each, each element one. */
    public static List<Step> replayedSteps(List<String> events, List<Instant> timestamps,
                                           List<SolSegments.Segment> segments, List<Long> offsetsMs,
                                           Instant sessionStart) {
        List<Step> out = new ArrayList<>();
        for (SolSegments.Segment seg : segments) {
            int to = Math.min(seg.to(), events.size());
            if (isElement(seg)) {
                if (to <= seg.from()) continue;
                out.add(new Step(elementName(seg), seg.kind(), seg.element(),
                        "tag".equals(seg.kind()) ? seg.label() : null,
                        since(sessionStart, timestamps.get(to - 1)), offsetsMs.get(to - 1)));
            } else {
                for (int i = seg.from(); i < to; i++) {
                    out.add(new Step(events.get(i), "event", null, null,
                            since(sessionStart, timestamps.get(i)), offsetsMs.get(i)));
                }
            }
        }
        return out;
    }

    /** Steps of the recorded sequence; runs mapping into one element segment fold into its node. */
    public static List<Step> recordedSteps(List<RecordedEvent> recorded, List<Integer> sources,
                                           List<SolSegments.Segment> segments) {
        if (recorded.isEmpty()) return List.of();
        Instant start = recorded.get(0).ts();
        // recorded index -> element segment index holding its first reshaped copy
        Map<Integer, Integer> segOf = new java.util.HashMap<>();
        java.util.Set<Integer> seen = new java.util.HashSet<>();
        for (int i = 0; i < sources.size(); i++) {
            Integer j = sources.get(i);
            if (j == null || !seen.add(j)) continue;
            for (int s = 0; s < segments.size(); s++) {
                SolSegments.Segment seg = segments.get(s);
                if (i >= seg.from() && i < seg.to()) {
                    if (isElement(seg)) segOf.put(j, s);
                    break;
                }
            }
        }
        List<Step> out = new ArrayList<>();
        int j = 0;
        while (j < recorded.size()) {
            Integer s = segOf.get(j);
            if (s == null) {
                RecordedEvent r = recorded.get(j);
                out.add(new Step(r.event(), "event", null, null, since(start, r.ts()), null));
                j++;
            } else {
                int end = j;
                while (end + 1 < recorded.size() && s.equals(segOf.get(end + 1))) end++;
                SolSegments.Segment seg = segments.get(s);
                out.add(new Step(elementName(seg), seg.kind(), seg.element(),
                        "tag".equals(seg.kind()) ? seg.label() : null,
                        since(start, recorded.get(end).ts()), null));
                j = end + 1;
            }
        }
        return out;
    }

    private static boolean isElement(SolSegments.Segment seg) {
        return "tag".equals(seg.kind()) || "gap".equals(seg.kind());
    }

    private static String elementName(SolSegments.Segment seg) {
        return "gap".equals(seg.kind()) || seg.label() == null ? GAP_NAME : seg.label();
    }

    private static long since(Instant start, Instant ts) {
        return Math.max(0, Duration.between(start, ts).toMillis());
    }

    /** Accumulates paths into two trees. */
    public static final class Builder {
        private final MNode replayed = new MNode(0, "", "root", null);
        private final MNode recorded = new MNode(0, "", "root", null);
        private int replayedIds = 0;
        private int recordedIds = 0;

        /**
         * Adds one matched sequence's replayed path; the root's sums add the sequence's totals.
         * Node ids along the path, root excluded, at most {@link #MAX_DEPTH}.
         */
        public List<Integer> addReplayed(List<Step> steps, long originalTotalMs, long replayedTotalMs) {
            return add(replayed, steps, originalTotalMs, replayedTotalMs, () -> ++replayedIds);
        }

        /** As {@link #addReplayed}, for the recorded path; the recorded tree has no replayed time. */
        public List<Integer> addRecorded(List<Step> steps, long originalTotalMs) {
            return add(recorded, steps, originalTotalMs, null, () -> ++recordedIds);
        }

        /**
         * Node ids along {@code steps} in the replayed tree without counting it: the path stops before the first step
         * no added sequence took.
         */
        public List<Integer> findReplayed(List<Step> steps) {
            return find(replayed, steps);
        }

        /** As {@link #findReplayed}, in the recorded tree. */
        public List<Integer> findRecorded(List<Step> steps) {
            return find(recorded, steps);
        }

        private static List<Integer> find(MNode root, List<Step> steps) {
            List<Integer> ids = new ArrayList<>();
            MNode cur = root;
            for (int i = 0; i < steps.size() && i < MAX_DEPTH; i++) {
                cur = cur.children.get(key(steps.get(i)));
                if (cur == null) break;
                ids.add(cur.id);
            }
            return ids;
        }

        private static String key(Step s) {
            return s.kind() + "|" + s.name() + "|" + s.element();
        }

        private Set<Integer> keptReplayed;
        private Set<Integer> keptRecorded;

        /**
         * Freezes both trees, pruning every child (with its subtree) whose count is below
         * {@link #minCount} of its tree's root count. Parents keep their counts.
         */
        public Trees build() {
            keptReplayed = new java.util.HashSet<>();
            keptRecorded = new java.util.HashSet<>();
            return new Trees(replayed.freeze(true, minCount(replayed.count), keptReplayed),
                    recorded.freeze(false, minCount(recorded.count), keptRecorded));
        }

        /** A replayed path cut after its last node kept by {@link #build}. */
        public List<Integer> keptReplayed(List<Integer> path) {
            return kept(path, keptReplayed);
        }

        /** A recorded path cut after its last node kept by {@link #build}. */
        public List<Integer> keptRecorded(List<Integer> path) {
            return kept(path, keptRecorded);
        }

        private static List<Integer> kept(List<Integer> path, Set<Integer> kept) {
            if (kept == null) throw new IllegalStateException("build() first");
            int n = 0;
            while (n < path.size() && kept.contains(path.get(n))) n++;
            return n == path.size() ? path : List.copyOf(path.subList(0, n));
        }

        private static List<Integer> add(MNode root, List<Step> steps, long originalTotalMs, Long replayedTotalMs,
                                         java.util.function.IntSupplier nextId) {
            // suffix sets of tag labels: tags at or after each position
            int n = steps.size();
            List<Set<String>> after = new ArrayList<>(n + 1);
            for (int i = 0; i <= n; i++) after.add(null);
            Set<String> run = new LinkedHashSet<>();
            after.set(n, run);
            for (int i = n - 1; i >= 0; i--) {
                run = new LinkedHashSet<>(run);
                if (steps.get(i).tag() != null) run.add(steps.get(i).tag());
                after.set(i, run);
            }
            root.hit(originalTotalMs, replayedTotalMs, after.get(0));
            List<Integer> ids = new ArrayList<>();
            MNode cur = root;
            for (int i = 0; i < n && i < MAX_DEPTH; i++) {
                Step s = steps.get(i);
                String key = key(s);
                MNode child = cur.children.get(key);
                if (child == null) {
                    child = new MNode(nextId.getAsInt(), s.name(), s.kind(), s.element());
                    cur.children.put(key, child);
                }
                child.hit(s.originalMs(), s.replayedMs(), after.get(i));
                ids.add(child.id);
                cur = child;
            }
            return ids;
        }
    }

    /** Smallest count kept: {@code max(1, ceil(rootCount × MIN_ARC_DEG / 360))}. */
    static int minCount(int rootCount) {
        return Math.max(1, (int) Math.ceil(rootCount * MIN_ARC_DEG / 360.0));
    }

    private static final class MNode {
        final int id;
        final String name, kind;
        final Integer element;
        int count;
        long originalMsSum;
        long replayedMsSum;
        final Map<String, Integer> reaches = new TreeMap<>();
        final Map<String, MNode> children = new LinkedHashMap<>();

        MNode(int id, String name, String kind, Integer element) {
            this.id = id; this.name = name; this.kind = kind; this.element = element;
        }

        void hit(long originalMs, Long replayedMs, Set<String> tags) {
            count++;
            originalMsSum += originalMs;
            if (replayedMs != null) replayedMsSum += replayedMs;
            for (String t : tags) reaches.merge(t, 1, Integer::sum);
        }

        Node freeze(boolean timed, int minCount, Set<Integer> kept) {
            kept.add(id);
            List<Node> kids = new ArrayList<>(children.size());
            for (MNode c : children.values()) {
                if (c.count >= minCount) kids.add(c.freeze(timed, minCount, kept));
            }
            // Sorted by tag name, so the payload is stable.
            return new Node(id, name, kind, element, count, originalMsSum,
                    timed ? replayedMsSum : null, Collections.unmodifiableMap(new TreeMap<>(reaches)), List.copyOf(kids));
        }
    }
}
