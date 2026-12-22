package com.joxette.replay;

import com.joxette.replay.SolMatchService.ModelRow;
import com.joxette.replay.SolMatchService.NextEvents;
import com.joxette.sol.EntityRecordAdapter;
import com.joxette.streams.StreamSequenceLoader.LoadedSequence;
import com.sol.engine.SolEngine;
import com.sol.engine.SolOperation;
import com.sol.engine.SolOperation.PatternElement;
import com.sol.engine.SolResult;
import com.sol.model.Event;
import com.sol.model.Sequence;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * One page's raw contributions to a SOL preview scan, in scan order. {@link #merge} of the partials of consecutive
 * pages gives exactly what one scan over all their sequences gives: sums and counts add, per-slot durations and
 * next-event counts pool, and the sunburst is rebuilt by replaying every partial's adds in order, so node ids match.
 *
 * <p>{@code matchOperation}/{@code pattern} are the last values this page saw (-1 / empty when no sequence reached a
 * match operation); {@code matchedIds}/{@code unmatchedIds} are the scanned entities by outcome, in scan order.
 * {@code reachCounts.get(n)} is the number of scanned sequences whose {@link SolResult#reachedElements()} is {@code n}.
 *
 * <p>{@code units} are what {@link SolGroups} groups, in scan order: the split pieces, or whole sequences, that
 * {@link SolGroups.Shape#unitOps} leaves with events. {@code emptied} counts the scanned entities it leaves with none.
 * Everything else comes from the program as written.
 */
public record SolScanPartial(int scanned, int matched, long originalMs, long replayedMs, int matchOperation,
                             List<PatternElement> pattern, List<Integer> reachCounts, List<SlotDuration> slots,
                             List<NextCount> next,
                             List<SunburstAdd> sunburst, List<String> matchedIds, List<String> unmatchedIds,
                             List<Unit> units, int emptied) {

    public SolScanPartial {
        pattern = List.copyOf(pattern);
        reachCounts = List.copyOf(reachCounts);
        slots = List.copyOf(slots);
        next = List.copyOf(next);
        sunburst = List.copyOf(sunburst);
        matchedIds = List.copyOf(matchedIds);
        unmatchedIds = List.copyOf(unmatchedIds);
        units = List.copyOf(units);
    }

    /**
     * One counted unit of the table: a split piece, or a whole sequence. {@code fields} are its sequence dims without
     * {@code entity_id} and hidden {@code #} keys; values are String, Boolean, Number, {@link Duration} or null.
     */
    public record Unit(Map<String, Object> fields, boolean matched, long originalMs, long replayedMs) {
        public Unit {
            fields = Collections.unmodifiableMap(new LinkedHashMap<>(fields)); // Map.copyOf rejects null values
        }
    }

    /** Longer text values are cut to this many characters plus {@code …}. */
    private static final int MAX_TEXT_CHARS = 500;

    /** One matched segment's recorded time; slot 0 = prefix, element + 1, {@link Integer#MAX_VALUE} = suffix. */
    public record SlotDuration(int slot, long ms) {}

    /** How often {@code following} came after {@code event} inside pattern {@code element}'s segment. */
    public record NextCount(int element, String event, String following, int count) {}

    /** One matched sequence's sunburst paths and totals, as given to {@link SolSunburst.Builder}. */
    public record SunburstAdd(List<SolSunburst.Step> replayed, List<SolSunburst.Step> recorded, long originalMs,
                              long replayedMs) {
        public SunburstAdd {
            replayed = List.copyOf(replayed);
            recorded = List.copyOf(recorded);
        }
    }

    /** Totals over merged partials; {@code sunburst} is unbuilt so callers can find example paths in it. */
    public record Merged(int total, int matched, long originalMs, long replayedMs, int matchOperation,
                         List<PatternElement> pattern, List<ModelRow> model, List<NextEvents> next,
                         SolSunburst.Builder sunburst) {}

    /** Runs {@code ops} over each non-empty sequence, in order. Empty sequences are skipped and not counted. */
    public static SolScanPartial scan(List<LoadedSequence> sequences, List<SolOperation> ops, double speed) {
        int scanned = 0;
        int matched = 0;
        long originalMs = 0;
        long replayedMs = 0;
        int matchOp = -1;
        List<PatternElement> pattern = List.of();
        List<Integer> reachCounts = new ArrayList<>();
        List<SlotDuration> slots = new ArrayList<>();
        // element -> event -> following event -> count
        Map<Integer, Map<String, Map<String, Integer>>> nextCounts = new TreeMap<>();
        List<SunburstAdd> adds = new ArrayList<>();
        List<String> matchedIds = new ArrayList<>();
        List<String> unmatchedIds = new ArrayList<>();
        SolGroups.Shape shape = SolGroups.Shape.of(ops);
        boolean split = ops.stream().anyMatch(op -> op instanceof SolOperation.MatchSplitOp);
        List<Unit> units = new ArrayList<>();
        int emptied = 0;

        for (LoadedSequence loaded : sequences) {
            List<EntityRecord> records = loaded.records();
            if (records.isEmpty()) continue;
            scanned++;

            Sequence sequence = EntityRecordAdapter.toSequence(loaded.entityId(), records, loaded.ixDims());
            SolResult result = SolEngine.execute(ops, sequence);
            addAt(reachCounts, result.reachedElements(), 1);
            if (result.matchOperation() >= 0) {
                matchOp = result.matchOperation();
                pattern = SolSegments.patternOf(ops.get(matchOp));
            }
            SolSegments.Timed timed = SolSegments.compute(records, result, pattern, speed);
            if (result.matched()) {
                matched++;
                originalMs += timed.originalTotalMs();
                replayedMs += timed.replayedTotalMs();
                List<Event> evs = result.sequence().events();
                for (SolSegments.Segment seg : timed.segments()) {
                    if (seg.element() != null) {
                        for (int k = seg.from(); k < seg.to() && k < evs.size(); k++) {
                            String following = k + 1 < evs.size() ? evs.get(k + 1).name() : "(end)";
                            nextCounts.computeIfAbsent(seg.element(), x -> new TreeMap<>())
                                    .computeIfAbsent(evs.get(k).name(), x -> new TreeMap<>())
                                    .merge(following, 1, Integer::sum);
                        }
                    }
                    int slot = switch (seg.kind()) {
                        case "prefix" -> 0;
                        case "suffix" -> Integer.MAX_VALUE;
                        default -> seg.element() + 1;
                    };
                    slots.add(new SlotDuration(slot, seg.originalMs()));
                }
                SolMatchService.Paths paths = SolMatchService.paths(result, timed, records, sequence);
                adds.add(new SunburstAdd(paths.replayed(), paths.recorded(), timed.originalTotalMs(),
                        timed.replayedTotalMs()));
                matchedIds.add(loaded.entityId());
            } else {
                unmatchedIds.add(loaded.entityId());
            }

            // Without a split there is one sequence: if it matched and still has events, the skipped filter passed and
            // the run without it is the same. One left empty may have been removed by that filter.
            boolean sameRun = !shape.matchedFilterSkipped()
                    || !split && result.matched() && !result.sequence().events().isEmpty();
            int before = units.size();
            if (sameRun) {
                addUnits(units, shape, records, result, timed);
            } else {
                // The first run changed its sequence's events, so this one needs its own.
                SolResult unitResult = SolEngine.execute(shape.unitOps(),
                        EntityRecordAdapter.toSequence(loaded.entityId(), records, loaded.ixDims()));
                addUnits(units, shape, records, unitResult,
                        SolSegments.compute(records, unitResult, pattern, speed));
            }
            if (units.size() == before) emptied++;
        }

        List<NextCount> next = new ArrayList<>();
        nextCounts.forEach((element, byEvent) -> byEvent.forEach((event, byFollowing) ->
                byFollowing.forEach((following, count) -> next.add(new NextCount(element, event, following, count)))));
        return new SolScanPartial(scanned, matched, originalMs, replayedMs, matchOp, pattern, reachCounts, slots,
                next, adds, matchedIds, unmatchedIds, units, emptied);
    }

    /** Adds {@code result}'s pieces that have events; a split program's pieces are timed on their own. */
    private static void addUnits(List<Unit> units, SolGroups.Shape shape, List<EntityRecord> records, SolResult result,
                                 SolSegments.Timed timed) {
        List<Integer> sources = shape.pieces() ? SolMatchService.fullSources(result, records) : List.of();
        for (SolResult.Piece piece : result.pieces()) {
            if (piece.to() <= piece.from()) continue;
            long originalMs = timed.originalTotalMs();
            long replayedMs = timed.replayedTotalMs();
            if (shape.pieces()) {
                originalMs = recordedMs(records, sources.subList(piece.from(), piece.to()));
                List<Duration> offsets = timed.schedule().offsets();
                replayedMs = offsets.get(piece.to() - 1).minus(offsets.get(piece.from())).toMillis();
            }
            units.add(new Unit(fieldsOf(piece.dims()), piece.matched(), originalMs, replayedMs));
        }
    }

    /** Time from the first to the last of {@code sources} (record indices, null = no record); 0 with fewer than two. */
    private static long recordedMs(List<EntityRecord> records, List<Integer> sources) {
        Integer first = null;
        Integer last = null;
        for (Integer s : sources) {
            if (s == null) continue;
            if (first == null) first = s;
            last = s;
        }
        return first == null ? 0 : Math.max(0,
                Duration.between(records.get(first).timestamp(), records.get(last).timestamp()).toMillis());
    }

    /** {@code dims} as {@link Unit#fields()}: numbers, booleans and durations as they are, anything else as text. */
    private static Map<String, Object> fieldsOf(Map<String, Object> dims) {
        Map<String, Object> out = new LinkedHashMap<>();
        dims.forEach((name, value) -> {
            if (SolGroups.hidden(name)) return;
            out.put(name, value == null || value instanceof Number || value instanceof Boolean
                    || value instanceof Duration ? value : cut(value.toString()));
        });
        return out;
    }

    /** {@code text} cut to {@value #MAX_TEXT_CHARS} characters, one fewer rather than half a surrogate pair. */
    private static String cut(String text) {
        if (text.length() <= MAX_TEXT_CHARS) return text;
        int end = Character.isHighSurrogate(text.charAt(MAX_TEXT_CHARS - 1)) ? MAX_TEXT_CHARS - 1 : MAX_TEXT_CHARS;
        return text.substring(0, end) + "…";
    }

    /** Merges consecutive pages' partials, first page first. */
    public static Merged merge(List<SolScanPartial> pagesInOrder) {
        int total = 0;
        int matched = 0;
        long originalMs = 0;
        long replayedMs = 0;
        int matchOp = -1;
        List<PatternElement> pattern = List.of();
        List<Integer> reachCounts = new ArrayList<>();
        Map<Integer, List<Long>> slotMs = new TreeMap<>();
        Map<Integer, Map<String, Map<String, Integer>>> nextCounts = new TreeMap<>();
        SolSunburst.Builder sunburst = new SolSunburst.Builder();

        for (SolScanPartial p : pagesInOrder) {
            total += p.scanned();
            matched += p.matched();
            originalMs += p.originalMs();
            replayedMs += p.replayedMs();
            if (p.matchOperation() >= 0) {
                matchOp = p.matchOperation();
                pattern = p.pattern();
            }
            for (int i = 0; i < p.reachCounts().size(); i++) addAt(reachCounts, i, p.reachCounts().get(i));
            for (SlotDuration s : p.slots()) slotMs.computeIfAbsent(s.slot(), k -> new ArrayList<>()).add(s.ms());
            for (NextCount n : p.next()) {
                nextCounts.computeIfAbsent(n.element(), x -> new TreeMap<>())
                        .computeIfAbsent(n.event(), x -> new TreeMap<>())
                        .merge(n.following(), n.count(), Integer::sum);
            }
            for (SunburstAdd a : p.sunburst()) {
                sunburst.addReplayed(a.replayed(), a.originalMs(), a.replayedMs());
                sunburst.addRecorded(a.recorded(), a.originalMs());
            }
        }
        return new Merged(total, matched, originalMs, replayedMs, matchOp, pattern,
                SolMatchService.buildModel(pattern, total, matched, reachCounts, slotMs), SolMatchService.buildNext(nextCounts),
                sunburst);
    }

    /** Adds {@code n} at {@code index}, growing the list with zeros as needed. */
    private static void addAt(List<Integer> counts, int index, int n) {
        while (counts.size() <= index) counts.add(0);
        counts.set(index, counts.get(index) + n);
    }
}
