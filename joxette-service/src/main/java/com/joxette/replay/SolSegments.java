package com.joxette.replay;

import com.sol.engine.Schedule;
import com.sol.engine.SolOperation;
import com.sol.engine.SolOperation.PatternElement;
import com.sol.engine.SolResult;
import com.joxette.sol.SolResultMapper.RecordId;
import com.sol.model.Event;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Per-pattern-element segments of one matched sequence, with recorded ("original") and
 * replayed time. Pure: no I/O. Replayed time is {@link Schedule#of}, the same function the
 * replay uses, so the preview cannot disagree with it.
 */
public final class SolSegments {

    private SolSegments() {}

    /**
     * One run of post-pipeline events. {@code kind} is {@code prefix|tag|gap|suffix};
     * {@code from}/{@code to} index the post-pipeline events; {@code element} is the pattern
     * index (null for prefix/suffix).
     */
    public record Segment(String kind, String label, Integer element, int from, int to, int count,
                          Instant firstTs, Instant lastTs, long originalMs, long replayedMs) {}

    /**
     * One tag or gap span of a later {@code match split} occurrence ({@code occurrence} ≥ 1; occurrence 0 is
     * the {@link Timed#segments()}). {@code from}/{@code to} index the post-pipeline events.
     */
    public record Occurrence(int occurrence, String kind, String label, int element, int from, int to) {}

    public record Timed(List<Segment> segments, List<Instant> timestamps,
                        long originalTotalMs, long replayedTotalMs, Schedule schedule) {}

    /** The pattern of a match / match split operation. */
    public static List<PatternElement> patternOf(SolOperation op) {
        return switch (op) {
            case SolOperation.MatchOp m -> m.pattern();
            case SolOperation.MatchSplitOp m -> m.pattern();
            default -> List.of();
        };
    }

    public static Timed compute(List<EntityRecord> original, SolResult result,
                                List<PatternElement> pattern, double speed) {
        List<Event> events = result.sequence().events();
        Schedule schedule = Schedule.of(events, speed);
        List<Instant> timestamps = events.stream().map(Event::ts).toList();

        long originalTotal = original.size() < 2 ? 0
                : Math.max(0, Duration.between(original.get(0).timestamp(),
                        original.get(original.size() - 1).timestamp()).toMillis());
        long replayedTotal = schedule.total().toMillis();

        if (!result.matched() || result.elementSpans().isEmpty()) {
            return new Timed(List.of(), timestamps, originalTotal, replayedTotal, schedule);
        }

        // recorded gap per original record, keyed by position
        Map<RecordId, Long> gaps = new HashMap<>();
        for (int i = 0; i < original.size(); i++) {
            EntityRecord r = original.get(i);
            long gap = i == 0 ? 0 : Math.max(0,
                    Duration.between(original.get(i - 1).timestamp(), r.timestamp()).toMillis());
            gaps.put(RecordId.of(r), gap);
        }
        long[] orig = new long[events.size()];
        for (int i = 0; i < events.size(); i++) {
            RecordId id = RecordId.of(events.get(i));
            if (id != null) orig[i] = gaps.getOrDefault(id, 0L);
        }

        List<SolResult.ElementSpan> spans = result.elementSpans().stream()
                .filter(s -> s.element() >= 0 && s.element() < pattern.size()
                        && !pattern.get(s.element()).isStartAnchor() && !pattern.get(s.element()).isEndAnchor())
                .sorted(java.util.Comparator.comparingInt(SolResult.ElementSpan::element))
                .toList();
        List<Segment> out = new ArrayList<>();
        if (spans.isEmpty()) return new Timed(out, timestamps, originalTotal, replayedTotal, schedule);

        int n = events.size();
        int firstFrom = clamp(spans.get(0).from(), n);
        add(out, "prefix", null, null, 0, firstFrom, events, orig, schedule);
        for (var s : spans) {
            PatternElement el = pattern.get(s.element());
            add(out, kind(el), label(el), s.element(), clamp(s.from(), n), clamp(s.to(), n),
                    events, orig, schedule);
        }
        int lastTo = clamp(spans.get(spans.size() - 1).to(), n);
        add(out, "suffix", null, null, lastTo, n, events, orig, schedule);
        return new Timed(out, timestamps, originalTotal, replayedTotal, schedule);
    }

    /**
     * The tag and gap spans of every surviving {@code match split} occurrence after the first, in occurrence then
     * element order; anchors and empty spans are skipped. Empty unless the last match was a {@code match split}.
     */
    public static List<Occurrence> occurrences(SolResult result, List<PatternElement> pattern) {
        int n = result.sequence().events().size();
        List<List<SolResult.ElementSpan>> all = result.occurrenceSpans();
        List<Occurrence> out = new ArrayList<>();
        for (int k = 1; k < all.size(); k++) {
            for (SolResult.ElementSpan s : all.get(k).stream()
                    .sorted(java.util.Comparator.comparingInt(SolResult.ElementSpan::element)).toList()) {
                if (s.element() < 0 || s.element() >= pattern.size()) continue;
                PatternElement el = pattern.get(s.element());
                int from = clamp(s.from(), n), to = clamp(s.to(), n);
                if (el.isStartAnchor() || el.isEndAnchor() || to <= from) continue;
                out.add(new Occurrence(k, kind(el), label(el), s.element(), from, to));
            }
        }
        return out;
    }

    private static boolean isTag(PatternElement el) {
        return el.tagName() != null || el.eventNames().size() == 1 && el.excluded().isEmpty();
    }

    private static String kind(PatternElement el) { return isTag(el) ? "tag" : "gap"; }

    private static String label(PatternElement el) {
        return el.tagName() != null ? el.tagName() : isTag(el) ? el.eventNames().get(0) : null;
    }

    private static void add(List<Segment> out, String kind, String label, Integer element, int from, int to,
                            List<Event> events, long[] orig, Schedule schedule) {
        if (to <= from) return;
        long o = 0, r = 0;
        for (int i = from; i < to; i++) {
            o += orig[i];
            r += schedule.waits().get(i).toMillis();
        }
        out.add(new Segment(kind, label, element, from, to, to - from,
                events.get(from).ts(), events.get(to - 1).ts(), o, r));
    }

    private static int clamp(int v, int n) { return Math.max(0, Math.min(v, n)); }
}
