package com.sol.engine;

import com.sol.engine.MatchEngine.MatchOccurrence;
import com.sol.engine.SolOperation.*;
import com.sol.expr.EvalContext;
import com.sol.expr.ExpressionEvaluator;
import com.sol.model.Event;
import com.sol.model.Sequence;
import com.sol.model.Tag;

import java.time.Duration;
import java.time.Instant;
import java.util.*;

/**
 * Executes a SOL pipeline (a list of {@link SolOperation}s) against a
 * {@link Sequence}.
 *
 * <p>Each operation is applied in order. The result of each step is the input
 * to the next. Returns a {@link SolResult} containing the final sequence,
 * active tags, match status, and any unexpected nulls.
 */
public final class SolEngine {

    /** Hidden tag names holding element spans; the parser cannot produce {@code #}. */
    private static final String SPAN_PREFIX = "#";
    /** Hidden sequence dim on a {@code match split} occurrence: its element spans, relative to the sub-sequence. */
    private static final String OCCURRENCE_SPANS_DIM = SPAN_PREFIX + "spans";

    private SolEngine() {}

    public static SolResult execute(List<SolOperation> operations, Sequence input) {
        State state = new State(List.of(input), Map.of(), new ArrayList<>());
        // Captured right after each MATCH rather than read off the final MATCHED tag:
        // a later REPLACE can shrink MATCHED to nothing without undoing the match.
        boolean matched = false;
        int matchOperation = -1;
        List<SolResult.ElementSpan> elementSpans = List.of();
        boolean spansHidden = false;
        boolean lastMatchSplit = false;
        recomputeDt(input);

        List<SolResult.ElementSpan> spansOut = new ArrayList<>();
        for (int opIndex = 0; opIndex < operations.size(); opIndex++) {
            SolOperation op = operations.get(opIndex);
            spansOut.clear();
            if (op instanceof MatchOp || op instanceof MatchSplitOp)
                state.sequences().forEach(SolEngine::stripHiddenDims); // a new match replaces earlier occurrences
            state = switch (op) {
                case MatchOp m      -> applyMatch(m, state, false, spansOut);
                case MatchSplitOp m -> applyMatch(new MatchOp(m.pattern(), m.condition()), state, true, spansOut);
                case FilterOp f     -> applyFilter(f, state);
                case SetOp s        -> applySet(s, state);
                case ReplaceOp r    -> applyReplace(r, state);
                case CombineOp c    -> applyCombine(c, state);
            };
            if (op instanceof MatchOp || op instanceof MatchSplitOp) {
                matched = state.tags().containsKey("MATCHED") && !state.tags().get("MATCHED").isEmpty();
                matchOperation = opIndex;
                lastMatchSplit = op instanceof MatchSplitOp;
                if (op instanceof MatchOp) {
                    // Kept as hidden tags so later operations (replace) remap them with the rest.
                    elementSpans = List.of();
                    spansHidden = true;
                    Map<String, Tag> withSpans = new LinkedHashMap<>(state.tags());
                    for (SolResult.ElementSpan sp : spansOut)
                        withSpans.put(SPAN_PREFIX + sp.element(), new Tag(SPAN_PREFIX + sp.element(), sp.from(), sp.to()));
                    state = new State(state.sequences(), withSpans, state.nulls());
                } else {
                    // match split keeps the first occurrence's spans, original indices
                    elementSpans = List.copyOf(spansOut);
                    spansHidden = false;
                }
            }
            // Drop sequences that were filtered to null
            state = new State(
                    state.sequences().stream().filter(Objects::nonNull).toList(),
                    state.tags(),
                    state.nulls());
            state.sequences().forEach(SolEngine::recomputeDt);
        }

        // Pieces and occurrence spans in merged-sequence indices, read before the merge drops the boundaries.
        List<SolResult.Piece> pieces = new ArrayList<>();
        List<List<SolResult.ElementSpan>> occurrenceSpans = new ArrayList<>();
        boolean splitSurvives = state.sequences().stream().anyMatch(q -> q.dims().containsKey("split_index"));
        int offset = 0;
        Object groupIndex = null;
        for (Sequence seq : state.sequences()) {
            if (seq.dim(OCCURRENCE_SPANS_DIM) instanceof List<?> rel && lastMatchSplit) {
                List<SolResult.ElementSpan> shifted = new ArrayList<>();
                for (Object o : rel) {
                    SolResult.ElementSpan sp = (SolResult.ElementSpan) o;
                    shifted.add(new SolResult.ElementSpan(sp.element(), sp.from() + offset, sp.to() + offset));
                }
                occurrenceSpans.add(List.copyOf(shifted));
            }
            stripHiddenDims(seq);
            Object index = seq.dim("split_index");
            if (splitSurvives && index != null && index.equals(groupIndex) && !pieces.isEmpty()) {
                SolResult.Piece last = pieces.removeLast();
                Map<String, Object> dims = new LinkedHashMap<>(last.dims());
                dims.putAll(seq.dims());
                pieces.add(new SolResult.Piece(last.from(), offset + seq.size(), Collections.unmodifiableMap(dims)));
            } else if (splitSurvives) {
                pieces.add(new SolResult.Piece(offset, offset + seq.size(),
                        Collections.unmodifiableMap(new LinkedHashMap<>(seq.dims()))));
            }
            groupIndex = index;
            offset += seq.size();
        }

        // Collapse multiple sequences (after split+combine) back into one for result.
        // When exactly one sequence remains (e.g. after combine), preserve its dims so
        // that aggregation dimensions set by COMBINE are visible in the result.
        Sequence finalSeq;
        if (state.sequences().isEmpty()) {
            finalSeq = new Sequence(input.id(), List.of(), input.dims());
        } else {
            Map<String, Object> finalDims = state.sequences().size() == 1
                    ? state.sequences().getFirst().dims()
                    : input.dims();
            finalSeq = mergeTo(input.id(), state.sequences(), finalDims);
        }
        recomputeDt(finalSeq);
        stripHiddenDims(finalSeq);
        if (!splitSurvives)
            pieces = List.of(new SolResult.Piece(0, finalSeq.size(),
                    Collections.unmodifiableMap(new LinkedHashMap<>(finalSeq.dims()))));
        if (lastMatchSplit && !occurrenceSpans.isEmpty())
            elementSpans = occurrenceSpans.getFirst();

        Map<String, Tag> visibleTags = new LinkedHashMap<>();
        List<SolResult.ElementSpan> hidden = new ArrayList<>();
        for (var e : state.tags().entrySet()) {
            if (e.getKey().startsWith(SPAN_PREFIX)) {
                hidden.add(new SolResult.ElementSpan(
                        Integer.parseInt(e.getKey().substring(SPAN_PREFIX.length())),
                        e.getValue().from(), e.getValue().to()));
            } else {
                visibleTags.put(e.getKey(), e.getValue());
            }
        }
        if (spansHidden) {
            hidden.sort(java.util.Comparator.comparingInt(SolResult.ElementSpan::element));
            elementSpans = List.copyOf(hidden);
        }

        return new SolResult(finalSeq, visibleTags, matched, List.copyOf(state.nulls()),
                matchOperation, elementSpans, List.copyOf(pieces), List.copyOf(occurrenceSpans));
    }

    // -----------------------------------------------------------------------
    // MATCH / MATCH SPLIT
    // -----------------------------------------------------------------------

    /** {@code spansOut} receives the element spans of the last sequence that matched. */
    private static State applyMatch(MatchOp op, State state, boolean split,
                                    List<SolResult.ElementSpan> spansOut) {
        List<Sequence> out   = new ArrayList<>();
        Map<String, Tag> lastTags = new LinkedHashMap<>();
        List<SolResult.UnexpectedNull> nulls = new ArrayList<>(state.nulls());

        for (Sequence seq : state.sequences()) {
            EvalContext ctx = new EvalContext(seq, new LinkedHashMap<>());

            if (!split) {
                Optional<MatchEngine.MatchResult> match =
                        MatchEngine.findFirstMatch(seq, op.pattern(), op.condition(), 0, ctx);
                nulls.addAll(ctx.unexpectedNulls());
                if (match.isPresent()) {
                    lastTags.putAll(match.get().tags());
                    spansOut.clear();
                    spansOut.addAll(match.get().spans());
                    out.add(seq);
                } else {
                    lastTags.put("MATCHED", new Tag("MATCHED", 0, 0)); // unmatched
                    out.add(seq);
                }
            } else {
                // MATCH SPLIT: split sequence before each occurrence
                List<MatchOccurrence> occurrences = MatchEngine.findAll(seq, op.pattern(), op.condition(), ctx);
                nulls.addAll(ctx.unexpectedNulls());
                if (occurrences.isEmpty()) {
                    out.add(seq);
                } else {
                    spansOut.clear();
                    spansOut.addAll(occurrences.getFirst().spans());
                    int splitCount = occurrences.size();
                    int prev = 0;
                    for (int i = 0; i < splitCount; i++) {
                        MatchOccurrence occ = occurrences.get(i);
                        // sub-sequence up to (but not including) the match start
                        if (occ.startIndex() > prev) {
                            Sequence prefix = subseq(seq, prev, occ.startIndex(),
                                    Map.of("split_index", (long) i, "split_count", (long) splitCount));
                            out.add(prefix);
                        }
                        // the matched sub-sequence
                        List<SolResult.ElementSpan> relative = occ.spans().stream()
                                .map(sp -> new SolResult.ElementSpan(sp.element(),
                                        sp.from() - occ.startIndex(), sp.to() - occ.startIndex()))
                                .toList();
                        Sequence matched = subseq(seq, occ.startIndex(), occ.endIndex(),
                                Map.of("split_index", (long) i, "split_count", (long) splitCount,
                                        OCCURRENCE_SPANS_DIM, relative));
                        out.add(matched);
                        prev = occ.endIndex();
                    }
                    // tail after last match
                    if (prev < seq.size()) {
                        Sequence tail = subseq(seq, prev, seq.size(),
                                Map.of("split_index", (long) splitCount, "split_count", (long) splitCount));
                        out.add(tail);
                    }
                }
            }
        }
        return new State(out, lastTags, nulls);
    }

    // -----------------------------------------------------------------------
    // FILTER
    // -----------------------------------------------------------------------

    private static State applyFilter(FilterOp op, State state) {
        List<Sequence> out = new ArrayList<>();
        List<SolResult.UnexpectedNull> nulls = new ArrayList<>(state.nulls());

        for (Sequence seq : state.sequences()) {
            EvalContext ctx = new EvalContext(seq, state.tags());
            boolean keep = ExpressionEvaluator.evalBoolean(op.condition(), ctx);
            nulls.addAll(ctx.unexpectedNulls());
            if (keep) out.add(seq);
        }
        return new State(out, state.tags(), nulls);
    }

    // -----------------------------------------------------------------------
    // SET
    // -----------------------------------------------------------------------

    private static State applySet(SetOp op, State state) {
        List<SolResult.UnexpectedNull> nulls = new ArrayList<>(state.nulls());

        for (Sequence seq : state.sequences()) {
            EvalContext ctx = new EvalContext(seq, state.tags());
            Object value = ExpressionEvaluator.eval(op.expression(), ctx);
            applySetTarget(op.target(), value, seq, state.tags(), ctx);
            nulls.addAll(ctx.unexpectedNulls());
        }
        return new State(state.sequences(), state.tags(), nulls);
    }

    private static void applySetTarget(String target, Object value, Sequence seq, Map<String, Tag> tags,
                                       EvalContext ctx) {
        // "seq_dim" — sequence-level dimension
        if (!target.contains(".")) {
            seq.setDim(target, value);
            return;
        }
        // "Tag.dim" or "Tag[n:m].dim"
        int dot = target.lastIndexOf('.');
        String tagPart = target.substring(0, dot);
        String dimName = target.substring(dot + 1);

        // resolve tag and optional slice
        String tagName  = tagPart.replaceAll("\\[.*]", "");
        Tag tag = Tag.resolve(tagName, seq, tags);
        if (tag == null) return;

        int from = tag.from(), to = tag.to();
        if (tagPart.contains("[")) {
            String slice = tagPart.replaceAll(".*\\[(.*)\\]", "$1");
            int[] bounds = parseSlice(slice, tag.length());
            from = tag.from() + bounds[0];
            to   = tag.from() + bounds[1];
        }

        if (value instanceof List<?> list) {
            int len = to - from;
            if (list.size() != len) {
                ctx.recordNull("set " + target, "length mismatch");
                return;
            }
            for (int i = 0; i < len; i++)
                setEventDim(seq.get(from + i), dimName, list.get(i), target, ctx);
        } else {
            for (int i = from; i < to; i++)
                setEventDim(seq.get(i), dimName, value, target, ctx);
        }
    }

    /** Writes one event dim; {@code pace} is coerced to a non-negative Duration (null = unset). */
    private static void setEventDim(Event e, String dim, Object value, String target, EvalContext ctx) {
        if (!Event.DIM_PACE.equals(dim)) {
            e.setDim(dim, value);
            return;
        }
        Duration pace = switch (value) {
            case null       -> null;
            case Duration d -> d;
            case Number n   -> Duration.ofMillis(Math.round(n.doubleValue()));
            default         -> {
                ctx.recordNull("set " + target, "pace must be a Duration or a number of milliseconds, got "
                        + value.getClass().getSimpleName());
                yield e.dim(dim) instanceof Duration old ? old : null;
            }
        };
        e.setDim(dim, pace == null || !pace.isNegative() ? pace : Duration.ZERO);
    }

    /** {@code dt[0] = 0}, {@code dt[i] = max(0, ts[i] - ts[i-1])} over the sequence as it stands. */
    private static void recomputeDt(Sequence seq) {
        Instant prev = null;
        for (Event e : seq.events()) {
            Duration dt = prev == null || e.ts() == null ? Duration.ZERO : Duration.between(prev, e.ts());
            e.setDim(Event.DIM_DT, dt.isNegative() ? Duration.ZERO : dt);
            if (e.ts() != null) prev = e.ts();
        }
    }

    // -----------------------------------------------------------------------
    // REPLACE
    // -----------------------------------------------------------------------

    private static State applyReplace(ReplaceOp op, State state) {
        List<SolResult.UnexpectedNull> nulls = new ArrayList<>(state.nulls());
        List<Sequence> out = new ArrayList<>();
        Map<String, Tag> newTags = new LinkedHashMap<>(state.tags());

        for (Sequence seq : state.sequences()) {
            Tag tag = Tag.resolve(op.tagName(), seq, state.tags());
            if (tag == null) { out.add(seq); continue; }

            List<Event> events = new ArrayList<>(seq.events());
            List<Event> replacement = buildReplacement(op, tag, seq, state.tags());

            // Replace the range [tag.from, tag.to) with the replacement events
            List<Event> newEvents = new ArrayList<>();
            newEvents.addAll(events.subList(0, tag.from()));
            newEvents.addAll(replacement);
            newEvents.addAll(events.subList(tag.to(), events.size()));

            Sequence newSeq = new Sequence(seq.id(), newEvents, seq.dims());
            // Apply dim assignments
            EvalContext ctx = new EvalContext(newSeq, newTags);
            for (var entry : op.dimAssignments().entrySet()) {
                Object v = ExpressionEvaluator.eval(entry.getValue(), ctx);
                applySetTarget(entry.getKey(), v, newSeq, newTags, ctx);
            }
            nulls.addAll(ctx.unexpectedNulls());
            out.add(newSeq);
            // Keep every other tag pointing at the same events: bounds after the replaced
            // range move by delta, tags enclosing it grow or shrink with it, and bounds inside
            // it snap to its edges (a tag wholly inside it becomes empty).
            int replEnd = tag.from() + replacement.size();
            int delta = replacement.size() - tag.length();
            for (var entry : newTags.entrySet()) {
                Tag t = entry.getValue();
                int from = t.from() <= tag.from() ? t.from() : t.from() >= tag.to() ? t.from() + delta : replEnd;
                int to   = t.to()   <= tag.from() ? t.to()   : t.to()   >= tag.to() ? t.to()   + delta : tag.from();
                entry.setValue(new Tag(t.name(), from, Math.max(from, to)));
            }
            if (!Tag.isDerived(op.tagName()))
                newTags.put(op.tagName(), new Tag(op.tagName(), tag.from(), tag.from() + replacement.size()));
        }
        return new State(out, newTags, nulls);
    }

    private static List<Event> buildReplacement(ReplaceOp op, Tag tag, Sequence seq, Map<String, Tag> tags) {
        if (op.replacements().isEmpty()) return List.of(); // null = remove

        List<Event> result = new ArrayList<>();
        // An empty range takes its neighbour's time, so a synthetic event adds no replay time.
        Instant baseTs = !tag.isEmpty() || tag.from() < seq.size() ? seq.get(Math.min(tag.from(), seq.size() - 1)).ts()
                : tag.from() > 0 ? seq.get(tag.from() - 1).ts() : Instant.now();

        for (SolOperation.ReplacementElement elem : op.replacements()) {
            switch (elem) {
                case SolOperation.ReplacementElement.NewEvent(var tagName, var eventName) ->
                        result.add(new Event(eventName, baseTs));
                case SolOperation.ReplacementElement.CopyTag(var newTagName, var srcTagName) -> {
                    Tag src = tags.get(srcTagName);
                    if (src != null)
                        for (Event e : src.events(seq)) result.add(new Event(e.name(), e.ts(), e.dims()));
                }
            }
        }
        return result;
    }

    // -----------------------------------------------------------------------
    // COMBINE
    // -----------------------------------------------------------------------

    private static State applyCombine(CombineOp op, State state) {
        if (state.sequences().isEmpty()) return state;

        // Merge all sub-sequences back in order
        List<Event> merged = new ArrayList<>();
        for (Sequence s : state.sequences()) merged.addAll(s.events());

        // Carry over sequence dims that are identical across all sub-sequences
        Map<String, Object> commonDims = new LinkedHashMap<>();
        if (!state.sequences().isEmpty()) {
            commonDims.putAll(state.sequences().getFirst().dims());
            for (int i = 1; i < state.sequences().size(); i++) {
                final int fi = i;
                commonDims.entrySet().removeIf(e ->
                        !Objects.equals(state.sequences().get(fi).dim(e.getKey()), e.getValue()));
            }
        }
        commonDims.keySet().removeIf(k -> k.startsWith(SPAN_PREFIX));

        Sequence combined = new Sequence(state.sequences().getFirst().id(), merged, commonDims);

        // Apply aggregations
        if (!op.aggregations().isEmpty()) {
            EvalContext ctx = new EvalContext(combined, Map.of());
            for (var entry : op.aggregations().entrySet()) {
                Object v = ExpressionEvaluator.eval(entry.getValue(), ctx);
                combined.setDim(entry.getKey(), v);
            }
        }

        return new State(List.of(combined), Map.of(), state.nulls());
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    private static Sequence subseq(Sequence src, int from, int to, Map<String, Object> extraDims) {
        List<Event> slice = new ArrayList<>(src.events().subList(from, to));
        Map<String, Object> dims = new LinkedHashMap<>(src.dims());
        dims.putAll(extraDims);
        return new Sequence(src.id(), slice, dims);
    }

    private static void stripHiddenDims(Sequence seq) {
        seq.dims().keySet().removeIf(k -> k.startsWith(SPAN_PREFIX));
    }

    private static Sequence mergeTo(String id, List<Sequence> seqs, Map<String, Object> baseDims) {
        List<Event> events = new ArrayList<>();
        for (Sequence s : seqs) events.addAll(s.events());
        return new Sequence(id, events, baseDims);
    }

    private static int[] parseSlice(String slice, int length) {
        // "n", "n:m", "n:", ":m", ":"
        String[] parts = slice.split(":", -1);
        int from = 0, to = length;
        if (parts.length == 1) {
            int i = Integer.parseInt(parts[0].trim());
            from = i < 0 ? Math.max(0, length + i) : i;
            to = from + 1;
        } else {
            if (!parts[0].isBlank()) {
                int i = Integer.parseInt(parts[0].trim());
                from = i < 0 ? Math.max(0, length + i) : i;
            }
            if (!parts[1].isBlank()) {
                int i = Integer.parseInt(parts[1].trim());
                to = i < 0 ? Math.max(0, length + i) : i;
            }
        }
        return new int[]{Math.min(from, length), Math.min(to, length)};
    }

    // -----------------------------------------------------------------------
    // Internal pipeline state
    // -----------------------------------------------------------------------

    private record State(
            List<Sequence> sequences,
            Map<String, Tag> tags,
            List<SolResult.UnexpectedNull> nulls) {}
}
