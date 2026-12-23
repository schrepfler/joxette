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
    /**
     * Hidden sequence dim after {@code match split}: the element spans of each occurrence in the
     * sequence, relative to its start ({@code List<List<ElementSpan>>}). Cleared by a replace that changes it.
     */
    private static final String OCCURRENCE_SPANS_DIM = SPAN_PREFIX + "spans";
    /**
     * Hidden sequence dim after {@code match split}: set on each matched sub-sequence and kept by replace and combine,
     * so a split matched when a surviving sequence carries it, whether or not its spans could be kept.
     */
    private static final String OCCURRED_DIM = SPAN_PREFIX + "occurred";
    /**
     * Hidden sequence dim after {@code match}: set on each sequence that matched and kept by replace and combine;
     * the {@code match} counterpart of {@link #OCCURRED_DIM}.
     */
    private static final String MATCHED_DIM = SPAN_PREFIX + "matched";
    /** Hidden sequence dim after {@code match split}: the piece (prefix + match, or tail) a sub-sequence belongs to. */
    private static final String PIECE_DIM = SPAN_PREFIX + "piece";

    private SolEngine() {}

    public static SolResult execute(List<SolOperation> operations, Sequence input) {
        State state = new State(List.of(input), List.of(new LinkedHashMap<>()), new ArrayList<>());
        // Captured right after each MATCH rather than read off the final MATCHED tag:
        // a later REPLACE can shrink MATCHED to nothing without undoing the match.
        boolean matched = false;
        int matchOperation = -1;
        List<SolResult.ElementSpan> elementSpans = List.of();
        boolean spansHidden = false;
        boolean lastMatchSplit = false;
        List<PatternElement> matchPattern = List.of(); // of the last match: what the state's tags come from
        int[] reach = new int[1]; // of the last match operation
        recomputeDt(input);

        List<SolResult.ElementSpan> spansOut = new ArrayList<>();
        for (int opIndex = 0; opIndex < operations.size(); opIndex++) {
            SolOperation op = operations.get(opIndex);
            spansOut.clear();
            if (op instanceof MatchOp || op instanceof MatchSplitOp) reach[0] = 0;
            // A new match replaces earlier occurrences; only a new split replaces the pieces.
            if (op instanceof MatchSplitOp) state.sequences().forEach(SolEngine::stripHiddenDims);
            if (op instanceof MatchOp) state.sequences().forEach(q -> {
                q.dims().remove(OCCURRENCE_SPANS_DIM);
                q.dims().remove(OCCURRED_DIM);
                q.dims().remove(MATCHED_DIM);
            });
            state = switch (op) {
                case MatchOp m      -> applyMatch(m, state, false, spansOut, reach);
                case MatchSplitOp m -> applyMatch(new MatchOp(m.pattern(), m.condition()), state, true, spansOut, reach);
                case FilterOp f     -> applyFilter(f, state);
                case SetOp s        -> applySet(s, state);
                case ReplaceOp r    -> applyReplace(r, state, matchPattern);
                case CombineOp c    -> applyCombine(c, state);
                case CollapseOp c   -> applyCollapse(c, state);
            };
            if (op instanceof MatchOp || op instanceof MatchSplitOp) {
                matched = state.sequences().stream().anyMatch(q -> q.dims().containsKey(MATCHED_DIM));
                matchOperation = opIndex;
                lastMatchSplit = op instanceof MatchSplitOp;
                if (op instanceof MatchOp m) {
                    matchPattern = m.pattern();
                    // Kept as hidden tags (applyMatch) so later operations (replace) remap them with the rest.
                    elementSpans = List.of();
                    spansHidden = true;
                } else {
                    // match split: replaced at the end by the first surviving occurrence (occurrenceSpans)
                    elementSpans = List.copyOf(spansOut);
                    spansHidden = false;
                }
            }
            state.sequences().forEach(SolEngine::recomputeDt);
        }

        Map<String, Tag> reported = reportedTags(state); // before the marks it reads are stripped

        // Pieces and occurrence spans in merged-sequence indices, read before the merge drops the boundaries.
        List<SolResult.Piece> pieces = new ArrayList<>();
        List<List<SolResult.ElementSpan>> occurrenceSpans = new ArrayList<>();
        boolean splitSurvives = state.sequences().stream().anyMatch(q -> q.dims().containsKey("split_index"));
        boolean occurrenceSurvives = state.sequences().stream().anyMatch(q -> q.dims().containsKey(OCCURRED_DIM));
        boolean anyMarked = state.sequences().stream().anyMatch(SolEngine::carriesMatch);
        int offset = 0;
        Object prevPiece = null;
        for (Sequence seq : state.sequences()) {
            if (lastMatchSplit) occurrenceSpans.addAll(occurrencesOf(seq, offset));
            Object piece = seq.dim(PIECE_DIM);
            boolean pieceMatched = carriesMatch(seq);
            stripHiddenDims(seq);
            if (splitSurvives && piece != null && piece.equals(prevPiece) && !pieces.isEmpty()) {
                SolResult.Piece last = pieces.removeLast();
                Map<String, Object> dims = new LinkedHashMap<>(last.dims());
                dims.putAll(seq.dims());
                pieces.add(new SolResult.Piece(last.from(), offset + seq.size(), Collections.unmodifiableMap(dims),
                        last.matched() || pieceMatched));
            } else if (splitSurvives) {
                pieces.add(new SolResult.Piece(offset, offset + seq.size(),
                        Collections.unmodifiableMap(new LinkedHashMap<>(seq.dims())), pieceMatched));
            }
            prevPiece = piece;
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
        stripHiddenDims(input); // a match marks its sequence in place, and later operations may drop it
        if (lastMatchSplit) {
            elementSpans = occurrenceSpans.isEmpty() ? List.of() : occurrenceSpans.getFirst();
            // A split sets no MATCHED tag: it matched when an occurrence's sequence survives every later operation.
            matched = occurrenceSurvives;
        }
        // matched() reflects only the last sequence a match saw, so the marks count too.
        if (!splitSurvives)
            pieces = List.of(new SolResult.Piece(0, finalSeq.size(),
                    Collections.unmodifiableMap(new LinkedHashMap<>(finalSeq.dims())), matched || anyMarked));

        Map<String, Tag> visibleTags = new LinkedHashMap<>();
        List<SolResult.ElementSpan> hidden = new ArrayList<>();
        for (var e : reported.entrySet()) {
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
                matchOperation, elementSpans, List.copyOf(pieces), List.copyOf(occurrenceSpans), reach[0],
                state.sequences().isEmpty());
    }

    // -----------------------------------------------------------------------
    // MATCH / MATCH SPLIT
    // -----------------------------------------------------------------------

    /**
     * {@code spansOut} receives the element spans of a split's last sequence with an occurrence; {@code reach} the
     * deepest reach over all sequences (see {@link MatchEngine#findFirstMatch}).
     */
    private static State applyMatch(MatchOp op, State state, boolean split,
                                    List<SolResult.ElementSpan> spansOut, int[] reach) {
        List<Sequence> out   = new ArrayList<>();
        List<Map<String, Tag>> tags = new ArrayList<>();
        List<SolResult.UnexpectedNull> nulls = new ArrayList<>(state.nulls());
        long nextPiece = 0; // unique per operation, so pieces never join across parents

        for (Sequence seq : state.sequences()) {
            EvalContext ctx = new EvalContext(seq, new LinkedHashMap<>());

            if (!split) {
                Optional<MatchEngine.MatchResult> match =
                        MatchEngine.findFirstMatch(seq, op.pattern(), op.condition(), 0, ctx, reach);
                nulls.addAll(ctx.unexpectedNulls());
                if (match.isPresent()) {
                    Map<String, Tag> own = new LinkedHashMap<>(match.get().tags());
                    for (SolResult.ElementSpan sp : match.get().spans())
                        own.put(SPAN_PREFIX + sp.element(), new Tag(SPAN_PREFIX + sp.element(), sp.from(), sp.to()));
                    tags.add(own);
                    // A match of no events is no match, as for SolResult.matched().
                    Tag found = match.get().tags().get("MATCHED");
                    if (found != null && !found.isEmpty()) seq.setDim(MATCHED_DIM, Boolean.TRUE);
                    out.add(seq);
                } else {
                    tags.add(new LinkedHashMap<>(Map.of("MATCHED", new Tag("MATCHED", 0, 0)))); // unmatched
                    out.add(seq);
                }
            } else {
                // MATCH SPLIT: split sequence before each occurrence
                List<MatchOccurrence> occurrences = MatchEngine.findAll(seq, op.pattern(), op.condition(), ctx, reach);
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
                        long piece = nextPiece++;
                        // sub-sequence up to (but not including) the match start
                        if (occ.startIndex() > prev) {
                            Sequence prefix = subseq(seq, prev, occ.startIndex(),
                                    Map.of("split_index", (long) i, "split_count", (long) splitCount,
                                            PIECE_DIM, piece));
                            out.add(prefix);
                        }
                        // the matched sub-sequence
                        List<SolResult.ElementSpan> relative = occ.spans().stream()
                                .map(sp -> new SolResult.ElementSpan(sp.element(),
                                        sp.from() - occ.startIndex(), sp.to() - occ.startIndex()))
                                .toList();
                        Sequence matched = subseq(seq, occ.startIndex(), occ.endIndex(),
                                Map.of("split_index", (long) i, "split_count", (long) splitCount,
                                        PIECE_DIM, piece, OCCURRENCE_SPANS_DIM, List.of(relative),
                                        OCCURRED_DIM, Boolean.TRUE));
                        out.add(matched);
                        prev = occ.endIndex();
                    }
                    // tail after last match
                    if (prev < seq.size()) {
                        Sequence tail = subseq(seq, prev, seq.size(),
                                Map.of("split_index", (long) splitCount, "split_count", (long) splitCount,
                                        PIECE_DIM, nextPiece++));
                        out.add(tail);
                    }
                }
            }
        }
        if (split) for (int i = 0; i < out.size(); i++) tags.add(new LinkedHashMap<>()); // a split leaves no tags
        return new State(out, tags, nulls);
    }

    // -----------------------------------------------------------------------
    // FILTER
    // -----------------------------------------------------------------------

    private static State applyFilter(FilterOp op, State state) {
        List<Sequence> out = new ArrayList<>();
        List<Map<String, Tag>> tags = new ArrayList<>();
        List<SolResult.UnexpectedNull> nulls = new ArrayList<>(state.nulls());

        for (int i = 0; i < state.sequences().size(); i++) {
            EvalContext ctx = new EvalContext(state.sequences().get(i), state.tags().get(i));
            boolean keep = ExpressionEvaluator.evalBoolean(op.condition(), ctx);
            nulls.addAll(ctx.unexpectedNulls());
            if (keep) {
                out.add(state.sequences().get(i));
                tags.add(state.tags().get(i));
            }
        }
        return new State(out, tags, nulls, out.isEmpty() ? reportedTags(state) : Map.of());
    }

    // -----------------------------------------------------------------------
    // SET
    // -----------------------------------------------------------------------

    private static State applySet(SetOp op, State state) {
        List<SolResult.UnexpectedNull> nulls = new ArrayList<>(state.nulls());

        for (int i = 0; i < state.sequences().size(); i++) {
            Sequence seq = state.sequences().get(i);
            Map<String, Tag> tags = state.tags().get(i);
            EvalContext ctx = new EvalContext(seq, tags);
            Object value = ExpressionEvaluator.eval(op.expression(), ctx);
            applySetTarget(op.target(), value, seq, tags, ctx);
            nulls.addAll(ctx.unexpectedNulls());
        }
        return new State(state.sequences(), state.tags(), nulls, state.gone());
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

    private static State applyReplace(ReplaceOp op, State state, List<PatternElement> pattern) {
        List<SolResult.UnexpectedNull> nulls = new ArrayList<>(state.nulls());
        List<Sequence> out = new ArrayList<>();
        List<Map<String, Tag>> outTags = new ArrayList<>();

        for (int s = 0; s < state.sequences().size(); s++) {
            Sequence seq = state.sequences().get(s);
            Map<String, Tag> oldTags = state.tags().get(s);
            Map<String, Tag> newTags = new LinkedHashMap<>(oldTags);
            outTags.add(newTags);
            Tag tag = Tag.resolve(op.tagName(), seq, oldTags);
            if (tag == null) { out.add(seq); continue; }

            List<Event> events = new ArrayList<>(seq.events());
            List<Event> replacement = buildReplacement(op, tag, seq, oldTags);

            // Replace the range [tag.from, tag.to) with the replacement events
            List<Event> newEvents = new ArrayList<>();
            newEvents.addAll(events.subList(0, tag.from()));
            newEvents.addAll(replacement);
            newEvents.addAll(events.subList(tag.to(), events.size()));

            Sequence newSeq = new Sequence(seq.id(), newEvents, seq.dims());
            // Split spans are not remapped: a changed sub-sequence shows no spans rather than wrong ones.
            if (!tag.isEmpty() || !replacement.isEmpty()) newSeq.dims().remove(OCCURRENCE_SPANS_DIM);
            out.add(newSeq);
            // Keep every other tag pointing at the same events: bounds after the replaced
            // range move by delta, tags enclosing it grow or shrink with it, and bounds inside
            // it snap to its edges (a tag wholly inside it becomes empty).
            int replEnd = tag.from() + replacement.size();
            int delta = replacement.size() - tag.length();
            // An empty before(X) sits where X and the tags enclosing it start: what is inserted goes in front of
            // X. Elsewhere an insertion at a tag's start joins the tag.
            boolean inFront = op.tagName().startsWith("before(") && tag.isEmpty();
            for (var entry : newTags.entrySet()) {
                Tag t = entry.getValue();
                if ("SEQ".equals(t.name())) {
                    entry.setValue(new Tag("SEQ", 0, newEvents.size()));
                    continue;
                }
                boolean stays = t.from() < tag.from()
                        || t.from() == tag.from() && !(inFront && followsInsertion(t, op.tagName(), pattern));
                int from = stays ? t.from() : t.from() >= tag.to() ? t.from() + delta : replEnd;
                int to   = t.to()   <= tag.from() ? t.to()   : t.to()   >= tag.to() ? t.to()   + delta : tag.from();
                entry.setValue(new Tag(t.name(), from, Math.max(from, to)));
            }
            if (!Tag.isDerived(op.tagName()))
                newTags.put(op.tagName(), new Tag(op.tagName(), tag.from(), tag.from() + replacement.size()));
            nameReplacements(op, tag.from(), seq, oldTags, newTags);
            // A dim written on events reads what was replaced (`value = sum(A.value)` merges A), one of the whole
            // sequence reads the result.
            EvalContext before = new EvalContext(seq, oldTags);
            EvalContext after = new EvalContext(newSeq, newTags);
            for (var entry : op.dimAssignments().entrySet()) {
                EvalContext ctx = entry.getKey().contains(".") ? before : after;
                applySetTarget(entry.getKey(), ExpressionEvaluator.eval(entry.getValue(), ctx), newSeq, newTags, ctx);
            }
            nulls.addAll(before.unexpectedNulls());
            nulls.addAll(after.unexpectedNulls());
        }
        return new State(out, outTags, nulls, state.gone());
    }

    /**
     * Tags the replacement's new events by the names the pattern gives them (a bare {@code (ev)} by the event's), so
     * {@code dims} and later lines can write on them. A name another tag of the match holds stays that tag's.
     */
    private static void nameReplacements(ReplaceOp op, int at, Sequence seq, Map<String, Tag> oldTags,
                                         Map<String, Tag> newTags) {
        for (SolOperation.ReplacementElement elem : op.replacements()) {
            int size = replacementEvents(elem, null, seq, oldTags).size();
            String name = switch (elem) {
                case SolOperation.ReplacementElement.NewEvent n -> n.tagName() != null ? n.tagName() : n.eventName();
                case SolOperation.ReplacementElement.CopyTag c  -> c.newTagName();
            };
            if (name != null && !newTags.containsKey(name)) newTags.put(name, new Tag(name, at, at + size));
            at += size;
        }
    }

    /**
     * Whether a tag starting where events are inserted through the empty {@code before(X)} comes after them: every
     * tag with events does, an empty one only when it is X or belongs to a pattern element at or after X's.
     */
    private static boolean followsInsertion(Tag t, String beforeName, List<PatternElement> pattern) {
        if (!t.isEmpty()) return true;
        String x = beforeName.substring("before(".length(), beforeName.length() - 1);
        if (t.name().equals(x)) return true;
        int xElement = elementOf(x, pattern);
        return xElement >= 0 && elementOf(t.name(), pattern) >= xElement;
    }

    /** The pattern element a tag (or a hidden {@code #n} span) belongs to, or -1. */
    private static int elementOf(String tagName, List<PatternElement> pattern) {
        if (tagName.startsWith(SPAN_PREFIX)) return Integer.parseInt(tagName.substring(SPAN_PREFIX.length()));
        for (int i = pattern.size() - 1; i >= 0; i--) // a repeated tag name means its last element
            if (tagName.equals(pattern.get(i).tagName())) return i;
        return -1;
    }

    private static List<Event> buildReplacement(ReplaceOp op, Tag tag, Sequence seq, Map<String, Tag> tags) {
        if (op.replacements().isEmpty()) return List.of(); // null = remove

        List<Event> result = new ArrayList<>();
        // An empty range takes its neighbour's time, so a synthetic event adds no replay time.
        Instant baseTs = !tag.isEmpty() || tag.from() < seq.size() ? seq.get(Math.min(tag.from(), seq.size() - 1)).ts()
                : tag.from() > 0 ? seq.get(tag.from() - 1).ts() : Instant.now();

        for (SolOperation.ReplacementElement elem : op.replacements())
            result.addAll(replacementEvents(elem, baseTs, seq, tags));
        return result;
    }

    private static List<Event> replacementEvents(SolOperation.ReplacementElement elem, Instant ts, Sequence seq,
                                                 Map<String, Tag> tags) {
        return switch (elem) {
            case SolOperation.ReplacementElement.NewEvent(var tagName, var eventName) -> List.of(new Event(eventName, ts));
            case SolOperation.ReplacementElement.CopyTag(var newTagName, var srcTagName, var from, var to) -> {
                Tag src = tags.get(srcTagName);
                if (src == null) yield List.of();
                List<Event> tagged = src.events(seq);
                int start = from == null ? 0 : clampBound(from, tagged.size());
                int end = to == null ? tagged.size() : clampBound(to, tagged.size());
                yield tagged.subList(start, Math.max(start, end)).stream()
                        .map(e -> new Event(e.name(), e.ts(), e.dims())).toList();
            }
        };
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
        List<List<SolResult.ElementSpan>> occurrences = new ArrayList<>();
        int offset = 0;
        for (Sequence s : state.sequences()) {
            occurrences.addAll(occurrencesOf(s, offset));
            offset += s.size();
        }
        if (!occurrences.isEmpty()) commonDims.put(OCCURRENCE_SPANS_DIM, List.copyOf(occurrences));
        for (String mark : List.of(OCCURRED_DIM, MATCHED_DIM))
            if (state.sequences().stream().anyMatch(q -> q.dims().containsKey(mark)))
                commonDims.put(mark, Boolean.TRUE);

        Sequence combined = new Sequence(state.sequences().getFirst().id(), merged, commonDims);

        // Apply aggregations
        if (!op.aggregations().isEmpty()) {
            EvalContext ctx = new EvalContext(combined, Map.of());
            for (var entry : op.aggregations().entrySet()) {
                Object v = ExpressionEvaluator.eval(entry.getValue(), ctx);
                combined.setDim(entry.getKey(), v);
            }
        }

        return new State(List.of(combined), List.of(new LinkedHashMap<>()), state.nulls());
    }

    // -----------------------------------------------------------------------
    // COLLAPSE
    // -----------------------------------------------------------------------

    /**
     * Removes all but the first of every run of the named event. A run continues from one sequence to the next
     * only within one piece of a {@code match split}. Tags and spans stay on their events.
     */
    private static State applyCollapse(CollapseOp op, State state) {
        List<Sequence> out = new ArrayList<>();
        List<Map<String, Tag>> tags = new ArrayList<>();
        Object previousPiece = null;
        boolean inRun = false;

        for (int s = 0; s < state.sequences().size(); s++) {
            Sequence seq = state.sequences().get(s);
            Object piece = seq.dim(PIECE_DIM);
            if (piece == null || !piece.equals(previousPiece)) inRun = false;
            previousPiece = piece;

            List<Event> events = new ArrayList<>();
            int[] kept = new int[seq.size() + 1]; // kept[i] = how many events before index i stay
            for (int i = 0; i < seq.size(); i++) {
                Event e = seq.get(i);
                boolean named = op.eventName().equals(e.name());
                if (!(named && inRun)) events.add(e);
                inRun = named;
                kept[i + 1] = events.size();
            }

            Sequence collapsed = new Sequence(seq.id(), events, seq.dims());
            List<List<SolResult.ElementSpan>> occurrences = occurrencesOf(seq, 0);
            if (!occurrences.isEmpty())
                collapsed.setDim(OCCURRENCE_SPANS_DIM, occurrences.stream()
                        .map(spans -> spans.stream()
                                .map(sp -> new SolResult.ElementSpan(sp.element(),
                                        keptBefore(kept, sp.from()), keptBefore(kept, sp.to())))
                                .toList())
                        .toList());
            out.add(collapsed);

            Map<String, Tag> own = new LinkedHashMap<>(state.tags().get(s));
            own.replaceAll((name, t) -> new Tag(t.name(), keptBefore(kept, t.from()), keptBefore(kept, t.to())));
            tags.add(own);
        }
        return new State(out, tags, state.nulls(), state.gone());
    }

    /** A range bound after a collapse; a bound past the sequence's end stays at its end. */
    private static int keptBefore(int[] kept, int bound) {
        return kept[Math.min(bound, kept.length - 1)];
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

    /** The occurrences' spans a sequence carries in {@link #OCCURRENCE_SPANS_DIM}, shifted by {@code offset}. */
    private static List<List<SolResult.ElementSpan>> occurrencesOf(Sequence seq, int offset) {
        if (!(seq.dim(OCCURRENCE_SPANS_DIM) instanceof List<?> occurrences)) return List.of();
        List<List<SolResult.ElementSpan>> out = new ArrayList<>();
        for (Object occ : occurrences) {
            List<SolResult.ElementSpan> shifted = new ArrayList<>();
            for (Object o : (List<?>) occ) {
                SolResult.ElementSpan sp = (SolResult.ElementSpan) o;
                shifted.add(new SolResult.ElementSpan(sp.element(), sp.from() + offset, sp.to() + offset));
            }
            out.add(List.copyOf(shifted));
        }
        return out;
    }

    private static boolean carriesMatch(Sequence seq) {
        return seq.dims().containsKey(MATCHED_DIM) || seq.dims().containsKey(OCCURRED_DIM);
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
            from = clampBound(Integer.parseInt(parts[0].trim()), length);
            to = Math.min(from + 1, length);
        } else {
            if (!parts[0].isBlank()) from = clampBound(Integer.parseInt(parts[0].trim()), length);
            if (!parts[1].isBlank()) to = clampBound(Integer.parseInt(parts[1].trim()), length);
        }
        return new int[]{from, to};
    }

    /** A slice bound as a position in {@code [0, length]}; a negative one counts from the end. */
    private static int clampBound(int bound, int length) {
        return bound < 0 ? Math.max(0, length + bound) : Math.min(bound, length);
    }

    // -----------------------------------------------------------------------
    // Internal pipeline state
    // -----------------------------------------------------------------------

    /**
     * The tags a result shows, in the indices of the final merged sequence: those of the last sequence that matched,
     * else of the last one. With every sequence filtered out, what they were before.
     */
    private static Map<String, Tag> reportedTags(State state) {
        if (state.sequences().isEmpty()) return state.gone();
        int shown = state.sequences().size() - 1;
        for (int i = shown; i >= 0; i--) {
            if (state.sequences().get(i).dims().containsKey(MATCHED_DIM)) {
                shown = i;
                break;
            }
        }
        int offset = state.sequences().subList(0, shown).stream().mapToInt(Sequence::size).sum();
        Map<String, Tag> out = new LinkedHashMap<>(state.tags().get(shown));
        out.replaceAll((name, t) -> new Tag(t.name(), t.from() + offset, t.to() + offset));
        return out;
    }

    /**
     * The sequences and, for each, the tags of its own match ({@code tags.get(i)} index into {@code sequences.get(i)}).
     * {@code gone}: the tags to report once a filter has removed every sequence.
     */
    private record State(List<Sequence> sequences, List<Map<String, Tag>> tags, List<SolResult.UnexpectedNull> nulls,
                         Map<String, Tag> gone) {
        State(List<Sequence> sequences, List<Map<String, Tag>> tags, List<SolResult.UnexpectedNull> nulls) {
            this(sequences, tags, nulls, Map.of());
        }
    }
}
