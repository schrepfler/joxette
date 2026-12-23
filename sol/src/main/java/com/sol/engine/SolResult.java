package com.sol.engine;

import com.sol.model.Event;
import com.sol.model.Sequence;
import com.sol.model.Tag;

import java.util.List;
import java.util.Map;

/**
 * The output of running a SOL pipeline against one {@link Sequence}.
 *
 * @param sequence        the transformed sequence (events + dims after all operations)
 * @param tags            tags that remain after the final operation
 * @param matched         true if the last MATCH found a match in any piece, or an occurrence of the last MATCH SPLIT survives
 *                        every later operation (a {@code replace} that rewrites it keeps it matched, though its
 *                        spans leave {@code occurrenceSpans})
 * @param unexpectedNulls null-cast events recorded during evaluation ("show must go on")
 * @param pieces          contiguous ranges over {@code sequence().events()}, in order, covering every event:
 *                        one per piece of the last surviving {@code match split} (the run before a match
 *                        together with the match; the tail is its own piece; a sequence that split didn't
 *                        cut is its own piece), else one piece over all
 * @param occurrenceSpans when the last match operation was {@code match split}: each surviving occurrence's
 *                        element spans, in order, as indices into {@code sequence().events()} (kept through
 *                        {@code combine}; an occurrence whose sub-sequence a later {@code replace} changed is
 *                        absent, since split spans are not remapped); else empty
 * @param reachedElements the largest number of leading non-anchor pattern elements of the last {@code match} /
 *                        {@code match split} that any attempt satisfied (all start positions, searches and
 *                        sequences; the {@code if} condition and end anchor don't lower it); 0 without a match
 *                        operation or with no sequence left to search
 * @param removed         filters removed every sequence, so there is no result: {@code sequence()} is empty and
 *                        {@code pieces()} means nothing. False for a sequence that only lost its events to a
 *                        {@code replace}
 */
public record SolResult(
        Sequence sequence,
        Map<String, Tag> tags,
        boolean matched,
        List<UnexpectedNull> unexpectedNulls,
        int matchOperation,
        List<ElementSpan> elementSpans,
        List<Piece> pieces,
        List<List<ElementSpan>> occurrenceSpans,
        int reachedElements,
        boolean removed
) {

    public SolResult(Sequence sequence, Map<String, Tag> tags, boolean matched,
                     List<UnexpectedNull> unexpectedNulls, int matchOperation, List<ElementSpan> elementSpans,
                     List<Piece> pieces, List<List<ElementSpan>> occurrenceSpans, int reachedElements) {
        this(sequence, tags, matched, unexpectedNulls, matchOperation, elementSpans, pieces, occurrenceSpans,
                reachedElements, false);
    }

    public SolResult(Sequence sequence, Map<String, Tag> tags, boolean matched,
                     List<UnexpectedNull> unexpectedNulls) {
        this(sequence, tags, matched, unexpectedNulls, -1, List.of());
    }

    public SolResult(Sequence sequence, Map<String, Tag> tags, boolean matched,
                     List<UnexpectedNull> unexpectedNulls, int matchOperation, List<ElementSpan> elementSpans) {
        this(sequence, tags, matched, unexpectedNulls, matchOperation, elementSpans, List.of(), List.of(), 0);
    }

    /**
     * Events {@code [from, to)} of {@link #sequence()} that were one piece of a {@code match split},
     * with that piece's sequence dims (hidden {@code #} dims excluded): the union of its
     * sub-sequences' dims, the match's winning over the run before it.
     *
     * <p>{@code matched}: the piece holds a match of the last {@code match} / {@code match split} that looked
     * at it (a later {@code replace} or {@code combine} keeps it). Where no split survives, the single piece
     * is matched when {@link SolResult#matched()} is true or any final sequence holds a match, so it can be
     * true while {@code matched()} is false.
     */
    public record Piece(int from, int to, Map<String, Object> dims, boolean matched) {
        public Piece(int from, int to, Map<String, Object> dims) {
            this(from, to, dims, false);
        }
    }

    /**
     * The events one pattern element matched: {@code element} indexes the match
     * operation's {@code pattern()} (anchors included), {@code [from, to)} the final sequence
     * (they follow later replaces; empty after a combine). For {@code match split} they are the
     * first surviving occurrence's ({@link #occurrenceSpans()}), in the final sequence, and empty when
     * none survives; a {@code replace} that changes a split sub-sequence drops its occurrence instead
     * of remapping it. A zero-count element has {@code from == to}.
     */
    public record ElementSpan(int element, int from, int to) {}

    /** Returns the events of the named tag, or an empty list if the tag does not exist. */
    public List<Event> tagEvents(String tagName) {
        Tag t = tags.get(tagName);
        return t == null ? List.of() : t.events(sequence);
    }

    // -----------------------------------------------------------------------

    /**
     * Records one null-cast incident ("show must go on" error model).
     *
     * @param location   human-readable location in the query (e.g. "if condition")
     * @param reason     why the expression was null-cast
     */
    public record UnexpectedNull(String location, String reason) {}
}
