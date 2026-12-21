package com.sol.model;

import java.util.List;

/**
 * A named label over a contiguous half-open range {@code [from, to)} of events
 * in a {@link Sequence}.
 *
 * <p>Tags are ephemeral: each new MATCH operation removes all existing tags and
 * creates new ones. COMBINE also removes all tags.
 */
public record Tag(String name, int from, int to) {

    /** Number of events covered by this tag. */
    public int length() { return to - from; }

    /**
     * Resolves a tag name against a sequence: {@code SEQ} is the whole sequence,
     * {@code after(X)} the events after tag X up to the end (null when X is absent),
     * anything else a tag of the map (or null).
     */
    public static Tag resolve(String name, Sequence seq, java.util.Map<String, Tag> tags) {
        if (name.startsWith("after(") && name.endsWith(")")) {
            String baseName = name.substring(6, name.length() - 1);
            Tag base = resolve(baseName, seq, tags);
            // A failed match leaves MATCHED as an empty placeholder: nothing comes "after" it.
            if (base == null || ("MATCHED".equals(baseName) && base.isEmpty())) return null;
            return new Tag(name, base.to(), seq.size());
        }
        if ("SEQ".equals(name)) return new Tag("SEQ", 0, seq.size());
        return tags.get(name);
    }

    /** True for names that {@link #resolve} derives (never stored as tags). */
    public static boolean isDerived(String name) {
        return name.startsWith("after(");
    }

    public boolean isEmpty() { return from >= to; }

    /**
     * Returns the sub-list of events from the given sequence covered by this tag.
     * The list is a view — not a copy.
     */
    public List<Event> events(Sequence seq) {
        return seq.events().subList(from, to);
    }

    /**
     * Resolves a Python-style index (negative counts from the end) to an
     * absolute sequence index, or {@code -1} if out of range.
     */
    public int resolveIndex(int i) {
        int abs = i < 0 ? to + i : from + i;
        return (abs >= from && abs < to) ? abs : -1;
    }
}
