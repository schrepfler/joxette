package com.joxette.recording;

import com.joxette.index.IndexedMetadata;

/**
 * Rows a cassette write stored, by metadata index outcome ({@code joxette.index.rows}): {@code indexed} (metadata stored,
 * every field faithful), {@code partial} (stored, some field in {@code skipped}) and {@code none} (stored NULL: no
 * metadata, no index for the batch, a table whose metadata column cannot hold it, or a bind/cast that fell back to NULL).
 * Mutable; owned by one write.
 */
public final class IndexRowCounts {

    static final String[] OUTCOMES = {"indexed", "partial", "none"};

    private final long[] counts = new long[3];

    /** {@code rows} rows stored with {@code metadata} (null = stored NULL). */
    void stored(IndexedMetadata metadata, long rows) {
        counts[metadata == null ? 2 : metadata.partial() ? 1 : 0] += rows;
    }

    void none(long rows) {
        counts[2] += rows;
    }

    void addAll(IndexRowCounts other) {
        for (int i = 0; i < counts.length; i++) counts[i] += other.counts[i];
    }

    /** Count for {@code OUTCOMES[i]}. */
    long count(int i) {
        return counts[i];
    }

    public long indexed() { return counts[0]; }
    public long partial() { return counts[1]; }
    public long none() { return counts[2]; }
}
