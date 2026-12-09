package com.joxette.recording;

import com.joxette.index.IndexedMetadata;
import com.joxette.replay.EntityRoute;

import java.util.BitSet;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;

/**
 * Rows a cassette write stored, by metadata index outcome ({@code joxette.index.rows}): {@code indexed} (metadata stored,
 * every field faithful), {@code partial} (stored, some field in {@code skipped}) and {@code none} (stored NULL: no
 * metadata, no index for the batch, a table whose metadata column cannot hold it, or a bind/cast that fell back to NULL).
 * Also remembers which rows were stored with non-NULL metadata (general rows by index in the batch, entity rows by route
 * instance) so the recording bus carries metadata for exactly those. Mutable; owned by one write.
 */
public final class IndexRowCounts {

    static final String[] OUTCOMES = {"indexed", "partial", "none"};

    private final long[] counts = new long[3];
    private final BitSet generalStored = new BitSet();
    private final Set<EntityRoute> entityStored = Collections.newSetFromMap(new IdentityHashMap<>());

    /** {@code rows} rows stored with {@code metadata} (null = stored NULL). */
    void stored(IndexedMetadata metadata, long rows) {
        counts[metadata == null ? 2 : metadata.partial() ? 1 : 0] += rows;
    }

    /** General row {@code i} of the batch was stored with non-NULL metadata. */
    void generalRowStored(int i) {
        generalStored.set(i);
    }

    /** The entity row of {@code route} (this very instance) was stored with non-NULL metadata. */
    void entityRowStored(EntityRoute route) {
        entityStored.add(route);
    }

    boolean isGeneralStored(int i) {
        return generalStored.get(i);
    }

    boolean isEntityStored(EntityRoute route) {
        return entityStored.contains(route);
    }

    void none(long rows) {
        counts[2] += rows;
    }

    void addAll(IndexRowCounts other) {
        for (int i = 0; i < counts.length; i++) counts[i] += other.counts[i];
        generalStored.or(other.generalStored);
        entityStored.addAll(other.entityStored);
    }

    /** Count for {@code OUTCOMES[i]}. */
    long count(int i) {
        return counts[i];
    }

    public long indexed() { return counts[0]; }
    public long partial() { return counts[1]; }
    public long none() { return counts[2]; }
}
