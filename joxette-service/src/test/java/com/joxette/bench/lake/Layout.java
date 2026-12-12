package com.joxette.bench.lake;

/**
 * The benchmark's lake layouts (spec 6.1). {@link LakeBuilder} builds L0, L1 and L3. L1 is production's writer with the
 * index on, so its lake carries {@code ix_stamp} too and also serves L0 (reads off), L2 and L2P; the L3 lake also serves
 * L0 (metadata NULL); see {@link BuiltLake#serves}. L4 is probed rather than built.
 */
public enum Layout {
    /**
     * Baseline: index reads off, every read decodes. Measured on the L3 lake (metadata NULL,
     * {@code joxette.index.enabled=false}) when the run builds it, else on the L1 lake (index writes on, reads off).
     */
    L0,
    /**
     * The production writer's lake (VARIANT metadata and {@code ix_stamp}), read through the pre-change arms
     * ({@code METADATA}) and routing (entity filters through the index, events armed).
     */
    L1,
    /** The L1 lake read as production reads it: {@code ix_stamp} arms, {@code IndexReadResolver}'s routing. */
    L2,
    /** L2 read with prefetch / external-file-cache block size settings. */
    L2P,
    /** L0 plus the {@code ix_lookup} table (the lake also serves L0). */
    L3,
    /** L1 plus Parquet bloom filters on the indexed members, if DuckDB/DuckLake support them. */
    L4
}
