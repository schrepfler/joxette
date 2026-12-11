package com.joxette.bench.lake;

/**
 * The benchmark's lake layouts (spec 6.1). {@link LakeBuilder} builds L0, L1, L2 and L3; L2P is measured on the L2 lake,
 * L0 can be measured on the L3 lake (see {@link BuiltLake#serves}); L4 is probed rather than built.
 */
public enum Layout {
    /** Baseline: metadata NULL ({@code joxette.index.enabled=false}), every read decodes. */
    L0,
    /** VARIANT metadata written by the production indexer; reads through today's arms. */
    L1,
    /** L1 plus a flat {@code ix_stamp VARCHAR} column. */
    L2,
    /** L2 read with prefetch / external-file-cache block size settings. */
    L2P,
    /** L0 plus the {@code ix_lookup} table (the lake also serves L0). */
    L3,
    /** L1 plus Parquet bloom filters on the indexed members, if DuckDB/DuckLake support them. */
    L4
}
