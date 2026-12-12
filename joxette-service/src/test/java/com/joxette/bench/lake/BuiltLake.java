package com.joxette.bench.lake;

import com.joxette.index.StampRegistry;
import com.joxette.index.TopicIndexPlan;

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;

/**
 * One built lake: a DuckLake catalog file on local disk whose data files live under {@code dataPath} on the benchmark
 * store. Everything is flushed (no inlined rows). The plain-DuckDB config database the lake was written with (topic,
 * entity and index config, {@code metadata_index_stamps}) sits next to the catalog, see {@link #configFile()}.
 *
 * @param layout  the layout it was built as; see {@link #serves} for the layouts measured on it
 * @param state   {@code fresh} (as written and flushed) or {@code compacted} (a merged twin, see
 *                {@link LakeBuilder#compactedTwin})
 * @param dataPath the catalog's data path, {@code s3://<bucket>/}; attach with {@code OVERRIDE_DATA_PATH TRUE} as
 *                production does (see {@link #attachSql})
 * @param stamps  the index stamps written to rows (empty for L0)
 * @param plan    the topic's index plan as the router built it (also for L0, whose rows don't carry it)
 * @param newest  the newest {@code kafka_timestamp} written
 * @param registry the stamp registry snapshot production's {@code StampRegistryLoader} loaded from the lake and its
 *                config database right after the build (what L2's production {@code IndexReadResolver} reads)
 */
public record BuiltLake(Layout layout, String dataset, String state, Path catalogFile, String dataPath, String topic,
                        List<String> stamps, TopicIndexPlan plan, Instant newest, StampRegistry.Snapshot registry) {

    public BuiltLake {
        stamps = List.copyOf(stamps);
        if (registry == null) registry = StampRegistry.Snapshot.EMPTY;
    }

    /**
     * Whether this lake is the one {@code measured}'s cases read. The L1 lake is production's writer with the index on
     * (VARIANT metadata and {@code ix_stamp}): it serves L0 (reads off), L1 (METADATA arms, the pre-change routing), L2
     * and L2P (production's arms and resolver; L2P only changes the read connection's settings). An L3 lake serves L0
     * and L3 (L3 is the metadata-NULL lake plus {@code ix_lookup}; L0's queries never read the lookup). Every other lake
     * serves its own layout.
     */
    public boolean serves(Layout measured) {
        return switch (layout) {
            case L1 -> measured == Layout.L0 || measured == Layout.L1 || measured == Layout.L2 || measured == Layout.L2P;
            case L3 -> measured == Layout.L0 || measured == Layout.L3;
            default -> measured == layout;
        };
    }

    /** The layouts measured on this lake, for the environment file. */
    public List<Layout> served() {
        return java.util.Arrays.stream(Layout.values()).filter(this::serves).toList();
    }

    /** The config database written alongside the catalog. */
    public Path configFile() {
        return configFileOf(catalogFile);
    }

    /** The bucket under {@link #dataPath()}. */
    public String bucket() {
        return dataPath.substring("s3://".length(), dataPath.length() - 1);
    }

    /** {@code lake.main.general_<topic>}'s table name. */
    public String generalTable() {
        return "general_" + com.joxette.db.SchemaManager.normalize(topic);
    }

    /** The ATTACH for a (copy of the) catalog file, alias {@code lake}, data path as production attaches it. */
    public String attachSql(Path catalog) {
        return attachSql(catalog, false);
    }

    /** {@link #attachSql(Path)}, attached {@code READ_ONLY} when {@code readOnly} (a reader's catalog copy never changes). */
    public String attachSql(Path catalog, boolean readOnly) {
        return "ATTACH 'ducklake:" + catalog.toString().replace("'", "''") + "' AS lake (DATA_PATH '" + dataPath
                + "', OVERRIDE_DATA_PATH TRUE, AUTOMATIC_MIGRATION FALSE" + (readOnly ? ", READ_ONLY" : "") + ")";
    }

    static Path configFileOf(Path catalogFile) {
        return catalogFile.resolveSibling("config.duckdb");
    }
}
