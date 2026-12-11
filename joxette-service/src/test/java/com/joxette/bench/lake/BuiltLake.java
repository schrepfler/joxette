package com.joxette.bench.lake;

import com.joxette.index.TopicIndexPlan;

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;

/**
 * One built lake: a DuckLake catalog file on local disk whose data files live under {@code dataPath} on the benchmark
 * store. Everything is flushed (no inlined rows). The plain-DuckDB config database the lake was written with (topic,
 * entity and index config, {@code metadata_index_stamps}) sits next to the catalog, see {@link #configFile()}.
 *
 * @param state   {@code fresh} (as written and flushed) or {@code compacted} (a merged twin, see
 *                {@link LakeBuilder#compactedTwin})
 * @param dataPath the catalog's data path, {@code s3://<bucket>/}; attach with {@code OVERRIDE_DATA_PATH TRUE} as
 *                production does (see {@link #attachSql})
 * @param stamps  the index stamps written to rows (empty for L0)
 * @param plan    the topic's index plan as the router built it (also for L0, whose rows don't carry it)
 * @param newest  the newest {@code kafka_timestamp} written
 */
public record BuiltLake(Layout layout, String dataset, String state, Path catalogFile, String dataPath, String topic,
                        List<String> stamps, TopicIndexPlan plan, Instant newest) {

    public BuiltLake {
        stamps = List.copyOf(stamps);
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
        return "ATTACH 'ducklake:" + catalog.toString().replace("'", "''") + "' AS lake (DATA_PATH '" + dataPath
                + "', OVERRIDE_DATA_PATH TRUE, AUTOMATIC_MIGRATION FALSE)";
    }

    static Path configFileOf(Path catalogFile) {
        return catalogFile.resolveSibling("config.duckdb");
    }
}
