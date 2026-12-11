package com.joxette.replay;

import io.swagger.v3.oas.annotations.media.Schema;

import java.util.List;

/**
 * Per-bucket storage statistics for an entity cassette table.
 *
 * <p>{@code totalEstimatedSizeBytes} is the table's Parquet bytes plus an
 * estimate for its inlined rows; per-bucket sizes are distributed
 * proportionally by row count and are approximate.
 */
@Schema(description = "Per-bucket storage statistics for an entity cassette.",
        example = """
            {
              "entityType": "order",
              "tableName": "lake.main.entity_order",
              "totalRows": 500000,
              "totalEstimatedSizeBytes": 134217728,
              "totalFlushedSizeBytes": 121634816,
              "inlinedRows": 1450,
              "buckets": [
                {"bucket": 0, "rowCount": 2012, "estimatedSizeBytes": 539648},
                {"bucket": 1, "rowCount": 1987, "estimatedSizeBytes": 532941}
              ]
            }""")
public record EntityStorageStats(
        @Schema(description = "Entity type name", example = "order")
        String entityType,

        @Schema(description = "Fully-qualified DuckLake table name", example = "lake.main.entity_order")
        String tableName,

        @Schema(description = "Total row count across all buckets", example = "500000")
        long totalRows,

        @Schema(description = "Size of the entity table in bytes: totalFlushedSizeBytes plus an estimate for the " +
                "inlined rows (priced at the Parquet bytes per flushed row, or at their raw key + value length " +
                "while nothing is flushed)",
                example = "134217728")
        long totalEstimatedSizeBytes,

        @Schema(description = "Bytes of this table's data actually flushed to Parquet in object storage " +
                "(sum of ducklake_list_files' data_file_size_bytes). Not broken down per bucket — " +
                "DuckLake's file manifest does not expose a per-bucket size, unlike the proportional " +
                "estimate used for BucketStats.estimatedSizeBytes",
                example = "121634816")
        long totalFlushedSizeBytes,

        @Schema(description = "Rows still inlined in the catalog, not yet flushed to Parquet", example = "1450")
        long inlinedRows,

        @Schema(description = "Per-bucket breakdown, ordered by bucket number")
        List<BucketStats> buckets
) {
    @Schema(description = "Row count and proportional size estimate for one entity bucket.")
    public record BucketStats(
            @Schema(description = "Entity bucket number", example = "0")
            int bucket,

            @Schema(description = "Number of rows in this bucket", example = "2012")
            long rowCount,

            @Schema(description = "Proportional estimated size in bytes (totalEstimatedSizeBytes × rowCount / totalRows)",
                    example = "539648")
            long estimatedSizeBytes
    ) {}
}
