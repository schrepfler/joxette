package com.joxette.replay;

import io.swagger.v3.oas.annotations.media.Schema;

/**
 * Row-count and size statistics for a topic's general cassette table.
 *
 * <p>{@code estimatedSizeBytes} is the Parquet bytes on object storage plus an
 * estimate for the rows still inlined in the catalog.
 */
@Schema(description = "Row-count and size statistics for a topic's general cassette table.",
        example = """
            {
              "topic": "orders",
              "tableName": "lake.main.general_orders",
              "rowCount": 1048576,
              "estimatedSizeBytes": 472514560,
              "flushedSizeBytes": 471859200,
              "inlinedRows": 1450
            }""")
public record CassetteStats(
        @Schema(description = "Kafka topic name", example = "orders")
        String topic,

        @Schema(description = "DuckLake table holding this topic's data", example = "lake.main.general_orders")
        String tableName,

        @Schema(description = "Number of rows recorded for this topic", example = "1048576")
        long rowCount,

        @Schema(description = "Size of the table in bytes: flushedSizeBytes plus an estimate for the inlined rows " +
                "(priced at the Parquet bytes per flushed row, or at their raw key + value length while " +
                "nothing is flushed)",
                example = "472514560")
        long estimatedSizeBytes,

        @Schema(description = "Bytes of this table's data flushed to Parquet in object storage " +
                "(sum of ducklake_list_files' data_file_size_bytes)",
                example = "471859200")
        long flushedSizeBytes,

        @Schema(description = "Rows still inlined in the catalog, not yet flushed to Parquet", example = "1450")
        long inlinedRows
) {}
