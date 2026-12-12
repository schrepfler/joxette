package com.joxette.bench.data;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.SerializationFeature;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * The shape of a recorded topic, without any message value or id (spec 6.3): per message type its share, a JSON
 * skeleton (paths and type names only: {@code "string"}, {@code "long"}, {@code "double"}, {@code "bool"},
 * {@code "null"}, objects, and arrays holding one element skeleton) and value-size percentiles, plus partition count,
 * per-entity burstiness, header keys with value types, and the statistics of the two indexed fields.
 *
 * <p>Bursts: one entity's messages with gaps of at most {@link ShapeProfiler#BURST_GAP}; mean and standard deviation
 * of the messages per burst.
 *
 * @param burstSizeShares          share of bursts by size bucket: index 0 holds size 1, index b sizes
 *                                 2^(b-1)+1 .. 2^b
 * @param messagesPerDay           the seed's message rate, to scale entity counts to a tier's rate
 * @param activeEntitiesPerMinute  mean distinct entities per minute holding messages
 * @param keyIsEntityIdShare       share of entity messages whose Kafka key equals the entity id
 * @param leaves                   per leaf path statistics, see {@link LeafStats}
 * @param note                     how the profile was derived
 */
public record ShapeProfile(List<TypeShape> types, int partitions, double entityBurstMean, double entityBurstStdDev,
                           double[] burstSizeShares, int entitiesPerDay, double messagesPerDay, double activeEntitiesPerMinute,
                           double keyIsEntityIdShare, List<HeaderShape> headers, FieldStats indexedString,
                           FieldStats indexedLong, Map<String, LeafStats> leaves, String note) {

    public ShapeProfile {
        leaves = leaves == null ? new TreeMap<>() : new TreeMap<>(leaves);   // sorted: stable diffs of the committed file
    }

    /** Classpath location of the committed profile. */
    public static final String RESOURCE = "bench/fixture-shape.json";

    /** The percentiles {@link TypeShape#valueSizePercentiles()} holds, in order. */
    public static final double[] SIZE_PERCENTILES = {0, 10, 25, 50, 75, 90, 99, 100};

    private static final ObjectMapper JSON = JsonMapper.builder().enable(SerializationFeature.INDENT_OUTPUT).build();

    /**
     * @param share                 of all messages
     * @param valueSizePercentiles  value bytes at {@link #SIZE_PERCENTILES}
     * @param entityIdPath          the matcher expression that labels this type, null for messages no matcher takes
     */
    public record TypeShape(String messageType, double share, JsonNode skeleton, int[] valueSizePercentiles,
                            String entityIdPath) {}

    /** A header key, its value type ({@code "long"} if every value parses as one, else {@code "string"}), share of messages carrying it. */
    public record HeaderShape(String key, String valueType, double share) {}

    /**
     * Statistics of one indexed field.
     *
     * @param presentShare    share of all messages where the path yields a value
     * @param distinctPerDay  distinct values per day of seed
     * @param topShares       shares of the most frequent values among messages holding the field, descending (at most
     *                        {@link ShapeProfiler#TOP_SHARES}); the values themselves are not kept
     */
    public record FieldStats(String path, String type, double presentShare, int distinctPerDay, double[] topShares) {}

    /**
     * Per leaf path (arrays as {@code [*]}): distinct values per day, for strings mean length, and occurrences per day;
     * the generator draws each leaf from a pool of that size (unique or rate-scaled for message-bound values, see
     * {@code SyntheticGenerator}) so the synthetic data compresses like the real data.
     */
    public record LeafStats(int distinctPerDay, int avgLength, long occurrencesPerDay) {}

    public static ShapeProfile load(Path path) {
        try {
            return JSON.readValue(Files.readString(path), ShapeProfile.class);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public void save(Path path) {
        try {
            if (path.getParent() != null) Files.createDirectories(path.getParent());
            Files.writeString(path, JSON.writeValueAsString(this) + "\n");
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
