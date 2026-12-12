package com.joxette.reroute;

import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * What one chunk holds in storage now (spec 11.4 step 2, "S"): the topic's rows of every routed and source entity type
 * (from {@code rr_stored_<type>}) and the general copies of the chunk's source positions. Entity rows include those at
 * positions without a source row ({@code noSource}).
 *
 * @param entityOnly       whether the job's source is the entity tables ({@code entity_only} topic)
 * @param routedTypes      the types the job rewrites
 * @param extraSourceTypes source types that are not routed: read only
 * @param entity           type → position → its stored rows (copies included)
 * @param general          position → its general copies, oldest {@code recorded_at} first
 */
public record StoredRows(boolean entityOnly, Set<String> routedTypes, Set<String> extraSourceTypes,
                         Map<String, Map<Position, List<StoredEntityRow>>> entity,
                         Map<Position, List<StoredGeneralRow>> general) {

    /** One stored entity row; {@code metadataJson} is {@code CAST(metadata AS JSON)}, null for NULL. */
    public record StoredEntityRow(String entityId, int bucket, Instant recordedAt, String messageType,
                                  String metadataJson) {}

    /** One stored general copy; {@code ixStamp} null also when the table has no {@code ix_stamp} column. */
    public record StoredGeneralRow(String messageType, String metadataJson, String ixStamp, Instant recordedAt) {}

    public StoredRows {
        routedTypes = Set.copyOf(routedTypes);
        extraSourceTypes = Set.copyOf(extraSourceTypes);
        entity = Map.copyOf(entity);
        general = Map.copyOf(general);
    }

    /** The stored rows of {@code type} at {@code pos} (empty when none). */
    public List<StoredEntityRow> entityRows(String type, Position pos) {
        Map<Position, List<StoredEntityRow>> byPos = entity.get(type);
        return byPos == null ? List.of() : byPos.getOrDefault(pos, List.of());
    }

    /** The positions {@code type} has rows at. */
    public Set<Position> entityPositions(String type) {
        Map<Position, List<StoredEntityRow>> byPos = entity.get(type);
        return byPos == null ? Set.of() : byPos.keySet();
    }

    /** The general copies at {@code pos} (empty when none, always on an {@code entity_only} source). */
    public List<StoredGeneralRow> generalRows(Position pos) {
        return general.getOrDefault(pos, List.of());
    }

    /** The oldest {@code recorded_at} of any routed or source type's row at {@code pos}; null when none. */
    public Instant oldestEntityRecordedAt(Position pos) {
        return entity.values().stream()
                .map(byPos -> byPos.getOrDefault(pos, List.of()))
                .flatMap(List::stream)
                .map(StoredEntityRow::recordedAt)
                .filter(Objects::nonNull)
                .min(Comparator.naturalOrder())
                .orElse(null);
    }
}
