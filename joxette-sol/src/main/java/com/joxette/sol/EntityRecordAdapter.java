package com.joxette.sol;

import tools.jackson.core.type.TypeReference;
import tools.jackson.core.json.JsonReadFeature;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import com.joxette.replay.EntityRecord;
import com.sol.model.Event;
import com.sol.model.Sequence;

import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Converts a list of {@link EntityRecord}s (all for the same entity) into a
 * {@link Sequence} that the SOL engine can process.
 *
 * <p>Mapping:
 * <ul>
 *   <li>Event name  → {@code messageType} if non-null, otherwise {@code topic}</li>
 *   <li>Event ts    → {@code timestamp} (Kafka producer timestamp)</li>
 *   <li>Dims        → all scalar fields of the record; JSON {@code value} is
 *       decoded and its top-level fields are added as individual dimensions</li>
 * </ul>
 */
public final class EntityRecordAdapter {

    /**
     * Reads payloads as leniently as DuckDB's JSON reader on the points it accepts beyond strict JSON: non-numeric
     * numbers ({@code NaN}, {@code Infinity}) and trailing commas. A loader that narrows payloads in SQL then yields the
     * same dims as one that decodes the whole payload here. (Duplicate keys still differ: DuckDB keeps the first,
     * Jackson the last.)
     */
    private static final ObjectMapper MAPPER = JsonMapper.builder()
            .enable(JsonReadFeature.ALLOW_NON_NUMERIC_NUMBERS, JsonReadFeature.ALLOW_TRAILING_COMMA)
            .build();
    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {};

    private EntityRecordAdapter() {}

    public static Sequence toSequence(String entityId, List<EntityRecord> records) {
        return toSequence(entityId, records, null);
    }

    /**
     * @param extraDims parallel to {@code records}; {@code null} or an empty map means none. Precedence on an
     *                  event: reserved dims &gt; extra dims &gt; payload keys.
     */
    public static Sequence toSequence(String entityId, List<EntityRecord> records,
                                      List<Map<String, Object>> extraDims) {
        if (extraDims != null && extraDims.size() != records.size()) {
            throw new IllegalArgumentException("extraDims size " + extraDims.size()
                    + " != records size " + records.size());
        }
        List<Event> events = new java.util.ArrayList<>(records.size());
        for (int i = 0; i < records.size(); i++) {
            events.add(toEvent(records.get(i), extraDims == null ? null : extraDims.get(i)));
        }
        Map<String, Object> seqDims = Map.of("entity_id", entityId);
        return new Sequence(entityId, events, seqDims);
    }

    /** The mapper payloads are decoded with (see {@link #MAPPER}); callers that pre-parse payload parts share it. */
    public static ObjectMapper payloadMapper() {
        return MAPPER;
    }

    static Event toEvent(EntityRecord r) {
        return toEvent(r, null);
    }

    static Event toEvent(EntityRecord r, Map<String, Object> extra) {
        Map<String, Object> dims = new HashMap<>();
        dims.put("topic",       r.topic());
        dims.put("partition",   r.partition());
        dims.put("offset",      r.offset());
        dims.put("recorded_at", r.recordedAt());
        dims.put("key",         r.key());
        dims.put("entity_id",   r.entityId());
        if (r.messageType() != null) dims.put("message_type", r.messageType());

        // Decode JSON value and add its top-level fields as individual dimensions
        if (r.value() != null) {
            try {
                byte[] bytes = Base64.getUrlDecoder().decode(r.value());
                Map<String, Object> valueMap = MAPPER.readValue(bytes, MAP_TYPE);
                // Reserved dims (record position, engine timing) always win over payload fields.
                valueMap.forEach((k, v) -> { if (!Event.RESERVED_DIMS.contains(k)) dims.put(k, v); });
            } catch (Exception ignored) {
                dims.put("value_raw", r.value());
            }
        }

        if (extra != null) {
            extra.forEach((k, v) -> { if (!Event.RESERVED_DIMS.contains(k)) dims.put(k, v); });
        }

        String eventName = r.messageType() != null ? r.messageType() : r.topic();
        return new Event(eventName, r.timestamp(), dims);
    }
}
