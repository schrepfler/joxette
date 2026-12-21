package com.joxette.sol;

import com.joxette.replay.EntityRecord;
import com.sol.model.Event;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class EntityRecordAdapterTest {

    @Test
    void payloadCannotOverrideReservedDims() {
        String json = "{\"offset\": 99, \"pace\": \"x\", \"dt\": 5, \"status\": \"ok\"}";
        String value = Base64.getUrlEncoder().encodeToString(json.getBytes(StandardCharsets.UTF_8));
        EntityRecord r = new EntityRecord("e1", "order_created", "orders", 0, 7,
                Instant.EPOCH, Instant.EPOCH, null, value, List.of());

        Event e = EntityRecordAdapter.toEvent(r);

        assertEquals(7L, ((Number) e.dim("offset")).longValue());
        assertNull(e.dim("pace"));
        assertNull(e.dim("dt"));
        assertEquals("ok", e.dim("status"));
    }

    private static EntityRecord rec(String json) {
        String value = json == null ? null : Base64.getUrlEncoder().encodeToString(json.getBytes(StandardCharsets.UTF_8));
        return new EntityRecord("e1", "order_created", "orders", 0, 7,
                Instant.EPOCH, Instant.EPOCH, null, value, List.of());
    }

    private static Event adapt(String json, Map<String, Object> extra) {
        var seq = EntityRecordAdapter.toSequence("e1", List.of(rec(json)), java.util.Collections.singletonList(extra));
        return seq.events().get(0);
    }

    @Test
    void extraDimAppearsOnEvent() {
        assertEquals("v", adapt("{\"a\":1}", Map.of("ix_x", "v")).dim("ix_x"));
    }

    @Test
    void reservedDimBeatsExtraDim() {
        assertEquals("orders", adapt(null, Map.of("topic", "hijack")).dim("topic"));
    }

    @Test
    void extraDimBeatsPayloadKey() {
        assertEquals("fromIndex", adapt("{\"ix_x\":\"fromPayload\"}", Map.of("ix_x", "fromIndex")).dim("ix_x"));
    }

    @Test
    void nullOrEmptyExtraDimsChangeNothing() {
        assertEquals("ok", adapt("{\"status\":\"ok\"}", null).dim("status"));
        assertEquals("ok", adapt("{\"status\":\"ok\"}", new HashMap<>()).dim("status"));
    }

    static java.util.stream.Stream<org.junit.jupiter.params.provider.Arguments> lenientPayloads() {
        return java.util.stream.Stream.of(
                org.junit.jupiter.params.provider.Arguments.of("{\"status\":\"open\",\"score\":NaN}", "score", Double.NaN),
                org.junit.jupiter.params.provider.Arguments.of("{\"status\":\"open\",\"a\":Infinity}", "a", Double.POSITIVE_INFINITY),
                org.junit.jupiter.params.provider.Arguments.of("{\"status\":\"open\",\"a\":-Infinity}", "a", Double.NEGATIVE_INFINITY),
                org.junit.jupiter.params.provider.Arguments.of("{\"status\":\"open\",\"a\":[1,2,],}", "a", List.of(1, 2)));
    }

    /** DuckDB's JSON reader accepts non-numeric numbers and trailing commas; so does the adapter. */
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.MethodSource("lenientPayloads")
    void lenientJsonIsDecoded(String json, String key, Object expected) {
        Event e = adapt(json, null);

        assertEquals("open", e.dim("status"));
        assertEquals(expected, e.dim(key));
        assertNull(e.dim("value_raw"));
    }

    @Test
    void mismatchedExtraDimsSizeThrows() {
        assertThrows(IllegalArgumentException.class,
                () -> EntityRecordAdapter.toSequence("e1", List.of(rec(null)), List.of()));
    }
}
