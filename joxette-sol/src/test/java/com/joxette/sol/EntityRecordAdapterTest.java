package com.joxette.sol;

import com.joxette.replay.EntityRecord;
import com.sol.model.Event;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import java.util.List;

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
}
