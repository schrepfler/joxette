package com.joxette.timeline;

import com.joxette.replay.CassetteRecord;
import com.joxette.replay.EntityRoute;
import com.joxette.replay.KafkaMessage;
import com.joxette.replay.MessageRouter;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class EntityAttributorTest {

    private static final Instant TS = Instant.parse("2026-12-06T10:00:00Z");

    @Test
    void aFailingRouterGivesNullInsteadOfThrowing() {
        MessageRouter router = mock(MessageRouter.class);
        when(router.resolveEntityRoutes(any())).thenThrow(new IllegalStateException("boom"));
        assertThat(new EntityAttributor(router).attribute("t", 0, 1, TS, "k", new byte[0], List.of())).isNull();
    }

    @Test
    void passesTheStoredHeaderTextAsUtf8BytesNotBase64Decoded() {
        MessageRouter router = mock(MessageRouter.class);
        when(router.resolveEntityRoutes(any())).thenReturn(List.of(new EntityRoute("order", "o-1", 0, null, "t")));
        StreamEntityRef ref = new EntityAttributor(router).attribute("t", 2, 7, TS, "k", null,
                List.of(new CassetteRecord.Header("order-id", "o-1"), new CassetteRecord.Header("empty", null)));

        assertThat(ref).isEqualTo(new StreamEntityRef("order", "o-1"));
        ArgumentCaptor<KafkaMessage> captor = ArgumentCaptor.forClass(KafkaMessage.class);
        verify(router).resolveEntityRoutes(captor.capture());
        KafkaMessage m = captor.getValue();
        assertThat(m.timestampMs()).isEqualTo(TS.toEpochMilli());
        assertThat(new String(m.headers().get(0).value(), StandardCharsets.UTF_8)).isEqualTo("o-1");
        assertThat(m.headers().get(1).value()).isEmpty();
    }

    @Test
    void noRouteIsNull() {
        MessageRouter router = mock(MessageRouter.class);
        when(router.resolveEntityRoutes(any())).thenReturn(List.of());
        assertThat(new EntityAttributor(router).attribute("t", 0, 1, TS, null, null, null)).isNull();
    }

    @Test
    void attributeAllReturnsEveryRouteInOrder() {
        MessageRouter router = mock(MessageRouter.class);
        when(router.resolveEntityRoutes(any())).thenReturn(List.of(
                new EntityRoute("fixture", "1", 0, null, "t"), new EntityRoute("sport", "s", 0, null, "t"),
                new EntityRoute("fixture", "2", 0, null, "t")));
        assertThat(new EntityAttributor(router).attributeAll("t", 0, 1, TS, "k", "{}".getBytes(StandardCharsets.UTF_8), List.of()))
                .containsExactly(new StreamEntityRef("fixture", "1"), new StreamEntityRef("sport", "s"), new StreamEntityRef("fixture", "2"));
    }

    @Test
    void attributeAllIsEmptyWhenRoutingFails() {
        MessageRouter router = mock(MessageRouter.class);
        when(router.resolveEntityRoutes(any())).thenThrow(new IllegalStateException("boom"));
        assertThat(new EntityAttributor(router).attributeAll("t", 0, 1, TS, "k", null, List.of())).isEmpty();
    }
}
