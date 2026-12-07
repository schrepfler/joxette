package com.joxette.timeline;

import com.joxette.api.error.ConflictException;
import com.joxette.api.sse.SseEventWriter;
import com.joxette.config.JoxetteProperties;
import com.joxette.config.events.TopicConfigChanged;
import com.joxette.lifecycle.BackgroundTaskRegistry;
import com.joxette.recording.CassetteRecordingBus;
import com.joxette.replay.CassetteRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class StreamFollowServiceTest {

    /** Fails the Nth topic subscription, like a bus that cannot register. */
    static final class FlakyBus extends CassetteRecordingBus {
        final AtomicInteger calls = new AtomicInteger();
        final int failOn;
        FlakyBus(JoxetteProperties p, int failOn) { super(p); this.failOn = failOn; }
        @Override public TopicSubscription subscribeTopic(String topic) {
            if (calls.incrementAndGet() == failOn) throw new IllegalStateException("subscribe failed");
            return super.subscribeTopic(topic);
        }
    }

    final JoxetteProperties props = new JoxetteProperties();
    final StreamCatalog catalog = mock(StreamCatalog.class);
    BackgroundTaskRegistry tasks;
    LaneStatusHub hub;

    @BeforeEach
    void setUp() {
        tasks = new BackgroundTaskRegistry();
        tasks.start();
        hub = new LaneStatusHub(null, null);
        props.getReplay().getFollow().setHeartbeatSeconds(1);
        when(catalog.resolve(any())).thenReturn(ResolvedSource.ofTopics(List.of("a", "b", "c"), Map.of()));
        when(catalog.laneStates(any())).thenReturn(Map.of("a", LaneStatus.State.RECORDING, "b", LaneStatus.State.RECORDING, "c", LaneStatus.State.RECORDING));
    }

    @AfterEach
    void tearDown() {
        tasks.stop();
    }

    SseEventWriter writer(SseEmitter emitter) {
        return new SseEventWriter(emitter, tasks, "test-follow-writer", () -> new IllegalStateException("shutdown"));
    }

    StreamFollowService service(CassetteRecordingBus bus) {
        return new StreamFollowService(catalog, bus, hub, new EntityAttributor(null), props, new ObjectMapper(), tasks);
    }

    @Test
    void exceedingCapacityIsA409AndOpensNothing() {
        CassetteRecordingBus bus = new CassetteRecordingBus(props);
        props.getReplay().getFollow().setMaxSubscriptions(2);
        SseEmitter emitter = new SseEmitter(0L);
        assertThatThrownBy(() -> service(bus).open(StreamQuery.forFollow("a,b,c", null, null, null, null), writer(emitter)))
                .isInstanceOf(ConflictException.class);
        assertThat(bus.activeSubscriptionCount()).isZero();
    }

    @Test
    void aFailureWhileOpeningTheThirdSubscriptionReleasesTheFirstTwo() {
        FlakyBus bus = new FlakyBus(props, 3);
        SseEmitter emitter = new SseEmitter(0L);
        assertThatThrownBy(() -> service(bus).open(StreamQuery.forFollow("a,b,c", null, null, null, null), writer(emitter)))
                .isInstanceOf(IllegalStateException.class);
        assertThat(bus.activeSubscriptionCount()).isZero();
        hub.dispatch(new TopicConfigChanged("a", "paused"));   // nothing registered that could throw or leak
    }

    @Test
    void disconnectReleasesSubscriptionsHubRegistrationAndTasks() {
        CassetteRecordingBus bus = new CassetteRecordingBus(props);
        SseEmitter emitter = new SseEmitter(0L);
        SseEventWriter writer = writer(emitter);
        StreamFollowSession session = service(bus).open(StreamQuery.forFollow("a,b,c", null, null, null, null), writer);
        assertThat(bus.activeSubscriptionCount()).isEqualTo(3);

        writer.close();   // the client went away: the next heartbeat write fails and closes the session
        await().atMost(java.time.Duration.ofSeconds(8)).until(session::isClosed);
        assertThat(bus.activeSubscriptionCount()).isZero();
        await().atMost(java.time.Duration.ofSeconds(5)).until(() -> tasks.getRunningTasks().isEmpty());
    }

    @Test
    void shutdownReleasesSubscriptions() {
        CassetteRecordingBus bus = new CassetteRecordingBus(props);
        StreamFollowSession session = service(bus).open(StreamQuery.forFollow("a,b,c", null, null, null, null), writer(new SseEmitter(0L)));
        assertThat(bus.activeSubscriptionCount()).isEqualTo(3);
        tasks.stop();
        await().atMost(java.time.Duration.ofSeconds(5)).until(session::isClosed);
        assertThat(bus.activeSubscriptionCount()).isZero();
    }

    @Test
    void liveEntityLanesUseTheRoutedIdAndDropEventsWithoutOne() {
        EntityAttributor attributor = mock(EntityAttributor.class);
        StreamQuery q = StreamQuery.forFollow("t", null, "entity:fixture", null, null);
        CassetteRecord r = new CassetteRecord("t", 0, 7, Instant.parse("2026-12-06T10:00:00Z"),
                Instant.parse("2026-12-06T10:00:01Z"), "k", null, List.of(), null);
        when(attributor.attributeAll(any(), anyInt(), anyLong(), any(), any(), any(), any()))
                .thenReturn(List.of(new StreamEntityRef("sport", "s"), new StreamEntityRef("fixture", "42")));
        StreamEvent e = StreamFollowService.toEvent(r, q, attributor);
        assertThat(e.lane()).isEqualTo("42");
        assertThat(e.entity()).isEqualTo(new StreamEntityRef("fixture", "42"));

        when(attributor.attributeAll(any(), anyInt(), anyLong(), any(), any(), any(), any())).thenReturn(List.of());
        assertThat(StreamFollowService.toEvent(r, q, attributor)).isNull();
    }

    private static CassetteRecord liveRecord() {
        return new CassetteRecord("t", 0, 7, Instant.parse("2026-12-06T10:00:00Z"),
                Instant.parse("2026-12-06T10:00:01Z"), "k", null, List.of(), null);
    }

    @Test
    void theAttributorIsNotAskedForEntityValuesWhenNoEntityDimensionOrFilterIsUsed() {
        EntityAttributor attributor = mock(EntityAttributor.class);
        StreamQuery q = StreamQuery.forFollow("t", null, "partition", null, new String[] {"hide:partition:9"});
        StreamFollowService.toEvent(liveRecord(), q, attributor);
        verify(attributor, never()).attributeAll(any(), anyInt(), anyLong(), any(), any(), any(), any());
    }

    @Test
    void liveEntityHideFilterDropsEventsOfThatEntity() {
        EntityAttributor attributor = mock(EntityAttributor.class);
        when(attributor.attributeAll(any(), anyInt(), anyLong(), any(), any(), any(), any()))
                .thenReturn(List.of(new StreamEntityRef("fixture", "42")));
        StreamQuery hidden = StreamQuery.forFollow("t", null, null, null, new String[] {"hide:entity:fixture:42"});
        StreamQuery other = StreamQuery.forFollow("t", null, null, null, new String[] {"hide:entity:fixture:7"});
        assertThat(StreamFollowService.toEvent(liveRecord(), hidden, attributor)).isNull();
        assertThat(StreamFollowService.toEvent(liveRecord(), other, attributor)).isNotNull();
    }
}
