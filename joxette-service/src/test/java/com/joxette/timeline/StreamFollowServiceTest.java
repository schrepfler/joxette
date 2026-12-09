package com.joxette.timeline;

import com.joxette.api.error.ConflictException;
import com.joxette.api.sse.SseEventWriter;
import com.joxette.config.JoxetteProperties;
import com.joxette.config.events.TopicConfigChanged;
import com.joxette.lifecycle.BackgroundTaskRegistry;
import com.joxette.recording.CassetteRecordingBus;
import com.joxette.recording.WriteBatch;
import com.joxette.recording.WriteResult;
import com.joxette.replay.CassetteRecord;
import com.joxette.replay.EntityRecord;
import com.joxette.replay.EntityRoute;
import com.joxette.replay.KafkaMessage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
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
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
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
        assertThatThrownBy(() -> service(bus).open(StreamQuery.forFollow("a,b,c", null, null, null, null, null), writer(emitter)))
                .isInstanceOf(ConflictException.class);
        assertThat(bus.activeSubscriptionCount()).isZero();
    }

    @Test
    void aFailureWhileOpeningTheThirdSubscriptionReleasesTheFirstTwo() {
        FlakyBus bus = new FlakyBus(props, 3);
        SseEmitter emitter = new SseEmitter(0L);
        assertThatThrownBy(() -> service(bus).open(StreamQuery.forFollow("a,b,c", null, null, null, null, null), writer(emitter)))
                .isInstanceOf(IllegalStateException.class);
        assertThat(bus.activeSubscriptionCount()).isZero();
        hub.dispatch(new TopicConfigChanged("a", "paused"));   // nothing registered that could throw or leak
    }

    @Test
    void disconnectReleasesSubscriptionsHubRegistrationAndTasks() {
        CassetteRecordingBus bus = new CassetteRecordingBus(props);
        SseEmitter emitter = new SseEmitter(0L);
        SseEventWriter writer = writer(emitter);
        StreamFollowSession session = service(bus).open(StreamQuery.forFollow("a,b,c", null, null, null, null, null), writer);
        assertThat(bus.activeSubscriptionCount()).isEqualTo(3);

        writer.close();   // the client went away: the next heartbeat write fails and closes the session
        await().atMost(java.time.Duration.ofSeconds(8)).until(session::isClosed);
        assertThat(bus.activeSubscriptionCount()).isZero();
        await().atMost(java.time.Duration.ofSeconds(5)).until(() -> tasks.getRunningTasks().isEmpty());
    }

    @Test
    void shutdownReleasesSubscriptions() {
        CassetteRecordingBus bus = new CassetteRecordingBus(props);
        StreamFollowSession session = service(bus).open(StreamQuery.forFollow("a,b,c", null, null, null, null, null), writer(new SseEmitter(0L)));
        assertThat(bus.activeSubscriptionCount()).isEqualTo(3);
        tasks.stop();
        await().atMost(java.time.Duration.ofSeconds(5)).until(session::isClosed);
        assertThat(bus.activeSubscriptionCount()).isZero();
    }

    @Test
    void liveEntityLanesUseTheRoutedIdAndDropEventsWithoutOne() {
        EntityAttributor attributor = mock(EntityAttributor.class);
        StreamQuery q = StreamQuery.forFollow("t", null, null, "entity:fixture", null, null);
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
        StreamQuery q = StreamQuery.forFollow("t", null, null, "partition", null, new String[] {"hide:partition:9"});
        StreamFollowService.toEvent(liveRecord(), q, attributor);
        verify(attributor, never()).attributeAll(any(), anyInt(), anyLong(), any(), any(), any(), any());
    }

    @Test
    void liveEntityHideFilterDropsEventsOfThatEntity() {
        EntityAttributor attributor = mock(EntityAttributor.class);
        when(attributor.attributeAll(any(), anyInt(), anyLong(), any(), any(), any(), any()))
                .thenReturn(List.of(new StreamEntityRef("fixture", "42")));
        StreamQuery hidden = StreamQuery.forFollow("t", null, null, null, null, new String[] {"hide:entity:fixture:42"});
        StreamQuery other = StreamQuery.forFollow("t", null, null, null, null, new String[] {"hide:entity:fixture:7"});
        assertThat(StreamFollowService.toEvent(liveRecord(), hidden, attributor)).isNull();
        assertThat(StreamFollowService.toEvent(liveRecord(), other, attributor)).isNotNull();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "only:partition:0                   | true",
            "only:partition:1                   | false",
            "only:partition:1;only:partition:0  | true",
            "only:partition:0;only:topic:other  | false",
            "only:partition:0;hide:key:k        | false",
    })
    void liveOnlyFiltersKeepMatchingEventsOrWithinAKeyAndAcrossKeys(String filters, boolean kept) {
        StreamQuery q = StreamQuery.forFollow("t", null, null, null, null, filters.split(";"));
        assertThat(StreamFollowService.toEvent(liveRecord(), q, null) != null).isEqualTo(kept);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "only:entity:fixture:42                        | true",
            "only:entity:fixture:7                         | false",
            "only:entity:fixture:7;only:entity:fixture:42  | true",
            "only:entity:fixture:(none)                    | false",
            "only:entity:sport:(none)                      | true",
    })
    void liveEntityOnlyFilterKeepsEventsOfThatEntity(String filters, boolean kept) {
        EntityAttributor attributor = mock(EntityAttributor.class);
        when(attributor.attributeAll(any(), anyInt(), anyLong(), any(), any(), any(), any()))
                .thenReturn(List.of(new StreamEntityRef("fixture", "42")));
        StreamQuery q = StreamQuery.forFollow("t", null, null, null, null, filters.split(";"));
        assertThat(StreamFollowService.toEvent(liveRecord(), q, attributor) != null).isEqualTo(kept);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "only:entity:order:o-1       | fixture | 42 | true",
            "only:entity:order:o-2       | fixture | 42 | false",
            "only:entity:fixture:42      | fixture | 42 | true",
            "only:entity:fixture:42      | fixture | 7  | false",
            "only:entity:fixture:(none)  | sport   | 1  | true",
    })
    void aTypeWideRecordTakesOtherEntityTypesFromTheRoutingRules(String filter, String routedType, String routedId, boolean kept) {
        EntityAttributor attributor = mock(EntityAttributor.class);
        when(attributor.attributeAll(any(), anyInt(), anyLong(), any(), any(), any(), any()))
                .thenReturn(List.of(new StreamEntityRef(routedType, routedId)));
        StreamQuery q = StreamQuery.forFollow(null, null, "order", null, null, new String[]{filter});
        EntityRecord r = new EntityRecord("o-1", null, "orders.events", 0, 7, Instant.parse("2026-12-06T10:00:00Z"),
                Instant.parse("2026-12-06T10:00:01Z"), "k", null, List.of());
        assertThat(StreamFollowService.toEvent(r, "order", q, attributor) != null).isEqualTo(kept);
    }

    /** Collects the data of every SSE event the session sends. */
    static final class CapturingEmitter extends SseEmitter {
        final List<String> data = new java.util.concurrent.CopyOnWriteArrayList<>();
        CapturingEmitter() { super(0L); }
        @Override public void send(SseEventBuilder builder) {
            StringBuilder sb = new StringBuilder();
            builder.build().forEach(d -> sb.append(d.getData()));
            data.add(sb.toString());
        }
    }

    @Test
    void anEntityTypeFollowSubscribesOnceTypeWideAndEmitsEachEntitysEvents() {
        CassetteRecordingBus bus = spy(new CassetteRecordingBus(props));
        when(catalog.resolve(any())).thenReturn(ResolvedSource.ofEntityType("order", List.of("orders.events", "payments.events"), Map.of()));
        when(catalog.laneStates(any())).thenReturn(Map.of("orders.events", LaneStatus.State.RECORDING));
        CapturingEmitter emitter = new CapturingEmitter();
        StreamFollowSession session = service(bus).open(StreamQuery.forFollow(null, null, "order", null, null, null), writer(emitter));
        try {
            verify(bus, times(1)).subscribeEntityType("order", 2);   // sized for both routed topics
            verify(bus, never()).subscribeTopic(any());
            assertThat(bus.activeSubscriptionCount()).isEqualTo(1);
            KafkaMessage m = new KafkaMessage("orders.events", 0, 42L, 1_700_000_000_000L, "k",
                    "{}".getBytes(java.nio.charset.StandardCharsets.UTF_8), List.of());
            bus.publish(new WriteBatch("orders.events", java.util.Set.of(), List.of(), List.of(), List.of(),
                    List.of(new WriteBatch.EntityWriteItem(List.of(new EntityRoute("order", "o-1", 0, null, "orders.events")), m)),
                    java.util.concurrent.CompletableFuture.completedFuture(new WriteResult("orders.events", 1, 0))));
            await().atMost(java.time.Duration.ofSeconds(5)).untilAsserted(() -> assertThat(emitter.data)
                    .anySatisfy(d -> assertThat(d).contains("\"lane\":\"o-1\"").contains("\"type\":\"order\"").contains("\"id\":\"o-1\"")));
        } finally {
            session.close();
        }
        assertThat(bus.activeSubscriptionCount()).isZero();
    }

    @Test
    void anEntityTypeFollowCountsOneSubscriptionTowardsCapacity() {
        CassetteRecordingBus bus = new CassetteRecordingBus(props);
        props.getReplay().getFollow().setMaxSubscriptions(1);
        when(catalog.resolve(any())).thenReturn(ResolvedSource.ofEntityType("order", List.of("a", "b"), Map.of()));
        bus.subscribeTopic("x");
        assertThatThrownBy(() -> service(bus).open(StreamQuery.forFollow(null, null, "order", null, null, null), writer(new SseEmitter(0L))))
                .isInstanceOf(ConflictException.class);
        assertThat(bus.activeSubscriptionCount()).isEqualTo(1);
    }

    @Test
    void aTypeWideRecordBecomesAnEventInItsEntitysLane() {
        StreamQuery q = StreamQuery.forFollow(null, null, "order", null, null, null);
        EntityRecord r = new EntityRecord("o-1", null, "orders.events", 0, 7, Instant.parse("2026-12-06T10:00:00Z"),
                Instant.parse("2026-12-06T10:00:01Z"), "k", null, List.of());
        StreamEvent e = StreamFollowService.toEvent(r, "order", q);
        assertThat(e.lane()).isEqualTo("o-1");
        assertThat(e.entity()).isEqualTo(new StreamEntityRef("order", "o-1"));
    }

    // ------------------------------------------------------------------ dim chips

    private static CassetteRecord bigRecord(String json, List<CassetteRecord.Header> headers) {
        String value = json == null ? null
                : java.util.Base64.getUrlEncoder().withoutPadding().encodeToString(json.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        return new CassetteRecord("t", 0, 7, Instant.parse("2026-12-06T10:00:00Z"),
                Instant.parse("2026-12-06T10:00:01Z"), "k", value, headers, "Paid");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "json:$.deep.code:C1                  | true",
            "json:$.deep.code:C2                  | false",
            "json:$.deep.code:(none)              | true",
            "header:region:eu                     | false",
            "header:region:us                     | true",
            "header:other:(none)                  | false",
            "messageType:Paid;json:$.deep.code:C9 | true",
            "messageType:Paid;key:k;partition:0   | false",
    })
    void liveEventsCarryWhetherTheFullRecordMissesADimChip(String dims, boolean dimmed) {
        String json = "{\"pad\":\"" + "x".repeat(4 * StreamLimits.PREVIEW_CHARS) + "\",\"deep\":{\"code\":\"C2\"}}";
        StreamQuery q = StreamQuery.forFollow("t", null, null, null, null, null, dims.split(";"));
        StreamEvent e = StreamFollowService.toEvent(bigRecord(json, List.of(new CassetteRecord.Header("region", "eu"))), q, null);
        assertThat(e.dimmed()).isEqualTo(dimmed);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"not json", "''"})
    void aJsonDimChipOnAValueThatIsNotJsonDoesNotDim(String value) {
        StreamQuery q = StreamQuery.forFollow("t", null, null, null, null, null, new String[]{"json:$.a:1"});
        assertThat(StreamFollowService.toEvent(bigRecord(value, List.of()), q, null).dimmed()).isFalse();
        assertThat(StreamFollowService.toEvent(bigRecord(null, List.of()), q, null).dimmed()).isFalse();
    }

    @Test
    void liveEventsWithoutDimChipsCarryNoDimmedFlag() {
        assertThat(StreamFollowService.toEvent(liveRecord(), StreamQuery.forFollow("t", null, null, null, null, null), null).dimmed()).isNull();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "entity:fixture:42      | false",
            "entity:fixture:7       | true",
            "entity:fixture:(none)  | true",
            "entity:sport:(none)    | false",
    })
    void aLiveEntityDimChipJudgesTheRoutedEntity(String dims, boolean dimmed) {
        EntityAttributor attributor = mock(EntityAttributor.class);
        when(attributor.attributeAll(any(), anyInt(), anyLong(), any(), any(), any(), any()))
                .thenReturn(List.of(new StreamEntityRef("fixture", "42")));
        StreamQuery q = StreamQuery.forFollow("t", null, null, null, null, null, new String[]{dims});
        assertThat(StreamFollowService.toEvent(liveRecord(), q, attributor).dimmed()).isEqualTo(dimmed);
        // without routing rules the chip cannot be judged: not dimmed
        assertThat(StreamFollowService.toEvent(liveRecord(), q, null).dimmed()).isFalse();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "entity:order:o-1       | false",
            "entity:order:o-2       | true",
            "entity:fixture:42      | false",
            "entity:fixture:7       | true",
    })
    void aTypeWideRecordJudgesItsOwnTypeAndOtherTypesByTheRoutingRules(String dims, boolean dimmed) {
        EntityAttributor attributor = mock(EntityAttributor.class);
        when(attributor.attributeAll(any(), anyInt(), anyLong(), any(), any(), any(), any()))
                .thenReturn(List.of(new StreamEntityRef("fixture", "42")));
        StreamQuery q = StreamQuery.forFollow(null, null, "order", null, null, null, new String[]{dims});
        EntityRecord r = new EntityRecord("o-1", null, "orders.events", 0, 7, Instant.parse("2026-12-06T10:00:00Z"),
                Instant.parse("2026-12-06T10:00:01Z"), "k", null, List.of());
        assertThat(StreamFollowService.toEvent(r, "order", q, attributor).dimmed()).isEqualTo(dimmed);
    }

    // ------------------------------------------------------------------ metadata index (C7)

    /**
     * A session attributes a live topic record from its bus metadata when the stamp is trusted (reads on), from the router
     * when reads are off; a router reload mid-session (registry invalidated) is picked up on the next record.
     */
    @ParameterizedTest(name = "read-enabled={0}")
    @CsvSource({"true, f-meta, 2", "false, f-router, 0"})
    void aSessionAttributesFromTheBusMetadata_whenReadsAreOn(boolean readEnabled, String expected, int expectedLoads) {
        com.joxette.index.TopicIndexPlan plan = com.joxette.index.TopicIndexPlan.build("feed",
                List.of(new com.joxette.index.TopicIndexPlan.EntityRule("fixture", List.of(new com.joxette.management.EntitySourceConfig
                        .MatcherConfig(null, com.joxette.management.IdSource.VALUE, "$.id")))), List.of());
        AtomicInteger loads = new AtomicInteger();
        com.joxette.index.StampRegistry registry = new com.joxette.index.StampRegistry(() -> {
            loads.incrementAndGet();
            return new com.joxette.index.StampRegistry.Snapshot(
                    Map.of(plan.stamp(), com.joxette.index.TopicIndexPlan.parseCanonical(plan.canonicalConfig())),
                    Map.of("feed", List.of(plan.stamp())), Map.of(), java.util.Set.of("general_feed"));
        });
        com.joxette.replay.MessageRouter router = mock(com.joxette.replay.MessageRouter.class);
        when(router.resolveEntityRoutes(any())).thenReturn(List.of(new EntityRoute("fixture", "f-router", 0, null, "feed")));
        IndexReadResolver resolver = new IndexReadResolver(registry, () -> readEnabled, t -> java.util.Set.of("fixture"));
        when(catalog.resolve(any())).thenReturn(ResolvedSource.ofTopics(List.of("feed"), Map.of()));
        when(catalog.laneStates(any())).thenReturn(Map.of("feed", LaneStatus.State.RECORDING));
        CassetteRecordingBus bus = new CassetteRecordingBus(props);
        CapturingEmitter emitter = new CapturingEmitter();
        StreamFollowSession session = new StreamFollowService(catalog, bus, hub, new EntityAttributor(router), props,
                new ObjectMapper(), tasks, resolver).open(StreamQuery.forFollow("feed", null, null, "partition", null, null), writer(emitter));
        try {
            for (long offset = 1; offset <= 2; offset++) {
                if (offset == 2) registry.invalidate();   // a router reload mid-session
                com.joxette.index.IndexedMetadata md = com.joxette.index.IndexedMetadata.of(plan, Map.of("fixture", "f-meta"), Map.of(),
                        Map.of());
                org.apache.kafka.clients.consumer.ConsumerRecord<String, byte[]> r = new org.apache.kafka.clients.consumer.ConsumerRecord<>(
                        "feed", 0, offset, "k", "{}".getBytes());
                WriteBatch wb = WriteBatch.of("feed", List.of(r), List.of(r), java.util.Arrays.asList((String) null), List.of(),
                        List.of(md), plan);
                bus.publish(wb, com.joxette.recording.IndexRowCountsTestSupport.generalStored(0));
                long n = offset;
                await().atMost(java.time.Duration.ofSeconds(5)).untilAsserted(() -> assertThat(emitter.data)
                        .anySatisfy(d -> assertThat(d).contains("\"offset\":" + n).contains("\"id\":\"" + expected + "\"")));
            }
            assertThat(loads).hasValue(expectedLoads);   // at open, then once after the invalidate; none per record
        } finally {
            session.close();
        }
    }
}
