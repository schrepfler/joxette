package com.joxette.timeline;

import com.joxette.api.error.ResourceNotFoundException;
import com.joxette.api.error.ValidationException;
import com.joxette.replay.EntityRoute;
import com.joxette.replay.KafkaMessage;
import com.joxette.replay.MessageRouter;
import com.joxette.support.DuckDBTestSupport;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

// CursorSignature throws until a key is installed; in production CursorSigningKey does that.
@org.junit.jupiter.api.extension.ExtendWith(com.joxette.replay.CursorSigningKeyTestExtension.class)
class StreamServiceTest {

    static final Instant T0 = Instant.parse("2026-12-06T10:00:00Z");
    static final Instant T1 = Instant.parse("2026-12-06T11:00:00Z");

    Connection shared;
    StreamQueryExecutor executor;
    /** The executor's own duplicate(): StreamQueryExecutor.close() leaves it open, and it keeps the database (and its native threads) alive. */
    java.sql.Connection executorBase;
    MessageRouter router;
    StreamService service;

    @BeforeEach
    void setUp() throws Exception {
        shared = DuckDBTestSupport.newConnection();
        executorBase = ((DuckDBConnection) shared).duplicate();
        executor = new StreamQueryExecutor(executorBase, Duration.ofSeconds(5), 8);
        router = mock(MessageRouter.class);
        when(router.resolveEntityRoutes(any())).thenReturn(List.of());
        StreamSql sql = new StreamSql();
        service = new StreamService(new StreamCatalog(executor, sql), executor, sql, new EntityAttributor(router));
        DuckDBTestSupport.createGeneralCassetteTable(shared, "orders.events");
        DuckDBTestSupport.createGeneralCassetteTable(shared, "payments.events");
        DuckDBTestSupport.createEntityTable(shared, "order");
        try (var st = shared.createStatement()) {
            st.execute("INSERT INTO topic_configs (topic, mode, paused) VALUES ('orders.events', 'both', false), ('payments.events', 'general', false)");
            st.execute("INSERT INTO entity_type_configs (entity_type, bucket_count) VALUES ('order', 256)");
            st.execute("INSERT INTO entity_source_mappings (entity_type, topic) VALUES ('order', 'orders.events')");
        }
    }

    @AfterEach
    void tearDown() throws Exception {
        executor.close();
        executorBase.close();
        shared.close();
    }

    void row(String topic, int partition, long offset, int seconds, String messageType, String json) throws Exception {
        DuckDBTestSupport.insertCassetteRow(shared, topic, partition, offset, T0.plusSeconds(seconds), T0.plusSeconds(seconds),
                "k" + offset, json.getBytes(StandardCharsets.UTF_8), messageType);
    }

    static StreamQuery q(String topics, String lanesBy, String colourBy, String[] pinned) {
        return StreamQuery.of(topics, null, null, lanesBy, colourBy, null, pinned, T0, T1);
    }

    @Test
    void foldsDensityRowsIntoLanesWithColourSharesAndAddsEmptyPinnedLanes() throws Exception {
        row("orders.events", 0, 1, 5, "Created", "{}");
        row("orders.events", 1, 2, 10, "Created", "{}");
        row("orders.events", 1, 3, 70, "Paid", "{}");
        row("payments.events", 0, 1, 20, null, "{}");

        DensityResponse d = service.density(q("orders.events,payments.events", "topic", "messageType", new String[]{"ghost.topic"}), 60);

        assertThat(d.stepSeconds()).isEqualTo(60);
        assertThat(d.lanesBy()).isEqualTo("topic");
        assertThat(d.colourBy()).isEqualTo("messageType");
        assertThat(d.lanes()).extracting(DensityLane::lane).containsExactly("ghost.topic", "orders.events", "payments.events");
        DensityLane ghost = d.lanes().get(0);
        assertThat(ghost.pinned()).isTrue();
        assertThat(ghost.total()).isZero();
        assertThat(ghost.buckets()).isEmpty();
        DensityLane orders = d.lanes().get(1);
        assertThat(orders.total()).isEqualTo(3);
        assertThat(orders.buckets()).containsExactly(
                new DensityBucket(T0.toEpochMilli(), 2, Map.of("Created", 2L)),
                new DensityBucket(T0.plusSeconds(60).toEpochMilli(), 1, Map.of("Paid", 1L)));
        assertThat(d.lanes().get(2).buckets().get(0).byColour()).isEqualTo(Map.of(StreamLimits.NONE, 1L));
        assertThat(d.other()).isNull();
    }

    @Test
    void returnsAnOtherLaneWithItsTotalAndDistinctValues() throws Exception {
        long offset = 0;
        for (int type = 0; type < 55; type++) {
            for (int copy = 0; copy <= 55 - type; copy++) row("orders.events", 0, offset++, (int) (offset % 3000), "t" + type, "{}");
        }
        DensityResponse d = service.density(q("orders.events", "messageType", null, null), 3600);

        assertThat(d.lanes()).hasSize(50);
        assertThat(d.other()).isNotNull();
        assertThat(d.other().values()).isEqualTo(5);
        long expected = 0;
        for (int type = 50; type < 55; type++) expected += 56 - type;
        assertThat(d.other().total()).isEqualTo(expected);
        assertThat(d.lanes().get(0).buckets().get(0).byColour()).isEmpty();
    }

    @Test
    void keptLanesAreReturnedUnpinnedAndKeptLanesWithoutEventsAreNot() throws Exception {
        long offset = 0;
        for (int type = 0; type < 55; type++) {
            for (int copy = 0; copy <= 55 - type; copy++) row("orders.events", 0, offset++, (int) (offset % 3000), "t" + type, "{}");
        }
        DensityResponse d = service.density(StreamQuery.of("orders.events", null, null, "messageType", null, null,
                new String[]{"p"}, new String[]{"t53", "ghost"}, null, T0, T1), 3600);

        assertThat(d.lanes()).hasSize(50).extracting(DensityLane::lane).contains("p", "t53", "t47").doesNotContain("ghost", "t48");
        DensityLane kept = d.lanes().stream().filter(l -> l.lane().equals("t53")).findFirst().orElseThrow();
        assertThat(kept.pinned()).isFalse();
        assertThat(kept.total()).isEqualTo(3);
        assertThat(d.other().values()).isEqualTo(6);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "2026-12-06T10:00:30Z | 2026-12-06T10:59:10Z | 60 | 2026-12-06T10:00:00Z | 2026-12-06T11:00:00Z",
            "2026-12-06T10:00:00Z | 2026-12-06T10:00:01Z | 1  | 2026-12-06T10:00:00Z | 2026-12-06T10:00:01Z",
    })
    void alignsTheWindowToTheStep(Instant from, Instant to, long step, Instant alignedFrom, Instant alignedTo) {
        DensityResponse d = service.density(StreamQuery.of("orders.events", null, null, null, null, null, null, from, to), step);
        assertThat(d.from()).isEqualTo(alignedFrom);
        assertThat(d.to()).isEqualTo(alignedTo);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "0    | step",
            "1    | 2000",   // 3600 buckets
            "-5   | step",
            "31622401 | at most",
    })
    void rejectsBadSteps(long step, String message) {
        assertThatThrownBy(() -> service.density(q("orders.events", null, null, null), step))
                .isInstanceOf(ValidationException.class).hasMessageContaining(message);
    }

    @Test
    void anUnknownTopicIs404() {
        assertThatThrownBy(() -> service.density(q("nope", null, null, null), 60)).isInstanceOf(ResourceNotFoundException.class);
    }

    @Test
    void pagesEventsWithACursorAndAttributesEntities() throws Exception {
        for (int i = 0; i < 5; i++) row("orders.events", 0, i, i, null, "{\"order_id\":\"o-" + i + "\"}");
        when(router.resolveEntityRoutes(any(KafkaMessage.class))).thenAnswer(inv -> {
            KafkaMessage m = inv.getArgument(0);
            String json = new String(m.value(), StandardCharsets.UTF_8);
            String id = json.substring(json.indexOf("o-"), json.lastIndexOf('"'));
            return List.of(new EntityRoute("order", id, 0, "order", m.topic()));
        });
        StreamQuery query = q("orders.events", null, null, null);

        List<StreamEvent> all = new ArrayList<>();
        String cursor = null;
        int pages = 0;
        do {
            StreamEventPage page = service.events(query, 2, cursor, null);
            all.addAll(page.events());
            cursor = page.cursor();
            pages++;
            assertThat(page.hasMore()).isEqualTo(cursor != null);
        } while (cursor != null);

        assertThat(pages).isEqualTo(3);
        assertThat(all).extracting(StreamEvent::offset).containsExactly(0L, 1L, 2L, 3L, 4L);
        assertThat(all).extracting(e -> e.entity().id()).containsExactly("o-0", "o-1", "o-2", "o-3", "o-4");
        StreamEvent first = all.get(0);
        assertThat(first.lane()).isEqualTo("0");
        assertThat(first.colour()).isNull();
        assertThat(first.key()).isEqualTo("k0");
        assertThat(first.timestamp()).isEqualTo(T0);
        assertThat(first.preview()).isEqualTo("{\"order_id\":\"o-0\"}");
    }

    @Test
    void anEntitySourceAttributesEveryEventToThatEntity() throws Exception {
        String id = "o-7";
        DuckDBTestSupport.insertEntityRow(shared, "order", id, MessageRouter.computeBucket("order", id, 256), "OrderCreated",
                "orders.events", 0, 3, T0.plusSeconds(1), T0.plusSeconds(1), "k3", "{}".getBytes(StandardCharsets.UTF_8));
        StreamEventPage page = service.events(StreamQuery.of(null, "order:" + id, null, null, null, null, null, T0, T1), 10, null, null);
        assertThat(page.events()).singleElement().satisfies(e -> {
            assertThat(e.entity()).isEqualTo(new StreamEntityRef("order", id));
            assertThat(e.lane()).isEqualTo("orders.events");
        });
    }

    @Test
    void readsOneTopicRecordsValueAndHeadersByPositionNearItsTimestamp() throws Exception {
        row("orders.events", 0, 7, 5, null, "{\"a\":1}");
        row("orders.events", 1, 7, 5, null, "{\"b\":2}");
        StreamRecord r = service.record(new StreamSource.Topics(List.of("orders.events", "payments.events")),
                "orders.events", 1, 7, T0.plusSeconds(5));
        assertThat(new String(java.util.Base64.getUrlDecoder().decode(r.value()), StandardCharsets.UTF_8)).isEqualTo("{\"b\":2}");
        assertThat(r.headers()).isEmpty();
    }

    @Test
    void recordLookupsRunOnTheirOwnPoolNotTheDensityAndEventsOne() throws Exception {
        row("orders.events", 0, 7, 5, null, "{}");
        StreamQueryExecutor busy = mock(StreamQueryExecutor.class);
        when(busy.query(any(), any())).thenThrow(new AssertionError("record used the density/events pool"));
        StreamSql sql = new StreamSql();
        StreamService split = new StreamService(new StreamCatalog(busy, sql), busy, sql, new EntityAttributor(router), executor);
        assertThat(split.record(new StreamSource.Topics(List.of("orders.events")), "orders.events", 0, 7, T0.plusSeconds(5)).value())
                .isNotNull();
    }

    @Test
    void readsAnEntityRecordFromTheEntityTable() throws Exception {
        String id = "o-9";
        DuckDBTestSupport.insertEntityRow(shared, "order", id, MessageRouter.computeBucket("order", id, 256), "x",
                "orders.events", 2, 4, T0.plusSeconds(3), T0.plusSeconds(3), "k4", "{\"e\":1}".getBytes(StandardCharsets.UTF_8));
        StreamRecord r = service.record(new StreamSource.Entity("order", id), "orders.events", 2, 4, T0.plusSeconds(3));
        assertThat(new String(java.util.Base64.getUrlDecoder().decode(r.value()), StandardCharsets.UTF_8)).isEqualTo("{\"e\":1}");
    }

    @ParameterizedTest
    @CsvSource({
            "orders.events, 0, 8, 5",   // no such offset
            "orders.events, 0, 7, 9",   // right record, but more than a second away from at
    })
    void aMissingRecordIsNotFound(String topic, int partition, long offset, int atSeconds) throws Exception {
        row("orders.events", 0, 7, 5, null, "{}");
        assertThatThrownBy(() -> service.record(new StreamSource.Topics(List.of("orders.events")), topic, partition, offset,
                T0.plusSeconds(atSeconds))).isInstanceOf(ResourceNotFoundException.class);
    }

    @ParameterizedTest
    @CsvSource({"payments.events, 0, 1, topic", "orders.events, -1, 1, partition", "orders.events, 0, -1, offset"})
    void rejectsARecordOutsideTheSourceOrWithBadCoordinates(String topic, int partition, long offset, String field) {
        assertThatThrownBy(() -> service.record(new StreamSource.Topics(List.of("orders.events")), topic, partition, offset, T0))
                .isInstanceOf(ValidationException.class).hasMessageContaining(field);
    }

    @ParameterizedTest
    @CsvSource({"0", "2001"})
    void rejectsBadLimits(int limit) {
        assertThatThrownBy(() -> service.events(q("orders.events", null, null, null), limit, null, null))
                .isInstanceOf(ValidationException.class).hasMessageContaining("limit");
    }

    @Test
    void findsAnEntityAcrossTheTopicsRoutedTables() throws Exception {
        row("orders.events", 0, 1, 1, null, "{}");
        row("orders.events", 0, 2, 2, null, "{}");
        DuckDBTestSupport.insertEntityRow(shared, "order", "o-2", MessageRouter.computeBucket("order", "o-2", 256), "x",
                "orders.events", 0, 2, T0.plusSeconds(2), T0.plusSeconds(2), "k2", "{}".getBytes(StandardCharsets.UTF_8));
        StreamEventPage page = service.events(q("orders.events", null, null, null), 50, null, StreamFind.parse("entity:o-2"));
        assertThat(page.events()).extracting(StreamEvent::offset).containsExactly(2L);
    }

    @Test
    void skipsAttributionWhenNoEntityTypeRoutesTheTopics() throws Exception {
        row("payments.events", 0, 1, 1, null, "{\"order_id\":\"o-1\"}");
        StreamEventPage page = service.events(q("payments.events", null, null, null), 10, null, null);
        assertThat(page.events()).singleElement().satisfies(e -> {
            assertThat(e.entity()).isNull();
            assertThat(e.preview()).isEqualTo("{\"order_id\":\"o-1\"}");
        });
        org.mockito.Mockito.verify(router, org.mockito.Mockito.never()).resolveEntityRoutes(any());
    }

    void entityRow(String id, int partition, long offset, int seconds) throws Exception {
        DuckDBTestSupport.insertEntityRow(shared, "order", id, MessageRouter.computeBucket("order", id, 256), "x",
                "orders.events", partition, offset, T0.plusSeconds(seconds), T0.plusSeconds(seconds), "k" + offset,
                "{}".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void entityLanesCountPerEntityAndReportUnattributedEvents() throws Exception {
        row("orders.events", 0, 1, 5, null, "{}");
        row("orders.events", 0, 2, 6, null, "{}");
        row("orders.events", 0, 3, 7, null, "{}");          // routed to no order
        entityRow("o-1", 0, 1, 5);
        entityRow("o-1", 0, 2, 6);
        entityRow("o-2", 0, 2, 6);                          // offset 2 belongs to two orders

        DensityResponse d = service.density(q("orders.events", "entity:order", null, null), 60);

        assertThat(d.lanes()).extracting(DensityLane::lane, DensityLane::total)
                .containsExactly(tuple("o-1", 2L), tuple("o-2", 1L));
        assertThat(d.unattributed()).isEqualTo(1L);
        assertThat(service.density(q("orders.events", "topic", null, null), 60).unattributed()).isNull();
    }

    @Test
    void entityLaneEventsCarryTheirEntityAndAppearOncePerEntity() throws Exception {
        row("orders.events", 0, 2, 6, null, "{}");
        entityRow("o-1", 0, 2, 6);
        entityRow("o-2", 0, 2, 6);
        StreamEventPage page = service.events(q("orders.events", "entity:order", null, null), 10, null, null);
        assertThat(page.events()).extracting(StreamEvent::lane, e -> e.entity().id())
                .containsExactlyInAnyOrder(tuple("o-1", "o-1"), tuple("o-2", "o-2"));
        org.mockito.Mockito.verify(router, org.mockito.Mockito.never()).resolveEntityRoutes(any());
    }

    @Test
    void aHideEntityFilterDropsThatEntitysEventsOnATopicView() throws Exception {
        row("orders.events", 0, 1, 5, null, "{}");
        row("orders.events", 0, 2, 6, null, "{}");
        entityRow("o-1", 0, 1, 5);
        StreamQuery hide = StreamQuery.of("orders.events", null, null, "topic", null, new String[]{"hide:entity:order:o-1"}, null, T0, T1);
        assertThat(service.events(hide, 10, null, null).events()).extracting(StreamEvent::offset).containsExactly(2L);
        assertThat(service.density(hide, 60).lanes().get(0).total()).isEqualTo(1);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "payments.events | entity:order | lanesBy",    // payments.events is not routed to order
            "orders.events   | entity:ghost | lanesBy",    // no such entity type routed
    })
    void rejectsEntityLanesForUnroutedTopics(String topics, String lanes, String field) {
        assertThatThrownBy(() -> service.density(q(topics, lanes, null, null), 60))
                .isInstanceOf(ValidationException.class).hasMessageContaining(field);
    }

    @Test
    void rejectsEntityLanesOnAnEntitySource() {
        assertThatThrownBy(() -> service.density(StreamQuery.of(null, "order:o-1", null, "entity:order", null, null, null, T0, T1), 60))
                .isInstanceOf(ValidationException.class).hasMessageContaining("topics source");
    }

    @ParameterizedTest
    @ValueSource(strings = {"hide:entity:ghost:1", "only:entity:ghost:1"})
    void anUnknownEntityTypeInAFilterIsNotFound(String filter) {
        StreamQuery q = StreamQuery.of("orders.events", null, null, "topic", null, new String[]{filter}, null, T0, T1);
        assertThatThrownBy(() -> service.density(q, 60)).isInstanceOf(ResourceNotFoundException.class);
    }

    @Test
    void aSameTypeHideFilterOnEntityLanesDropsThatEntitysRows() throws Exception {
        row("orders.events", 0, 1, 5, null, "{}");
        row("orders.events", 0, 2, 6, null, "{}");
        entityRow("o-1", 0, 1, 5);
        entityRow("o-1", 0, 2, 6);
        entityRow("o-2", 0, 2, 6);
        StreamQuery hide = StreamQuery.of("orders.events", null, null, "entity:order", null, new String[]{"hide:entity:order:o-1"}, null, T0, T1);

        assertThat(service.events(hide, 10, null, null).events()).extracting(StreamEvent::offset, e -> e.entity().id())
                .containsExactly(tuple(2L, "o-2"));
        DensityResponse d = service.density(hide, 60);
        assertThat(d.lanes()).extracting(DensityLane::lane, DensityLane::total).containsExactly(tuple("o-2", 1L));
        assertThat(d.unattributed()).isZero();   // hide filters do not touch unattributed
    }

    @Test
    void colourByEntityWithTopicLanesCountsOncePerEntity() throws Exception {
        row("orders.events", 0, 1, 5, null, "{}");
        row("orders.events", 0, 2, 6, null, "{}");
        row("orders.events", 0, 3, 7, null, "{}");          // routed to no order
        entityRow("o-1", 0, 1, 5);
        entityRow("o-1", 0, 2, 6);
        entityRow("o-2", 0, 2, 6);

        DensityResponse d = service.density(q("orders.events", "topic", "entity:order", null), 60);

        assertThat(d.colourBy()).isEqualTo("entity:order");
        assertThat(d.lanes()).singleElement().satisfies(l -> {
            assertThat(l.lane()).isEqualTo("orders.events");
            assertThat(l.total()).isEqualTo(3);
            assertThat(l.buckets()).singleElement().extracting(DensityBucket::byColour)
                    .isEqualTo(Map.of("o-1", 2L, "o-2", 1L));
        });
        assertThat(d.unattributed()).isEqualTo(1L);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "only:entity:order:o-1                                              | 1",
            "only:entity:order:o-2                                              | 2",
            "only:entity:order:o-1;only:entity:order:o-2                        | 1,2",
            "only:entity:order:(none)                                           | 3",
            "only:entity:order:o-1;only:messageType:Paid                        | -",
            "only:entity:order:o-2;only:messageType:Paid                        | 2",
            "only:entity:order:o-1;only:entity:order:o-2;hide:messageType:Paid  | 1",
    })
    void entityOnlyFiltersOnATopicViewAgreeAcrossDensityEventsAndValues(String filters, String offsets) throws Exception {
        row("orders.events", 0, 1, 5, "Created", "{}");
        row("orders.events", 0, 2, 6, "Paid", "{}");
        row("orders.events", 0, 3, 7, "Created", "{}");
        entityRow("o-1", 0, 1, 5);
        entityRow("o-2", 0, 2, 6);
        StreamQuery q = StreamQuery.of("orders.events", null, null, "topic", null, filters.split(";"), null, T0, T1);
        List<Long> expected = offsets.equals("-") ? List.of() : java.util.Arrays.stream(offsets.split(",")).map(Long::valueOf).toList();

        assertThat(service.events(q, 10, null, null).events()).extracting(StreamEvent::offset).containsExactlyElementsOf(expected);
        assertThat(service.density(q, 60).lanes().stream().mapToLong(DensityLane::total).sum()).isEqualTo(expected.size());
        assertThat(service.values(q.source(), StreamDimension.filterKey("messageType", "dim"), q.filters(), null, 50, T0, T1)
                .values().stream().mapToLong(ValueCount::count).sum()).isEqualTo(expected.size());
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "topics     | only:entity:order:o-1                       | 1:o-1,2:o-1",
            "topics     | only:entity:order:o-1;only:entity:order:o-2 | 1:o-1,2:o-1,2:o-2",
            "topics     | only:entity:order:(none)                    | -",
            "entityType | only:entity:order:o-2                       | 2:o-2",
            "entityType | only:entity:order:(none)                    | -",
    })
    void sameTableOnlyFiltersTestTheEntityId(String kind, String filters, String expected) throws Exception {
        row("orders.events", 0, 1, 5, null, "{}");
        row("orders.events", 0, 2, 6, null, "{}");
        entityRow("o-1", 0, 1, 5);
        entityRow("o-1", 0, 2, 6);
        entityRow("o-2", 0, 2, 6);
        String[] f = filters.split(";");
        StreamQuery q = kind.equals("topics")
                ? StreamQuery.of("orders.events", null, null, "entity:order", null, f, null, T0, T1)
                : StreamQuery.of(null, null, "order", null, null, f, null, T0, T1);
        List<String> want = expected.equals("-") ? List.of() : List.of(expected.split(","));

        assertThat(service.events(q, 10, null, null).events()).extracting(e -> e.offset() + ":" + e.entity().id())
                .containsExactlyElementsOf(want);
        assertThat(service.density(q, 60).lanes().stream().mapToLong(DensityLane::total).sum()).isEqualTo(want.size());
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(ints = {1, 2, 3})
    void pagesSplittingOneMessagesEntitiesNeitherSkipNorRepeat(int limit) throws Exception {
        row("orders.events", 0, 2, 6, null, "{}");
        row("orders.events", 0, 3, 7, null, "{}");
        entityRow("o-1", 0, 2, 6);
        entityRow("o-2", 0, 2, 6);
        entityRow("o-3", 0, 2, 6);
        entityRow("o-1", 0, 3, 7);
        StreamQuery q = q("orders.events", "entity:order", null, null);

        List<String> seen = new ArrayList<>();
        String cursor = null;
        for (int page = 0; page < 10; page++) {
            StreamEventPage p = service.events(q, limit, cursor, null);
            p.events().forEach(e -> seen.add(e.offset() + ":" + e.entity().id()));
            if (!p.hasMore()) break;
            cursor = p.cursor();
        }
        assertThat(seen).containsExactly("2:o-1", "2:o-2", "2:o-3", "3:o-1");
    }

    @Test
    void fieldsSampleRecentValuesAndReportRoutingForTheDefaultGrouping() throws Exception {
        row("orders.events", 0, 1, 5, "Created", "{\"status\":\"PAID\"}");
        row("orders.events", 0, 2, 6, null, "{\"status\":\"OPEN\",\"n\":1}");
        FieldsResponse f = service.fields(q("orders.events", null, null, null), 2000);
        assertThat(f.paths()).extracting(FieldPath::path).containsExactly("$.status", "$.n");
        assertThat(f.entityTypes()).containsExactly("order");
        assertThat(f.messageTypes()).isTrue();
        assertThat(f.sampled()).isEqualTo(2);
        assertThat(service.fields(q("orders.events", null, null, null), 1).sampled()).isEqualTo(1);   // newest first
    }

    @ParameterizedTest
    @CsvSource({"0", "5001"})
    void rejectsBadSampleSizes(int sample) {
        assertThatThrownBy(() -> service.fields(q("orders.events", null, null, null), sample))
                .isInstanceOf(ValidationException.class).hasMessageContaining("sample");
    }

    @Test
    void fieldsSkipValuesOverTheSizeLimitButStillCountThemAsSampled() throws Exception {
        String big = "{\"huge\":\"" + "x".repeat(StreamLimits.MAX_FIELDS_VALUE_BYTES) + "\"}";
        row("orders.events", 0, 1, 5, null, big);
        row("orders.events", 0, 2, 6, null, "{\"status\":\"OPEN\"}");
        FieldsResponse f = service.fields(q("orders.events", null, null, null), 2000);
        assertThat(f.sampled()).isEqualTo(2);
        assertThat(f.paths()).extracting(FieldPath::path).containsExactly("$.status");
        assertThat(f.paths().get(0).present()).isEqualTo(0.5);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "messageType |      | 50 | Created=2,(none)=1",
            "messageType | Cr   | 50 | Created=2",
            "messageType |      | 1  | Created=2",
            "key         | k1   | 50 | k1=1",
            "entity:order|      | 50 | o-1=2,o-2=1",
    })
    void listsTheTopValuesOfADimension(String dim, String prefix, int limit, String expected) throws Exception {
        row("orders.events", 0, 1, 5, "Created", "{}");
        row("orders.events", 0, 2, 6, "Created", "{}");
        row("orders.events", 0, 3, 7, null, "{}");
        entityRow("o-1", 0, 1, 5);
        entityRow("o-1", 0, 2, 6);
        entityRow("o-2", 0, 2, 6);
        ValuesResponse r = service.values(new StreamSource.Topics(List.of("orders.events")), StreamDimension.filterKey(dim, "dim"),
                List.of(), prefix, limit, T0, T1);
        assertThat(r.values()).extracting(v -> v.value() + "=" + v.count()).containsExactly(expected.split(","));
    }

    @Test
    void leavesOutValuesLongerThanAFilterValueMayBe() throws Exception {
        String fits = "a".repeat(StreamLimits.MAX_VALUE_CHARS);
        String tooLong = "b".repeat(StreamLimits.MAX_VALUE_CHARS + 1);
        row("orders.events", 0, 1, 5, null, "{\"s\":\"" + fits + "\"}");
        row("orders.events", 0, 2, 6, null, "{\"s\":\"" + tooLong + "\"}");
        row("orders.events", 0, 3, 7, null, "{\"s\":\"" + tooLong + "\"}");
        ValuesResponse r = service.values(new StreamSource.Topics(List.of("orders.events")), StreamDimension.filterKey("json:$.s", "dim"),
                List.of(), null, 50, T0, T1);
        assertThat(r.values()).extracting(ValueCount::value).containsExactly(fits);
    }

    @ParameterizedTest
    @CsvSource({"0", "201"})
    void rejectsBadValueLimits(int limit) {
        assertThatThrownBy(() -> service.values(new StreamSource.Topics(List.of("orders.events")), StreamDimension.TOPIC,
                List.of(), null, limit, T0, T1)).isInstanceOf(ValidationException.class).hasMessageContaining("limit");
    }

    // ------------------------------------------------------------------ entity type source

    static StreamQuery typeQ(String lanesBy, String[] filters) {
        return StreamQuery.of(null, null, "order", lanesBy, null, filters, null, T0, T1);
    }

    @Test
    void anEntityTypeSourceReadsEveryEntityOfTheType() throws Exception {
        entityRow("o-1", 0, 1, 5);
        entityRow("o-1", 0, 2, 6);
        entityRow("o-2", 0, 2, 6);
        StreamQuery q = typeQ(null, null);
        DensityResponse d = service.density(q, 60);
        assertThat(d.lanesBy()).isEqualTo("entity:order");
        assertThat(d.lanes()).extracting(DensityLane::lane, DensityLane::total).containsExactly(tuple("o-1", 2L), tuple("o-2", 1L));
        assertThat(d.unattributed()).isNull();
        assertThat(service.events(q, 10, null, null).events()).extracting(e -> e.entity().id()).containsExactly("o-1", "o-1", "o-2");
        assertThat(service.events(q, 10, null, StreamFind.parse("entity:o-2")).events())
                .extracting(e -> e.entity().id()).containsExactly("o-2");
        StreamQuery hide = typeQ(null, new String[]{"hide:entity:order:o-1"});
        assertThat(service.events(hide, 10, null, null).events()).extracting(e -> e.entity().id()).containsExactly("o-2");
        assertThat(service.density(hide, 60).lanes()).extracting(DensityLane::lane).containsExactly("o-2");
        org.mockito.Mockito.verify(router, org.mockito.Mockito.never()).resolveEntityRoutes(any());
    }

    @Test
    void anEntityTypeSourceCoversTopicsWithoutAGeneralCassette() throws Exception {
        // entity_only topics have no general table and no topic_configs row the source could check
        DuckDBTestSupport.insertEntityRow(shared, "order", "o-5", MessageRouter.computeBucket("order", "o-5", 256), "x",
                "orders.only", 3, 9, T0.plusSeconds(8), T0.plusSeconds(8), "k9", "{\"s\":1}".getBytes(StandardCharsets.UTF_8));
        StreamEventPage page = service.events(typeQ("topic", null), 10, null, null);
        assertThat(page.events()).singleElement().satisfies(e -> {
            assertThat(e.lane()).isEqualTo("orders.only");
            assertThat(e.entity()).isEqualTo(new StreamEntityRef("order", "o-5"));
        });
        StreamRecord r = service.record(new StreamSource.EntityType("order"), "orders.only", 3, 9, T0.plusSeconds(8));
        assertThat(new String(java.util.Base64.getUrlDecoder().decode(r.value()), StandardCharsets.UTF_8)).isEqualTo("{\"s\":1}");
        FieldsResponse f = service.fields(typeQ(null, null), 2000);
        assertThat(f.paths()).extracting(FieldPath::path).containsExactly("$.s");
        assertThat(f.entityTypes()).containsExactly("order");
        ValuesResponse v = service.values(new StreamSource.EntityType("order"), StreamDimension.filterKey("entity:order", "dim"),
                List.of(), null, 50, T0, T1);
        assertThat(v.values()).extracting(ValueCount::value).containsExactly("o-5");
    }

    @Test
    void anEntityTypeSourceRejectsAnotherEntityTypeAndUnknownTypes() {
        assertThatThrownBy(() -> service.density(StreamQuery.of(null, null, "order", "entity:sport", null, null, null, T0, T1), 60))
                .isInstanceOf(ValidationException.class).hasMessageContaining("entity:order");
        assertThatThrownBy(() -> service.density(StreamQuery.of(null, null, "order", "topic", "entity:sport", null, null, T0, T1), 60))
                .isInstanceOf(ValidationException.class).hasMessageContaining("colourBy");
        assertThatThrownBy(() -> service.density(StreamQuery.of(null, null, "ghost", null, null, null, null, T0, T1), 60))
                .isInstanceOf(ResourceNotFoundException.class);
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(ints = {1, 2, 3})
    void pagesAnEntityTypeSourceSplittingOneMessagesEntities(int limit) throws Exception {
        entityRow("o-1", 0, 2, 6);
        entityRow("o-2", 0, 2, 6);
        entityRow("o-3", 0, 2, 6);
        entityRow("o-1", 0, 3, 7);
        List<String> seen = new ArrayList<>();
        String cursor = null;
        for (int page = 0; page < 10; page++) {
            StreamEventPage p = service.events(typeQ(null, null), limit, cursor, null);
            p.events().forEach(e -> seen.add(e.offset() + ":" + e.entity().id()));
            if (!p.hasMore()) break;
            cursor = p.cursor();
        }
        assertThat(seen).containsExactly("2:o-1", "2:o-2", "2:o-3", "3:o-1");
    }

    static StreamSource source(String kind) {
        return switch (kind) {
            case "topics" -> new StreamSource.Topics(List.of("orders.events", "payments.events"));
            case "entity" -> new StreamSource.Entity("order", "o-1");
            default -> new StreamSource.EntityType("order");
        };
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "topics     | 5 | 70",
            "entity     | 6 | 40",
            "entityType | 6 | 90",   // its latest row is from an entity_only topic
    })
    void rangeIsTheFirstAndLastKafkaTimestampOfTheSource(String kind, int first, int last) throws Exception {
        try (var st = shared.createStatement()) {
            st.execute("INSERT INTO topic_configs (topic, mode, paused) VALUES ('orders.only', 'entity_only', false)");
            st.execute("INSERT INTO entity_source_mappings (entity_type, topic) VALUES ('order', 'orders.only')");
        }
        row("orders.events", 0, 1, 5, null, "{}");
        row("payments.events", 0, 1, 70, null, "{}");
        entityRow("o-1", 0, 1, 6);
        entityRow("o-1", 0, 2, 40);
        DuckDBTestSupport.insertEntityRow(shared, "order", "o-2", MessageRouter.computeBucket("order", "o-2", 256), "x",
                "orders.only", 0, 3, T0.plusSeconds(90), T0.plusSeconds(90), "k3", "{}".getBytes(StandardCharsets.UTF_8));

        StreamRange r = service.range(source(kind));

        assertThat(r.from()).isEqualTo(T0.plusSeconds(first));
        assertThat(r.to()).isEqualTo(T0.plusSeconds(last));
    }

    @ParameterizedTest
    @CsvSource({"topics", "entity", "entityType"})
    void rangeOfAnEmptySourceIsNullNull(String kind) {
        assertThat(service.range(source(kind))).isEqualTo(new StreamRange(null, null));
    }

    @Test
    void rangeChecksTheSourceLikeTheOtherReads() throws Exception {
        try (var st = shared.createStatement()) {
            st.execute("INSERT INTO topic_configs (topic, mode, paused) VALUES ('orders.only', 'entity_only', false)");
        }
        assertThatThrownBy(() -> service.range(new StreamSource.Topics(List.of("nope")))).isInstanceOf(ResourceNotFoundException.class);
        assertThatThrownBy(() -> service.range(new StreamSource.EntityType("ghost"))).isInstanceOf(ResourceNotFoundException.class);
        assertThatThrownBy(() -> service.range(new StreamSource.Topics(List.of("orders.only"))))
                .isInstanceOf(ValidationException.class).hasMessageContaining("entity_only");
    }

    // ------------------------------------------------------------------ header keys

    static final String ORDERS_TABLE = "lake.main.general_orders_events";

    /** Replaces the headers of the rows of {@code table} at {@code offset}; {@code kv} is key, value, key, value, … */
    void headers(String table, long offset, String... kv) throws Exception {
        StringBuilder list = new StringBuilder("[");
        for (int i = 0; i < kv.length; i += 2) {
            if (i > 0) list.append(", ");
            list.append("{'key': '").append(kv[i]).append("', 'value': '").append(kv[i + 1]).append("'}");
        }
        list.append("]");
        try (var st = shared.createStatement()) {
            st.execute("UPDATE " + table + " SET headers = " + list + " WHERE kafka_offset = " + offset);
        }
    }

    /** Four rows in the window (one without headers) and one after it. */
    void headerRows() throws Exception {
        for (int offset = 1; offset <= 4; offset++) row("orders.events", 0, offset, 4 + offset, null, "{}");
        row("orders.events", 0, 5, 4000, null, "{}");                         // after T1
        headers(ORDERS_TABLE, 1, "status-code", "200", "trace-id", "t1");
        headers(ORDERS_TABLE, 2, "status-code", "404", "status-code", "200");  // twice in one row: present once
        headers(ORDERS_TABLE, 3, "status-code", "200", "Content_Type", "json");
        headers(ORDERS_TABLE, 4, "a%b", "1", "a_b", "2", "axb", "3", "long", "x".repeat(129));
        headers(ORDERS_TABLE, 5, "late", "x");
    }

    @Test
    void headerKeysWithoutASearchCountTheNewestRowsOfTheWindow() throws Exception {
        headerRows();
        row("orders.events", 0, 6, 9, null, "{}");                             // no headers: read, carries none

        HeaderKeysResponse r = service.headerKeys(q("orders.events", null, null, null), null, 20);

        assertThat(r.sampled()).isEqualTo(5);
        assertThat(r.keys()).extracting(HeaderKey::key)
                .containsExactly("status-code", "Content_Type", "a%b", "a_b", "axb", "long", "trace-id");
        HeaderKey status = r.keys().get(0);
        assertThat(status.present()).isEqualTo(0.6);
        assertThat(status.distinct()).isEqualTo(2);
        assertThat(status.sampleValues()).containsExactly("200", "404");
        HeaderKey longValue = r.keys().get(5);
        assertThat(longValue.distinct()).isEqualTo(1);                          // counted
        assertThat(longValue.sampleValues()).isEmpty();                         // but not listed
        assertThat(service.headerKeys(q("orders.events", null, null, null), "", 1).keys())
                .extracting(HeaderKey::key).containsExactly("status-code");      // an empty q is no search
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "STATUS | status-code",
            "type   | Content_Type",
            "a_b    | a_b",            // _ is literal: axb does not match
            "A_B    | a_b",
            "a%     | a%b",            // % is literal
            "late   | ''",             // only after the window
    })
    void headerKeysSearchEveryRowOfTheWindowCaseInsensitivelyAndLiterally(String search, String expected) throws Exception {
        headerRows();
        HeaderKeysResponse r = service.headerKeys(q("orders.events", null, null, null), search, 20);
        assertThat(r.sampled()).isEqualTo(4);
        assertThat(r.keys()).extracting(HeaderKey::key)
                .containsExactly(expected.isEmpty() ? new String[0] : expected.split(","));
    }

    @ParameterizedTest
    @CsvSource({"0", "51"})
    void rejectsBadHeaderKeyLimits(int limit) {
        assertThatThrownBy(() -> service.headerKeys(q("orders.events", null, null, null), null, limit))
                .isInstanceOf(ValidationException.class).hasMessageContaining("limit");
    }

    @ParameterizedTest
    @CsvSource({"1", "50"})
    void acceptsHeaderKeyLimitsInRange(int limit) {
        assertThat(service.headerKeys(q("orders.events", null, null, null), null, limit).keys()).isEmpty();
    }

    @ParameterizedTest
    @CsvSource({"128, true", "129, false"})
    void aHeaderKeySearchIsAtMost128Characters(int length, boolean ok) {
        String search = "k".repeat(length);
        if (ok) {
            assertThat(service.headerKeys(q("orders.events", null, null, null), search, 20).keys()).isEmpty();
        } else {
            assertThatThrownBy(() -> service.headerKeys(q("orders.events", null, null, null), search, 20))
                    .isInstanceOf(ValidationException.class).hasMessageContaining("q");
        }
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "topics     | from-topic",
            "entity     | from-entity",
            "entityType | from-entity,from-only",   // the entity_only topic's rows only come through the type
    })
    void headerKeysReadEverySourceKind(String kind, String expected) throws Exception {
        try (var st = shared.createStatement()) {
            st.execute("INSERT INTO topic_configs (topic, mode, paused) VALUES ('orders.only', 'entity_only', false)");
            st.execute("INSERT INTO entity_source_mappings (entity_type, topic) VALUES ('order', 'orders.only')");
        }
        row("orders.events", 0, 1, 5, null, "{}");
        headers(ORDERS_TABLE, 1, "from-topic", "a");
        entityRow("o-1", 0, 2, 6);
        headers("lake.main.entity_order", 2, "from-entity", "b");
        DuckDBTestSupport.insertEntityRow(shared, "order", "o-2", MessageRouter.computeBucket("order", "o-2", 256), "x",
                "orders.only", 0, 3, T0.plusSeconds(7), T0.plusSeconds(7), "k3", "{}".getBytes(StandardCharsets.UTF_8));
        headers("lake.main.entity_order", 3, "from-only", "c");

        StreamQuery query = switch (kind) {
            case "topics" -> StreamQuery.of("orders.events,payments.events", null, null, null, null, null, null, T0, T1);
            case "entity" -> StreamQuery.of(null, "order:o-1", null, null, null, null, null, T0, T1);
            default -> StreamQuery.of(null, null, "order", null, null, null, null, T0, T1);
        };
        assertThat(service.headerKeys(query, null, 20).keys()).extracting(HeaderKey::key).containsExactly(expected.split(","));
    }

    @Test
    void headerKeysCheckTheSourceLikeTheOtherReads() throws Exception {
        try (var st = shared.createStatement()) {
            st.execute("INSERT INTO topic_configs (topic, mode, paused) VALUES ('orders.only', 'entity_only', false)");
        }
        assertThatThrownBy(() -> service.headerKeys(q("nope", null, null, null), null, 20))
                .isInstanceOf(ResourceNotFoundException.class);
        assertThatThrownBy(() -> service.headerKeys(q("orders.only", null, null, null), null, 20))
                .isInstanceOf(ValidationException.class).hasMessageContaining("entity_only");
        assertThatThrownBy(() -> service.headerKeys(StreamQuery.of(null, null, "ghost", null, null, null, null, T0, T1), null, 20))
                .isInstanceOf(ResourceNotFoundException.class);
    }

    // ------------------------------------------------------------------ dim chips

    /** A JSON value far longer than the preview, with the dim path after the cut. */
    static String bigJson(String code) {
        return "{\"pad\":\"" + "x".repeat(StreamLimits.PREVIEW_CHARS * 8) + "\""
                + (code == null ? "" : ",\"deep\":{\"code\":\"" + code + "\"}") + "}";
    }

    /** Offsets 1-4: big JSON (C1, eu), big JSON (C2, us), not JSON (no headers), big JSON without the path. */
    void dimRows() throws Exception {
        row("orders.events", 0, 1, 5, "Created", bigJson("C1"));
        row("orders.events", 0, 2, 6, "Paid", bigJson("C2"));
        row("orders.events", 0, 3, 7, null, "not json");
        row("orders.events", 0, 4, 8, "Paid", bigJson(null));
        headers(ORDERS_TABLE, 1, "region", "eu");
        headers(ORDERS_TABLE, 2, "region", "us");
        headers(ORDERS_TABLE, 4, "other", "x");
    }

    static StreamQuery dimQuery(String lanesBy, String dims) {
        return StreamQuery.of("orders.events", null, null, lanesBy, null, null, null, dims.split(";"), T0, T1);
    }

    static List<Long> dimmedOffsets(StreamEventPage page) {
        return page.events().stream().filter(e -> Boolean.TRUE.equals(e.dimmed())).map(StreamEvent::offset).toList();
    }

    static List<Long> offsets(String csv) {
        return csv.equals("-") ? List.of() : java.util.Arrays.stream(csv.split(",")).map(Long::valueOf).toList();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "json:$.deep.code:C1                     | 2,4",     // 3 is not JSON: undecidable, so not dimmed
            "json:$.deep.code:(none)                 | 1,2",
            "messageType:Paid                        | 1,3",
            "messageType:(none)                      | 1,2,4",
            "header:region:eu                        | 2,3,4",
            "header:region:(none)                    | 1,2",
            "key:k1                                  | 2,3,4",
            "partition:0                             | -",
            "topic:orders.events                     | -",
            "messageType:Paid;json:$.deep.code:C2    | 1,3,4",   // dimmed when it misses any chip
    })
    void eventsCarryWhetherTheFullRowMissesADimChip(String dims, String dimmed) throws Exception {
        dimRows();
        StreamEventPage page = service.events(dimQuery("topic", dims), 10, null, null);
        assertThat(page.events()).extracting(StreamEvent::offset).containsExactly(1L, 2L, 3L, 4L);
        assertThat(page.events()).allSatisfy(e -> assertThat(e.dimmed()).isNotNull());
        assertThat(dimmedOffsets(page)).containsExactlyElementsOf(offsets(dimmed));
        assertThat(page.events().get(0).preview()).hasSize(StreamLimits.PREVIEW_CHARS);   // the browser could not judge it
    }

    @Test
    void withoutDimChipsEventsCarryNoDimmedFlag() throws Exception {
        dimRows();
        assertThat(service.events(q("orders.events", "topic", null, null), 10, null, null).events())
                .extracting(StreamEvent::dimmed).containsOnlyNulls();
    }

    @Test
    void dimChipsChangeNeitherWhichEventsAreReturnedNorDensity() throws Exception {
        dimRows();
        StreamQuery plain = StreamQuery.of("orders.events", null, null, "topic", "messageType",
                new String[]{"hide:key:k4"}, null, T0, T1);
        StreamQuery dimmed = StreamQuery.of("orders.events", null, null, "topic", "messageType",
                new String[]{"hide:key:k4"}, null, new String[]{"messageType:Paid", "header:region:eu"}, T0, T1);
        assertThat(service.events(dimmed, 10, null, null).events()).extracting(StreamEvent::offset, StreamEvent::lane, StreamEvent::colour)
                .containsExactlyElementsOf(service.events(plain, 10, null, null).events().stream()
                        .map(e -> tuple(e.offset(), e.lane(), e.colour())).toList());
        assertThat(service.density(dimmed, 60)).isEqualTo(service.density(plain, 60));
        // paging is unchanged too: the cursor does not carry the dim chips
        StreamEventPage first = service.events(dimmed, 2, null, null);
        assertThat(service.events(dimmed, 2, first.cursor(), null).events()).extracting(StreamEvent::offset).containsExactly(3L);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "entity:order:o-1     | 2,3",
            "entity:order:(none)  | 1,2",
            "entity:order:o-9     | 1,2,3",
    })
    void anEntityDimChipOnATopicViewJudgesTheAttributedEntity(String dims, String dimmed) throws Exception {
        row("orders.events", 0, 1, 5, null, "{\"order_id\":\"o-1\"}");
        row("orders.events", 0, 2, 6, null, "{\"order_id\":\"o-2\"}");
        row("orders.events", 0, 3, 7, null, "{}");
        when(router.resolveEntityRoutes(any(KafkaMessage.class))).thenAnswer(inv -> {
            KafkaMessage m = inv.getArgument(0);
            String json = new String(m.value(), StandardCharsets.UTF_8);
            if (!json.contains("o-")) return List.of();
            return List.of(new EntityRoute("order", json.substring(json.indexOf("o-"), json.lastIndexOf('"')), 0, "order", m.topic()));
        });
        assertThat(dimmedOffsets(service.events(dimQuery("topic", dims), 10, null, null))).containsExactlyElementsOf(offsets(dimmed));
    }

    @Test
    void anEntityDimChipOnTopicsNoEntityTypeRoutesIsJudgedAsNone() throws Exception {
        row("payments.events", 0, 1, 5, null, "{}");
        StreamQuery onNone = StreamQuery.of("payments.events", null, null, null, null, null, null, new String[]{"entity:order:(none)"}, T0, T1);
        StreamQuery onId = StreamQuery.of("payments.events", null, null, null, null, null, null, new String[]{"entity:order:o-1"}, T0, T1);
        assertThat(service.events(onNone, 10, null, null).events()).extracting(StreamEvent::dimmed).containsExactly(false);
        assertThat(service.events(onId, 10, null, null).events()).extracting(StreamEvent::dimmed).containsExactly(true);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "topics     | entity:order:o-1     | 2:o-2",
            "topics     | entity:order:(none)  | 1:o-1,2:o-1,2:o-2",
            "entityType | entity:order:o-2     | 1:o-1,2:o-1",
    })
    void aSameTableEntityDimChipTestsTheRowsEntityId(String kind, String dims, String expected) throws Exception {
        row("orders.events", 0, 1, 5, null, "{}");
        row("orders.events", 0, 2, 6, null, "{}");
        entityRow("o-1", 0, 1, 5);
        entityRow("o-1", 0, 2, 6);
        entityRow("o-2", 0, 2, 6);
        String[] d = dims.split(";");
        StreamQuery q = kind.equals("topics")
                ? StreamQuery.of("orders.events", null, null, "entity:order", null, null, null, d, T0, T1)
                : StreamQuery.of(null, null, "order", null, null, null, null, d, T0, T1);
        StreamEventPage page = service.events(q, 10, null, null);
        assertThat(page.events()).hasSize(3);
        assertThat(page.events().stream().filter(e -> Boolean.TRUE.equals(e.dimmed())).map(e -> e.offset() + ":" + e.entity().id()))
                .containsExactlyElementsOf(List.of(expected.split(",")));
        org.mockito.Mockito.verify(router, org.mockito.Mockito.never()).resolveEntityRoutes(any());
    }

    @Test
    void anEntitySourceJudgesItsOwnTypeAndAnotherTypeByTheRoutingRules() throws Exception {
        DuckDBTestSupport.insertEntityRow(shared, "order", "o-7", MessageRouter.computeBucket("order", "o-7", 256), "x",
                "orders.events", 0, 3, T0.plusSeconds(1), T0.plusSeconds(1), "k3", "{}".getBytes(StandardCharsets.UTF_8));
        when(router.resolveEntityRoutes(any(KafkaMessage.class)))
                .thenReturn(List.of(new EntityRoute("customer", "c-1", 0, "customer", "orders.events")));
        StreamQuery own = StreamQuery.of(null, "order:o-7", null, null, null, null, null, new String[]{"entity:order:o-7"}, T0, T1);
        StreamQuery other = StreamQuery.of(null, "order:o-7", null, null, null, null, null, new String[]{"entity:customer:c-2"}, T0, T1);
        assertThat(service.events(own, 10, null, null).events()).extracting(StreamEvent::dimmed).containsExactly(false);
        assertThat(service.events(other, 10, null, null).events()).extracting(StreamEvent::dimmed).containsExactly(true);
    }

    @Test
    void historyAndFollowJudgeDimChipsTheSame() throws Exception {
        dimRows();
        String[] chips = {"json:$.deep.code:C1", "messageType:Paid", "header:region:eu", "key:k1", "json:$.deep.code:(none)"};
        for (String chip : chips) {
            StreamQuery hq = dimQuery("topic", chip);
            StreamQuery fq = StreamQuery.forFollow("orders.events", null, null, "topic", null, null, new String[]{chip});
            for (StreamEvent e : service.events(hq, 10, null, null).events()) {
                StreamRecord rec = service.record(hq.source(), e.topic(), e.partition(), e.offset(), e.timestamp());
                com.joxette.replay.CassetteRecord live = new com.joxette.replay.CassetteRecord(e.topic(), e.partition(), e.offset(),
                        e.timestamp(), e.recordedAt(), e.key(), rec.value(), rec.headers(), e.messageType());
                assertThat(StreamFollowService.toEvent(live, fq, null).dimmed()).as(chip + " @" + e.offset()).isEqualTo(e.dimmed());
            }
        }
    }
}
