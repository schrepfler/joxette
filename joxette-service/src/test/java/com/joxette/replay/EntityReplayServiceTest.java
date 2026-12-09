package com.joxette.replay;

import com.joxette.replay.transform.TransformPipeline;
import com.joxette.support.DuckDBTestSupport;
import org.jooq.DSLContext;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Integration tests for {@link EntityReplayService} against an in-memory DuckDB.
 *
 * <p>Tests cover:
 * <ul>
 *   <li>Entity event pagination and cursor navigation</li>
 *   <li>Cross-topic ordering (events from multiple source topics)</li>
 *   <li>Bucket queries and entity stats</li>
 *   <li>Known-entity listing and search with cursors</li>
 *   <li>Deduplication (same source offset recorded twice)</li>
 *   <li>Entity type validation guard</li>
 * </ul>
 */
@ExtendWith(CursorSigningKeyTestExtension.class)
class EntityReplayServiceTest {

    private static final String ENTITY_TYPE = "order";

    private Connection duckDB;
    private EntityReplayService service;

    @BeforeEach
    void setUp() throws Exception {
        duckDB = DuckDBTestSupport.newConnection();
        DuckDBTestSupport.createEntityTable(duckDB, ENTITY_TYPE);
        service = new EntityReplayService(DSL.using(duckDB, SQLDialect.DUCKDB), duckDB, new com.joxette.config.JoxetteProperties());
    }

    @AfterEach
    void tearDown() throws Exception {
        if (duckDB != null && !duckDB.isClosed()) duckDB.close();
    }

    // -------------------------------------------------------------------------
    // Basic entity event query
    // -------------------------------------------------------------------------

    @Test
    void queryEntityEvents_returnsEventsForEntityId() throws Exception {
        Instant ts = Instant.parse("2024-05-01T10:00:00Z");
        insertEntityRow("ORD-1", "orders.events", 0, 0L, ts, b("{\"order_id\":\"ORD-1\"}"));
        insertEntityRow("ORD-2", "orders.events", 0, 1L, ts.plusSeconds(1), b("{}"));

        PagedResponse<EntityRecord> page =
                service.queryEntityEvents(ENTITY_TYPE, "ORD-1", null, null, 50, null);

        assertThat(page.data()).hasSize(1);
        EntityRecord r = page.data().get(0);
        assertThat(r.entityId()).isEqualTo("ORD-1");
        assertThat(r.topic()).isEqualTo("orders.events");
        assertThat(r.offset()).isEqualTo(0L);
        assertThat(Base64.getUrlDecoder().decode(r.value()))
                .isEqualTo(b("{\"order_id\":\"ORD-1\"}"));
    }

    /** Keys are stored as their UTF-8 bytes; replay returns the key text, not DuckDB's escaped BLOB text. */
    @ParameterizedTest(name = "[{index}] {0}")
    @org.junit.jupiter.params.provider.MethodSource("com.joxette.recording.CassetteBatchWriterTest#awkwardKeys")
    void queryEntityEvents_awkwardKey_returnsTheKeyText(String key) throws Exception {
        Instant ts = Instant.parse("2024-05-01T10:00:00Z");
        DuckDBTestSupport.insertEntityRow(duckDB, ENTITY_TYPE, "ORD-1", bucketOf("ORD-1"), "testEvent",
                "orders.events", 0, 0L, ts, Instant.now(), key, b("{}"));

        PagedResponse<EntityRecord> page = service.queryEntityEvents(ENTITY_TYPE, "ORD-1", null, null, 50, null);

        assertThat(page.data()).singleElement().extracting(EntityRecord::key).isEqualTo(key);
    }

    @Test
    void queryEntityEvents_emptyResult_whenEntityNotFound() throws Exception {
        PagedResponse<EntityRecord> page =
                service.queryEntityEvents(ENTITY_TYPE, "NONEXISTENT", null, null, 50, null);

        assertThat(page.data()).isEmpty();
        assertThat(page.hasMore()).isFalse();
    }

    // -------------------------------------------------------------------------
    // Cross-topic ordering
    // -------------------------------------------------------------------------

    @Test
    void queryEntityEvents_ordersCrossTopicByTimestamp() throws Exception {
        String entity = "ORD-X";
        Instant t1 = Instant.parse("2024-01-01T09:00:00Z");
        Instant t2 = Instant.parse("2024-01-01T10:00:00Z");
        Instant t3 = Instant.parse("2024-01-01T11:00:00Z");

        // Insert from two different topics, out of chronological order
        insertEntityRow(entity, "payments.events", 0, 5L, t2, b("{\"type\":\"payment\"}"));
        insertEntityRow(entity, "orders.events",   0, 3L, t1, b("{\"type\":\"order\"}"));
        insertEntityRow(entity, "audit.log",       0, 1L, t3, b("{\"type\":\"audit\"}"));

        PagedResponse<EntityRecord> page =
                service.queryEntityEvents(ENTITY_TYPE, entity, null, null, 50, null);

        assertThat(page.data()).hasSize(3);
        // Should be ordered by timestamp ascending
        assertThat(page.data()).extracting(EntityRecord::timestamp)
                .containsExactly(t1, t2, t3);
        assertThat(page.data()).extracting(EntityRecord::topic)
                .containsExactly("orders.events", "payments.events", "audit.log");
    }

    // -------------------------------------------------------------------------
    // Pagination
    // -------------------------------------------------------------------------

    @Test
    void queryEntityEvents_paginatesWithCursor() throws Exception {
        Instant base = Instant.parse("2024-04-01T00:00:00Z");
        for (int i = 0; i < 5; i++) {
            insertEntityRow("ORD-P", "orders.events", 0, i, base.plusSeconds(i), b("v" + i));
        }

        PagedResponse<EntityRecord> page1 =
                service.queryEntityEvents(ENTITY_TYPE, "ORD-P", null, null, 2, null);
        assertThat(page1.data()).hasSize(2);
        assertThat(page1.hasMore()).isTrue();
        assertThat(page1.data()).extracting(EntityRecord::offset).containsExactly(0L, 1L);

        PagedResponse<EntityRecord> page2 =
                service.queryEntityEvents(ENTITY_TYPE, "ORD-P", null, null, 2, page1.nextCursor());
        assertThat(page2.data()).hasSize(2);
        assertThat(page2.data()).extracting(EntityRecord::offset).containsExactly(2L, 3L);

        PagedResponse<EntityRecord> page3 =
                service.queryEntityEvents(ENTITY_TYPE, "ORD-P", null, null, 2, page2.nextCursor());
        assertThat(page3.data()).hasSize(1);
        assertThat(page3.hasMore()).isFalse();
        assertThat(page3.data().get(0).offset()).isEqualTo(4L);
    }

    // -------------------------------------------------------------------------
    // Deduplication
    // -------------------------------------------------------------------------

    @Test
    void queryEntityEvents_deduplicates_keepsMostRecentRecordedAt() throws Exception {
        Instant ts = Instant.parse("2024-02-01T08:00:00Z");
        Instant recordedOld = Instant.parse("2024-02-01T08:00:00Z");
        Instant recordedNew = Instant.parse("2024-02-01T08:00:10Z");

        // Same (topic, partition, offset) — two writes with different recorded_at.
        insertEntityRowAt("ORD-D", "orders.events", 0, 0L, ts, recordedOld, b("first"));
        insertEntityRowAt("ORD-D", "orders.events", 0, 0L, ts, recordedNew, b("second"));

        PagedResponse<EntityRecord> page =
                service.queryEntityEvents(ENTITY_TYPE, "ORD-D", null, null, 50, null);

        assertThat(page.data()).hasSize(1);
        assertThat(Base64.getUrlDecoder().decode(page.data().get(0).value()))
                .isEqualTo(b("second"));
    }

    // -------------------------------------------------------------------------
    // Timestamp filter
    // -------------------------------------------------------------------------

    @Test
    void queryEntityEvents_filtersByTimestampRange() throws Exception {
        Instant t1 = Instant.parse("2024-01-01T08:00:00Z");
        Instant t2 = Instant.parse("2024-01-01T12:00:00Z");
        Instant t3 = Instant.parse("2024-01-01T16:00:00Z");

        insertEntityRow("ORD-F", "orders.events", 0, 0L, t1, null);
        insertEntityRow("ORD-F", "orders.events", 0, 1L, t2, null);
        insertEntityRow("ORD-F", "orders.events", 0, 2L, t3, null);

        PagedResponse<EntityRecord> page =
                service.queryEntityEvents(ENTITY_TYPE, "ORD-F",
                        t1.plusSeconds(1), t3.minusSeconds(1), 50, null);

        assertThat(page.data()).hasSize(1);
        assertThat(page.data().get(0).offset()).isEqualTo(1L);
    }

    // -------------------------------------------------------------------------
    // Known-entity listing and search
    // -------------------------------------------------------------------------

    @Test
    void listEntities_returnsAllByType() throws Exception {
        insertKnownEntity("order", "ORD-A", 1, "2024-01-01T00:00:00Z");
        insertKnownEntity("order", "ORD-B", 2, "2024-01-02T00:00:00Z");
        insertKnownEntity("customer", "CUST-1", 3, "2024-01-01T00:00:00Z"); // different type

        PagedResponse<EntityInfo> page = service.listEntities("order", 50, null, EntityReplayService.EntitySortBy.id);

        assertThat(page.data()).hasSize(2);
        assertThat(page.data()).extracting(EntityInfo::entityId)
                .containsExactly("ORD-A", "ORD-B"); // ordered by entity_id
    }

    @Test
    void listEntities_paginatesWithCursor() throws Exception {
        insertKnownEntity("order", "ORD-1", 1, "2024-01-01T00:00:00Z");
        insertKnownEntity("order", "ORD-2", 2, "2024-01-01T00:00:00Z");
        insertKnownEntity("order", "ORD-3", 3, "2024-01-01T00:00:00Z");

        PagedResponse<EntityInfo> page1 = service.listEntities("order", 2, null, EntityReplayService.EntitySortBy.id);
        assertThat(page1.data()).hasSize(2);
        assertThat(page1.hasMore()).isTrue();
        assertThat(page1.data()).extracting(EntityInfo::entityId).containsExactly("ORD-1", "ORD-2");

        PagedResponse<EntityInfo> page2 = service.listEntities("order", 2, page1.nextCursor(), EntityReplayService.EntitySortBy.id);
        assertThat(page2.data()).hasSize(1);
        assertThat(page2.hasMore()).isFalse();
        assertThat(page2.data().get(0).entityId()).isEqualTo("ORD-3");
    }

    // -------------------------------------------------------------------------
    // Finding I7: listing cursors (id/lastActive/mostMessages) are plain base64,
    // not HMAC-signed like TopicCursor/EntityCursor — a garbage/tampered cursor
    // must map to InvalidCursorException (400 ERR_INVALID_CURSOR via
    // GlobalExceptionHandler), not propagate the raw IllegalArgumentException /
    // NumberFormatException that used to fall through to a generic 500.
    // -------------------------------------------------------------------------

    @ParameterizedTest(name = "sortBy={0}")
    @EnumSource(EntityReplayService.EntitySortBy.class)
    void listEntities_garbageCursor_throwsInvalidCursorException(EntityReplayService.EntitySortBy sortBy) throws Exception {
        insertKnownEntity("order", "ORD-1", 1, "2024-01-01T00:00:00Z");

        assertThatThrownBy(() -> service.listEntities("order", 50, "not-valid-base64!!!", sortBy))
                .isInstanceOf(com.joxette.api.error.InvalidCursorException.class);
    }

    @Test
    void listEntities_sortByLastActive_tupleCursorWithNonNumericFirstPart_throwsInvalidCursorException() throws Exception {
        insertKnownEntity("order", "ORD-1", 1, "2024-01-01T00:00:00Z");

        // Valid base64, valid NUL-separated tuple shape, but the first component
        // (expected to be an epoch-millis long) isn't numeric -> NumberFormatException
        // at Long.parseLong(), which must also map to InvalidCursorException.
        String bogusTuple = Base64.getUrlEncoder().withoutPadding()
                .encodeToString("not-a-number\0ORD-1".getBytes(StandardCharsets.UTF_8));

        assertThatThrownBy(() -> service.listEntities(
                "order", 50, bogusTuple, EntityReplayService.EntitySortBy.lastActive))
                .isInstanceOf(com.joxette.api.error.InvalidCursorException.class);
    }

    @ParameterizedTest(name = "sortBy={0}")
    @EnumSource(value = EntityReplayService.EntitySortBy.class, names = {"lastActive", "mostMessages"})
    void listEntities_tupleCursorMissingSeparator_throwsInvalidCursorException(EntityReplayService.EntitySortBy sortBy) throws Exception {
        insertKnownEntity("order", "ORD-1", 1, "2024-01-01T00:00:00Z");

        // Valid base64 that decodes to a plain string with no NUL separator. Before
        // the fix, decodeTupleCursor returned null for this shape, which the caller
        // treated the same as "no cursor given" -- silently returning page 1 with
        // 200 instead of erroring. It must now throw InvalidCursorException.
        String noSeparator = Base64.getUrlEncoder().withoutPadding()
                .encodeToString("just-some-text-no-separator".getBytes(StandardCharsets.UTF_8));

        assertThatThrownBy(() -> service.listEntities("order", 50, noSeparator, sortBy))
                .isInstanceOf(com.joxette.api.error.InvalidCursorException.class);
    }

    @Test
    void searchEntities_garbageCursor_throwsInvalidCursorException() throws Exception {
        insertKnownEntity("order", "ORD-1", 1, "2024-01-01T00:00:00Z");

        assertThatThrownBy(() -> service.searchEntities(
                "order", "ORD", 50, "%%%not-base64%%%", EntityReplayService.EntitySortBy.id))
                .isInstanceOf(com.joxette.api.error.InvalidCursorException.class);
    }

    @Test
    void searchEntities_matchesSubstring_caseInsensitive() throws Exception {
        insertKnownEntity("order", "ORD-ALPHA", 1, "2024-01-01T00:00:00Z");
        insertKnownEntity("order", "ORD-BETA",  2, "2024-01-01T00:00:00Z");
        insertKnownEntity("order", "ORD-GAMMA", 3, "2024-01-01T00:00:00Z");

        PagedResponse<EntityInfo> page = service.searchEntities("order", "alpha", 50, null, EntityReplayService.EntitySortBy.id);

        assertThat(page.data()).hasSize(1);
        assertThat(page.data().get(0).entityId()).isEqualTo("ORD-ALPHA");
    }

    @Test
    void searchEntities_noMatch_returnsEmpty() throws Exception {
        insertKnownEntity("order", "ORD-1", 1, "2024-01-01T00:00:00Z");

        PagedResponse<EntityInfo> page = service.searchEntities("order", "XXXXXX", 50, null, EntityReplayService.EntitySortBy.id);

        assertThat(page.data()).isEmpty();
    }

    // -------------------------------------------------------------------------
    // Entity stats
    // -------------------------------------------------------------------------

    @Test
    void getEntityStats_returnsAggregates() throws Exception {
        Instant t1 = Instant.parse("2024-03-01T10:00:00Z");
        Instant t2 = Instant.parse("2024-03-01T11:00:00Z");
        Instant t3 = Instant.parse("2024-03-01T12:00:00Z");

        insertEntityRow("ORD-S", "orders.events",   0, 0L, t1, b("e1"));
        insertEntityRow("ORD-S", "orders.events",   0, 1L, t2, b("e2"));
        insertEntityRow("ORD-S", "payments.events", 0, 0L, t3, b("e3"));

        insertKnownEntity("order", "ORD-S", 9, t1.toString());

        EntityStats stats = service.getEntityStats(ENTITY_TYPE, "ORD-S");

        assertThat(stats.entityType()).isEqualTo(ENTITY_TYPE);
        assertThat(stats.entityId()).isEqualTo("ORD-S");
        assertThat(stats.messageCount()).isEqualTo(3);
        assertThat(stats.firstMessage()).isEqualTo(t1);
        assertThat(stats.lastMessage()).isEqualTo(t3);
        assertThat(stats.countByTopic()).containsEntry("orders.events", 2L);
        assertThat(stats.countByTopic()).containsEntry("payments.events", 1L);
    }

    // -------------------------------------------------------------------------
    // Entity type validation
    // -------------------------------------------------------------------------

    @Test
    void validateEntityType_rejectsInvalidPattern() {
        assertThatThrownBy(() -> EntityReplayService.validateEntityType("UPPER"))
                .isInstanceOf(com.joxette.api.error.ValidationException.class);
        assertThatThrownBy(() -> EntityReplayService.validateEntityType("1bad"))
                .isInstanceOf(com.joxette.api.error.ValidationException.class);
        assertThatThrownBy(() -> EntityReplayService.validateEntityType(null))
                .isInstanceOf(com.joxette.api.error.ValidationException.class);
    }

    @Test
    void validateEntityType_acceptsValidPattern() {
        // should not throw
        EntityReplayService.validateEntityType("order");
        EntityReplayService.validateEntityType("order_item");
        EntityReplayService.validateEntityType("a1b2c3");
    }

    // -------------------------------------------------------------------------
    // Bucket query via entity stats
    // -------------------------------------------------------------------------

    @Test
    void getEntityStats_countsOnlyForRequestedEntity() throws Exception {
        Instant ts = Instant.parse("2024-01-01T00:00:00Z");
        insertEntityRow("ORD-1", "orders.events", 0, 0L, ts, null);
        insertEntityRow("ORD-2", "orders.events", 0, 1L, ts, null);

        insertKnownEntity("order", "ORD-1", 1, ts.toString());
        insertKnownEntity("order", "ORD-2", 2, ts.toString());

        EntityStats stats1 = service.getEntityStats(ENTITY_TYPE, "ORD-1");
        EntityStats stats2 = service.getEntityStats(ENTITY_TYPE, "ORD-2");

        assertThat(stats1.messageCount()).isEqualTo(1);
        assertThat(stats2.messageCount()).isEqualTo(1);
    }

    @Test
    void getEntityStats_concurrentCallsDoNotCollide() throws Exception {
        Instant ts = Instant.parse("2024-06-01T00:00:00Z");
        for (int i = 1; i <= 4; i++) {
            insertEntityRow("E-" + i, "orders.events", 0, (long) i, ts, null);
            insertKnownEntity("order", "E-" + i, i, ts.toString());
        }

        // 4 concurrent calls on distinct entity IDs — each creates its own UUID-named temp
        // table; none should interfere with each other or leave any temp table behind.
        try (var pool = Executors.newFixedThreadPool(4)) {
            List<Future<EntityStats>> futures = new ArrayList<>();
            for (int i = 1; i <= 4; i++) {
                final String id = "E-" + i;
                futures.add(pool.submit(() -> service.getEntityStats(ENTITY_TYPE, id)));
            }
            for (Future<EntityStats> f : futures) {
                EntityStats s = f.get();
                assertThat(s.messageCount()).isEqualTo(1);
            }
        }
    }

    // -------------------------------------------------------------------------
    // getEntityFileLocation: file count / object-store location (graceful degradation)
    // -------------------------------------------------------------------------
    //
    // These run against DuckDBTestSupport's plain `ATTACH ':memory:' AS lake`
    // harness — not a real DuckLake catalog — so ducklake_list_files() and the
    // __ducklake_metadata_lake internal tables genuinely don't exist here.
    // fileCount must gracefully degrade to 0 rather than throw. Real numeric
    // correctness against a live DuckLake catalog is proven separately by
    // EntityFileCountIT.

    @Test
    void getEntityFileLocation_fileCountIsZero_whenObjectStoragePathNotConfigured() throws Exception {
        insertEntityRow("ORD-FL1", "orders.events", 0, 0L,
                Instant.parse("2024-05-01T10:00:00Z"), b("{}"));

        EntityFileLocation location = service.getEntityFileLocation(ENTITY_TYPE, "ORD-FL1");

        assertThat(location.fileCount()).isZero();
        assertThat(location.objectStoreDirectory()).isNull();
        assertThat(location.storageConsoleUrl()).isNull();
    }

    @Test
    void getEntityFileLocation_computesDirectoryAndConsoleUrl_evenWhenFileCountUnavailable() throws Exception {
        com.joxette.config.JoxetteProperties props = new com.joxette.config.JoxetteProperties();
        props.getCatalog().setObjectStoragePath("s3://test-bucket/");
        props.getStorageConsole().setUrlTemplate("http://console/?bucket={bucket}&key={prefix}");
        EntityReplayService configuredService =
                new EntityReplayService(DSL.using(duckDB, SQLDialect.DUCKDB), duckDB, props);

        insertEntityRow("ORD-FL2", "orders.events", 0, 0L,
                Instant.parse("2024-05-01T10:00:00Z"), b("{}"));

        EntityFileLocation location = configuredService.getEntityFileLocation(ENTITY_TYPE, "ORD-FL2");

        // No real DuckLake catalog in this harness -> file discovery fails gracefully -> 0.
        assertThat(location.fileCount()).isZero();
        // Directory/console URL are pure string construction, independent of DuckLake -> still populated.
        assertThat(location.objectStoreDirectory()).isEqualTo("s3://test-bucket/main/entity_" + ENTITY_TYPE + "/");
        assertThat(location.storageConsoleUrl())
                .isEqualTo("http://console/?bucket=test-bucket&key=main%2Fentity_" + ENTITY_TYPE + "%2F");
    }

    // -------------------------------------------------------------------------
    // order=asc|desc — parameterized ordering and cursor round-trip
    // -------------------------------------------------------------------------

    @ParameterizedTest
    @EnumSource(Order.class)
    void queryEntityEvents_returnsEventsInRequestedOrder(Order order) throws Exception {
        Instant base = Instant.parse("2026-01-01T00:00:00Z");
        int total = 5;
        for (int i = 0; i < total; i++) {
            insertEntityRow("ORD-O", "orders.events", 0, i, base.plusSeconds(i), b("v" + i));
        }

        PagedResponse<EntityRecord> page = service.queryEntityEvents(
                ENTITY_TYPE, "ORD-O", null, null, 50, null,
                TransformPipeline.IDENTITY, "", order);

        assertThat(page.data()).hasSize(total);
        List<Long> offsets = page.data().stream().map(EntityRecord::offset).toList();
        if (order == Order.ASC) {
            assertThat(offsets).containsExactly(0L, 1L, 2L, 3L, 4L);
        } else {
            assertThat(offsets).containsExactly(4L, 3L, 2L, 1L, 0L);
        }
    }

    @ParameterizedTest
    @EnumSource(Order.class)
    void queryEntityEvents_paginatesWithCursor_inRequestedOrder(Order order) throws Exception {
        Instant base = Instant.parse("2026-02-01T00:00:00Z");
        int total = 6;
        for (int i = 0; i < total; i++) {
            insertEntityRow("ORD-P2", "orders.events", 0, i, base.plusSeconds(i), b("v" + i));
        }

        List<Long> collected = new ArrayList<>();
        String cursor = null;
        do {
            PagedResponse<EntityRecord> page = service.queryEntityEvents(
                    ENTITY_TYPE, "ORD-P2", null, null, 2, cursor,
                    TransformPipeline.IDENTITY, "", order);
            page.data().forEach(r -> collected.add(r.offset()));
            cursor = page.nextCursor();
            if (!page.hasMore()) break;
        } while (cursor != null);

        assertThat(collected).hasSize(total);
        if (order == Order.ASC) {
            assertThat(collected).containsExactly(0L, 1L, 2L, 3L, 4L, 5L);
        } else {
            assertThat(collected).containsExactly(5L, 4L, 3L, 2L, 1L, 0L);
        }
    }

    @ParameterizedTest
    @EnumSource(Order.class)
    void queryEntityEvents_emptyResult_inRequestedOrder(Order order) throws Exception {
        PagedResponse<EntityRecord> page = service.queryEntityEvents(
                ENTITY_TYPE, "ORD-NONE", null, null, 50, null,
                TransformPipeline.IDENTITY, "", order);
        assertThat(page.data()).isEmpty();
        assertThat(page.hasMore()).isFalse();
        assertThat(page.nextCursor()).isNull();
    }

    // -------------------------------------------------------------------------
    // last_n tail-window
    // -------------------------------------------------------------------------

    @Test
    void queryEntityEvents_lastN_returnsLastNInChronologicalOrder() throws Exception {
        Instant base = Instant.parse("2026-03-01T00:00:00Z");
        for (int i = 0; i < 8; i++) {
            insertEntityRow("ORD-LN", "orders.events", 0, i, base.plusSeconds(i), b("v" + i));
        }

        PagedResponse<EntityRecord> page = service.queryEntityEvents(
                ENTITY_TYPE, "ORD-LN", null, null, 100, null,
                TransformPipeline.IDENTITY, "", Order.ASC, null, 3, null);

        assertThat(page.data()).hasSize(3);
        // last 3 are offsets 5, 6, 7 in chronological order
        assertThat(page.data().stream().map(EntityRecord::offset).toList())
                .containsExactly(5L, 6L, 7L);
        assertThat(page.hasMore()).isFalse();
        assertThat(page.nextCursor()).isNull();
    }

    @Test
    void queryEntityEvents_lastN_greaterThanTotal_returnsAllInOrder() throws Exception {
        Instant base = Instant.parse("2026-03-02T00:00:00Z");
        for (int i = 0; i < 3; i++) {
            insertEntityRow("ORD-LN2", "orders.events", 0, i, base.plusSeconds(i), b("v" + i));
        }

        PagedResponse<EntityRecord> page = service.queryEntityEvents(
                ENTITY_TYPE, "ORD-LN2", null, null, 100, null,
                TransformPipeline.IDENTITY, "", Order.ASC, null, 100, null);

        assertThat(page.data()).hasSize(3);
        assertThat(page.data().stream().map(EntityRecord::offset).toList())
                .containsExactly(0L, 1L, 2L);
    }

    // -------------------------------------------------------------------------
    // dedup policy
    // -------------------------------------------------------------------------

    @Test
    void queryEntityEvents_dedupNone_exposesAllDuplicates() throws Exception {
        Instant ts = Instant.parse("2026-03-03T10:00:00Z");
        // same (topic, partition, offset) recorded twice — two separate recorded_at values
        insertEntityRowAt("ORD-DDP", "orders.events", 0, 0L, ts,
                ts.minusSeconds(2), b("{\"v\":1}"));
        insertEntityRowAt("ORD-DDP", "orders.events", 0, 0L, ts,
                ts.minusSeconds(1), b("{\"v\":2}"));

        PagedResponse<EntityRecord> page = service.queryEntityEvents(
                ENTITY_TYPE, "ORD-DDP", null, null, 100, null,
                TransformPipeline.IDENTITY, "", Order.ASC, null, null, DedupPolicy.NONE);

        assertThat(page.data()).hasSize(2);
    }

    @Test
    void queryEntityEvents_dedupOffset_deduplicatesByTopicPartitionOffset() throws Exception {
        Instant ts = Instant.parse("2026-03-04T10:00:00Z");
        insertEntityRowAt("ORD-DDP2", "orders.events", 0, 0L, ts,
                ts.minusSeconds(2), b("{\"v\":1}"));
        insertEntityRowAt("ORD-DDP2", "orders.events", 0, 0L, ts,
                ts.minusSeconds(1), b("{\"v\":2}"));
        // different offset — not a duplicate
        insertEntityRowAt("ORD-DDP2", "orders.events", 0, 1L, ts.plusSeconds(1),
                ts, b("{\"v\":3}"));

        PagedResponse<EntityRecord> page = service.queryEntityEvents(
                ENTITY_TYPE, "ORD-DDP2", null, null, 100, null,
                TransformPipeline.IDENTITY, "", Order.ASC, null, null, DedupPolicy.OFFSET);

        assertThat(page.data()).hasSize(2);
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    /**
     * Inserts a row the way the recorder would: at {@code bucket =
     * computeBucket(entityType, entityId)}. Entity tables are
     * {@code SET PARTITIONED BY (bucket)} and every per-entity read prunes to that
     * one partition, so a test row written to any other bucket is invisible to
     * reads — these helpers derive the bucket rather than letting callers pick one.
     */
    private void insertEntityRow(String entityId, String topic,
            int partition, long offset, Instant timestamp, byte[] value) throws Exception {
        insertEntityRowAt(entityId, topic, partition, offset, timestamp, Instant.now(), value);
    }

    private void insertEntityRowAt(String entityId, String topic,
            int partition, long offset, Instant timestamp, Instant recordedAt, byte[] value)
            throws Exception {
        DuckDBTestSupport.insertEntityRow(duckDB, ENTITY_TYPE, entityId, bucketOf(entityId), "testEvent",
                topic, partition, offset, timestamp, recordedAt, entityId, value);
    }

    // -------------------------------------------------------------------------
    // Sort orders — lastActive and mostMessages with cursor pagination
    // -------------------------------------------------------------------------

    @Test
    void listEntities_sortByLastActive_mostRecentFirst() throws Exception {
        insertKnownEntity("order", "OLD",    1, "2024-01-01T00:00:00Z", "2024-01-10T00:00:00Z", 5);
        insertKnownEntity("order", "MIDDLE", 2, "2024-01-01T00:00:00Z", "2024-06-01T00:00:00Z", 3);
        insertKnownEntity("order", "NEW",    3, "2024-01-01T00:00:00Z", "2024-12-01T00:00:00Z", 1);

        PagedResponse<EntityInfo> page = service.listEntities(
                "order", 50, null, EntityReplayService.EntitySortBy.lastActive);

        assertThat(page.data()).extracting(EntityInfo::entityId)
                .containsExactly("NEW", "MIDDLE", "OLD");
    }

    @Test
    void listEntities_sortByLastActive_paginatesWithCompoundCursor() throws Exception {
        insertKnownEntity("order", "A", 1, "2024-01-01T00:00:00Z", "2024-12-03T00:00:00Z", 1);
        insertKnownEntity("order", "B", 2, "2024-01-01T00:00:00Z", "2024-12-02T00:00:00Z", 2);
        insertKnownEntity("order", "C", 3, "2024-01-01T00:00:00Z", "2024-12-01T00:00:00Z", 3);

        PagedResponse<EntityInfo> page1 = service.listEntities(
                "order", 2, null, EntityReplayService.EntitySortBy.lastActive);
        assertThat(page1.data()).extracting(EntityInfo::entityId).containsExactly("A", "B");
        assertThat(page1.hasMore()).isTrue();

        PagedResponse<EntityInfo> page2 = service.listEntities(
                "order", 2, page1.nextCursor(), EntityReplayService.EntitySortBy.lastActive);
        assertThat(page2.data()).extracting(EntityInfo::entityId).containsExactly("C");
        assertThat(page2.hasMore()).isFalse();
    }

    @Test
    void listEntities_sortByMostMessages_highestCountFirst() throws Exception {
        insertKnownEntity("order", "FEW",   1, "2024-01-01T00:00:00Z", "2024-01-01T00:00:00Z", 2);
        insertKnownEntity("order", "MANY",  2, "2024-01-01T00:00:00Z", "2024-01-01T00:00:00Z", 100);
        insertKnownEntity("order", "SOME",  3, "2024-01-01T00:00:00Z", "2024-01-01T00:00:00Z", 50);

        PagedResponse<EntityInfo> page = service.listEntities(
                "order", 50, null, EntityReplayService.EntitySortBy.mostMessages);

        assertThat(page.data()).extracting(EntityInfo::entityId)
                .containsExactly("MANY", "SOME", "FEW");
    }

    @Test
    void listEntities_sortByMostMessages_paginatesWithCompoundCursor() throws Exception {
        insertKnownEntity("order", "A", 1, "2024-01-01T00:00:00Z", "2024-01-01T00:00:00Z", 300);
        insertKnownEntity("order", "B", 2, "2024-01-01T00:00:00Z", "2024-01-01T00:00:00Z", 200);
        insertKnownEntity("order", "C", 3, "2024-01-01T00:00:00Z", "2024-01-01T00:00:00Z", 100);

        PagedResponse<EntityInfo> page1 = service.listEntities(
                "order", 2, null, EntityReplayService.EntitySortBy.mostMessages);
        assertThat(page1.data()).extracting(EntityInfo::entityId).containsExactly("A", "B");
        assertThat(page1.hasMore()).isTrue();

        PagedResponse<EntityInfo> page2 = service.listEntities(
                "order", 2, page1.nextCursor(), EntityReplayService.EntitySortBy.mostMessages);
        assertThat(page2.data()).extracting(EntityInfo::entityId).containsExactly("C");
        assertThat(page2.hasMore()).isFalse();
    }

    @Test
    void listEntities_sortByLastActive_tiesBrokenByEntityId() throws Exception {
        // Same last_seen — tie-break by entity_id ascending
        Instant same = Instant.parse("2024-06-15T12:00:00Z");
        insertKnownEntity("order", "ZZZ", 1, "2024-01-01T00:00:00Z", same.toString(), 1);
        insertKnownEntity("order", "AAA", 2, "2024-01-01T00:00:00Z", same.toString(), 1);
        insertKnownEntity("order", "MMM", 3, "2024-01-01T00:00:00Z", same.toString(), 1);

        PagedResponse<EntityInfo> page = service.listEntities(
                "order", 50, null, EntityReplayService.EntitySortBy.lastActive);

        assertThat(page.data()).extracting(EntityInfo::entityId)
                .containsExactly("AAA", "MMM", "ZZZ");
    }

    // -------------------------------------------------------------------------
    // Large-scale sort cursor pagination (≥10 entities)
    // -------------------------------------------------------------------------

    @Test
    void lastActive_twelveEntities_fullExhaustionNoDuplicatesNoSkips() throws Exception {
        // ACT01 is most recently active (2025-01-12), ACT12 is oldest (2025-01-01).
        // message_count is deliberately non-correlated with time to avoid hiding sort bugs.
        for (int i = 1; i <= 12; i++) {
            String id        = "ACT%02d".formatted(i);
            String lastSeen  = "2025-01-%02dT00:00:00Z".formatted(13 - i);
            long   count     = (long) (i * 13);
            insertKnownEntity(ENTITY_TYPE, id, i, "2024-01-01T00:00:00Z", lastSeen, count);
        }

        List<String> all = exhaustPages(EntityReplayService.EntitySortBy.lastActive, 4);

        assertThat(all)
                .hasSize(12)
                .doesNotHaveDuplicates()
                .containsExactly(
                        "ACT01", "ACT02", "ACT03", "ACT04",
                        "ACT05", "ACT06", "ACT07", "ACT08",
                        "ACT09", "ACT10", "ACT11", "ACT12");
    }

    @Test
    void lastActive_twelveEntities_pageBoundariesStable() throws Exception {
        for (int i = 1; i <= 12; i++) {
            String id       = "ACT%02d".formatted(i);
            String lastSeen = "2025-01-%02dT00:00:00Z".formatted(13 - i);
            insertKnownEntity(ENTITY_TYPE, id, i, "2024-01-01T00:00:00Z", lastSeen, (long) (i * 13));
        }

        PagedResponse<EntityInfo> page1 = service.listEntities(
                ENTITY_TYPE, 4, null, EntityReplayService.EntitySortBy.lastActive);
        assertThat(page1.data()).extracting(EntityInfo::entityId)
                .containsExactly("ACT01", "ACT02", "ACT03", "ACT04");
        assertThat(page1.hasMore()).isTrue();

        PagedResponse<EntityInfo> page2 = service.listEntities(
                ENTITY_TYPE, 4, page1.nextCursor(), EntityReplayService.EntitySortBy.lastActive);
        assertThat(page2.data()).extracting(EntityInfo::entityId)
                .containsExactly("ACT05", "ACT06", "ACT07", "ACT08");
        assertThat(page2.hasMore()).isTrue();

        PagedResponse<EntityInfo> page3 = service.listEntities(
                ENTITY_TYPE, 4, page2.nextCursor(), EntityReplayService.EntitySortBy.lastActive);
        assertThat(page3.data()).extracting(EntityInfo::entityId)
                .containsExactly("ACT09", "ACT10", "ACT11", "ACT12");
        assertThat(page3.hasMore()).isFalse();
    }

    @Test
    void mostMessages_twelveEntities_fullExhaustionNoDuplicatesNoSkips() throws Exception {
        // MSG01 has most messages (1200), MSG12 fewest (100).
        // last_seen is non-correlated with count to avoid masking sort bugs.
        for (int i = 1; i <= 12; i++) {
            String id      = "MSG%02d".formatted(i);
            long   count   = (long) ((13 - i) * 100);
            String lastSeen = "2025-02-%02dT00:00:00Z".formatted(i);
            insertKnownEntity(ENTITY_TYPE, id, i, "2024-01-01T00:00:00Z", lastSeen, count);
        }

        List<String> all = exhaustPages(EntityReplayService.EntitySortBy.mostMessages, 4);

        assertThat(all)
                .hasSize(12)
                .doesNotHaveDuplicates()
                .containsExactly(
                        "MSG01", "MSG02", "MSG03", "MSG04",
                        "MSG05", "MSG06", "MSG07", "MSG08",
                        "MSG09", "MSG10", "MSG11", "MSG12");
    }

    @Test
    void mostMessages_twelveEntities_pageBoundariesStable() throws Exception {
        for (int i = 1; i <= 12; i++) {
            String id      = "MSG%02d".formatted(i);
            long   count   = (long) ((13 - i) * 100);
            String lastSeen = "2025-02-%02dT00:00:00Z".formatted(i);
            insertKnownEntity(ENTITY_TYPE, id, i, "2024-01-01T00:00:00Z", lastSeen, count);
        }

        PagedResponse<EntityInfo> page1 = service.listEntities(
                ENTITY_TYPE, 4, null, EntityReplayService.EntitySortBy.mostMessages);
        assertThat(page1.data()).extracting(EntityInfo::entityId)
                .containsExactly("MSG01", "MSG02", "MSG03", "MSG04");
        assertThat(page1.hasMore()).isTrue();

        PagedResponse<EntityInfo> page2 = service.listEntities(
                ENTITY_TYPE, 4, page1.nextCursor(), EntityReplayService.EntitySortBy.mostMessages);
        assertThat(page2.data()).extracting(EntityInfo::entityId)
                .containsExactly("MSG05", "MSG06", "MSG07", "MSG08");
        assertThat(page2.hasMore()).isTrue();

        PagedResponse<EntityInfo> page3 = service.listEntities(
                ENTITY_TYPE, 4, page2.nextCursor(), EntityReplayService.EntitySortBy.mostMessages);
        assertThat(page3.data()).extracting(EntityInfo::entityId)
                .containsExactly("MSG09", "MSG10", "MSG11", "MSG12");
        assertThat(page3.hasMore()).isFalse();
    }

    @Test
    void lastActive_tieAtPageBoundary_noDuplicateOrSkip() throws Exception {
        // TIE03 and TIE04 share last_seen=2025-03-10 — the tie falls exactly at the page
        // boundary when limit=3.  Tiebreak is entity_id ASC, so TIE03 ends page 1 and TIE04
        // must open page 2 without being skipped or duplicated.
        //
        //  id     last_seen      rank (last_seen DESC, id ASC)
        //  TIE01  2025-03-12      1
        //  TIE02  2025-03-11      2
        //  TIE03  2025-03-10      3  ← last item on page 1
        //  TIE04  2025-03-10      4  ← first item on page 2
        //  TIE05  2025-03-09      5
        //  …
        //  TIE12  2025-03-02     12
        insertKnownEntity(ENTITY_TYPE, "TIE01", 1, "2024-01-01T00:00:00Z", "2025-03-12T00:00:00Z", 10);
        insertKnownEntity(ENTITY_TYPE, "TIE02", 2, "2024-01-01T00:00:00Z", "2025-03-11T00:00:00Z", 20);
        insertKnownEntity(ENTITY_TYPE, "TIE03", 3, "2024-01-01T00:00:00Z", "2025-03-10T00:00:00Z", 30);
        insertKnownEntity(ENTITY_TYPE, "TIE04", 4, "2024-01-01T00:00:00Z", "2025-03-10T00:00:00Z", 40);
        for (int i = 5; i <= 12; i++) {
            String id      = "TIE%02d".formatted(i);
            // 5→09, 6→08, 7→07, …, 12→02 — all strictly below the tied pair (2025-03-10)
            String lastSeen = "2025-03-%02dT00:00:00Z".formatted(14 - i);
            insertKnownEntity(ENTITY_TYPE, id, i, "2024-01-01T00:00:00Z", lastSeen, (long) (i * 5));
        }

        List<String> all = exhaustPages(EntityReplayService.EntitySortBy.lastActive, 3);

        assertThat(all)
                .hasSize(12)
                .doesNotHaveDuplicates()
                .startsWith("TIE01", "TIE02", "TIE03", "TIE04");

        // Explicit page-boundary check: TIE04 must be first on page 2, not missing.
        PagedResponse<EntityInfo> page1 = service.listEntities(
                ENTITY_TYPE, 3, null, EntityReplayService.EntitySortBy.lastActive);
        assertThat(page1.data()).extracting(EntityInfo::entityId)
                .containsExactly("TIE01", "TIE02", "TIE03");
        assertThat(page1.hasMore()).isTrue();

        PagedResponse<EntityInfo> page2 = service.listEntities(
                ENTITY_TYPE, 3, page1.nextCursor(), EntityReplayService.EntitySortBy.lastActive);
        assertThat(page2.data()).extracting(EntityInfo::entityId)
                .first().isEqualTo("TIE04");
    }

    @Test
    void mostMessages_tieAtPageBoundary_noDuplicateOrSkip() throws Exception {
        // TMG03 and TMG04 both have message_count=800, tied at the page boundary when limit=3.
        // Tiebreak is entity_id ASC, so TMG03 closes page 1 and TMG04 opens page 2.
        //
        //  id     count   rank (count DESC, id ASC)
        //  TMG01   1000    1
        //  TMG02    900    2
        //  TMG03    800    3  ← last item on page 1
        //  TMG04    800    4  ← first item on page 2
        //  TMG05    700    5
        //  …
        //  TMG12    200   12
        insertKnownEntity(ENTITY_TYPE, "TMG01", 1, "2024-01-01T00:00:00Z", "2024-01-01T00:00:00Z", 1000);
        insertKnownEntity(ENTITY_TYPE, "TMG02", 2, "2024-01-01T00:00:00Z", "2024-01-01T00:00:00Z", 900);
        insertKnownEntity(ENTITY_TYPE, "TMG03", 3, "2024-01-01T00:00:00Z", "2024-01-01T00:00:00Z", 800);
        insertKnownEntity(ENTITY_TYPE, "TMG04", 4, "2024-01-01T00:00:00Z", "2024-01-01T00:00:00Z", 800);
        for (int i = 5; i <= 12; i++) {
            String id    = "TMG%02d".formatted(i);
            long   count = (long) ((17 - i) * 100); // 5→1200? No: 17-5=12 → 1200 clashes
            // Use simple explicit counts instead: 700, 600, 500, 400, 300, 250, 150, 50
            long[] counts = {700, 600, 500, 400, 300, 250, 150, 50};
            insertKnownEntity(ENTITY_TYPE, id, i, "2024-01-01T00:00:00Z", "2024-01-01T00:00:00Z",
                    counts[i - 5]);
        }

        List<String> all = exhaustPages(EntityReplayService.EntitySortBy.mostMessages, 3);

        assertThat(all)
                .hasSize(12)
                .doesNotHaveDuplicates()
                .startsWith("TMG01", "TMG02", "TMG03", "TMG04");

        // Explicit page-boundary check: TMG04 must be first on page 2, not missing.
        PagedResponse<EntityInfo> page1 = service.listEntities(
                ENTITY_TYPE, 3, null, EntityReplayService.EntitySortBy.mostMessages);
        assertThat(page1.data()).extracting(EntityInfo::entityId)
                .containsExactly("TMG01", "TMG02", "TMG03");
        assertThat(page1.hasMore()).isTrue();

        PagedResponse<EntityInfo> page2 = service.listEntities(
                ENTITY_TYPE, 3, page1.nextCursor(), EntityReplayService.EntitySortBy.mostMessages);
        assertThat(page2.data()).extracting(EntityInfo::entityId)
                .first().isEqualTo("TMG04");
    }

    // -------------------------------------------------------------------------
    // getEntitySummary
    // -------------------------------------------------------------------------

    /**
     * Entity tables are {@code SET PARTITIONED BY (bucket)}, so every row this
     * service reads back must be inserted at the same bucket the writer would have
     * chosen — {@link MessageRouter#computeBucket}. Tests share this helper so they
     * exercise the same partition layout production does.
     */
    private int bucketOf(String entityId) {
        return MessageRouter.computeBucket(ENTITY_TYPE, entityId, 256);
    }

    @Test
    void getEntitySummary_breaksDownBySourceTopicAndMessageType() throws Exception {
        Instant ts = Instant.parse("2024-01-01T10:00:00Z");
        DuckDBTestSupport.insertEntityRow(duckDB, ENTITY_TYPE, "order-1", bucketOf("order-1"), "Created",
                "orders.events", 0, 0L, ts, Instant.now(), "k0", b("v0"));
        DuckDBTestSupport.insertEntityRow(duckDB, ENTITY_TYPE, "order-1", bucketOf("order-1"), "Paid",
                "payments.events", 0, 0L, ts.plusSeconds(1), Instant.now(), "k1", b("v1"));
        DuckDBTestSupport.insertEntityRow(duckDB, ENTITY_TYPE, "order-2", bucketOf("order-2"), "Created",
                "orders.events", 0, 1L, ts.plusSeconds(2), Instant.now(), "k2", b("v2"));

        CassetteSummary summary = service.getEntitySummary(ENTITY_TYPE, "order-1", null, null);

        assertThat(summary.totalRecords()).isEqualTo(2);
        assertThat(summary.dimensions().get("sourceTopic"))
                .containsExactlyInAnyOrder(new ValueCount("orders.events", 1), new ValueCount("payments.events", 1));
        assertThat(summary.dimensions().get("messageType"))
                .containsExactlyInAnyOrder(new ValueCount("Created", 1), new ValueCount("Paid", 1));
    }

    /**
     * The summary panel sits next to one entity's event list and its facets filter
     * <em>that</em> entity's events, so its counts must come from that entity's rows
     * only. Counting the whole entity type was both wrong (facet counts that don't
     * match what selecting the facet produces) and the cause of a production outage:
     * with 184k small Parquet files under one entity type, the unscoped count had to
     * touch every one of them, and no retry budget survives that.
     */
    @Test
    void getEntitySummary_excludesOtherEntitiesOfTheSameType() throws Exception {
        Instant ts = Instant.parse("2024-01-01T10:00:00Z");
        DuckDBTestSupport.insertEntityRow(duckDB, ENTITY_TYPE, "order-1", bucketOf("order-1"), "Created",
                "orders.events", 0, 0L, ts, Instant.now(), "k0", b("v0"));
        DuckDBTestSupport.insertEntityRow(duckDB, ENTITY_TYPE, "order-2", bucketOf("order-2"), "Refunded",
                "refunds.events", 0, 1L, ts.plusSeconds(1), Instant.now(), "k1", b("v1"));

        CassetteSummary summary = service.getEntitySummary(ENTITY_TYPE, "order-1", null, null);

        assertThat(summary.totalRecords()).isEqualTo(1);
        assertThat(summary.dimensions().get("sourceTopic"))
                .containsExactly(new ValueCount("orders.events", 1));
        assertThat(summary.dimensions().get("messageType"))
                .containsExactly(new ValueCount("Created", 1));
    }

    /**
     * {@code entity_id} alone prunes nothing. Rows land in arrival order, so each of
     * the (many, small) Parquet files holds an arbitrary spread of ids and every
     * file's entity_id min/max range covers the id being asked for — DuckLake's zone
     * maps can exclude none of them. The {@code bucket} predicate is what actually
     * prunes, because {@code bucket} is the table's partition key: it restricts the
     * scan to one of 256 partition directories, which is the difference between
     * ~184k file reads and ~1k.
     *
     * <p>Asserted here by writing the same {@code entity_id} into a bucket the writer
     * would never have chosen and requiring it to be excluded: reading only the
     * entity's own partition is the deliberate trade-off, so a mis-bucketed row is
     * invisible to reads. That is sound because reader and writer derive the bucket
     * from the same {@link MessageRouter#computeBucket} call.
     */
    @Test
    void getEntitySummary_readsOnlyTheEntitysOwnPartitionBucket() throws Exception {
        Instant ts = Instant.parse("2024-01-01T10:00:00Z");
        int correctBucket = bucketOf("order-1");
        DuckDBTestSupport.insertEntityRow(duckDB, ENTITY_TYPE, "order-1", correctBucket, "Created",
                "orders.events", 0, 0L, ts, Instant.now(), "k0", b("v0"));
        DuckDBTestSupport.insertEntityRow(duckDB, ENTITY_TYPE, "order-1", (correctBucket + 1) % 256, "Paid",
                "payments.events", 0, 1L, ts.plusSeconds(1), Instant.now(), "k1", b("v1"));

        CassetteSummary summary = service.getEntitySummary(ENTITY_TYPE, "order-1", null, null);

        assertThat(summary.totalRecords()).isEqualTo(1);
        assertThat(summary.dimensions().get("messageType"))
                .containsExactly(new ValueCount("Created", 1));
    }

    @Test
    void getEntitySummary_dedupesSameSourceOffsetRecordedTwice() throws Exception {
        Instant ts = Instant.parse("2024-01-01T10:00:00Z");
        DuckDBTestSupport.insertEntityRow(duckDB, ENTITY_TYPE, "order-1", bucketOf("order-1"), "Created",
                "orders.events", 0, 0L, ts, Instant.now().minusSeconds(10), "k0", b("v0"));
        DuckDBTestSupport.insertEntityRow(duckDB, ENTITY_TYPE, "order-1", bucketOf("order-1"), "Created",
                "orders.events", 0, 0L, ts, Instant.now(), "k0", b("v0"));

        CassetteSummary summary = service.getEntitySummary(ENTITY_TYPE, "order-1", null, null);

        assertThat(summary.totalRecords()).isEqualTo(1);
    }

    /**
     * Same partition-pruning contract as
     * {@link #getEntitySummary_readsOnlyTheEntitysOwnPartitionBucket()}, for the two
     * other per-entity read paths. Both used to scan every partition of the entity
     * type, which is what turned one entity-detail page load into a ~370k-request
     * object-store scan.
     */
    @Test
    void queryEntityEvents_readsOnlyTheEntitysOwnPartitionBucket() throws Exception {
        Instant ts = Instant.parse("2024-01-01T10:00:00Z");
        int correctBucket = bucketOf("ORD-B");
        DuckDBTestSupport.insertEntityRow(duckDB, ENTITY_TYPE, "ORD-B", correctBucket, "testEvent",
                "orders.events", 0, 0L, ts, Instant.now(), "k0", b("in-partition"));
        DuckDBTestSupport.insertEntityRow(duckDB, ENTITY_TYPE, "ORD-B", (correctBucket + 1) % 256, "testEvent",
                "orders.events", 0, 1L, ts.plusSeconds(1), Instant.now(), "k1", b("out-of-partition"));

        PagedResponse<EntityRecord> page =
                service.queryEntityEvents(ENTITY_TYPE, "ORD-B", null, null, 50, null);

        assertThat(page.data()).hasSize(1);
        assertThat(Base64.getUrlDecoder().decode(page.data().get(0).value()))
                .isEqualTo(b("in-partition"));
    }

    @Test
    void getEntityStats_readsOnlyTheEntitysOwnPartitionBucket() throws Exception {
        Instant ts = Instant.parse("2024-01-01T10:00:00Z");
        int correctBucket = bucketOf("ORD-C");
        DuckDBTestSupport.insertEntityRow(duckDB, ENTITY_TYPE, "ORD-C", correctBucket, "testEvent",
                "orders.events", 0, 0L, ts, Instant.now(), "k0", b("v0"));
        DuckDBTestSupport.insertEntityRow(duckDB, ENTITY_TYPE, "ORD-C", (correctBucket + 1) % 256, "testEvent",
                "orders.events", 0, 1L, ts.plusSeconds(1), Instant.now(), "k1", b("v1"));

        EntityStats stats = service.getEntityStats(ENTITY_TYPE, "ORD-C");

        assertThat(stats.messageCount()).isEqualTo(1);
    }

    @Test
    void getEntitySummary_rejectsInvalidEntityType() {
        assertThatThrownBy(() -> service.getEntitySummary("Not Valid!", "order-1", null, null))
                .isInstanceOf(com.joxette.api.error.ValidationException.class);
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    /** Pages through all results for the given sort mode using the given page size. */
    private List<String> exhaustPages(EntityReplayService.EntitySortBy sortBy, int pageSize)
            throws Exception {
        List<String> ids = new ArrayList<>();
        String cursor = null;
        do {
            PagedResponse<EntityInfo> page = service.listEntities(ENTITY_TYPE, pageSize, cursor, sortBy);
            page.data().forEach(e -> ids.add(e.entityId()));
            cursor = page.hasMore() ? page.nextCursor() : null;
        } while (cursor != null);
        return ids;
    }

    private void insertKnownEntity(String entityType, String entityId, int bucket,
            String firstSeen) throws Exception {
        insertKnownEntity(entityType, entityId, bucket, firstSeen, firstSeen, 0);
    }

    private void insertKnownEntity(String entityType, String entityId, int bucket,
            String firstSeen, String lastSeen, long messageCount) throws Exception {
        Instant fs = Instant.parse(firstSeen);
        Instant ls = Instant.parse(lastSeen);
        try (PreparedStatement ps = duckDB.prepareStatement("""
                INSERT INTO known_entities
                    (entity_type, entity_id, first_seen, last_seen, message_count)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT DO NOTHING
                """)) {
            ps.setString(1, entityType);
            ps.setString(2, entityId);
            ps.setTimestamp(3, Timestamp.from(fs));
            ps.setTimestamp(4, Timestamp.from(ls));
            ps.setLong(5, messageCount);
            ps.executeUpdate();
        }
    }

    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
