package com.joxette.timeline;

import com.joxette.db.SchemaManager;
import com.joxette.timeline.MetadataIndexReadExactnessTest.Lake;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The late-fetch events statement ({@code new StreamSql()}) returns exactly what the statement before it returned
 * ({@link StreamSql#withWideEvents()}): same rows, order, columns and values, page by page through the cursor. Over
 * {@link MetadataIndexReadExactnessTest}'s lakes (indexed and unindexed rows, Parquet and inlined, after erasures), plus
 * a second topic holding a copy of every row (same instants: ties broken by topic) and copies of messages recorded
 * again: newer copies with a changed value and message type, older ones, and exact twins (same {@code recorded_at}).
 * Each request runs with reads off, with the production events read (attribution and matcher columns), and with the
 * density read's arms (members, pushdowns, entity filters and find in the arms), each with and without raw columns.
 */
@ExtendWith(com.joxette.replay.CursorSigningKeyTestExtension.class)
class EventsLateFetchExactnessTest {

    static final Instant T0 = MetadataIndexReadExactnessTest.T0;
    static final Instant T1 = MetadataIndexReadExactnessTest.T1;
    static final String ONE = MetadataIndexReadExactnessTest.TOPIC;
    static final String TWO = ONE + ",feed.v2";
    static final int PAGE = 4;

    @TempDir static Path dir;
    static final Map<String, Lake> LAKES = new LinkedHashMap<>();

    @BeforeAll
    static void setUp() throws Exception {
        LAKES.put("parquet@3", withCopies(new Lake("parquet@3", dir.resolve("p3"), 3, false)));
        LAKES.put("mixed@4", withCopies(new Lake("mixed@4", dir.resolve("m4"), 4, true)));
    }

    @AfterAll
    static void tearDown() throws Exception {
        for (Lake lake : LAKES.values()) lake.shutdown();
    }

    /** Redelivered copies in every table, and {@code feed.v2}: a general-only topic holding a copy of feed.v1's rows. */
    static Lake withCopies(Lake lake) throws Exception {
        try (Statement st = lake.conn.createStatement()) {
            for (String t : List.of("general_feed_v1", "entity_fixture", "entity_market")) {
                String table = "lake.main." + t;
                // newer copies, value and message type changed: the dedup must keep these, with their own columns
                st.execute("INSERT INTO " + table + " SELECT * REPLACE (recorded_at + INTERVAL 1 HOUR AS recorded_at,"
                        + " CASE WHEN kafka_value IS NULL THEN NULL ELSE encode(replace(decode(kafka_value), 'LIVE', 'LATE')) END"
                        + " AS kafka_value, 'Redelivered' AS message_type) FROM " + table + " WHERE kafka_offset % 3 = 0"
                        + " AND (kafka_value IS NULL OR TRY(decode(kafka_value)) IS NOT NULL)");
                // older copies: never kept
                st.execute("INSERT INTO " + table + " SELECT * REPLACE (recorded_at - INTERVAL 1 HOUR AS recorded_at,"
                        + " 'Stale' AS message_type) FROM " + table + " WHERE kafka_offset % 4 = 1 AND message_type IS DISTINCT FROM 'Redelivered'");
                // exact twins: one row either way
                st.execute("INSERT INTO " + table + " SELECT * FROM " + table + " WHERE kafka_offset % 5 = 2"
                        + " AND message_type IS DISTINCT FROM 'Redelivered' AND message_type IS DISTINCT FROM 'Stale'");
            }
            st.execute(SchemaManager.generalCassetteDdl("lake", "general_feed_v2", "VARIANT"));
            st.execute("INSERT INTO lake.main.general_feed_v2 SELECT * FROM lake.main.general_feed_v1");
        }
        lake.config.upsertTopic("feed.v2", "general", false);
        lake.executor.close();
        lake.executorBase.close();
        lake.open();
        return lake;
    }

    static StreamQuery q(String topics, String lanes, String colour, String[] filters, String... dims) {
        return StreamQuery.of(topics, null, null, lanes, colour, filters, null, dims.length == 0 ? null : dims, T0, T1);
    }

    static String[] f(String... filters) {
        return filters;
    }

    static List<Arguments> requests() {
        return List.of(
                Arguments.of("one topic", q(ONE, "topic", null, null), null),
                Arguments.of("two topics, status lanes, type colour", q(TWO, "json:$.status", "header:__TypeId__", null), null),
                Arguments.of("messageType lanes, only LIVE", q(TWO, "messageType", "partition", f("only:json:$.status:LIVE")), null),
                Arguments.of("hide state A, type lanes", q(TWO, "header:__TypeId__", "json:$.state", f("hide:json:$.state:A")), null),
                Arguments.of("only fixture f2", q(TWO, "topic", null, f("only:entity:fixture:f2")), null),
                Arguments.of("hide fixture f1", q(TWO, "topic", "messageType", f("hide:entity:fixture:f1")), null),
                Arguments.of("only fixture (none) or f2", q(ONE, "partition", null,
                        f("only:entity:fixture:(none)", "only:entity:fixture:f2")), null),
                Arguments.of("only key k1, only sportId 10", q(TWO, "topic", null, f("only:key:k1", "only:json:$.sportId:10")), null),
                Arguments.of("hide matcher (none)", q(ONE, "matcher:fixture", "json:$.status", f("hide:matcher:fixture:(none)")), null),
                Arguments.of("fixture lanes, state colour", q(TWO, "entity:fixture", "json:$.state", null), null),
                Arguments.of("market lanes, hide key", q(ONE, "entity:market", null, f("hide:key:k8")), null),
                Arguments.of("dims", q(TWO, "topic", null, null, "json:$.status:LIVE", "key:k1", "entity:fixture:f2",
                        "header:__TypeId__:Order", "entity:market:m1"), null),
                Arguments.of("matcher lanes, dims", q(ONE, "matcher:fixture", null, null, "matcher:fixture:(none)",
                        "json:$.state:B"), null),
                Arguments.of("entity lanes, dims", q(ONE, "entity:fixture", null, null, "entity:fixture:f2", "json:$.status:LIVE"), null),
                Arguments.of("find text", q(TWO, "topic", null, null), "text:LIVE"),
                Arguments.of("find key", q(TWO, "topic", null, null), "key:k2"),
                Arguments.of("find json", q(TWO, "json:$.state", null, null), "json:$.status:LIVE"),
                Arguments.of("find entity f2", q(TWO, "topic", null, null), "entity:f2"),
                Arguments.of("find entity m1, hide fixture f8", q(ONE, "topic", null, f("hide:entity:fixture:f8")), "entity:m1"),
                Arguments.of("entity f2", StreamQuery.of(null, "fixture:f2", null, "json:$.state", "header:__TypeId__", null,
                        null, new String[]{"json:$.state:B"}, T0, T1), null),
                Arguments.of("entity f2, hide key", StreamQuery.of(null, "fixture:f2", null, "topic", null,
                        f("hide:key:k2"), null, T0, T1), "text:f2"),
                Arguments.of("entity type", StreamQuery.of(null, null, "fixture", null, null, null, null, T0, T1), null),
                Arguments.of("entity type, only inPlay", StreamQuery.of(null, null, "fixture", "json:$.state", "messageType",
                        f("only:json:$.inPlay:true"), null, T0, T1), null),
                Arguments.of("entity type, only f2 or f6", StreamQuery.of(null, null, "fixture", null, null,
                        f("only:entity:fixture:f2", "only:entity:fixture:f6"), null, new String[]{"entity:fixture:f6"}, T0, T1), null),
                Arguments.of("entity type, find", StreamQuery.of(null, null, "fixture", "topic", null, null, null, T0, T1), "entity:f6"));
    }

    static Stream<Arguments> cases() {
        List<Arguments> out = new ArrayList<>();
        for (Lake lake : LAKES.values()) {
            for (Arguments r : requests()) {
                for (String index : List.of("off", "events", "arms")) {
                    for (boolean withRaw : List.of(false, true)) {
                        out.add(Arguments.of(lake, r.get()[0], r.get()[1], r.get()[2], index, withRaw));
                    }
                }
            }
        }
        return out.stream();
    }

    /** Every page of the late-fetch statement equals the wide statement's page; the cursor walks the whole window. */
    @ParameterizedTest(name = "{0} {1} find {3} index {4} raw {5}")
    @MethodSource("cases")
    void lateFetchEqualsTheWideStatement_pageByPage(Lake lake, String name, StreamQuery query, String find, String index,
                                                     boolean withRaw) throws Exception {
        StreamFind fd = StreamFind.parse(find);
        ResolvedSource src = lake.catalog.resolve(query);
        List<StreamSql.EntityTypeBuckets> routed = src.isEntity() || src.entityType() != null ? List.of()
                : lake.catalog.entityTypeBucketsForTopics(src.laneTopics());
        List<StreamSql.EntityTypeBuckets> findTypes = fd != null && fd.kind() == StreamFind.Kind.ENTITY ? routed : List.of();
        IndexRead ix = switch (index) {
            case "off" -> IndexRead.NONE;
            case "events" -> lake.resolver.events(src, query, fd, routed);
            default -> lake.resolver.density(src, query);
        };
        StreamSql late = new StreamSql();
        StreamSql wide = new StreamSql().withWideEvents();

        List<List<String>> all = new ArrayList<>();
        StreamCursor after = null;
        for (int guard = 0; ; guard++) {
            assertThat(guard).as("paging ends").isLessThan(100);
            SqlQuery l = late.events(src, query, after, PAGE + 1, fd, findTypes, withRaw, ix);
            SqlQuery w = wide.events(src, query, after, PAGE + 1, fd, findTypes, withRaw, ix);
            assertThat(l.sql()).isNotEqualTo(w.sql());
            List<List<String>> lr = run(lake, l);
            assertThat(lr).as("page %d", guard).isEqualTo(run(lake, w));
            all.addAll(lr.subList(1, Math.min(lr.size(), PAGE + 1)));
            if (lr.size() - 1 <= PAGE) break;   // no further page
            List<String> last = lr.get(PAGE);   // the page's last row (row 0 holds the column labels)
            Map<String, String> row = new LinkedHashMap<>();
            for (int i = 0; i < lr.getFirst().size(); i++) row.put(lr.getFirst().get(i), last.get(i));
            after = new StreamCursor(Long.parseLong(row.get("ts_us")), row.get("topic"), Integer.parseInt(row.get("kafka_partition")),
                    Long.parseLong(row.get("kafka_offset")), StreamSql.rowPerEntity(src) ? row.get("entity_id") : null);
        }
        if (!expectedEmpty(lake, name, index)) assertThat(all).as("not vacuous").isNotEmpty();
    }

    /**
     * The requests whose answer is empty on both statements: market after phase 4 (truncated), and hiding matcher
     * {@code (none)} with reads off (every row is {@code (none)} then).
     */
    static boolean expectedEmpty(Lake lake, String name, String index) {
        return (lake.name.endsWith("@4") && (name.contains("market") || name.contains("m1")))
                || (index.equals("off") && name.equals("hide matcher (none)"));
    }

    /** The service's pages (attribution, dimmed, cursors) are equal with either statement. */
    @ParameterizedTest(name = "{0} {1} find {3}")
    @MethodSource("serviceCases")
    void servicePagesAreEqual(Lake lake, String name, StreamQuery query, String find) {
        StreamFind fd = StreamFind.parse(find);
        StreamService late = new StreamService(lake.catalog, lake.executor, new StreamSql(), new EntityAttributor(lake.router),
                lake.executor, lake.resolver);
        StreamService wide = new StreamService(lake.catalog, lake.executor, new StreamSql().withWideEvents(),
                new EntityAttributor(lake.router), lake.executor, lake.resolver);
        List<String> l = pages(late, query, fd);
        assertThat(l).isEqualTo(pages(wide, query, fd));
        if (!expectedEmpty(lake, name, "events")) assertThat(l).as("not vacuous").hasSizeGreaterThan(1);
    }

    static Stream<Arguments> serviceCases() {
        List<Arguments> out = new ArrayList<>();
        for (Lake lake : LAKES.values()) {
            for (Arguments r : requests()) out.add(Arguments.of(lake, r.get()[0], r.get()[1], r.get()[2]));
        }
        return out.stream();
    }

    /** Not vacuous: the copies are in the lake, and the newest copy is the one returned, with its own value. */
    @Test
    void theNewestCopyIsReturned() throws Exception {
        for (Lake lake : LAKES.values()) {
            StreamQuery query = q(TWO, "topic", null, null);
            List<String> events = pages(new StreamService(lake.catalog, lake.executor, new StreamSql(),
                    new EntityAttributor(lake.router), lake.executor, lake.resolver), query, null);
            assertThat(events).as(lake.name).anyMatch(e -> e.contains("Redelivered") && e.contains("LATE"))
                    .noneMatch(e -> e.contains("Stale"));
            assertThat(events.stream().filter(e -> e.contains("Redelivered")).toList()).as("one row per message")
                    .doesNotHaveDuplicates();
            try (Statement st = lake.conn.createStatement(); ResultSet rs = st.executeQuery("SELECT count(*) - count(DISTINCT"
                    + " (kafka_partition, kafka_offset)) FROM lake.main.general_feed_v1")) {
                rs.next();
                assertThat(rs.getLong(1)).as("copies").isPositive();
            }
        }
    }

    static List<String> pages(StreamService service, StreamQuery query, StreamFind find) {
        List<String> out = new ArrayList<>();
        String cursor = null;
        for (int guard = 0; guard < 200; guard++) {
            StreamEventPage page = service.events(query, 3, cursor, find);
            page.events().forEach(e -> out.add(e.toString()));
            out.add("cursor " + page.cursor() + " " + page.hasMore());
            if (!page.hasMore()) return out;
            cursor = page.cursor();
        }
        throw new AssertionError("paging did not end");
    }

    /** Column labels, then every row's columns as DuckDB's text (values compare by content, blobs and lists included). */
    static List<List<String>> run(Lake lake, SqlQuery q) throws Exception {
        List<List<String>> rows = new ArrayList<>();
        try (PreparedStatement ps = lake.conn.prepareStatement(q.sql())) {
            q.bind(ps);
            try (ResultSet rs = ps.executeQuery()) {
                int n = rs.getMetaData().getColumnCount();
                List<String> labels = new ArrayList<>();
                for (int i = 1; i <= n; i++) labels.add(rs.getMetaData().getColumnLabel(i));
                rows.add(labels);
                while (rs.next()) {
                    List<String> row = new ArrayList<>();
                    for (int i = 1; i <= n; i++) row.add(rs.getString(i));
                    rows.add(row);
                }
            }
        }
        return rows;
    }
}
