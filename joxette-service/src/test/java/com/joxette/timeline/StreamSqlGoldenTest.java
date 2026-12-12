package com.joxette.timeline;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Pins every statement {@link StreamSql} builds for a representative set of timeline queries (density, values, events,
 * unattributed, record, range; topics, entity, entity-type and entity-lanes sources; with and without entity, indexed
 * field and matcher filters; index reads off and on) to {@code stream-sql-golden.txt}, generated from the code before
 * the arm predicates became a strategy. The resource holds one {@code <name>\t<SHA-256 of the rendered statement>} line per
 * case (the full text would be about 1 MB); a failure names the cases that changed. Regenerate only on an intended change:
 * {@code mvn -pl joxette-service test -Dtest=StreamSqlGoldenTest -Dstreamsql.golden.write=<path of the resource>}.
 */
class StreamSqlGoldenTest {

    static final String RESOURCE = "stream-sql-golden.txt";
    static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");
    static final Instant T1 = Instant.parse("2026-12-07T11:00:00Z");
    static final String S1 = "00000000000000a1";
    static final String S2 = "00000000000000a2";
    static final StreamDimension STATUS = new StreamDimension(StreamDimension.Kind.JSON, "$.status");
    static final StreamDimension SPORT = new StreamDimension(StreamDimension.Kind.JSON, "$.sportId");
    static final StreamDimension TYPE = new StreamDimension(StreamDimension.Kind.HEADER, "__TypeId__");
    static final StreamDimension KEY = new StreamDimension(StreamDimension.Kind.KEY, null);
    static final Map<String, Integer> BUCKETS = Map.of("order", 256, "payment", 16, "customer", 64);
    static final List<StreamSql.EntityTypeBuckets> ROUTED = List.of(
            new StreamSql.EntityTypeBuckets("order", 256), new StreamSql.EntityTypeBuckets("payment", 16));
    static final StreamCursor CURSOR = new StreamCursor(StreamSql.micros(T0.plusSeconds(90)), "shop.orders", 1, 42L);
    static final StreamCursor ENTITY_CURSOR = new StreamCursor(StreamSql.micros(T0.plusSeconds(90)), "shop.orders", 1, 42L, "o-1");

    /** One statement under test: its name, whether it needs the deferred lanes-from-general instance, and its builder. */
    record Case(String name, boolean deferredLanes, Function<StreamSql, SqlQuery> build) {
        StreamSql base() {
            return deferredLanes ? StreamSql.withDeferredLanesFromGeneral() : new StreamSql();
        }
    }

    static Map<StreamDimension, String> members() {
        Map<StreamDimension, String> m = new LinkedHashMap<>();
        m.put(STATUS, IndexRead.fieldMember("status"));
        m.put(SPORT, IndexRead.fieldMember("sportId"));
        m.put(TYPE, IndexRead.fieldMember("typeId"));
        m.put(KEY, IndexRead.fieldMember("keyText"));
        return m;
    }

    static Map<String, IndexRead> indexes() {
        Map<String, IndexRead> m = new LinkedHashMap<>();
        m.put("off", IndexRead.NONE);
        m.put("fields", new IndexRead(List.of(S1, S2), members(), List.of(), false, false,
                Set.of(IndexRead.fieldMember("sportId"))));
        m.put("entities", new IndexRead(List.of(S1, S2), members(), List.of("order", "payment"), false, false,
                Set.of(IndexRead.fieldMember("sportId"))));
        m.put("attribution", new IndexRead(List.of(S1), members(), List.of("order"), false, true));
        m.put("matchers", new IndexRead(List.of(S1), Map.of(STATUS, IndexRead.fieldMember("status")), List.of(), false,
                false, Map.of("order", List.of(S1, S2))));
        m.put("matchers-no-arms", new IndexRead(List.of(), Map.of(), List.of(), false, false, Map.of("order", List.of(S1))));
        return m;
    }

    static Map<String, String[]> filterSets() {
        Map<String, String[]> m = new LinkedHashMap<>();
        m.put("none", null);
        m.put("only-entity", new String[]{"only:entity:order:o-1"});
        m.put("only-entity-none", new String[]{"only:entity:order:(none)", "only:entity:order:o-2"});
        m.put("hide-entity", new String[]{"hide:entity:payment:p-2", "hide:entity:customer:c-1"});
        m.put("only-string", new String[]{"only:json:$.status:LIVE", "only:json:$.status:OPEN"});
        m.put("only-long", new String[]{"only:json:$.sportId:7", "only:json:$.sportId:007"});
        m.put("hide-string", new String[]{"hide:json:$.status:LIVE", "hide:header:__TypeId__:Order"});
        m.put("only-matcher", new String[]{"only:matcher:order:11"});
        m.put("mixed", new String[]{"only:entity:order:o-1", "only:json:$.status:LIVE", "hide:key:k1",
                "only:json:$.sportId:7"});
        return m;
    }

    static ResolvedSource shop() {
        return ResolvedSource.ofTopics(List.of("shop.orders", "shop.payments"), Map.of()).withFilterBuckets(BUCKETS);
    }

    static StreamQuery query(String topics, String lanes, String colour, String[] filters, String[] dims) {
        return StreamQuery.of(topics, null, null, lanes, colour, filters, new String[]{"OPEN"}, dims, T0, T1);
    }

    static List<Case> cases() {
        List<Case> out = new ArrayList<>();
        ResolvedSource shop = shop();
        for (Map.Entry<String, IndexRead> ix : indexes().entrySet()) {
            IndexRead index = ix.getValue();
            boolean matcherIndex = !index.matchers().isEmpty();
            for (Map.Entry<String, String[]> f : filterSets().entrySet()) {
                if (f.getKey().equals("only-matcher") && !matcherIndex) continue;
                String[] filters = f.getValue();
                String tag = ix.getKey() + "/" + f.getKey();
                StreamQuery q = query("shop.orders,shop.payments", "json:$.status", "topic", filters, null);
                out.add(new Case("density/" + tag, false, s -> s.density(shop, q, 60, T0, T1, index)));
                out.add(new Case("values/" + tag, false, s -> s.values(shop, SPORT, q.serverFilters(), "", 50, T0, T1, index)));
                out.add(new Case("events/" + tag, false, s -> s.events(shop, q, null, 2001, null, ROUTED, false, index)));
                out.add(new Case("events-cursor/" + tag, false, s -> s.events(shop, q, CURSOR, 2001, null, ROUTED, true, index)));
            }
            StreamQuery plain = query("shop.orders,shop.payments", "partition", null, null, null);
            for (String find : List.of("entity:o-1", "key:k1", "json:$.status:LIVE", "text:abc")) {
                out.add(new Case("events-find-" + find + "/" + ix.getKey(), false,
                        s -> s.events(shop, plain, null, 2001, StreamFind.parse(find), ROUTED, false, index)));
            }
            StreamQuery dims = query("shop.orders,shop.payments", "topic", null, new String[]{"only:json:$.status:LIVE"},
                    new String[]{"key:k1", "json:$.status:OPEN", "entity:order:o-1"});
            out.add(new Case("events-dims/" + ix.getKey(), false, s -> s.events(shop, dims, CURSOR, 2001, null, ROUTED, true, index)));
            if (matcherIndex) {
                StreamQuery mq = query("shop.orders", "matcher:order", "json:$.status", new String[]{"only:matcher:order:11"},
                        new String[]{"matcher:order:11"});
                ResolvedSource orders = ResolvedSource.ofTopics(List.of("shop.orders"), Map.of()).withFilterBuckets(BUCKETS);
                out.add(new Case("density-matcher-lanes/" + ix.getKey(), false, s -> s.density(orders, mq, 60, T0, T1, index)));
                out.add(new Case("events-matcher-lanes/" + ix.getKey(), false,
                        s -> s.events(orders, mq, null, 2001, null, ROUTED, false, index)));
            }

            ResolvedSource entity = ResolvedSource.ofEntity("order", "o-1", 256, List.of("shop.orders"), Map.of())
                    .withFilterBuckets(BUCKETS);
            StreamQuery eq = StreamQuery.of(null, "order:o-1", null, "topic", null, new String[]{"only:json:$.status:LIVE",
                    "hide:entity:payment:p-2"}, null, T0, T1);
            out.add(new Case("density-entity/" + ix.getKey(), false, s -> s.density(entity, eq, 60, T0, T1, index)));
            out.add(new Case("events-entity/" + ix.getKey(), false, s -> s.events(entity, eq, null, 2001, null, ROUTED, true, index)));

            ResolvedSource type = ResolvedSource.ofEntityType("order", List.of("shop.orders"), Map.of()).withFilterBuckets(BUCKETS);
            StreamQuery tq = StreamQuery.of(null, null, "order", null, null, new String[]{"only:json:$.status:LIVE",
                    "only:entity:order:o-1"}, null, T0, T1);
            out.add(new Case("density-entity-type/" + ix.getKey(), false, s -> s.density(type, tq, 60, T0, T1, index)));
            out.add(new Case("events-entity-type/" + ix.getKey(), false,
                    s -> s.events(type, tq, ENTITY_CURSOR, 2001, null, ROUTED, true, index)));
            out.add(new Case("values-entity-type/" + ix.getKey(), false,
                    s -> s.values(type, STATUS, tq.serverFilters(), "OP", 50, T0, T1, index)));

            ResolvedSource lanes = shop.withEntityLanes(new ResolvedSource.EntityLanes("order", "lake.main.entity_order"));
            StreamQuery lq = query("shop.orders,shop.payments", "entity:order", "json:$.status",
                    new String[]{"only:json:$.status:LIVE"}, null);
            out.add(new Case("density-lanes/" + ix.getKey(), false, s -> s.density(lanes, lq, 60, T0, T1, index)));
            out.add(new Case("events-lanes/" + ix.getKey(), false, s -> s.events(lanes, lq, ENTITY_CURSOR, 2001, null, ROUTED, true, index)));
            out.add(new Case("unattributed/" + ix.getKey(), false, s -> s.unattributed(lanes, T0, T1, index)));
        }
        // the deferred lanes-from-general paths (an instance only tests make)
        IndexRead lanesIndex = new IndexRead(List.of(S1, S2), members(), List.of("order"), true, false);
        ResolvedSource lanes = shop.withEntityLanes(new ResolvedSource.EntityLanes("order", "lake.main.entity_order"));
        StreamQuery lq = query("shop.orders,shop.payments", "entity:order", "json:$.status",
                new String[]{"only:json:$.status:LIVE"}, null);
        out.add(new Case("deferred/density-lanes", true, s -> s.density(lanes, lq, 60, T0, T1, lanesIndex)));
        out.add(new Case("deferred/values-lanes", true, s -> s.values(lanes, STATUS, lq.serverFilters(), "", 50, T0, T1, lanesIndex)));
        out.add(new Case("deferred/unattributed", true, s -> s.unattributed(lanes, T0, T1, lanesIndex)));
        // statements without an index read
        ResolvedSource one = ResolvedSource.ofTopics(List.of("shop.orders"), Map.of());
        out.add(new Case("record", false, s -> s.record(one, "shop.orders", 1, 42L, T0, T1)));
        out.add(new Case("range", false, s -> s.range(shop)));
        out.add(new Case("fields-sample", false, s -> s.fieldsSample(shop, T0, T1, 200)));
        out.add(new Case("header-keys", false, s -> s.headerKeys(shop, T0, T1, "type", 20)));
        return out;
    }

    /** {@code ### <name>}, the SQL, then one {@code <Type>:<value>} line per parameter. */
    static String render(String name, SqlQuery q) {
        StringBuilder sb = new StringBuilder("### ").append(name).append('\n').append(q.sql()).append('\n');
        for (Object p : q.params()) {
            sb.append(p == null ? "null" : p.getClass().getSimpleName() + ":" + p).append('\n');
        }
        return sb.toString();
    }

    /** One {@code <name>\t<sha-256 hex of render(name, statement)>} line per case. */
    static String renderAll(Function<Case, StreamSql> instance) {
        StringBuilder sb = new StringBuilder();
        for (Case c : cases()) {
            String text = render(c.name(), c.build().apply(instance.apply(c)));
            sb.append(c.name()).append('\t').append(sha256(text)).append('\n');
        }
        return sb.toString();
    }

    static String sha256(String text) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    static String golden() throws IOException {
        try (InputStream in = StreamSqlGoldenTest.class.getResourceAsStream(RESOURCE)) {
            assertThat(in).as("golden resource " + RESOURCE).isNotNull();
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    @Test
    void defaultStatementsMatchTheGolden() throws IOException {
        // pinned to the metadata arms: the production instance's general-table arms read ix_stamp (StreamSqlIxStampTest)
        String actual = renderAll(c -> c.base().withArmPredicates(IndexArmPredicates.METADATA));
        String write = System.getProperty("streamsql.golden.write");
        if (write != null && !write.isBlank()) {
            Files.writeString(Path.of(write), actual, StandardCharsets.UTF_8);
        }
        assertThat(cases()).extracting(Case::name).doesNotHaveDuplicates();
        assertThat(actual).isEqualTo(golden());
    }

    /**
     * {@link StreamSql#withWideEvents()}, the reference the late-fetch exactness tests compare against, still builds the
     * events statements as they were before the late fetch: their hashes from the golden before that change.
     */
    @Test
    void wideEventsInstanceBuildsTheEventsStatementsBeforeTheLateFetch() throws IOException {
        String actual = renderAll(c -> c.base().withArmPredicates(IndexArmPredicates.METADATA).withWideEvents()).lines()
                .filter(l -> l.startsWith("events")).map(l -> l + "\n").collect(java.util.stream.Collectors.joining());
        String expected;
        try (InputStream in = StreamSqlGoldenTest.class.getResourceAsStream("stream-sql-golden-wide-events.txt")) {
            assertThat(in).isNotNull();
            expected = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        assertThat(actual).isEqualTo(expected);
    }
}
