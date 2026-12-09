package com.joxette.timeline;

import tools.jackson.databind.json.JsonMapper;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.index.StampRegistry;
import com.joxette.index.TopicIndexPlan;
import com.joxette.management.IdSource;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;

class IndexHintTest {

    static final JsonMapper MAPPER = JsonMapper.builder().build();

    static final IndexedFieldConfig PRICE = new IndexedFieldConfig("price", IdSource.VALUE, "$.price", IndexedFieldType.DOUBLE);
    static final IndexedFieldConfig TYPE = new IndexedFieldConfig("typeId", IdSource.HEADER, "__TypeId__", IndexedFieldType.STRING);
    static final IndexedFieldConfig STATUS = new IndexedFieldConfig("status", IdSource.VALUE, "$.status", IndexedFieldType.STRING);
    static final TopicIndexPlan A = TopicIndexPlan.build("a", List.of(), List.of(PRICE, TYPE));
    static final TopicIndexPlan B = TopicIndexPlan.build("b", List.of(), List.of(PRICE));
    static final TopicIndexPlan B_NEXT = TopicIndexPlan.build("b", List.of(), List.of(PRICE, STATUS));

    /** @param newestHasStatus b's config (and newest registered stamp) includes status */
    static StampRegistry.Snapshot snapshot(boolean newestHasStatus) {
        return new StampRegistry.Snapshot(
                Map.of(A.stamp(), TopicIndexPlan.parseCanonical(A.canonicalConfig()),
                       B.stamp(), TopicIndexPlan.parseCanonical(B.canonicalConfig()),
                       B_NEXT.stamp(), TopicIndexPlan.parseCanonical(B_NEXT.canonicalConfig())),
                Map.of("a", List.of(A.stamp()), "b", newestHasStatus ? List.of(B_NEXT.stamp(), B.stamp()) : List.of(B.stamp())),
                Map.of("a", A.fields(), "b", newestHasStatus ? B_NEXT.fields() : B.fields()),
                Set.of("general_a", "general_b"));
    }

    static IndexReadResolver resolver(boolean newestHasStatus, BooleanSupplier on, Function<String, String> today) {
        StampRegistry.Snapshot s = snapshot(newestHasStatus);
        return new IndexReadResolver(new StampRegistry(() -> s), on, t -> null, today);
    }

    /** The router writes the newest stamp of each topic. */
    static Function<String, String> newest(boolean newestHasStatus) {
        return t -> t.equals("a") ? A.stamp() : (newestHasStatus ? B_NEXT.stamp() : B.stamp());
    }

    static ResolvedSource src(String topics) {
        List<String> ts = List.of(topics.split(","));
        return ResolvedSource.ofTopics(ts, Map.of("a", false, "b", false));
    }

    static String show(IndexHint h) {
        return h == null ? "-" : h.name() + "/" + (h.type() == null ? "" : h.type());
    }

    @ParameterizedTest(name = "{0} {1} on {2}: {3}")
    @CsvSource(delimiter = '|', value = {
            "json   | $.price      | a,b | price/double",
            "header | __TypeId__   | a   | typeId/",
            "header | __TypeId__   | a,b | -",
            "json   | $.status     | b   | -",
            "json   | $.other      | a   | -"})
    void hint_needsTheFieldOnEveryTopicInTodaysStamp(String kind, String arg, String topics, String expected) {
        StreamDimension d = new StreamDimension("json".equals(kind) ? StreamDimension.Kind.JSON : StreamDimension.Kind.HEADER, arg);
        assertThat(show(resolver(false, () -> true, newest(false)).hint(src(topics), d))).isEqualTo(expected);
    }

    @ParameterizedTest(name = "newest has status={0}, router writes the newest={1}: {2}")
    @CsvSource(delimiter = '|', value = {"true|true|status/string", "true|false|-", "false|false|-"})
    void hint_trustsTheLiveStamp_notTheNewestRegisteredOne(boolean newestHasStatus, boolean routerWritesNewest, String expected) {
        // after a revert the router writes B (no status) while B_NEXT is still the newest registered stamp
        Function<String, String> today = routerWritesNewest ? newest(newestHasStatus) : t -> B.stamp();
        IndexReadResolver r = resolver(newestHasStatus, () -> true, today);
        // current fields follow the newest stamp in this snapshot, so only the live stamp decides
        assertThat(show(r.hint(src("b"), new StreamDimension(StreamDimension.Kind.JSON, "$.status")))).isEqualTo(expected);
    }

    @ParameterizedTest(name = "live stamp {0}")
    @CsvSource(value = {"none", "unregistered"}, nullValues = "none")
    void hint_isAbsentWhenTheRouterWritesNoRegisteredStamp(String live) {
        IndexReadResolver r = resolver(false, () -> true, t -> live);
        assertThat(r.hint(src("a"), new StreamDimension(StreamDimension.Kind.JSON, "$.price"))).isNull();
    }

    @ParameterizedTest(name = "reads on={0}")
    @CsvSource({"true, price/double", "false, -"})
    void hint_withReadsOff_isNullAndNeverLoadsTheRegistry(boolean on, String expected) {
        AtomicInteger loads = new AtomicInteger();
        StampRegistry.Snapshot s = snapshot(false);
        IndexReadResolver r = new IndexReadResolver(new StampRegistry(() -> { loads.incrementAndGet(); return s; }),
                () -> on, t -> null, newest(false));

        assertThat(show(r.hint(src("a"), new StreamDimension(StreamDimension.Kind.JSON, "$.price")))).isEqualTo(expected);
        assertThat(loads.get()).isEqualTo(on ? 1 : 0);
    }

    @ParameterizedTest(name = "variant tables {0}")
    @CsvSource(value = {"general_a,-", "none,-"}, nullValues = "none")
    void hint_needsVariantMetadataOnTheSourceTables(String tables, String expected) {
        StampRegistry.Snapshot base = snapshot(false);
        StampRegistry.Snapshot s = new StampRegistry.Snapshot(base.byStamp(), base.stampsByTopic(), base.currentFields(),
                tables == null ? Set.of() : Set.of(tables));
        IndexReadResolver r = new IndexReadResolver(new StampRegistry(() -> s), () -> true, t -> null, newest(false));
        assertThat(show(r.hint(src("a,b"), new StreamDimension(StreamDimension.Kind.JSON, "$.price")))).isEqualTo(expected);
    }

    @ParameterizedTest(name = "hint present={0}")
    @CsvSource({"false", "true"})
    void json_omitsIndexedWhenThereIsNoHint(boolean hint) throws Exception {
        FieldPath p = new FieldPath("$.x", 1.0, 1, List.of());
        HeaderKey k = new HeaderKey("h", 1.0, 1, List.of());
        if (hint) {
            p = p.withIndexed(new IndexHint("x", "string", true));
            k = k.withIndexed(new IndexHint("h", null, true));
        }
        String path = MAPPER.writeValueAsString(p);
        String key = MAPPER.writeValueAsString(k);
        assertThat(path.contains("\"indexed\"")).isEqualTo(hint);
        assertThat(key.contains("\"indexed\"")).isEqualTo(hint);
        if (hint) {
            assertThat(path).contains("\"indexed\":{\"name\":\"x\",\"type\":\"string\",\"substitutes\":true}");
            assertThat(key).contains("\"indexed\":{\"name\":\"h\",\"substitutes\":true}");
        }
    }

    @ParameterizedTest(name = "{0}: substitutes={1}")
    @CsvSource({"$.price, false", "$.status, true"})
    void hint_saysWhetherReadsSubstituteTheField(String path, boolean substitutes) {
        IndexReadResolver r = resolver(true, () -> true, newest(true));
        assertThat(r.hint(src("b"), new StreamDimension(StreamDimension.Kind.JSON, path)).substitutes()).isEqualTo(substitutes);
    }

    @org.junit.jupiter.api.Test
    void hint_prefersASubstitutableFieldOverANonSubstitutableOneOfTheSamePath() {
        IndexedFieldConfig asDouble = new IndexedFieldConfig("statusD", IdSource.VALUE, "$.status", IndexedFieldType.DOUBLE);
        TopicIndexPlan plan = TopicIndexPlan.build("a", List.of(), List.of(asDouble, STATUS));
        StampRegistry.Snapshot s = new StampRegistry.Snapshot(Map.of(plan.stamp(), TopicIndexPlan.parseCanonical(plan.canonicalConfig())),
                Map.of("a", List.of(plan.stamp())), Map.of("a", plan.fields()), Set.of("general_a"));
        IndexReadResolver r = new IndexReadResolver(new StampRegistry(() -> s), () -> true, t -> null, t -> plan.stamp());

        assertThat(r.hint(src("a"), new StreamDimension(StreamDimension.Kind.JSON, "$.status")))
                .isEqualTo(new IndexHint("status", "string", true));
    }

    @org.junit.jupiter.api.Test
    void hints_takeOneSnapshotAndOneStampPerTopic_howeverManyDimensionsAreAsked() {
        AtomicInteger loads = new AtomicInteger();
        AtomicInteger stamps = new AtomicInteger();
        StampRegistry.Snapshot s = snapshot(false);
        IndexReadResolver r = new IndexReadResolver(new StampRegistry(() -> { loads.incrementAndGet(); return s; }), () -> true,
                t -> null, t -> { stamps.incrementAndGet(); return newest(false).apply(t); });

        Function<StreamDimension, IndexHint> hints = r.hints(src("a,b"));
        for (int i = 0; i < 20; i++) hints.apply(new StreamDimension(StreamDimension.Kind.JSON, "$.price"));

        assertThat(loads.get()).isEqualTo(1);
        assertThat(stamps.get()).isEqualTo(2);
    }

    @org.junit.jupiter.api.Test
    void hints_withReadsOff_isConstantNullWithoutLoading() {
        AtomicInteger loads = new AtomicInteger();
        StampRegistry.Snapshot s = snapshot(false);
        IndexReadResolver r = new IndexReadResolver(new StampRegistry(() -> { loads.incrementAndGet(); return s; }), () -> false,
                t -> null, newest(false));
        assertThat(r.hints(src("a")).apply(new StreamDimension(StreamDimension.Kind.JSON, "$.price"))).isNull();
        assertThat(loads.get()).isZero();
    }
}
