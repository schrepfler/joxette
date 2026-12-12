package com.joxette.timeline;

import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.index.StampRegistry;
import com.joxette.index.TopicIndexPlan;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.IdSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

class IndexReadResolverTest {

    static final Instant T0 = Instant.parse("2026-12-07T10:00:00Z");
    static final IndexedFieldConfig STATUS = new IndexedFieldConfig("status", IdSource.VALUE, "$.status", IndexedFieldType.STRING);
    static final IndexedFieldConfig PRICE = new IndexedFieldConfig("price", IdSource.VALUE, "$.price", IndexedFieldType.DOUBLE);
    static final IndexedFieldConfig REGION = new IndexedFieldConfig("region", IdSource.HEADER, "x-region", IndexedFieldType.STRING);
    static final IndexedFieldConfig QTY = new IndexedFieldConfig("qty", IdSource.VALUE, "$.qty", IndexedFieldType.LONG);
    /** The same definition as STATUS under another name: v1 doesn't follow renames. */
    static final IndexedFieldConfig STATE = new IndexedFieldConfig("state", IdSource.VALUE, "$.status", IndexedFieldType.STRING);
    static final TopicIndexPlan.EntityRule ORDER =
            new TopicIndexPlan.EntityRule("order", List.of(new MatcherConfig(null, IdSource.VALUE, "$.orderId")));
    static final TopicIndexPlan.EntityRule PAYMENT =
            new TopicIndexPlan.EntityRule("payment", List.of(new MatcherConfig(null, IdSource.VALUE, "$.paymentId")));
    /** Routes payment, which today's config no longer does. */
    static final TopicIndexPlan OLD = TopicIndexPlan.build("feed", List.of(PAYMENT), List.of(STATUS));
    static final TopicIndexPlan RENAMED = TopicIndexPlan.build("feed", List.of(), List.of(STATE));
    static final TopicIndexPlan NOW = TopicIndexPlan.build("feed", List.of(ORDER), List.of(STATUS, PRICE, REGION, QTY));

    /** Every general table among {@code variantTables} has {@code ix_stamp}, as after the startup migration. */
    static StampRegistry.Snapshot snapshot(Set<String> variantTables) {
        return snapshot(variantTables, variantTables.stream().filter(t -> t.startsWith("general_"))
                .collect(Collectors.toSet()));
    }

    static StampRegistry.Snapshot snapshot(Set<String> variantTables, Set<String> ixStampTables) {
        return new StampRegistry.Snapshot(
                Map.of(OLD.stamp(), TopicIndexPlan.parseCanonical(OLD.canonicalConfig()),
                       RENAMED.stamp(), TopicIndexPlan.parseCanonical(RENAMED.canonicalConfig()),
                       NOW.stamp(), TopicIndexPlan.parseCanonical(NOW.canonicalConfig())),
                Map.of("feed", List.of(NOW.stamp(), RENAMED.stamp(), OLD.stamp())), Map.of("feed", NOW.fields()), variantTables,
                Map.of(), ixStampTables);
    }

    static StampRegistry registry(Set<String> variantTables) {
        StampRegistry.Snapshot s = snapshot(variantTables);
        return new StampRegistry(() -> s);
    }

    static final ResolvedSource TOPICS = ResolvedSource.ofTopics(List.of("feed"), Map.of("feed", false))
            .withFilterBuckets(Map.of("order", 16, "payment", 16));
    final IndexReadResolver resolver = new IndexReadResolver(registry(Set.of("general_feed", "entity_order")), () -> true);

    static StreamQuery q(String lanes, String colour, String... filters) {
        return StreamQuery.of("feed", null, null, lanes, colour, filters.length == 0 ? null : filters, null, T0, T0.plusSeconds(60));
    }

    @Test
    void jsonDimension_usesEveryStampWithTheSameField_notARenamedOne() {
        IndexRead r = resolver.density(TOPICS, q("json:$.status", null));

        assertThat(r.active()).isTrue();
        assertThat(r.stamps()).containsExactlyInAnyOrder(OLD.stamp(), NOW.stamp());
        assertThat(r.members()).containsExactly(Map.entry(new StreamDimension(StreamDimension.Kind.JSON, "$.status"),
                "metadata.fields.\"status\""));
        assertThat(r.withMetadata()).isFalse();
    }

    /** Entity filters stay bucket-pruned entity-table probes (faster than metadata.entities); json dimensions still substitute. */
    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"only:entity:order:o-1", "hide:entity:order:o-1", "only:entity:payment:p-1"})
    void densityEntityFilterIsNotIndexed(String filter) {
        IndexRead r = resolver.density(TOPICS, q("json:$.status", null, filter));

        assertThat(r.entityTypes()).isEmpty();
        assertThat(r.stamps()).containsExactlyInAnyOrder(OLD.stamp(), NOW.stamp());
        assertThat(r.members()).containsExactly(Map.entry(new StreamDimension(StreamDimension.Kind.JSON, "$.status"),
                "metadata.fields.\"status\""));
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"only:entity:order:o-1", "hide:entity:order:o-1"})
    void valuesEntityFilterIsNotIndexed(String filter) {
        IndexRead r = resolver.values(TOPICS, new StreamDimension(StreamDimension.Kind.JSON, "$.status"),
                List.of(StreamFilter.parse(filter)));

        assertThat(r.entityTypes()).isEmpty();
        assertThat(r.stamps()).containsExactlyInAnyOrder(OLD.stamp(), NOW.stamp());
        assertThat(r.members()).containsOnlyKeys(new StreamDimension(StreamDimension.Kind.JSON, "$.status"));
    }

    @Test
    void oneMembersMapPerRequest_SHoldsOnlyStampsWithEverySubstitutedMember() {
        IndexRead r = resolver.density(TOPICS, q("json:$.status", "header:x-region", "hide:key:k1"));

        assertThat(r.stamps()).containsExactly(NOW.stamp());
        assertThat(r.members().keySet()).containsExactly(new StreamDimension(StreamDimension.Kind.JSON, "$.status"),
                new StreamDimension(StreamDimension.Kind.HEADER, "x-region"));
    }

    @Test
    void longFieldsAreMarked_forTheTypedPushdown_otherTypesAreNot() {
        IndexRead r = resolver.density(TOPICS, q("json:$.status", "json:$.qty", "only:json:$.qty:3"));

        assertThat(r.members()).containsOnlyKeys(new StreamDimension(StreamDimension.Kind.JSON, "$.status"),
                new StreamDimension(StreamDimension.Kind.JSON, "$.qty"));
        assertThat(r.longMembers()).containsExactly(IndexRead.fieldMember("qty"));
    }

    /**
     * Two topics whose current fields sit in disjoint stamps: the first dimension sets S, the second would empty it and is
     * left to decode (exact answers: StreamServiceIndexParityTest "two topics, disjoint fields").
     */
    @ParameterizedTest(name = "lanes {0}, colour {1}")
    @CsvSource({"json:$.qty, json:$.amount, $.qty", "json:$.amount, json:$.qty, $.amount"})
    void aCandidateThatWouldEmptyS_isLeftToDecode(String lanes, String colour, String substituted) {
        IndexedFieldConfig amount = new IndexedFieldConfig("amount", IdSource.VALUE, "$.amount", IndexedFieldType.LONG);
        TopicIndexPlan acct = TopicIndexPlan.build("acct", List.of(), List.of(amount));
        StampRegistry.Snapshot s = new StampRegistry.Snapshot(
                Map.of(NOW.stamp(), TopicIndexPlan.parseCanonical(NOW.canonicalConfig()),
                       acct.stamp(), TopicIndexPlan.parseCanonical(acct.canonicalConfig())),
                Map.of("feed", List.of(NOW.stamp()), "acct", List.of(acct.stamp())),
                Map.of("feed", NOW.fields(), "acct", acct.fields()), Set.of("general_feed", "general_acct"), Map.of(),
                Set.of("general_feed", "general_acct"));
        IndexReadResolver two = new IndexReadResolver(new StampRegistry(() -> s), () -> true);
        ResolvedSource src = ResolvedSource.ofTopics(List.of("feed", "acct"), Map.of("feed", false, "acct", false));
        StreamQuery query = StreamQuery.of("feed,acct", null, null, lanes, colour, null, null, T0, T0.plusSeconds(60));

        IndexRead r = two.density(src, query);

        assertThat(r.members()).containsOnlyKeys(new StreamDimension(StreamDimension.Kind.JSON, substituted));
        assertThat(r.stamps()).containsExactly(substituted.equals("$.qty") ? NOW.stamp() : acct.stamp());
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', value = {
            "double field never substitutes | json:$.price",
            "unindexed path                  | json:$.other",
            "header without a field          | header:x-type",
            "partition lanes, no filters     | partition"})
    void nothingToSubstitute_isNone(String name, String lanes) {
        assertThat(resolver.density(TOPICS, q(lanes, null))).isEqualTo(IndexRead.NONE);
        assertThat(resolver.events(TOPICS, q(lanes, null), null, List.of())).isEqualTo(IndexRead.NONE);
    }

    @Test
    void readsOff_orNonVariantTables_areNone() {
        List<StreamSql.EntityTypeBuckets> routed = List.of(new StreamSql.EntityTypeBuckets("order", 16));
        assertThat(new IndexReadResolver(registry(Set.of("general_feed")), () -> false).density(TOPICS, q("json:$.status", null)))
                .isEqualTo(IndexRead.NONE);
        // a JSON-typed metadata column (not in variantTables) never reads the index, attribution included
        IndexReadResolver jsonTables = new IndexReadResolver(registry(Set.of()), () -> true);
        assertThat(jsonTables.density(TOPICS, q("json:$.status", null))).isEqualTo(IndexRead.NONE);
        assertThat(jsonTables.events(TOPICS, q("json:$.status", null), null, routed)).isEqualTo(IndexRead.NONE);
    }

    @Test
    void everyTableTheSourceReads_mustBeVariant() {
        ResolvedSource two = ResolvedSource.ofTopics(List.of("feed", "legacy"), Map.of("feed", false, "legacy", false));
        assertThat(resolver.density(two, q("json:$.status", null))).isEqualTo(IndexRead.NONE);
        // names match bare: a table of another schema with the same bare name is the same table to duckdb_columns()
        IndexReadResolver both = new IndexReadResolver(registry(Set.of("general_feed", "general_legacy")), () -> true);
        assertThat(both.density(two, q("json:$.status", null)).active()).isTrue();
    }

    @Test
    void readsOff_neverLoadsTheRegistry() {
        AtomicInteger loads = new AtomicInteger();
        StampRegistry counting = new StampRegistry(() -> {
            loads.incrementAndGet();
            return snapshot(Set.of("general_feed"));
        });
        IndexReadResolver off = new IndexReadResolver(counting, () -> false);
        List<StreamSql.EntityTypeBuckets> routed = List.of(new StreamSql.EntityTypeBuckets("order", 16));

        assertThat(off.density(TOPICS, q("json:$.status", null))).isEqualTo(IndexRead.NONE);
        assertThat(off.values(TOPICS, new StreamDimension(StreamDimension.Kind.JSON, "$.status"), List.of())).isEqualTo(IndexRead.NONE);
        assertThat(off.events(TOPICS, q("json:$.status", null), StreamFind.parse("entity:o-1"), routed)).isEqualTo(IndexRead.NONE);
        assertThat(off.attribution(List.of("feed"))).isEqualTo(IndexReadResolver.Attribution.NONE);
        assertThat(IndexReadResolver.disabled().density(TOPICS, q("json:$.status", null))).isEqualTo(IndexRead.NONE);
        assertThat(loads).hasValue(0);
    }

    @ParameterizedTest(name = "colour {0}")
    @ValueSource(strings = {"json:$.status", "messageType"})
    void entityLanes_neverComeFromTheGeneralTables(String colour) {
        // C4 deferral: lanes from the general tables stay off; the resolver never asks for them
        ResolvedSource lanes = TOPICS.withEntityLanes(new ResolvedSource.EntityLanes("order", "lake.main.entity_order"));
        assertThat(resolver.density(lanes, q("entity:order", colour)).lanesFromGeneral()).isFalse();
        assertThat(resolver.values(lanes, new StreamDimension(StreamDimension.Kind.ENTITY, "order"), List.of()).lanesFromGeneral())
                .isFalse();
        assertThat(resolver.events(lanes, q("entity:order", colour), null, List.of()).lanesFromGeneral()).isFalse();
    }

    @Test
    void entityLanes_substituteJsonDimensionsFromTheEntityTable_butNeverEntityFiltersOrAttribution() {
        ResolvedSource lanes = TOPICS.withEntityLanes(new ResolvedSource.EntityLanes("order", "lake.main.entity_order"));
        List<StreamSql.EntityTypeBuckets> routed = List.of(new StreamSql.EntityTypeBuckets("order", 16));
        IndexRead r = resolver.density(lanes, q("entity:order", "json:$.status", "only:entity:order:o-1"));

        assertThat(r.members()).containsOnlyKeys(new StreamDimension(StreamDimension.Kind.JSON, "$.status"));
        assertThat(r.entityTypes()).isEmpty();
        assertThat(resolver.events(lanes, q("entity:order", "json:$.status"), null, routed).withMetadata()).isFalse();
        // the entity table must be VARIANT too
        IndexReadResolver generalOnly = new IndexReadResolver(registry(Set.of("general_feed")), () -> true);
        assertThat(generalOnly.density(lanes, q("entity:order", "json:$.status"))).isEqualTo(IndexRead.NONE);
    }

    static Stream<Arguments> eventReads() {
        List<StreamSql.EntityTypeBuckets> order = List.of(new StreamSql.EntityTypeBuckets("order", 16));
        List<StreamSql.EntityTypeBuckets> both = List.of(new StreamSql.EntityTypeBuckets("order", 16),
                new StreamSql.EntityTypeBuckets("payment", 16));
        return Stream.of(
                Arguments.of("json lanes", q("json:$.status", null), null, List.of(), false),
                Arguments.of("header colour", q("partition", "header:x-region"), null, order, true),
                // an only filter makes the page selective: little router work to save, so no attribution columns
                // (docs/benchmarks/2026-12-11-index-read-cost.md "Routing check")
                Arguments.of("only json", q("partition", null, "only:json:$.status:LIVE"), null,
                        order, false),
                Arguments.of("hide key", q("json:$.qty", null, "hide:key:k1"), null, List.of(),
                        false),
                Arguments.of("hide key, routed", q("json:$.qty", null, "hide:key:k1"), null, order, true),
                Arguments.of("hide entity, routed", q("partition", null, "hide:entity:order:o-1"), null, order, true),
                Arguments.of("only entity", q("partition", null, "only:entity:order:o-1"), null,
                        order, false),
                Arguments.of("only and hide", q("partition", null, "hide:key:k1", "only:key:k2"), null,
                        order, false),
                Arguments.of("dim chip only", q("partition", null, "dim:key:k1"), null, order, true),
                Arguments.of("find json", q("partition", null),
                        StreamFind.parse("json:$.status:LIVE"), List.of(), false),
                Arguments.of("find key", q("partition", null), StreamFind.parse("key:k1"),
                        order, true),
                Arguments.of("find entity, one type", q("partition", null),
                        StreamFind.parse("entity:o-1"), order, true),
                Arguments.of("find entity, two types", q("partition", null),
                        StreamFind.parse("entity:o-1"), both, true));
    }

    /** Events read every value chunk anyway: no arms, only attribution (withMetadata) on a routed topics source. */
    @ParameterizedTest(name = "{0}")
    @MethodSource("eventReads")
    void eventsAreNeverArmed(String name, StreamQuery q, StreamFind find, List<StreamSql.EntityTypeBuckets> routed,
                             boolean withMetadata) {
        IndexRead r = resolver.events(TOPICS, q, find, routed);

        assertThat(r.stamps()).isEmpty();
        assertThat(r.members()).isEmpty();
        assertThat(r.entityTypes()).isEmpty();
        assertThat(r.active()).isFalse();
        assertThat(r.withMetadata()).isEqualTo(withMetadata);
    }

    /** A general table the migration couldn't alter: the arms would bind g.ix_stamp, so the request decodes. */
    @Test
    void tableWithoutIxStampReadsNothingFromTheIndex() {
        IndexReadResolver noColumn = new IndexReadResolver(
                new StampRegistry(() -> snapshot(Set.of("general_feed", "entity_order"), Set.of())), () -> true);
        List<StreamSql.EntityTypeBuckets> routed = List.of(new StreamSql.EntityTypeBuckets("order", 16));

        assertThat(noColumn.density(TOPICS, q("json:$.status", "header:x-region"))).isEqualTo(IndexRead.NONE);
        assertThat(noColumn.values(TOPICS, new StreamDimension(StreamDimension.Kind.JSON, "$.status"), List.of()))
                .isEqualTo(IndexRead.NONE);
        // attribution reads metadata, not ix_stamp: as today
        assertThat(noColumn.events(TOPICS, q("json:$.status", null), null, routed))
                .isEqualTo(new IndexRead(List.of(), Map.of(), List.of(), false, true));
        // one table of two without the column is enough
        ResolvedSource two = ResolvedSource.ofTopics(List.of("feed", "legacy"), Map.of("feed", false, "legacy", false));
        IndexReadResolver oneMissing = new IndexReadResolver(new StampRegistry(() -> snapshot(
                Set.of("general_feed", "general_legacy"), Set.of("general_feed"))), () -> true);
        assertThat(oneMissing.density(two, q("json:$.status", null))).isEqualTo(IndexRead.NONE);
        // entity tables have no ix_stamp: their reads don't need it
        ResolvedSource entity = ResolvedSource.ofEntity("order", "o-1", 16, List.of("feed"), Map.of("feed", false));
        StreamQuery eq = StreamQuery.of(null, "order:o-1", null, "json:$.status", null, null, null, T0, T0.plusSeconds(60));
        assertThat(noColumn.density(entity, eq).active()).isTrue();
        ResolvedSource lanes = TOPICS.withEntityLanes(new ResolvedSource.EntityLanes("order", "lake.main.entity_order"));
        assertThat(noColumn.density(lanes, q("entity:order", "json:$.status")).active()).isTrue();
    }

    @Test
    void attribution_keepsTheStampsRoutingExactlyTheLiveRoutersTypes() {
        // today's router routes order on feed: NOW qualifies, OLD (payment) doesn't; RENAMED routes nothing
        IndexReadResolver live = new IndexReadResolver(registry(Set.of("general_feed")), () -> true,
                topic -> topic.equals("feed") ? Set.of("order") : Set.of());
        IndexReadResolver.Attribution a = live.attribution(List.of("feed", "other"));
        assertThat(a.byStamp()).containsOnlyKeys(NOW.stamp());
        assertThat(a.types(NOW.stamp())).containsExactly("order");
        assertThat(a.types(OLD.stamp())).isNull();
        assertThat(a.types("ffffffffffffffff")).isNull();
        assertThat(a.types(null)).isNull();
        // a reverted config: the router routes payment again, so OLD qualifies whatever the stamps' first use says
        assertThat(new IndexReadResolver(registry(Set.of("general_feed")), () -> true, topic -> Set.of("payment"))
                .attribution(List.of("feed")).byStamp()).containsOnlyKeys(OLD.stamp());
        // no router: metadata never attributes
        assertThat(resolver.attribution(List.of("feed")).byStamp()).isEmpty();
        assertThat(new IndexReadResolver(registry(Set.of("general_feed")), () -> false, topic -> Set.of("order"))
                .attribution(List.of("feed"))).isEqualTo(IndexReadResolver.Attribution.NONE);
    }

    @ParameterizedTest(name = "enabled={0}, read-enabled={1}: reads={2}")
    @CsvSource({"true, true, true", "false, true, false", "true, false, false", "false, false, false"})
    void fromProperties_readsOnlyWhenWritesAndReadsAreBothOn(boolean enabled, boolean readEnabled, boolean reads) {
        com.joxette.config.JoxetteProperties.Index index = new com.joxette.config.JoxetteProperties.Index();
        index.setEnabled(enabled);
        index.setReadEnabled(readEnabled);
        IndexReadResolver r = IndexReadResolver.fromProperties(registry(Set.of("general_feed")), index, t -> Set.of("order"));
        assertThat(r.density(TOPICS, q("json:$.status", null)).active()).isEqualTo(reads);
    }

    @Test
    void readsDefaultOn_writesDefaultOff_soReadsStayInertUntilWritesAreEnabled() {
        com.joxette.config.JoxetteProperties.Index index = new com.joxette.config.JoxetteProperties.Index();
        assertThat(index.isReadEnabled()).isTrue();
        assertThat(index.isEnabled()).isFalse();
        // reads need writes too (on() requires both), so with defaults nothing reads the index
        IndexReadResolver r = IndexReadResolver.fromProperties(registry(Set.of("general_feed")), index, t -> Set.of("order"));
        assertThat(r.density(TOPICS, q("json:$.status", null)).active()).isFalse();
    }

    @Test
    void dimChips_alwaysDecode() {
        StreamQuery withDim = StreamQuery.of("feed", null, null, "partition", null, null, null,
                new String[]{"json:$.status:LIVE"}, T0, T0.plusSeconds(60));
        assertThat(resolver.events(TOPICS, withDim, null, List.of())).isEqualTo(IndexRead.NONE);
    }

    @Test
    void entitySources_substituteOnlyNonEntityDimensions() {
        ResolvedSource entity = ResolvedSource.ofEntity("order", "o-1", 16, List.of("feed"), Map.of("feed", false));
        StreamQuery q = StreamQuery.of(null, "order:o-1", null, "json:$.status", null, new String[]{"only:entity:order:o-1"},
                null, T0, T0.plusSeconds(60));
        IndexRead r = resolver.density(entity, q);

        assertThat(r.members()).containsOnlyKeys(new StreamDimension(StreamDimension.Kind.JSON, "$.status"));
        assertThat(r.entityTypes()).isEmpty();
    }
}
