package com.joxette.timeline;

import com.joxette.api.error.ValidationException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StreamQueryTest {

    private static final Instant FROM = Instant.parse("2026-12-06T10:00:00Z");
    private static final Instant TO = Instant.parse("2026-12-06T11:00:00Z");

    private static StreamQuery topics(String topics, String lanesBy, String colourBy) {
        return StreamQuery.of(topics, null, null, lanesBy, colourBy, null, null, FROM, TO);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "topic             | TOPIC        | ",
            "partition         | PARTITION    | ",
            "messageType       | MESSAGE_TYPE | ",
            "header:__TypeId__ | HEADER       | __TypeId__",
            "header:x-corr.id  | HEADER       | x-corr.id",
            "json:$.order_id   | JSON         | $.order_id",
            "json:$.a.b[0].c   | JSON         | $.a.b[0].c",
    })
    void parsesEveryLaneDimension(String raw, StreamDimension.Kind kind, String arg) {
        StreamQuery q = topics("a,b", raw, raw);
        assertThat(q.lanesBy()).isEqualTo(new StreamDimension(kind, arg));
        assertThat(q.colourBy()).isEqualTo(new StreamDimension(kind, arg));
        assertThat(q.lanesBy().wire()).isEqualTo(raw);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "orders     | PARTITION",
            "orders,pay | TOPIC",
    })
    void defaultsLanesByToPartitionForOneTopicAndTopicOtherwise(String topics, StreamDimension.Kind kind) {
        assertThat(topics(topics, null, null).lanesBy().kind()).isEqualTo(kind);
        assertThat(topics(topics, "", null).colourBy()).isNull();
    }

    @Test
    void defaultsLanesByToTopicForAnEntity() {
        StreamQuery q = StreamQuery.of(null, "order:ord:42", null, null, null, null, null, FROM, TO);
        assertThat(q.source()).isEqualTo(new StreamSource.Entity("order", "ord:42"));
        assertThat(q.lanesBy().kind()).isEqualTo(StreamDimension.Kind.TOPIC);
    }

    @Test
    void deduplicatesAndTrimsTopicsInOrder() {
        StreamQuery q = topics(" b , a,b,,a ", null, null);
        assertThat(q.source()).isEqualTo(new StreamSource.Topics(java.util.List.of("b", "a")));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "header:a:b",            // ':' not allowed in a header key
            "header:",               // empty header key
            "header:a b",            // space
            "json:order_id",         // must start with $
            "json:$.a;DROP TABLE x", // injection attempt
            "json:$.a'||'b",         // quote
            "json:$..a",             // recursive descent not allowed
            "json:$.a[*]",           // wildcard not allowed
            "key",                   // KEY is a filter key, not a lane dimension
            "offset",                // unknown
            "TOPIC",                 // case-sensitive
    })
    void rejectsBadLaneDimensions(String raw) {
        assertThatThrownBy(() -> topics("a", raw, null))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("lanesBy");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "hide:messageType:OrderCreated     | HIDE | MESSAGE_TYPE | | OrderCreated",
            "dim:partition:3                    | DIM  | PARTITION    | | 3",
            "hide:key:k:with:colons             | HIDE | KEY          | | k:with:colons",
            "hide:topic:orders                  | HIDE | TOPIC        | | orders",
            "hide:header:__TypeId__:com.x.Order | HIDE | HEADER       | __TypeId__ | com.x.Order",
            "dim:json:$.status:a:b              | DIM  | JSON         | $.status | a:b",
            "hide:partition:0                   | HIDE | PARTITION    | | 0",
            "only:messageType:OrderPaid         | ONLY | MESSAGE_TYPE | | OrderPaid",
            "only:entity:order:o:1              | ONLY | ENTITY       | order | o:1",
    })
    void parsesFilters(String raw, StreamFilter.Mode mode, StreamDimension.Kind kind, String arg, String value) {
        StreamFilter f = StreamFilter.parse(raw);
        assertThat(f).isEqualTo(new StreamFilter(mode, new StreamDimension(kind, arg), value == null ? "" : value));
    }

    @ParameterizedTest
    @ValueSource(strings = {"messageType:x", "show:messageType:x", "hide:messageType", "hide:json:$.a'b:x", "hide:header:a b:x", "hide:offset:1",
            "hide:partition:abc", "hide:partition:", "hide:messageType:", "hide:header:x:", "hide::x"})
    void rejectsBadFilters(String raw) {
        assertThatThrownBy(() -> StreamFilter.parse(raw))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("filter");
    }

    @ParameterizedTest
    @ValueSource(strings = {"..", ".", "a,..", "a b"})
    void rejectsBadTopicNames(String topics) {
        assertThatThrownBy(() -> topics(topics, null, null)).isInstanceOf(ValidationException.class).hasMessageContaining("topics");
    }

    @Test
    void rejectsANullPinnedElement() {
        assertThatThrownBy(() -> StreamQuery.of("a", null, null, null, null, null, new String[]{"x", null}, FROM, TO))
                .isInstanceOf(ValidationException.class).hasMessageContaining("pinned");
    }

    @Test
    void namesTheMissingWindowField() {
        assertThatThrownBy(() -> StreamQuery.of("a", null, null, null, null, null, null, FROM, null))
                .hasMessageContaining("'to'");
    }

    @Test
    void rejectsALaneDimensionWithLeadingSpace() {
        assertThatThrownBy(() -> topics("a", " topic", null)).isInstanceOf(ValidationException.class).hasMessageContaining("lanesBy");
    }

    @Test
    void sendsHideFiltersButNotDimFiltersToTheServer() {
        StreamQuery q = StreamQuery.of("a", null, null, null, null,
                new String[]{"dim:partition:1", "hide:partition:2"}, null, FROM, TO);
        assertThat(q.filters()).hasSize(2);
        assertThat(q.serverFilters()).extracting(StreamFilter::value).containsExactly("2");
    }

    @Test
    void sendsHideAndOnlyFiltersToTheServerAndGroupsOnlyFiltersByKey() {
        StreamQuery q = StreamQuery.of("a", null, null, null, null, new String[]{"dim:partition:1", "hide:partition:2",
                "only:partition:3", "only:entity:order:o-1", "only:partition:4", "dim:entity:sport:5"}, null, FROM, TO);
        assertThat(q.serverFilters()).extracting(StreamFilter::value).containsExactly("2", "3", "o-1", "4");
        assertThat(q.entityFilterTypes()).containsExactly("order");
        assertThat(StreamFilter.onlyByKey(q.filters())).containsExactly(
                Map.entry(StreamDimension.PARTITION, List.of("3", "4")),
                Map.entry(new StreamDimension(StreamDimension.Kind.ENTITY, "order"), List.of("o-1")));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', nullValues = "NULL", value = {
            "NULL      | NULL         | source",
            "a         | order:1      | source",
            "a b       | NULL         | topics",
            "NULL      | Order:1      | entityType",
            "NULL      | order        | entity",
            "NULL      | order:       | entity",
            "''        | NULL         | source",
    })
    void rejectsBadSources(String topics, String entity, String field) {
        assertThatThrownBy(() -> StreamQuery.of(topics, entity, null, null, null, null, null, FROM, TO))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining(field);
    }

    @Test
    void enforcesTheLimits() {
        String twentyOne = String.join(",", IntStream.range(0, 21).mapToObj(i -> "t" + i).toList());
        assertThatThrownBy(() -> topics(twentyOne, null, null)).hasMessageContaining("at most 20");
        String[] pins = IntStream.range(0, 51).mapToObj(i -> "v" + i).toArray(String[]::new);
        assertThatThrownBy(() -> StreamQuery.of("a", null, null, null, null, null, pins, FROM, TO))
                .hasMessageContaining("pinned");
        String[] filters = IntStream.range(0, 21).mapToObj(i -> "hide:partition:" + i).toArray(String[]::new);
        assertThatThrownBy(() -> StreamQuery.of("a", null, null, null, null, filters, null, FROM, TO))
                .hasMessageContaining("filter");
        assertThatThrownBy(() -> StreamQuery.of("a", null, null, null, null, null, null, TO, FROM))
                .hasMessageContaining("from");
        assertThatThrownBy(() -> StreamQuery.of("a", null, null, null, null, null, null, null, TO))
                .hasMessageContaining("from");
    }

    @Test
    void followNeedsNoWindow() {
        StreamQuery q = StreamQuery.forFollow("a,b", null, null, "messageType", null, new String[]{"hide:partition:0"});
        assertThat(q.from()).isNull();
        assertThat(q.to()).isNull();
        assertThat(q.serverFilters()).hasSize(1);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "key:ord-1           | KEY    |          | ord-1",
            "entity:ord:1        | ENTITY |          | ord:1",
            "text:payment failed | TEXT   |          | payment failed",
            "json:$.status:PAID  | JSON   | $.status | PAID",
    })
    void parsesFind(String raw, StreamFind.Kind kind, String path, String value) {
        assertThat(StreamFind.parse(raw)).isEqualTo(new StreamFind(kind, path, value));
    }

    @ParameterizedTest
    @ValueSource(strings = {"key:", "json:status:x", "json:$.a", "grep:x", "json::x"})
    void rejectsBadFind(String raw) {
        assertThatThrownBy(() -> StreamFind.parse(raw)).isInstanceOf(ValidationException.class).hasMessageContaining("find");
    }

    @Test
    void duplicatePinsCollapseKeepingOrder() {
        StreamQuery q = StreamQuery.of("a", null, null, null, null, null, new String[]{"b", "a", "b", "a", "c"}, FROM, TO);
        assertThat(q.pinned()).containsExactly("b", "a", "c");
    }

    private static StreamQuery withKeep(String[] pinned, String[] keep) {
        return StreamQuery.of("a", null, null, "messageType", null, null, pinned, keep, null, FROM, TO);
    }

    @Test
    void keepRoundTripsDistinctInOrderAndDefaultsToEmpty() {
        assertThat(withKeep(new String[]{"p"}, new String[]{"b", "a", "b"}).keep()).containsExactly("b", "a");
        assertThat(withKeep(null, null).keep()).isEmpty();
        assertThat(topics("a", null, null).keep()).isEmpty();
        assertThat(new StreamQuery(null, StreamDimension.TOPIC, null, List.of(), List.of(), FROM, TO).keep()).isEmpty();
    }

    static java.util.stream.Stream<org.junit.jupiter.params.provider.Arguments> badKeeps() {
        String[] fifty = IntStream.range(0, 50).mapToObj(i -> "p" + i).toArray(String[]::new);
        String[] twentyFive = IntStream.range(0, 25).mapToObj(i -> "v" + i).toArray(String[]::new);
        String[] twentySix = IntStream.range(0, 26).mapToObj(i -> "k" + i).toArray(String[]::new);
        return java.util.stream.Stream.of(
                org.junit.jupiter.params.provider.Arguments.of("null value", null, new String[]{"x", null}),
                org.junit.jupiter.params.provider.Arguments.of("over-long value", null, new String[]{"x".repeat(StreamLimits.MAX_LANE_VALUE_CHARS + 1)}),
                org.junit.jupiter.params.provider.Arguments.of("51 keep", null, IntStream.range(0, 51).mapToObj(i -> "k" + i).toArray(String[]::new)),
                org.junit.jupiter.params.provider.Arguments.of("50 pinned + 1 keep", fifty, new String[]{"k"}),
                org.junit.jupiter.params.provider.Arguments.of("25 pinned + 26 keep", twentyFive, twentySix));
    }

    @ParameterizedTest(name = "{0}")
    @org.junit.jupiter.params.provider.MethodSource("badKeeps")
    void rejectsBadKeepsOnTheKeepField(String name, String[] pinned, String[] keep) {
        assertThatThrownBy(() -> withKeep(pinned, keep))
                .isInstanceOfSatisfying(ValidationException.class, e -> assertThat(e.errors()).extracting(m -> m.get("field")).containsExactly("keep"));
    }

    @Test
    void keepValuesThatArePinnedCountOnceTowardsTheLaneLimit() {
        String[] fifty = IntStream.range(0, 50).mapToObj(i -> "v" + i).toArray(String[]::new);
        assertThatCode(() -> withKeep(fifty, fifty)).doesNotThrowAnyException();
    }

    @ParameterizedTest
    @CsvSource({
            "entity:fixture, fixture",
            "entity:order_v2, order_v2",
    })
    void parsesEntityDimensions(String raw, String type) {
        StreamDimension d = StreamDimension.lane(raw, "lanesBy");
        assertThat(d.kind()).isEqualTo(StreamDimension.Kind.ENTITY);
        assertThat(d.arg()).isEqualTo(type);
        assertThat(d.wire()).isEqualTo(raw);
    }

    @ParameterizedTest
    @ValueSource(strings = {"entity:", "entity:Fixture", "entity:a-b", "entity:x;drop", "entity:1abc"})
    void rejectsBadEntityTypes(String raw) {
        assertThatThrownBy(() -> StreamDimension.lane(raw, "lanesBy"))
                .isInstanceOf(ValidationException.class).hasMessageContaining("entity type");
    }

    @Test
    void parsesAnEntityFilterWhoseIdContainsColons() {
        StreamFilter f = StreamFilter.parse("hide:entity:fixture:12:34");
        assertThat(f.key()).isEqualTo(new StreamDimension(StreamDimension.Kind.ENTITY, "fixture"));
        assertThat(f.value()).isEqualTo("12:34");
    }

    @Test
    void entityLanesAndColourMustNameTheSameType() {
        assertThatThrownBy(() -> StreamQuery.of("t", null, null, "entity:fixture", "entity:order", null, null, FROM, TO))
                .isInstanceOf(ValidationException.class).hasMessageContaining("same entity type");
        StreamQuery q = StreamQuery.of("t", null, null, "topic", "entity:order", new String[]{"hide:entity:fixture:1", "hide:entity:fixture:2",
                "dim:entity:sport:3", "hide:entity:order:4"}, null, FROM, TO);
        assertThat(q.entityDimensionType()).isEqualTo("order");
        assertThat(q.entityFilterTypes()).containsExactly("fixture", "order");
        assertThat(StreamQuery.of("t", null, null, "topic", null, null, null, FROM, TO).entityDimensionType()).isNull();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', nullValues = "-", value = {
            "orders | -       | -     | ",            // topics only: fine
            "-      | -       | order | ",            // entityType only: fine
            "orders | -       | order | exactly one",
            "-      | order:1 | order | exactly one",
            "-      | -       | -     | exactly one",
            "-      | -       | Bad!  | 'entityType'",
            "-      | -       | a0123456789012345678901234567890123456789012345678901234567890123 | at most 64",
    })
    void parsesTheEntityTypeSource(String topics, String entity, String entityType, String error) {
        if (error == null) {
            assertThatCode(() -> StreamSource.parse(topics, entity, entityType)).doesNotThrowAnyException();
        } else {
            assertThatThrownBy(() -> StreamSource.parse(topics, entity, entityType))
                    .isInstanceOf(ValidationException.class).hasMessageContaining(error);
        }
    }

    @Test
    void anEntityTypeSourceDefaultsToLanesByItsEntity() {
        StreamQuery q = StreamQuery.of(null, null, "order", null, null, null, null, FROM, TO);
        assertThat(q.source()).isEqualTo(new StreamSource.EntityType("order"));
        assertThat(q.lanesBy().wire()).isEqualTo("entity:order");
    }

    // ------------------------------------------------------------------ dim chips

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "messageType:Paid          | MESSAGE_TYPE | | Paid",
            "header:region:eu:west     | HEADER       | region | eu:west",
            "json:$.deep.code:C1       | JSON         | $.deep.code | C1",
            "entity:order:(none)       | ENTITY       | order | (none)",
            "key:k1                    | KEY          | | k1",
    })
    void parsesDimChipsApartFromFilters(String raw, StreamDimension.Kind kind, String arg, String value) {
        StreamQuery q = StreamQuery.of("a", null, null, null, null, new String[]{"hide:topic:x"}, null, new String[]{raw}, FROM, TO);
        assertThat(q.dims()).containsExactly(new StreamFilter(StreamFilter.Mode.DIM, new StreamDimension(kind, arg), value));
        assertThat(q.serverFilters()).extracting(StreamFilter::mode).containsExactly(StreamFilter.Mode.HIDE);
        assertThat(StreamQuery.forFollow("a", null, null, null, null, null, new String[]{raw}).dims()).isEqualTo(q.dims());
    }

    @ParameterizedTest
    @ValueSource(strings = {"bogus:x", "messageType:", "partition:x", "header:bad key:v", "json:$..a:v", "noColon"})
    void rejectsBadDimChipsAsTheDimField(String raw) {
        assertThatThrownBy(() -> StreamQuery.of("a", null, null, null, null, null, null, new String[]{raw}, FROM, TO))
                .isInstanceOf(ValidationException.class).hasMessageContaining("dim");
    }

    @Test
    void acceptsAtMostTwentyDimChips() {
        String[] ok = IntStream.range(0, StreamLimits.MAX_FILTERS).mapToObj(i -> "key:k" + i).toArray(String[]::new);
        assertThat(StreamQuery.of("a", null, null, null, null, null, null, ok, FROM, TO).dims()).hasSize(StreamLimits.MAX_FILTERS);
        String[] tooMany = IntStream.range(0, StreamLimits.MAX_FILTERS + 1).mapToObj(i -> "key:k" + i).toArray(String[]::new);
        assertThatThrownBy(() -> StreamQuery.of("a", null, null, null, null, null, null, tooMany, FROM, TO))
                .isInstanceOf(ValidationException.class).hasMessageContaining("dim");
    }

    @Test
    void withoutDimChipsTheQueryHasNone() {
        assertThat(topics("a", null, null).dims()).isEmpty();
    }
}
