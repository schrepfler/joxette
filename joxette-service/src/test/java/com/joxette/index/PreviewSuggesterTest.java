package com.joxette.index;

import com.joxette.replay.KafkaMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.IntFunction;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

class PreviewSuggesterTest {

    static PreviewSuggester.Item item(String value, String group, String draftId) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        return new PreviewSuggester.Item(new KafkaMessage("feed", 0, 0, 0, null, bytes, List.of()), new ParsedValue(bytes),
                group, draftId, draftId == null ? null : 0);
    }

    static List<PreviewSuggester.Item> uncovered(int n, IntFunction<String> value) {
        List<PreviewSuggester.Item> out = new ArrayList<>();
        for (int i = 0; i < n; i++) out.add(item(value.apply(i), "coverage", null));
        return out;
    }

    static List<String> expressions(List<IndexPreviewService.Suggestion> s) {
        return s.stream().map(IndexPreviewService.Suggestion::expression).toList();
    }

    static Stream<Arguments> keepOrDrop() {
        return Stream.of(
                Arguments.of("string ids", (IntFunction<String>) i -> "{\"c\":{\"fixtureId\":\"f" + i + "\"}}", "$.c.fixtureId", true),
                Arguments.of("integer ids", (IntFunction<String>) i -> "{\"fixtureId\":" + (100 + i) + "}", "$.fixtureId", true),
                Arguments.of("present in 80 %", (IntFunction<String>) i -> i < 8 ? "{\"fixtureId\":\"f" + i + "\"}" : "{}", "$.fixtureId", false),
                Arguments.of("booleans", (IntFunction<String>) i -> "{\"live\":" + (i % 2 == 0) + "}", "$.live", false),
                Arguments.of("floats", (IntFunction<String>) i -> "{\"price\":" + i + ".5}", "$.price", false),
                Arguments.of("one value in a group of 10", (IntFunction<String>) i -> "{\"sport\":\"1\"}", "$.sport", false),
                Arguments.of("timestamps", (IntFunction<String>) i -> "{\"at\":\"2026-12-07T10:00:0" + i + "Z\"}", "$.at", false),
                Arguments.of("arrays by their first element", (IntFunction<String>) i -> "{\"ids\":[\"a" + i + "\",\"b\"]}", "$.ids[0]", true),
                Arguments.of("deeper than 6 steps", (IntFunction<String>) i -> "{\"a\":{\"b\":{\"c\":{\"d\":{\"e\":{\"f\":{\"g\":\"x" + i + "\"}}}}}}}",
                        "$.a.b.c.d.e.f.g", false),
                Arguments.of("a key outside the segment pattern", (IntFunction<String>) i -> "{\"order id\":\"o" + i + "\"}", "$.order id", false));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("keepOrDrop")
    void candidatesAreKeptOnlyWhenIdLike(String name, IntFunction<String> value, String expression, boolean kept) {
        List<IndexPreviewService.Suggestion> s = PreviewSuggester.ids("fixture", uncovered(10, value), Set.of());
        assertThat(expressions(s).contains(expression)).as(name).isEqualTo(kept);
    }

    @Test
    void aSmallGroupNeedsNoSecondDistinctValue() {
        List<IndexPreviewService.Suggestion> s = PreviewSuggester.ids("fixture", uncovered(4, i -> "{\"sport\":\"1\"}"), Set.of());
        assertThat(expressions(s)).contains("$.sport");
    }

    @Test
    void whatTheDraftAlreadyHasIsNotSuggested() {
        List<IndexPreviewService.Suggestion> s = PreviewSuggester.ids("fixture",
                uncovered(10, i -> "{\"fixtureId\":\"f" + i + "\"}"), Set.of(new PreviewSuggester.Key("value", "$.fixtureId")));
        assertThat(expressions(s)).doesNotContain("$.fixtureId");
    }

    @Test
    void agreementWithTheDraftRanksFirst_andIsReportedAt95Percent() {
        List<PreviewSuggester.Item> items = new ArrayList<>();
        for (int i = 0; i < 20; i++) items.add(item("{\"fixtureId\":\"f" + i + "\",\"ref\":\"f" + i + "\",\"other\":\"o" + i + "\"}", "marketSet", "f" + i));
        for (int i = 0; i < 10; i++) items.add(item("{\"ref\":\"r" + i + "\",\"other\":\"o" + i + "\"}", "coverage", null));

        List<IndexPreviewService.Suggestion> s = PreviewSuggester.ids("fixture", items, Set.of(new PreviewSuggester.Key("value", "$.fixtureId")));

        assertThat(s.getFirst().expression()).isEqualTo("$.ref");
        assertThat(s.getFirst().agreesWith()).isEqualTo(new IndexPreviewService.Agreement(0, 20, 20));
        assertThat(s.getFirst().group()).isEqualTo("coverage");
        assertThat(s.getFirst().groupSize()).isEqualTo(10);
        assertThat(s.getFirst().present()).isEqualTo(10);
        assertThat(s.getFirst().distinct()).isEqualTo(10);
        assertThat(s.get(1).agreesWith()).isNull();
    }

    @Test
    void atMostThreePerGroupAndTenInTotal() {
        List<PreviewSuggester.Item> items = new ArrayList<>();
        for (int g = 0; g < 5; g++) {
            for (int i = 0; i < 3; i++) {
                items.add(item("{\"a\":\"a" + i + "\",\"b\":\"b" + i + "\",\"c\":\"c" + i + "\",\"d\":\"d" + i + "\"}", "g" + g, null));
            }
        }
        List<IndexPreviewService.Suggestion> s = PreviewSuggester.ids("fixture", items, Set.of());
        assertThat(s).hasSize(10);
        assertThat(s.stream().filter(x -> x.group().equals("g0")).count()).isEqualTo(3);
    }

    @Test
    void headersAndTheKeyAreCandidates() {
        List<PreviewSuggester.Item> items = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            KafkaMessage m = new KafkaMessage("feed", 0, i, 0, "key-" + i, null,
                    List.of(new KafkaMessage.Header("x-fixture-id", ("h" + i).getBytes(StandardCharsets.UTF_8)),
                            new KafkaMessage.Header("bad key!", "x".getBytes(StandardCharsets.UTF_8))));
            items.add(new PreviewSuggester.Item(m, new ParsedValue(null), PreviewSuggester.NO_TYPE, null, null));
        }
        List<IndexPreviewService.Suggestion> s = PreviewSuggester.ids("fixture", items, Set.of());
        assertThat(s).extracting(IndexPreviewService.Suggestion::source).containsExactlyInAnyOrder("header", "key");
        assertThat(s.stream().filter(x -> x.source().equals("header")).findFirst().orElseThrow().nameHint()).isTrue();
    }

    @Test
    void candidatesAreBoundedPerMessage_andLongOrNonIdValuesKeepNoText() {
        StringBuilder wide = new StringBuilder("{");
        for (int i = 0; i < 500; i++) wide.append(i == 0 ? "" : ",").append("\"k").append(i).append("\":\"v").append(i).append('"');
        wide.append(",\"long\":\"").append("x".repeat(200)).append("\"}");
        byte[] bytes = wide.toString().getBytes(StandardCharsets.UTF_8);

        var c = PreviewSuggester.candidates(new KafkaMessage("feed", 0, 0, 0, null, bytes, List.of()), new ParsedValue(bytes));

        assertThat(c).hasSize(PreviewSuggester.MAX_CANDIDATES);
        byte[] small = "{\"long\":\"%s\",\"live\":true}".formatted("x".repeat(200)).getBytes(StandardCharsets.UTF_8);
        var d = PreviewSuggester.candidates(new KafkaMessage("feed", 0, 0, 0, null, small, List.of()), new ParsedValue(small));
        assertThat(d.values()).containsOnly(PreviewSuggester.NOT_ID);
    }

    @Test
    void aCancelledTokenStopsTheAccumulation() {
        var token = new com.joxette.timeline.CancelToken();
        var acc = new PreviewSuggester.Accumulator("fixture", Set.of(), token);
        token.cancel();
        byte[] v = "{\"a\":\"1\"}".getBytes(StandardCharsets.UTF_8);
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                acc.add(new KafkaMessage("feed", 0, 0, 0, null, v, List.of()), new ParsedValue(v), null, null, null))
                .isInstanceOf(com.joxette.api.error.ConflictException.class);
    }

    @Test
    void distinctValuesAreCountedByHash_throughGrowthAndZero() {
        var set = new PreviewSuggester.LongSet();
        for (int round = 0; round < 2; round++) {
            set.add(0);
            for (int i = 0; i < 5000; i++) set.add(PreviewSuggester.hash("id-" + i));
        }
        assertThat(set.size()).isEqualTo(5001);
    }

    static PreviewSuggester.Accumulator accumulator() {
        return new PreviewSuggester.Accumulator("order", Set.of(), new com.joxette.timeline.CancelToken());
    }

    static void add(PreviewSuggester.Accumulator acc, String value, String group, String draftId) {
        byte[] v = value.getBytes(StandardCharsets.UTF_8);
        acc.add(new KafkaMessage("feed", 0, 0, 0, null, v, List.of()), new ParsedValue(v), group, draftId, draftId == null ? null : 0);
    }

    static Stream<Arguments> dynamicKeysFirst() {
        return Stream.of(Arguments.of("uncovered", (String) null), Arguments.of("covered", "x"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("dynamicKeysFirst")
    void dynamicKeysOfEarlierMessages_neverStarveALaterGroup(String name, String draftId) {
        var acc = accumulator();
        for (int i = 0; i < 400; i++) {
            add(acc, "{\"markets\":{\"m%d\":\"a\",\"n%d\":\"b\",\"p%d\":\"c\"}}".formatted(i, i, i), "A", draftId);
        }
        for (int i = 0; i < 20; i++) add(acc, "{\"orderId\":\"o" + i + "\"}", "B", null);

        assertThat(acc.suggestions()).filteredOn(s -> s.group().equals("B"))
                .extracting(IndexPreviewService.Suggestion::expression).containsExactly("$.orderId");
        assertThat(acc.capped()).as("group A had more candidates than it tracks").isEqualTo(draftId == null);
    }

    @Test
    void shallowLeavesComeBeforeAWideDeepObject_andTheCapIsReported() {
        var acc = accumulator();
        for (int i = 0; i < 10; i++) {
            StringBuilder v = new StringBuilder("{\"m\":{");
            for (int k = 0; k < 200; k++) v.append(k == 0 ? "" : ",").append("\"k").append(k).append("\":\"v").append(k).append('"');
            v.append("},\"orderId\":\"o").append(i).append("\"}");
            add(acc, v.toString(), "A", null);
        }
        assertThat(acc.suggestions()).extracting(IndexPreviewService.Suggestion::expression).first().isEqualTo("$.orderId");
        assertThat(acc.capped()).isTrue();
    }

    @ParameterizedTest(name = "{0} -> {1}")
    @org.junit.jupiter.params.provider.CsvSource(delimiter = '|', value = {
            "$.fixtureId|$.fixtureId",
            "  $.c.fixtureId  |$.c.fixtureId",
            "$['c']['fixtureId']|$.c.fixtureId",
            "$[\"c\"].ids[0]|$.c.ids[0]",
            "$[ 'c' ] . ids [ 0 ]|$.c.ids[0]",
            "$['order id']|$['order id']"})
    void draftExpressionsAreNormalisedToTheCandidatesSpelling(String draft, String normalised) {
        assertThat(PreviewSuggester.normalisePath(draft)).isEqualTo(normalised);
    }

    @Test
    void aBracketSpelledDraftExpressionIsNotSuggestedAgain() {
        var exclude = Set.of(new PreviewSuggester.Key("value", PreviewSuggester.normalisePath("$['c'][\"fixtureId\"]")));
        List<IndexPreviewService.Suggestion> s = PreviewSuggester.ids("fixture",
                uncovered(10, i -> "{\"c\":{\"fixtureId\":\"f" + i + "\"}}"), exclude);
        assertThat(expressions(s)).doesNotContain("$.c.fixtureId");
    }

    @Test
    void aHeaderValueOver512BytesIsNeverAnId_andOnlyTheFirstHeaderOfANameCounts() {
        List<PreviewSuggester.Item> items = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            KafkaMessage m = new KafkaMessage("feed", 0, i, 0, null, null, List.of(
                    new KafkaMessage.Header("x-big", "y".repeat(513).getBytes(StandardCharsets.UTF_8)),
                    new KafkaMessage.Header("x-first", null),
                    new KafkaMessage.Header("x-first", ("h" + i).getBytes(StandardCharsets.UTF_8))));
            items.add(new PreviewSuggester.Item(m, new ParsedValue(null), PreviewSuggester.NO_TYPE, null, null));
        }
        assertThat(PreviewSuggester.ids("fixture", items, Set.of())).isEmpty();
    }

    @Test
    void everySuggestionExtractsTheSameIdThroughEntityIdExtractor_onBothPaths() {
        var extractor = new com.joxette.replay.EntityIdExtractor();
        List<KafkaMessage> messages = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            byte[] v = ("{\"fixtureId\":" + (100 + i) + ",\"c\":{\"ref\":\"r" + i + "\",\"ids\":[\"a" + i + "\",\"b\"]}}")
                    .getBytes(StandardCharsets.UTF_8);
            messages.add(new KafkaMessage("feed", 0, i, 0, "key-" + i, v, List.of(
                    new KafkaMessage.Header("x-fixture-id", ("h" + i).getBytes(StandardCharsets.UTF_8)),
                    new KafkaMessage.Header("x-bin", new byte[]{(byte) 0xff, (byte) i}))));
        }
        List<PreviewSuggester.Item> items = messages.stream()
                .map(m -> new PreviewSuggester.Item(m, new ParsedValue(m.value()), "g", null, null)).toList();
        var acc = new PreviewSuggester.Accumulator("fixture", Set.of(), new com.joxette.timeline.CancelToken());
        items.forEach(it -> acc.add(it.message(), it.parsed(), it.group(), null, null));
        List<PreviewSuggester.Key> suggested = acc.suggestions().stream()
                .map(x -> new PreviewSuggester.Key(x.source(), x.expression())).toList();
        assertThat(suggested).isNotEmpty();
        for (KafkaMessage m : messages) {
            var candidates = PreviewSuggester.candidates(m, new ParsedValue(m.value()));
            assertThat(candidates.keySet()).extracting(PreviewSuggester.Key::expression)
                    .contains(null, "x-fixture-id", "x-bin", "$.fixtureId", "$.c.ref", "$.c.ids[0]");
            assertThat(candidates.keySet()).containsAll(suggested);   // every suggestion is checked below
            candidates.forEach((key, value) -> {
                var source = com.joxette.management.IdSource.fromValue(key.source());
                assertThat(extractor.extractDetailed(m, source, key.expression(), false).value()).as("legacy " + key)
                        .contains(value.text());
                assertThat(extractor.extractDetailed(m, new ParsedValue(m.value()), source, key.expression(), false).value())
                        .as("tree " + key).contains(value.text());
            });
        }
    }
}
