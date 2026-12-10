package com.joxette.index;

import com.joxette.api.error.ConflictException;
import com.joxette.replay.KafkaMessage;
import com.joxette.timeline.CancelToken;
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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PreviewDiscriminatorTest {

    static PreviewSuggester.Item item(String value, String storedType) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        return new PreviewSuggester.Item(new KafkaMessage("feed", 0, 0, 0, null, bytes, List.of()), new ParsedValue(bytes),
                storedType, null, null);
    }

    static List<String> exprs(List<IndexPreviewService.Suggestion> s) {
        return s.stream().map(x -> x.labelFrom().equals("firstKey") ? "firstKey" : x.expression()).toList();
    }

    static List<PreviewSuggester.Item> items(int n, IntFunction<String> value, IntFunction<String> type) {
        List<PreviewSuggester.Item> out = new ArrayList<>();
        for (int i = 0; i < n; i++) out.add(item(value.apply(i), type.apply(i)));
        return out;
    }

    @Test
    void withStoredTypesPurityDecides() {
        List<PreviewSuggester.Item> items = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            boolean a = i % 2 == 0;
            items.add(item("{\"kind\":\"" + (a ? "A" : "B") + "\",\"noise\":\"" + (i % 4 < 2 ? "x" : "y") + "\"}", a ? "TypeA" : "TypeB"));
        }
        List<IndexPreviewService.Suggestion> s = PreviewSuggester.discriminators(items, Set.of());
        assertThat(exprs(s)).contains("$.kind").doesNotContain("$.noise");
        IndexPreviewService.Suggestion kind = s.stream().filter(x -> "$.kind".equals(x.expression())).findFirst().orElseThrow();
        assertThat(kind.purity()).isEqualTo(1.0);
        assertThat(kind.entropy()).isNull();
        assertThat(kind.labelFrom()).isEqualTo("value");
        assertThat(kind.distinct()).isEqualTo(2);
        assertThat(kind.group()).isEqualTo("(all)");
        assertThat(kind.groupSize()).isEqualTo(20);
        assertThat(kind.present()).isEqualTo(20);
        assertThat(kind.agreesWith()).isNull();
        assertThat(kind.nameHint()).isFalse();
    }

    @Test
    void withoutStoredTypesEntropyKeepsBalancedFieldsOnly() {
        List<PreviewSuggester.Item> items = new ArrayList<>();
        for (int i = 0; i < 30; i++) {
            items.add(item("{\"kind\":\"k" + (i % 3) + "\",\"mostly\":\"" + (i == 0 ? "y" : "x") + "\"}", PreviewSuggester.NO_TYPE));
        }
        List<IndexPreviewService.Suggestion> s = PreviewSuggester.discriminators(items, Set.of());
        assertThat(exprs(s)).contains("$.kind").doesNotContain("$.mostly");
        IndexPreviewService.Suggestion kind = s.stream().filter(x -> "$.kind".equals(x.expression())).findFirst().orElseThrow();
        assertThat(kind.entropy()).isEqualTo(1.0);
        assertThat(kind.purity()).isNull();
    }

    @Test
    void moreThan50ValuesOrLabelsThatAreNotPlainAreDropped() {
        List<PreviewSuggester.Item> items = new ArrayList<>();
        for (int i = 0; i < 60; i++) items.add(item("{\"uid\":\"u" + i + "\",\"spaced\":\"a " + (i % 2) + "\"}", PreviewSuggester.NO_TYPE));
        assertThat(exprs(PreviewSuggester.discriminators(items, Set.of()))).doesNotContain("$.uid", "$.spaced");
    }

    @Test
    void singleKeyObjectsWithDifferentKeysSuggestFirstKeyFirst() {
        List<PreviewSuggester.Item> items = new ArrayList<>();
        String[] keys = {"marketSet", "resultSet", "fixture"};
        for (int i = 0; i < 30; i++) items.add(item("{\"" + keys[i % 3] + "\":{\"id\":" + i + "}}", PreviewSuggester.NO_TYPE));
        List<IndexPreviewService.Suggestion> s = PreviewSuggester.discriminators(items, Set.of());
        assertThat(s.getFirst().labelFrom()).isEqualTo("firstKey");
        assertThat(s.getFirst().source()).isEqualTo("value");
        assertThat(s.getFirst().expression()).isNull();
    }

    /** Fewer than half single-key objects: a firstKey candidate is ranked like any other (fewest distinct values). */
    @Test
    void firstKeyIsRankedNormallyWhenMostObjectsHaveSeveralKeys() {
        List<PreviewSuggester.Item> items = items(30,
                i -> "{\"" + new String[]{"m", "r", "f"}[i % 3] + "\":1,\"t\":\"t" + (i % 2) + "\"}", i -> PreviewSuggester.NO_TYPE);
        assertThat(exprs(PreviewSuggester.discriminators(items, Set.of()))).containsExactly("$.t", "firstKey");
    }

    @Test
    void existingRulesAreNotSuggestedAgain_andAtMostFive() {
        List<PreviewSuggester.Item> items = new ArrayList<>();
        for (int i = 0; i < 30; i++) {
            items.add(item("{\"a\":\"a" + (i % 3) + "\",\"b\":\"b" + (i % 3) + "\",\"c\":\"c" + (i % 3) + "\",\"d\":\"d" + (i % 3)
                    + "\",\"e\":\"e" + (i % 3) + "\",\"f\":\"f" + (i % 3) + "\"}", PreviewSuggester.NO_TYPE));
        }
        List<IndexPreviewService.Suggestion> s = PreviewSuggester.discriminators(items,
                Set.of(new PreviewSuggester.DKey("value", "$.a", "value")));
        assertThat(s).hasSize(PreviewSuggester.MAX_DISCRIMINATORS);
        assertThat(exprs(s)).doesNotContain("$.a");
    }

    @Test
    void anExcludedFirstKeyIsNotSuggested() {
        List<PreviewSuggester.Item> items = items(30, i -> "{\"k" + (i % 3) + "\":{}}", i -> PreviewSuggester.NO_TYPE);
        assertThat(PreviewSuggester.discriminators(items, Set.of())).hasSize(1);
        assertThat(PreviewSuggester.discriminators(items, Set.of(new PreviewSuggester.DKey("value", null, "firstKey")))).isEmpty();
    }

    /** Thresholds (spec 6.2): presence 90 %, 2–50 distinct values, purity 0.95, normalised entropy 0.5, every value a label. */
    static Stream<Arguments> thresholds() {
        IntFunction<String> none = i -> PreviewSuggester.NO_TYPE;
        IntFunction<String> ab = i -> i % 2 == 0 ? "A" : "B";
        return Stream.of(
                Arguments.of("present in 18 of 20", items(20, i -> i < 18 ? "{\"t\":\"t" + (i % 2) + "\"}" : "{}", none), true),
                Arguments.of("present in 17 of 20", items(20, i -> i < 17 ? "{\"t\":\"t" + (i % 2) + "\"}" : "{}", none), false),
                Arguments.of("50 distinct", items(100, i -> "{\"t\":\"t" + (i % 50) + "\"}", none), true),
                Arguments.of("51 distinct", items(102, i -> "{\"t\":\"t" + (i % 51) + "\"}", none), false),
                Arguments.of("one distinct", items(20, i -> "{\"t\":\"t\"}", none), false),
                // type A messages carry "a" except k of them, which carry "b": purity (20 - k) / 20
                Arguments.of("purity 0.95", items(20, i -> "{\"t\":\"" + (i % 2 == 0 && i < 18 ? "a" : "b") + "\"}", ab), true),
                Arguments.of("purity 0.90", items(20, i -> "{\"t\":\"" + (i % 2 == 0 && i < 16 ? "a" : "b") + "\"}", ab), false),
                Arguments.of("entropy of 12/88", items(100, i -> "{\"t\":\"" + (i < 12 ? "y" : "x") + "\"}", none), true),
                Arguments.of("entropy of 11/89", items(100, i -> "{\"t\":\"" + (i < 11 ? "y" : "x") + "\"}", none), false),
                Arguments.of("one value is not a label", items(20, i -> "{\"t\":\"" + (i == 0 ? "a b" : "t" + (i % 2)) + "\"}", none), false),
                Arguments.of("integers are labels", items(20, i -> "{\"t\":" + (i % 2) + "}", none), true),
                Arguments.of("booleans are not candidates", items(20, i -> "{\"t\":" + (i % 2 == 0) + "}", none), false),
                Arguments.of("a value of 129 characters", items(20, i -> "{\"t\":\"" + (i == 0 ? "x".repeat(129) : "t" + (i % 2)) + "\"}",
                        none), false));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("thresholds")
    void thresholds(String name, List<PreviewSuggester.Item> items, boolean kept) {
        List<String> exprs = exprs(PreviewSuggester.discriminators(items, Set.of()));
        if (kept) assertThat(exprs).contains("$.t");
        else assertThat(exprs).doesNotContain("$.t");
    }

    @Test
    void withStoredTypesRankedByPurityThenPresence() {
        // $.p: purity 1.0 in 19 of 20; $.q: purity 0.95 in 20 of 20; $.r: purity 1.0 in 20 of 20
        List<PreviewSuggester.Item> items = items(20, i -> {
            String t = i % 2 == 0 ? "a" : "b";
            return "{\"q\":\"" + (i == 0 ? "b" : t) + "\",\"r\":\"" + t + "\"" + (i == 19 ? "" : ",\"p\":\"" + t + "\"") + "}";
        }, i -> i % 2 == 0 ? "A" : "B");
        List<IndexPreviewService.Suggestion> s = PreviewSuggester.discriminators(items, Set.of());
        assertThat(exprs(s)).containsExactly("$.r", "$.p", "$.q");
        assertThat(s).extracting(IndexPreviewService.Suggestion::purity).containsExactly(1.0, 1.0, 0.95);
    }

    /** Messages without a stored type are one more type, "(no type)", in the purity. */
    @Test
    void untypedMessagesAreOneMoreTypeInThePurity() {
        // types A, B and (no type), and a value per type: purity 1.0; a value shared by B and (no type): purity < 1
        List<PreviewSuggester.Item> items = items(30, i -> "{\"t\":\"t" + (i % 3) + "\",\"u\":\"u" + Math.min(i % 3, 1) + "\"}",
                i -> new String[]{"A", "B", PreviewSuggester.NO_TYPE}[i % 3]);
        List<IndexPreviewService.Suggestion> s = PreviewSuggester.discriminators(items, Set.of());
        assertThat(exprs(s)).containsExactly("$.t");
        assertThat(s.getFirst().purity()).isEqualTo(1.0);
    }

    @Test
    void untypedRankedByFewestDistinctThenEntropy_tiesBySourceAndExpression() {
        // $.z and $.y: 2 distinct, entropy 1; $.w: 2 distinct, lower entropy; $.v: 3 distinct, entropy 1
        List<PreviewSuggester.Item> items = items(30, i -> "{\"v\":\"v" + (i % 3) + "\",\"z\":\"z" + (i % 2) + "\",\"w\":\""
                + (i < 10 ? "a" : "b") + "\",\"y\":\"y" + (i % 2) + "\"}", i -> PreviewSuggester.NO_TYPE);
        assertThat(exprs(PreviewSuggester.discriminators(items, Set.of()))).containsExactly("$.y", "$.z", "$.w", "$.v");
    }

    @Test
    void theSameSampleInAnotherOrderGivesTheSameSuggestions() {
        List<PreviewSuggester.Item> items = items(30, i -> "{\"b\":\"b" + (i % 2) + "\",\"a\":\"a" + (i % 2) + "\",\"c\":\"c"
                + (i % 4) + "\"}", i -> PreviewSuggester.NO_TYPE);
        List<PreviewSuggester.Item> reversed = new ArrayList<>(items.reversed());
        assertThat(PreviewSuggester.discriminators(reversed, Set.of())).isEqualTo(PreviewSuggester.discriminators(items, Set.of()));
    }

    @Test
    void headersAndTheKeyAreCandidates() {
        List<PreviewSuggester.Item> items = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            byte[] v = "{}".getBytes(StandardCharsets.UTF_8);
            items.add(new PreviewSuggester.Item(new KafkaMessage("feed", 0, i, 0, "k" + (i % 2), v,
                    List.of(new KafkaMessage.Header("type", ("h" + (i % 2)).getBytes(StandardCharsets.UTF_8)))),
                    new ParsedValue(v), PreviewSuggester.NO_TYPE, null, null));
        }
        List<IndexPreviewService.Suggestion> s = PreviewSuggester.discriminators(items, Set.of());
        assertThat(s).extracting(IndexPreviewService.Suggestion::source, IndexPreviewService.Suggestion::expression,
                IndexPreviewService.Suggestion::labelFrom)
                .containsExactly(org.assertj.core.groups.Tuple.tuple("header", "type", "value"),
                        org.assertj.core.groups.Tuple.tuple("key", null, "value"));
    }

    /** Candidates first seen once {@value PreviewSuggester#MAX_KEYS_PER_GROUP} are tracked are dropped and reported. */
    @Test
    void theTrackedCandidatesAreBounded() {
        PreviewSuggester.Discriminators d = new PreviewSuggester.Discriminators(Set.of(), new CancelToken());
        // the firstKey candidate plus MAX_KEYS_PER_GROUP - 1 value paths, at most MAX_CANDIDATES per message
        int left = PreviewSuggester.MAX_KEYS_PER_GROUP - 1;
        int messages = 0;
        for (int m = 0; left > 0; m++, messages++) {
            int perMessage = Math.min(left, PreviewSuggester.MAX_CANDIDATES);
            left -= perMessage;
            StringBuilder sb = new StringBuilder("{");
            for (int k = 0; k < perMessage; k++) sb.append(k == 0 ? "" : ",").append("\"f").append(m).append('_').append(k).append("\":1");
            byte[] v = sb.append('}').toString().getBytes(StandardCharsets.UTF_8);
            d.add(new KafkaMessage("feed", 0, m, 0, null, v, List.of()), new ParsedValue(v), null);
        }
        assertThat(d.capped()).isFalse();
        byte[] v = "{\"another\":1}".getBytes(StandardCharsets.UTF_8);
        d.add(new KafkaMessage("feed", 0, messages, 0, null, v, List.of()), new ParsedValue(v), null);
        assertThat(d.capped()).isTrue();
    }

    @Test
    void aCancelledTokenSupersedes() {
        CancelToken token = new CancelToken();
        PreviewSuggester.Discriminators d = new PreviewSuggester.Discriminators(Set.of(), token);
        token.cancel();
        byte[] v = "{}".getBytes(StandardCharsets.UTF_8);
        assertThatThrownBy(() -> d.add(new KafkaMessage("feed", 0, 0, 0, null, v, List.of()), new ParsedValue(v), null))
                .isInstanceOfSatisfying(ConflictException.class, e -> assertThat(e.reason()).isEqualTo("superseded"));
        assertThatThrownBy(d::suggestions).isInstanceOf(ConflictException.class);
    }

    @Test
    void anEmptySampleSuggestsNothing() {
        assertThat(PreviewSuggester.discriminators(List.of(), Set.of())).isEmpty();
    }
}
