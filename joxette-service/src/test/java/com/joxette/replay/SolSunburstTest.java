package com.joxette.replay;

import com.joxette.replay.SolMatchService.RecordedEvent;
import com.joxette.replay.SolSunburst.Node;
import com.joxette.replay.SolSunburst.Step;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class SolSunburstTest {

    private static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");

    private static SolSegments.Segment seg(String kind, String label, Integer el, int from, int to) {
        return new SolSegments.Segment(kind, label, el, from, to, to - from, T0, T0, 0, 0);
    }

    private static Step step(String name, String kind, String tag, long orig) {
        return new Step(name, kind, "event".equals(kind) ? null : 0, tag, orig, orig);
    }

    private static List<Step> tags(String... names) {
        List<Step> out = new ArrayList<>();
        for (String n : names) {
            boolean gap = n.equals("\u22EF");
            out.add(new Step(n, gap ? "gap" : "tag", gap ? 1 : 0, gap ? null : n, 0, 0L));
        }
        return out;
    }

    private static Node child(Node n, String name) {
        return n.children().stream().filter(c -> c.name().equals(name)).findFirst().orElseThrow();
    }

    @Test
    void prefixAndSuffixEventsAreNodesElementsAreOne() {
        List<String> events = List.of("intro", "home", "a", "b", "search", "tail");
        List<Instant> ts = events.stream().map(e -> T0.plusSeconds(events.indexOf(e))).toList();
        List<Long> offs = List.of(0L, 1000L, 2000L, 3000L, 4000L, 5000L);
        List<SolSegments.Segment> segs = List.of(
                seg("prefix", null, null, 0, 1), seg("tag", "home", 0, 1, 2),
                seg("gap", null, 1, 2, 4), seg("tag", "search", 2, 4, 5), seg("suffix", null, null, 5, 6));
        List<Step> steps = SolSunburst.replayedSteps(events, ts, segs, offs, T0);
        assertThat(steps).extracting(Step::name).containsExactly("intro", "home", "\u22EF", "search", "tail");
        assertThat(steps).extracting(Step::kind).containsExactly("event", "tag", "gap", "tag", "event");
        assertThat(steps.get(2).replayedMs()).isEqualTo(3000L);
        assertThat(steps.get(2).originalMs()).isEqualTo(3000L);
        assertThat(steps.get(1).tag()).isEqualTo("home");
        assertThat(steps.get(2).tag()).isNull();
    }

    @Test
    void sharedPrefixesMergeAndCount() {
        var b = new SolSunburst.Builder();
        List<Integer> p1 = b.addReplayed(tags("home", "\u22EF", "search"), 0, 0);
        List<Integer> p2 = b.addReplayed(tags("home", "search"), 0, 0);
        Node root = b.build().replayed();
        assertThat(root.id()).isZero();
        assertThat(root.count()).isEqualTo(2);
        Node home = child(root, "home");
        assertThat(home.count()).isEqualTo(2);
        assertThat(home.children()).extracting(Node::name).containsExactly("\u22EF", "search");
        assertThat(child(home, "\u22EF").count()).isEqualTo(1);
        assertThat(child(home, "search").count()).isEqualTo(1);
        assertThat(p1).hasSize(3);
        assertThat(p2).hasSize(2);
        assertThat(p1.get(0)).isEqualTo(p2.get(0)).isEqualTo(home.id());
        assertThat(p1).doesNotHaveDuplicates().doesNotContain(0);
        assertThat(p2.get(1)).isNotIn(p1);
    }

    @Test
    void findLooksUpAPathWithoutCountingItAndStopsAtTheFirstUnknownStep() {
        var b = new SolSunburst.Builder();
        List<Integer> added = b.addReplayed(tags("home", "\u22EF", "search"), 0, 0);
        List<Integer> recorded = b.addRecorded(tags("home", "search"), 0);

        assertThat(b.findReplayed(tags("home", "\u22EF", "search"))).isEqualTo(added);
        assertThat(b.findReplayed(tags("home", "search"))).containsExactly(added.getFirst());
        assertThat(b.findReplayed(tags("away"))).isEmpty();
        assertThat(b.findRecorded(tags("home", "search"))).isEqualTo(recorded);
        assertThat(b.build().replayed().count()).isEqualTo(1);
    }

    @Test
    void reachesCountsTagsAtOrAfter() {
        var b = new SolSunburst.Builder();
        b.addReplayed(tags("home", "\u22EF", "search"), 0, 0);
        Node root = b.build().replayed();
        Node home = child(root, "home");
        assertThat(home.reaches()).isEqualTo(Map.of("home", 1, "search", 1));
        assertThat(child(home, "\u22EF").reaches()).isEqualTo(Map.of("search", 1));
        assertThat(root.reaches()).isEqualTo(Map.of("home", 1, "search", 1));
    }

    private static RecordedEvent rec(String name, int i) {
        return new RecordedEvent(name, T0.plusSeconds(i), "t", 0, i);
    }

    @Test
    void recordedRunsFoldIntoTheirElement() {
        List<RecordedEvent> recorded = List.of(rec("home", 0), rec("click", 1), rec("click", 2), rec("search", 3));
        List<SolSegments.Segment> segs = List.of(
                seg("tag", "home", 0, 0, 1), seg("gap", null, 1, 1, 3), seg("tag", "search", 2, 3, 4));
        List<Step> steps = SolSunburst.recordedSteps(recorded, List.of(0, 1, 2, 3), segs);
        assertThat(steps).extracting(Step::name).containsExactly("home", "\u22EF", "search");
        assertThat(steps).extracting(Step::kind).containsExactly("tag", "gap", "tag");
        assertThat(steps.get(1).originalMs()).isEqualTo(2000L);
        assertThat(steps).allSatisfy(s -> assertThat(s.replayedMs()).isNull());

        List<SolSegments.Segment> segs2 = List.of(seg("tag", "home", 0, 0, 1), seg("tag", "search", 1, 1, 2));
        List<Step> removed = SolSunburst.recordedSteps(recorded, List.of(0, 3), segs2);
        assertThat(removed).extracting(Step::name).containsExactly("home", "click", "click", "search");
        assertThat(removed).extracting(Step::kind).containsExactly("tag", "event", "event", "tag");
    }

    @ParameterizedTest
    @ValueSource(ints = {5, 12, 20})
    void depthStopsAt12(int length) {
        var b = new SolSunburst.Builder();
        List<Step> steps = new ArrayList<>();
        for (int i = 0; i < length; i++) steps.add(step("e" + i, "event", null, i));
        assertThat(b.addReplayed(steps, 0, 0)).hasSize(Math.min(length, 12));
    }

    @Test
    void timesSumOverSequences() {
        var b = new SolSunburst.Builder();
        b.addReplayed(List.of(step("home", "tag", "home", 1000)), 0, 0);
        b.addReplayed(List.of(step("home", "tag", "home", 3000)), 0, 0);
        b.addRecorded(List.of(new Step("home", "tag", 0, "home", 1000, null)), 0);
        b.addRecorded(List.of(new Step("home", "tag", 0, "home", 3000, null)), 0);
        var trees = b.build();
        assertThat(child(trees.replayed(), "home").originalMsSum()).isEqualTo(4000);
        assertThat(child(trees.replayed(), "home").replayedMsSum()).isEqualTo(4000);
        assertThat(child(trees.recorded(), "home").originalMsSum()).isEqualTo(4000);
        assertThat(child(trees.recorded(), "home").replayedMsSum()).isNull();
        assertThat(trees.recorded().replayedMsSum()).isNull();
    }

    @Test
    void rootTimesSumTheSequenceTotals() {
        var b = new SolSunburst.Builder();
        // The last steps (1000, 2000) are not the sequences' totals.
        b.addReplayed(List.of(step("home", "tag", "home", 1000)), 5000, 2500);
        b.addReplayed(List.of(step("home", "tag", "home", 2000)), 7000, 3500);
        b.addRecorded(List.of(new Step("home", "tag", 0, "home", 1000, null)), 5000);
        b.addRecorded(List.of(new Step("home", "tag", 0, "home", 2000, null)), 7000);
        var trees = b.build();
        assertThat(trees.replayed().originalMsSum()).isEqualTo(12000);
        assertThat(trees.replayed().replayedMsSum()).isEqualTo(6000);
        assertThat(trees.recorded().originalMsSum()).isEqualTo(12000);
        assertThat(trees.recorded().replayedMsSum()).isNull();
        assertThat(child(trees.replayed(), "home").originalMsSum()).isEqualTo(3000);
    }

    @Test
    void reachesAreSortedByTagName() {
        var b = new SolSunburst.Builder();
        b.addReplayed(tags("zeta", "mid", "alpha", "beta", "omega", "gamma"), 0, 0);
        Node root = b.build().replayed();
        assertThat(root.reaches().keySet()).containsExactly("alpha", "beta", "gamma", "mid", "omega", "zeta");
    }

    private static int size(Node n) {
        int s = 1;
        for (Node c : n.children()) s += size(c);
        return s;
    }

    @Test
    void sliversArePrunedSoTheTreeStaysSmall() {
        var b = new SolSunburst.Builder();
        for (int i = 0; i < 5000; i++) {
            b.addReplayed(List.of(step("home", "tag", "home", 0), step("x" + i, "event", null, 0)), 0, 0);
            b.addRecorded(List.of(step("home", "tag", "home", 0), step("x" + i, "event", null, 0)), 0);
        }
        var trees = b.build();
        // Every kept node has count >= ceil(5000 * 0.5 / 360) = 7 and the counts on one depth sum
        // to at most 5000, so a depth holds at most 714 nodes: the general bound is 1 + 12 * 714.
        // Here every distinct second event (count 1) goes, leaving root + home.
        for (Node root : List.of(trees.replayed(), trees.recorded())) {
            assertThat(size(root)).isEqualTo(2).isLessThanOrEqualTo(1 + 12 * 714);
            assertThat(child(root, "home").count()).isEqualTo(5000);
            assertThat(child(root, "home").children()).isEmpty();
        }
    }

    @Test
    void prunedPathsAreTruncatedToTheLastKeptNode() {
        var b = new SolSunburst.Builder();
        List<Integer> rare = b.addReplayed(tags("home", "rare", "deep"), 0, 0);
        List<Integer> recRare = b.addRecorded(tags("home", "rare"), 0);
        for (int i = 0; i < 720; i++) {
            b.addReplayed(tags("home", "common"), 0, 0);
            b.addRecorded(tags("home", "common"), 0);
        }
        var trees = b.build();
        Node home = child(trees.replayed(), "home");
        assertThat(home.count()).isEqualTo(721);             // parents keep their counts
        assertThat(home.children()).extracting(Node::name).containsExactly("common");
        assertThat(b.keptReplayed(rare)).containsExactly(home.id());
        assertThat(b.keptRecorded(recRare)).containsExactly(child(trees.recorded(), "home").id());
        assertThat(b.keptReplayed(List.of())).isEmpty();
    }

    @Test
    void smallTreesKeepEveryNode() {
        var b = new SolSunburst.Builder();
        List<Integer> p = b.addReplayed(tags("home", "a", "b"), 0, 0);
        b.addReplayed(tags("home", "c"), 0, 0);
        b.build();
        assertThat(b.keptReplayed(p)).isEqualTo(p);
    }
}
