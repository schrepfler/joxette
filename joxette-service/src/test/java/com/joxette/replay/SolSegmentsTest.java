package com.joxette.replay;

import com.joxette.replay.SolSegments.Segment;
import com.joxette.replay.SolSegments.Timed;
import com.joxette.sol.EntityRecordAdapter;
import com.sol.engine.SolEngine;
import com.sol.engine.SolOperation;
import com.sol.engine.SolResult;
import com.sol.parser.SolParser;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class SolSegmentsTest {

    private static final long[] SECS = {0, 10, 20, 100, 110};
    private static final String[] TYPES = {"home", "search", "x", "checkout", "confirm"};

    private static List<EntityRecord> records() {
        List<EntityRecord> out = new ArrayList<>();
        for (int i = 0; i < TYPES.length; i++) {
            out.add(new EntityRecord("e1", TYPES[i], "t", 0, i,
                    Instant.ofEpochSecond(SECS[i]), Instant.ofEpochSecond(SECS[i]), null, "{}", List.of()));
        }
        return out;
    }

    private static Timed run(String query, double speed) {
        List<EntityRecord> recs = records();
        List<SolOperation> ops = SolParser.parse(query);
        SolResult result = SolEngine.execute(ops, EntityRecordAdapter.toSequence("e1", recs));
        List<SolOperation.PatternElement> pattern = result.matchOperation() < 0 ? List.of()
                : SolSegments.patternOf(ops.get(result.matchOperation()));
        return SolSegments.compute(recs, result, pattern, speed);
    }

    private static List<String> summary(Timed t) {
        return t.segments().stream().map(s -> s.kind() + " " + s.label() + " [" + s.from() + "," + s.to()
                + ") " + s.originalMs() + "/" + s.replayedMs()).toList();
    }

    @Test
    void namedSegmentsWithOriginalAndReplayedTime() {
        Timed t = run("match home >> search >> Wander()* >> checkout\nset Wander.pace = 0s", 1);
        assertThat(summary(t)).containsExactly(
                "tag home [0,1) 0/0",
                "tag search [1,2) 10000/10000",
                "tag Wander [2,3) 10000/0",
                "tag checkout [3,4) 80000/80000",
                "suffix null [4,5) 10000/10000");
        assertThat(t.originalTotalMs()).isEqualTo(110000);
        assertThat(t.replayedTotalMs()).isEqualTo(100000);
        assertThat(t.timestamps()).hasSize(5);
        assertThat(t.segments().get(1).element()).isEqualTo(1);
    }

    @Test
    void unnamedGapSegment() {
        Timed t = run("match home >> * >> checkout", 1);
        Segment gap = t.segments().get(1);
        assertThat(gap.kind()).isEqualTo("gap");
        assertThat(gap.label()).isNull();
        assertThat(gap.element()).isEqualTo(1);
        assertThat(gap.from()).isEqualTo(1);
        assertThat(gap.to()).isEqualTo(3);
    }

    @Test
    void unmatchedHasNoSegmentsButReplayedTotal() {
        Timed t = run("match nothing", 1);
        assertThat(t.segments()).isEmpty();
        assertThat(t.replayedTotalMs()).isEqualTo(110000);
    }

    @Test
    void removedEventWaitSpansTheGap() {
        Timed t = run("match home >> S(search) >> * >> checkout\nreplace S with null", 1);
        Segment checkout = t.segments().stream().filter(s -> "checkout".equals(s.label())).findFirst().orElseThrow();
        // search removed: checkout is measured from home (0s) -> x at 20s, then checkout at 100s
        assertThat(t.timestamps().get(checkout.from())).isEqualTo(Instant.ofEpochSecond(100));
        assertThat(checkout.replayedMs()).isEqualTo(80000);
        assertThat(t.replayedTotalMs()).isEqualTo(110000);
    }

    @Test
    void speedHalvesReplayedTime() {
        assertThat(run("match home", 2).replayedTotalMs()).isEqualTo(55000);
    }

    @Test
    void occurrencesCoverEveryLaterMatch() {
        List<String> names = List.of("x", "a", "b", "x", "a", "b", "x");
        List<EntityRecord> recs = new ArrayList<>();
        for (int i = 0; i < names.size(); i++) {
            recs.add(new EntityRecord("e1", names.get(i), "t", 0, i,
                    Instant.ofEpochSecond(i), Instant.ofEpochSecond(i), null, "{}", List.of()));
        }
        List<SolOperation> ops = SolParser.parse("match split A(a) >> B(b)");
        SolResult result = SolEngine.execute(ops, EntityRecordAdapter.toSequence("e1", recs));

        assertThat(SolSegments.occurrences(result, SolSegments.patternOf(ops.get(result.matchOperation()))))
                .containsExactly(
                        new SolSegments.Occurrence(1, "tag", "A", 0, 4, 5),
                        new SolSegments.Occurrence(1, "tag", "B", 1, 5, 6));
    }
}
