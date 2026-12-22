package com.sol.engine;

import com.sol.model.Event;
import com.sol.model.Sequence;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static com.sol.SolFixtures.run;
import static org.junit.jupiter.api.Assertions.assertEquals;

class SolReachTest {

    /** Event names separated by spaces, one second apart; empty for no events. */
    private static Sequence seq(String names) {
        List<Event> out = new ArrayList<>();
        for (String name : names.split(" ")) {
            if (!name.isEmpty()) out.add(new Event(name, Instant.ofEpochSecond(out.size())));
        }
        return new Sequence("s", out);
    }

    @ParameterizedTest(name = "{0} over [{1}]")
    @CsvSource(delimiter = '|', textBlock = """
            match a >> b >> c              | x y     | 0 | false
            match a >> b >> c              | a x     | 1 | false
            match a >> b >> c              | a b x   | 2 | false
            match a >> b >> c              | a b c   | 3 | true
            match a >> b >> c              | a x a b | 2 | false
            match a >> * >> b              | a x y   | 2 | false
            match a >> * >> b              | a x b   | 3 | true
            match a >> b                   | ''      | 0 | false
            match A(a) >> B(b) if false    | a b     | 2 | false
            match split a >> b             | a x a   | 1 | false
            match split a >> b             | a b a   | 2 | true
            match start >> a >> b          | x a b   | 0 | false
            match a >> b >> end            | a b x   | 2 | false
            """)
    void reachIsTheDeepestSatisfiedElement(String query, String events, int reached, boolean matched) {
        SolResult r = run(query, seq(events));
        assertEquals(reached, r.reachedElements());
        assertEquals(matched, r.matched());
    }

    @Test
    void reachAfterASplitIsTheDeepestPiece() {
        assertEquals(1, run("match split a\nmatch b >> c", seq("a x a b")).reachedElements());
    }

    @Test
    void reachIsZeroWithoutAMatch() {
        assertEquals(0, run("filter SEQ.x = 1", seq("a b")).reachedElements());
    }

    @Test
    void eachMatchOperationResetsTheReach() {
        assertEquals(0, run("match a >> b\nmatch z", seq("a b")).reachedElements());
    }

    @Test
    void reachIsZeroWhenNoSequenceIsLeft() {
        assertEquals(0, run("filter false\nmatch a", seq("a")).reachedElements());
    }
}
