package com.sol.engine;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.List;
import java.util.stream.IntStream;

import static com.sol.SolFixtures.*;
import static org.junit.jupiter.api.Assertions.assertEquals;

/** The queries the stream editor's edits write do what the edit says. */
class SolEditorEditsTest {

    private static SolResult runOn(String query, String events) {
        String[] names = events.split(" ");
        return run(query, events(String.join(" ", IntStream.range(0, names.length).mapToObj(i -> names[i] + "@" + i).toList())));
    }

    /** "Drop this path": the paths through the clicked node go, the others stay. */
    @ParameterizedTest
    @CsvSource({
            // through p, then a with something before b
            "'start >> p >> a >> ()+ >> b', 'p a x b',   true",
            "'start >> p >> a >> ()+ >> b', 'p a b',     false",
            "'start >> p >> a >> ()+ >> b', 'a x b',     false",
            "'start >> p >> a >> ()+ >> b', 'p p a x b', false",
            // nothing before b
            "'start >> a >> b',             'a b',       true",
            "'start >> a >> b',             'a x b',     false",
    })
    void aLeadingMatchDropsOnePath(String path, String events, boolean dropped) {
        SolResult r = runOn("match " + path + "\nfilter not MATCHED\nmatch A(a) >> * >> b\nfilter MATCHED", events);
        assertEquals(dropped, r.removed());
        if (!dropped) assertEquals(List.of(events.split(" ")), names(r));
    }

    @ParameterizedTest
    @CsvSource({
            "'replace A with A >> A',                                'p a x b s', 'p a a x b s'",
            "'replace B with B >> A\nreplace A with null',           'p a x b s', 'p x b a s'",
            "'replace A with A >> B\nreplace B with null',           'p a x b s', 'p a b x s'",
            "'replace B with B >> Gap1\nreplace Gap1 with null',     'p a x y b s', 'p a b x y s'",
            "'replace B with B >> PREFIX\nreplace PREFIX with null', 'p q a x b s', 'a x b p q s'",
            "'replace A with B >> A\nreplace B with null',           'p a x b s', 'p b a x s'",
            "'replace A with SUFFIX >> A\nreplace SUFFIX with null', 'p a x b s', 'p s a x b'",
            "'replace B with B >> Gap1\nreplace Gap1 with null',     'p a b s',   'p a b s'",
            "'replace SUFFIX with SUFFIX >> SUFFIX',                 'p a x b s', 'p a x b s s'",
    })
    void stepsAreCopiedAndMoved(String edit, String events, String expected) {
        assertEquals(List.of(expected.split(" ")), names(runOn("match A(a) >> Gap1()* >> B(b)\n" + edit, events)));
    }
}
