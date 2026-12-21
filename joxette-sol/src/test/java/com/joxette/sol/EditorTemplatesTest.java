package com.joxette.sol;

import com.joxette.replay.EntityRecord;
import com.sol.engine.SolEngine;
import com.sol.engine.SolResult;
import com.sol.model.Event;
import com.sol.parser.SolParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Pins the exact SOL lines the stream editor's text edits write (ui/.../solEdits.ts). */
class EditorTemplatesTest {

    private static final List<String> NAMES =
            List.of("home", "click", "search_page", "idle", "idle", "checkout");

    private static SolResult run(String query) {
        List<EntityRecord> records = new ArrayList<>();
        for (int i = 0; i < NAMES.size(); i++) {
            records.add(new EntityRecord("e1", NAMES.get(i), "t", 0, i,
                    Instant.ofEpochSecond(i), Instant.ofEpochSecond(i), null, "{}", List.of()));
        }
        return SolEngine.execute(SolParser.parseProgram(query).bind(Map.of()),
                EntityRecordAdapter.toSequence("e1", records));
    }

    private static List<Duration> tagPaces(SolResult r, String tag) {
        return r.tagEvents(tag).stream().map(e -> (Duration) e.dim("pace")).toList();
    }

    static Stream<Arguments> gapPaces() {
        String m = "match home >> Gap1()* >> checkout\n";
        return Stream.of(
                Arguments.of(m + "set Gap1.pace = 0s", 0L),
                Arguments.of(m + "set Gap1.pace = least(Gap1.dt, 0.5s)", 500L),
                Arguments.of(m + "set Gap1.pace = Gap1.dt / 4", 250L));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("gapPaces")
    void gapPace(String query, long expectedMs) {
        SolResult r = run(query);
        List<Duration> paces = tagPaces(r, "Gap1");
        assertEquals(4, paces.size());
        paces.forEach(p -> assertEquals(Duration.ofMillis(expectedMs), p));
    }

    @Test
    void afterTagPace() {
        SolResult r = run("match home >> Gap1()* >> checkout\nset after(Gap1).pace = 2s");
        Event checkout = r.sequence().events().getLast();
        assertEquals("checkout", checkout.name());
        assertEquals(Duration.ofSeconds(2), checkout.dim("pace"));
    }

    @Test
    void replaceNamedEventWithNull() {
        SolResult r = run("match Search_page(search_page) >> *\nreplace Search_page with null");
        assertFalse(r.sequence().events().stream().anyMatch(e -> e.name().equals("search_page")));
    }

    @Test
    void replacePrefixWithNull() {
        SolResult r = run("match home >> *\nreplace PREFIX with null");
        assertEquals(NAMES.size(), r.sequence().events().size());
    }

    /** The timing lines the editor writes for the implicit PREFIX / SUFFIX elements (TimingPanel). */
    static Stream<Arguments> implicitPaces() {
        return Stream.of(
                // empty prefix / suffix: a no-op, never an error
                Arguments.of("match home >> *\nset PREFIX.pace = least(PREFIX.dt, 2s)", "PREFIX", List.of()),
                Arguments.of("match home >> Gap1()* >> checkout\nset SUFFIX.pace = 0s", "SUFFIX", List.of()),
                // non-empty: the pace lands on every PREFIX / SUFFIX event
                Arguments.of("match idle >> *\nset PREFIX.pace = least(PREFIX.dt, 2s)", "PREFIX",
                        List.of(Duration.ZERO, Duration.ofSeconds(1), Duration.ofSeconds(1))),
                Arguments.of("match home >> Gap1()* >> search_page\nset SUFFIX.pace = 0s", "SUFFIX",
                        List.of(Duration.ZERO, Duration.ZERO, Duration.ZERO)));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("implicitPaces")
    void implicitElementPace(String query, String tag, List<Duration> expected) {
        SolResult r = run(query);
        assertEquals(NAMES.size(), r.sequence().events().size());
        assertEquals(expected, tagPaces(r, tag));
    }

    static Stream<Arguments> filters() {
        return Stream.of(
                Arguments.of("match *\nfilter 'checkout' in SEQ.name", true),
                Arguments.of("match *\nfilter 'nope' in SEQ.name", false),
                Arguments.of("match *\nfilter SEQ.entity_id != 'e1'", false),
                Arguments.of("match *\nfilter SEQ.entity_id != 'e2'", true),
                Arguments.of("match home >> *\nfilter MATCHED", true));
    }

    @ParameterizedTest(name = "{0} -> kept={1}")
    @MethodSource("filters")
    void filterKeepsOrDrops(String query, boolean kept) {
        SolResult r = run(query);
        assertEquals(kept, !r.sequence().events().isEmpty());
        if (kept) assertTrue(r.sequence().events().size() == NAMES.size());
    }
}
