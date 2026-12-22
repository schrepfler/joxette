package com.joxette.sol;

import com.joxette.replay.EntityRecord;
import com.sol.engine.SolEngine;
import com.sol.engine.SolResult;
import com.sol.model.Event;
import com.sol.parser.SolParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Each recipe of the SOL query panel's dropdown does what its description says. */
class DropdownRecipesTest {

    /** The file the dropdown reads, from the module's directory. */
    private static final Path RECIPES = Path.of("../ui/src/components/sol-recipes.json");

    private static final Map<String, Consumer<String>> CHECKS = new LinkedHashMap<>();

    static {
        CHECKS.put("Define a funnel", q -> {
            assertTrue(run(q, "event_a", "z", "event_b").matched());
            assertFalse(run(q, "event_b", "event_a").matched());
        });
        CHECKS.put("Funnel with time constraint", q -> {
            assertEquals(List.of("event_a", "event_b"), names(runAt(q, List.of("event_a", "event_b"), 0, 4)));
            assertEquals(List.of(), names(runAt(q, List.of("event_a", "event_b"), 0, 6)));
        });
        CHECKS.put("Filter to matched sequences", q -> {
            assertEquals(List.of("a", "event_name"), names(run(q, "a", "event_name")));
            assertEquals(List.of(), names(run(q, "a", "b")));
        });
        CHECKS.put("Compute duration between events", q ->
                assertEquals(Duration.ofSeconds(3),
                        runAtSeconds(q, List.of("event_a", "z", "event_b"), 0, 1, 3).sequence().dim("time_between")));
        CHECKS.put("Find when something didn’t happen", q -> {
            assertEquals(List.of(), names(run(q, "start", "unwanted_event", "end")));
            assertEquals(List.of("start", "z", "end"), names(run(q, "start", "z", "end")));
        });
        CHECKS.put("Explore before or after a specific event", q ->
                assertEquals(List.of("a", "event_name"), names(run(q, "a", "event_name", "b"))));
        CHECKS.put("Split sequences on time gap between events", q -> {
            assertPiecesStartAt(List.of(0, 2), q, 0, 1, 41, 42);             // one gap of 40 minutes
            assertPiecesStartAt(List.of(0, 2, 4), q, 0, 1, 41, 42, 82, 83);  // two
            assertPiecesStartAt(List.of(0), q, 0, 1, 2, 3);                  // none
        });
        CHECKS.put("Remove consecutive repeated events", q ->
                assertEquals(List.of("a", "event_name", "b"), names(run(q, "a", "event_name", "event_name", "b"))));
        CHECKS.put("Count occurrences of an event", q -> {
            assertEquals(3L, run(q, "event_name", "a", "event_name", "event_name").sequence().dim("count"));
            assertEquals(1L, run(q, "a", "event_name", "b").sequence().dim("count"));
            assertEquals(0L, run(q, "a", "b").sequence().dim("count"));
        });
        CHECKS.put("Compute attribution", q -> {
            SolResult r = run(q, "event_a", "x", "event_b", "y", "outcome_event");
            assertTrue(r.matched());
            assertEquals(List.of("event_b"), r.tagEvents("LastTouch").stream().map(Event::name).toList());
        });
    }

    private static void assertPiecesStartAt(List<Integer> starts, String query, long... minutes) {
        List<String> names = Collections.nCopies(minutes.length, "a");
        SolResult r = runAt(query, names, minutes);
        assertEquals(starts, r.pieces().stream().map(SolResult.Piece::from).toList(), r.pieces()::toString);
    }

    static Stream<String> checked() {
        return CHECKS.keySet().stream();
    }

    @ParameterizedTest
    @MethodSource("checked")
    void doesWhatItsDescriptionSays(String label) {
        String query = queries().get(label);
        assertNotNull(query, "no recipe " + label);
        CHECKS.get(label).accept(query);
    }

    @Test
    void everyRecipeHasACheck() {
        assertEquals(CHECKS.keySet(), queries().keySet());
    }

    private static Map<String, String> queries() {
        Map<String, String> queries = new LinkedHashMap<>();
        try {
            for (JsonNode recipe : new JsonMapper().readTree(Files.readString(RECIPES))) {
                queries.put(recipe.get("label").asString(), recipe.get("sol").asString());
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return queries;
    }

    private static SolResult run(String query, String... names) {
        return runAtSeconds(query, List.of(names), LongStream.range(0, names.length).toArray());
    }

    private static SolResult runAt(String query, List<String> names, long... minutes) {
        return runAtSeconds(query, names, Arrays.stream(minutes).map(m -> m * 60).toArray());
    }

    private static SolResult runAtSeconds(String query, List<String> names, long... seconds) {
        List<EntityRecord> records = new ArrayList<>();
        for (int i = 0; i < names.size(); i++) {
            Instant at = Instant.ofEpochSecond(seconds[i]);
            records.add(new EntityRecord("e1", names.get(i), "t", 0, i, at, at, null, "{}", List.of()));
        }
        return SolEngine.execute(SolParser.parse(query), EntityRecordAdapter.toSequence("e1", records));
    }

    private static List<String> names(SolResult r) {
        return r.sequence().events().stream().map(Event::name).toList();
    }
}
