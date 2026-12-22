package com.joxette.sol;

import com.joxette.replay.EntityRecord;
import com.sol.engine.SolEngine;
import com.sol.engine.SolResult;
import com.sol.model.Event;
import com.sol.parser.SolParseException;
import com.sol.parser.SolParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Pins the exact SOL lines the stream editor's text edits write (ui/.../solEdits.ts). */
class EditorTemplatesTest {

    private static final List<String> NAMES =
            List.of("home", "click", "search_page", "idle", "idle", "checkout");

    private static SolResult run(String query) {
        return run(query, "e1", NAMES);
    }

    private static SolResult run(String query, String entityId, List<String> names) {
        List<EntityRecord> records = new ArrayList<>();
        for (int i = 0; i < names.size(); i++) {
            records.add(new EntityRecord(entityId, names.get(i), "t", 0, i,
                    Instant.ofEpochSecond(i), Instant.ofEpochSecond(i), null, "{}", List.of()));
        }
        return SolEngine.execute(SolParser.parseProgram(query).bind(Map.of()),
                EntityRecordAdapter.toSequence(entityId, records));
    }

    private static List<Duration> tagPaces(SolResult r, String tag) {
        return r.tagEvents(tag).stream().map(e -> (Duration) e.dim("pace")).toList();
    }

    static Stream<Arguments> gapPaces() {
        String m = "match home >> Gap1()* >> checkout\n";
        return Stream.of(
                Arguments.of(m + "set Gap1.pace = 0s", 0L),
                Arguments.of(m + "set Gap1.pace = least(Gap1.dt, 0.5s)", 500L),
                Arguments.of(m + "set Gap1.pace = Gap1.dt / 4", 250L),
                // "Use a parameter": as the first line, or after the last param line
                Arguments.of("param cap = 0.5s\n" + m + "set Gap1.pace = least(Gap1.dt, $cap)", 500L),
                Arguments.of("param n = 1 // one\nparam cap = 0.5s\n" + m + "set Gap1.pace = least(Gap1.dt, $cap)", 500L),
                Arguments.of("param wait = 90s\n\n// top\n" + m + "set Gap1.pace = $wait", 90_000L),
                Arguments.of("param wait = 2s\n" + m + "set after(home).pace = $wait", 2000L));
    }

    /** The timing lines take a duration as it was typed, spaces removed (TimingPanel). */
    @ParameterizedTest
    @CsvSource({"4.1min, 246000", "8.7min, 522000", "2.3h, 8280000", "1.5s, 1500", "2s, 2000", "500ms, 500", "0.5d, 43200000", "1w, 604800000"})
    void durationsAsTyped(String typed, long ms) {
        String m = "match home >> Gap1()* >> checkout\n";
        for (String query : List.of(
                m + "set Gap1.pace = " + typed,
                "param wait = " + typed + "\n" + m + "set Gap1.pace = $wait",
                m + "set Gap1.pace = least(" + typed + ", " + typed + ")",
                "param cap = " + typed + "\n" + m + "set Gap1.pace = least($cap, $cap)")) {
            List<Duration> paces = tagPaces(run(query), "Gap1");
            assertEquals(4, paces.size(), query);
            // the parser cuts to whole ms, so 4.1min may be read 1 ms short
            paces.forEach(p -> assertTrue(Math.abs(p.toMillis() - ms) <= 1, query + ": " + p));
        }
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

    /** An event's name, how the editor writes it in a pattern ({@code patternEvent}) and the tag it gives it. */
    static Stream<Arguments> eventNames() {
        return Stream.of(
                Arguments.of("home", "home", "Home"),
                Arguments.of("dims", "dims", "Dims"),
                Arguments.of("Started", "Started", "Started2"),
                Arguments.of("orders.events", "'orders.events'", "Orders_events"),
                Arguments.of("O'Brien", "'O''Brien'", "O_Brien"),
                Arguments.of("''", "''''''", "Event"),
                Arguments.of("a b", "'a b'", "A_b"),
                Arguments.of("2fa.login", "'2fa.login'", "Event_2fa_login"),
                Arguments.of("1.5", "'1.5'", "Event_1_5"),
                Arguments.of("\u0437\u0430\u043a\u0430\u0437", "'\u0437\u0430\u043a\u0430\u0437'", "Event"),
                Arguments.of("*", "'*'", "Event"),
                Arguments.of("", "''", "Event"),
                Arguments.of("@x", "'@x'", "X"),
                Arguments.of("start", "'start'", "Start"),
                Arguments.of("end", "'end'", "End"),
                Arguments.of("split", "'split'", "Split"),
                Arguments.of("if", "'if'", "If2"),
                Arguments.of("Match", "'Match'", "Match2"),
                Arguments.of("FILTER", "'FILTER'", "FILTER2"),
                Arguments.of("true", "'true'", "True2"),
                Arguments.of("null", "'null'", "Null2"),
                Arguments.of("a)b", "'a)b'", "A_b"),
                Arguments.of("a;b", "'a;b'", "A_b"),
                Arguments.of("a >> b", "'a >> b'", "A_b"),
                Arguments.of("a -- b // c", "'a -- b // c'", "A_b_c"),
                Arguments.of("a\\", "'a\\'", "A"),
                Arguments.of("a\nfilter MATCHED", "'a\nfilter MATCHED'", "A_filter_MATCHED"));
    }

    @ParameterizedTest(name = "{1}")
    @MethodSource("eventNames")
    void writtenEventNamesMatchTheirEvent(String name, String written, String tag) {
        String quoted = "'" + name.replace("'", "''") + "'";
        List<String> with = List.of("x", name, "y");
        List<String> without = List.of("x", "z", "y");
        for (String query : List.of(
                // Add to pattern here: into a gap, before the first and after the last element
                "match x >> * >> " + written + " >> * >> y\nfilter MATCHED",
                "match " + written + " >> * >> y\nfilter MATCHED",
                "match x >> * >> " + written + "\nfilter MATCHED",
                // Keep only this path, and a new stream's text
                "match start >> x >> " + written + " >> y\nfilter MATCHED",
                "match start >> x >> " + written + " >> * >> y >> end\nfilter MATCHED",
                // Only sessions with
                "match *\nfilter " + quoted + " in SEQ.name")) {
            assertEquals(3, run(query, "e1", with).sequence().events().size(), query);
            assertEquals(0, run(query, "e1", without).sequence().events().size(), query);
        }
        // naming the element, its timing and removing its events
        String named = "match " + tag + "(" + written + ") >> *\n";
        SolResult paced = run(named + "set " + tag + ".pace = least(" + tag + ".dt, 0.5s)", "e1", with);
        assertEquals(List.of(Duration.ofMillis(500)), tagPaces(paced, tag));
        SolResult after = run(named + "set after(" + tag + ").pace = 2s", "e1", with);
        assertEquals(Duration.ofSeconds(2), after.sequence().events().getLast().dim("pace"));
        SolResult removed = run(named + "replace " + tag + " with null", "e1", with);
        assertEquals(List.of("x", "y"), removed.sequence().events().stream().map(Event::name).toList());
        // the recipes: Remove repeats, and a saved one naming the event in a text
        SolResult collapsed = run("collapse " + written, "e1", List.of("x", name, name, "y"));
        assertEquals(List.of("x", name, "y"), collapsed.sequence().events().stream().map(Event::name).toList());
    }

    /** Why the editor quotes these: bare, the query fails or doesn't ask for that event. */
    @ParameterizedTest
    @ValueSource(strings = {"orders.events", "a b", "a-b", "*", "", "end", "if", "IF", "match", "Match", "FILTER", "O'Brien"})
    void bareFormsOfQuotedNamesDoNotMatchOnlyTheirEvent(String name) {
        String query = "match x >> " + name + " >> y\nfilter MATCHED";
        try {
            boolean event = !run(query, "e1", List.of("x", name, "y")).sequence().events().isEmpty();
            boolean other = !run(query, "e1", List.of("x", "z", "y")).sequence().events().isEmpty();
            assertFalse(event && !other, query);
        } catch (SolParseException expected) {
            // not a query at all
        }
    }

    /** Tags the editor never gives: the parser reads the word as a keyword or a literal. */
    @ParameterizedTest
    @ValueSource(strings = {"Match", "If", "True", "Null"})
    void keywordTagsCannotBeUsed(String tag) {
        assertThrows(SolParseException.class, () -> run("match x >> " + tag + "(y)\nset " + tag + ".pace = least(" + tag + ".dt, 1s)"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"o'1", "a\\b", "urn:order:1", "a b", "'", "\u0437\u0430\u043a\u0430\u0437 // 1"})
    void excludingAnEntityWorksForEveryId(String id) {
        String query = "match *\nfilter SEQ.entity_id != '" + id.replace("'", "''") + "'";
        assertEquals(0, run(query, id, NAMES).sequence().events().size());
        assertEquals(NAMES.size(), run(query, "other", NAMES).sequence().events().size());
    }

    @Test
    void renamedTagsWorkInListsAndNestedFields() {
        SolResult r = run("match Step('home' | 'x.A') >> *\nfilter Step[0].name in ('home', Step[-1].address.city)");
        assertEquals(NAMES.size(), r.sequence().events().size());
    }

    /** Two checkouts around a view, with what the field hints would list. */
    private static SolResult runOnPayloads(String query) {
        List<String> names = List.of("checkout", "view", "checkout");
        List<String> values = List.of(
                """
                {"plan":"free","note":"x","amount":1,"small":0.5,"neg":3,"big":1,"paid":false,"day":"2026-11-30",
                 "address":{"city":"Split"},"items":[{"sku":"s0"}],"area":"x","site":"x","town":"x"}""",
                "{\"page\":\"home\"}",
                """
                {"plan":"pro","note":"O'Brien","amount":12.0,"small":0.0000015,"neg":-5,"big":9007199254740993,"paid":true,
                 "day":"2026-12-01","address":{"city":"Zagreb"},"items":[{"sku":"s1"}],
                 "area":"Novi Zagreb","site":"shop.eu","town":"Загреб"}""");
        List<Map<String, Object>> index = List.of(Map.of("ix_tier", 1L), Map.of(), Map.of("ix_tier", 3L));
        List<EntityRecord> records = new ArrayList<>();
        for (int i = 0; i < names.size(); i++) {
            String value = Base64.getUrlEncoder().encodeToString(values.get(i).getBytes(StandardCharsets.UTF_8));
            records.add(new EntityRecord("e1", names.get(i), "t", 0, i,
                    Instant.ofEpochSecond(i), Instant.ofEpochSecond(i), "k" + i, value, List.of()));
        }
        return SolEngine.execute(SolParser.parseProgram(query).bind(Map.of()),
                EntityRecordAdapter.toSequence("e1", records, index));
    }

    /** What picking a field and a value writes (ui/.../sol-hints.ts), true for the last checkout only. */
    @ParameterizedTest
    @ValueSource(strings = {
            "A[0].plan = 'pro'",                    // a text
            "A[0].note = 'O''Brien'",               // with a quote
            "A[0].plan != 'free'",
            "A[0].plan in ('other', 'pro')",
            "A[0].amount = 12",                     // JSON's 12.0
            "A[0].amount in (12, 13)",
            "A[0].small = 0.0000015",               // never with an exponent
            "A[0].neg = -5",
            "A[0].neg in (-5)",
            "A[0].big = 9007199254740993",          // sent as a text, written as a number
            "A[0].paid = true",
            "A[0].day = '2026-12-01'",
            "A[0].address.city = 'Zagreb'",         // a nested field
            "A[0].items[0].sku = 's1'",             // the first element of a list
            "A[0].ix_tier = 3",                     // an index field
            "A[0].area = 'Novi Zagreb'",            // a space, a dot, other letters
            "A[0].site = 'shop.eu'",
            "A[0].town = 'Загреб'",
            // built-in fields; those all events share go with the offset
            "A[0].offset = 2",
            "A[0].key = 'k2'",
            "A[0].dt = 1s",
            "A[0].ts > PREFIX[0].ts",
            "A[0].recorded_at > PREFIX[0].recorded_at",
            "A[0].offset = 2 and A[0].name = 'checkout'",
            "A[0].offset = 2 and A[0].message_type = 'checkout'",
            "A[0].offset = 2 and A[0].topic = 't'",
            "A[0].offset = 2 and A[0].partition = 0",
            "A[0].offset = 2 and A[0].entity_id = 'e1'",
    })
    void suggestedComparisonsMatchTheEventWithThatValue(String condition) {
        String last = "match A(checkout) >> end";
        String first = "match start >> A(checkout)";
        for (String query : List.of("%s if " + condition + "\nfilter MATCHED", "%s\nfilter " + condition)) {
            assertEquals(3, runOnPayloads(query.formatted(last)).sequence().events().size(), query);
            assertEquals(0, runOnPayloads(query.formatted(first)).sequence().events().size(), query);
        }
    }

    /** `pace` has a value once the query sets it. */
    @ParameterizedTest
    @CsvSource({"2s, true", "3s, false"})
    void suggestedPace(String pace, boolean kept) {
        SolResult r = runOnPayloads("match A(checkout)\nset A.pace = 2s\nfilter A[0].pace = " + pace);
        assertEquals(kept ? 3 : 0, r.sequence().events().size());
    }

    @ParameterizedTest
    @CsvSource(quoteCharacter = '"', value = {"PREFIX[0].plan = 'free', true", "PREFIX[-1].plan = 'pro', false", "SUFFIX[-1].plan = 'pro', true", "SUFFIX[0].plan = 'free', false"})
    void suggestedFormsAroundTheMatch(String condition, boolean kept) {
        SolResult r = runOnPayloads("match V(view)\nfilter " + condition);
        assertEquals(kept ? 3 : 0, r.sequence().events().size());
    }

    /** Why the editor offers no fields after `MATCHED.`. */
    @ParameterizedTest
    @ValueSource(strings = {"MATCHED.plan = 'pro'", "MATCHED[0].plan = 'pro'", "MATCHED[-1].plan = 'pro'"})
    void matchedHasNoFields(String condition) {
        assertThrows(SolParseException.class, () -> runOnPayloads("match V(view)\nfilter " + condition));
    }

    /** An element that can match several events: its first and its last one, and what takes its whole list. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '"', value = {
            "A[0].plan = 'free'        | true",
            "A[-1].plan = 'pro'        | true",
            "A[-1].plan = 'free'       | false",
            "max(A.amount) = 12        | true",
            "sum(A.amount) = 13        | true",
            "max(abs(A.neg)) = 5       | true",
            "'pro' in A.plan           | true",
            "'pro' in (A.plan)         | true",
            "'pro' in SEQ.plan         | true",
            "'nope' in A.plan          | false",
            // the note: a list equals no value
            "A.plan = 'pro'            | false",
            "A.amount = 12             | false"})
    void suggestedFormsOverSeveralEvents(String condition, boolean kept) {
        // `replace` drops the view between the two, so that one element takes both
        SolResult r = runOnPayloads("match V(view)\nreplace V with null\nmatch A(checkout)+\nfilter " + condition);
        assertEquals(kept ? 2 : 0, r.sequence().events().size());
    }

    /**
     * Which functions keep `A.amount` a list when the editor completes it: `list` answer for a list only, `both` give a
     * list for a list and a value for a value, `one` answer for a value only (LIST_FUNCTIONS and ELEMENTWISE_FUNCTIONS).
     */
    @ParameterizedTest
    @CsvSource({
            "sum(%s), list", "min(%s), list", "max(%s), list", "avg(%s), list", "any(%s), list", "all(%s), list",
            "unique(%s), list", "length(%s), list",
            "abs(%s), both", "is_nan(%s), both", "is_inf(%s), both", "'least(%s, 5)', both", "'greatest(%s, 5)', both",
            "coalesce(%s), both",
            "lower(%s), one", "upper(%s), one", "strlen(%s), one"})
    void functionsThatTakeAList(String call, String takes) {
        String field = takes.equals("one") ? "plan" : "amount";
        SolResult r = runOnPayloads("match A(checkout) >> *\nset many = " + call.formatted("A." + field)
                + "\nset one = " + call.formatted("A[0]." + field));
        Object many = r.sequence().dim("many");
        Object one = r.sequence().dim("one");
        switch (takes) {
            case "list" -> {
                assertNotNull(many);
                assertNull(one);
            }
            case "both" -> {
                assertInstanceOf(List.class, many);
                assertNotNull(one);
                assertFalse(one instanceof List, String.valueOf(one));
            }
            default -> {
                assertNull(many);
                assertNotNull(one);
            }
        }
    }

    /** The lines Start at, Stop after and the other recipes append (ui/.../solRecipes.ts), and the events left. */
    static Stream<Arguments> recipeLines() {
        String repeated = "match home >> * >> Idle(idle)+ >> checkout\n";
        String optional = "match home >> * >> B(nope)? >> checkout\n";
        String unmatched = "match home >> * >> B(nope)\n";
        String twice = "match A2(idle) >> A(idle)\n";
        return Stream.of(
                Arguments.of("match A(home) >> * >> B(search_page)\nreplace before(B) with null",
                        List.of("search_page", "idle", "idle", "checkout")),
                Arguments.of("match A(home) >> * >> B(search_page)\nreplace after(B) with null",
                        List.of("home", "click", "search_page")),
                // a repeated step keeps its whole run
                Arguments.of(repeated + "replace before(Idle) with null", List.of("idle", "idle", "checkout")),
                Arguments.of(repeated + "replace after(Idle) with null", NAMES.subList(0, 5)),
                // an entity that doesn't match has no such step and stays whole
                Arguments.of(unmatched + "replace before(B) with null", NAMES),
                Arguments.of(unmatched + "replace after(B) with null", NAMES),
                // keep-where and duration drop an entity whose optional step took nothing
                Arguments.of(optional + "filter B[0].plan = 'pro'", List.of()),
                Arguments.of(optional + "filter duration(home, B) > 0s", List.of()),
                Arguments.of(optional + "filter duration(home, B) < 1h", List.of()),
                // two steps of one event, each under its own name
                Arguments.of(twice + "filter duration(A2, A) > 0s", NAMES),
                Arguments.of(twice + "filter duration(A2, A) > 5s", List.of()),
                // naming a bare step renames what other lines call it
                Arguments.of("match home >> * >> Checkout(checkout)\nfilter duration(home, Checkout) < 1h\n"
                        + "set Checkout.pace = 0s\nreplace after(Checkout) with null", NAMES),
                Arguments.of("match home >> *\nreplace PREFIX with null", NAMES),
                // an event blank in a text
                Arguments.of("match *\nfilter 'click' in SEQ.name", NAMES),
                Arguments.of("match *\ncollapse idle\nfilter 'idle' in SEQ.name",
                        List.of("home", "click", "search_page", "idle", "checkout")));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("recipeLines")
    void recipeLinesLeave(String query, List<String> left) {
        assertEquals(left, run(query).sequence().events().stream().map(Event::name).toList());
    }

    /** The comparisons of the Keep only and slow-or-fast recipes, over steps that are there. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '"', value = {
            "filter B[0].plan = 'pro'      | true",
            "filter B[0].plan = 'free'     | false",
            "filter B[0].amount > 11       | true",
            "filter B[0].amount >= 12      | true",
            "filter B[0].amount < 12       | false",
            "filter B[0].amount <= 12      | true",
            "filter B[0].neg < -4          | true",
            "filter B[0].plan > 'free'     | true",
            "filter duration(A, B) > 500ms | true",
            "filter duration(A, B) > 5s    | false"})
    void recipeFiltersKeepOrDrop(String line, boolean kept) {
        SolResult r = runOnPayloads("match A(view) >> B(checkout)\n" + line);
        assertEquals(kept ? 3 : 0, r.sequence().events().size());
    }

    /** Further queries the UI tests expect (ui/.../solRecipes.test.ts), over the events each is about. */
    static Stream<Arguments> expectedQueries() {
        List<String> acb = List.of("a", "c", "b");
        String copy = "match a >> * >> B(b)\nreplace a with ";
        return Stream.of(
                // naming a bare step renames the `@` copies of it
                Arguments.of(copy + "X(@B)\nreplace before(B) with null", acb, List.of("b")),
                Arguments.of(copy + "X(@B[-1])\nreplace before(B) with null", acb, List.of("b")),
                Arguments.of(copy + "X(@B[0:]) >> Y('@b')\nreplace after(B) with null", acb, List.of("b", "@b", "c", "b")),
                Arguments.of("match a >> * >> B(b)\nfilter duration(a, B) < 1h\nreplace after(B) with null", acb, acb),
                Arguments.of("match x(a) >> * >> X(x)\nfilter duration(x, X) > 1s", List.of("a", "c", "x"),
                        List.of("a", "c", "x")),
                // an event blank inside a pattern and inside a condition
                Arguments.of("match *\nmatch start >> x >> *", List.of("x", "y"), List.of("x", "y")),
                Arguments.of("match *\nmatch A('a b' | other) >> *", List.of("a b", "y"), List.of("a b", "y")),
                Arguments.of("match *\nmatch * if 'x' in SEQ.name", List.of("x", "y"), List.of("x", "y")),
                Arguments.of("match A(a)\nset A.pace = 2s\nset after(A).pace = 2s", acb, acb),
                Arguments.of("match a >> * >> Orders_events('orders.events')\nreplace after(Orders_events) with null",
                        List.of("a", "orders.events", "z"), List.of("a", "orders.events")),
                // naming a bare step leaves the other lines' own words
                Arguments.of("match Null2('null') >> * >> b\nreplace b with null\nreplace Null2 with null",
                        List.of("null", "c", "b"), List.of("c")),
                Arguments.of("match True2('true') >> * >> b\nfilter coalesce(b[0].x, true)\nreplace True2 with null",
                        List.of("true", "c", "b"), List.of("c", "b")),
                Arguments.of("match False2('false') >> * >> b\nfilter coalesce(b[0].x, false)\nset False2.pace = 0s",
                        List.of("false", "c", "b"), List.of()),
                Arguments.of("match Not('not') >> * >> b\nfilter (not b[0].x)\nset Not.pace = 0s",
                        List.of("not", "c", "b"), List.of()),
                // without a constructor name, `(@b)` is an event called `@b`
                Arguments.of("match a >> B(b)\nreplace a with (@b)", List.of("a", "b"), List.of("@b", "b")),
                Arguments.of("match a >> B(b)\nreplace a with a >> (@b)", List.of("a", "b"), List.of("a", "@b", "b")),
                // the name the editor suggests for a group without one
                Arguments.of("match a >> A(b | c)\nreplace after(A) with null", List.of("a", "c", "z"), List.of("a", "c")),
                Arguments.of("match a >> A(b | c)+\nreplace after(A) with null", List.of("a", "c", "b", "z"),
                        List.of("a", "c", "b")));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("expectedQueries")
    void expectedQueriesLeave(String query, List<String> names, List<String> left) {
        assertEquals(left, run(query, "e1", names).sequence().events().stream().map(Event::name).toList());
    }

    /**
     * Naming a bare step called like a word of SOL (ui/.../solEdits.test.ts writes the same): the line reads the tag, and
     * still does the same with the step's new name.
     */
    @ParameterizedTest(name = "{0} {2}")
    @MethodSource("wordSteps")
    void namingAStepCalledLikeAWordKeepsWhatItsLineDoes(String word, String tag, String form) {
        String bare = "match '" + word + "' >> * >> b";
        List<String> names = List.of(word, "c", "b", "d");
        List<String> before = outcome(bare + "\n" + form.replace("T", word), names);
        // a constructor's own name stays
        String renamed = form.replace("T(@T)", word + "(@T)").replace("T", tag);
        assertEquals(before, outcome("match " + tag + "('" + word + "') >> * >> b\n" + renamed, names));
        assertNotEquals(outcome(bare, names), before);
    }

    static Stream<Arguments> wordSteps() {
        List<String> forms = List.of("set T.pace = 1s", "set T[0].pace = 1s", "set after(T).pace = 1s", "replace T with null",
                "replace after(T) with null", "replace b with T", "replace b with b >> T", "replace b with X(@T)",
                "replace b with T(@T)", "replace b with b dims b.k = 1, T.k = 2", "set b.pace = T[0].dt");
        return Stream.of("null Null2", "true True2", "false False2", "not Not", "with With", "start Start", "end End",
                        "by By", "as As", "where Where", "then Then", "else Else", "split Split", "and And", "or Or",
                        "in In", "between Between", "if If2")
                .map(pair -> pair.split(" "))
                .flatMap(p -> forms.stream()
                        // `with null` is a removal; the parser refuses `(` after it, and a literal or `not` before `[`
                        .filter(f -> !(p[0].equals("null") && f.startsWith("replace b with T")))
                        .filter(f -> !(List.of("null", "true", "false", "not").contains(p[0]) && f.endsWith("T[0].dt")))
                        .map(f -> Arguments.of(p[0], p[1], f)));
    }

    /** Each event's name, pace and {@code k}. */
    private static List<String> outcome(String query, List<String> names) {
        return run(query, "e1", names).sequence().events().stream()
                .map(e -> e.name() + " " + e.dim("pace") + " " + e.dim("k")).toList();
    }

    /** Where the editor disables "Remove repeats of x" (ui/.../solRecipes.ts): the line would do nothing. */
    @ParameterizedTest
    @ValueSource(strings = {
            "match split x", "match split A(x)", "match split A(x | y)", "match split x\nfilter MATCHED",
            "match split x\nmatch y", "match split x\nmatch split y", "match split y\nmatch split x",
            "match split x\nreplace PREFIX with null", "match split 'x'", "match split A(x|end)"})
    void collapseDoesNothingAfterASplitAtEveryOne(String query) {
        assertEquals(eventNames(query), eventNames(query + "\ncollapse x"));
    }

    /** Where it stays enabled. */
    @ParameterizedTest
    @ValueSource(strings = {
            "match x", "match split x\ncombine n = 1", "match split y", "match split x >> y", "match split x+",
            "match split A(x){2}", "match split A(^x)", "match split x if PREFIX[0].a = 1"})
    void collapseRemovesRepeatsElsewhere(String query) {
        assertTrue(eventNames(query + "\ncollapse x").size() < eventNames(query).size());
    }

    private static List<String> eventNames(String query) {
        SolResult r = run(query, "e1", List.of("x", "x", "y", "x", "x", "z", "x"));
        return r.sequence().events().stream().map(Event::name).toList();
    }

    /** The repeats example of docs/sol-specification.md, as written there. */
    @Test
    void specificationRepeatsExample() {
        SolResult r = run("collapse event", "e1", List.of("event", "event", "a", "event"));
        assertEquals(List.of("event", "a", "event"), r.sequence().events().stream().map(Event::name).toList());
    }

    /** The time-gap examples of docs/sol-specification.md, as written there, with the minutes of their gap. */
    @ParameterizedTest
    @CsvSource(delimiter = ';', value = {
            "'match split E()\n  if SUFFIX[0].dt > 1h'; 60",
            "'match split E()\n  if SUFFIX[0].dt > 30min'; 30"})
    void specificationTimeGapExample(String query, long gap) {
        // \n stays two characters in a @CsvSource value
        List<Long> minutes = List.of(0L, 1L, 2 + gap, 3 + gap, 3 + 2 * gap); // a gap above, one not above
        List<EntityRecord> records = new ArrayList<>();
        for (int i = 0; i < minutes.size(); i++) {
            Instant at = Instant.ofEpochSecond(minutes.get(i) * 60);
            records.add(new EntityRecord("e1", "a", "t", 0, i, at, at, null, "{}", List.of()));
        }
        SolResult r = SolEngine.execute(SolParser.parse(query.replace("\\n", "\n")),
                EntityRecordAdapter.toSequence("e1", records));
        assertEquals(List.of(0, 2), r.pieces().stream().map(SolResult.Piece::from).toList());
    }

    /** The counting examples of docs/sol-specification.md, as written there, over three, one and no events. */
    @ParameterizedTest
    @CsvSource({"event, count_event", "checkout, checkout_count"})
    void specificationCountingExample(String event, String dim) {
        String query = "match split E(" + event + ")\ncombine " + dim + " = if('" + event + "' in SEQ.name, SEQ.split_count, 0)";
        assertEquals(3L, run(query, "e1", List.of(event, "a", event, event)).sequence().dim(dim));
        assertEquals(1L, run(query, "e1", List.of("a", event, "b")).sequence().dim(dim));
        assertEquals(0L, run(query, "e1", List.of("a", "b")).sequence().dim(dim));
    }
}
