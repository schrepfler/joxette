package com.joxette.sol;

import com.joxette.replay.EntityRecord;
import com.sol.engine.SolEngine;
import com.sol.engine.SolResult;
import com.sol.model.Tag;
import com.sol.parser.SolParser;
import com.sol.model.Event;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The UI draws tag spans over the returned records by index, so the spans must be
 * expressed in the coordinates of {@link SolResultMapper.Mapped#records()}, not of
 * the engine's final sequence (which also holds synthetic events with no record).
 */
class SolResultMapperTest {

    private static List<EntityRecord> records(String... types) {
        List<EntityRecord> out = new ArrayList<>();
        for (int i = 0; i < types.length; i++) {
            out.add(new EntityRecord("e1", types[i], "t", 0, i,
                    Instant.ofEpochSecond(i), Instant.ofEpochSecond(i), null, "{}", List.of()));
        }
        return out;
    }

    private static SolResultMapper.Mapped run(String query, List<EntityRecord> records) {
        SolResult result = SolEngine.execute(SolParser.parse(query),
                EntityRecordAdapter.toSequence("e1", records));
        return SolResultMapper.map(result, records);
    }

    private static List<String> typesIn(SolResultMapper.Mapped mapped, String tag) {
        Tag t = mapped.tags().get(tag);
        return mapped.records().subList(t.from(), t.to()).stream().map(EntityRecord::messageType).toList();
    }

    @Test
    void plainMatch_spansIndexTheRecordsUnchanged() {
        SolResultMapper.Mapped mapped = run("match A(a) >> B(b)", records("x", "a", "b", "y"));

        assertEquals(4, mapped.records().size());
        assertEquals(List.of("a"), typesIn(mapped, "A"));
        assertEquals(List.of("b"), typesIn(mapped, "B"));
    }

    @Test
    void replaceWithSyntheticEvent_laterTagsStillCoverTheirOwnRecords() {
        // b_new is synthetic: it is in the engine's sequence but has no record, so it is
        // dropped from the response — C must still land on "c", not on the event after it.
        SolResultMapper.Mapped mapped = run("match A(a) >> B(b)+ >> C(c)\nreplace B with X(b_new)",
                records("a", "b", "b", "c", "z"));

        assertEquals(List.of("a", "c", "z"),
                mapped.records().stream().map(EntityRecord::messageType).toList());
        assertEquals(List.of("a"), typesIn(mapped, "A"));
        assertEquals(List.of(), typesIn(mapped, "B"), "B now holds only the synthetic event");
        assertEquals(List.of("c"), typesIn(mapped, "C"));
    }

    @Test
    void survivorsPairEachMappedEventWithItsRecordAndSkipSyntheticOnes() {
        List<EntityRecord> recs = records("a", "b", "b", "c");
        SolResult result = SolEngine.execute(SolParser.parse("match A(a) >> B(b)+ >> C(c)\nreplace B with X(b_new)"),
                EntityRecordAdapter.toSequence("e1", recs));

        List<SolResultMapper.Survivor> survivors = SolResultMapper.survivors(result, recs);

        assertEquals(List.of("a", "c"), survivors.stream().map(s -> s.record().messageType()).toList());
        assertEquals(List.of("a", "c"), survivors.stream().map(s -> s.event().name()).toList());
        assertEquals(SolResultMapper.map(result, recs).records(),
                survivors.stream().map(SolResultMapper.Survivor::record).toList());
    }

    @Test
    void filterDroppingTheSequence_leavesNoRecordsAndOnlyEmptySpans() {
        SolResultMapper.Mapped mapped = run("match A(a) >> B(b)\nfilter false", records("a", "b"));

        assertTrue(mapped.records().isEmpty());
        for (Map.Entry<String, Tag> e : mapped.tags().entrySet()) {
            assertEquals(0, e.getValue().length(), e.getKey() + " must be empty");
        }
    }

    @Test
    void duplicateEmitsTheRecordTwice() {
        List<EntityRecord> recs = records("a");
        var mapped = run("match A(a)\nreplace A with A >> A", recs);
        assertEquals(List.of(recs.get(0), recs.get(0)), mapped.records());
    }

    @Test
    void moveEmitsTheRecordAtItsNewPosition() {
        List<EntityRecord> recs = records("a", "b", "c");
        var mapped = run("match A(a) >> B(b) >> C(c)\nreplace C with C >> A\nreplace A with null", recs);
        assertEquals(List.of(recs.get(1), recs.get(2), recs.get(0)), mapped.records());
    }

    @Test
    void syntheticEventsAreNotEmitted() {
        List<EntityRecord> recs = records("a", "b");
        var mapped = run("match A(a) >> B(b)\nreplace A with N(new_event)", recs);
        assertEquals(List.of(recs.get(1)), mapped.records());
    }

    @Test
    void recordIdOfAnEventMatchesItsRecord() {
        EntityRecord r = records("a").get(0);
        Event e = EntityRecordAdapter.toSequence("e1", List.of(r)).events().get(0);
        assertEquals(SolResultMapper.RecordId.of(r), SolResultMapper.RecordId.of(e));
        // Long and Integer dims name the same position.
        Event widened = new Event("a", Instant.EPOCH, Map.of("topic", "t", "partition", 0L, "offset", 0));
        assertEquals(SolResultMapper.RecordId.of(r), SolResultMapper.RecordId.of(widened));
    }

    @ParameterizedTest
    @ValueSource(strings = {"topic", "partition", "offset"})
    void recordIdOfAnEventMissingADimIsNull(String missing) {
        Map<String, Object> dims = new HashMap<>(Map.of("topic", "t", "partition", 0, "offset", 0L));
        dims.remove(missing);
        assertNull(SolResultMapper.RecordId.of(new Event("x", Instant.EPOCH, dims)));
    }
}
