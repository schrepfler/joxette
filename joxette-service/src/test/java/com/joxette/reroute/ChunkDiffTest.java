package com.joxette.reroute;

import com.joxette.reroute.ChunkDiff.ChunkChanges;
import com.joxette.reroute.ChunkDiff.MetadataRule;
import com.joxette.reroute.ChunkDiff.Skips;
import com.joxette.reroute.DesiredRows.Desired;
import com.joxette.reroute.DesiredRows.DesiredEntityRow;
import com.joxette.reroute.DesiredRows.DesiredGeneralRow;
import com.joxette.reroute.StoredRows.StoredEntityRow;
import com.joxette.reroute.StoredRows.StoredGeneralRow;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/** S \ D, D \ S, S ∩ D and the general rows' metadata rule (spec 11.5 step 4, 11.6, 11.8), pure Java. */
class ChunkDiffTest {

    static final Instant T0 = Instant.parse("2026-11-01T00:00:00Z");
    static final Instant REC = T0.plusSeconds(60);
    static final Instant REC2 = T0.plusSeconds(90);

    /** The pinned plan's metadata, and the same value as DuckLake hands it back (member order, 5.0, null members). */
    static final String MD = "{\"stamp\":\"s1\",\"entities\":{\"order\":\"o1\"},\"matched\":{\"order\":7},\"fields\":{\"amount\":5}}";
    static final String MD_STORED = "{\"entities\":{\"order\":\"o1\"},\"fields\":{\"amount\":5.0,\"status\":null},"
            + "\"matched\":{\"order\":7},\"skipped\":null,\"stamp\":\"s1\"}";
    static final String MD_OLD = "{\"stamp\":\"s0\",\"entities\":{\"order\":\"o1\"}}";

    static final MetadataRule WRITTEN = new MetadataRule(true, true, true, Set.of("order"));

    static Position at(long offset) {
        return new Position(0, offset, T0.plusMillis(offset));
    }

    static DesiredEntityRow d(long offset, String id, int bucket, String messageType) {
        return new DesiredEntityRow("order", at(offset), id, bucket, messageType, MD, REC);
    }

    static StoredEntityRow s(String id, int bucket, Instant recordedAt, String messageType, String md) {
        return new StoredEntityRow(id, bucket, recordedAt, messageType, md);
    }

    static Skips skips() {
        return new Skips(Map.of(), Map.of(), Map.of(), WRITTEN);
    }

    /** One case: what is stored, what is desired, what the apply learned in its transaction, and the expected changes. */
    record Case(String name, List<DesiredEntityRow> desired, List<DesiredGeneralRow> desiredGeneral,
                Map<Position, List<StoredEntityRow>> storedOrder, Map<Position, List<StoredGeneralRow>> storedGeneral,
                Set<Position> sources, Set<Position> kept, Skips skips,
                List<String> deletes, List<String> inserts, List<String> updates, List<String> generalUpdates,
                Map<String, Long> deltas, String counts) {

        @Override
        public String toString() {
            return name;
        }
    }

    static Arguments c(Case c) {
        return Arguments.of(c);
    }

    static Stream<Arguments> cases() {
        StoredGeneralRow generalNow = new StoredGeneralRow("Created", MD_STORED, "s1", REC);
        DesiredGeneralRow generalWanted = new DesiredGeneralRow(at(1), "Created", MD, "s1");
        return Stream.of(
                c(new Case("identical gives an empty diff",
                        List.of(d(1, "o1", 3, "Created")), List.of(generalWanted),
                        Map.of(at(1), List.of(s("o1", 3, REC, "Created", MD_STORED))),
                        Map.of(at(1), List.of(generalNow)), Set.of(at(1)), Set.of(), skips(),
                        List.of(), List.of(), List.of(), List.of(), Map.of(),
                        "del=0 ins=0 upd=0 ids=0 gen=0 types=0 nulled=0 erased=0 expired=0 truncated=0")),
                c(new Case("id changed: one delete and one insert",
                        List.of(d(1, "o2", 5, "Created")), List.of(generalWanted),
                        Map.of(at(1), List.of(s("o1", 3, REC, "Created", MD_STORED))),
                        Map.of(at(1), List.of(generalNow)), Set.of(at(1)), Set.of(), skips(),
                        List.of("order@1 o1/3 " + REC), List.of("order@1 o2/5 Created md " + REC), List.of(), List.of(),
                        Map.of("order:o1", -1L, "order:o2", 1L),
                        "del=1 ins=1 upd=0 ids=1 gen=0 types=0 nulled=0 erased=0 expired=0 truncated=0")),
                c(new Case("message type changed: updates in place",
                        List.of(d(1, "o1", 3, "Paid")), List.of(new DesiredGeneralRow(at(1), "Paid", MD, "s1")),
                        Map.of(at(1), List.of(s("o1", 3, REC, "Created", MD_STORED))),
                        Map.of(at(1), List.of(generalNow)), Set.of(at(1)), Set.of(), skips(),
                        List.of(), List.of(), List.of("order@1 o1/3 Paid md"), List.of("@1 Paid md s1"), Map.of(),
                        "del=0 ins=0 upd=1 ids=0 gen=1 types=2 nulled=0 erased=0 expired=0 truncated=0")),
                c(new Case("duplicate copies that match are all kept",
                        List.of(d(1, "o1", 3, "Created")), List.of(generalWanted),
                        Map.of(at(1), List.of(s("o1", 3, REC, "Created", MD_STORED), s("o1", 3, REC2, "Created", MD),
                                s("o9", 1, REC, "Created", MD))),
                        Map.of(at(1), List.of(generalNow, new StoredGeneralRow("Created", MD, "s1", REC2))),
                        Set.of(at(1)), Set.of(), skips(),
                        List.of("order@1 o9/1 " + REC), List.of(), List.of(), List.of(), Map.of("order:o9", -1L),
                        "del=1 ins=0 upd=0 ids=0 gen=0 types=0 nulled=0 erased=0 expired=0 truncated=0")),
                c(new Case("erased id is skipped and its general row gets NULL metadata",
                        List.of(d(1, "o2", 5, "Created")), List.of(generalWanted),
                        Map.of(at(1), List.of(s("o1", 3, REC, "Created", MD_STORED))),
                        Map.of(at(1), List.of(generalNow)), Set.of(at(1)), Set.of(),
                        new Skips(Map.of("order", Set.of("o2")), Map.of(), Map.of(), WRITTEN),
                        List.of("order@1 o1/3 " + REC), List.of(), List.of(), List.of("@1 Created null null"),
                        Map.of("order:o1", -1L),
                        "del=1 ins=0 upd=0 ids=0 gen=1 types=0 nulled=1 erased=1 expired=0 truncated=0")),
                c(new Case("expired row is skipped",
                        List.of(d(1, "o2", 5, "Created")), List.of(generalWanted),
                        Map.of(at(1), List.of(s("o1", 3, REC, "Created", MD_STORED))),
                        Map.of(at(1), List.of(generalNow)), Set.of(at(1)), Set.of(),
                        new Skips(Map.of(), Map.of("order", REC.plusMillis(1)), Map.of(), WRITTEN),
                        List.of("order@1 o1/3 " + REC), List.of(), List.of(), List.of("@1 Created null null"),
                        Map.of("order:o1", -1L),
                        "del=1 ins=0 upd=0 ids=0 gen=1 types=0 nulled=1 erased=0 expired=1 truncated=0")),
                c(new Case("truncated row is skipped",
                        List.of(d(1, "o1", 3, "Created")), List.of(generalWanted),
                        Map.of(), Map.of(at(1), List.of(generalNow)), Set.of(at(1)), Set.of(),
                        new Skips(Map.of(), Map.of(), Map.of("order", REC.plusSeconds(1)), WRITTEN),
                        List.of(), List.of(), List.of(), List.of("@1 Created null null"), Map.of(),
                        "del=0 ins=0 upd=0 ids=0 gen=1 types=0 nulled=1 erased=0 expired=0 truncated=1")),
                c(new Case("rows without a source and kept positions are never touched",
                        List.of(), List.of(),
                        Map.of(at(2), List.of(s("o2", 1, REC, null, null)), at(9), List.of(s("o9", 1, REC, null, null))),
                        Map.of(), Set.of(at(2)), Set.of(at(2)), skips(),
                        List.of(), List.of(), List.of(), List.of(), Map.of(),
                        "del=0 ins=0 upd=0 ids=0 gen=0 types=0 nulled=0 erased=0 expired=0 truncated=0")),
                c(new Case("no written stamp: metadata stays NULL everywhere",
                        List.of(d(1, "o2", 5, "Created")), List.of(generalWanted),
                        Map.of(at(1), List.of(s("o1", 3, REC, "Created", null))),
                        Map.of(at(1), List.of(new StoredGeneralRow("Created", null, null, REC))), Set.of(at(1)), Set.of(),
                        new Skips(Map.of(), Map.of(), Map.of(), new MetadataRule(false, true, true, Set.of("order"))),
                        List.of("order@1 o1/3 " + REC), List.of("order@1 o2/5 Created null " + REC), List.of(), List.of(),
                        Map.of("order:o1", -1L, "order:o2", 1L),
                        "del=1 ins=1 upd=0 ids=1 gen=0 types=0 nulled=0 erased=0 expired=0 truncated=0")),
                c(new Case("stale general metadata is replaced, old stamp included",
                        List.of(d(1, "o1", 3, "Created")), List.of(generalWanted),
                        Map.of(at(1), List.of(s("o1", 3, REC, "Created", MD_OLD))),
                        Map.of(at(1), List.of(new StoredGeneralRow("Created", MD_OLD, "s0", REC))), Set.of(at(1)), Set.of(),
                        skips(),
                        List.of(), List.of(), List.of("order@1 o1/3 Created md"), List.of("@1 Created md s1"), Map.of(),
                        "del=0 ins=0 upd=1 ids=0 gen=1 types=0 nulled=0 erased=0 expired=0 truncated=0")));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("cases")
    void diff(Case c) {
        Desired desired = new Desired(c.desired(), c.desiredGeneral(), c.kept(), c.kept().size(), 0,
                new LinkedHashSet<>(c.sources()));
        StoredRows stored = new StoredRows(false, Set.of("order"), Set.of(),
                Map.of("order", c.storedOrder()), c.storedGeneral());

        ChunkChanges changes = ChunkDiff.of(desired, stored, c.skips());

        assertThat(changes.deletes()).extracting(x -> x.type() + "@" + x.pos().offset() + " " + x.entityId() + "/"
                + x.bucket() + " " + x.recordedAt()).containsExactlyInAnyOrderElementsOf(c.deletes());
        assertThat(changes.inserts()).extracting(x -> x.type() + "@" + x.pos().offset() + " " + x.entityId() + "/"
                + x.bucket() + " " + x.messageType() + " " + md(x.metadataJson()) + " " + x.recordedAt())
                .containsExactlyElementsOf(c.inserts());
        assertThat(changes.updates()).extracting(x -> x.type() + "@" + x.pos().offset() + " " + x.entityId() + "/"
                + x.bucket() + " " + x.messageType() + " " + md(x.metadataJson()))
                .containsExactlyInAnyOrderElementsOf(c.updates());
        assertThat(changes.generalUpdates()).extracting(x -> "@" + x.pos().offset() + " " + x.messageType() + " "
                + md(x.metadataJson()) + " " + x.ixStamp()).containsExactlyInAnyOrderElementsOf(c.generalUpdates());
        Map<String, Long> deltas = new TreeMap<>();
        changes.deltas().forEach((k, v) -> deltas.put(k.type() + ":" + k.entityId(), v));
        assertThat(deltas).isEqualTo(new TreeMap<>(c.deltas()));
        ChunkDiff.Counts n = changes.counts();
        assertThat("del=" + n.entityRowsDeleted() + " ins=" + n.entityRowsInserted() + " upd=" + n.entityRowsUpdated()
                + " ids=" + n.idsChanged() + " gen=" + n.generalRowsUpdated() + " types=" + n.messageTypesChanged()
                + " nulled=" + n.metadataNulled() + " erased=" + n.skippedErased() + " expired=" + n.skippedExpired()
                + " truncated=" + n.skippedTruncated()).isEqualTo(c.counts());
        assertThat(changes.isEmpty()).isEqualTo(c.deletes().isEmpty() && c.inserts().isEmpty()
                && c.updates().isEmpty() && c.generalUpdates().isEmpty());
    }

    static String md(String json) {
        if (json == null) return "null";
        assertThat(json).isEqualTo(MD);   // the pinned plan's text, bound as the writers bind it
        return "md";
    }

    @org.junit.jupiter.api.Test
    void insertsAreSortedForTheLake() {
        List<DesiredEntityRow> rows = new ArrayList<>();
        rows.add(new DesiredEntityRow("order", at(3), "b", 2, null, null, REC));
        rows.add(new DesiredEntityRow("order", at(1), "a", 2, null, null, REC));
        rows.add(new DesiredEntityRow("order", at(2), "z", 1, null, null, REC));
        rows.add(new DesiredEntityRow("order", at(4), "a", 2, null, null, REC2));
        Set<Position> sources = new LinkedHashSet<>(List.of(at(1), at(2), at(3), at(4)));
        Map<String, Map<Position, List<StoredEntityRow>>> none = new LinkedHashMap<>();
        none.put("order", Map.of());
        ChunkChanges changes = ChunkDiff.of(new Desired(rows, List.of(), Set.of(), 0, 0, sources),
                new StoredRows(true, Set.of("order"), Set.of(), none, Map.of()), skips());

        // (bucket, entity_id, kafka_timestamp, recorded_at)
        assertThat(changes.inserts()).extracting(x -> x.bucket() + x.entityId() + x.pos().offset())
                .containsExactly("1z2", "2a1", "2a4", "2b3");
    }
}
