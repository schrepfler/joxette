package com.joxette.reroute;

import com.joxette.db.DuckDbSession;
import com.joxette.db.SchemaManager;
import com.joxette.erasure.ErasureLedger;
import com.joxette.reroute.ChunkDiff.ChunkChanges;
import com.joxette.reroute.ChunkDiff.EntityDelete;
import com.joxette.reroute.ChunkDiff.EntityInsert;
import com.joxette.reroute.ChunkDiff.EntityKey;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.lang.management.ManagementFactory;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Applies one applied chunk's {@code known_entities} deltas (spec 11.9 as amended by the single-process delta, 5.3),
 * after the chunk's apply task committed. A whole-topic job hands in only the changes of types its final rebuild does
 * not cover ({@link ChunkChanges#withoutTypes}); this class applies whatever it is given.
 *
 * <p>Writes run on the shared connection inside {@code synchronized(duckDB)}, as ingest's
 * {@link com.joxette.replay.KnownEntitiesRepository#upsertBatch} does, so they interleave with ingest upserts. They are
 * set-based, per type, in batches of {@value #BATCH} ids, each batch under its own monitor hold (review S8): ids that got
 * rows go through one multi-row {@code INSERT … ON CONFLICT DO UPDATE}, ids that only lost rows through one
 * {@code UPDATE … FROM (VALUES …)}. The effect on each id commutes with ingest's increments:
 * {@code message_count = message_count + delta}, {@code first_seen = least(…)}, {@code last_seen = greatest(…)},
 * {@code source_topics} extended with the topic, and {@code last_message_type} taken from the newest inserted row only
 * when that row is newer than {@code last_seen}. Bounds are only widened, never shrunk; a whole-topic job settles them
 * with the per-type rebuild at its end. A failed batch is rolled back and makes the result stale; the next batch goes on.
 *
 * <p>Ids whose count reaches 0 or below are checked in batches: one {@code SELECT DISTINCT entity_id … IN (…)} on
 * {@code lake.main.entity_<type>} (every bucket), on the reroute connection synchronized on itself. Those with rows left
 * are set to 1 and the result is approximate; the others are deleted. Both follow-ups are conditional on
 * {@code message_count <= 0}, so an ingest increment landing in between is kept (a delete it prevents also makes the
 * result approximate). A failed rows check leaves that batch's ids (up to {@value #BATCH}) at or below 0 and makes the
 * result stale.
 *
 * <p><b>Erasures.</b> The deltas run after the chunk's apply released its locks, so a GDPR delete can finish between
 * the apply's commit and an id's upsert, which would register the erased id again. At the end, in one
 * {@code synchronized(duckDB)} block, the ids the deltas inserted or updated are looked up in the erasure ledger and the
 * registry rows of any hit are deleted. An erasure writes its ledger row on the shared connection before its locks and
 * its lake delete, so one that finished before this check is seen here; one that starts after it deletes the registry
 * row itself. No time filter is needed: the apply never inserts rows for an id erased before it, so a hit is an erasure
 * made after the apply.
 */
@Component
public class KnownEntityDeltas {

    private static final Logger log = LoggerFactory.getLogger(KnownEntityDeltas.class);

    /**
     * @param approximate the registry may differ from the rows: an id kept at 1 after reaching 0 with rows left, an id
     *                    that lost rows but is still registered (its bounds may be wider than its rows), or an
     *                    overlapping rebuild
     * @param stale       a delta write (or the {@code EXISTS} deciding one) failed: the registry misses this chunk
     */
    public record DeltaResult(boolean approximate, boolean stale) {}

    /** Ids per statement (and per monitor hold). */
    static final int BATCH = 500;

    private static final String UPSERT_HEAD = """
            INSERT INTO known_entities
                (entity_type, entity_id, first_seen, last_seen, message_count, source_topics, last_message_type)
            VALUES\s""";
    private static final String UPSERT_ROW = "(?, ?, ?, ?, ?, CAST([?] AS VARCHAR[]), ?)";
    private static final String UPSERT_TAIL = """

            ON CONFLICT (entity_type, entity_id) DO UPDATE SET
                first_seen        = least(known_entities.first_seen, excluded.first_seen),
                last_seen         = greatest(known_entities.last_seen, excluded.last_seen),
                message_count     = coalesce(known_entities.message_count, 0) + excluded.message_count,
                source_topics     = list_distinct(list_concat(coalesce(known_entities.source_topics, []),
                                                              excluded.source_topics)),
                last_message_type = CASE WHEN excluded.last_seen > known_entities.last_seen
                                         THEN excluded.last_message_type
                                         ELSE known_entities.last_message_type END
            RETURNING entity_id, message_count
            """;

    private static final String ADD_HEAD = """
            UPDATE known_entities SET message_count = coalesce(message_count, 0) + v.d
            FROM (VALUES\s""";
    private static final String ADD_ROW = "(CAST(? AS VARCHAR), CAST(? AS BIGINT))";
    private static final String ADD_TAIL = """
            ) v(id, d)
            WHERE entity_type = ? AND entity_id = v.id
            RETURNING entity_id, message_count
            """;

    /**
     * A rebuild overlaps when it ran at any moment from {@code since} to now: it finished at or after {@code since}, or
     * it is still open. An open row started before this process did is a rebuild that died with an earlier process (a
     * rebuild runs in-process and closes its row in a {@code finally}), so it is ignored.
     */
    private static final String OVERLAPPING_REBUILDS = """
            SELECT count(*) FROM known_entities_rebuilds
            WHERE finished_at >= ? OR (finished_at IS NULL AND started_at >= ?)
            """;

    private final Connection duckDB;
    private final ErasureLedger ledger;
    private final Instant processStart;
    /** Test seam: runs after each batch's delete-at-zero rows check, before its corrections, holding no monitor. */
    private volatile Runnable afterExists = () -> {};
    /** Test seam: runs before the first delta write, holding no monitor (the chunk's locks are already released). */
    private volatile Runnable beforeWrites = () -> {};

    @Autowired
    public KnownEntityDeltas(Connection duckDB, ErasureLedger ledger) {
        this(duckDB, ledger, Instant.ofEpochMilli(ManagementFactory.getRuntimeMXBean().getStartTime()));
    }

    KnownEntityDeltas(Connection duckDB, ErasureLedger ledger, Instant processStart) {
        this.duckDB = duckDB;
        this.ledger = ledger;
        this.processStart = processStart;
    }

    void afterExists(Runnable hook) {
        this.afterExists = hook;
    }

    void beforeWrites(Runnable hook) {
        this.beforeWrites = hook;
    }

    /** Per (type, id): what the chunk did to it. */
    private static final class Change {
        long delta;
        boolean lostRows;
        Instant minRecorded;
        Instant maxRecorded;
        String newestMessageType;

        boolean inserted() {
            return maxRecorded != null;
        }
    }

    /**
     * Applies {@code changes}' deltas to {@code known_entities}. Never throws for a failed write: it logs, marks the
     * result stale and goes on with the next batch.
     *
     * @param topic       the job's topic: added to {@code source_topics} of ids that got rows ({@link ChunkChanges} has
     *                    no topic)
     * @param changes     what the chunk's apply committed ({@code ChunkApply.ApplyOutcome.Applied#changes})
     * @param since       when the chunk's work began (its plan): a rebuild running at any moment from then until these
     *                    deltas end makes the result approximate, since its counts may include or miss the chunk
     * @param rerouteConn the job's own connection ({@code rerouteDuckDbConnection}), for the delete-at-zero
     *                    rows check; synchronized on itself here
     */
    public DeltaResult apply(String topic, ChunkChanges changes, Instant since, Connection rerouteConn) {
        Map<EntityKey, Change> byKey = collect(changes);
        if (byKey.isEmpty()) return new DeltaResult(false, false);

        Flags flags = new Flags();
        beforeWrites.run();
        Map<String, Map<String, Change>> byType = new TreeMap<>();
        byKey.forEach((k, c) -> byType.computeIfAbsent(k.type(), t -> new TreeMap<>()).put(k.entityId(), c));
        Map<String, Set<String>> written = new TreeMap<>();
        for (Map.Entry<String, Map<String, Change>> e : byType.entrySet()) {
            applyType(topic, e.getKey(), e.getValue(), rerouteConn, flags, written);
        }

        try {
            dropErased(written);
        } catch (SQLException | RuntimeException ex) {
            log.warn("known_entities: checking the re-routed ids against the erasure ledger failed: {}", ex.getMessage());
            flags.stale = true;
        }

        try {
            if (overlappingRebuild(since)) flags.approximate = true;
        } catch (SQLException ex) {
            log.warn("known_entities: reading known_entities_rebuilds failed: {}", ex.getMessage());
            flags.approximate = true;
        }
        return new DeltaResult(flags.approximate, flags.stale);
    }

    private static final class Flags {
        boolean approximate;
        boolean stale;
    }

    /** One type's deltas: the writes, then the ids at or below 0. {@code written} gets the ids whose row was written. */
    private void applyType(String topic, String type, Map<String, Change> changes, Connection rerouteConn, Flags flags,
                           Map<String, Set<String>> written) {
        List<String> inserted = new ArrayList<>();
        List<String> deltaOnly = new ArrayList<>();
        changes.forEach((id, c) -> {
            if (c.inserted()) inserted.add(id);
            else if (c.delta != 0) deltaOnly.add(id);
            // not registered by us and nothing inserted: nothing to write
        });
        Map<String, Long> after = new LinkedHashMap<>();
        for (List<String> batch : batches(inserted)) {
            try {
                after.putAll(upsert(topic, type, batch, changes));
            } catch (SQLException ex) {
                log.warn("known_entities deltas: an upsert of {} id(s) of entity type '{}' failed: {}", batch.size(),
                        type, ex.getMessage());
                flags.stale = true;
            }
        }
        for (List<String> batch : batches(deltaOnly)) {
            try {
                after.putAll(add(type, batch, changes));
            } catch (SQLException ex) {
                log.warn("known_entities deltas: an update of {} id(s) of entity type '{}' failed: {}", batch.size(),
                        type, ex.getMessage());
                flags.stale = true;
            }
        }
        if (after.isEmpty()) return;
        written.computeIfAbsent(type, t -> new TreeSet<>()).addAll(after.keySet());

        List<String> atZero = new ArrayList<>();
        after.forEach((id, count) -> {
            if (count <= 0) atZero.add(id);
            else if (changes.get(id).lostRows) flags.approximate = true; // bounds are never shrunk
        });
        for (List<String> batch : batches(atZero)) {
            Set<String> withRows;
            try {
                withRows = idsWithRows(rerouteConn, type, batch);
            } catch (SQLException ex) {
                log.warn("known_entities: checking rows of {} id(s) of entity type '{}' failed: {}", batch.size(), type,
                        ex.getMessage());
                flags.stale = true;
                continue;
            }
            afterExists.run();
            List<String> settle = batch.stream().filter(withRows::contains).toList();
            List<String> delete = batch.stream().filter(id -> !withRows.contains(id)).toList();
            if (!settle.isEmpty()) {
                try {
                    conditional("UPDATE known_entities SET message_count = 1 WHERE entity_type = ? AND entity_id IN ("
                            + placeholders(settle.size()) + ") AND message_count <= 0", type, settle);
                    flags.approximate = true;
                } catch (SQLException ex) {
                    log.warn("known_entities: settling {} id(s) of entity type '{}' at 1 failed: {}", settle.size(),
                            type, ex.getMessage());
                    flags.stale = true;
                }
            }
            if (!delete.isEmpty()) {
                try {
                    int deleted = conditional("DELETE FROM known_entities WHERE entity_type = ? AND entity_id IN ("
                            + placeholders(delete.size()) + ") AND message_count <= 0", type, delete);
                    // an ingest increment landed in between: its rows are counted, ours aren't
                    if (deleted < delete.size()) flags.approximate = true;
                } catch (SQLException ex) {
                    log.warn("known_entities: deleting {} id(s) of entity type '{}' at 0 failed: {}", delete.size(),
                            type, ex.getMessage());
                    flags.stale = true;
                }
            }
        }
    }

    static List<List<String>> batches(List<String> ids) {
        List<List<String>> out = new ArrayList<>();
        for (int i = 0; i < ids.size(); i += BATCH) out.add(ids.subList(i, Math.min(ids.size(), i + BATCH)));
        return out;
    }

    private static String placeholders(int n) {
        return String.join(", ", Collections.nCopies(n, "?"));
    }

    /**
     * Deletes the registry rows of the ids among {@code written} (type → ids the deltas inserted or updated) that the
     * ledger lists as erased; one monitor hold for the lookups and the deletes. See the class comment.
     */
    private void dropErased(Map<String, Set<String>> written) throws SQLException {
        if (ledger == null || written.isEmpty()) return;
        synchronized (duckDB) {
            try {
                int dropped = 0;
                for (Map.Entry<String, Set<String>> e : written.entrySet()) {
                    Set<String> erased = ledger.erasedAmong(duckDB, e.getKey(), e.getValue());
                    if (erased.isEmpty()) continue;
                    try (PreparedStatement ps = duckDB.prepareStatement(
                            "DELETE FROM known_entities WHERE entity_type = ? AND entity_id = ?")) {
                        for (String id : erased) {
                            ps.setString(1, e.getKey());
                            ps.setString(2, id);
                            dropped += ps.executeUpdate();
                        }
                    }
                }
                // never the ids: an erasure must not leave the erased id in the logs
                if (dropped > 0) {
                    log.info("known_entities: {} registry row(s) of ids erased during a re-route chunk removed", dropped);
                }
            } catch (SQLException e) {
                DuckDbSession.rollbackQuietly(duckDB, "known_entities erasure check");
                throw e;
            }
        }
    }

    private static Map<EntityKey, Change> collect(ChunkChanges changes) {
        Map<EntityKey, Change> byKey = new TreeMap<>(
                Comparator.comparing(EntityKey::type).thenComparing(EntityKey::entityId));
        for (EntityDelete d : changes.deletes()) {
            byKey.computeIfAbsent(new EntityKey(d.type(), d.entityId()), k -> new Change()).lostRows = true;
        }
        for (EntityInsert i : changes.inserts()) {
            Change c = byKey.computeIfAbsent(new EntityKey(i.type(), i.entityId()), k -> new Change());
            Instant at = i.recordedAt();
            if (c.minRecorded == null || at.isBefore(c.minRecorded)) c.minRecorded = at;
            if (c.maxRecorded == null || !at.isBefore(c.maxRecorded)) {
                c.maxRecorded = at;
                c.newestMessageType = i.messageType();
            }
        }
        for (Map.Entry<EntityKey, Long> d : changes.deltas().entrySet()) {
            byKey.computeIfAbsent(d.getKey(), k -> new Change()).delta = d.getValue();
        }
        return byKey;
    }

    /** One multi-row upsert of ids that got rows; returns id → count afterwards. */
    private Map<String, Long> upsert(String topic, String type, List<String> ids, Map<String, Change> changes)
            throws SQLException {
        String sql = UPSERT_HEAD + String.join(", ", Collections.nCopies(ids.size(), UPSERT_ROW)) + UPSERT_TAIL;
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement(sql)) {
                int p = 1;
                for (String id : ids) {
                    Change c = changes.get(id);
                    ps.setString(p++, type);
                    ps.setString(p++, id);
                    ps.setObject(p++, utc(c.minRecorded));
                    ps.setObject(p++, utc(c.maxRecorded));
                    ps.setLong(p++, c.delta);
                    ps.setString(p++, topic);
                    ps.setString(p++, c.newestMessageType);
                }
                return counts(ps);
            } catch (SQLException e) {
                DuckDbSession.rollbackQuietly(duckDB, "known_entities delta upsert");
                throw e;
            }
        }
    }

    /** One {@code UPDATE … FROM (VALUES …)} of registered ids that only lost rows; returns id → count afterwards. */
    private Map<String, Long> add(String type, List<String> ids, Map<String, Change> changes) throws SQLException {
        String sql = ADD_HEAD + String.join(", ", Collections.nCopies(ids.size(), ADD_ROW)) + ADD_TAIL;
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement(sql)) {
                int p = 1;
                for (String id : ids) {
                    ps.setString(p++, id);
                    ps.setLong(p++, changes.get(id).delta);
                }
                ps.setString(p, type);
                return counts(ps);
            } catch (SQLException e) {
                DuckDbSession.rollbackQuietly(duckDB, "known_entities delta update");
                throw e;
            }
        }
    }

    private static Map<String, Long> counts(PreparedStatement ps) throws SQLException {
        Map<String, Long> out = new LinkedHashMap<>();
        try (ResultSet rs = ps.executeQuery()) {
            while (rs.next()) out.put(rs.getString(1), rs.getLong(2));
        }
        return out;
    }

    /** The unpruned check: which of {@code ids} have any row, in any bucket. */
    private static Set<String> idsWithRows(Connection rerouteConn, String type, List<String> ids) throws SQLException {
        SchemaManager.validateEntityType(type);
        synchronized (rerouteConn) {
            try (PreparedStatement ps = rerouteConn.prepareStatement("SELECT DISTINCT entity_id FROM lake.main.entity_"
                    + type + " WHERE entity_id IN (" + placeholders(ids.size()) + ")")) {
                int p = 1;
                for (String id : ids) ps.setString(p++, id);
                Set<String> out = new HashSet<>();
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) out.add(rs.getString(1));
                }
                return out;
            } catch (SQLException e) {
                DuckDbSession.rollbackQuietly(rerouteConn, "known_entities rows check");
                throw e;
            }
        }
    }

    /** A follow-up conditional on {@code message_count <= 0}; returns the rows it changed. */
    private int conditional(String sql, String type, List<String> ids) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement(sql)) {
                int p = 1;
                ps.setString(p++, type);
                for (String id : ids) ps.setString(p++, id);
                return ps.executeUpdate();
            } catch (SQLException e) {
                DuckDbSession.rollbackQuietly(duckDB, "known_entities count correction");
                throw e;
            }
        }
    }

    private boolean overlappingRebuild(Instant since) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement(OVERLAPPING_REBUILDS)) {
                ps.setObject(1, utc(since));
                ps.setObject(2, utc(processStart));
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next() && rs.getLong(1) > 0;
                }
            } catch (SQLException e) {
                DuckDbSession.rollbackQuietly(duckDB, "known_entities_rebuilds read");
                throw e;
            }
        }
    }

    private static OffsetDateTime utc(Instant i) {
        return OffsetDateTime.ofInstant(i, ZoneOffset.UTC);
    }
}
