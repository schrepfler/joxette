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
import java.util.Comparator;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Applies one applied chunk's {@code known_entities} deltas (spec 11.9 as amended by the single-process delta, 5.3),
 * after the chunk's apply task committed.
 *
 * <p>Writes run on the shared connection inside {@code synchronized(duckDB)}, as ingest's
 * {@link com.joxette.replay.KnownEntitiesRepository#upsertBatch} does, so they interleave with ingest upserts. Each
 * (type, id) gets one statement whose effect commutes with ingest's increments: {@code message_count = message_count + ?},
 * {@code first_seen = least(…)}, {@code last_seen = greatest(…)}, {@code source_topics} extended with the topic, and
 * {@code last_message_type} taken from the newest inserted row only when that row is newer than {@code last_seen}. Bounds
 * are only widened, never shrunk; a whole-topic job settles them with the per-type rebuild at its end.
 *
 * <p>An id whose count reaches 0 or below is deleted only when an unpruned {@code EXISTS} on
 * {@code lake.main.entity_<type>} (every bucket), run on the reroute connection synchronized on itself, finds no row.
 * Otherwise its count is set to 1 and the result is approximate. Both follow-ups are conditional on
 * {@code message_count <= 0}, so an ingest increment landing in between is kept (a delete it prevents also makes the
 * result approximate).
 *
 * <p><b>Erasures.</b> The deltas run after the chunk's apply released its locks, so a GDPR delete can finish between
 * the apply's commit and an id's {@code UPSERT}, which would register the erased id again. At the end, in one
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

    private static final String UPSERT = """
            INSERT INTO known_entities
                (entity_type, entity_id, first_seen, last_seen, message_count, source_topics, last_message_type)
            VALUES (?, ?, ?, ?, ?, CAST([?] AS VARCHAR[]), ?)
            ON CONFLICT (entity_type, entity_id) DO UPDATE SET
                first_seen        = least(known_entities.first_seen, excluded.first_seen),
                last_seen         = greatest(known_entities.last_seen, excluded.last_seen),
                message_count     = coalesce(known_entities.message_count, 0) + excluded.message_count,
                source_topics     = list_distinct(list_concat(coalesce(known_entities.source_topics, []),
                                                              excluded.source_topics)),
                last_message_type = CASE WHEN excluded.last_seen > known_entities.last_seen
                                         THEN excluded.last_message_type
                                         ELSE known_entities.last_message_type END
            RETURNING message_count
            """;

    private static final String ADD = """
            UPDATE known_entities SET message_count = coalesce(message_count, 0) + ?
            WHERE entity_type = ? AND entity_id = ?
            RETURNING message_count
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
    /** Test seam: runs after the delete-at-zero {@code EXISTS}, before the correction, holding no monitor. */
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
     * result stale and goes on with the next id.
     *
     * @param topic       the job's topic: added to {@code source_topics} of ids that got rows ({@link ChunkChanges} has
     *                    no topic)
     * @param changes     what the chunk's apply committed ({@code ChunkApply.ApplyOutcome.Applied#changes})
     * @param since       when the chunk's work began (its plan): a rebuild running at any moment from then until these
     *                    deltas end makes the result approximate, since its counts may include or miss the chunk
     * @param rerouteConn the job's own connection ({@code rerouteDuckDbConnection}), for the delete-at-zero
     *                    {@code EXISTS}; synchronized on itself here
     */
    public DeltaResult apply(String topic, ChunkChanges changes, Instant since, Connection rerouteConn) {
        Map<EntityKey, Change> byKey = collect(changes);
        if (byKey.isEmpty()) return new DeltaResult(false, false);

        boolean approximate = false;
        boolean stale = false;
        beforeWrites.run();
        Map<String, Set<String>> written = new TreeMap<>();
        for (Map.Entry<EntityKey, Change> e : byKey.entrySet()) {
            EntityKey key = e.getKey();
            Change c = e.getValue();
            Long after;
            try {
                after = write(topic, key, c);
            } catch (SQLException ex) {
                log.warn("known_entities delta for an id of entity type '{}' failed: {}", key.type(), ex.getMessage());
                stale = true;
                continue;
            }
            if (after == null) continue; // not registered and nothing inserted: nothing to correct
            written.computeIfAbsent(key.type(), t -> new TreeSet<>()).add(key.entityId());
            if (after <= 0) {
                Boolean hasRows;
                try {
                    hasRows = hasRows(rerouteConn, key);
                } catch (SQLException ex) {
                    log.warn("known_entities: checking rows of an id of entity type '{}' failed: {}", key.type(),
                            ex.getMessage());
                    stale = true;
                    continue;
                }
                afterExists.run();
                try {
                    if (hasRows) {
                        settleAtOne(key);
                        approximate = true;
                    } else if (!deleteAtZero(key)) {
                        approximate = true; // an ingest increment landed in between: its rows are counted, ours aren't
                    }
                } catch (SQLException ex) {
                    log.warn("known_entities: correcting the count of an id of entity type '{}' failed: {}",
                            key.type(), ex.getMessage());
                    stale = true;
                }
            } else if (c.lostRows) {
                approximate = true; // bounds are never shrunk
            }
        }

        try {
            dropErased(written);
        } catch (SQLException | RuntimeException ex) {
            log.warn("known_entities: checking the re-routed ids against the erasure ledger failed: {}", ex.getMessage());
            stale = true;
        }

        try {
            if (overlappingRebuild(since)) approximate = true;
        } catch (SQLException ex) {
            log.warn("known_entities: reading known_entities_rebuilds failed: {}", ex.getMessage());
            approximate = true;
        }
        return new DeltaResult(approximate, stale);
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

    /** The one statement of an id; returns its count afterwards, or {@code null} when no row was written. */
    private Long write(String topic, EntityKey key, Change c) throws SQLException {
        if (!c.inserted() && c.delta == 0) return null;
        synchronized (duckDB) {
            try {
                if (c.inserted()) {
                    try (PreparedStatement ps = duckDB.prepareStatement(UPSERT)) {
                        ps.setString(1, key.type());
                        ps.setString(2, key.entityId());
                        ps.setObject(3, utc(c.minRecorded));
                        ps.setObject(4, utc(c.maxRecorded));
                        ps.setLong(5, c.delta);
                        ps.setString(6, topic);
                        ps.setString(7, c.newestMessageType);
                        return single(ps);
                    }
                }
                try (PreparedStatement ps = duckDB.prepareStatement(ADD)) {
                    ps.setLong(1, c.delta);
                    ps.setString(2, key.type());
                    ps.setString(3, key.entityId());
                    return single(ps);
                }
            } catch (SQLException e) {
                DuckDbSession.rollbackQuietly(duckDB, "known_entities delta");
                throw e;
            }
        }
    }

    private static Long single(PreparedStatement ps) throws SQLException {
        try (ResultSet rs = ps.executeQuery()) {
            return rs.next() ? rs.getLong(1) : null;
        }
    }

    /** The unpruned check: any row of the id, in any bucket. */
    private static boolean hasRows(Connection rerouteConn, EntityKey key) throws SQLException {
        SchemaManager.validateEntityType(key.type());
        synchronized (rerouteConn) {
            try (PreparedStatement ps = rerouteConn.prepareStatement(
                    "SELECT EXISTS (SELECT 1 FROM lake.main.entity_" + key.type() + " WHERE entity_id = ?)")) {
                ps.setString(1, key.entityId());
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next() && rs.getBoolean(1);
                }
            } catch (SQLException e) {
                DuckDbSession.rollbackQuietly(rerouteConn, "known_entities EXISTS");
                throw e;
            }
        }
    }

    private void settleAtOne(EntityKey key) throws SQLException {
        conditional("UPDATE known_entities SET message_count = 1 "
                + "WHERE entity_type = ? AND entity_id = ? AND message_count <= 0", key);
    }

    /** Returns false when the count went above 0 in between (an ingest upsert) and the row stays. */
    private boolean deleteAtZero(EntityKey key) throws SQLException {
        return conditional("DELETE FROM known_entities "
                + "WHERE entity_type = ? AND entity_id = ? AND message_count <= 0", key) == 1;
    }

    private int conditional(String sql, EntityKey key) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement(sql)) {
                ps.setString(1, key.type());
                ps.setString(2, key.entityId());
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
