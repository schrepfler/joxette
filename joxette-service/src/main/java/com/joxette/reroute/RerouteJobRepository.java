package com.joxette.reroute;

import com.joxette.reroute.RerouteJob.RerouteError;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.DependsOn;
import org.springframework.stereotype.Repository;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.TreeSet;

/**
 * Persistence of {@code reroute_jobs}, a plain config table of the process's database. Every statement runs on the
 * shared connection inside {@code synchronized (duckDB)}.
 */
@Repository
@DependsOn("dbSchemaManager")
public class RerouteJobRepository {

    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final String TERMINAL = "('CANCELLED','SUCCEEDED','FAILED','SUPERSEDED')";
    private static final String COLS = "id, topic, from_ts, to_ts, whole_topic, scope, source_types, status, node, created_at, "
            + "started_at, finished_at, pinned, progress, counts, known_entities_approximate, known_entities_stale, "
            + "confirm_pre_ledger_erasures, cancel_requested, error";

    private final Connection duckDB;

    @Autowired
    public RerouteJobRepository(Connection duckDB) {
        this.duckDB = duckDB;
    }

    public void insert(RerouteJob j) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("INSERT INTO reroute_jobs (" + COLS
                    + ") VALUES (?, ?, ?, ?, ?, ?::JSON, ?::JSON, ?, ?, ?, ?, ?, ?::JSON, ?::JSON, ?::JSON, ?, ?, ?, ?, ?::JSON)")) {
                bind(ps, j, false);
                ps.executeUpdate();
            }
        }
    }

    /** Rewrites every column but {@code id} and {@code cancel_requested} (only {@link #requestCancel} sets it, never cleared). */
    public void update(RerouteJob j) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("UPDATE reroute_jobs SET topic = ?, from_ts = ?, to_ts = ?, "
                    + "whole_topic = ?, scope = ?::JSON, source_types = ?::JSON, status = ?, node = ?, created_at = ?, "
                    + "started_at = ?, finished_at = ?, pinned = ?::JSON, progress = ?::JSON, counts = ?::JSON, "
                    + "known_entities_approximate = ?, known_entities_stale = ?, confirm_pre_ledger_erasures = ?, "
                    + "error = ?::JSON WHERE id = ?")) {
                bind(ps, j, true);
                ps.executeUpdate();
            }
        }
    }

    /**
     * As {@link #update}, but only while the stored row is not terminal: the runner's writes never overwrite a job the
     * service cancelled meanwhile. A non-terminal write also keeps a stored {@code CANCELLING} (the service's cancel of
     * a running job), so the runner's progress writes don't flip it back; a job stopped while cancelling
     * ({@code INTERRUPTED} written over {@code CANCELLING}) becomes {@code CANCELLED}.
     *
     * @return whether the row was written
     */
    public boolean updateIfActive(RerouteJob j) throws SQLException {
        String status = j.status().terminal() ? "?"
                : "CASE WHEN status = 'CANCELLING' THEN " + (j.status() == RerouteStatus.INTERRUPTED ? "'CANCELLED'"
                : "status") + " ELSE ? END";
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("UPDATE reroute_jobs SET topic = ?, from_ts = ?, to_ts = ?, "
                    + "whole_topic = ?, scope = ?::JSON, source_types = ?::JSON, status = " + status + ", node = ?, created_at = ?, "
                    + "started_at = ?, finished_at = ?, pinned = ?::JSON, progress = ?::JSON, counts = ?::JSON, "
                    + "known_entities_approximate = ?, known_entities_stale = ?, confirm_pre_ledger_erasures = ?, "
                    + "error = ?::JSON WHERE id = ? AND status NOT IN " + TERMINAL)) {
                bind(ps, j, true);
                return ps.executeUpdate() == 1;
            }
        }
    }

    /** Ids of {@code PENDING} jobs, oldest first. */
    public List<String> pendingIds() throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement(
                    "SELECT id FROM reroute_jobs WHERE status = 'PENDING' ORDER BY created_at, id");
                 ResultSet rs = ps.executeQuery()) {
                List<String> out = new ArrayList<>();
                while (rs.next()) out.add(rs.getString(1));
                return out;
            }
        }
    }

    public Optional<RerouteJob> find(String id) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("SELECT " + COLS + " FROM reroute_jobs WHERE id = ?")) {
                ps.setString(1, id);
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next() ? Optional.of(read(rs)) : Optional.empty();
                }
            }
        }
    }

    /** Newest first. */
    public List<RerouteJob> list(String topicOrNull, int limit) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("SELECT " + COLS + " FROM reroute_jobs"
                    + (topicOrNull == null ? "" : " WHERE topic = ?") + " ORDER BY created_at DESC, id LIMIT ?")) {
                int p = 1;
                if (topicOrNull != null) ps.setString(p++, topicOrNull);
                ps.setInt(p, limit);
                return readAll(ps);
            }
        }
    }

    /** The topic's non-terminal job ({@code INTERRUPTED} counts: it can be resumed). */
    public Optional<RerouteJob> activeFor(String topic) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("SELECT " + COLS + " FROM reroute_jobs WHERE topic = ? "
                    + "AND status NOT IN " + TERMINAL + " ORDER BY created_at DESC LIMIT 1")) {
                ps.setString(1, topic);
                List<RerouteJob> r = readAll(ps);
                return r.isEmpty() ? Optional.empty() : Optional.of(r.get(0));
            }
        }
    }

    /**
     * Changes {@code status} (and {@code finished_at} when {@code finishedAt} is non-null) only while the row is still
     * in one of {@code from}; a concurrent claim by the runner therefore wins and nothing else is touched.
     *
     * @return whether a row changed
     */
    public boolean transition(String id, java.util.Set<RerouteStatus> from, RerouteStatus to, Instant finishedAt)
            throws SQLException {
        return transition(id, from, to, finishedAt, null);
    }

    /** As above, also setting {@code error} when it is non-null. */
    public boolean transition(String id, java.util.Set<RerouteStatus> from, RerouteStatus to, Instant finishedAt,
                              RerouteError error) throws SQLException {
        String in = from.stream().map(x -> "'" + x.name() + "'").collect(java.util.stream.Collectors.joining(",", "(", ")"));
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("UPDATE reroute_jobs SET status = ?, finished_at = coalesce(?, finished_at), "
                    + "error = coalesce(?::JSON, error) WHERE id = ? AND status IN " + in)) {
                ps.setString(1, to.name());
                ps.setObject(2, odt(finishedAt));
                ps.setString(3, json(error));
                ps.setString(4, id);
                return ps.executeUpdate() == 1;
            }
        }
    }

    public void requestCancel(String id) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("UPDATE reroute_jobs SET cancel_requested = TRUE WHERE id = ?")) {
                ps.setString(1, id);
                ps.executeUpdate();
            }
        }
    }

    private static final String CHUNKS_APPLIED =
            "coalesce(TRY_CAST(json_extract_string(progress, '$.chunksDone') AS BIGINT), 0) > 0";

    /**
     * Startup: a job left running by a previous process is {@code INTERRUPTED}; one that was {@code CANCELLING} is
     * {@code CANCELLED}. {@code PENDING} and finished jobs are left alone. A job that had applied chunks (a last one may have committed
     * without its known_entities deltas) or was rebuilding known_entities gets {@code known_entities_stale}.
     *
     * @return the number of jobs changed
     */
    public int markRunningInterrupted() throws SQLException {
        synchronized (duckDB) {
            int n;
            try (PreparedStatement ps = duckDB.prepareStatement("UPDATE reroute_jobs SET status = 'CANCELLED', "
                    + "finished_at = now(), known_entities_stale = known_entities_stale OR " + CHUNKS_APPLIED + " WHERE status = 'CANCELLING'")) {
                n = ps.executeUpdate();
            }
            try (PreparedStatement ps = duckDB.prepareStatement("UPDATE reroute_jobs SET status = 'INTERRUPTED', "
                    + "known_entities_stale = known_entities_stale OR status = 'REBUILDING_KNOWN_ENTITIES' OR " + CHUNKS_APPLIED
                    + " WHERE status IN ('WAITING_CONFIG','RUNNING','WAITING_LOCK','WAITING_SINK','REBUILDING_KNOWN_ENTITIES')")) {
                return n + ps.executeUpdate();
            }
        }
    }

    /** History cleanup: terminal jobs finished (else created) before {@code cutoff}. */
    public int deleteTerminalOlderThan(Instant cutoff) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("DELETE FROM reroute_jobs WHERE status IN " + TERMINAL
                    + " AND coalesce(finished_at, created_at) < ?")) {
                ps.setObject(1, odt(cutoff));
                return ps.executeUpdate();
            }
        }
    }

    // ------------------------------------------------------------------

    private List<RerouteJob> readAll(PreparedStatement ps) throws SQLException {
        List<RerouteJob> out = new ArrayList<>();
        try (ResultSet rs = ps.executeQuery()) {
            while (rs.next()) out.add(read(rs));
        }
        return out;
    }

    private static OffsetDateTime odt(Instant i) {
        return i == null ? null : OffsetDateTime.ofInstant(i.truncatedTo(ChronoUnit.MICROS), ZoneOffset.UTC);
    }

    private static Instant instant(ResultSet rs, int col) throws SQLException {
        OffsetDateTime t = rs.getObject(col, OffsetDateTime.class);
        return t == null ? null : t.toInstant();
    }

    private static String json(Object o) {
        return o == null ? null : JSON.writeValueAsString(o);
    }

    /** Parameters in COLS order after {@code id}; {@code forUpdate} puts {@code id} last instead of first. */
    private static void bind(PreparedStatement ps, RerouteJob j, boolean forUpdate) throws SQLException {
        int p = 1;
        if (!forUpdate) ps.setString(p++, j.id());
        ps.setString(p++, j.topic());
        ps.setObject(p++, odt(j.from()));
        ps.setObject(p++, odt(j.to()));
        ps.setBoolean(p++, j.wholeTopic());
        ps.setString(p++, json(new TreeSet<>(j.scope())));
        ps.setString(p++, json(j.sourceTypes() == null ? List.of() : j.sourceTypes()));
        ps.setString(p++, j.status().name());
        ps.setString(p++, j.node());
        ps.setObject(p++, odt(j.createdAt()));
        ps.setObject(p++, odt(j.startedAt()));
        ps.setObject(p++, odt(j.finishedAt()));
        ps.setString(p++, j.pinnedJson());
        ps.setString(p++, json(j.progress()));
        ps.setString(p++, json(j.counts()));
        ps.setBoolean(p++, j.knownEntitiesApproximate());
        ps.setBoolean(p++, j.knownEntitiesStale());
        ps.setBoolean(p++, j.confirmPreLedgerErasures());
        if (!forUpdate) ps.setBoolean(p++, j.cancelRequested());   // update never writes it: only requestCancel() sets it
        ps.setString(p++, json(j.error()));
        if (forUpdate) ps.setString(p, j.id());
    }

    private static RerouteJob read(ResultSet rs) throws SQLException {
        String progress = rs.getString(14);
        String counts = rs.getString(15);
        String error = rs.getString(20);
        return new RerouteJob(rs.getString(1), rs.getString(2), instant(rs, 3), instant(rs, 4), rs.getBoolean(5),
                JSON.readValue(rs.getString(6), new TypeReference<TreeSet<String>>() {}),
                JSON.readValue(rs.getString(7), new TypeReference<List<String>>() {}),
                RerouteStatus.valueOf(rs.getString(8)), rs.getString(9), instant(rs, 10), instant(rs, 11), instant(rs, 12),
                rs.getString(13),
                progress == null ? null : JSON.readValue(progress, RerouteProgress.class),
                counts == null ? null : JSON.readValue(counts, RerouteCounts.class),
                rs.getBoolean(16), rs.getBoolean(17), rs.getBoolean(18), rs.getBoolean(19),
                error == null ? null : JSON.readValue(error, RerouteError.class));
    }
}
