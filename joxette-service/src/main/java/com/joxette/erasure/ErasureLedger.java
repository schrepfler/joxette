package com.joxette.erasure;

import com.joxette.config.JoxetteProperties;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.DependsOn;
import org.springframework.stereotype.Repository;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.StringJoiner;
import java.util.TreeSet;

/**
 * Spec 11.7/11.8 deletion ledger (P1 writes): erasures (keyed digests), truncation watermarks per incarnation, rebuild
 * markers and the ledger's {@code installed_at}. Plain tables of this process's config database on the shared
 * connection ({@code synchronized (duckDB)}): an erased id is never re-created on a single-process deployment; in a
 * cluster the guarantee is best-effort per node until spec 19's shared state.
 */
@Repository
@DependsOn("dbSchemaManager")
public class ErasureLedger {

    private static final Logger log = LoggerFactory.getLogger(ErasureLedger.class);

    private final Connection duckDB;
    private final ErasureLedgerKeys keys;
    /** Key ids of ledger rows no configured key provides, as found at startup (see {@link #unknownKeyIds()}). */
    private volatile Set<String> unknownKeyIds = Set.of();

    @Autowired
    public ErasureLedger(Connection duckDB, JoxetteProperties properties) {
        this(duckDB, ErasureLedgerKeys.from(properties.getSecurity()));
    }

    ErasureLedger(Connection duckDB, ErasureLedgerKeys keys) {
        this.duckDB = duckDB;
        this.keys = keys;
    }

    @PostConstruct
    public void initialize() throws SQLException {
        synchronized (duckDB) {
            try (Statement st = duckDB.createStatement()) {
                st.execute("INSERT INTO entity_erasure_ledger_info (installed_at) SELECT now() "
                        + "WHERE NOT EXISTS (SELECT 1 FROM entity_erasure_ledger_info)");
            }
        }
        if (!keys.configured()) {
            log.warn("joxette.security.erasure-ledger-key is not set: erasure ledger digests use the built-in derived key "
                    + "and are guessable. Set <keyId>:<base64 secret of at least 32 bytes> on every node.");
        }
        Set<String> unknown = scanUnknownKeyIds(duckDB);
        unknownKeyIds = Set.copyOf(unknown);
        if (!unknown.isEmpty()) {
            log.warn("The erasure ledger holds rows of key id(s) {} that no configured key provides: those erasures can no "
                    + "longer be checked. Configure the key(s) again in joxette.security.erasure-ledger-previous-keys.", unknown);
        }
    }

    public ErasureLedgerKeys keys() {
        return keys;
    }

    /**
     * Records that {@code (type, id)} was erased, under the current key; idempotent. A repeated erasure moves
     * {@code erased_at} to now: it is the newest erasure, which is what readers comparing it with a point in time
     * (a snapshot's creation, a rebuild's scan start) need.
     */
    public void recordErasure(String entityType, String entityId) throws SQLException {
        byte[] digest = keys.digest(keys.current(), entityType, entityId);   // outside the shared monitor
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("INSERT INTO entity_erasures (entity_type, key_id, id_digest, "
                    + "erased_at) VALUES (?, ?, ?, now()) ON CONFLICT (entity_type, key_id, id_digest) "
                    + "DO UPDATE SET erased_at = excluded.erased_at")) {
                ps.setString(1, entityType);
                ps.setString(2, keys.current().id());
                ps.setBytes(3, digest);
                ps.executeUpdate();
            }
        }
    }

    /** Whether {@code (type, id)} was erased under any known key (the ledger is looked up by digest, never loaded whole). */
    public boolean isErased(String entityType, String entityId) throws SQLException {
        StringJoiner any = new StringJoiner(" OR ", "(", ")");
        List<byte[]> digests = new ArrayList<>();   // computed outside the shared monitor
        for (ErasureLedgerKeys.Key k : keys.all()) {
            any.add("(key_id = ? AND id_digest = ?)");
            digests.add(keys.digest(k, entityType, entityId));
        }
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("SELECT 1 FROM entity_erasures WHERE entity_type = ? AND "
                    + any + " LIMIT 1")) {
                int p = 1;
                ps.setString(p++, entityType);
                for (int i = 0; i < keys.all().size(); i++) {
                    ps.setString(p++, keys.all().get(i).id());
                    ps.setBytes(p++, digests.get(i));
                }
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next();
                }
            }
        }
    }

    /**
     * The ids among {@code ids} that were erased under any known key, looked up on {@code conn} (the caller's
     * transaction: a re-route apply reads the ledger on the drain connection after taking its locks, spec 11.7 "Order
     * and proof"). Digests are computed here for every key; the ledger is queried by (key id, digest), never loaded.
     */
    public Set<String> erasedAmong(Connection conn, String entityType, Set<String> ids) throws SQLException {
        Set<String> erased = new TreeSet<>();
        List<String> all = new ArrayList<>(new TreeSet<>(ids));
        List<ErasureLedgerKeys.Key> known = keys.all();
        for (int from = 0; from < all.size(); from += ERASED_AMONG_PAGE) {
            List<String> page = all.subList(from, Math.min(all.size(), from + ERASED_AMONG_PAGE));
            StringJoiner values = new StringJoiner(", ");
            for (int i = 0; i < page.size() * known.size(); i++) {
                values.add("(CAST(? AS INTEGER), CAST(? AS VARCHAR), CAST(? AS BLOB))");
            }
            try (PreparedStatement ps = conn.prepareStatement("SELECT DISTINCT c.i FROM (VALUES " + values
                    + ") AS c(i, key_id, id_digest) JOIN entity_erasures e ON e.entity_type = ?"
                    + " AND e.key_id = c.key_id AND e.id_digest = c.id_digest")) {
                int p = 1;
                for (int i = 0; i < page.size(); i++) {
                    for (ErasureLedgerKeys.Key k : known) {
                        ps.setInt(p++, i);
                        ps.setString(p++, k.id());
                        ps.setBytes(p++, keys.digest(k, entityType, page.get(i)));
                    }
                }
                ps.setString(p, entityType);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) erased.add(page.get(rs.getInt(1)));
                }
            }
        }
        return erased;
    }

    /** Supplies candidate ids; called only when needed. */
    @FunctionalInterface
    public interface Candidates {
        Collection<String> get() throws SQLException;
    }

    /**
     * The candidate ids erased under any known key at or after {@code since}, on {@code conn} (the caller's
     * transaction; the caller serializes it). Reads only the type's ledger rows of that period, and asks for (and
     * digests) the candidates only when there are any, so the common case is one small query.
     */
    public Set<String> erasedSince(Connection conn, String entityType, Instant since, Candidates candidates)
            throws SQLException {
        Set<String> recent = new java.util.HashSet<>();
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT key_id, id_digest FROM entity_erasures WHERE entity_type = ? AND erased_at >= ?")) {
            ps.setString(1, entityType);
            ps.setObject(2, OffsetDateTime.ofInstant(since, ZoneOffset.UTC));
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) recent.add(rs.getString(1) + ":" + java.util.HexFormat.of().formatHex(rs.getBytes(2)));
            }
        }
        if (recent.isEmpty()) return Set.of();
        Set<String> erased = new TreeSet<>();
        for (String id : candidates.get()) {
            for (ErasureLedgerKeys.Key k : keys.all()) {
                if (recent.contains(k.id() + ":" + java.util.HexFormat.of().formatHex(keys.digest(k, entityType, id)))) {
                    erased.add(id);
                    break;
                }
            }
        }
        return erased;
    }

    /** Candidate ids per {@link #erasedAmong} query. */
    private static final int ERASED_AMONG_PAGE = 1_000;

    /** A truncation watermark of the type's current incarnation ({@code created_at}); 0 rows when the type is unknown. */
    public int recordTruncation(String entityType, Instant truncatedAt) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("INSERT INTO entity_truncations (entity_type, incarnation, "
                    + "truncated_at) SELECT entity_type, created_at, ? FROM entity_type_configs WHERE entity_type = ?")) {
                ps.setObject(1, OffsetDateTime.ofInstant(truncatedAt.truncatedTo(ChronoUnit.MICROS), ZoneOffset.UTC));
                ps.setString(2, entityType);
                return ps.executeUpdate();
            }
        }
    }

    /** The newest truncation of the type's current incarnation. */
    public Optional<Instant> latestTruncation(String entityType) throws SQLException {
        synchronized (duckDB) {
            return latestTruncation(duckDB, entityType);
        }
    }

    /** As {@link #latestTruncation(String)}, on the caller's connection (and its transaction); the caller serializes it. */
    public static Optional<Instant> latestTruncation(Connection conn, String entityType) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT max(t.truncated_at) FROM entity_truncations t "
                + "JOIN entity_type_configs c ON c.entity_type = t.entity_type AND c.created_at = t.incarnation "
                + "WHERE t.entity_type = ?")) {
            ps.setString(1, entityType);
            try (ResultSet rs = ps.executeQuery()) {
                OffsetDateTime ts = rs.next() ? rs.getObject(1, OffsetDateTime.class) : null;
                return Optional.ofNullable(ts).map(OffsetDateTime::toInstant);
            }
        }
    }

    public Instant recordRebuildStart() throws SQLException {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("INSERT INTO known_entities_rebuilds (started_at) VALUES (?)")) {
                ps.setObject(1, OffsetDateTime.ofInstant(now, ZoneOffset.UTC));
                ps.executeUpdate();
            }
        }
        return now;
    }

    /** Closes the row {@link #recordRebuildStart()} wrote; {@code started} is matched at the column's microseconds. */
    public void recordRebuildEnd(Instant started) throws SQLException {
        int updated;
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("UPDATE known_entities_rebuilds SET finished_at = now() "
                    + "WHERE started_at = ? AND finished_at IS NULL")) {
                ps.setObject(1, OffsetDateTime.ofInstant(started.truncatedTo(ChronoUnit.MICROS), ZoneOffset.UTC));
                updated = ps.executeUpdate();
            }
        }
        if (updated != 1) {
            log.warn("Closing the known_entities rebuild started at {} updated {} rows (expected 1)", started, updated);
        }
    }

    public Optional<Instant> installedAt() throws SQLException {
        synchronized (duckDB) {
            try (Statement st = duckDB.createStatement();
                 ResultSet rs = st.executeQuery("SELECT min(installed_at) FROM entity_erasure_ledger_info")) {
                OffsetDateTime ts = rs.next() ? rs.getObject(1, OffsetDateTime.class) : null;
                return Optional.ofNullable(ts).map(OffsetDateTime::toInstant);
            }
        }
    }

    /**
     * Key ids of ledger rows that no configured key provides, computed by {@link #initialize()}. New rows always use the
     * current key, so the set can't grow while the process runs; keys only change with a restart.
     */
    public Set<String> unknownKeyIds() {
        return unknownKeyIds;
    }

    /** Scans the ledger for key ids no configured key provides ({@code derived} is always provided). */
    public Set<String> scanUnknownKeyIds(Connection conn) throws SQLException {
        Set<String> unknown = new TreeSet<>();
        synchronized (conn) {
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT DISTINCT key_id FROM entity_erasures")) {
                while (rs.next()) unknown.add(rs.getString(1));
            }
        }
        unknown.removeAll(keys.keyIds());
        return unknown;
    }
}
