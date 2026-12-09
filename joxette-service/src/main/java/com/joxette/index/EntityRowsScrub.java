package com.joxette.index;

import com.joxette.api.error.ConflictException;
import com.joxette.db.SchemaManager;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Spec 8.3: a message's general row and its entity rows carry the same {@code metadata} (5.6), and entity lanes on a
 * topics source read the general row in arm I and the entity rows of the other arm by their own stamps. When some of
 * {@code entity_<type>}'s rows go (GDPR erasure, entity retention), the general rows of their messages are scrubbed
 * ({@code metadata = NULL}); this clears the same messages' rows in every <em>other</em> entity table too, so each
 * message still lands in exactly one arm of every other type's lanes.
 *
 * <p>A message is a {@code (topic, kafka_partition, kafka_offset)} of the selected rows; every copy of it is cleared.
 * Updates are bounded by the selected rows' {@code kafka_timestamp} range (a message's rows share it) and touch only rows
 * that still have metadata, so a repeat finds nothing. Table names come from {@code duckdb_tables()} names validated as
 * entity types; the selection's SQL is one of this class's constants and its values are bound.
 */
public final class EntityRowsScrub {

    private EntityRowsScrub() {
    }

    /** Which rows of {@code entity_<type>} are going: a constant condition and its bound values. */
    public static final class Selection {
        private final String where;
        private final List<Object> params;

        private Selection(String where, List<Object> params) {
            this.where = where;
            this.params = List.copyOf(params);
        }

        /** Every row of one entity (GDPR erasure). */
        public static Selection entityId(String id) {
            return new Selection("entity_id = ?", List.of(id));
        }

        /** Rows recorded before {@code cutoff} (entity retention). */
        public static Selection recordedBefore(OffsetDateTime cutoff) {
            return new Selection("recorded_at < ?", List.of(cutoff));
        }

        String positions(String entityTable) {
            return "SELECT DISTINCT topic, kafka_partition, kafka_offset FROM " + entityTable + " WHERE " + where;
        }

        int bind(PreparedStatement ps, int from) throws SQLException {
            int i = from;
            for (Object p : params) ps.setObject(i++, p);
            return i;
        }
    }

    /**
     * The other entity types with a row that still has metadata at a message of the selected rows: the tables
     * {@link #scrub} will update, whose compaction locks the caller takes first.
     */
    public static List<String> typesToScrub(Connection conn, String type, Selection selection) throws SQLException {
        SchemaManager.validateEntityType(type);
        OffsetDateTime[] range = range(conn, type, selection);
        List<String> types = new ArrayList<>();
        if (range == null) return types;
        for (String other : otherEntityTypes(conn, type)) {
            if (hasIndexedCopies(conn, type, other, selection, range)) types.add(other);
        }
        return types;
    }

    /**
     * Sets {@code metadata = NULL} on the rows of every other entity table at a message of the selected rows, inside the
     * caller's transaction (before the selected rows are deleted). A table outside {@code lockedTypes} that holds such a
     * row (it appeared after the locks were taken) is refused with a 409, so nothing is rewritten without compaction's
     * lock.
     *
     * @return entity rows cleared
     */
    public static long scrub(Connection conn, String type, Selection selection, Set<String> lockedTypes)
            throws SQLException {
        SchemaManager.validateEntityType(type);
        OffsetDateTime[] range = range(conn, type, selection);
        if (range == null) return 0;
        long cleared = 0;
        for (String other : otherEntityTypes(conn, type)) {
            if (!lockedTypes.contains(other)) {
                if (!hasIndexedCopies(conn, type, other, selection, range)) continue;
                throw new ConflictException(("entity table '%s' holds rows of the messages being removed from '%s' but "
                        + "wasn't locked; retry").formatted("entity_" + other, "entity_" + type));
            }
            try (PreparedStatement ps = conn.prepareStatement("UPDATE lake.main.entity_" + other
                    + " u SET metadata = NULL FROM (" + selection.positions("lake.main.entity_" + type) + ") x"
                    + " WHERE u.topic = x.topic AND u.kafka_partition = x.kafka_partition AND u.kafka_offset = x.kafka_offset"
                    + " AND u.kafka_timestamp BETWEEN ? AND ? AND u.metadata IS NOT NULL")) {
                int i = selection.bind(ps, 1);
                ps.setObject(i++, range[0]);
                ps.setObject(i, range[1]);
                cleared += ps.executeUpdate();
            }
        }
        return cleared;
    }

    private static boolean hasIndexedCopies(Connection conn, String type, String other, Selection selection,
                                            OffsetDateTime[] range) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT 1 FROM lake.main.entity_" + other + " u JOIN ("
                + selection.positions("lake.main.entity_" + type) + ") x"
                + " ON u.topic = x.topic AND u.kafka_partition = x.kafka_partition AND u.kafka_offset = x.kafka_offset"
                + " WHERE u.kafka_timestamp BETWEEN ? AND ? AND u.metadata IS NOT NULL LIMIT 1")) {
            int i = selection.bind(ps, 1);
            ps.setObject(i++, range[0]);
            ps.setObject(i, range[1]);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    /** The selected rows' {@code kafka_timestamp} range, or null when nothing is selected. */
    private static OffsetDateTime[] range(Connection conn, String type, Selection selection) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT min(kafka_timestamp), max(kafka_timestamp) FROM"
                + " lake.main.entity_" + type + " WHERE " + selection.where)) {
            selection.bind(ps, 1);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                OffsetDateTime from = rs.getObject(1, OffsetDateTime.class);
                return from == null ? null : new OffsetDateTime[]{from, rs.getObject(2, OffsetDateTime.class)};
            }
        }
    }

    /** {@code entity_*} tables of {@code lake.main} other than {@code type}'s, by validated type name. */
    static List<String> otherEntityTypes(Connection conn, String type) throws SQLException {
        List<String> types = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement("SELECT table_name FROM duckdb_tables() WHERE database_name = 'lake'"
                + " AND schema_name = 'main' AND starts_with(table_name, 'entity_') ORDER BY table_name")) {
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String other = rs.getString(1).substring("entity_".length());
                    if (!other.equals(type) && other.matches("[a-z][a-z0-9_]*")) types.add(other);
                }
            }
        }
        return types;
    }
}
