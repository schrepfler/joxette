package com.joxette.management;

import com.joxette.api.error.ConflictException;
import com.joxette.api.error.PreconditionFailedException;
import com.joxette.api.error.ResourceNotFoundException;
import com.joxette.api.error.ValidationException;
import com.joxette.config.JoxetteProperties;
import com.joxette.db.ConfigTransactions;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.DependsOn;
import org.springframework.stereotype.Repository;

import java.sql.*;
import java.util.*;

/**
 * DuckDB-backed store for runtime topic and entity-type configuration.
 *
 * <p>On startup ({@link #initialize()}):
 * <ol>
 *   <li>Bootstrap entries from {@code application.yml} are seeded into the
 *       config tables (idempotent — conflicts are ignored).</li>
 * </ol>
 *
 * <p>Topic recording is started by {@link RecordingStartupRunner} after the
 * full application context is ready, avoiding circular bean dependencies.
 */
@Repository("managementConfigRepository")
@DependsOn("dbSchemaManager")
public class ConfigRepository {

    private static final Logger log = LoggerFactory.getLogger(ConfigRepository.class);

    /** Pairs already warned about for duplicate matchers stored before Task A3's validation (one WARN per pair). */
    private final Set<String> warnedDuplicatePairs = java.util.concurrent.ConcurrentHashMap.newKeySet();

    private final Connection duckDB;
    private final JoxetteProperties properties;

    public ConfigRepository(Connection duckDB, JoxetteProperties properties) {
        this.duckDB     = duckDB;
        this.properties = properties;
    }

    @PostConstruct
    public void initialize() throws SQLException {
        seedFromBootstrap();
    }

    // -------------------------------------------------------------------------
    // Topic CRUD
    // -------------------------------------------------------------------------

    public List<TopicConfig> listTopics() throws SQLException {
        List<TopicConfig> result = new ArrayList<>();
        synchronized (duckDB) {
            try (Statement st = duckDB.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT topic, mode, paused, retention_days, start_from, broker_id FROM topic_configs ORDER BY topic")) {
                while (rs.next()) {
                    result.add(new TopicConfig(rs.getString("topic"), TopicMode.fromValue(rs.getString("mode")),
                            rs.getBoolean("paused"), false,
                            (Integer) rs.getObject("retention_days"),
                            rs.getString("start_from"),
                            rs.getString("broker_id")));
                }
            }
        }
        return result;
    }

    public Optional<TopicConfig> findTopic(String topic) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement(
                    "SELECT topic, mode, paused, retention_days, start_from, broker_id FROM topic_configs WHERE topic = ?")) {
                ps.setString(1, topic);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        return Optional.of(new TopicConfig(rs.getString("topic"),
                                TopicMode.fromValue(rs.getString("mode")), rs.getBoolean("paused"), false,
                                (Integer) rs.getObject("retention_days"),
                                rs.getString("start_from"),
                                rs.getString("broker_id")));
                    }
                }
            }
        }
        return Optional.empty();
    }

    public TopicConfig upsertTopic(String topic, String mode, boolean paused, String startFrom,
                                   String brokerId) throws SQLException {
        TopicMode resolvedTopicMode = TopicMode.fromValue(mode); // validates and throws on unknown
        String resolvedStartFrom = "earliest".equals(startFrom) ? "earliest" : "latest";
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("""
                    INSERT INTO topic_configs (topic, mode, paused, start_from, broker_id) VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT (topic) DO UPDATE SET
                        mode = excluded.mode,
                        paused = excluded.paused,
                        broker_id = excluded.broker_id,
                        updated_at = now()
                    RETURNING topic, mode, paused, retention_days, start_from, broker_id
                    """)) {
                ps.setString(1, topic);
                ps.setString(2, resolvedTopicMode.getValue());
                ps.setBoolean(3, paused);
                ps.setString(4, resolvedStartFrom);
                ps.setString(5, brokerId);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        return new TopicConfig(rs.getString("topic"),
                                TopicMode.fromValue(rs.getString("mode")),
                                rs.getBoolean("paused"), false,
                                (Integer) rs.getObject("retention_days"),
                                rs.getString("start_from"),
                                rs.getString("broker_id"));
                    }
                }
            }
        }
        return new TopicConfig(topic, resolvedTopicMode, paused, false, null, resolvedStartFrom, brokerId);
    }

    /** Convenience overload for callers that don't supply brokerId. */
    public TopicConfig upsertTopic(String topic, String mode, boolean paused, String startFrom) throws SQLException {
        return upsertTopic(topic, mode, paused, startFrom, null);
    }

    /** Convenience overload for callers that don't specify startFrom (defaults to "latest"). */
    public TopicConfig upsertTopic(String topic, String mode, boolean paused) throws SQLException {
        return upsertTopic(topic, mode, paused, "latest", null);
    }

    public TopicConfig setTopicRetentionDays(String topic, Integer days) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement(
                    "UPDATE topic_configs SET retention_days = ? WHERE topic = ?")) {
                ps.setObject(1, days);
                ps.setString(2, topic);
                ps.executeUpdate();
            }
        }
        return findTopic(topic).orElseThrow(
                () -> new NoSuchElementException("Topic not found: " + topic));
    }

    public boolean deleteTopic(String topic) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement(
                    "DELETE FROM topic_configs WHERE topic = ?")) {
                ps.setString(1, topic);
                return ps.executeUpdate() > 0;
            }
        }
    }

    public boolean setPaused(String topic, boolean paused) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement(
                    "UPDATE topic_configs SET paused = ? WHERE topic = ?")) {
                ps.setBoolean(1, paused);
                ps.setString(2, topic);
                return ps.executeUpdate() > 0;
            }
        }
    }

    // -------------------------------------------------------------------------
    // Entity type CRUD
    // -------------------------------------------------------------------------

    public List<EntityTypeConfig> listEntityTypes() throws SQLException {
        List<EntityTypeConfig> result = new ArrayList<>();
        synchronized (duckDB) {
            try (Statement st = duckDB.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT entity_type, bucket_count AS buckets, retention_days FROM entity_type_configs ORDER BY entity_type")) {
                while (rs.next()) {
                    result.add(new EntityTypeConfig(rs.getString("entity_type"),
                            rs.getInt("buckets"), (Integer) rs.getObject("retention_days")));
                }
            }
        }
        return result;
    }

    public Optional<EntityTypeConfig> findEntityType(String type) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement(
                    "SELECT entity_type, bucket_count AS buckets, retention_days FROM entity_type_configs WHERE entity_type = ?")) {
                ps.setString(1, type);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        return Optional.of(new EntityTypeConfig(rs.getString("entity_type"),
                                rs.getInt("buckets"), (Integer) rs.getObject("retention_days")));
                    }
                }
            }
        }
        return Optional.empty();
    }

    public EntityTypeConfig upsertEntityType(String type, int buckets) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("""
                    INSERT INTO entity_type_configs (entity_type, bucket_count) VALUES (?, ?)
                    ON CONFLICT (entity_type) DO UPDATE SET bucket_count = excluded.bucket_count
                    RETURNING entity_type, bucket_count AS buckets, retention_days
                    """)) {
                ps.setString(1, type);
                ps.setInt(2, buckets);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        return new EntityTypeConfig(rs.getString("entity_type"),
                                rs.getInt("buckets"), (Integer) rs.getObject("retention_days"));
                    }
                }
            }
        }
        return new EntityTypeConfig(type, buckets, null);
    }

    public EntityTypeConfig setEntityRetentionDays(String type, Integer days) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement(
                    "UPDATE entity_type_configs SET retention_days = ? WHERE entity_type = ?")) {
                ps.setObject(1, days);
                ps.setString(2, type);
                ps.executeUpdate();
            }
        }
        return findEntityType(type).orElseThrow(
                () -> new NoSuchElementException("Entity type not found: " + type));
    }

    public boolean deleteEntityType(String type) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement(
                    "DELETE FROM entity_source_matchers WHERE entity_type = ?")) {
                ps.setString(1, type);
                ps.executeUpdate();
            }
            try (PreparedStatement ps = duckDB.prepareStatement(
                    "DELETE FROM entity_source_mappings WHERE entity_type = ?")) {
                ps.setString(1, type);
                ps.executeUpdate();
            }
            try (PreparedStatement ps = duckDB.prepareStatement(
                    "DELETE FROM entity_type_configs WHERE entity_type = ?")) {
                ps.setString(1, type);
                return ps.executeUpdate() > 0;
            }
        }
    }

    // -------------------------------------------------------------------------
    // Entity source CRUD
    // -------------------------------------------------------------------------

    /**
     * Lists all source mappings (with their matchers) for {@code entityType}.
     */
    public List<EntitySourceConfig> listSources(String entityType) throws SQLException {
        // Load mappings first
        Map<String, EntitySourceConfig.Builder> builders = new LinkedHashMap<>();
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("""
                    SELECT entity_type, topic, mode
                    FROM entity_source_mappings
                    WHERE entity_type = ?
                    ORDER BY topic
                    """)) {
                ps.setString(1, entityType);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        String topic = rs.getString("topic");
                        builders.put(topic, new EntitySourceConfig.Builder(
                                rs.getString("entity_type"), topic,
                                TopicMode.fromValue(rs.getString("mode"))));
                    }
                }
            }
            // Load matchers (evaluation order) and attach to their mappings
            try (PreparedStatement ps = duckDB.prepareStatement("""
                    SELECT topic, id, ordinal, message_type, id_source, id_expression
                    FROM entity_source_matchers
                    WHERE entity_type = ?
                    ORDER BY topic, ordinal
                    """)) {
                ps.setString(1, entityType);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        EntitySourceConfig.Builder b = builders.get(rs.getString("topic"));
                        if (b != null) b.addMatcher(readMatcher(rs));
                    }
                }
            }
        }
        return builders.values().stream().map(EntitySourceConfig.Builder::build).toList();
    }

    /**
     * Upserts the mapping header ({@code entity_source_mappings}) and replaces all matchers for this
     * {@code (entityType, topic)} pair; list order is evaluation order and every matcher gets a new id.
     * An invalid matcher list is rejected before anything is written; header and matchers commit together.
     */
    public EntitySourceConfig upsertSource(String entityType, String topic,
                                            String mode,
                                            List<EntitySourceConfig.MatcherConfig> matchers)
            throws SQLException {
        TopicMode resolvedMode = (mode != null && mode.equals(TopicMode.BOTH.getValue()))
                ? TopicMode.BOTH : TopicMode.ENTITY_ONLY;
        List<EntitySourceConfig.MatcherConfig> requested = matchers == null ? List.of()
                : matchers.stream().map(m -> m.withId(null)).toList();
        validateMatchers(requested);
        synchronized (duckDB) {
            inTransaction(() -> {
                // Upsert the mapping header
                try (PreparedStatement ps = duckDB.prepareStatement("""
                        INSERT INTO entity_source_mappings (entity_type, topic, mode)
                        VALUES (?, ?, ?)
                        ON CONFLICT (entity_type, topic) DO UPDATE SET mode = excluded.mode
                        """)) {
                    ps.setString(1, entityType);
                    ps.setString(2, topic);
                    ps.setString(3, resolvedMode.getValue());
                    ps.executeUpdate();
                }
                rewriteMatchers(entityType, topic, requested);
            });
            return new EntitySourceConfig(entityType, topic, resolvedMode, listMatchers(entityType, topic));
        }
    }

    public boolean deleteSource(String entityType, String topic) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement(
                    "DELETE FROM entity_source_matchers WHERE entity_type = ? AND topic = ?")) {
                ps.setString(1, entityType);
                ps.setString(2, topic);
                ps.executeUpdate();
            }
            try (PreparedStatement ps = duckDB.prepareStatement(
                    "DELETE FROM entity_source_mappings WHERE entity_type = ? AND topic = ?")) {
                ps.setString(1, entityType);
                ps.setString(2, topic);
                return ps.executeUpdate() > 0;
            }
        }
    }

    /**
     * Deprecated label-addressed write (spec 4.6), reachable only through the deprecated {@code POST …/matchers} upsert
     * and removed with it in the release after A; new code uses {@link #insertMatcher}/{@link #updateMatcher}. When exactly one matcher of the pair has {@code matcher}'s label it
     * is replaced in place (id and position kept, as the old upsert did); with no such matcher, {@code matcher} is
     * appended; with several, the label is ambiguous ({@link ConflictException}). A null label never matches.
     */
    @Deprecated
    public EntitySourceConfig.MatcherConfig addEntityMatcher(
            String entityType, String topic, EntitySourceConfig.MatcherConfig matcher) throws SQLException {
        synchronized (duckDB) {
            List<EntitySourceConfig.MatcherConfig> list = new ArrayList<>(listMatchers(entityType, topic));
            int index = indexOfLabel(list, matcher.messageType(), entityType, topic);
            if (index < 0) return insertMatcher(entityType, topic, matcher, null);
            EntitySourceConfig.MatcherConfig old = list.get(index);
            list.set(index, new EntitySourceConfig.MatcherConfig(old.id(), old.ordinal(), old.messageType(),
                    matcher.idSource(), matcher.idExpression()));
            validateChange(entityType, topic, list, index);
            rewriteMatchers(entityType, topic, list);
            return listMatchers(entityType, topic).get(index);
        }
    }

    /**
     * Deprecated label-addressed delete (spec 4.4/4.6), reachable only through the deprecated
     * {@code DELETE …/matchers/{messageType}} and removed with it in the release after A; new code deletes by id.
     * {@code false} when no matcher of the pair has {@code messageType}; {@link ConflictException} when several do.
     */
    @Deprecated
    public boolean deleteEntityMatcher(String entityType, String topic, String messageType) throws SQLException {
        synchronized (duckDB) {
            List<EntitySourceConfig.MatcherConfig> list = listMatchers(entityType, topic);
            int index = indexOfLabel(list, messageType, entityType, topic);
            return index >= 0 && deleteMatcherById(entityType, topic, list.get(index).id());
        }
    }

    // -------------------------------------------------------------------------
    // Ordered entity matchers (spec 4.2): ordinal = evaluation order, id = API identity
    // -------------------------------------------------------------------------

    public static final int MAX_MATCHERS_PER_SOURCE = 32;

    /** The pair's matchers in evaluation order. */
    public List<EntitySourceConfig.MatcherConfig> listMatchers(String entityType, String topic) throws SQLException {
        List<EntitySourceConfig.MatcherConfig> out = new ArrayList<>();
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("""
                    SELECT id, ordinal, message_type, id_source, id_expression
                    FROM entity_source_matchers WHERE entity_type = ? AND topic = ? ORDER BY ordinal
                    """)) {
                ps.setString(1, entityType);
                ps.setString(2, topic);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) out.add(readMatcher(rs));
                }
            }
        }
        return out;
    }

    /** A pair's stored list with its version (spec 5.6). */
    public record VersionedMatchers(String version, List<EntitySourceConfig.MatcherConfig> matchers) {}

    /** The pair's stored list and its version, read in one critical section on the shared connection. */
    public VersionedMatchers versionedMatchers(String entityType, String topic) throws SQLException {
        synchronized (duckDB) {
            List<EntitySourceConfig.MatcherConfig> list = listMatchers(entityType, topic);
            return new VersionedMatchers(RuleListVersion.entityMatchers(list), list);
        }
    }

    /**
     * Replaces the pair's matchers by {@code matchers}, ordinal = list index. An entry carrying one of the pair's ids
     * keeps it; an entry without one gets a new id; the pair's other matchers are deleted. This is also the reorder
     * operation.
     */
    public List<EntitySourceConfig.MatcherConfig> replaceMatchers(String entityType, String topic,
            List<EntitySourceConfig.MatcherConfig> matchers) throws SQLException {
        return replaceMatchers(entityType, topic, matchers, null).matchers();
    }

    /**
     * As {@link #replaceMatchers(String, String, List)}, conditional on {@code ifMatch}, the raw {@code If-Match} value
     * (a bare version is accepted too; null, blank or {@code *}: unconditional; see {@link IfMatch}). The read, the
     * version check, the rewrite and the re-read the returned version is computed from run in ONE transaction on this
     * repository's connection, so the check holds against every writer of this config database. A version mismatch is a
     * 412 naming {@code currentVersion}; losing to a concurrent transaction on another connection (DuckDB's write-write
     * conflict, or a constraint violation when both started from the same list) is a 412 with
     * {@code reason: "concurrent-write"} and no {@code currentVersion} (the winner may not have committed yet). Either
     * way nothing changes.
     */
    public VersionedMatchers replaceMatchers(String entityType, String topic,
            List<EntitySourceConfig.MatcherConfig> matchers, String ifMatch) throws SQLException {
        validateMatchers(matchers);
        boolean conditional = IfMatch.tags(ifMatch) != null;
        String what = "matchers of " + entityType + "/" + topic;
        synchronized (duckDB) {
            VersionedMatchers[] after = new VersionedMatchers[1];
            try {
                inTransaction(() -> {
                    List<EntitySourceConfig.MatcherConfig> current = listMatchers(entityType, topic);
                    String version = RuleListVersion.entityMatchers(current);
                    if (!IfMatch.matches(ifMatch, version)) {
                        throw PreconditionFailedException.listChanged(what, String.join(", ", IfMatch.tags(ifMatch)), version);
                    }
                    Set<Integer> own = new HashSet<>();
                    for (EntitySourceConfig.MatcherConfig m : current) own.add(m.id());
                    Set<Integer> listed = new HashSet<>();
                    for (EntitySourceConfig.MatcherConfig m : matchers) {
                        if (m.id() == null) continue;
                        if (!own.contains(m.id())) {
                            throw ValidationException.field("matchers",
                                    "matcher id " + m.id() + " does not belong to " + entityType + "/" + topic);
                        }
                        if (!listed.add(m.id())) {
                            throw ValidationException.field("matchers", "matcher id " + m.id() + " is listed more than once");
                        }
                    }
                    rewriteMatchers(entityType, topic, matchers);
                    after[0] = versionedMatchers(entityType, topic);   // the re-read, inside the same transaction
                });
            } catch (SQLException e) {
                if (conditional && ConfigTransactions.lostRace(e)) {
                    PreconditionFailedException lost = PreconditionFailedException.concurrentWrite(what);
                    lost.initCause(e);
                    throw lost;
                }
                throw e;
            }
            return after[0];
        }
    }

    /** Inserts {@code matcher} at {@code position} (null = append); never updates. Returns the stored matcher. */
    public EntitySourceConfig.MatcherConfig insertMatcher(String entityType, String topic,
            EntitySourceConfig.MatcherConfig matcher, Integer position) throws SQLException {
        synchronized (duckDB) {
            List<EntitySourceConfig.MatcherConfig> list = new ArrayList<>(listMatchers(entityType, topic));
            int at = position == null ? list.size() : position;
            if (at < 0 || at > list.size()) {
                throw ValidationException.field("position", "must be between 0 and " + list.size());
            }
            list.add(at, matcher.withId(null));
            if (list.size() > MAX_MATCHERS_PER_SOURCE) throw tooMany();
            validateChange(entityType, topic, list, at);
            rewriteMatchers(entityType, topic, list);
            return listMatchers(entityType, topic).get(at);
        }
    }

    /**
     * Changes one matcher in place; position and id are kept. A null argument keeps the current value; an empty
     * {@code messageType} clears the label. {@link ResourceNotFoundException} when the pair has no matcher {@code id}.
     */
    public EntitySourceConfig.MatcherConfig updateMatcher(String entityType, String topic, int id,
            String messageType, IdSource idSource, String idExpression) throws SQLException {
        synchronized (duckDB) {
            List<EntitySourceConfig.MatcherConfig> list = new ArrayList<>(listMatchers(entityType, topic));
            int index = indexOfId(list, id);
            if (index < 0) throw new ResourceNotFoundException("No matcher " + id + " for " + entityType + "/" + topic);
            EntitySourceConfig.MatcherConfig old = list.get(index);
            list.set(index, new EntitySourceConfig.MatcherConfig(old.id(), old.ordinal(),
                    messageType == null ? old.messageType() : blankToNull(messageType),
                    idSource == null ? old.idSource() : idSource,
                    idExpression == null ? old.idExpression() : idExpression));
            validateChange(entityType, topic, list, index);
            rewriteMatchers(entityType, topic, list);
            return listMatchers(entityType, topic).get(index);
        }
    }

    /** Deletes one matcher by id and renumbers the rest. {@code false} when the pair has no such matcher. */
    public boolean deleteMatcherById(String entityType, String topic, int id) throws SQLException {
        synchronized (duckDB) {
            List<EntitySourceConfig.MatcherConfig> list = new ArrayList<>(listMatchers(entityType, topic));
            int index = indexOfId(list, id);
            if (index < 0) return false;
            list.remove(index);
            rewriteMatchers(entityType, topic, list);
            return true;
        }
    }

    /**
     * Validates a whole client-supplied list: at most 32 per pair; each entry valid ({@link #validateEntry}); no exact
     * (source, expression) duplicates.
     */
    public static void validateMatchers(List<EntitySourceConfig.MatcherConfig> matchers) {
        if (matchers.size() > MAX_MATCHERS_PER_SOURCE) throw tooMany();
        Map<String, Integer> seen = new HashMap<>();
        for (int i = 0; i < matchers.size(); i++) {
            EntitySourceConfig.MatcherConfig m = matchers.get(i);
            validateEntry(m);
            Integer first = seen.putIfAbsent(identity(m), i);
            if (first != null) throw duplicate(matchers, first, i);
        }
    }

    /** Index of the later entry of the first exact (source, expression) duplicate pair, or -1. */
    public static int duplicateOf(List<EntitySourceConfig.MatcherConfig> matchers) {
        Set<String> seen = new HashSet<>();
        for (int i = 0; i < matchers.size(); i++) {
            if (matchers.get(i) == null || matchers.get(i).idSource() == null) continue;
            if (!seen.add(identity(matchers.get(i)))) return i;
        }
        return -1;
    }

    /** One matcher's own fields: a source, and an expression for value/header. */
    public static void validateEntry(EntitySourceConfig.MatcherConfig m) {
        if (m.idSource() == null) throw ValidationException.field("idSource", "is required (key, value or header)");
        if (m.idSource() != IdSource.KEY && (m.idExpression() == null || m.idExpression().isBlank())) {
            throw ValidationException.field("idExpression",
                    "an expression is required for source " + m.idSource().getValue());
        }
    }

    /**
     * Validates the entry at {@code changed} of the pair's new list: its own fields, and that it doesn't duplicate
     * another entry. Other entries are not re-validated: rows stored before Task A3 may hold duplicates or a
     * value/header matcher without an expression, and must not block edits to the rest of the list (one WARN per pair).
     */
    private void validateChange(String entityType, String topic, List<EntitySourceConfig.MatcherConfig> list,
                                int changed) {
        EntitySourceConfig.MatcherConfig m = list.get(changed);
        validateEntry(m);
        String identity = identity(m);
        Set<String> others = new HashSet<>();
        boolean legacyDuplicates = false;
        for (int i = 0; i < list.size(); i++) {
            if (i == changed) continue;
            String other = identity(list.get(i));
            if (other.equals(identity)) throw duplicate(m);
            if (!others.add(other)) legacyDuplicates = true;
        }
        if (legacyDuplicates && warnedDuplicatePairs.add(entityType + '\u0000' + topic)) {
            log.warn("Entity matchers of {}/{} hold exact duplicates stored before validation; the later ones never "
                    + "win. Remove them by id.", entityType, topic);
        }
    }

    /** Exact-duplicate identity: source plus trimmed expression (none for key). Null-safe for legacy rows. */
    private static String identity(EntitySourceConfig.MatcherConfig m) {
        String source = m.idSource() == null ? "" : m.idSource().getValue();
        String expression = m.idSource() == IdSource.KEY || m.idExpression() == null ? "" : m.idExpression().trim();
        return source + '\u0000' + expression;
    }

    private static ValidationException tooMany() {
        return ValidationException.field("matchers",
                "at most " + MAX_MATCHERS_PER_SOURCE + " matchers per entity type and topic");
    }

    /**
     * Names both colliding entries of a client list by index, id and label, so a client re-sending a list that still
     * holds duplicates stored before validation can see which one to drop.
     */
    private static ValidationException duplicate(List<EntitySourceConfig.MatcherConfig> list, int first, int second) {
        EntitySourceConfig.MatcherConfig m = list.get(second);
        boolean withExpression = m.idSource() != IdSource.KEY;
        return ValidationException.field("matchers", "duplicate matcher (" + m.idSource().getValue()
                + (withExpression ? " " + m.idExpression() : "") + "): " + describe(list, first) + " and "
                + describe(list, second) + " are the same; the second can never win, remove one");
    }

    private static String describe(List<EntitySourceConfig.MatcherConfig> list, int index) {
        EntitySourceConfig.MatcherConfig m = list.get(index);
        StringBuilder sb = new StringBuilder("[").append(index).append(']');
        List<String> parts = new ArrayList<>();
        if (m.id() != null) parts.add("id " + m.id());
        if (m.messageType() != null) parts.add("messageType '" + m.messageType() + "'");
        if (!parts.isEmpty()) sb.append(" (").append(String.join(", ", parts)).append(')');
        return sb.toString();
    }

    private static ValidationException duplicate(EntitySourceConfig.MatcherConfig m) {
        boolean withExpression = m.idSource() != IdSource.KEY;
        return ValidationException.field("matchers", "duplicate matcher (" + m.idSource().getValue()
                + (withExpression ? " " + m.idExpression() : "") + "): the second can never win");
    }

    private static int indexOfId(List<EntitySourceConfig.MatcherConfig> list, int id) {
        for (int i = 0; i < list.size(); i++) {
            if (list.get(i).id() != null && list.get(i).id() == id) return i;
        }
        return -1;
    }

    /** Index of the single matcher labelled {@code label}; -1 for none (a null label never matches); 409 for several. */
    private static int indexOfLabel(List<EntitySourceConfig.MatcherConfig> list, String label,
                                    String entityType, String topic) {
        int found = -1;
        if (label == null) return found;
        for (int i = 0; i < list.size(); i++) {
            if (!label.equals(list.get(i).messageType())) continue;
            if (found >= 0) {
                throw new ConflictException("Several matchers of " + entityType + "/" + topic + " are labelled '"
                        + label + "'; address them by id");
            }
            found = i;
        }
        return found;
    }

    private static EntitySourceConfig.MatcherConfig readMatcher(ResultSet rs) throws SQLException {
        return new EntitySourceConfig.MatcherConfig(rs.getInt("id"), rs.getInt("ordinal"), rs.getString("message_type"),
                IdSource.fromValue(rs.getString("id_source")), rs.getString("id_expression"));
    }

    private static String blankToNull(String s) {
        return s == null || s.isBlank() ? null : s;
    }

    /**
     * Rewrites the pair's rows in one transaction: one DELETE, then one INSERT per matcher (ordinal = list index; kept
     * ids are re-used with their {@code created_at}). The caller holds the shared monitor; a failure rolls the pair
     * back to its previous list.
     */
    private void rewriteMatchers(String entityType, String topic, List<EntitySourceConfig.MatcherConfig> matchers)
            throws SQLException {
        synchronized (duckDB) {
            inTransaction(() -> {
                Map<Integer, Object> createdAt = new HashMap<>();
                try (PreparedStatement ps = duckDB.prepareStatement(
                        "SELECT id, created_at FROM entity_source_matchers WHERE entity_type = ? AND topic = ?")) {
                    ps.setString(1, entityType);
                    ps.setString(2, topic);
                    try (ResultSet rs = ps.executeQuery()) {
                        while (rs.next()) createdAt.put(rs.getInt(1), rs.getObject(2));
                    }
                }
                try (PreparedStatement del = duckDB.prepareStatement(
                        "DELETE FROM entity_source_matchers WHERE entity_type = ? AND topic = ?")) {
                    del.setString(1, entityType);
                    del.setString(2, topic);
                    del.executeUpdate();
                }
                if (matchers.isEmpty()) return;
                try (PreparedStatement kept = duckDB.prepareStatement("""
                        INSERT INTO entity_source_matchers
                            (entity_type, topic, ordinal, message_type, id_source, id_expression, id, created_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?)""");
                     PreparedStatement fresh = duckDB.prepareStatement("""
                        INSERT INTO entity_source_matchers
                            (entity_type, topic, ordinal, message_type, id_source, id_expression)
                        VALUES (?, ?, ?, ?, ?, ?)""")) {
                    for (int i = 0; i < matchers.size(); i++) {
                        EntitySourceConfig.MatcherConfig m = matchers.get(i);
                        boolean keep = m.id() != null && createdAt.containsKey(m.id());
                        PreparedStatement ps = keep ? kept : fresh;
                        ps.setString(1, entityType);
                        ps.setString(2, topic);
                        ps.setInt(3, i);
                        ps.setString(4, blankToNull(m.messageType()));
                        ps.setString(5, m.idSource().getValue());
                        ps.setString(6, m.idExpression());
                        if (keep) {
                            ps.setInt(7, m.id());
                            ps.setObject(8, createdAt.get(m.id()));
                        }
                        ps.executeUpdate();
                    }
                }
            });
        }
    }

    private void inTransaction(com.joxette.db.ConfigTransactions.SqlWork work) throws SQLException {
        com.joxette.db.ConfigTransactions.run(duckDB, work);
    }

    // -------------------------------------------------------------------------
    // Message tagging rules (matcher-editor spec 9.1): ordered, ids, labelFrom
    // -------------------------------------------------------------------------

    public static final int MAX_TAGGING_RULES = 32;

    @FunctionalInterface
    public interface SqlSupplier<T> {
        T get() throws SQLException;
    }

    /**
     * Runs {@code work} under this repository's {@code synchronized (duckDB)}: a read-decide-write sequence (and the
     * version a response names) sees no other config writer of this process in between.
     */
    public <T> T underConfigLock(SqlSupplier<T> work) throws SQLException {
        synchronized (duckDB) {
            return work.get();
        }
    }

    /** A topic's stored tagging rules with their version (spec 5.6). */
    public record VersionedTagging(String version, List<TopicMatcherConfig> rules) {}

    public List<TopicMatcherConfig> listTopicMatchers(String topic) throws SQLException {
        List<TopicMatcherConfig> result = new ArrayList<>();
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement(
                    "SELECT topic, id, ordinal, message_type, label_from, id_source, id_expression"
                    + " FROM topic_message_type_matchers WHERE topic = ? ORDER BY ordinal")) {
                ps.setString(1, topic);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) result.add(readTaggingRule(rs));
                }
            }
        }
        return result;
    }

    public List<TopicMatcherConfig> listAllTopicMatchers() throws SQLException {
        List<TopicMatcherConfig> result = new ArrayList<>();
        synchronized (duckDB) {
            try (Statement st = duckDB.createStatement();
                 ResultSet rs = st.executeQuery("SELECT topic, id, ordinal, message_type, label_from, id_source, id_expression"
                         + " FROM topic_message_type_matchers ORDER BY topic, ordinal")) {
                while (rs.next()) result.add(readTaggingRule(rs));
            }
        }
        return result;
    }

    /** The topic's stored rules and their version, read in one critical section on the shared connection. */
    public VersionedTagging versionedTaggingRules(String topic) throws SQLException {
        synchronized (duckDB) {
            List<TopicMatcherConfig> rules = listTopicMatchers(topic);
            return new VersionedTagging(RuleListVersion.taggingRules(rules), rules);
        }
    }

    /**
     * Replaces the topic's rules by {@code rules} (also the reorder operation), ordinal = list index, conditional on
     * {@code ifMatch}, the raw {@code If-Match} value (null, blank or {@code *}: unconditional; see {@link IfMatch}). An
     * entry carrying one of the topic's ids keeps it; an entry without one gets a new id; the topic's other rules are
     * deleted. The read, the version check, the rewrite and the re-read the returned version is computed from run in ONE
     * transaction on this repository's connection. A mismatch is a 412 naming {@code currentVersion}; losing to a
     * concurrent writer of the config database is a 412 with {@code reason: "concurrent-write"}. Either way nothing
     * changes.
     */
    public VersionedTagging replaceTaggingRules(String topic, List<TopicMatcherConfig> rules, String ifMatch) throws SQLException {
        List<TopicMatcherConfig> normalized = rules.stream().map(ConfigRepository::normalizeTaggingRule).toList();
        validateTaggingRules(normalized);
        boolean conditional = IfMatch.tags(ifMatch) != null;
        String what = "tagging rules of topic '" + topic + "'";
        synchronized (duckDB) {
            VersionedTagging[] after = new VersionedTagging[1];
            try {
                inTransaction(() -> {
                    List<TopicMatcherConfig> current = listTopicMatchers(topic);
                    String version = RuleListVersion.taggingRules(current);
                    if (!IfMatch.matches(ifMatch, version)) {
                        throw PreconditionFailedException.listChanged(what, String.join(", ", IfMatch.tags(ifMatch)), version);
                    }
                    Set<Integer> own = new HashSet<>();
                    for (TopicMatcherConfig r : current) own.add(r.id());
                    Set<Integer> listed = new HashSet<>();
                    for (TopicMatcherConfig r : normalized) {
                        if (r.id() == null) continue;
                        if (!own.contains(r.id())) {
                            throw ValidationException.field("rules", "rule id " + r.id() + " does not belong to topic " + topic);
                        }
                        if (!listed.add(r.id())) throw ValidationException.field("rules", "rule id " + r.id() + " is listed more than once");
                    }
                    rewriteTaggingRules(topic, normalized);
                    after[0] = versionedTaggingRules(topic);   // the re-read, inside the same transaction
                });
            } catch (SQLException e) {
                if (conditional && ConfigTransactions.lostRace(e)) {
                    PreconditionFailedException lost = PreconditionFailedException.concurrentWrite(what);
                    lost.initCause(e);
                    throw lost;
                }
                throw e;
            }
            return after[0];
        }
    }

    /** Inserts {@code rule} at {@code position} (null = append). */
    public TopicMatcherConfig insertTaggingRule(String topic, TopicMatcherConfig rule, Integer position) throws SQLException {
        TopicMatcherConfig r = normalizeTaggingRule(rule).withId(null);
        synchronized (duckDB) {
            List<TopicMatcherConfig> list = new ArrayList<>(listTopicMatchers(topic));
            int at = position == null ? list.size() : position;
            if (at < 0 || at > list.size()) throw ValidationException.field("position", "must be between 0 and " + list.size());
            list.add(at, r);
            if (list.size() > MAX_TAGGING_RULES) throw tooManyTaggingRules();
            validateTaggingChange(list, at);
            rewriteTaggingRules(topic, list);
            return listTopicMatchers(topic).get(at);
        }
    }

    /**
     * Changes one rule in place; null arguments keep the current value, except that a rule becoming {@code key}-sourced or
     * {@code firstKey} without an {@code idExpression} drops its stored expression.
     */
    public TopicMatcherConfig updateTaggingRule(String topic, int id, String messageType, LabelFrom labelFrom, IdSource idSource,
                                                String idExpression) throws SQLException {
        synchronized (duckDB) {
            List<TopicMatcherConfig> list = new ArrayList<>(listTopicMatchers(topic));
            int index = indexOfTaggingRule(list, id);
            if (index < 0) throw new ResourceNotFoundException("No tagging rule " + id + " for topic " + topic);
            TopicMatcherConfig old = list.get(index);
            LabelFrom from = labelFrom == null ? old.labelFrom() : labelFrom;
            String label = messageType != null ? messageType : from == LabelFrom.LITERAL ? old.messageType() : null;
            IdSource source = idSource == null ? old.idSource() : idSource;
            // A rule that becomes key-sourced or firstKey has no use for its old expression: clear it unless one is sent.
            boolean dropsExpression = (source == IdSource.KEY && old.idSource() != IdSource.KEY)
                    || (from == LabelFrom.FIRST_KEY && old.labelFrom() != LabelFrom.FIRST_KEY);
            String expression = idExpression != null ? idExpression : dropsExpression ? null : old.idExpression();
            TopicMatcherConfig updated = normalizeTaggingRule(new TopicMatcherConfig(topic, old.id(), old.ordinal(), label, from,
                    source, expression));
            list.set(index, updated);
            validateTaggingChange(list, index);
            rewriteTaggingRules(topic, list);
            return listTopicMatchers(topic).get(index);
        }
    }

    public boolean deleteTaggingRuleById(String topic, int id) throws SQLException {
        synchronized (duckDB) {
            List<TopicMatcherConfig> list = new ArrayList<>(listTopicMatchers(topic));
            int index = indexOfTaggingRule(list, id);
            if (index < 0) return false;
            list.remove(index);
            rewriteTaggingRules(topic, list);
            return true;
        }
    }

    /**
     * Deprecated label-addressed upsert (one release, spec 9.1): exactly one literal rule labelled {@code messageType} is
     * updated in place; none: a literal rule is appended; several: 409.
     */
    @Deprecated
    public TopicMatcherConfig upsertTopicMatcher(String topic, String messageType, String idSource, String idExpression)
            throws SQLException {
        IdSource source = IdSource.fromValue(idSource);
        synchronized (duckDB) {
            List<TopicMatcherConfig> list = new ArrayList<>(listTopicMatchers(topic));
            int index = indexOfLiteral(list, messageType, topic);
            if (index < 0) return insertTaggingRule(topic, new TopicMatcherConfig(topic, messageType, source, idExpression), null);
            TopicMatcherConfig old = list.get(index);
            list.set(index, normalizeTaggingRule(new TopicMatcherConfig(topic, old.id(), old.ordinal(), messageType,
                    LabelFrom.LITERAL, source, idExpression)));
            validateTaggingChange(list, index);
            rewriteTaggingRules(topic, list);
            return listTopicMatchers(topic).get(index);
        }
    }

    /** Deprecated label-addressed delete (one release): false when no literal rule has the label; 409 when several do. */
    @Deprecated
    public boolean deleteTopicMatcher(String topic, String messageType) throws SQLException {
        synchronized (duckDB) {
            List<TopicMatcherConfig> list = listTopicMatchers(topic);
            int index = indexOfLiteral(list, messageType, topic);
            return index >= 0 && deleteTaggingRuleById(topic, list.get(index).id());
        }
    }

    /** Null labelFrom → literal; a blank label or expression → null; labels trimmed. */
    public static TopicMatcherConfig normalizeTaggingRule(TopicMatcherConfig r) {
        LabelFrom from = r.labelFrom() == null ? LabelFrom.LITERAL : r.labelFrom();
        String label = r.messageType() == null || r.messageType().isBlank() ? null : r.messageType().trim();
        String expression = r.idExpression() == null || r.idExpression().isBlank() ? null : r.idExpression();
        return new TopicMatcherConfig(r.topic(), r.id(), r.ordinal(), label, from, r.idSource(), expression);
    }

    /** One rule's own fields (spec 9.1). */
    public static void validateTaggingRule(TopicMatcherConfig r) {
        if (r.idSource() == null) throw ValidationException.field("idSource", "is required (key, value or header)");
        LabelFrom from = r.labelFrom() == null ? LabelFrom.LITERAL : r.labelFrom();
        if (from == LabelFrom.LITERAL && r.messageType() == null) {
            throw ValidationException.field("messageType", "is required for labelFrom literal");
        }
        if (from != LabelFrom.LITERAL && r.messageType() != null) {
            throw ValidationException.field("messageType", "must be empty unless labelFrom is literal (the label comes from the message)");
        }
        if (from == LabelFrom.FIRST_KEY) {
            if (r.idSource() != IdSource.VALUE) throw ValidationException.field("idSource", "must be value for labelFrom firstKey");
            if (r.idExpression() != null) throw ValidationException.field("idExpression", "must be empty for labelFrom firstKey");
            return;
        }
        if (r.idSource() != IdSource.KEY && r.idExpression() == null) {
            throw ValidationException.field("idExpression", "an expression is required for source " + r.idSource().getValue());
        }
    }

    /** At most 32; each rule valid; no exact duplicates (source, expression and labelFrom, whatever the labels). */
    public static void validateTaggingRules(List<TopicMatcherConfig> rules) {
        if (rules.size() > MAX_TAGGING_RULES) throw tooManyTaggingRules();
        Map<String, Integer> seen = new HashMap<>();
        for (int i = 0; i < rules.size(); i++) {
            TopicMatcherConfig r = rules.get(i);
            validateTaggingRule(r);
            Integer first = seen.putIfAbsent(taggingIdentity(r), i);
            if (first != null) throw duplicateTaggingRule(rules, first, i);
        }
    }

    /** Index of the later rule of the first exact duplicate pair, or -1. */
    public static int taggingDuplicateOf(List<TopicMatcherConfig> rules) {
        Set<String> seen = new HashSet<>();
        for (int i = 0; i < rules.size(); i++) {
            if (rules.get(i) == null || rules.get(i).idSource() == null) continue;
            if (!seen.add(taggingIdentity(rules.get(i)))) return i;
        }
        return -1;
    }

    private void validateTaggingChange(List<TopicMatcherConfig> list, int changed) {
        TopicMatcherConfig r = list.get(changed);
        validateTaggingRule(r);
        String identity = taggingIdentity(r);
        for (int i = 0; i < list.size(); i++) {
            if (i != changed && taggingIdentity(list.get(i)).equals(identity)) throw duplicateTaggingRule(list, Math.min(i, changed), Math.max(i, changed));
        }
    }

    private static String taggingIdentity(TopicMatcherConfig r) {
        LabelFrom from = r.labelFrom() == null ? LabelFrom.LITERAL : r.labelFrom();
        String source = r.idSource() == null ? "" : r.idSource().getValue();
        String expression = r.idSource() == IdSource.KEY || from == LabelFrom.FIRST_KEY || r.idExpression() == null
                ? "" : r.idExpression().trim();
        return source + '\u0000' + expression + '\u0000' + from.wire();
    }

    private static ValidationException tooManyTaggingRules() {
        return ValidationException.field("rules", "at most " + MAX_TAGGING_RULES + " tagging rules per topic");
    }

    private static ValidationException duplicateTaggingRule(List<TopicMatcherConfig> list, int first, int second) {
        TopicMatcherConfig r = list.get(second);
        return ValidationException.field("rules", "duplicate rule (" + r.idSource().getValue()
                + (r.idExpression() == null ? "" : " " + r.idExpression()) + ", labelFrom " + r.labelFrom().wire() + "): "
                + describeTagging(list, first) + " and " + describeTagging(list, second)
                + " are the same; the second can never win, remove one");
    }

    private static String describeTagging(List<TopicMatcherConfig> list, int index) {
        TopicMatcherConfig r = list.get(index);
        List<String> parts = new ArrayList<>();
        if (r.id() != null) parts.add("id " + r.id());
        if (r.messageType() != null) parts.add("label '" + r.messageType() + "'");
        return "[" + index + "]" + (parts.isEmpty() ? "" : " (" + String.join(", ", parts) + ")");
    }

    private static int indexOfTaggingRule(List<TopicMatcherConfig> list, int id) {
        for (int i = 0; i < list.size(); i++) if (list.get(i).id() != null && list.get(i).id() == id) return i;
        return -1;
    }

    private static int indexOfLiteral(List<TopicMatcherConfig> list, String label, String topic) {
        if (label == null) return -1;
        int found = -1;
        for (int i = 0; i < list.size(); i++) {
            TopicMatcherConfig r = list.get(i);
            if (r.labelFrom() != LabelFrom.LITERAL || !label.equals(r.messageType())) continue;
            if (found >= 0) throw new ConflictException("Several tagging rules of topic " + topic + " are labelled '" + label
                    + "'; address them by id");
            found = i;
        }
        return found;
    }

    private static TopicMatcherConfig readTaggingRule(ResultSet rs) throws SQLException {
        return new TopicMatcherConfig(rs.getString("topic"), rs.getInt("id"), rs.getInt("ordinal"), rs.getString("message_type"),
                LabelFrom.fromWire(rs.getString("label_from")), IdSource.fromValue(rs.getString("id_source")),
                rs.getString("id_expression"));
    }

    /** DELETE + INSERT in one transaction; ordinal = list index; kept ids are re-used. */
    private void rewriteTaggingRules(String topic, List<TopicMatcherConfig> rules) throws SQLException {
        synchronized (duckDB) {
            inTransaction(() -> {
                Set<Integer> existing = new HashSet<>();
                try (PreparedStatement ps = duckDB.prepareStatement("SELECT id FROM topic_message_type_matchers WHERE topic = ?")) {
                    ps.setString(1, topic);
                    try (ResultSet rs = ps.executeQuery()) {
                        while (rs.next()) existing.add(rs.getInt(1));
                    }
                }
                try (PreparedStatement del = duckDB.prepareStatement("DELETE FROM topic_message_type_matchers WHERE topic = ?")) {
                    del.setString(1, topic);
                    del.executeUpdate();
                }
                if (rules.isEmpty()) return;
                try (PreparedStatement kept = duckDB.prepareStatement("""
                        INSERT INTO topic_message_type_matchers (topic, ordinal, message_type, label_from, id_source, id_expression, id)
                        VALUES (?, ?, ?, ?, ?, ?, ?)""");
                     PreparedStatement fresh = duckDB.prepareStatement("""
                        INSERT INTO topic_message_type_matchers (topic, ordinal, message_type, label_from, id_source, id_expression)
                        VALUES (?, ?, ?, ?, ?, ?)""")) {
                    for (int i = 0; i < rules.size(); i++) {
                        TopicMatcherConfig r = rules.get(i);
                        boolean keep = r.id() != null && existing.contains(r.id());
                        PreparedStatement ps = keep ? kept : fresh;
                        ps.setString(1, topic);
                        ps.setInt(2, i);
                        ps.setString(3, r.messageType());
                        ps.setString(4, (r.labelFrom() == null ? LabelFrom.LITERAL : r.labelFrom()).wire());
                        ps.setString(5, r.idSource().getValue());
                        ps.setString(6, r.idExpression());
                        if (keep) ps.setInt(7, r.id());
                        ps.executeUpdate();
                    }
                }
            });
        }
    }

    // -------------------------------------------------------------------------
    // Counts (used by ConfigController for the domain summary)
    // -------------------------------------------------------------------------

    public int countTopics() throws SQLException {
        synchronized (duckDB) {
            try (Statement st = duckDB.createStatement();
                 ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM topic_configs")) {
                return rs.next() ? rs.getInt(1) : 0;
            }
        }
    }

    public int countEntityTypes() throws SQLException {
        synchronized (duckDB) {
            try (Statement st = duckDB.createStatement();
                 ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM entity_type_configs")) {
                return rs.next() ? rs.getInt(1) : 0;
            }
        }
    }

    public int countSourceMappings() throws SQLException {
        synchronized (duckDB) {
            try (Statement st = duckDB.createStatement();
                 ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM entity_source_mappings")) {
                return rs.next() ? rs.getInt(1) : 0;
            }
        }
    }

    // -------------------------------------------------------------------------
    // Bootstrap seeding
    // -------------------------------------------------------------------------

    private void seedFromBootstrap() throws SQLException {
        synchronized (duckDB) {
            // Topics
            try (PreparedStatement ps = duckDB.prepareStatement("""
                    INSERT INTO topic_configs (topic, mode, paused, start_from) VALUES (?, ?, false, ?)
                    ON CONFLICT DO NOTHING
                    """)) {
                for (var e : properties.getBootstrap().getTopics()) {
                    ps.setString(1, e.getTopic());
                    ps.setString(2, e.getMode());
                    // Normalise: only "earliest" is a special token; anything else defaults to "latest"
                    ps.setString(3, "earliest".equals(e.getStartFrom()) ? "earliest" : "latest");
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            // Entity types
            try (PreparedStatement ps = duckDB.prepareStatement("""
                    INSERT INTO entity_type_configs (entity_type, bucket_count) VALUES (?, ?)
                    ON CONFLICT DO NOTHING
                    """)) {
                for (var e : properties.getBootstrap().getEntities()) {
                    ps.setString(1, e.getType());
                    ps.setInt(2, e.getBuckets());
                    ps.addBatch();
                }
                ps.executeBatch();
            }
            // Source mappings + matchers
            Set<String> seededPairs = new HashSet<>();
            try (PreparedStatement psMapping = duckDB.prepareStatement("""
                    INSERT INTO entity_source_mappings (entity_type, topic, mode)
                    VALUES (?, ?, ?)
                    ON CONFLICT DO NOTHING
                    """);
                 PreparedStatement psMatcher = duckDB.prepareStatement("""
                    INSERT INTO entity_source_matchers
                        (entity_type, topic, ordinal, message_type, id_source, id_expression)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """)) {
                for (var e : properties.getBootstrap().getEntities()) {
                    for (var src : e.getSources()) {
                        TopicMode m = TopicMode.BOTH.getValue().equals(src.getMode())
                                ? TopicMode.BOTH : TopicMode.ENTITY_ONLY;
                        psMapping.setString(1, e.getType());
                        psMapping.setString(2, src.getTopic());
                        psMapping.setString(3, m.getValue());
                        psMapping.addBatch();

                        // Seeding runs on every start: a pair is seeded only while it has no matchers (after that the
                        // REST API owns the list), and only once when YAML lists the pair twice. YAML list order is
                        // the ordinal; the label may be absent. An invalid list is logged and skipped.
                        if (!seededPairs.add(e.getType() + '\u0000' + src.getTopic())) {
                            log.warn("Bootstrap lists entity source {}/{} more than once; only the first matcher list "
                                    + "is seeded", e.getType(), src.getTopic());
                            continue;
                        }
                        if (!listMatchers(e.getType(), src.getTopic()).isEmpty()) continue;
                        List<EntitySourceConfig.MatcherConfig> yaml = new ArrayList<>();
                        try {
                            for (var matcher : src.getMatchers()) {
                                yaml.add(new EntitySourceConfig.MatcherConfig(blankToNull(matcher.getMessageType()),
                                        matcher.getSource() == null ? null : IdSource.fromValue(matcher.getSource()),
                                        matcher.getExpression()));
                            }
                            validateMatchers(yaml);
                        } catch (IllegalArgumentException | ValidationException invalid) {
                            log.warn("Bootstrap matchers of {}/{} not seeded: {}", e.getType(), src.getTopic(),
                                    invalid.getMessage());
                            continue;
                        }
                        int ordinal = 0;
                        for (var matcher : yaml) {
                            psMatcher.setString(1, e.getType());
                            psMatcher.setString(2, src.getTopic());
                            psMatcher.setInt(3, ordinal++);
                            psMatcher.setString(4, matcher.messageType());
                            psMatcher.setString(5, matcher.idSource().getValue());
                            psMatcher.setString(6, matcher.idExpression());
                            psMatcher.addBatch();
                        }
                    }
                }
                psMapping.executeBatch();
                psMatcher.executeBatch();
            }
        }
    }

    // -------------------------------------------------------------------------
    // Validation
    // -------------------------------------------------------------------------

}
