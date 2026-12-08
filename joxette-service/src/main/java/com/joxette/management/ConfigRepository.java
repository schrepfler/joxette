package com.joxette.management;

import com.joxette.api.error.ConflictException;
import com.joxette.api.error.ResourceNotFoundException;
import com.joxette.api.error.ValidationException;
import com.joxette.config.JoxetteProperties;
import jakarta.annotation.PostConstruct;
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
     * An invalid matcher list is rejected before anything is written.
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
     * Deprecated label-addressed write (spec 4.6), removed in Task A4 when the controller moves to
     * {@link #insertMatcher}/{@link #updateMatcher}. When exactly one matcher of the pair has {@code matcher}'s label it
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
            validateMatchers(list);
            rewriteMatchers(entityType, topic, list);
            return listMatchers(entityType, topic).get(index);
        }
    }

    /**
     * Deprecated label-addressed delete (spec 4.4/4.6), removed in Task A4 when the controller deletes by id.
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

    /**
     * Replaces the pair's matchers by {@code matchers}, ordinal = list index. An entry carrying one of the pair's ids
     * keeps it; an entry without one gets a new id; the pair's other matchers are deleted. This is also the reorder
     * operation.
     */
    public List<EntitySourceConfig.MatcherConfig> replaceMatchers(String entityType, String topic,
            List<EntitySourceConfig.MatcherConfig> matchers) throws SQLException {
        validateMatchers(matchers);
        synchronized (duckDB) {
            Set<Integer> own = new HashSet<>();
            for (EntitySourceConfig.MatcherConfig m : listMatchers(entityType, topic)) own.add(m.id());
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
            return listMatchers(entityType, topic);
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
            validateMatchers(list);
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
            validateMatchers(list);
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

    /** At most 32 per pair; a source; an expression for value/header; no exact (source, expression) duplicates. */
    public static void validateMatchers(List<EntitySourceConfig.MatcherConfig> matchers) {
        if (matchers.size() > MAX_MATCHERS_PER_SOURCE) {
            throw ValidationException.field("matchers",
                    "at most " + MAX_MATCHERS_PER_SOURCE + " matchers per entity type and topic");
        }
        Set<String> seen = new HashSet<>();
        for (EntitySourceConfig.MatcherConfig m : matchers) {
            if (m.idSource() == null) throw ValidationException.field("idSource", "is required (key, value or header)");
            boolean needsExpression = m.idSource() != IdSource.KEY;
            if (needsExpression && (m.idExpression() == null || m.idExpression().isBlank())) {
                throw ValidationException.field("idExpression",
                        "an expression is required for source " + m.idSource().getValue());
            }
            String identity = m.idSource().getValue() + '\u0000' + (needsExpression ? m.idExpression().trim() : "");
            if (!seen.add(identity)) {
                throw ValidationException.field("matchers", "duplicate matcher (" + m.idSource().getValue()
                        + (needsExpression ? " " + m.idExpression() : "") + "): the second can never win");
            }
        }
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
     * Rewrites the pair's rows: one DELETE, then one INSERT per matcher (ordinal = list index, kept ids re-used), each
     * autocommitted, all under the shared monitor so no other statement runs in between. Not one transaction because
     * DuckDB checks UNIQUE/PRIMARY KEY eagerly: re-inserting an ordinal or id deleted earlier in the same transaction
     * fails. Callers validate first, so the INSERTs only fail on a database error.
     */
    private void rewriteMatchers(String entityType, String topic, List<EntitySourceConfig.MatcherConfig> matchers)
            throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement del = duckDB.prepareStatement(
                    "DELETE FROM entity_source_matchers WHERE entity_type = ? AND topic = ?")) {
                del.setString(1, entityType);
                del.setString(2, topic);
                del.executeUpdate();
            }
            if (matchers.isEmpty()) return;
            try (PreparedStatement withId = duckDB.prepareStatement("""
                    INSERT INTO entity_source_matchers
                        (id, entity_type, topic, ordinal, message_type, id_source, id_expression)
                    VALUES (?, ?, ?, ?, ?, ?, ?)""");
                 PreparedStatement newId = duckDB.prepareStatement("""
                    INSERT INTO entity_source_matchers
                        (entity_type, topic, ordinal, message_type, id_source, id_expression)
                    VALUES (?, ?, ?, ?, ?, ?)""")) {
                for (int i = 0; i < matchers.size(); i++) {
                    EntitySourceConfig.MatcherConfig m = matchers.get(i);
                    PreparedStatement ps = m.id() != null ? withId : newId;
                    int p = 1;
                    if (m.id() != null) ps.setInt(p++, m.id());
                    ps.setString(p++, entityType);
                    ps.setString(p++, topic);
                    ps.setInt(p++, i);
                    ps.setString(p++, blankToNull(m.messageType()));
                    ps.setString(p++, m.idSource().getValue());
                    ps.setString(p, m.idExpression());
                    ps.executeUpdate();
                }
            }
        }
    }

    // -------------------------------------------------------------------------
    // Topic message-type matchers CRUD
    // -------------------------------------------------------------------------

    public List<TopicMatcherConfig> listTopicMatchers(String topic) throws SQLException {
        List<TopicMatcherConfig> result = new ArrayList<>();
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement(
                    "SELECT topic, message_type, id_source, id_expression" +
                    " FROM topic_message_type_matchers WHERE topic = ?" +
                    " ORDER BY rowid")) {
                ps.setString(1, topic);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        result.add(new TopicMatcherConfig(
                                rs.getString("topic"),
                                rs.getString("message_type"),
                                IdSource.fromValue(rs.getString("id_source")),
                                rs.getString("id_expression")));
                    }
                }
            }
        }
        return result;
    }

    public List<TopicMatcherConfig> listAllTopicMatchers() throws SQLException {
        List<TopicMatcherConfig> result = new ArrayList<>();
        synchronized (duckDB) {
            try (Statement st = duckDB.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT topic, message_type, id_source, id_expression" +
                         " FROM topic_message_type_matchers ORDER BY topic, rowid")) {
                while (rs.next()) {
                    result.add(new TopicMatcherConfig(
                            rs.getString("topic"),
                            rs.getString("message_type"),
                            IdSource.fromValue(rs.getString("id_source")),
                            rs.getString("id_expression")));
                }
            }
        }
        return result;
    }

    public TopicMatcherConfig upsertTopicMatcher(String topic, String messageType,
                                                  String idSource, String idExpression)
            throws SQLException {
        IdSource resolvedIdSource = IdSource.fromValue(idSource);
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement("""
                    INSERT INTO topic_message_type_matchers (topic, message_type, id_source, id_expression)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT (topic, message_type) DO UPDATE SET
                        id_source    = excluded.id_source,
                        id_expression = excluded.id_expression
                    """)) {
                ps.setString(1, topic);
                ps.setString(2, messageType);
                ps.setString(3, resolvedIdSource.getValue());
                ps.setString(4, idExpression);
                ps.executeUpdate();
            }
        }
        return new TopicMatcherConfig(topic, messageType, resolvedIdSource, idExpression);
    }

    public boolean deleteTopicMatcher(String topic, String messageType) throws SQLException {
        synchronized (duckDB) {
            try (PreparedStatement ps = duckDB.prepareStatement(
                    "DELETE FROM topic_message_type_matchers WHERE topic = ? AND message_type = ?")) {
                ps.setString(1, topic);
                ps.setString(2, messageType);
                return ps.executeUpdate() > 0;
            }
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
                        // REST API owns the list). YAML list order is the ordinal; the label may be absent.
                        if (!listMatchers(e.getType(), src.getTopic()).isEmpty()) continue;
                        int ordinal = 0;
                        for (var matcher : src.getMatchers()) {
                            psMatcher.setString(1, e.getType());
                            psMatcher.setString(2, src.getTopic());
                            psMatcher.setInt(3, ordinal++);
                            psMatcher.setString(4, blankToNull(matcher.getMessageType()));
                            psMatcher.setString(5, matcher.getSource());
                            psMatcher.setString(6, matcher.getExpression());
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
