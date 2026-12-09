package com.joxette.index;

import com.joxette.management.IdSource;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

/** Spec 7.4: which stamps' rows may be read from the index for a dimension. Pure functions over a registry snapshot. */
public final class IndexCompatibility {

    private IndexCompatibility() {}

    /** Spec 8.1: a json field of type string/long/boolean, or a header/key field of type string, can stand in. */
    public static boolean substitutable(IndexedFieldConfig f) {
        return switch (f.source()) {
            case VALUE -> f.type() == IndexedFieldType.STRING || f.type() == IndexedFieldType.LONG
                    || f.type() == IndexedFieldType.BOOLEAN;
            case HEADER, KEY -> f.type() == IndexedFieldType.STRING;
        };
    }

    /** Today's field of {@code topic} that reads exactly (source, expression) and can stand in for it. */
    public static Optional<IndexedFieldConfig> currentField(StampRegistry.Snapshot s, String topic, IdSource source,
                                                            String expression) {
        for (IndexedFieldConfig f : s.currentFields().getOrDefault(topic, List.of())) {
            if (f.source() != source) continue;
            if (source != IdSource.KEY && !Objects.equals(f.expression(), expression)) continue;
            if (substitutable(f)) return Optional.of(f);
        }
        return Optional.empty();
    }

    /**
     * Stamps of {@code topic} whose config has exactly {@code field} (name, source, expression, type) under the current
     * {@code algo}. Spec 7.4 allows any name with the same definition; v1 doesn't follow renames, so a renamed field's
     * older stamps fall back (safe).
     */
    public static Set<String> fieldStamps(StampRegistry.Snapshot s, String topic, IndexedFieldConfig field) {
        Set<String> out = new LinkedHashSet<>();
        for (String stamp : s.stampsByTopic().getOrDefault(topic, List.of())) {
            TopicIndexPlan.CanonicalConfig c = s.byStamp().get(stamp);
            if (usable(c, topic) && c.fields().contains(field)) out.add(stamp);
        }
        return out;
    }

    /** Stamps of {@code topic} whose config routes entity type {@code type} (any matchers). */
    public static Set<String> entityStamps(StampRegistry.Snapshot s, String topic, String type) {
        Set<String> out = new LinkedHashSet<>();
        for (String stamp : s.stampsByTopic().getOrDefault(topic, List.of())) {
            TopicIndexPlan.CanonicalConfig c = s.byStamp().get(stamp);
            if (usable(c, topic) && c.entityTypes().contains(type)) out.add(stamp);
        }
        return out;
    }

    /** The entity types a stamp's rows carry ids for; null when the stamp is unknown or of another algo. */
    public static Set<String> stampEntityTypes(StampRegistry.Snapshot s, String stamp) {
        TopicIndexPlan.CanonicalConfig c = s.byStamp().get(stamp);
        return c == null || c.algo() != TopicIndexPlan.ALGO ? null : c.entityTypes();
    }

    /** A matcher id seen in a stamp: its current name (null when unnamed or deleted) and its position in that stamp. */
    public record MatcherName(long id, String name, int ordinal) {}

    /**
     * Spec 8.8: every matcher id the stamps of {@code topics} record for {@code type}, each once, with its ordinal in the
     * newest stamp that lists it. "Newest" is the stamp the live router writes today ({@code todaysStamp}, topic → stamp
     * or null) first: the registry's order is by first registration, which is stale after a config revert (the reverted-to
     * stamp keeps its old first use). Ids no longer in today's config (deleted, or moved to a stamp no longer written)
     * then follow, from the most recently first-registered stamp listing them ({@link #newestStamp}'s order), so a
     * reordered or deleted matcher keeps a position it recorded under. Unknown stamps and stamps of another
     * {@code algo} or topic are skipped.
     */
    public static List<MatcherName> matcherNames(StampRegistry.Snapshot s, List<String> topics, String type,
                                                 Function<String, String> todaysStamp) {
        Map<Long, MatcherName> out = new LinkedHashMap<>();
        for (String topic : topics) {
            String today = todaysStamp.apply(topic);
            if (today != null && s.stampsByTopic().getOrDefault(topic, List.of()).contains(today)) {
                addMatchers(out, s, topic, today, type);
            }
        }
        for (String topic : topics) {
            for (String stamp : s.stampsByTopic().getOrDefault(topic, List.of())) addMatchers(out, s, topic, stamp, type);
        }
        return new ArrayList<>(out.values());
    }

    /** {@link #matcherNames(StampRegistry.Snapshot, List, String, Function)} without the live router: registry order only. */
    public static List<MatcherName> matcherNames(StampRegistry.Snapshot s, List<String> topics, String type) {
        return matcherNames(s, topics, type, t -> null);
    }

    private static void addMatchers(Map<Long, MatcherName> out, StampRegistry.Snapshot s, String topic, String stamp,
                                    String type) {
        TopicIndexPlan.CanonicalConfig c = s.byStamp().get(stamp);
        if (!usable(c, topic)) return;
        List<Long> ids = c.matcherIds().getOrDefault(type, List.of());
        for (int i = 0; i < ids.size(); i++) {
            Long id = ids.get(i);
            if (id != null) out.putIfAbsent(id, new MatcherName(id, s.matcherNames().get(id), i));
        }
    }

    /**
     * The most recently <em>first-registered</em> stamp of {@code topic}, or null when it has none. Not necessarily the
     * stamp the recorder writes today: after a config revert (v1 → v2 → v1) it returns v2, whose rows may be few. Callers
     * must intersect it with a compatibility set, or prefer {@code MessageRouter.currentStamp} for "today's stamp".
     */
    public static String newestStamp(StampRegistry.Snapshot s, String topic) {
        List<String> stamps = s.stampsByTopic().getOrDefault(topic, List.of());
        return stamps.isEmpty() ? null : stamps.getFirst();
    }

    /** Known, written under today's extraction semantics, and (defensively) a config of this very topic (spec 7.2). */
    private static boolean usable(TopicIndexPlan.CanonicalConfig c, String topic) {
        return c != null && c.algo() == TopicIndexPlan.ALGO && topic.equals(c.topic());
    }
}
