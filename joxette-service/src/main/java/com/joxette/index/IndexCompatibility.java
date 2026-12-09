package com.joxette.index;

import com.joxette.management.IdSource;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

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

    /** The newest registered stamp of {@code topic}, or null when it has none. */
    public static String newestStamp(StampRegistry.Snapshot s, String topic) {
        List<String> stamps = s.stampsByTopic().getOrDefault(topic, List.of());
        return stamps.isEmpty() ? null : stamps.getFirst();
    }

    /** Known, written under today's extraction semantics, and (defensively) a config of this very topic (spec 7.2). */
    private static boolean usable(TopicIndexPlan.CanonicalConfig c, String topic) {
        return c != null && c.algo() == TopicIndexPlan.ALGO && topic.equals(c.topic());
    }
}
