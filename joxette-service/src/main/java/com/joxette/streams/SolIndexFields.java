package com.joxette.streams;

import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.StampRegistry;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig;
import org.springframework.stereotype.Component;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;

/** The metadata-index fields (as SOL {@code ix_<name>} dims) of an entity type's source topics. */
@Component
public class SolIndexFields {

    /** @param name already prefixed ({@code ix_<name>}); {@code type} is the {@code IndexedFieldType} wire name */
    public record SolIndexField(String name, String type, String source, String expression, List<String> topics) {}

    private final StampRegistry stamps;
    private final ConfigRepository config;

    public SolIndexFields(StampRegistry stamps, ConfigRepository config) {
        this.stamps = stamps;
        this.config = config;
    }

    /** Source topics of the type that have indexed fields today, with those fields. */
    public Map<String, List<IndexedFieldConfig>> fieldsByTopic(String entityType) {
        Map<String, List<IndexedFieldConfig>> current = stamps.current().currentFields();
        Map<String, List<IndexedFieldConfig>> out = new TreeMap<>();
        List<EntitySourceConfig> sources;
        try {
            sources = config.listSources(entityType);
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot list the sources of " + entityType, e);
        }
        for (EntitySourceConfig s : sources) {
            List<IndexedFieldConfig> fields = current.get(s.topic());
            if (fields != null && !fields.isEmpty()) out.put(s.topic(), fields);
        }
        return out;
    }

    public List<SolIndexField> describe(String entityType) {
        record Def(String name, String type, String source, String expression) {}
        Map<Def, TreeSet<String>> byDef = new LinkedHashMap<>();
        fieldsByTopic(entityType).forEach((topic, fields) -> {
            for (IndexedFieldConfig f : fields) {
                byDef.computeIfAbsent(new Def(SolFieldPlan.IX_PREFIX + f.name(), f.type().wire(),
                        f.source().getValue(), f.expression()), d -> new TreeSet<>()).add(topic);
            }
        });
        List<SolIndexField> out = new ArrayList<>();
        byDef.forEach((d, topics) -> out.add(new SolIndexField(d.name(), d.type(), d.source(),
                d.expression(), List.copyOf(topics))));
        out.sort(Comparator.comparing(SolIndexField::name)
                .thenComparing(f -> f.expression() == null ? "" : f.expression()));
        return out;
    }
}
