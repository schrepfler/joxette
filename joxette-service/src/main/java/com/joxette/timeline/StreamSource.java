package com.joxette.timeline;

import com.joxette.api.error.ValidationException;
import com.joxette.db.SchemaManager;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/** Exactly one of {@code topics=a,b,c}, {@code entity=<type>:<id>} or {@code entityType=<type>}. */
public sealed interface StreamSource {

    record Topics(List<String> topics) implements StreamSource {
        public Topics {
            topics = List.copyOf(topics);
        }
    }

    record Entity(String type, String id) implements StreamSource {}

    /** Every entity of one type: the whole {@code lake.main.entity_<type>} table. */
    record EntityType(String type) implements StreamSource {}

    static StreamSource parse(String topics, String entity, String entityType) {
        boolean hasTopics = topics != null && !topics.isBlank();
        boolean hasEntity = entity != null && !entity.isBlank();
        boolean hasEntityType = entityType != null && !entityType.isBlank();
        int given = (hasTopics ? 1 : 0) + (hasEntity ? 1 : 0) + (hasEntityType ? 1 : 0);
        if (given != 1) {
            throw ValidationException.field("source", "give exactly one of topics=<a,b>, entity=<type>:<id> or entityType=<type>");
        }
        if (hasEntityType) {
            SchemaManager.validateEntityType(entityType);
            // the table name is built from it
            if (!StreamLimits.ENTITY_TYPE.matcher(entityType).matches()) {
                throw ValidationException.field("entityType", "at most 64 characters");
            }
            return new EntityType(entityType);
        }
        if (hasEntity) {
            int colon = entity.indexOf(':');
            if (colon <= 0 || colon == entity.length() - 1) {
                throw ValidationException.field("entity", "must be <type>:<id> (got '" + entity + "')");
            }
            String type = entity.substring(0, colon);
            String id = entity.substring(colon + 1);
            SchemaManager.validateEntityType(type);
            if (id.length() > StreamLimits.MAX_ENTITY_ID_CHARS) {
                throw ValidationException.field("entity", "id longer than " + StreamLimits.MAX_ENTITY_ID_CHARS + " characters");
            }
            return new Entity(type, id);
        }
        Set<String> unique = new LinkedHashSet<>();
        for (String part : topics.split(",")) {
            String t = part.trim();
            if (t.isEmpty()) continue;
            if (!StreamLimits.TOPIC.matcher(t).matches()) {
                throw ValidationException.field("topics", "'" + t + "' is not a valid topic name");
            }
            unique.add(t);
        }
        if (unique.isEmpty()) throw ValidationException.field("topics", "give at least one topic");
        if (unique.size() > StreamLimits.MAX_TOPICS) {
            throw ValidationException.field("topics", "at most " + StreamLimits.MAX_TOPICS + " topics");
        }
        return new Topics(new ArrayList<>(unique));
    }
}
