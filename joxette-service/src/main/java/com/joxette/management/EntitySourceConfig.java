package com.joxette.management;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.ArrayList;
import java.util.List;

/**
 * Persisted source-mapping for an entity type: which topic feeds it, the
 * per-mapping cassette mode, and the list of message-variant matchers.
 *
 * <h2>Mode semantics</h2>
 * <dl>
 *   <dt>{@code "entity_only"}</dt>
 *   <dd>Messages from {@code topic} are written only to the entity cassette.</dd>
 *   <dt>{@code "both"}</dt>
 *   <dd>Messages from {@code topic} are written to both the entity and general
 *       cassettes.</dd>
 * </dl>
 *
 * <h2>Matchers</h2>
 * <p>Each matcher says where one message variant carries the entity's ID. The router
 * tries matchers in {@code ordinal} order and stops at the first one that yields an ID.
 */
public record EntitySourceConfig(
        String entityType,
        String topic,
        TopicMode mode,
        List<MatcherConfig> matchers
) {
    /**
     * One entity-id matcher. Matchers of a (type, topic) run in {@code ordinal} order and the first that yields an id
     * wins. {@code id} is the stable API identity; both are null in request bodies that create matchers.
     *
     * @param messageType  label stored in the entity row's {@code message_type}; null = the general row's label
     * @param idSource     where to evaluate the expression (key, value, or header)
     * @param idExpression JSONPath (value source) or header name (header source); ignored for key
     */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record MatcherConfig(
            Integer id,
            Integer ordinal,
            String messageType,
            IdSource idSource,
            String idExpression
    ) {
        public MatcherConfig(String messageType, IdSource idSource, String idExpression) {
            this(null, null, messageType, idSource, idExpression);
        }

        public MatcherConfig withId(Integer newId) {
            return new MatcherConfig(newId, ordinal, messageType, idSource, idExpression);
        }
    }

    /** The matcher list's version (spec 5.6): send it as {@code If-Match} on {@code PUT …/matchers}. */
    @JsonProperty(value = "matchersVersion", access = JsonProperty.Access.READ_ONLY)
    public String matchersVersion() {
        return RuleListVersion.entityMatchers(matchers == null ? List.of() : matchers);
    }

    /** Mutable builder used when assembling from multi-query DB results. */
    public static class Builder {
        private final String entityType;
        private final String topic;
        private final TopicMode mode;
        private final List<MatcherConfig> matchers = new ArrayList<>();

        public Builder(String entityType, String topic, TopicMode mode) {
            this.entityType = entityType;
            this.topic      = topic;
            this.mode       = mode;
        }

        public void addMatcher(MatcherConfig m) {
            matchers.add(m);
        }

        public EntitySourceConfig build() {
            return new EntitySourceConfig(entityType, topic, mode, List.copyOf(matchers));
        }
    }
}
