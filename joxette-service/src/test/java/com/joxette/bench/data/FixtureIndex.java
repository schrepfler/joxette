package com.joxette.bench.data;

import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.management.EntitySourceConfig.MatcherConfig;
import com.joxette.management.IdSource;
import tools.jackson.dataformat.yaml.YAMLMapper;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.List;

/**
 * The benchmark's index plan, {@code bench/fixture-index.yml}: the topic's entity matchers (in ordinal order) and the
 * indexed fields. {@link #matcherConfigs()} and {@link #indexedFieldConfigs()} give what {@code ConfigRepository.upsertSource}
 * and {@code IndexConfigRepository.replaceFields} take.
 */
public record FixtureIndex(String topic, String entityType, String topicMode, String sourceMode,
                           List<Matcher> matchers, List<IndexedField> indexedFields) {

    public static final String RESOURCE = "bench/fixture-index.yml";

    /** One entity matcher: the message-type label, where the id is read (value, key, header) and its expression. */
    public record Matcher(String messageType, String source, String expression) {}

    /** One indexed field; {@code distinctPerDay} is the cardinality measured on the seed, for the record. */
    public record IndexedField(String name, String source, String expression, String type, Integer distinctPerDay) {}

    public static FixtureIndex load() {
        try (InputStream in = FixtureIndex.class.getClassLoader().getResourceAsStream(RESOURCE)) {
            if (in == null) throw new IllegalStateException(RESOURCE + " not on the test classpath");
            return new YAMLMapper().readValue(in, FixtureIndex.class);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public List<MatcherConfig> matcherConfigs() {
        return matchers.stream()
                .map(m -> new MatcherConfig(m.messageType(), IdSource.fromValue(m.source()), m.expression()))
                .toList();
    }

    public List<IndexedFieldConfig> indexedFieldConfigs() {
        return indexedFields == null ? List.of() : indexedFields.stream()
                .map(f -> new IndexedFieldConfig(f.name(), IdSource.fromValue(f.source()), f.expression(),
                        IndexedFieldType.fromWire(f.type())))
                .toList();
    }

    /** The value-source matcher expressions (entity id paths), in ordinal order. */
    public List<String> entityIdPaths() {
        return matchers.stream().filter(m -> "value".equalsIgnoreCase(m.source())).map(Matcher::expression).toList();
    }
}
