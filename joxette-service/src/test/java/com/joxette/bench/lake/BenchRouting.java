package com.joxette.bench.lake;

import com.joxette.bench.data.FixtureIndex;
import com.joxette.bench.data.ShapeProfile;
import com.joxette.config.JoxetteProperties;
import com.joxette.index.IndexConfigRepository;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.management.ConfigRepository;
import com.joxette.metrics.JoxetteMetrics;
import com.joxette.replay.EntityIdExtractor;
import com.joxette.replay.MessageRouter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

/**
 * The production {@link MessageRouter} configured with the benchmark's index plan ({@code bench/fixture-index.yml}): the
 * topic, the {@code fixture} entity type with its 7 matchers in ordinal order, and the two indexed fields, written into
 * the connection's config tables as {@code MetadataIndexReadExactnessTest.Lake} does.
 */
public final class BenchRouting {

    /** Production default bucket count of an entity type ({@code joxette.bootstrap.entities[].buckets}). */
    public static final int ENTITY_BUCKETS = 256;

    private BenchRouting() {}

    /**
     * Writes the config and returns a router over it. {@code indexEnabled} is {@code joxette.index.enabled}: with it the
     * router's reload registers the plan's stamp and routes carry metadata. The profile's indexed paths must be the
     * plan's (the synthetic data fills the profile's paths; a plan indexing other paths would index nothing).
     */
    public static MessageRouter router(Connection conn, boolean indexEnabled, ShapeProfile profile) {
        FixtureIndex fx = FixtureIndex.load();
        List<String> planPaths = fx.indexedFieldConfigs().stream().map(IndexedFieldConfig::expression).toList();
        List<String> profilePaths = List.of(profile.indexedString().path(), profile.indexedLong().path());
        if (!planPaths.equals(profilePaths)) {
            throw new IllegalStateException("index plan fields " + planPaths + " are not the shape profile's " + profilePaths);
        }
        JoxetteProperties props = new JoxetteProperties();
        props.getIndex().setEnabled(indexEnabled);
        try {
            ConfigRepository config = new ConfigRepository(conn, props);
            IndexConfigRepository index = new IndexConfigRepository(conn, props);
            config.upsertTopic(fx.topic(), fx.topicMode(), false);
            config.upsertEntityType(fx.entityType(), ENTITY_BUCKETS);
            config.upsertSource(fx.entityType(), fx.topic(), fx.sourceMode(), fx.matcherConfigs());
            index.replaceFields(fx.topic(), fx.indexedFieldConfigs());
            return new MessageRouter(config, new EntityIdExtractor(), new JoxetteMetrics(new SimpleMeterRegistry()),
                    index, props);
        } catch (SQLException e) {
            throw new IllegalStateException("cannot configure the bench router", e);
        }
    }
}
