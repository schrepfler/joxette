package com.joxette.bench.query;

import com.joxette.bench.lake.BenchRouting;
import com.joxette.bench.lake.BuiltLake;
import com.joxette.bench.lake.LakeBuilder;
import com.joxette.db.SchemaManager;
import com.joxette.index.StampRegistry;
import com.joxette.replay.CassetteRecord;
import com.joxette.replay.MessageRouter;
import com.joxette.replay.TopicReplayService;
import com.joxette.timeline.EntityAttributor;
import com.joxette.timeline.IndexReadResolver;
import com.joxette.timeline.MetadataJson;
import com.joxette.timeline.StreamEntityRef;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The per-row entity attribution production's {@code StreamService.events} does after the page statement
 * ({@code toEvent}), run by {@link CaseRunner} on every events row inside the timed region:
 *
 * <ul>
 *   <li>without an index read ({@code withMetadata} off: L0, L3) every row goes to production's {@link EntityAttributor}
 *       (the router re-parses {@code kafka_value} and runs the matchers);</li>
 *   <li>with it (L1, L2) a row whose {@code ix_stamp} routes exactly today's types takes its entity from
 *       {@code ix_entities} (production's {@link IndexReadResolver#attribution} and {@link MetadataJson#entities}), first
 *       type in type order, as {@code StreamService.indexedRoutes} does; other rows go to the attributor.</li>
 * </ul>
 *
 * The attribution resolution ({@code indexReads.attribution}) is taken once per statement run, as once per request in
 * production. The row's entity ({@code type:id} or a NULL mark) is added to its fingerprint bytes, so every layout's
 * attributions are checked against L0's like the rows themselves.
 */
public final class EventAttribution {

    /** One events row's attribution, appended to the row's fingerprint bytes. */
    @FunctionalInterface
    public interface RowHook {
        byte[] row(ResultSet rs) throws SQLException;
    }

    /** One router per lake (catalog file): the bench's index config on its own in-memory config database. */
    private static final Map<String, MessageRouter> ROUTERS = new ConcurrentHashMap<>();

    private final BuiltLake lake;
    private final boolean fromIndex;
    private final MessageRouter router;
    private final EntityAttributor attributor;

    /** @param fromIndex whether the statement selects {@code ix_stamp, ix_entities} ({@code IndexRead.withMetadata}) */
    public EventAttribution(BuiltLake lake, boolean fromIndex) {
        this.lake = lake;
        this.fromIndex = fromIndex;
        this.router = router(lake);
        this.attributor = new EntityAttributor(router);
    }

    /** Whether the statement selects {@code ix_stamp, ix_entities}, i.e. rows may answer from the index. */
    public boolean fromIndex() {
        return fromIndex;
    }

    /** The router of {@code lake}: production's, with the bench's config and {@code joxette.index.enabled} on. */
    public static MessageRouter router(BuiltLake lake) {
        return ROUTERS.computeIfAbsent(lake.catalogFile().toString(), k -> {
            try {
                Connection conn = DriverManager.getConnection("jdbc:duckdb:");   // kept open: the router's config
                SchemaManager.createConfigTables(conn);
                return BenchRouting.router(conn, true, LakeBuilder.committedProfile());
            } catch (SQLException e) {
                throw new IllegalStateException("cannot build the bench router", e);
            }
        });
    }

    /** Production's attribution context for the lake's topic, as the request resolves it (reads on). */
    IndexReadResolver.Attribution resolve() {
        if (!fromIndex) return IndexReadResolver.Attribution.NONE;
        IndexReadResolver resolver = new IndexReadResolver(new StampRegistry(lake::registry), () -> true,
                router::routedEntityTypes);
        return resolver.attribution(List.of(lake.topic()));
    }

    /** A hook for one statement run. */
    public RowHook hook() {
        IndexReadResolver.Attribution attribution = resolve();
        return rs -> encode(entity(rs, attribution));
    }

    StreamEntityRef entity(ResultSet rs, IndexReadResolver.Attribution attribution) throws SQLException {
        if (fromIndex) {
            Map<String, String> indexed = indexedRoutes(rs, attribution);
            if (indexed != null) {
                return indexed.entrySet().stream().findFirst().map(e -> new StreamEntityRef(e.getKey(), e.getValue()))
                        .orElse(null);
            }
        }
        List<CassetteRecord.Header> headers;
        try {
            headers = TopicReplayService.mapHeaders(rs.getObject("headers"));
        } catch (SQLException | RuntimeException e) {
            headers = List.of();
        }
        long micros = rs.getLong("ts_us");
        Instant ts = Instant.ofEpochSecond(Math.floorDiv(micros, 1_000_000L), Math.floorMod(micros, 1_000_000L) * 1_000L);
        return attributor.attribute(rs.getString("topic"), rs.getInt("kafka_partition"), rs.getLong("kafka_offset"), ts,
                rs.getString("key_text"), rs.getBytes("kafka_value"), headers);
    }

    /** {@code StreamService.indexedRoutes} (private there): the row's ingest-time routes, or null for the router. */
    private static Map<String, String> indexedRoutes(ResultSet rs, IndexReadResolver.Attribution attribution)
            throws SQLException {
        Set<String> types = attribution.types(rs.getString("ix_stamp"));
        if (types == null) return null;
        Map<String, String> ids = MetadataJson.entities(rs.getString("ix_entities"));
        Map<String, String> out = new TreeMap<>();
        for (String type : types) {
            String id = ids.get(type);
            if (id != null) out.put(type, id);
        }
        return out;
    }

    private static byte[] encode(StreamEntityRef e) {
        return e == null ? new byte[] {0} : ("\1" + e.type() + "\0" + e.id()).getBytes(StandardCharsets.UTF_8);
    }
}
