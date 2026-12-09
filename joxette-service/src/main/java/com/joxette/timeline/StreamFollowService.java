package com.joxette.timeline;

import com.joxette.api.error.ConflictException;
import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.api.sse.SseEventWriter;
import com.joxette.config.JoxetteProperties;
import com.joxette.lifecycle.BackgroundTaskRegistry;
import com.joxette.recording.CassetteRecordingBus;
import com.joxette.replay.CassetteRecord;
import com.joxette.replay.EntityRecord;
import com.joxette.replay.FollowSubscription;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/** Opens {@code /timeline/follow} sessions on the recording bus. */
public class StreamFollowService {

    private final StreamCatalog catalog;
    private final CassetteRecordingBus bus;
    private final LaneStatusHub hub;
    private final EntityAttributor attributor;
    private final JoxetteProperties properties;
    private final ObjectMapper json;
    private final BackgroundTaskRegistry tasks;
    private final IndexReadResolver indexReads;

    public StreamFollowService(StreamCatalog catalog, CassetteRecordingBus bus, LaneStatusHub hub,
                               EntityAttributor attributor, JoxetteProperties properties, ObjectMapper json,
                               BackgroundTaskRegistry tasks) {
        this(catalog, bus, hub, attributor, properties, json, tasks, IndexReadResolver.disabled());
    }

    /**
     * @param indexReads each session's attribution set ({@link FollowAttribution}): which bus stamps may stand in for the
     *                   router, as history decides ({@link IndexReadResolver#disabled()}: never)
     */
    public StreamFollowService(StreamCatalog catalog, CassetteRecordingBus bus, LaneStatusHub hub,
                               EntityAttributor attributor, JoxetteProperties properties, ObjectMapper json,
                               BackgroundTaskRegistry tasks, IndexReadResolver indexReads) {
        this.indexReads = indexReads;
        this.catalog = catalog;
        this.bus = bus;
        this.hub = hub;
        this.attributor = attributor;
        this.properties = properties;
        this.json = json;
        this.tasks = tasks;
    }

    public StreamFollowSession open(StreamQuery q, SseEventWriter writer) {
        List<StreamFollowSession.Feed<?>> feeds = new ArrayList<>();
        AutoCloseable registration = null;
        StreamFollowSession session = null;
        try {
            ResolvedSource src = catalog.resolve(q);
            int needed = src.isEntity() || src.entityType() != null ? 1 : src.topics().size();
            int max = properties.getReplay().getFollow().getMaxSubscriptions();
            if (bus.activeSubscriptionCount() + needed > max) throw ConflictException.followCapacityReached(max);
            // resolved here, on the request's thread; refreshed by the feeds (see FollowAttribution's refresh rule)
            FollowAttribution attribution = new FollowAttribution(indexReads, src, q.matcherTypes());

            if (src.entityType() != null) {
                // one type-wide subscription: every entity of the type, from every topic (buffer sized per routed topic)
                String type = src.entityType().type();
                FollowSubscription<EntityRecord, ?> follow = FollowSubscription.forEntity(
                        bus.subscribeEntityType(type, src.entityType().routedTopics().size()));
                feeds.add(new StreamFollowSession.Feed<>(follow, r -> toEvent(r, type, q, attributor, attribution.current())));
            } else if (src.isEntity()) {
                String type = src.entity().type();
                FollowSubscription<EntityRecord, ?> follow = FollowSubscription.forEntity(bus.subscribeEntity(type, src.entity().id()));
                feeds.add(new StreamFollowSession.Feed<>(follow, r -> toEvent(r, type, q, attributor, attribution.current())));
            } else {
                for (ResolvedSource.TopicTable t : src.topics()) {
                    FollowSubscription<CassetteRecord, ?> follow = FollowSubscription.forTopic(bus.subscribeTopic(t.topic()));
                    feeds.add(new StreamFollowSession.Feed<>(follow,
                            r -> toEvent(r, q, attributor, attribution.current(), attribution.matchers())));
                }
            }
            List<String> laneTopics = src.laneTopics();
            session = new StreamFollowSession(StreamFollowSession.Sink.sse(writer), json, feeds, laneTopics,
                    () -> catalog.laneStates(laneTopics),
                    Duration.ofSeconds(properties.getReplay().getFollow().getHeartbeatSeconds()), tasks);
            registration = hub.register(session::onTopicConfig);
            AutoCloseable reg = registration;
            session.addCloseHook(() -> {
                try {
                    reg.close();
                } catch (Exception ignored) {
                    // removing from a set never fails
                }
            });
            try {
                session.start(catalog.laneStates(laneTopics));
            } catch (IllegalStateException e) {
                // the task registry no longer accepts work: the node is shutting down
                throw new UpstreamUnavailableException("Service is shutting down", e);
            }
            return session;
        } catch (RuntimeException e) {
            // release everything opened so far; close() is idempotent
            if (session != null) {
                session.close();
            } else {
                feeds.forEach(f -> f.follow().close());
            }
            if (registration != null) {
                try {
                    registration.close();
                } catch (Exception ignored) {
                    // best effort
                }
            }
            writer.close();
            throw e;
        }
    }

    private static EventValues.Fields fields(String topic, int partition, String messageType, String key, byte[] value,
                                             List<CassetteRecord.Header> headers, Map<String, String> entities) {
        return fields(topic, partition, messageType, key, value, headers, entities, Map.of());
    }

    private static EventValues.Fields fields(String topic, int partition, String messageType, String key, byte[] value,
                                             List<CassetteRecord.Header> headers, Map<String, String> entities,
                                             Map<String, String> matched) {
        // header values stay the raw stored text, exactly as the SQL path sees them
        List<Map.Entry<String, String>> raw = headers == null ? List.of() : headers.stream()
                .<Map.Entry<String, String>>map(h -> new AbstractMap.SimpleImmutableEntry<>(h.key(), h.value()))
                .toList();
        return new EventValues.Fields(topic, partition, messageType, key, value, raw, entities, matched);
    }

    private static byte[] decode(String base64Url) {
        return base64Url == null ? null : Base64.getUrlDecoder().decode(base64Url);
    }

    // The bus carries the key as the raw consumer string (only the value is base64url encoded).

    /** A bus record as a stream event, or null when a hide or only filter drops it or the lane's entity type has no route. */
    public static StreamEvent toEvent(CassetteRecord r, StreamQuery q, EntityAttributor attributor) {
        return toEvent(r, q, attributor, IndexReadResolver.Attribution.NONE);
    }

    /**
     * As above, with the record's ingest-time entity ids from its bus metadata when {@code attribution} trusts its stamp
     * (spec 8.6, history's rule): attribution, entity lanes, entity filters and, without entity lanes, entity dim chips.
     * With entity lanes, history judges chips of another type than the lanes' by the router, so live does too. An untrusted
     * stamp or no metadata: the router, as today.
     */
    public static StreamEvent toEvent(CassetteRecord r, StreamQuery q, EntityAttributor attributor,
                                      IndexReadResolver.Attribution attribution) {
        return toEvent(r, q, attributor, attribution, Map.of());
    }

    /**
     * As above, with the session's S_T per matcher type ({@link IndexReadResolver#matcherStamps}, resolved once per
     * session): matcher dimensions (lanes, colour, filters, dim chips) read {@code matched.<type>} from the record's bus
     * metadata when its stamp is in the type's S_T, else {@code (none)}, exactly as history's {@code mx_<type>} column.
     */
    public static StreamEvent toEvent(CassetteRecord r, StreamQuery q, EntityAttributor attributor,
                                      IndexReadResolver.Attribution attribution, Map<String, Set<String>> matcherStamps) {
        byte[] value = decode(r.value());
        Map<String, String> matched = q.matcherTypes().isEmpty() ? Map.of() : indexedMatchers(r.indexMetadata(), matcherStamps);
        String laneType = q.entityDimensionType();
        List<String> dimTypes = dimEntityTypes(q);
        boolean entityValues = laneType != null || !q.entityFilterTypes().isEmpty() || !dimTypes.isEmpty();
        Map<String, String> indexed = attributor == null ? null : indexedRoutes(r.indexMetadata(), attribution);
        List<StreamEntityRef> routes = null;
        Map<String, String> byType = Map.of();
        if (entityValues && attributor != null) {
            routes = indexed != null ? refs(indexed)
                    : attributor.attributeAll(r.topic(), r.partition(), r.offset(), r.timestamp(), r.key(), value, r.headers());
            Map<String, String> m = new LinkedHashMap<>();
            for (StreamEntityRef ref : routes) m.putIfAbsent(ref.type(), ref.id());
            byType = m;
        }
        if (laneType != null && !byType.containsKey(laneType)) return null;   // history has no row for it either
        EventValues.Fields f = fields(r.topic(), r.partition(), r.messageType(), r.key(), value, r.headers(), byType, matched);
        if (!EventValues.passes(q.serverFilters(), f)) return null;
        StreamEntityRef entity;
        if (laneType != null) {
            entity = new StreamEntityRef(laneType, byType.get(laneType));
        } else if (routes != null) {
            entity = routes.isEmpty() ? null : routes.get(0);
        } else if (indexed != null) {
            // the first type in type order: the router's order (TopicIndexPlan sorts entity rules by type), as history
            entity = indexed.isEmpty() ? null : refs(indexed).get(0);
        } else {
            entity = attributor == null ? null
                    : attributor.attribute(r.topic(), r.partition(), r.offset(), r.timestamp(), f.key(), value, r.headers());
        }
        EventValues.Fields dimFields = f;
        if (laneType != null && indexed != null && dimTypes.stream().anyMatch(t -> !t.equals(laneType))) {
            // history's entity-lane rows judge other types' chips by the router: the lane's own id, then the router's
            Map<String, String> m = new LinkedHashMap<>();
            m.put(laneType, byType.get(laneType));
            for (StreamEntityRef ref : attributor.attributeAll(r.topic(), r.partition(), r.offset(), r.timestamp(), r.key(), value,
                    r.headers())) {
                m.putIfAbsent(ref.type(), ref.id());
            }
            dimFields = fields(r.topic(), r.partition(), r.messageType(), r.key(), value, r.headers(), m, matched);
        }
        boolean routed = routes != null;
        return new StreamEvent(r.topic(), r.partition(), r.offset(), r.timestamp(), r.recordedAt(), f.key(), r.messageType(),
                EventValues.value(q.lanesBy(), f), q.colourBy() == null ? null : EventValues.value(q.colourBy(), f),
                entity, EventValues.preview(value), EventValues.dimmed(q.dims(), dimFields, t -> routed));
    }

    /**
     * The record's ingest-time ids by type (sorted), for the types its stamp routes; null, so the router decides, when it
     * has no metadata, the metadata is unreadable or has no stamp, or {@code attribution} doesn't trust the stamp. Mirrors
     * {@code StreamService}'s history rule; with an empty set (reads off) the metadata is not even parsed.
     */
    static Map<String, String> indexedRoutes(String metadataJson, IndexReadResolver.Attribution attribution) {
        if (metadataJson == null || attribution.byStamp().isEmpty()) return null;
        MetadataJson.Parsed parsed = MetadataJson.parse(metadataJson);
        if (parsed == null) return null;
        Set<String> types = attribution.types(parsed.stamp());
        if (types == null) return null;
        Map<String, String> out = new TreeMap<>();
        for (String type : types) {
            String id = parsed.entities().get(type);
            if (id != null) out.put(type, id);
        }
        return out;
    }

    /**
     * The record's winning matcher ids by type, for the types whose S_T holds its stamp (history's {@code mx_<type>}
     * test); empty when it has no metadata, unreadable metadata or no stamp, or the session has no S_T (reads off, no
     * matcher dimension, a table without VARIANT metadata): matcher dimensions then read (none), as history does.
     */
    static Map<String, String> indexedMatchers(String metadataJson, Map<String, Set<String>> matcherStamps) {
        if (metadataJson == null || matcherStamps.isEmpty()) return Map.of();
        MetadataJson.Parsed parsed = MetadataJson.parse(metadataJson);
        if (parsed == null || parsed.stamp() == null) return Map.of();
        Map<String, String> out = new TreeMap<>();
        matcherStamps.forEach((type, stamps) -> {
            String id = stamps.contains(parsed.stamp()) ? parsed.matched().get(type) : null;
            if (id != null) out.put(type, id);
        });
        return out;
    }

    private static List<StreamEntityRef> refs(Map<String, String> byType) {
        return byType.entrySet().stream().map(e -> new StreamEntityRef(e.getKey(), e.getValue())).toList();
    }

    /** Entity types named by dim chips, distinct, in order. */
    private static List<String> dimEntityTypes(StreamQuery q) {
        return q.dims().stream().map(StreamFilter::key).filter(k -> k.kind() == StreamDimension.Kind.ENTITY)
                .map(StreamDimension::arg).distinct().toList();
    }

    public static StreamEvent toEvent(EntityRecord r, String entityType, StreamQuery q) {
        return toEvent(r, entityType, q, null);
    }

    /**
     * An entity bus record as a stream event, or null when a hide or only filter drops it. An entity filter on another
     * entity type reads that type's route from the recorder's routing rules, as history reads its entity table.
     */
    public static StreamEvent toEvent(EntityRecord r, String entityType, StreamQuery q, EntityAttributor attributor) {
        return toEvent(r, entityType, q, attributor, IndexReadResolver.Attribution.NONE);
    }

    /**
     * As above; a filter on another entity type reads the record's bus metadata when {@code attribution} trusts its stamp
     * (ingest-time ids, like history's entity table probe), else the router. Dim chips on another type stay with the
     * router: history judges them so on an entity source.
     */
    public static StreamEvent toEvent(EntityRecord r, String entityType, StreamQuery q, EntityAttributor attributor,
                                      IndexReadResolver.Attribution attribution) {
        byte[] value = decode(r.value());
        boolean otherFilters = attributor != null && q.entityFilterTypes().stream().anyMatch(t -> !t.equals(entityType));
        boolean otherDims = attributor != null && dimEntityTypes(q).stream().anyMatch(t -> !t.equals(entityType));
        boolean routed = otherFilters || otherDims;
        Map<String, String> indexed = otherFilters ? indexedRoutes(r.indexMetadata(), attribution) : null;
        List<StreamEntityRef> router = otherDims || (otherFilters && indexed == null)
                ? attributor.attributeAll(r.topic(), r.partition(), r.offset(), r.timestamp(), r.key(), value, r.headers())
                : List.of();
        Map<String, String> byType = new LinkedHashMap<>();
        byType.put(entityType, r.entityId());
        if (indexed != null) {
            indexed.forEach(byType::putIfAbsent);
        } else {
            for (StreamEntityRef ref : router) byType.putIfAbsent(ref.type(), ref.id());
        }
        EventValues.Fields f = fields(r.topic(), r.partition(), r.messageType(), r.key(), value, r.headers(), byType);
        if (!EventValues.passes(q.serverFilters(), f)) return null;
        EventValues.Fields dimFields = f;
        if (indexed != null && otherDims) {
            Map<String, String> m = new LinkedHashMap<>();
            m.put(entityType, r.entityId());
            for (StreamEntityRef ref : router) m.putIfAbsent(ref.type(), ref.id());
            dimFields = fields(r.topic(), r.partition(), r.messageType(), r.key(), value, r.headers(), m);
        }
        return new StreamEvent(r.topic(), r.partition(), r.offset(), r.timestamp(), r.recordedAt(), f.key(), r.messageType(),
                EventValues.value(q.lanesBy(), f), q.colourBy() == null ? null : EventValues.value(q.colourBy(), f),
                new StreamEntityRef(entityType, r.entityId()), EventValues.preview(value),
                EventValues.dimmed(q.dims(), dimFields, t -> routed || t.equals(entityType)));
    }
}
