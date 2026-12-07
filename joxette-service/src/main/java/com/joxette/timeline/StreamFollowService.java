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

/** Opens {@code /timeline/follow} sessions on the recording bus. */
public class StreamFollowService {

    private final StreamCatalog catalog;
    private final CassetteRecordingBus bus;
    private final LaneStatusHub hub;
    private final EntityAttributor attributor;
    private final JoxetteProperties properties;
    private final ObjectMapper json;
    private final BackgroundTaskRegistry tasks;

    public StreamFollowService(StreamCatalog catalog, CassetteRecordingBus bus, LaneStatusHub hub,
                               EntityAttributor attributor, JoxetteProperties properties, ObjectMapper json,
                               BackgroundTaskRegistry tasks) {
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

            if (src.entityType() != null) {
                // one type-wide subscription: every entity of the type, from every topic (buffer sized per routed topic)
                String type = src.entityType().type();
                FollowSubscription<EntityRecord, ?> follow = FollowSubscription.forEntity(
                        bus.subscribeEntityType(type, src.entityType().routedTopics().size()));
                feeds.add(new StreamFollowSession.Feed<>(follow, r -> toEvent(r, type, q, attributor)));
            } else if (src.isEntity()) {
                String type = src.entity().type();
                FollowSubscription<EntityRecord, ?> follow = FollowSubscription.forEntity(bus.subscribeEntity(type, src.entity().id()));
                feeds.add(new StreamFollowSession.Feed<>(follow, r -> toEvent(r, type, q, attributor)));
            } else {
                for (ResolvedSource.TopicTable t : src.topics()) {
                    FollowSubscription<CassetteRecord, ?> follow = FollowSubscription.forTopic(bus.subscribeTopic(t.topic()));
                    feeds.add(new StreamFollowSession.Feed<>(follow, r -> toEvent(r, q, attributor)));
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
        // header values stay the raw stored text, exactly as the SQL path sees them
        List<Map.Entry<String, String>> raw = headers == null ? List.of() : headers.stream()
                .<Map.Entry<String, String>>map(h -> new AbstractMap.SimpleImmutableEntry<>(h.key(), h.value()))
                .toList();
        return new EventValues.Fields(topic, partition, messageType, key, value, raw, entities);
    }

    private static byte[] decode(String base64Url) {
        return base64Url == null ? null : Base64.getUrlDecoder().decode(base64Url);
    }

    // The bus carries the key as the raw consumer string (only the value is base64url encoded).

    /** A bus record as a stream event, or null when a hide or only filter drops it or the lane's entity type has no route. */
    public static StreamEvent toEvent(CassetteRecord r, StreamQuery q, EntityAttributor attributor) {
        byte[] value = decode(r.value());
        String laneType = q.entityDimensionType();
        boolean entityValues = laneType != null || !q.entityFilterTypes().isEmpty() || !dimEntityTypes(q).isEmpty();
        List<StreamEntityRef> routes = null;
        Map<String, String> byType = Map.of();
        if (entityValues && attributor != null) {
            routes = attributor.attributeAll(r.topic(), r.partition(), r.offset(), r.timestamp(), r.key(), value, r.headers());
            Map<String, String> m = new LinkedHashMap<>();
            for (StreamEntityRef ref : routes) m.putIfAbsent(ref.type(), ref.id());
            byType = m;
        }
        if (laneType != null && !byType.containsKey(laneType)) return null;   // history has no row for it either
        EventValues.Fields f = fields(r.topic(), r.partition(), r.messageType(), r.key(), value, r.headers(), byType);
        if (!EventValues.passes(q.serverFilters(), f)) return null;
        StreamEntityRef entity;
        if (laneType != null) {
            entity = new StreamEntityRef(laneType, byType.get(laneType));
        } else if (routes != null) {
            entity = routes.isEmpty() ? null : routes.get(0);
        } else {
            entity = attributor == null ? null
                    : attributor.attribute(r.topic(), r.partition(), r.offset(), r.timestamp(), f.key(), value, r.headers());
        }
        boolean routed = routes != null;
        return new StreamEvent(r.topic(), r.partition(), r.offset(), r.timestamp(), r.recordedAt(), f.key(), r.messageType(),
                EventValues.value(q.lanesBy(), f), q.colourBy() == null ? null : EventValues.value(q.colourBy(), f),
                entity, EventValues.preview(value), EventValues.dimmed(q.dims(), f, t -> routed));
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
        byte[] value = decode(r.value());
        Map<String, String> byType = new LinkedHashMap<>();
        byType.put(entityType, r.entityId());
        boolean routed = attributor != null && java.util.stream.Stream.concat(q.entityFilterTypes().stream(), dimEntityTypes(q).stream())
                .anyMatch(t -> !t.equals(entityType));
        if (routed) {
            for (StreamEntityRef ref : attributor.attributeAll(r.topic(), r.partition(), r.offset(), r.timestamp(), r.key(),
                    value, r.headers())) {
                byType.putIfAbsent(ref.type(), ref.id());
            }
        }
        EventValues.Fields f = fields(r.topic(), r.partition(), r.messageType(), r.key(), value, r.headers(), byType);
        if (!EventValues.passes(q.serverFilters(), f)) return null;
        return new StreamEvent(r.topic(), r.partition(), r.offset(), r.timestamp(), r.recordedAt(), f.key(), r.messageType(),
                EventValues.value(q.lanesBy(), f), q.colourBy() == null ? null : EventValues.value(q.colourBy(), f),
                new StreamEntityRef(entityType, r.entityId()), EventValues.preview(value),
                EventValues.dimmed(q.dims(), f, t -> routed || t.equals(entityType)));
    }
}
