package com.joxette.timeline;

import com.joxette.replay.CassetteRecord;
import com.joxette.replay.EntityRoute;
import com.joxette.replay.KafkaMessage;
import com.joxette.replay.MessageRouter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/** Which entity a recorded topic event belongs to, by the recorder's own routing rules. */
public class EntityAttributor {

    private static final Logger log = LoggerFactory.getLogger(EntityAttributor.class);
    private static final long WARN_INTERVAL_NANOS = 60_000_000_000L;

    private final MessageRouter router;
    private final AtomicLong lastWarn = new AtomicLong(System.nanoTime() - WARN_INTERVAL_NANOS);

    public EntityAttributor(MessageRouter router) {
        this.router = router;
    }

    /**
     * Every entity route of the record, in the router's order; empty when none or when routing fails.
     *
     * <p>{@code headers} must carry the values as stored in the {@code headers} column
     * ({@code TopicReplayService.mapHeaders} returns them that way: the UTF-8 text the recorder
     * wrote, despite {@code CassetteRecord.Header}'s base64url documentation), so their UTF-8
     * bytes are the bytes the recorder's extractor saw. They are not base64url-decoded.
     */
    public List<StreamEntityRef> attributeAll(String topic, int partition, long offset, Instant timestamp, String key,
                                              byte[] value, List<CassetteRecord.Header> headers) {
        try {
            List<KafkaMessage.Header> kafkaHeaders = headers == null ? List.of() : headers.stream()
                    .map(h -> new KafkaMessage.Header(h.key(), h.value() == null ? new byte[0] : h.value().getBytes(StandardCharsets.UTF_8)))
                    .toList();
            KafkaMessage message = new KafkaMessage(topic, partition, offset, timestamp.toEpochMilli(), key, value, kafkaHeaders);
            List<EntityRoute> routes = router.resolveEntityRoutes(message);
            if (routes == null) return List.of();
            return routes.stream().map(r -> new StreamEntityRef(r.entityType(), r.entityId())).toList();
        } catch (RuntimeException e) {
            long now = System.nanoTime();
            long last = lastWarn.get();
            if (now - last >= WARN_INTERVAL_NANOS && lastWarn.compareAndSet(last, now)) {
                log.warn("Entity attribution failed for topic {} (at most one warning per minute): {}", topic, e.toString());
            }
            log.debug("Entity attribution failed for topic {}", topic, e);
            return List.of();
        }
    }

    /** The first entity route, or null. Attribution never fails a read. */
    public StreamEntityRef attribute(String topic, int partition, long offset, Instant timestamp, String key,
                                     byte[] value, List<CassetteRecord.Header> headers) {
        List<StreamEntityRef> all = attributeAll(topic, partition, offset, timestamp, key, value, headers);
        return all.isEmpty() ? null : all.get(0);
    }
}
