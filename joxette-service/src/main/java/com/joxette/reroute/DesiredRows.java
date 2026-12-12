package com.joxette.reroute;

import com.joxette.index.IndexedMetadata;
import com.joxette.recording.CassetteBatchWriter;
import com.joxette.replay.EntityRoute;
import com.joxette.replay.MessageRouter;
import com.joxette.replay.RouteDecision;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * D for one chunk (spec 11.5 step 1): the rows ingest would write for the chunk's source messages under a routing
 * snapshot, computed with the router's own code ({@link MessageRouter.RoutingSnapshot#route}). Column values mirror
 * the writers: {@code message_type} from the general route and each entity route, {@code metadata} = the decision's
 * index JSON on general and entity rows alike (null when the index is off or the topic indexes nothing; spec 11.3 last
 * bullet, index spec 5.6), {@code ix_stamp} = {@link CassetteBatchWriter#ixStampOf}. The apply step's own metadata rule
 * (spec 11.6: NULL unless the stamp is written and the position's entity rows equal D) is not applied here.
 */
public final class DesiredRows {

    private DesiredRows() {}

    /** One desired entity row, per (type, position). */
    /** @param inheritsLabel the winning matcher is unnamed: its {@code message_type} is the general label (spec 11.2) */
    public record DesiredEntityRow(String type, Position pos, String entityId, int bucket, String messageType,
                                   String metadataJson, Instant recordedAt, boolean inheritsLabel) {
        public DesiredEntityRow(String type, Position pos, String entityId, int bucket, String messageType,
                                String metadataJson, Instant recordedAt) {
            this(type, pos, entityId, bucket, messageType, metadataJson, recordedAt, false);
        }
    }

    /** One desired general row, per position (every stored copy should equal it). */
    public record DesiredGeneralRow(Position pos, String messageType, String metadataJson, String ixStamp) {}

    /**
     * @param kept          {@code entity_only} positions left as they are ({@code keptUnmatched}): their stored rows
     *                      in the routed types would all disappear and no extra source type holds a copy
     * @param keptUnmatched {@code kept.size()}
     * @param noSource      stored rows of the routed types at positions without a source message (never touched)
     * @param sourcePositions the chunk's positions that have a source message: the only positions whose stored rows
     *                      may be changed (restrict S to them before diffing; rows elsewhere are {@code noSource})
     */
    public record Desired(List<DesiredEntityRow> entityRows, List<DesiredGeneralRow> generalRows, Set<Position> kept,
                          long keptUnmatched, long noSource, Set<Position> sourcePositions) {}

    public static Desired compute(MessageRouter.RoutingSnapshot snapshot, String topic,
                                  List<ChunkSource.SourceMessage> sources, StoredRows stored) {
        return compute(snapshot, topic, sources, stored, RerouteScope.BOTH);
    }

    /**
     * D under {@code scope} (spec 11.2). Without {@code messageTypes}, the general label of a source message is its
     * oldest general copy's stored {@code message_type}, so general rows keep their label and unnamed winners' entity
     * rows take the stored one ({@code entity_only}: computed with the pinned tagging rules, as ingest does).
     */
    public static Desired compute(MessageRouter.RoutingSnapshot snapshot, String topic,
                                  List<ChunkSource.SourceMessage> sources, StoredRows stored, RerouteScope scope) {
        List<DesiredEntityRow> entityRows = new ArrayList<>();
        List<DesiredGeneralRow> generalRows = new ArrayList<>();
        Set<Position> kept = new LinkedHashSet<>();
        Set<Position> sourcePositions = new LinkedHashSet<>();
        for (ChunkSource.SourceMessage src : sources) {
            if (!topic.equals(src.msg().topic())) {
                throw new IllegalArgumentException("source message of topic " + src.msg().topic() + " in a job on " + topic);
            }
            sourcePositions.add(src.pos());
            MessageRouter.DetailedRoute detailed = snapshot.routeDetailed(src.msg());
            RouteDecision decision = detailed.decision();
            IndexedMetadata md = decision.metadata();
            String json = md == null ? null : md.json();
            boolean storedLabel = !scope.messageTypes() && !stored.entityOnly();
            if (decision.generalRoute() != null) {
                generalRows.add(new DesiredGeneralRow(src.pos(),
                        storedLabel ? src.storedMessageType() : decision.generalRoute().messageType(), json,
                        CassetteBatchWriter.ixStampOf(md)));
            }
            Instant oldest = stored.oldestEntityRecordedAt(src.pos());
            Instant recordedAt = oldest != null ? oldest : src.recordedAt();
            int before = entityRows.size();
            for (EntityRoute r : decision.entityRoutes()) {
                boolean inherits = detailed.unnamedWinners().contains(r.entityType());
                String messageType = inherits && storedLabel ? src.storedMessageType() : r.messageType();
                entityRows.add(new DesiredEntityRow(r.entityType(), src.pos(), r.entityId(), r.entityBucket(),
                        messageType, json, recordedAt, inherits));
            }
            if (stored.entityOnly() && entityRows.size() == before && hasRoutedRow(stored, src.pos())
                    && !hasExtraSourceRow(stored, src.pos())) {
                kept.add(src.pos());   // deleting would destroy its only stored copy (spec 11.3)
            }
        }
        long noSource = 0;
        if (!stored.entityOnly()) {
            for (String type : stored.routedTypes()) {
                Map<Position, List<StoredRows.StoredEntityRow>> byPos = stored.entity().getOrDefault(type, Map.of());
                for (Map.Entry<Position, List<StoredRows.StoredEntityRow>> e : byPos.entrySet()) {
                    if (!sourcePositions.contains(e.getKey())) noSource += e.getValue().size();
                }
            }
        }
        return new Desired(List.copyOf(entityRows), List.copyOf(generalRows), java.util.Collections.unmodifiableSet(kept),
                kept.size(), noSource, java.util.Collections.unmodifiableSet(sourcePositions));
    }

    private static boolean hasRoutedRow(StoredRows stored, Position pos) {
        return stored.routedTypes().stream().anyMatch(t -> !stored.entityRows(t, pos).isEmpty());
    }

    private static boolean hasExtraSourceRow(StoredRows stored, Position pos) {
        return stored.extraSourceTypes().stream().anyMatch(t -> !stored.entityRows(t, pos).isEmpty());
    }
}
