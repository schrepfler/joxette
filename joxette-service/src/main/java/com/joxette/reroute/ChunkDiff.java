package com.joxette.reroute;

import com.joxette.reroute.DesiredRows.Desired;
import com.joxette.reroute.DesiredRows.DesiredEntityRow;
import com.joxette.reroute.DesiredRows.DesiredGeneralRow;
import com.joxette.reroute.StoredRows.StoredEntityRow;
import com.joxette.reroute.StoredRows.StoredGeneralRow;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;

/**
 * The changes one chunk needs (spec 11.5 step 4, 11.6, 11.8), pure Java: S restricted to the positions that have a
 * source message ({@link Desired#sourcePositions()}) minus {@link Desired#kept()}, compared with D after dropping the
 * rows the ledger, retention or a truncation forbid ({@link Skips}).
 *
 * <ul>
 *   <li>A stored entity row matches D when its (type, position, {@code entity_id}, {@code bucket}) equal a desired row's;
 *       every matching copy is kept (duplicates stay harmless) and updated in place when its {@code message_type} or
 *       metadata differ. Every other stored row of a routed type at those positions is deleted ({@code S \ D}); a desired
 *       row with no matching stored row is inserted ({@code D \ S}). Extra source types are never written.</li>
 *   <li>Metadata (spec 11.6), per source message: the pinned plan's JSON when the stamp is written and nothing of the
 *       message was skipped (erased, expired, truncated) or kept, otherwise {@code NULL}; on entity rows also only for a
 *       {@code VARIANT} metadata column, as the writers store it. Compared on parsed values (numbers by value, null
 *       members as absent), never as text.</li>
 *   <li>General copies of a position are all updated when any of them differs from the desired
 *       {@code message_type}, metadata or {@code ix_stamp}.</li>
 * </ul>
 */
public final class ChunkDiff {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    private ChunkDiff() {}

    /** A known_entities key. */
    public record EntityKey(String type, String entityId) {}

    /**
     * What decides the metadata written (spec 11.6), read in the apply transaction.
     *
     * @param write              the index is enabled, the pinned plan is usable and its stamp is in
     *                           {@code metadata_index_stamps} with {@code written_from} set
     * @param generalVariant     the general table's {@code metadata} column is {@code VARIANT}
     * @param generalIxStamp     the general table has {@code ix_stamp}
     * @param variantEntityTypes the routed types whose entity table's {@code metadata} column is {@code VARIANT}
     */
    public record MetadataRule(boolean write, boolean generalVariant, boolean generalIxStamp,
                               Set<String> variantEntityTypes) {
        public MetadataRule {
            variantEntityTypes = Set.copyOf(variantEntityTypes);
        }

        /** Nothing carries metadata (index disabled, no written stamp). */
        public static MetadataRule none() {
            return new MetadataRule(false, false, false, Set.of());
        }
    }

    /**
     * What the apply read after taking its locks (spec 11.5 step 4, 11.7, 11.8), per routed type.
     *
     * @param erased           ids found in the erasure ledger
     * @param retentionCutoffs desired rows with {@code recorded_at} before it are not inserted ({@code skippedExpired})
     * @param truncatedBefore  the newest truncation of the type's current incarnation ({@code skippedTruncated})
     */
    public record Skips(Map<String, Set<String>> erased, Map<String, Instant> retentionCutoffs,
                        Map<String, Instant> truncatedBefore, MetadataRule metadata) {
        public Skips {
            erased = Map.copyOf(erased);
            retentionCutoffs = Map.copyOf(retentionCutoffs);
            truncatedBefore = Map.copyOf(truncatedBefore);
            Objects.requireNonNull(metadata, "metadata");
        }
    }

    /** One stored entity row to delete, by exact identity (all its copies with this identity go). */
    public record EntityDelete(String type, Position pos, String entityId, int bucket, Instant recordedAt) {}

    /** One desired entity row to insert; its payload is the source message at {@code pos}. */
    public record EntityInsert(String type, Position pos, String entityId, int bucket, String messageType,
                               String metadataJson, Instant recordedAt) {}

    /** The stored copies of (type, position, id, bucket) get this {@code message_type} and metadata. */
    public record EntityUpdate(String type, Position pos, String entityId, int bucket, String messageType,
                               String metadataJson) {}

    /** The general copies at {@code pos} get these values ({@code ixStamp} only when the table has the column). */
    public record GeneralUpdate(Position pos, String messageType, String metadataJson, String ixStamp) {}

    /**
     * Rows, not positions.
     *
     * @param entityRowsDeleted   stored entity rows deleted (copies counted)
     * @param entityRowsInserted  entity rows inserted
     * @param entityRowsUpdated   stored entity rows updated in place (copies counted)
     * @param idsChanged          (type, position) pairs whose stored rows were replaced by a row of another id or bucket
     * @param generalRowsUpdated  general copies updated
     * @param messageTypesChanged updated general and entity rows whose {@code message_type} changes
     * @param metadataNulled      general copies whose non-NULL metadata becomes NULL
     * @param skippedErased       desired entity rows not written: the id is erased
     * @param skippedExpired      desired entity rows not written: older than the type's retention cutoff
     * @param skippedTruncated    desired entity rows not written: recorded before the type's last truncation
     * @param keptUnmatched       {@link Desired#keptUnmatched()}
     * @param noSource            {@link Desired#noSource()}
     */
    public record Counts(long entityRowsDeleted, long entityRowsInserted, long entityRowsUpdated, long idsChanged,
                         long generalRowsUpdated, long messageTypesChanged, long metadataNulled, long skippedErased,
                         long skippedExpired, long skippedTruncated, long keptUnmatched, long noSource) {
        public static final Counts ZERO = new Counts(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    }

    /**
     * @param deletes        {@code S \ D}
     * @param inserts        {@code D \ S}, ordered by (type, bucket, entity_id, kafka_timestamp, recorded_at)
     * @param updates        {@code S ∩ D} whose {@code message_type} or metadata differ
     * @param generalUpdates general positions whose copies differ from the desired row
     * @param deltas         per (type, id): rows inserted minus rows deleted (zeros left out)
     */
    public record ChunkChanges(List<EntityDelete> deletes, List<EntityInsert> inserts, List<EntityUpdate> updates,
                               List<GeneralUpdate> generalUpdates, Map<EntityKey, Long> deltas, Counts counts) {
        public ChunkChanges {
            deletes = List.copyOf(deletes);
            inserts = List.copyOf(inserts);
            updates = List.copyOf(updates);
            generalUpdates = List.copyOf(generalUpdates);
            deltas = Collections.unmodifiableMap(new LinkedHashMap<>(deltas));
        }

        /** Nothing to write. */
        public boolean isEmpty() {
            return deletes.isEmpty() && inserts.isEmpty() && updates.isEmpty() && generalUpdates.isEmpty();
        }

        /**
         * These changes without the entity changes (deletes, inserts, updates, deltas) of {@code types}; the general
         * updates and the counts are kept. Used to leave out the known_entities deltas of the types a whole-topic job's
         * final rebuild replaces.
         */
        public ChunkChanges withoutTypes(Set<String> types) {
            if (types.isEmpty()) return this;
            Map<EntityKey, Long> keptDeltas = new LinkedHashMap<>();
            deltas.forEach((k, v) -> {
                if (!types.contains(k.type())) keptDeltas.put(k, v);
            });
            return new ChunkChanges(
                    deletes.stream().filter(d -> !types.contains(d.type())).toList(),
                    inserts.stream().filter(i -> !types.contains(i.type())).toList(),
                    updates.stream().filter(u -> !types.contains(u.type())).toList(),
                    generalUpdates, keptDeltas, counts);
        }

        /** Whether any entity change remains (what the known_entities deltas read). */
        public boolean hasEntityChanges() {
            return !deletes.isEmpty() || !inserts.isEmpty() || !deltas.isEmpty();
        }
    }

    static final Comparator<EntityInsert> INSERT_ORDER = Comparator.comparing(EntityInsert::type)
            .thenComparingInt(EntityInsert::bucket)
            .thenComparing(EntityInsert::entityId)
            .thenComparing(i -> i.pos().kafkaTimestamp())
            .thenComparing(EntityInsert::recordedAt);

    public static ChunkChanges of(Desired desired, StoredRows stored, Skips skips) {
        return of(desired, stored, skips, RerouteScope.BOTH);
    }

    /**
     * The changes under {@code scope} (spec 11.2). Without {@code index} only {@code message_type}s change (see
     * {@link #messageTypesOnly}); without {@code messageTypes} the general rows' {@code message_type} is left as stored
     * (the apply doesn't write it) and only their metadata and {@code ix_stamp} are compared.
     */
    public static ChunkChanges of(Desired desired, StoredRows stored, Skips skips, RerouteScope scope) {
        Set<Position> touchable = new HashSet<>(desired.sourcePositions());
        touchable.removeAll(desired.kept());
        if (!scope.index()) return messageTypesOnly(desired, stored, touchable);
        boolean generalTypes = scope.messageTypes();

        // D after the skips, per (type, position); positions with a skipped row keep no metadata (11.6)
        Map<String, Map<Position, DesiredEntityRow>> wanted = new HashMap<>();
        Set<Position> skippedAt = new HashSet<>();
        Map<Position, String> metadataOf = new HashMap<>();
        long erased = 0, expired = 0, truncated = 0;
        for (DesiredEntityRow d : desired.entityRows()) {
            if (!stored.routedTypes().contains(d.type())) {
                throw new IllegalArgumentException("desired row of type " + d.type() + ", not a routed type");
            }
            if (!touchable.contains(d.pos())) continue;
            metadataOf.putIfAbsent(d.pos(), d.metadataJson());
            Instant cutoff = skips.retentionCutoffs().get(d.type());
            Instant truncatedAt = skips.truncatedBefore().get(d.type());
            if (skips.erased().getOrDefault(d.type(), Set.of()).contains(d.entityId())) {
                erased++;
            } else if (cutoff != null && d.recordedAt().isBefore(cutoff)) {
                expired++;
            } else if (truncatedAt != null && d.recordedAt().isBefore(truncatedAt)) {
                truncated++;
            } else {
                wanted.computeIfAbsent(d.type(), t -> new HashMap<>()).put(d.pos(), d);
                continue;
            }
            skippedAt.add(d.pos());
        }
        for (DesiredGeneralRow g : desired.generalRows()) metadataOf.putIfAbsent(g.pos(), g.metadataJson());

        MetadataRule rule = skips.metadata();
        List<EntityDelete> deletes = new ArrayList<>();
        List<EntityInsert> inserts = new ArrayList<>();
        List<EntityUpdate> updates = new ArrayList<>();
        Map<EntityKey, Long> deltas = new TreeMap<>(Comparator.comparing(EntityKey::type).thenComparing(EntityKey::entityId));
        long deleted = 0, updated = 0, idsChanged = 0, typesChanged = 0;
        for (String type : new java.util.TreeSet<>(stored.routedTypes())) {
            Map<Position, DesiredEntityRow> wantedOfType = wanted.getOrDefault(type, Map.of());
            Set<Position> positions = new HashSet<>(wantedOfType.keySet());
            for (Position p : stored.entityPositions(type)) if (touchable.contains(p)) positions.add(p);
            boolean variant = rule.variantEntityTypes().contains(type);
            for (Position pos : positions.stream().sorted().toList()) {
                DesiredEntityRow d = wantedOfType.get(pos);
                String md = variant && writeMetadata(rule, pos, metadataOf, skippedAt) ? metadataOf.get(pos) : null;
                boolean matched = false;
                boolean replaced = false;
                long differing = 0;
                long matching = 0;
                boolean typeDiffers = false;
                for (StoredEntityRow s : stored.entityRows(type, pos)) {
                    if (d != null && d.entityId().equals(s.entityId()) && d.bucket() == s.bucket()) {
                        matched = true;
                        matching++;
                        boolean mt = !Objects.equals(d.messageType(), s.messageType());
                        if (mt || !sameJson(md, s.metadataJson())) {
                            differing++;
                            typeDiffers |= mt;
                        }
                    } else {
                        deletes.add(new EntityDelete(type, pos, s.entityId(), s.bucket(), s.recordedAt()));
                        deltas.merge(new EntityKey(type, s.entityId()), -1L, Long::sum);
                        deleted++;
                        replaced = true;
                    }
                }
                if (d == null) continue;
                if (!matched) {
                    inserts.add(new EntityInsert(type, pos, d.entityId(), d.bucket(), d.messageType(), md, d.recordedAt()));
                    deltas.merge(new EntityKey(type, d.entityId()), 1L, Long::sum);
                    if (replaced) idsChanged++;
                } else if (differing > 0) {
                    // one statement per (position, id, bucket): every matching copy gets the desired values
                    updates.add(new EntityUpdate(type, pos, d.entityId(), d.bucket(), d.messageType(), md));
                    updated += matching;
                    if (typeDiffers) typesChanged += matching;
                }
            }
        }
        deltas.values().removeIf(v -> v == 0);
        inserts.sort(INSERT_ORDER);

        List<GeneralUpdate> generalUpdates = new ArrayList<>();
        long generalUpdated = 0, nulled = 0;
        if (!stored.entityOnly()) {
            for (DesiredGeneralRow g : desired.generalRows()) {
                if (!touchable.contains(g.pos())) continue;
                boolean write = rule.generalVariant() && writeMetadata(rule, g.pos(), metadataOf, skippedAt);
                String md = write ? g.metadataJson() : null;
                String ix = write && rule.generalIxStamp() && md != null ? g.ixStamp() : null;
                List<StoredGeneralRow> copies = stored.generalRows(g.pos());
                boolean differs = false;
                for (StoredGeneralRow s : copies) {
                    differs |= (generalTypes && !Objects.equals(g.messageType(), s.messageType()))
                            || !sameJson(md, s.metadataJson())
                            || (rule.generalIxStamp() && !Objects.equals(ix, s.ixStamp()));
                }
                if (!differs) continue;
                generalUpdates.add(new GeneralUpdate(g.pos(), g.messageType(), md, ix));
                for (StoredGeneralRow s : copies) {
                    generalUpdated++;
                    if (generalTypes && !Objects.equals(g.messageType(), s.messageType())) typesChanged++;
                    if (md == null && s.metadataJson() != null) nulled++;
                }
            }
        }

        Counts counts = new Counts(deleted, inserts.size(), updated, idsChanged, generalUpdated, typesChanged, nulled,
                erased, expired, truncated, desired.keptUnmatched(), desired.noSource());
        return new ChunkChanges(deletes, inserts, updates, generalUpdates, deltas, counts);
    }

    /**
     * Scope {@code messageTypes} alone (spec 11.2): no entity row is deleted or inserted and no metadata changes. The
     * general copies get D's label; a stored entity row gets D's {@code message_type} only where its (type, position,
     * {@code entity_id}) equals the pinned winner and that winner's matcher is unnamed. Skips don't apply: nothing is
     * written that ingest would have to have written.
     */
    private static ChunkChanges messageTypesOnly(Desired desired, StoredRows stored, Set<Position> touchable) {
        List<EntityUpdate> updates = new ArrayList<>();
        long updated = 0, typesChanged = 0;
        Map<String, Map<Position, DesiredEntityRow>> winners = new HashMap<>();
        for (DesiredEntityRow d : desired.entityRows()) {
            if (d.inheritsLabel() && touchable.contains(d.pos())) {
                winners.computeIfAbsent(d.type(), t -> new HashMap<>()).put(d.pos(), d);
            }
        }
        for (String type : new java.util.TreeSet<>(winners.keySet())) {
            if (!stored.routedTypes().contains(type)) {
                throw new IllegalArgumentException("desired row of type " + type + ", not a routed type");
            }
            for (DesiredEntityRow d : winners.get(type).values().stream().sorted(Comparator.comparing(DesiredEntityRow::pos)).toList()) {
                Map<Integer, Long> differingByBucket = new TreeMap<>();
                for (StoredEntityRow s : stored.entityRows(type, d.pos())) {
                    if (d.entityId().equals(s.entityId()) && !Objects.equals(d.messageType(), s.messageType())) {
                        differingByBucket.merge(s.bucket(), 1L, Long::sum);
                    }
                }
                differingByBucket.forEach((bucket, n) -> {
                    // metadata is not written in this scope; the statement leaves the column alone
                    updates.add(new EntityUpdate(type, d.pos(), d.entityId(), bucket, d.messageType(), null));
                });
                long n = differingByBucket.values().stream().mapToLong(Long::longValue).sum();
                updated += n;
                typesChanged += n;
            }
        }
        List<GeneralUpdate> generalUpdates = new ArrayList<>();
        long generalUpdated = 0;
        if (!stored.entityOnly()) {
            for (DesiredGeneralRow g : desired.generalRows()) {
                if (!touchable.contains(g.pos())) continue;
                List<StoredGeneralRow> copies = stored.generalRows(g.pos());
                long differing = copies.stream().filter(c -> !Objects.equals(g.messageType(), c.messageType())).count();
                if (differing == 0) continue;
                generalUpdates.add(new GeneralUpdate(g.pos(), g.messageType(), null, null));
                generalUpdated += copies.size();
                typesChanged += differing;
            }
        }
        Counts counts = new Counts(0, 0, updated, 0, generalUpdated, typesChanged, 0, 0, 0, 0, desired.keptUnmatched(),
                desired.noSource());
        return new ChunkChanges(List.of(), List.of(), updates, generalUpdates, Map.of(), counts);
    }

    /** Spec 11.6: new metadata only when it may be written and nothing of the message was skipped. */
    private static boolean writeMetadata(MetadataRule rule, Position pos, Map<Position, String> metadataOf,
                                         Set<Position> skippedAt) {
        return rule.write() && metadataOf.get(pos) != null && !skippedAt.contains(pos);
    }

    /** JSON values equal as values: numbers by value, null members as absent (VARIANT returns absent members as null). */
    static boolean sameJson(String a, String b) {
        if (a == null || b == null) return a == null && b == null;
        if (a.equals(b)) return true;
        return Objects.equals(canonical(JSON.readTree(a)), canonical(JSON.readTree(b)));
    }

    private static Object canonical(JsonNode n) {
        if (n == null || n.isNull()) return null;
        if (n.isObject()) {
            Map<String, Object> out = new TreeMap<>();
            for (Map.Entry<String, JsonNode> e : n.properties()) {
                Object v = canonical(e.getValue());
                if (v != null) out.put(e.getKey(), v);
            }
            return out;
        }
        if (n.isArray()) {
            List<Object> out = new ArrayList<>();
            for (JsonNode x : n) out.add(canonical(x));
            return out;
        }
        if (n.isNumber()) return new BigDecimal(n.numberValue().toString()).stripTrailingZeros();
        if (n.isBoolean()) return n.booleanValue();
        return n.asString();
    }
}
