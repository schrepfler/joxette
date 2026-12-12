package com.joxette.timeline;

import com.joxette.config.JoxetteProperties;
import com.joxette.index.IndexCompatibility;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.IndexedFieldType;
import com.joxette.index.StampRegistry;
import com.joxette.management.IdSource;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

/**
 * Turns a request into its {@link IndexRead} (spec 7.4, 8.1, 8.3, 8.5): once per request, from the cached
 * {@link StampRegistry}. With {@code joxette.index.read-enabled} off it returns {@link IndexRead#NONE} without touching
 * the registry, so every statement is today's.
 *
 * <ul>
 *   <li>Nothing is read from the index unless every table the source reads has a VARIANT {@code metadata} column
 *       (bare-name match against the snapshot's {@code variantTables}); JSON-typed columns never are.</li>
 *   <li>Arms on a general table split on its flat {@code ix_stamp} column: a topics source (without entity lanes) any of
 *       whose general tables lacks it (not in the snapshot's {@code ixStampTables}: a table the startup migration could
 *       not alter) reads nothing from the index ({@link IndexRead#NONE}; attribution and matcher columns as usual, they
 *       read {@code metadata}). Entity tables have no {@code ix_stamp} and need none.</li>
 *   <li>Only density and values arm (docs/benchmarks/2026-12-11-index-read-cost.md): their json/header/key dimensions
 *       (lanes, colour, hide/only filter keys, the values dimension) substitute when a source topic has a substitutable
 *       current field for them. Dim chips always decode (judged on the page's rows only, so the index would save
 *       little).</li>
 *   <li>Entity hide/only filters never read {@code metadata.entities}: the bucket-pruned entity-table probes are faster.</li>
 *   <li>Events never arm (every {@code kafka_value} chunk is read for the page anyway): no stamps, no members, no entity
 *       types; only attribution ({@code withMetadata}, not with an {@code only} filter) and the matcher columns.</li>
 *   <li>One members map per request: S is narrowed greedily, candidate by candidate, to the stamps that have every
 *       substituted member under the same name (renames aren't followed, v1); a candidate that would empty S is left to
 *       decode.</li>
 *   <li>Entity lanes never come from the general tables (deferred, spec 8.3): {@code lanesFromGeneral} is always false.</li>
 *   <li>An index read is active (has stamps) only when it substitutes something; event attribution
 *       ({@code withMetadata}) needs no arms.</li>
 *   <li>Event attribution ({@link #attribution}) trusts a row's {@code metadata.entities} only when its stamp routes
 *       exactly the entity types the live router routes for the topic today; resolved once per request.</li>
 *   <li>A {@code matcher:<type>} dimension (spec 8.8) reads {@code metadata.matched.<type>} from rows whose stamp is in
 *       S_T, the stamps of the source topics whose config routes the type at all (spec 7.4; not attribution's
 *       "exactly today's types" rule: the matcher id is an ingest-time fact, valid under any stamp that routed the
 *       type). Independent of S and of the arms.</li>
 * </ul>
 */
public final class IndexReadResolver {

    /**
     * Stamp → its entity types, for the stamps whose rows may stand in for the router in one request (spec 8.3): known,
     * and routing exactly the types the live router routes for the stamp's topic. Built on the request's thread; the row
     * mapper only looks stamps up.
     */
    public record Attribution(Map<String, Set<String>> byStamp) {
        public static final Attribution NONE = new Attribution(Map.of());

        public Attribution {
            byStamp = Map.copyOf(byStamp);
        }

        /** The stamp's entity types, or null: the router decides. */
        public Set<String> types(String stamp) {
            return stamp == null ? null : byStamp.get(stamp);
        }
    }

    private final StampRegistry registry;
    private final BooleanSupplier enabled;
    private final Function<String, Set<String>> todaysTypes;
    private final Function<String, String> todaysStamp;

    /** Without the live router: event attribution never reads metadata. */
    public IndexReadResolver(StampRegistry registry, BooleanSupplier enabled) {
        this(registry, enabled, topic -> null);
    }

    /**
     * @param todaysTypes topic → the entity types the live router routes for it today ({@code MessageRouter.routedEntityTypes});
     *                    null: unknown, attribution falls back to the router
     */
    public IndexReadResolver(StampRegistry registry, BooleanSupplier enabled, Function<String, Set<String>> todaysTypes) {
        this(registry, enabled, todaysTypes, topic -> null);
    }

    /**
     * @param todaysStamp topic → the stamp the live router writes for it today ({@code MessageRouter.currentStamp}); null:
     *                    none, so {@link #hint} says nothing for the topic
     */
    public IndexReadResolver(StampRegistry registry, BooleanSupplier enabled, Function<String, Set<String>> todaysTypes,
                             Function<String, String> todaysStamp) {
        this.registry = registry;
        this.enabled = enabled;
        this.todaysTypes = todaysTypes;
        this.todaysStamp = todaysStamp;
    }

    /**
     * Reads the index only while {@code joxette.index.enabled} and {@code joxette.index.read-enabled} are both on (spec
     * 8.5: with writes off, requests are today's; older indexed rows are then decoded too). Read per request.
     */
    public static IndexReadResolver fromProperties(StampRegistry registry, JoxetteProperties.Index index,
                                                   Function<String, Set<String>> todaysTypes) {
        return new IndexReadResolver(registry, () -> index.isEnabled() && index.isReadEnabled(), todaysTypes);
    }

    /** As above, with the live router's stamp per topic for the {@code indexed} hints. */
    public static IndexReadResolver fromProperties(StampRegistry registry, JoxetteProperties.Index index,
                                                   Function<String, Set<String>> todaysTypes,
                                                   Function<String, String> todaysStamp) {
        return new IndexReadResolver(registry, () -> index.isEnabled() && index.isReadEnabled(), todaysTypes, todaysStamp);
    }

    /** A resolver that never reads the index. */
    public static IndexReadResolver disabled() {
        return new IndexReadResolver(null, () -> false);
    }

    private boolean on() {
        return registry != null && enabled.getAsBoolean();
    }

    /**
     * Spec 8.4: the {@code indexed} hints of one request, from one registry snapshot. The returned function maps a
     * dimension (json path or header key) to the indexed field that stores it on every source topic, or null. A topic
     * qualifies when today's config has a field with that source and expression (any type; a substitutable one wins when
     * several match) and the stamp the live router writes for it today ({@code todaysStamp}) is registered and contains
     * exactly that field; the newest registered stamp is not trusted (it can be stale after a revert or a failed plan).
     * Every topic must agree on the same field. {@link IndexHint#substitutes()} says whether reads stand the field in
     * for the dimension (spec 8.1 types).
     *
     * <p>With reads off the function is constant null and the registry is not loaded. Also null when a source table has
     * no VARIANT {@code metadata}, or for a dimension that is neither json nor header. The snapshot, the VARIANT gate and
     * each lane topic's live stamp are taken once, here, so the function does no registry or router work per path. A
     * topics source in {@code entity_only} mode may get an advisory hint (its general table isn't written). A resolver
     * built with the 2/3-argument constructor or the 3-argument {@code fromProperties} has no live stamps and never
     * produces hints.
     */
    public Function<StreamDimension, IndexHint> hints(ResolvedSource src) {
        if (!on()) return d -> null;
        List<String> topics = src.laneTopics();
        if (topics.isEmpty()) return d -> null;
        StampRegistry.Snapshot snap = registry.current();
        if (!snap.variantTables().containsAll(tables(src))) return d -> null;
        Map<String, String> today = new LinkedHashMap<>();
        for (String t : topics) today.put(t, todaysStamp.apply(t));
        return d -> {
            IdSource source = switch (d.kind()) {
                case JSON -> IdSource.VALUE;
                case HEADER -> IdSource.HEADER;
                default -> null;
            };
            if (source == null) return null;
            IndexedFieldConfig first = null;
            for (String t : topics) {
                List<IndexedFieldConfig> matching = snap.currentFields().getOrDefault(t, List.of()).stream()
                        .filter(f -> f.source() == source && d.arg().equals(f.expression())).toList();
                IndexedFieldConfig field = matching.stream().filter(IndexCompatibility::substitutable).findFirst()
                        .orElse(matching.isEmpty() ? null : matching.getFirst());
                if (field == null || (first != null && !first.equals(field))) return null;
                String stamp = today.get(t);
                if (stamp == null || !IndexCompatibility.fieldStamps(snap, t, field).contains(stamp)) return null;
                first = field;
            }
            return new IndexHint(first.name(), source == IdSource.HEADER ? null : first.type().wire(),
                    IndexCompatibility.substitutable(first));
        };
    }

    /** One-shot form of {@link #hints}; a request with many dimensions uses {@link #hints} once. */
    public IndexHint hint(ResolvedSource src, StreamDimension d) {
        return hints(src).apply(d);
    }

    /** Entity filters stay entity-table probes: no entity types reach the arms. */
    public IndexRead density(ResolvedSource src, StreamQuery q) {
        if (!on()) return IndexRead.NONE;
        List<StreamDimension> dims = dims(q.lanesBy(), q.colourBy(), q.serverFilters());
        return withMatchers(resolve(src, dims), src, matcherTypes(dims));
    }

    /** As {@link #density}: entity filters stay entity-table probes. */
    public IndexRead values(ResolvedSource src, StreamDimension dim, List<StreamFilter> filters) {
        if (!on()) return IndexRead.NONE;
        List<StreamDimension> dims = dims(dim, null, filters);
        return withMatchers(resolve(src, dims), src, matcherTypes(dims));
    }

    /**
     * Never armed: no stamps, members or entity types (find, filters and lanes decode). Attribution ({@code withMetadata})
     * on a topics source without entity lanes whose topics route entity types, every table VARIANT, and no {@code only}
     * filter ({@link #hasOnlyFilter}); matcher columns as for density.
     *
     * @param find   unused: every find decodes
     * @param routed the entity types routed from the source topics (attribution)
     */
    public IndexRead events(ResolvedSource src, StreamQuery q, StreamFind find, List<StreamSql.EntityTypeBuckets> routed) {
        if (!on()) return IndexRead.NONE;
        boolean withMetadata = src.source() instanceof StreamSource.Topics && src.entityLanes() == null && !routed.isEmpty()
                && !hasOnlyFilter(q) && registry.current().variantTables().containsAll(tables(src));
        IndexRead read = withMetadata ? new IndexRead(List.of(), Map.of(), List.of(), false, true) : IndexRead.NONE;
        // dim chips included: the page's outer select judges them on the matcher columns
        return withMatchers(read, src, q.matcherTypes());
    }

    /**
     * An {@code only} filter makes the page selective: few rows, so little router work for attribution to save, while
     * projecting {@code ix_stamp}/{@code ix_entities} still costs (×1.15–1.27 warm, docs/benchmarks/2026-12-11-index-read-cost.md
     * "Routing check"). Such pages attribute through the router, with the reads-off statement.
     */
    private static boolean hasOnlyFilter(StreamQuery q) {
        return q.serverFilters().stream().anyMatch(f -> f.mode() == StreamFilter.Mode.ONLY);
    }

    /**
     * Spec 8.8: names for a {@code matcher:<type>} dimension's ids over {@code topics}, from one registry snapshot; the
     * live router's stamp per topic orders them first ({@link IndexCompatibility#matcherNames}). Empty when reads are off.
     */
    public List<IndexCompatibility.MatcherName> matcherNames(List<String> topics, String type) {
        if (!on()) return List.of();
        return IndexCompatibility.matcherNames(registry.current(), topics, type, todaysStamp);
    }

    /**
     * A follow session's S_T per matcher type (spec 8.6, 8.8), by the rule {@link #density} and friends apply: type → the
     * stamps whose {@code metadata.matched.<type>} live records may answer from; an empty set when the dimension can't be
     * served (a table without VARIANT metadata). Empty map when reads are off or there are no types (the registry is
     * then not loaded). Resolved once per session and refreshed with its attribution set ({@link FollowAttribution}).
     */
    public Map<String, Set<String>> matcherStamps(ResolvedSource src, List<String> types) {
        if (types.isEmpty() || !on()) return Map.of();
        Map<String, Set<String>> out = new LinkedHashMap<>();
        matcherSets(registry.current(), src, types).forEach((type, stamps) -> out.put(type, Set.copyOf(stamps)));
        return out;
    }

    private static List<String> matcherTypes(List<StreamDimension> dims) {
        return dims.stream().filter(d -> d.kind() == StreamDimension.Kind.MATCHER).map(StreamDimension::arg).distinct().toList();
    }

    /**
     * Each matcher type of the request gets S_T (sorted, bound in that order). Only topics sources: entity sources reject
     * the dimension at validation. Reads off: no columns at all (NULL as well).
     */
    private IndexRead withMatchers(IndexRead read, ResolvedSource src, List<String> types) {
        if (types.isEmpty() || !on() || !(src.source() instanceof StreamSource.Topics)) return read;
        return read.withMatchers(matcherSets(registry.current(), src, types));
    }

    /**
     * Type → S_T over the source's lane topics, or an empty list for every type unless every table the statements read
     * (the entity table for entity lanes) and every general table (what the bus carries to follow) has VARIANT metadata.
     */
    private static Map<String, List<String>> matcherSets(StampRegistry.Snapshot snap, ResolvedSource src, List<String> types) {
        boolean variant = snap.variantTables().containsAll(tables(src))
                && src.topics().stream().allMatch(t -> snap.variantTables().contains(bare(t.table())));
        Map<String, List<String>> out = new LinkedHashMap<>();
        for (String type : types) {
            out.put(type, variant && StreamLimits.ENTITY_TYPE.matcher(type).matches()
                    ? new ArrayList<>(new TreeSet<>(entityStamps(snap, src.laneTopics(), type))) : List.of());
        }
        return out;
    }

    /** The request's attribution context for {@code topics} (one registry snapshot); {@link Attribution#NONE} when off. */
    public Attribution attribution(List<String> topics) {
        if (!on()) return Attribution.NONE;
        return attribution(registry.current(), topics);
    }

    /**
     * A follow session's attribution context (spec 8.6), by the rule {@link #attribution(List)} applies, for the source's
     * lane topics. As in history, nothing is read from metadata unless every table the live records come from has a
     * VARIANT {@code metadata} column: the general tables for a topics source (with or without entity lanes, the bus
     * carries general rows), the entity table for an entity or entity type source. {@link Attribution#NONE} when off,
     * without touching the registry.
     */
    public Attribution attribution(ResolvedSource src) {
        if (!on()) return Attribution.NONE;
        StampRegistry.Snapshot snap = registry.current();
        List<String> tables = src.source() instanceof StreamSource.Topics
                ? src.topics().stream().map(t -> bare(t.table())).toList() : tables(src);
        if (!snap.variantTables().containsAll(tables)) return Attribution.NONE;
        return attribution(snap, src.laneTopics());
    }

    /**
     * The registry's generation ({@link StampRegistry#generation()}; 0 without a registry): a long-lived reader re-resolves
     * its {@link Attribution} when it moves. Never loads.
     */
    public long generation() {
        return registry == null ? 0 : registry.generation();
    }

    private Attribution attribution(StampRegistry.Snapshot snap, List<String> topics) {
        Map<String, Set<String>> out = new LinkedHashMap<>();
        for (String topic : topics) {
            Set<String> today = todaysTypes.apply(topic);
            if (today == null) continue;
            for (String stamp : snap.stampsByTopic().getOrDefault(topic, List.of())) {
                Set<String> types = IndexCompatibility.stampEntityTypes(snap, stamp);
                if (types != null && types.equals(today)) out.put(stamp, types);
            }
        }
        return new Attribution(out);
    }

    private static List<StreamDimension> dims(StreamDimension first, StreamDimension second, List<StreamFilter> filters) {
        List<StreamDimension> dims = new ArrayList<>();
        dims.add(first);
        if (second != null) dims.add(second);
        for (StreamFilter f : filters) if (f.mode() != StreamFilter.Mode.DIM) dims.add(f.key());
        return dims;
    }

    private static String bare(String qualifiedTable) {
        return qualifiedTable.substring(qualifiedTable.lastIndexOf('.') + 1);
    }

    /** The tables whose {@code metadata} the source's statements read. */
    private static List<String> tables(ResolvedSource src) {
        if (src.entityType() != null) return List.of(bare(src.entityType().table()));
        if (src.isEntity()) return List.of(bare(src.entity().table()));
        if (src.entityLanes() != null) return List.of(bare(src.entityLanes().table()));
        return src.topics().stream().map(t -> bare(t.table())).toList();
    }

    /** The general tables the source's arms would split on {@code ix_stamp}: a topics source's, without entity lanes. */
    private static List<String> ixStampTables(ResolvedSource src) {
        boolean topicSource = src.source() instanceof StreamSource.Topics && src.entityLanes() == null;
        return topicSource ? src.topics().stream().map(t -> bare(t.table())).toList() : List.of();
    }

    /** Density and values: json/header/key dimensions only; entity filters stay entity-table probes (read cost). */
    private IndexRead resolve(ResolvedSource src, List<StreamDimension> dims) {
        StampRegistry.Snapshot snap = registry.current();
        if (!snap.variantTables().containsAll(tables(src))) return IndexRead.NONE;
        if (!snap.ixStampTables().containsAll(ixStampTables(src))) return IndexRead.NONE;
        List<String> topics = src.laneTopics();

        Set<String> s = null;
        Map<StreamDimension, String> members = new LinkedHashMap<>();
        Set<String> longMembers = new LinkedHashSet<>();
        for (StreamDimension d : new LinkedHashSet<>(dims)) {
            IdSource source = switch (d.kind()) {
                case JSON -> IdSource.VALUE;
                case HEADER -> IdSource.HEADER;
                case KEY -> IdSource.KEY;
                default -> null;
            };
            if (source == null) continue;
            IndexedFieldConfig field = null;
            for (String t : topics) {
                Optional<IndexedFieldConfig> f = IndexCompatibility.currentField(snap, t, source, d.arg());
                if (f.isPresent()) {
                    field = f.get();
                    break;
                }
            }
            if (field == null) continue;
            Set<String> stamps = new LinkedHashSet<>();
            for (String t : topics) stamps.addAll(IndexCompatibility.fieldStamps(snap, t, field));
            Set<String> next = intersect(s, stamps);
            if (next.isEmpty()) continue;   // left to decode
            s = next;
            members.put(d, IndexRead.fieldMember(field.name()));
            if (field.type() == IndexedFieldType.LONG) longMembers.add(IndexRead.fieldMember(field.name()));
        }

        if (s == null || s.isEmpty() || members.isEmpty()) return IndexRead.NONE;
        return new IndexRead(new ArrayList<>(new TreeSet<>(s)), members, List.of(), false, false, longMembers);
    }

    private static Set<String> entityStamps(StampRegistry.Snapshot snap, List<String> topics, String type) {
        Set<String> out = new LinkedHashSet<>();
        for (String t : topics) out.addAll(IndexCompatibility.entityStamps(snap, t, type));
        return out;
    }

    private static Set<String> intersect(Set<String> current, Set<String> candidate) {
        Set<String> out = new LinkedHashSet<>(candidate);
        if (current != null) out.retainAll(current);
        return out;
    }
}
