package com.joxette.streams;

import com.joxette.index.IndexedFieldConfig;
import com.sol.engine.SolFieldRefs.Refs;
import com.sol.model.Event;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * What a SOL load must fetch beyond the record columns: the payload (all of it, or only some top-level keys) and
 * the metadata-index fields a program references as {@code ix_<name>}.
 *
 * @param fullPayload  load the whole payload as dims
 * @param payloadKeys  top-level payload keys to load when {@code fullPayload} is false (sorted)
 * @param ixByTopic    topic → (SOL name {@code ix_<name>} → field); topics and names nobody defines are absent
 */
public record SolFieldPlan(boolean fullPayload, List<String> payloadKeys,
                           Map<String, Map<String, IndexedFieldConfig>> ixByTopic) {

    public static final String IX_PREFIX = "ix_";
    private static final String VALUE_RAW = "value_raw";

    /** Full payload, no index fields. */
    public static final SolFieldPlan FULL = new SolFieldPlan(true, List.of(), Map.of());

    public SolFieldPlan {
        payloadKeys = List.copyOf(payloadKeys);
        ixByTopic = Map.copyOf(ixByTopic);
    }

    public static SolFieldPlan forPreview(Refs refs, Map<String, List<IndexedFieldConfig>> fieldsByTopic) {
        return build(refs, fieldsByTopic, false);
    }

    /** A replay sends the whole record, so the payload is always full. */
    public static SolFieldPlan forReplay(Refs refs, Map<String, List<IndexedFieldConfig>> fieldsByTopic) {
        return build(refs, fieldsByTopic, true);
    }

    private static SolFieldPlan build(Refs refs, Map<String, List<IndexedFieldConfig>> fieldsByTopic, boolean forceFull) {
        boolean full = forceFull || refs.wholeEvents() || refs.dims().contains(VALUE_RAW);
        Set<String> keys = new TreeSet<>();
        Set<String> ixNames = new TreeSet<>();
        for (String d : refs.dims()) {
            if (d.startsWith(IX_PREFIX)) ixNames.add(d);
            else if (!Event.RESERVED_DIMS.contains(d) && !d.equals(VALUE_RAW)) keys.add(d);
        }
        Map<String, Map<String, IndexedFieldConfig>> ix = new TreeMap<>();
        fieldsByTopic.forEach((topic, fields) -> {
            for (IndexedFieldConfig f : fields) {
                String name = IX_PREFIX + f.name();
                if (ixNames.contains(name)) ix.computeIfAbsent(topic, t -> new TreeMap<>()).put(name, f);
            }
        });
        return new SolFieldPlan(full, new ArrayList<>(keys), ix);
    }

    /** All referenced {@code ix_} names that some topic defines. */
    public Set<String> ixNames() {
        Set<String> out = new TreeSet<>();
        ixByTopic.values().forEach(m -> out.addAll(m.keySet()));
        return out;
    }

    /** Stable text for caching: equal for plans that fetch the same things. */
    public String key() {
        StringBuilder sb = new StringBuilder(fullPayload ? "full" : "keys").append('|').append(String.join(",", payloadKeys));
        new TreeMap<>(ixByTopic).forEach((topic, m) -> {
            sb.append('|').append(topic).append(':');
            new TreeMap<>(m).forEach((n, f) -> sb.append(n).append('=').append(f.source()).append('/')
                    .append(f.expression()).append('/').append(f.type().wire()).append(';'));
        });
        return sb.toString();
    }
}
