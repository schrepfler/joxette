package com.joxette.timeline;

import com.joxette.index.TopicIndexPlan;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * How one request reads the metadata index (spec 8.2). {@code stamps} is S: rows whose stamp is in it and that skipped
 * nothing are arm I. {@code members} maps each substituted json/header/key dimension to its VARIANT member path (in
 * column order: ix_0, ix_1, …). {@code entityTypes} are the entity types whose filters and find read
 * {@code metadata.entities} in arm I (topic sources). {@code lanesFromGeneral}: entity lanes read the general tables in
 * arm I. {@code withMetadata}: events also select the row's stamp and entities (attribution). {@code longMembers}: the
 * members (values of {@code members}) whose field type is {@code long}; their only-filters also get a typed equality in
 * arm I so BIGINT statistics can skip row groups. Built from validated names only; every stamp and value is bound.
 */
public record IndexRead(List<String> stamps, Map<StreamDimension, String> members, List<String> entityTypes,
                        boolean lanesFromGeneral, boolean withMetadata, Set<String> longMembers) {

    public static final IndexRead NONE = new IndexRead(List.of(), Map.of(), List.of(), false, false);

    /** Without long members. */
    public IndexRead(List<String> stamps, Map<StreamDimension, String> members, List<String> entityTypes,
                     boolean lanesFromGeneral, boolean withMetadata) {
        this(stamps, members, entityTypes, lanesFromGeneral, withMetadata, Set.of());
    }

    /** {@code metadata.fields."<name>"} for a name matching {@link TopicIndexPlan#FIELD_NAME}: nothing to escape. */
    private static final Pattern FIELD_MEMBER =
            Pattern.compile("metadata\\.fields\\.\"" + TopicIndexPlan.FIELD_NAME.pattern() + "\"");

    public IndexRead {
        stamps = List.copyOf(stamps);
        members = Collections.unmodifiableMap(new LinkedHashMap<>(members));
        entityTypes = List.copyOf(entityTypes);
        longMembers = Set.copyOf(longMembers);
        if (!members.values().containsAll(longMembers)) {
            throw new IllegalArgumentException("long members must be members: " + longMembers);
        }
        for (Map.Entry<StreamDimension, String> m : members.entrySet()) {
            StreamDimension.Kind kind = m.getKey().kind();
            if (kind != StreamDimension.Kind.JSON && kind != StreamDimension.Kind.HEADER && kind != StreamDimension.Kind.KEY) {
                throw new IllegalArgumentException("not an indexed dimension: " + m.getKey());
            }
            if (!FIELD_MEMBER.matcher(m.getValue()).matches()) {
                throw new IllegalArgumentException("not a field member: " + m.getValue());
            }
        }
        for (String t : entityTypes) {
            if (!StreamLimits.ENTITY_TYPE.matcher(t).matches()) throw new IllegalArgumentException("invalid entity type: " + t);
        }
    }

    /**
     * Arm I exists: at least one compatible stamp, and something to read from the index (a member, an entity type or
     * lanes). Stamps with nothing to substitute would only split the scan in two for identical results.
     * {@code withMetadata} alone needs no arms: the events statement then projects the attribution columns from one scan.
     */
    public boolean active() {
        return !stamps.isEmpty() && (!members.isEmpty() || !entityTypes.isEmpty() || lanesFromGeneral);
    }

    /** {@code metadata.fields."<name>"}: chained dot access (a dotted string in variant_extract matches nothing). */
    public static String fieldMember(String name) {
        if (name == null || !TopicIndexPlan.FIELD_NAME.matcher(name).matches()) {
            throw new IllegalArgumentException("invalid field name: " + name);
        }
        return "metadata.fields.\"" + name + "\"";
    }

    public static String entityMember(String type) {
        if (type == null || !StreamLimits.ENTITY_TYPE.matcher(type).matches()) {
            throw new IllegalArgumentException("invalid entity type: " + type);
        }
        return "metadata.entities." + type;
    }
}
