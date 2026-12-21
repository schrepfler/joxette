package com.joxette.streams;

import com.joxette.index.FieldExtractor;
import com.joxette.index.FieldValue;
import com.joxette.index.IndexCompatibility;
import com.joxette.index.IndexedFieldConfig;
import com.joxette.index.ParsedValue;
import com.joxette.index.StampRegistry;
import com.joxette.management.IdSource;
import com.joxette.replay.CassetteRecord;
import com.joxette.replay.EntityRecord;
import com.joxette.replay.KafkaMessage;
import com.joxette.timeline.IndexRead;

import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The {@code ix_} dims of a SOL load (docs/metadata-index.md, arm I / arm F), exact whatever the index holds. A row is
 * arm I when its metadata is non-NULL, skipped nothing, and its stamp is one of its topic's compatible stamps: the
 * stamps holding every {@code ix_} field the plan references for that topic ({@link IndexCompatibility#fieldStamps},
 * intersected). Its values are read from {@code metadata.fields."<name>"}, cast to the field's type. Every other row
 * (arm F) gets them from {@link FieldExtractor} on the record rebuilt as ingest saw it: key text, the stored header text
 * as UTF-8 bytes, the raw value. With reads off, or a table whose metadata isn't VARIANT, every row is arm F and the
 * statement doesn't touch {@code metadata}.
 *
 * <p>Either way an {@code ix_} name is absent from a row's dims when its topic doesn't define the field, when the value
 * is absent, or when the extractor reports an issue: the index holds no value for those (an issue skips the row).
 */
final class IndexFieldColumns {

    /** Column holding the row's raw value on arm F rows, when the payload projection doesn't carry it. */
    private static final String VALUE_COLUMN = "ix_value";
    private static final String ARM_COLUMN = "ix_arm";

    /** One column read on arm I rows: the field of {@code ixName} on {@code topic}. */
    private record FieldColumn(String topic, String ixName, IndexedFieldConfig field, String column) {}

    private final SolFieldPlan plan;
    /** topic → its compatible stamps (non-empty); empty map = no arm I. */
    private final Map<String, List<String>> armStamps;
    private final List<FieldColumn> columns;
    /** Arm F needs the raw value and the payload projection doesn't load it whole. */
    private final boolean valueColumn;

    private IndexFieldColumns(SolFieldPlan plan, Map<String, List<String>> armStamps) {
        this.plan = plan;
        this.armStamps = armStamps;
        List<FieldColumn> cols = new ArrayList<>();
        armStamps.keySet().forEach(topic -> plan.ixByTopic().get(topic).forEach((ixName, field) ->
                cols.add(new FieldColumn(topic, ixName, field, "ix_c" + cols.size()))));
        this.columns = List.copyOf(cols);
        boolean anyValueField = plan.ixByTopic().values().stream()
                .anyMatch(m -> m.values().stream().anyMatch(f -> f.source() == IdSource.VALUE));
        this.valueColumn = !plan.fullPayload() && anyValueField;
    }

    /**
     * The columns of {@code plan} on {@code table} (bare name, e.g. {@code entity_order}); {@code snapshot} null when
     * reads are off.
     */
    static IndexFieldColumns of(SolFieldPlan plan, String table, StampRegistry.Snapshot snapshot) {
        Map<String, List<String>> arm = new LinkedHashMap<>();
        if (snapshot != null && snapshot.variantTables().contains(table)) {
            plan.ixByTopic().forEach((topic, fields) -> {
                Set<String> stamps = null;
                for (IndexedFieldConfig f : fields.values()) {
                    Set<String> s = IndexCompatibility.fieldStamps(snapshot, topic, f);
                    if (stamps == null) stamps = new LinkedHashSet<>(s);
                    else stamps.retainAll(s);
                }
                if (stamps != null && !stamps.isEmpty()) arm.put(topic, List.copyOf(stamps));
            });
        }
        return new IndexFieldColumns(plan, arm);
    }

    /** Whether the plan references any {@code ix_} field: otherwise there are no columns and no dims. */
    boolean any() {
        return !plan.ixByTopic().isEmpty();
    }

    /** Appends {@code , <column> …} to a select list over the entity table, binding in text order. */
    void appendColumns(StringBuilder sql, List<Object> binds) {
        if (!any()) return;
        if (!armStamps.isEmpty()) {
            sql.append(", ");
            armI(sql, binds, armStamps.keySet());
            sql.append(" AS ").append(ARM_COLUMN);
            for (FieldColumn c : columns) {
                sql.append(", CASE WHEN ");
                armI(sql, binds, List.of(c.topic()));
                sql.append(" THEN CAST(").append(IndexRead.fieldMember(c.field().name())).append(" AS ")
                        .append(c.field().type().sqlType()).append(") END AS ").append(c.column());
            }
        }
        if (valueColumn) {
            if (armStamps.isEmpty()) {
                sql.append(", kafka_value AS ").append(VALUE_COLUMN);
            } else {
                sql.append(", CASE WHEN NOT ");
                armI(sql, binds, armStamps.keySet());
                sql.append(" THEN kafka_value END AS ").append(VALUE_COLUMN);
            }
        }
    }

    /**
     * {@code COALESCE((metadata IS NOT NULL AND metadata.skipped IS NULL AND (topic = ? AND stamp IN (…) OR …)), FALSE)}:
     * never NULL, so {@code NOT} of it is arm F exactly.
     */
    private void armI(StringBuilder sql, List<Object> binds, Iterable<String> topics) {
        sql.append("COALESCE((metadata IS NOT NULL AND metadata.skipped IS NULL AND (");
        boolean first = true;
        for (String topic : topics) {
            if (!first) sql.append(" OR ");
            first = false;
            sql.append("(topic = CAST(? AS VARCHAR) AND CAST(metadata.stamp AS VARCHAR) IN (");
            binds.add(topic);
            List<String> stamps = armStamps.get(topic);
            for (int i = 0; i < stamps.size(); i++) {
                sql.append(i == 0 ? "" : ", ").append("CAST(? AS VARCHAR)");
                binds.add(stamps.get(i));
            }
            sql.append("))");
        }
        sql.append(")), FALSE)");
    }

    /**
     * The row's {@code ix_} dims. {@code rawValue} is the row's raw value when the payload projection loaded it whole
     * (a full plan), else ignored: the {@code ix_value} column carries it for arm F rows.
     */
    Map<String, Object> dims(ResultSet rs, EntityRecord record, byte[] rawValue) throws SQLException {
        Map<String, IndexedFieldConfig> fields = plan.ixByTopic().get(record.topic());
        if (fields == null || fields.isEmpty()) return Map.of();
        Map<String, Object> out = new HashMap<>();
        if (!armStamps.isEmpty() && rs.getBoolean(ARM_COLUMN)) {
            for (FieldColumn c : columns) {
                if (!c.topic().equals(record.topic())) continue;
                Object v = read(rs, c);
                if (v != null) out.put(c.ixName(), v);
            }
            return Collections.unmodifiableMap(out);
        }
        byte[] value = valueColumn ? rs.getBytes(VALUE_COLUMN) : rawValue;
        KafkaMessage message = message(record, value);
        ParsedValue parsed = new ParsedValue(value);
        fields.forEach((ixName, field) -> {
            FieldValue v = FieldExtractor.extract(field, message, parsed);
            if (!v.skipped() && v.value() != null) out.put(ixName, v.value());
        });
        return Collections.unmodifiableMap(out);
    }

    /** The arm I value as {@link FieldExtractor} types it: String, Long, Double, Boolean or LocalDateTime. */
    private static Object read(ResultSet rs, FieldColumn c) throws SQLException {
        String col = c.column();
        Object v = switch (c.field().type()) {
            case STRING -> rs.getString(col);
            case LONG -> rs.getLong(col);
            case DOUBLE -> rs.getDouble(col);
            case BOOLEAN -> rs.getBoolean(col);
            case TIMESTAMP -> rs.getObject(col, LocalDateTime.class);
        };
        return rs.wasNull() ? null : v;
    }

    /**
     * The record as the extractor saw it at ingest: the key text (the UTF-8 bytes written decode back to it), each
     * header's stored text as UTF-8 bytes (the writer stores {@code decodeHeaderValue} of the original bytes, which the
     * extractor reads back unchanged), the raw value.
     */
    private static KafkaMessage message(EntityRecord r, byte[] value) {
        List<KafkaMessage.Header> headers = new ArrayList<>();
        if (r.headers() != null) {
            for (CassetteRecord.Header h : r.headers()) {
                headers.add(new KafkaMessage.Header(h.key(),
                        h.value() == null ? new byte[0] : h.value().getBytes(StandardCharsets.UTF_8)));
            }
        }
        return new KafkaMessage(r.topic(), r.partition(), r.offset(), r.timestamp().toEpochMilli(), r.key(), value,
                List.copyOf(headers));
    }
}
