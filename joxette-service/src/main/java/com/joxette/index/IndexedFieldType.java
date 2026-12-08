package com.joxette.index;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;
import com.joxette.api.error.ValidationException;

/** The declared type of an indexed field and the from_json type that makes DuckDB shred it with stats (spec 3). */
public enum IndexedFieldType {
    STRING("string", "VARCHAR"),
    LONG("long", "BIGINT"),
    DOUBLE("double", "DOUBLE"),
    BOOLEAN("boolean", "BOOLEAN"),
    /** UTC, naive: the experiment verified shredding for TIMESTAMP only. */
    TIMESTAMP("timestamp", "TIMESTAMP");

    private final String wire;
    private final String sqlType;

    IndexedFieldType(String wire, String sqlType) {
        this.wire = wire;
        this.sqlType = sqlType;
    }

    @JsonValue
    public String wire() { return wire; }

    /** The {@code from_json} schema type: a fixed keyword, safe to inline in SQL. */
    public String sqlType() { return sqlType; }

    @JsonCreator
    public static IndexedFieldType fromWire(String raw) {
        if (raw == null) throw ValidationException.field("type", "is required (string, long, double, boolean or timestamp)");
        for (IndexedFieldType t : values()) {
            if (t.wire.equalsIgnoreCase(raw)) return t;
        }
        throw ValidationException.field("type", "must be string, long, double, boolean or timestamp (got '" + raw + "')");
    }
}
