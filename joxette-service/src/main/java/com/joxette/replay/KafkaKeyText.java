package com.joxette.replay;

import org.jooq.Field;
import org.jooq.impl.DSL;

/**
 * The {@code kafka_key} BLOB column read as the key's text, for replay and for filters pushed down on {@code $.key}.
 *
 * <p>The writers store the key's UTF-8 bytes, so {@code decode} returns the key exactly. Reading the BLOB with
 * {@code getString} (or comparing it to a string literal) would instead use DuckDB's escaped BLOB text, where a
 * backslash reads {@code \x5C} and every non-ASCII byte {@code \xHH}. Bytes that are not UTF-8 can only be in rows
 * written before the fix (the key was bound as text, so a key like {@code \xFF} stored the byte 0xFF); they keep the
 * escaped text replay always returned for them, which is that original key.
 */
public final class KafkaKeyText {

    public static final String SQL = "COALESCE(TRY(decode(kafka_key)), CAST(kafka_key AS VARCHAR))";

    /** The key text as a jOOQ field (an unqualified expression over the {@code kafka_key} column). */
    public static Field<String> field() {
        return DSL.field(SQL, String.class);
    }

    /** As {@link #field()}, aliased {@code kafka_key} for a select list. */
    static final Field<String> SELECTED = field().as("kafka_key");

    private KafkaKeyText() {}
}
