package com.joxette.timeline;

import java.util.List;

/**
 * The metadata-index read path's arm conditions (docs/metadata-index.md): with an active {@link IndexRead} each base
 * select of the {@code src} CTE is arm I (rows whose index is usable: compatible stamp, nothing skipped) UNION ALL arm F
 * (every other row, decoded as without the index). The two conditions must partition the rows: every row lands in
 * exactly one arm, NULLs included.
 *
 * <p>{@link #METADATA} is what production uses; other strategies exist for the index read-cost benchmark, which reads
 * the same statements against other physical layouts (a flat stamp column, a lookup table).
 */
public interface IndexArmPredicates {

    /** Arm I's condition, a parenthesized boolean expression over the scanned table (also used in {@code COALESCE(…, FALSE)}). */
    void armI(ArmSql s, List<String> stamps);

    /** Arm F's condition with its leading {@code " AND "}: the complement of {@link #armI}, rows with a NULL arm I included. */
    void armF(ArmSql s, List<String> stamps);

    /**
     * Text appended to the WHERE of every base scan of a source select (both arms, or the one scan without an active read),
     * after the time window: empty, or {@code " AND <condition>"}. A necessary condition of the statement's own filters,
     * so it never changes an answer. {@code topic} is a general table's literal topic, null for an entity table.
     */
    default void baseRestriction(ArmSql s, String topic) {
    }

    /** Today's predicates on the {@code metadata} VARIANT column: {@code (stamp IN (S) AND nothing skipped)}. */
    IndexArmPredicates METADATA = new IndexArmPredicates() {
        @Override
        public void armI(ArmSql s, List<String> stamps) {
            s.text("(CAST(metadata.stamp AS VARCHAR) IN (");
            for (int i = 0; i < stamps.size(); i++) {
                if (i > 0) s.text(", ");
                s.param("CAST(? AS VARCHAR)", stamps.get(i));
            }
            s.text(") AND metadata.skipped IS NULL)");
        }

        /** A NULL condition (NULL metadata, NULL stamp) is not arm I, so it is arm F. */
        @Override
        public void armF(ArmSql s, List<String> stamps) {
            s.text(" AND NOT COALESCE(");
            armI(s, stamps);
            s.text(", FALSE)");
        }

        @Override
        public String toString() {
            return "IndexArmPredicates.METADATA";
        }
    };
}
