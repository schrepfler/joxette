package com.joxette.timeline;

import java.util.List;

/**
 * The metadata-index read path's arm conditions (docs/metadata-index.md): with an active {@link IndexRead} each base
 * select of the {@code src} CTE is arm I (rows whose index is usable: compatible stamp, nothing skipped) UNION ALL arm F
 * (every other row, decoded as without the index). The two conditions must partition the rows: every row lands in
 * exactly one arm, NULLs included.
 *
 * <p>{@link #IX_STAMP} is what production uses: general tables split on their flat {@code ix_stamp} column, entity
 * tables (which have none) on {@link #METADATA}. Other strategies exist for the index read-cost benchmark, which reads the
 * same statements against other physical layouts (a lookup table).
 */
public interface IndexArmPredicates {

    /**
     * Arm I's condition, a parenthesized boolean expression over the scanned table (also used in {@code COALESCE(…, FALSE)}).
     * {@code topic} is the scanned general table's literal topic, null for an entity table or a statement with no table.
     */
    void armI(ArmSql s, List<String> stamps, String topic);

    /**
     * Arm F's condition with its leading {@code " AND "}: the complement of {@link #armI}, rows with a NULL arm I included.
     * {@code topic} as for {@link #armI}.
     */
    void armF(ArmSql s, List<String> stamps, String topic);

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
        public void armI(ArmSql s, List<String> stamps, String topic) {
            s.text("(CAST(metadata.stamp AS VARCHAR) IN (");
            stampParams(s, stamps);
            s.text(") AND metadata.skipped IS NULL)");
        }

        /** A NULL condition (NULL metadata, NULL stamp) is not arm I, so it is arm F. */
        @Override
        public void armF(ArmSql s, List<String> stamps, String topic) {
            s.text(" AND NOT COALESCE(");
            armI(s, stamps, topic);
            s.text(", FALSE)");
        }

        @Override
        public String toString() {
            return "IndexArmPredicates.METADATA";
        }
    };

    /**
     * Production: on a general table ({@code topic} non-null) the flat {@code ix_stamp} column, arm I
     * {@code (g.ix_stamp IN (S))} and arm F {@code (g.ix_stamp NOT IN (S) OR g.ix_stamp IS NULL)}. The writer sets
     * {@code ix_stamp} only when the row has metadata and skipped nothing, so arm I is {@link #METADATA}'s for rows it
     * wrote; rows written before the column (ix_stamp NULL) are arm F, decoded. With S non-empty and non-NULL, arm I is
     * TRUE, FALSE or (ix_stamp NULL) NULL, so arm F is its exact complement. Qualified with the arms' table alias
     * {@code g}: an events read with attribution also projects an {@code ix_stamp} alias. Entity tables have no
     * {@code ix_stamp} and get {@link #METADATA}'s arms.
     */
    IndexArmPredicates IX_STAMP = new IndexArmPredicates() {
        @Override
        public void armI(ArmSql s, List<String> stamps, String topic) {
            if (topic == null) {
                METADATA.armI(s, stamps, null);
                return;
            }
            s.text("(g.ix_stamp IN (");
            stampParams(s, stamps);
            s.text("))");
        }

        @Override
        public void armF(ArmSql s, List<String> stamps, String topic) {
            if (topic == null) {
                METADATA.armF(s, stamps, null);
                return;
            }
            s.text(" AND (g.ix_stamp NOT IN (");
            stampParams(s, stamps);
            s.text(") OR g.ix_stamp IS NULL)");
        }

        @Override
        public String toString() {
            return "IndexArmPredicates.IX_STAMP";
        }
    };

    /** {@code CAST(? AS VARCHAR), …}, one bound stamp each. */
    private static void stampParams(ArmSql s, List<String> stamps) {
        for (int i = 0; i < stamps.size(); i++) {
            if (i > 0) s.text(", ");
            s.param("CAST(? AS VARCHAR)", stamps.get(i));
        }
    }
}
