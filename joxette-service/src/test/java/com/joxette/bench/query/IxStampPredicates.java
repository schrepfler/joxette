package com.joxette.bench.query;

import com.joxette.timeline.ArmSql;
import com.joxette.timeline.IndexArmPredicates;

import java.util.List;

/**
 * L2's arms (spec 6.1) on the flat {@code ix_stamp VARCHAR} column: arm I {@code (g.ix_stamp IN (S))}, arm F
 * {@code (g.ix_stamp NOT IN (S) OR g.ix_stamp IS NULL)}. The writer sets {@code ix_stamp} only when the row has metadata
 * and skipped nothing, so arm I is today's {@code (metadata.stamp IN (S) AND metadata.skipped IS NULL)}. Qualified with
 * the arms' table alias {@code g}: an events read with attribution also projects an {@code ix_stamp} alias.
 *
 * <p><b>Entity tables.</b> {@code ix_stamp} exists only on the general table, and {@code StreamSql} gives the arm
 * conditions no table. It does give {@link #baseRestriction} the table's topic (null for an entity table) immediately
 * before each arm's condition in every base select. So this strategy writes the {@code ix_stamp} arms only for the arm
 * whose base restriction just named a topic; any other arm (entity tables, and the production-disabled
 * lanes-from-general and indexed-unattributed statements, which call no base restriction) gets
 * {@link IndexArmPredicates#METADATA}'s arms, i.e. L1's. An entity-source case measured as L2 therefore reads L1's arms
 * on the entity table (results label it L2; the benchmark's own matrix only builds topic sources, so it never measures
 * one). One instance per statement: it carries that state between two calls.
 */
public final class IxStampPredicates implements IndexArmPredicates {

    /** The next arm condition is on a general table (its base restriction named a topic). */
    private boolean general;

    @Override
    public void baseRestriction(ArmSql s, String topic) {
        general = topic != null;
    }

    @Override
    public void armI(ArmSql s, List<String> stamps) {
        if (!consume()) {
            METADATA.armI(s, stamps);
            return;
        }
        s.text("(g.ix_stamp IN (");
        params(s, stamps);
        s.text("))");
    }

    @Override
    public void armF(ArmSql s, List<String> stamps) {
        if (!consume()) {
            METADATA.armF(s, stamps);
            return;
        }
        s.text(" AND (g.ix_stamp NOT IN (");
        params(s, stamps);
        s.text(") OR g.ix_stamp IS NULL)");
    }

    private boolean consume() {
        boolean g = general;
        general = false;
        return g;
    }

    private static void params(ArmSql s, List<String> stamps) {
        for (int i = 0; i < stamps.size(); i++) {
            if (i > 0) s.text(", ");
            s.param("CAST(? AS VARCHAR)", stamps.get(i));
        }
    }

    @Override
    public String toString() {
        return "IxStampPredicates";
    }
}
