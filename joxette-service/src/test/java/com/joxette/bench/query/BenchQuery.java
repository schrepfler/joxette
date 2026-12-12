package com.joxette.bench.query;

import com.joxette.timeline.SqlQuery;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;
import java.util.function.Function;
import java.util.function.UnaryOperator;

/**
 * A case's statement. Fixed for every layout but L3's filtered cases: those first read {@code ix_lookup}
 * ({@link LookupRestriction#read}) on the measuring connection, then build the statement with that restriction, so the
 * lookup read is part of the measured time and I/O (spec 6.1). The restriction is built for this one statement only.
 */
public final class BenchQuery {

    private final SqlQuery fixed;
    private final LookupRestriction.Request lookup;
    private final Function<LookupRestriction, SqlQuery> restricted;
    private final EventAttribution attribution;

    private BenchQuery(SqlQuery fixed, LookupRestriction.Request lookup, Function<LookupRestriction, SqlQuery> restricted,
                       EventAttribution attribution) {
        this.fixed = fixed;
        this.lookup = lookup;
        this.restricted = restricted;
        this.attribution = attribution;
    }

    private BenchQuery(SqlQuery fixed, LookupRestriction.Request lookup, Function<LookupRestriction, SqlQuery> restricted) {
        this(fixed, lookup, restricted, null);
    }

    /** This query with production's per-row events attribution run on its rows (measured, and fingerprinted). */
    public BenchQuery withAttribution(EventAttribution a) {
        return new BenchQuery(fixed, lookup, restricted, a);
    }

    /** The events attribution this query runs on its rows, or null (not an events query). */
    public EventAttribution attribution() {
        return attribution;
    }

    /** A fresh row hook for one run, or null (no attribution). */
    public EventAttribution.RowHook rowHook() {
        return attribution == null ? null : attribution.hook();
    }

    public static BenchQuery of(SqlQuery sql) {
        return new BenchQuery(Objects.requireNonNull(sql), null, null);
    }

    /** A statement built after reading the lookup for {@code request}. */
    public static BenchQuery withLookup(LookupRestriction.Request request, Function<LookupRestriction, SqlQuery> build) {
        return new BenchQuery(null, Objects.requireNonNull(request), Objects.requireNonNull(build));
    }

    /** Whether {@link #resolve} reads the lookup first. */
    public boolean readsLookup() {
        return lookup != null;
    }

    /** The statement to run on {@code conn} (L3: after reading the lookup on it). */
    public SqlQuery resolve(Connection conn) throws SQLException {
        return lookup == null ? fixed : restricted.apply(LookupRestriction.read(conn, lookup));
    }

    /** This query with {@code f} applied to the statement it resolves to (tests: a tampered statement). */
    public BenchQuery map(UnaryOperator<SqlQuery> f) {
        BenchQuery mapped = lookup == null ? of(f.apply(fixed)) : withLookup(lookup, restricted.andThen(f));
        return attribution == null ? mapped : mapped.withAttribution(attribution);
    }
}
