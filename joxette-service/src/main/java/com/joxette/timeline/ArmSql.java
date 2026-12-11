package com.joxette.timeline;

/**
 * The statement under construction as {@link IndexArmPredicates} sees it: text and bound parameters appended together,
 * so their order always agrees. Every value goes through {@link #param}; {@link #text} takes only SQL the strategy owns.
 */
public interface ArmSql {

    /** Appends SQL text. */
    void text(String sql);

    /** Appends {@code placeholder} (e.g. {@code CAST(? AS VARCHAR)}, one {@code ?}) and binds {@code value} to it. */
    void param(String placeholder, Object value);
}
