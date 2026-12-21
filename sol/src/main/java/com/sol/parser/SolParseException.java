package com.sol.parser;

public final class SolParseException extends RuntimeException {

    private final int position;

    /** A parse error without a known source position ({@link #position()} is {@code -1}). */
    public SolParseException(String message) { this(message, -1); }

    public SolParseException(String message, int position) {
        super(message);
        this.position = position;
    }

    /** Character offset in the source the error was detected at, or {@code -1} when unknown. */
    public int position() { return position; }
}
