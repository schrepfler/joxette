package com.sol.parser;

/** A parameter override that doesn't match the declared parameters of a SOL text. */
public final class SolParamException extends RuntimeException {

    private final String name;

    public SolParamException(String name, String message) {
        super(message);
        this.name = name;
    }

    /** The offending parameter name. */
    public String name() { return name; }
}
