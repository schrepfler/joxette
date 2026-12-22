package com.sol.parser;

import java.util.List;

/** A parameter override that doesn't match the declared parameters of a SOL text. */
public final class SolParamException extends RuntimeException {

    private final String name;
    private final transient List<SolProgram.ParamDecl> declared;

    /** @param declared the parameters the SOL text declares, in order; empty when it has none */
    public SolParamException(String name, String message, List<SolProgram.ParamDecl> declared) {
        super(message);
        this.name = name;
        this.declared = List.copyOf(declared);
    }

    /** The offending parameter name. */
    public String name() { return name; }

    /** The parameters the SOL text declares, in order. */
    public List<SolProgram.ParamDecl> declared() { return declared; }
}
