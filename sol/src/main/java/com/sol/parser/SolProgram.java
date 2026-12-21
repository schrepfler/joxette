package com.sol.parser;

import com.sol.engine.SolOperation;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * A parsed SOL text: its declared parameters and its operations, whose expressions may
 * still hold {@code $name} references ({@link com.sol.expr.Expr.ParamRef}).
 */
public record SolProgram(List<ParamDecl> params, List<SolOperation> operations) {

    /**
     * One {@code param <name> = <literal>} line; {@code defaultValue} is a Duration, Long,
     * Double, String or Boolean.
     */
    public record ParamDecl(String name, Object defaultValue) {}

    /**
     * Returns the operations with every parameter reference replaced by its value: the
     * override when given, otherwise the default.
     *
     * @throws SolParamException for an unknown name or a value of another type
     */
    public List<SolOperation> bind(Map<String, ?> overrides) {
        Map<String, Object> values = new LinkedHashMap<>();
        for (ParamDecl p : params) values.put(p.name(), p.defaultValue());
        for (var e : overrides.entrySet()) {
            Object declared = values.get(e.getKey());
            if (declared == null && !values.containsKey(e.getKey()))
                throw new SolParamException(e.getKey(), "unknown parameter " + e.getKey());
            values.put(e.getKey(), coerce(e.getKey(), declared, e.getValue()));
        }
        return ParamBinder.bind(operations, values);
    }

    private static Object coerce(String name, Object declared, Object value) {
        Object v = switch (declared) {
            case Duration d -> value instanceof Duration ? value
                    : value instanceof String s ? SolParser.parseDurationLiteral(s) : null;
            case Long l     -> value instanceof Integer || value instanceof Long ? ((Number) value).longValue() : null;
            case Double d   -> value instanceof Number n ? n.doubleValue() : null;
            case String s   -> value instanceof String ? value : null;
            case Boolean b  -> value instanceof Boolean ? value : null;
            default         -> null;
        };
        if (v == null)
            throw new SolParamException(name, "parameter " + name + " expects " + typeName(declared));
        return v;
    }

    private static String typeName(Object declared) {
        return switch (declared) {
            case Duration d -> "duration";
            case Long l     -> "integer";
            case Double d   -> "number";
            case String s   -> "string";
            case Boolean b  -> "boolean";
            default         -> "a literal";
        };
    }
}
