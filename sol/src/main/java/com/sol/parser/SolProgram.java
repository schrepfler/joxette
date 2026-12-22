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
    public record ParamDecl(String name, Object defaultValue) {

        /** The type an override must have: duration, integer, number, string or boolean. */
        public String type() {
            return switch (defaultValue) {
                case Duration d -> "duration";
                case Long l     -> "integer";
                case Double d   -> "number";
                case String s   -> "string";
                case Boolean b  -> "boolean";
                default         -> throw new IllegalStateException("not a parameter default: " + defaultValue);
            };
        }
    }

    /**
     * Returns the operations with every parameter reference replaced by its value: the
     * override when given, otherwise the default.
     *
     * @throws SolParamException for an unknown name or a value of another type
     */
    public List<SolOperation> bind(Map<String, ?> overrides) {
        Map<String, ParamDecl> declared = new LinkedHashMap<>();
        for (ParamDecl p : params) declared.put(p.name(), p);
        Map<String, Object> values = new LinkedHashMap<>();
        for (ParamDecl p : params) values.put(p.name(), p.defaultValue());
        for (var e : overrides.entrySet()) {
            String name = e.getKey();
            ParamDecl p = declared.get(name);
            if (p == null) throw new SolParamException(name, "unknown parameter " + name, params);
            Object v = coerce(p.defaultValue(), e.getValue());
            if (v == null) throw new SolParamException(name, "parameter " + name + " expects " + p.type(), params);
            values.put(name, v);
        }
        return ParamBinder.bind(operations, values);
    }

    /** The override as the declared default's type; null when it has another one. */
    private static Object coerce(Object declared, Object value) {
        return switch (declared) {
            case Duration d -> value instanceof Duration ? value
                    : value instanceof String s ? SolParser.parseDurationLiteral(s) : null;
            case Long l     -> value instanceof Integer || value instanceof Long ? ((Number) value).longValue() : null;
            case Double d   -> value instanceof Number n ? n.doubleValue() : null;
            case String s   -> value instanceof String ? value : null;
            case Boolean b  -> value instanceof Boolean ? value : null;
            default         -> null;
        };
    }
}
