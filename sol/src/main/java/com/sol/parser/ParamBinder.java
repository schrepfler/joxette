package com.sol.parser;

import com.sol.engine.SolOperation;
import com.sol.engine.SolOperation.*;
import com.sol.expr.Expr;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Replaces {@link Expr.ParamRef}s with literal values throughout a list of operations. */
final class ParamBinder {

    private ParamBinder() {}

    static List<SolOperation> bind(List<SolOperation> ops, Map<String, Object> values) {
        return ops.stream().map(op -> bind(op, values)).toList();
    }

    private static SolOperation bind(SolOperation op, Map<String, Object> v) {
        return switch (op) {
            case MatchOp m      -> new MatchOp(m.pattern(), expr(m.condition(), v));
            case MatchSplitOp m -> new MatchSplitOp(m.pattern(), expr(m.condition(), v));
            case FilterOp f     -> new FilterOp(expr(f.condition(), v));
            case SetOp s        -> new SetOp(s.target(), expr(s.expression(), v));
            case ReplaceOp r    -> new ReplaceOp(r.tagName(), r.replacements(), exprs(r.dimAssignments(), v));
            case CombineOp c    -> new CombineOp(exprs(c.aggregations(), v));
            case CollapseOp c   -> c;
        };
    }

    private static Map<String, Expr> exprs(Map<String, Expr> in, Map<String, Object> v) {
        Map<String, Expr> out = new LinkedHashMap<>();
        in.forEach((k, e) -> out.put(k, expr(e, v)));
        return Collections.unmodifiableMap(out);
    }

    private static Expr expr(Expr e, Map<String, Object> v) {
        return switch (e) {
            case null                 -> null;
            case Expr.ParamRef p      -> v.containsKey(p.name()) ? new Expr.Literal(v.get(p.name())) : p;
            case Expr.Literal l       -> l;
            case Expr.DimRef d        -> d;
            case Expr.TagRef t        -> t;
            case Expr.BinaryOp b      -> new Expr.BinaryOp(b.op(), expr(b.left(), v), expr(b.right(), v));
            case Expr.UnaryOp u       -> new Expr.UnaryOp(u.op(), expr(u.operand(), v));
            case Expr.FunctionCall f  -> new Expr.FunctionCall(f.name(),
                    f.args().stream().map(a -> expr(a, v)).toList());
            case Expr.ArraySlice s    -> new Expr.ArraySlice(expr(s.base(), v), s.from(), s.to());
            case Expr.InExpr i        -> new Expr.InExpr(expr(i.value(), v), expr(i.array(), v));
            case Expr.ListExpr l      -> new Expr.ListExpr(l.items().stream().map(i -> expr(i, v)).toList());
            case Expr.BetweenExpr b   -> new Expr.BetweenExpr(expr(b.value(), v), expr(b.lo(), v), expr(b.hi(), v));
            case Expr.IfExpr i        -> new Expr.IfExpr(expr(i.condition(), v), expr(i.thenExpr(), v),
                    expr(i.elseExpr(), v));
        };
    }
}
