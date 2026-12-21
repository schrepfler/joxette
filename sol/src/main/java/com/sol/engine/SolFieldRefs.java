package com.sol.engine;

import com.sol.engine.SolOperation.CombineOp;
import com.sol.engine.SolOperation.FilterOp;
import com.sol.engine.SolOperation.MatchOp;
import com.sol.engine.SolOperation.MatchSplitOp;
import com.sol.engine.SolOperation.ReplaceOp;
import com.sol.engine.SolOperation.SetOp;
import com.sol.expr.Expr;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/** Lists the event dimensions a SOL program references, so a caller can load only those. */
public final class SolFieldRefs {

    private SolFieldRefs() {}

    /**
     * @param dims        dimension names referenced or assigned through a tag or SEQ path
     * @param wholeEvents true when some reference names a whole event (no dimension), so any
     *                    field may be read
     */
    public record Refs(Set<String> dims, boolean wholeEvents) {}

    public static Refs of(List<SolOperation> ops) {
        Set<String> dims = new LinkedHashSet<>();
        boolean[] whole = {false};
        for (SolOperation op : ops) {
            switch (op) {
                case MatchOp m -> walk(m.condition(), dims, whole);
                case MatchSplitOp m -> walk(m.condition(), dims, whole);
                case FilterOp f -> walk(f.condition(), dims, whole);
                case SetOp s -> {
                    targetDim(s.target(), dims);
                    walk(s.expression(), dims, whole);
                }
                case ReplaceOp r -> r.dimAssignments().forEach((target, e) -> {
                    targetDim(target, dims);
                    walk(e, dims, whole);
                });
                case CombineOp c -> c.aggregations().values().forEach(e -> walk(e, dims, whole));
            }
        }
        return new Refs(Set.copyOf(dims), whole[0]);
    }

    private static void targetDim(String target, Set<String> dims) {
        int dot = target.lastIndexOf('.');
        if (dot >= 0 && dot < target.length() - 1) dims.add(target.substring(dot + 1));
    }

    private static void walk(Expr e, Set<String> dims, boolean[] whole) {
        if (e == null) return;
        switch (e) {
            case Expr.Literal l -> { }
            case Expr.TagRef t -> { }
            case Expr.ParamRef p -> { }
            case Expr.DimRef d -> {
                if (d.dimName() == null) whole[0] = true;
                else dims.add(d.dimName());
            }
            case Expr.BinaryOp b -> {
                walk(b.left(), dims, whole);
                walk(b.right(), dims, whole);
            }
            case Expr.UnaryOp u -> walk(u.operand(), dims, whole);
            case Expr.FunctionCall f -> f.args().forEach(a -> walk(a, dims, whole));
            case Expr.ArraySlice a -> {
                // The parser never builds a DimRef without a dim: a bare Tag[n] / Tag[n:m] is a
                // slice of events, which can be read whole.
                whole[0] = true;
                walk(a.base(), dims, whole);
            }
            case Expr.InExpr i -> {
                walk(i.value(), dims, whole);
                walk(i.array(), dims, whole);
            }
            case Expr.BetweenExpr b -> {
                walk(b.value(), dims, whole);
                walk(b.lo(), dims, whole);
                walk(b.hi(), dims, whole);
            }
            case Expr.IfExpr i -> {
                walk(i.condition(), dims, whole);
                walk(i.thenExpr(), dims, whole);
                walk(i.elseExpr(), dims, whole);
            }
        }
    }
}
