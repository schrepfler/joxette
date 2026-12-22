package com.sol.expr;

import com.sol.model.Event;
import com.sol.model.Tag;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Evaluates a SOL {@link Expr} against an {@link EvalContext}.
 *
 * <p>Follows the "show must go on" principle: uncomputable sub-expressions
 * produce {@code null} and are recorded as unexpected nulls in the context
 * rather than throwing.
 */
public final class ExpressionEvaluator {

    private ExpressionEvaluator() {}

    // Sealed switch — exhaustive by compiler.
    public static Object eval(Expr expr, EvalContext ctx) {
        return switch (expr) {
            case Expr.Literal(var v)                         -> v;
            case Expr.TagRef(var name)                       -> evalTagRef(name, ctx);
            case Expr.DimRef d                               -> evalDimRef(d, ctx);
            case Expr.BinaryOp(var op, var l, var r)         -> evalBinary(op, l, r, ctx);
            case Expr.UnaryOp(var op, var operand)           -> evalUnary(op, operand, ctx);
            case Expr.FunctionCall(var name, var args)       -> evalFunction(name, args, ctx);
            case Expr.ArraySlice(var base, var from, var to) -> evalSlice(base, from, to, ctx);
            case Expr.InExpr(var val, var arr)               -> evalIn(val, arr, ctx);
            case Expr.ListExpr(var items)                    -> evalList(items, ctx);
            case Expr.BetweenExpr(var val, var lo, var hi)  -> evalBetween(val, lo, hi, ctx);
            case Expr.IfExpr(var cond, var t, var e)         -> evalIf(cond, t, e, ctx);
            case Expr.ParamRef(var name)                     ->
                    ctx.recordNull("$" + name, "unbound parameter $" + name);
        };
    }

    public static boolean evalBoolean(Expr expr, EvalContext ctx) {
        return switch (eval(expr, ctx)) {
            case Boolean b -> b;
            case null      -> false;
            case Object v  -> ctx.recordNull("boolean coercion",
                                    "expected Boolean, got " + v.getClass().getSimpleName()) != null;
        };
    }

    // -----------------------------------------------------------------------
    // Tag / dim resolution
    // -----------------------------------------------------------------------

    private static Object evalTagRef(String name, EvalContext ctx) {
        if ("MATCHED".equals(name)) {
            Tag m = ctx.tag("MATCHED");
            return m != null && !m.isEmpty();
        }
        Tag t = ctx.tag(name);
        return t != null ? t : ctx.recordNull("tag ref '" + name + "'", "tag not defined");
    }

    private static Object evalDimRef(Expr.DimRef ref, EvalContext ctx) {
        String tagName = ref.tagName(), dimName = ref.dimName();
        Integer idx = ref.index();
        if ("SEQ".equals(tagName) && idx == null) {
            if (dimName == null) return ctx.sequence().events();
            Object seqDim = ctx.sequence().dim(dimName);
            return seqDim != null ? readPath(seqDim, ref, ctx) : broadcast(ctx.sequence().events(), ref);
        }

        Tag tag = ctx.tag(tagName);
        if (tag == null)
            return ctx.recordNull("dim ref " + tagName + "." + dimName,
                                  "tag '" + tagName + "' not defined");

        if (idx != null) {
            int abs = tag.resolveIndex(idx);
            if (abs < 0)
                return ctx.recordNull("dim ref " + tagName + "[" + idx + "]." + dimName,
                                      "index out of range");
            Event ev = ctx.sequence().get(abs);
            return dimName == null ? ev : readPath(ev.dim(dimName), ref, ctx);
        }

        List<Event> events = tag.events(ctx.sequence());
        return dimName == null ? events : broadcast(events, ref);
    }

    /**
     * Reads {@code ref}'s path below a dimension's value. A key an object lacks is null, like a missing dimension;
     * a position out of range and a step into anything but an object or list are null and recorded.
     *
     * @param ctx where misses are recorded; null = nowhere
     */
    private static Object readPath(Object value, Expr.DimRef ref, EvalContext ctx) {
        for (Object step : ref.path()) {
            if (step instanceof String key && value instanceof Map<?, ?> object) {
                value = object.get(key);
            } else if (step instanceof Integer i && value instanceof List<?> list) {
                int at = i < 0 ? list.size() + i : i;
                if (at < 0 || at >= list.size()) return miss(ref, "index out of range", ctx);
                value = list.get(at);
            } else {
                return miss(ref, step instanceof String key ? "no object to read '" + key + "' from"
                                                            : "no list to read [" + step + "] from", ctx);
            }
        }
        return value;
    }

    private static Object miss(Expr.DimRef ref, String reason, EvalContext ctx) {
        if (ctx == null) return null;
        StringBuilder where = new StringBuilder("dim ref ").append(ref.tagName());
        if (ref.index() != null) where.append('[').append(ref.index()).append(']');
        where.append('.').append(ref.dimName());
        for (Object step : ref.path()) {
            if (step instanceof String key) where.append('.').append(key);
            else where.append('[').append(step).append(']');
        }
        return ctx.recordNull(where.toString(), reason);
    }

    /**
     * Returns a lazy view of a dimension (and the path below it) across all events in the list.
     * No copying — the view reads the event on each access,
     * so callers like {@code fnAny}/{@code fnAll}/{@code evalIn} can short-circuit
     * without materialising the full array.
     *
     * <p>A miss in one event is a null element and isn't recorded: {@code set} can store the view, which is then
     * read again and again after the evaluation has ended.
     */
    private static List<Object> broadcast(List<Event> events, Expr.DimRef ref) {
        return new AbstractList<>() {
            @Override public Object get(int index) {
                return readPath(events.get(index).dim(ref.dimName()), ref, null);
            }
            @Override public int size() { return events.size(); }
        };
    }

    // -----------------------------------------------------------------------
    // Binary operators
    // -----------------------------------------------------------------------

    private static Object evalBinary(String op, Expr left, Expr right, EvalContext ctx) {
        return switch (op) {
            case "and" -> {
                Boolean l = asBoolean(eval(left, ctx));
                if (Boolean.FALSE.equals(l)) yield false;
                Boolean r = asBoolean(eval(right, ctx));
                yield l != null && r != null ? l && r : null;
            }
            case "or" -> {
                Boolean l = asBoolean(eval(left, ctx));
                if (Boolean.TRUE.equals(l)) yield true;
                Boolean r = asBoolean(eval(right, ctx));
                yield l != null && r != null ? l || r : null;
            }
            case "=" -> {
                Object l = eval(left, ctx), r = eval(right, ctx);
                yield l == null || r == null ? null : valuesEqual(l, r);
            }
            case "!=" -> {
                Object l = eval(left, ctx), r = eval(right, ctx);
                yield l == null || r == null ? null : !valuesEqual(l, r);
            }
            case "<", ">", "<=", ">=" -> compare(op, eval(left, ctx), eval(right, ctx), ctx);
            case "+", "-", "*", "/", "^" -> arithmetic(op, eval(left, ctx), eval(right, ctx), ctx);
            case "like"       -> evalLike(eval(left, ctx), eval(right, ctx), ctx);
            case "similar to" -> evalSimilar(eval(left, ctx), eval(right, ctx), ctx);
            default -> ctx.recordNull("binary op '" + op + "'", "unknown operator");
        };
    }

    /**
     * Applies a binary scalar function, broadcasting over list operands (a tag's per-event
     * values): list ∘ scalar, scalar ∘ list and list ∘ list of equal length. A null element
     * gives a null element; lists of different lengths give a recorded null.
     */
    private static Object elementwise(String where, Object l, Object r, EvalContext ctx,
                                      java.util.function.BinaryOperator<Object> scalar) {
        boolean ll = l instanceof List<?>, rl = r instanceof List<?>;
        if (!ll && !rl) return l == null || r == null ? null : scalar.apply(l, r);
        List<?> left = ll ? (List<?>) l : null, right = rl ? (List<?>) r : null;
        if (ll && rl && left.size() != right.size()) return ctx.recordNull(where, "length mismatch");
        int n = ll ? left.size() : right.size();
        List<Object> out = new java.util.ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            Object a = ll ? left.get(i) : l, b = rl ? right.get(i) : r;
            out.add(a == null || b == null ? null : scalar.apply(a, b));
        }
        return out;
    }

    private static Object typeError(String where, String op, Object l, Object r, EvalContext ctx) {
        return ctx.recordNull(where, "type error: cannot apply '" + op + "' to "
                + l.getClass().getSimpleName() + " and " + r.getClass().getSimpleName());
    }

    private static Object compare(String op, Object l, Object r, EvalContext ctx) {
        return elementwise("compare '" + op + "'", l, r, ctx, (a, b) -> compareScalar(op, a, b, ctx));
    }

    private static Object compareScalar(String op, Object l, Object r, EvalContext ctx) {
        Integer cmp = compareValues(l, r);
        if (cmp == null)
            return ctx.recordNull("compare '" + op + "'",
                                  "non-comparable types: " + l.getClass().getSimpleName());
        return switch (op) {
            case "<"  -> cmp < 0;
            case ">"  -> cmp > 0;
            case "<=" -> cmp <= 0;
            case ">=" -> cmp >= 0;
            default   -> null;
        };
    }

    /**
     * Equality of {@code =}, {@code !=} and {@code in}: two finite numbers are equal when their exact values are,
     * whatever their Java types; everything else (NaN and infinities included) is {@link Objects#equals}.
     */
    static boolean valuesEqual(Object l, Object r) {
        if (l instanceof Number ln && r instanceof Number rn) {
            if (isLongRange(ln) && isLongRange(rn)) return ln.longValue() == rn.longValue();
            BigDecimal a = exact(ln), b = exact(rn);
            if (a != null && b != null) return a.compareTo(b) == 0;
        }
        return Objects.equals(l, r);
    }

    private static boolean isLongRange(Number n) {
        return n instanceof Long || n instanceof Integer || n instanceof Short || n instanceof Byte;
    }

    /** The exact value of a finite number; null for NaN, infinities and number types SOL doesn't know. */
    private static BigDecimal exact(Number n) {
        return switch (n) {
            case BigDecimal b -> b;
            case BigInteger b -> new BigDecimal(b);
            case Double d     -> Double.isFinite(d) ? new BigDecimal(d) : null;
            case Float f      -> Float.isFinite(f) ? new BigDecimal(f) : null;
            default           -> isLongRange(n) ? BigDecimal.valueOf(n.longValue()) : null;
        };
    }

    /** Orders two values of one kind (numbers compare by value); null when they can't be ordered. */
    private static Integer compareValues(Object l, Object r) {
        if (l instanceof Number ln && r instanceof Number rn)
            return Double.compare(ln.doubleValue(), rn.doubleValue());
        if (l instanceof Comparable<?> lc && l.getClass() == r.getClass()) {
            @SuppressWarnings("unchecked")
            int cmp = ((Comparable<Object>) lc).compareTo(r);
            return cmp;
        }
        return null;
    }

    private static Object arithmetic(String op, Object l, Object r, EvalContext ctx) {
        return elementwise("arithmetic '" + op + "'", l, r, ctx, (a, b) -> arithmeticScalar(op, a, b, ctx));
    }

    private static Object arithmeticScalar(String op, Object l, Object r, EvalContext ctx) {
        String where = "arithmetic '" + op + "'";
        if (l instanceof Instant li) {
            if (op.equals("-") && r instanceof Instant ri) return Duration.between(ri, li);
            if (op.equals("+") && r instanceof Duration d)  return li.plus(d);
            if (op.equals("-") && r instanceof Duration d)  return li.minus(d);
            return typeError(where, op, l, r, ctx);
        }
        if (l instanceof Duration ld && r instanceof Duration rd) {
            return switch (op) {
                case "+" -> ld.plus(rd);
                case "-" -> ld.minus(rd);
                case "/" -> rd.isZero() ? ctx.recordNull("division", "division by zero")
                                        : (double) ld.toNanos() / rd.toNanos();
                default  -> typeError(where, op, l, r, ctx);
            };
        }
        if (l instanceof Duration ld && r instanceof Number rn) {
            double n = rn.doubleValue();
            return switch (op) {
                case "*" -> Duration.ofNanos(Math.round(ld.toNanos() * n));
                case "/" -> n == 0 ? ctx.recordNull("division", "division by zero")
                                   : Duration.ofNanos(Math.round(ld.toNanos() / n));
                default  -> typeError(where, op, l, r, ctx);
            };
        }
        if (l instanceof Number ln && r instanceof Duration rd) {
            return op.equals("*") ? Duration.ofNanos(Math.round(rd.toNanos() * ln.doubleValue()))
                                  : typeError(where, op, l, r, ctx);
        }
        if (!(l instanceof Number ln) || !(r instanceof Number rn)) return typeError(where, op, l, r, ctx);
        double a = ln.doubleValue(), b = rn.doubleValue();
        return switch (op) {
            case "+" -> a + b;
            case "-" -> a - b;
            case "*" -> a * b;
            case "/" -> b == 0 ? ctx.recordNull("division", "division by zero") : a / b;
            case "^" -> Math.pow(a, b);
            default  -> ctx.recordNull(where, "unknown operator");
        };
    }

    /** Element-wise {@code least}/{@code greatest} of two operands of one kind. */
    private static Object fnLeastGreatest(String fn, List<Object> args, EvalContext ctx) {
        if (args.size() != 2) return ctx.recordNull(fn + "()", "expected 2 arguments");
        return elementwise(fn + "()", args.get(0), args.get(1), ctx, (a, b) -> {
            Integer cmp = compareValues(a, b);
            boolean sameKind = (a instanceof Number && b instanceof Number) || a.getClass() == b.getClass();
            if (cmp == null || !sameKind)
                return ctx.recordNull(fn + "()", "type error: " + fn + " needs operands of one kind, got "
                        + a.getClass().getSimpleName() + " and " + b.getClass().getSimpleName());
            return fn.equals("least") ? (cmp <= 0 ? a : b) : (cmp >= 0 ? a : b);
        });
    }

    private static Object evalLike(Object val, Object pat, EvalContext ctx) {
        return switch (val) {
            case String s when pat instanceof String p ->
                    s.matches("^" + p.replace("%", ".*").replace("_", ".") + "$");
            default -> ctx.recordNull("like", "non-string operands");
        };
    }

    private static Object evalSimilar(Object val, Object pat, EvalContext ctx) {
        return switch (val) {
            case String s when pat instanceof String p -> Pattern.compile(p).matcher(s).find();
            default -> ctx.recordNull("similar to", "non-string operands");
        };
    }

    // -----------------------------------------------------------------------
    // Unary
    // -----------------------------------------------------------------------

    private static Object evalUnary(String op, Expr operand, EvalContext ctx) {
        Object v = eval(operand, ctx);
        return switch (op) {
            case "not" -> switch (v) {
                case null      -> null;
                case Boolean b -> !b;
                default        -> ctx.recordNull("not", "non-boolean operand");
            };
            case "-" -> switch (v) {
                case null       -> null;
                case Number n   -> -n.doubleValue();
                case Duration d -> d.negated();
                default         -> ctx.recordNull("negate", "non-numeric operand");
            };
            default -> ctx.recordNull("unary '" + op + "'", "unknown operator");
        };
    }

    // -----------------------------------------------------------------------
    // Functions
    // -----------------------------------------------------------------------

    private static Object evalFunction(String name, List<Expr> args, EvalContext ctx) {
        // Short-circuit functions: evaluate only the arguments they actually need.
        return switch (name.toLowerCase()) {
            case "if" -> {
                if (args.size() != 3) yield ctx.recordNull("if()", "expected 3 arguments");
                yield Boolean.TRUE.equals(asBoolean(eval(args.get(0), ctx)))
                        ? eval(args.get(1), ctx)
                        : eval(args.get(2), ctx);
            }
            case "coalesce" -> {
                for (Expr arg : args) {
                    Object v = eval(arg, ctx);
                    if (v != null) yield v;
                }
                yield null;
            }
            // All other functions: eager evaluation is fine, materialise once.
            default -> {
                List<Object> evaled = args.stream().map(a -> eval(a, ctx)).toList();
                yield switch (name.toLowerCase()) {
                    case "duration" -> fnDuration(evaled, ctx);
                    case "length"   -> fnLength(evaled, ctx);
                    case "sum"      -> fnSum(evaled, ctx);
                    case "min"      -> fnMin(evaled, ctx);
                    case "max"      -> fnMax(evaled, ctx);
                    case "least"    -> fnLeastGreatest("least", evaled, ctx);
                    case "greatest" -> fnLeastGreatest("greatest", evaled, ctx);
                    case "avg"      -> fnAvg(evaled, ctx);
                    case "any"      -> fnAny(evaled, ctx);
                    case "all"      -> fnAll(evaled, ctx);
                    case "unique"   -> fnUnique(evaled, ctx);
                    case "position" -> fnPosition(evaled, ctx);
                    case "concat"   -> fnConcat(evaled);
                    case "lower"    -> fnStr(evaled, ctx, String::toLowerCase);
                    case "upper"    -> fnStr(evaled, ctx, String::toUpperCase);
                    case "strlen"   -> fnStr(evaled, ctx, s -> (Object)(long) s.length());
                    case "now"      -> Instant.now();
                    case "abs"      -> fnAbs(evaled, ctx);
                    case "is_nan"   -> fnSpecial(evaled, ExpressionEvaluator::isNan);
                    case "is_inf"   -> fnSpecial(evaled, ExpressionEvaluator::isInf);
                    case "round"    -> fnMath(evaled, ctx, Math::rint);
                    case "floor"    -> fnMath(evaled, ctx, Math::floor);
                    case "ceiling"  -> fnMath(evaled, ctx, Math::ceil);
                    case "log"      -> fnMath(evaled, ctx, Math::log10);
                    default         -> ctx.recordNull("function '" + name + "'", "unknown function");
                };
            }
        };
    }

    private static Object fnDuration(List<Object> args, EvalContext ctx) {
        if (args.size() != 2) return ctx.recordNull("duration()", "expected 2 arguments");
        Instant t1 = toInstant(args.getFirst(), ctx);
        Instant t2 = toInstant(args.getLast(), ctx);
        return t1 == null || t2 == null ? null : Duration.between(t1, t2);
    }

    private static Object fnLength(List<Object> args, EvalContext ctx) {
        if (args.isEmpty()) return null;
        return switch (args.getFirst()) {
            case List<?> l -> (long) l.size();
            case Tag t     -> (long) t.length();
            case null      -> ctx.recordNull("length()", "null argument");
            default        -> ctx.recordNull("length()", "expected array or tag");
        };
    }

    private static Object fnSum(List<Object> args, EvalContext ctx) {
        List<?> arr = toList(args, ctx, "sum()");
        return arr == null ? null : arr.stream().filter(Objects::nonNull).mapToDouble(ExpressionEvaluator::toDouble).sum();
    }

    private static Object fnMin(List<Object> args, EvalContext ctx) {
        List<?> arr = toList(args, ctx, "min()");
        return arr == null ? null : arr.stream().filter(Objects::nonNull).mapToDouble(ExpressionEvaluator::toDouble).min().orElse(Double.NaN);
    }

    private static Object fnMax(List<Object> args, EvalContext ctx) {
        List<?> arr = toList(args, ctx, "max()");
        return arr == null ? null : arr.stream().filter(Objects::nonNull).mapToDouble(ExpressionEvaluator::toDouble).max().orElse(Double.NaN);
    }

    private static Object fnAvg(List<Object> args, EvalContext ctx) {
        List<?> arr = toList(args, ctx, "avg()");
        return arr == null ? null : arr.stream().mapToDouble(v -> v == null ? 0.0 : toDouble(v)).average().orElse(Double.NaN);
    }

    private static Object fnAny(List<Object> args, EvalContext ctx) {
        List<?> arr = toList(args, ctx, "any()");
        return arr == null ? null : arr.stream().anyMatch(Objects::nonNull);
    }

    private static Object fnAll(List<Object> args, EvalContext ctx) {
        List<?> arr = toList(args, ctx, "all()");
        return arr == null ? null : arr.stream().allMatch(Objects::nonNull);
    }

    private static Object fnUnique(List<Object> args, EvalContext ctx) {
        List<?> arr = toList(args, ctx, "unique()");
        return arr == null ? null : arr.stream().distinct().toList();
    }

    private static Object fnPosition(List<Object> args, EvalContext ctx) {
        if (args.isEmpty()) return null;
        return switch (args.getFirst()) {
            case Tag t -> (long) t.from();
            default    -> ctx.recordNull("position()", "expected a tag argument");
        };
    }

    private static Object fnConcat(List<Object> args) {
        StringBuilder sb = new StringBuilder();
        for (Object a : args) sb.append(a == null ? "" : a.toString());
        return sb.toString();
    }

    private static Object fnStr(List<Object> args, EvalContext ctx,
                                 java.util.function.Function<String, Object> fn) {
        if (args.isEmpty()) return null;
        return switch (args.getFirst()) {
            case String s -> fn.apply(s);
            default       -> ctx.recordNull("string fn", "non-string argument");
        };
    }

    private static Object fnAbs(List<Object> args, EvalContext ctx) {
        if (args.isEmpty()) return null;
        return switch (args.getFirst()) {
            case List<?> l -> l.stream().map(e -> e == null ? null : Math.abs(toDouble(e))).toList();
            case Object v  -> Math.abs(toDouble(v));
        };
    }

    /**
     * {@code is_nan(v)} / {@code is_inf(v)}: true for a NaN / infinite number, or a string spelling one in any case
     * ({@code nan}, {@code -NaN}, {@code inf}, {@code +Infinity}). Null stays null; an array is tested element-wise.
     */
    private static Object fnSpecial(List<Object> args, java.util.function.Predicate<Object> test) {
        if (args.isEmpty()) return null;
        return switch (args.getFirst()) {
            case null      -> null;
            case List<?> l -> l.stream().map(e -> e == null ? null : (Object) test.test(e)).toList();
            case Object v  -> test.test(v);
        };
    }

    private static boolean isNan(Object v) {
        return switch (v) {
            case Double d -> d.isNaN();
            case Float f  -> f.isNaN();
            case String s -> "nan".equals(unsigned(s));
            default       -> false;
        };
    }

    private static boolean isInf(Object v) {
        return switch (v) {
            case Double d -> d.isInfinite();
            case Float f  -> f.isInfinite();
            case String s -> { String u = unsigned(s); yield "inf".equals(u) || "infinity".equals(u); }
            default       -> false;
        };
    }

    private static String unsigned(String s) {
        String t = s.strip().toLowerCase(java.util.Locale.ROOT);
        return t.startsWith("+") || t.startsWith("-") ? t.substring(1) : t;
    }

    private static Object fnMath(List<Object> args, EvalContext ctx,
                                  java.util.function.DoubleUnaryOperator fn) {
        if (args.isEmpty()) return null;
        return fn.applyAsDouble(toDouble(args.getFirst()));
    }

    // -----------------------------------------------------------------------
    // Array slice
    // -----------------------------------------------------------------------

    private static Object evalSlice(Expr base, Integer from, Integer to, EvalContext ctx) {
        Object v = eval(base, ctx);
        List<Object> list = switch (v) {
            case null      -> null;
            case List<?> l -> {
                @SuppressWarnings("unchecked") var cast = (List<Object>) l;
                yield cast;
            }
            case Tag t -> {
                @SuppressWarnings("unchecked") var cast = (List<Object>) (List<?>) t.events(ctx.sequence());
                yield cast;
            }
            default -> {
                ctx.recordNull("slice", "expected array, got " + v.getClass().getSimpleName());
                yield null;
            }
        };
        if (list == null) return null;
        int size = list.size();
        int f = from == null ? 0    : (from < 0 ? Math.max(0, size + from) : Math.min(from, size));
        int t = to   == null ? size : (to   < 0 ? Math.max(0, size + to)   : Math.min(to,   size));
        return list.subList(f, Math.max(f, t));
    }

    // -----------------------------------------------------------------------
    // IN / BETWEEN / IF
    // -----------------------------------------------------------------------

    private static Object evalIn(Expr valueExpr, Expr arrayExpr, EvalContext ctx) {
        Object val = eval(valueExpr, ctx);
        Object arr = eval(arrayExpr, ctx);
        if (val == null || arr == null) return null;
        return switch (arr) {
            case List<?> l -> l.stream().anyMatch(item -> valuesEqual(val, item));
            default        -> ctx.recordNull("in", "right-hand side is not an array");
        };
    }

    /**
     * The values of a bracketed list. A single item keeps the meaning brackets had before lists: an array stands for
     * itself and null stays null.
     */
    private static Object evalList(List<Expr> items, EvalContext ctx) {
        List<Object> values = new ArrayList<>(items.size());
        for (Expr item : items) values.add(eval(item, ctx));
        if (values.size() == 1 && (values.getFirst() == null || values.getFirst() instanceof List<?>))
            return values.getFirst();
        return values;
    }

    private static Object evalBetween(Expr valueExpr, Expr loExpr, Expr hiExpr, EvalContext ctx) {
        Object val = eval(valueExpr, ctx), lo = eval(loExpr, ctx), hi = eval(hiExpr, ctx);
        if (val == null || lo == null || hi == null) return null;
        // Broadcast over a tag's values: (v >= lo) and (v <= hi) per element.
        Object geLo = compare(">=", val, lo, ctx), leHi = compare("<=", val, hi, ctx);
        return elementwise("between", geLo, leHi, ctx, (a, b) ->
                a instanceof Boolean x && b instanceof Boolean y ? (Object) (x && y) : null);
    }

    private static Object evalIf(Expr cond, Expr thenExpr, Expr elseExpr, EvalContext ctx) {
        return Boolean.TRUE.equals(asBoolean(eval(cond, ctx)))
                ? eval(thenExpr, ctx) : eval(elseExpr, ctx);
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    private static Boolean asBoolean(Object v) {
        return switch (v) {
            case Boolean b -> b;
            case null      -> null;
            default        -> null;
        };
    }

    /** Converts a runtime value to double for numeric arithmetic. */
    private static double toDouble(Object v) {
        return switch (v) {
            case Number n   -> n.doubleValue();
            case Duration d -> (double) d.toMillis();
            case null       -> 0.0;
            default         -> 0.0;
        };
    }

    private static Instant toInstant(Object v, EvalContext ctx) {
        return switch (v) {
            case Instant i               -> i;
            case Event e                 -> e.ts();
            case Tag t when !t.isEmpty() -> ctx.sequence().get(t.from()).ts();
            case null                    -> null;
            default                      -> null;
        };
    }

    private static List<?> toList(List<Object> args, EvalContext ctx, String fn) {
        if (args.isEmpty()) { ctx.recordNull(fn, "no argument"); return null; }
        return switch (args.getFirst()) {
            case List<?> l -> l;
            case null      -> { ctx.recordNull(fn, "null argument"); yield null; }
            default        -> { ctx.recordNull(fn, "expected array"); yield null; }
        };
    }
}
