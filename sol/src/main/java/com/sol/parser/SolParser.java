package com.sol.parser;

import com.sol.engine.SolOperation;
import com.sol.engine.SolOperation.*;
import com.sol.expr.Expr;

import com.sol.model.Event;

import java.time.Duration;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Hand-written recursive-descent parser for SOL queries.
 *
 * <p>A query is a newline-separated sequence of operations:
 * <pre>
 *   match A(event1) >> * >> B(event2)
 *   if duration(A, B) < 5min
 *   filter MATCHED
 *   set result_dim = duration(A, B)
 * </pre>
 *
 * <p>Throws {@link SolParseException} on any syntax error.
 */
public final class SolParser {

    private final TokenStream ts;

    private SolParser(String query) {
        this.ts = new TokenStream(query);
    }

    /** Parses a SOL text and binds its parameters to their defaults. */
    public static List<SolOperation> parse(String query) {
        return parseProgram(query).bind(Map.of());
    }

    /** Parses a SOL text into its parameter declarations and (unbound) operations. */
    public static SolProgram parseProgram(String query) {
        SolParser p = new SolParser(query);
        List<SolOperation> ops;
        try {
            ops = p.parseOperations();
        } catch (SolParseException e) {
            if (e.position() >= 0) throw e;
            SolParseException positioned = new SolParseException(e.getMessage(), p.ts.peekStart());
            positioned.initCause(e.getCause());
            throw positioned;
        } catch (NumberFormatException | ArithmeticException e) {
            // backstop: numbers are validated where they are read, this keeps a missed one a 400
            SolParseException positioned = new SolParseException("invalid number: " + e.getMessage(), p.ts.lastEnd());
            positioned.initCause(e);
            throw positioned;
        }
        return new SolProgram(List.copyOf(p.params), ops);
    }

    private final List<SolProgram.ParamDecl> params = new ArrayList<>();

    private boolean isDeclared(String name) {
        return params.stream().anyMatch(p -> p.name().equals(name));
    }

    // -----------------------------------------------------------------------
    // Top-level operation parsing
    // -----------------------------------------------------------------------

    private List<SolOperation> parseOperations() {
        List<SolOperation> ops = new ArrayList<>();
        while (ts.hasMore()) {
            String kw = ts.peekKeyword();
            if (kw.equals("param")) {
                if (!ops.isEmpty())
                    throw new SolParseException("param must come before the first operation");
                parseParam();
                continue;
            }
            SolOperation op = switch (kw) {
                case "match"  -> parseMatchOrMatchSplit();
                case "filter" -> parseFilter();
                case "set"    -> parseSet();
                case "replace" -> parseReplace();
                case "combine" -> parseCombine();
                case "collapse" -> parseCollapse();
                default -> throw new SolParseException("Unknown operation keyword: " + kw);
            };
            ops.add(op);
        }
        return ops;
    }

    /** {@code param <name> = [-]<literal>}. */
    private void parseParam() {
        ts.consume("param");
        String name = ts.next();
        if (!name.matches("[A-Za-z_][A-Za-z0-9_]*"))
            throw new SolParseException("invalid parameter name '" + name + "'");
        if (isDeclared(name)) throw new SolParseException("duplicate parameter " + name);
        ts.consume("=");
        boolean negative = ts.tryConsume("-");
        Expr e = parseAtom();
        Object v = e instanceof Expr.Literal(var lit) ? lit : null;
        if (negative) {
            v = switch (v) {
                case Long l     -> -l;
                case Double d   -> -d;
                case Duration d -> d.negated();
                case null, default -> null;
            };
        }
        if (v == null) throw new SolParseException("param " + name + " needs a literal default");
        params.add(new SolProgram.ParamDecl(name, v));
    }

    // -----------------------------------------------------------------------
    // MATCH / MATCH SPLIT
    // -----------------------------------------------------------------------

    private SolOperation parseMatchOrMatchSplit() {
        ts.consume("match");
        boolean split = ts.tryConsume("split");
        List<PatternElement> pattern = parsePattern();
        Expr condition = null;
        if (ts.tryConsume("if")) {
            condition = parseExpr();
        }
        return split ? new MatchSplitOp(pattern, condition) : new MatchOp(pattern, condition);
    }

    private List<PatternElement> parsePattern() {
        List<PatternElement> elements = new ArrayList<>();

        // start anchor
        int start = ts.peekStart();
        if (ts.tryConsume("start")) {
            elements.add(new PatternElement(null, List.of(), List.of(), Quantifier.ONE, Anchor.START)
                    .withRange(new SourceRange(start, ts.lastEnd())));
            if (!ts.tryConsume(">>")) return elements;
        }

        while (ts.hasMore() && !ts.peekKeyword().equals("if")
                && !isOperationKeyword(ts.peekKeyword())) {

            int from = ts.peekStart();
            if (ts.peek().equals("end")) {
                ts.consume("end");
                elements.add(new PatternElement(null, List.of(), List.of(), Quantifier.ONE, Anchor.END)
                        .withRange(new SourceRange(from, ts.lastEnd())));
                break;
            }

            PatternElement elem;
            if (ts.peek().equals("*")) {
                ts.consume("*");
                elem = new PatternElement(null, List.of(), List.of(), Quantifier.ZERO_MORE, null);
            } else {
                elem = parsePatternElement();
            }
            elements.add(elem.withRange(new SourceRange(from, ts.lastEnd())));

            if (!ts.tryConsume(">>")) break;
        }

        return elements;
    }

    private PatternElement parsePatternElement() {
        // Optional tag name followed by (event1 | event2)
        // Forms: EventName, Tag(event), Tag(event1 | event2), Tag(^event); an event name may be quoted
        String tagName = null;
        List<String> names = new ArrayList<>();
        List<String> excluded = new ArrayList<>();

        // peek: if next token looks like identifier and THEN '(' — it's a tag
        String tok = ts.peek();
        if (ts.peekAhead(1).equals("(")) {
            tagName = ts.next();
            ts.consume("(");
            parseEventList(names, excluded);
            ts.consume(")");
        } else if (tok.equals("(")) {
            ts.consume("(");
            parseEventList(names, excluded);
            ts.consume(")");
        } else {
            // bare event name
            names.add(TokenStream.unquote(ts.next()));
        }

        Quantifier q = parseQuantifier();
        return new PatternElement(tagName, List.copyOf(names), List.copyOf(excluded), q, null);
    }

    private void parseEventList(List<String> names, List<String> excluded) {
        if (ts.peek().equals(")")) return; // Tag() — a named wildcard
        do {
            boolean negate = ts.tryConsume("^");
            String name = TokenStream.unquote(ts.next());
            if (negate) excluded.add(name); else names.add(name);
        } while (ts.tryConsume("|") || ts.tryConsume(","));
    }

    private Quantifier parseQuantifier() {
        if (ts.tryConsume("+")) return Quantifier.ONE_MORE;
        if (ts.tryConsume("*")) return Quantifier.ZERO_MORE;
        if (ts.tryConsume("?")) return Quantifier.ZERO_ONE;
        if (ts.peek().equals("{")) {
            ts.consume("{");
            Integer lo = optionalInt("}", ",", false, "quantifier bound");
            Quantifier q;
            if (ts.tryConsume(",")) {
                Integer hi = optionalInt("}", null, false, "quantifier bound");
                q = new Quantifier(lo == null ? 0 : lo, hi == null ? -1 : hi);
            } else {
                if (lo == null) throw new SolParseException("expected a quantifier bound", ts.peekStart());
                q = new Quantifier(lo, lo);
            }
            ts.consume("}");
            return q;
        }
        return Quantifier.ONE;
    }

    /**
     * Reads an optional integer (an optional {@code -} token when {@code signed}, then digits), or
     * returns null when the next token is one of the two terminators.
     *
     * @throws SolParseException at the offending token when it is not a valid {@code int}
     */
    private Integer optionalInt(String end, String sep, boolean signed, String what) {
        String tok = ts.peek();
        if (tok.equals(end) || (sep != null && tok.equals(sep))) return null;
        int start = ts.peekStart();
        boolean negative = signed && ts.tryConsume("-");
        String digits = ts.peek();
        if (!digits.matches("\\d+")) {
            throw new SolParseException("expected an integer " + what + " but got '" + (ts.hasMore() ? digits : "end of input") + "'",
                    negative ? ts.peekStart() : start);
        }
        try {
            int v = Integer.parseInt(negative ? "-" + digits : digits);
            ts.next();
            return v;
        } catch (NumberFormatException e) {
            throw new SolParseException(what + " out of range: " + (negative ? "-" : "") + digits, start);
        }
    }

    // -----------------------------------------------------------------------
    // FILTER
    // -----------------------------------------------------------------------

    private SolOperation parseFilter() {
        ts.consume("filter");
        Expr condition = parseExpr();
        return new FilterOp(condition);
    }

    // -----------------------------------------------------------------------
    // SET
    // -----------------------------------------------------------------------

    private SolOperation parseSet() {
        ts.consume("set");
        // target = expression (target ends at '=')
        String target = parseTarget();
        ts.consume("=");
        Expr expr = parseExpr();
        return new SetOp(target, expr);
    }

    /**
     * Reads a set target up to {@code =} in canonical form without spaces ({@code dim},
     * {@code Tag.dim}, {@code Tag[n:m].dim}) and rejects writes to read-only event dims and below a dim.
     */
    private String parseTarget() {
        StringBuilder read = new StringBuilder();
        boolean dot = false, dim = false; // the token just read is the target's dot, the dim after it
        while (ts.hasMore() && !ts.peek().equals("=")) {
            if (dim && atPathStep()) throw new SolParseException("cannot set a nested field", ts.peekStart());
            dim = dot;
            dot = ts.peek().equals(".");
            read.append(ts.next());
        }
        String target = read.toString().replace(" ", "");
        int lastDot = target.lastIndexOf('.');
        if (lastDot >= 0) {
            String name = target.substring(lastDot + 1);
            if (Event.READ_ONLY_DIMS.contains(name))
                throw new SolParseException("cannot set read-only dimension '" + name + "'");
        }
        return target;
    }

    /** {@code ( X )} after the word {@code after} or {@code before} → the derived tag name, e.g. {@code after(X)}. */
    private String derivedTagName(String word) {
        if (!word.equals("after") && !word.equals("before")
                || !ts.peek().equals("(") || !ts.peekAhead(2).equals(")")) return word;
        ts.consume("(");
        String inner = ts.next();
        ts.consume(")");
        return word + "(" + inner + ")";
    }

    // -----------------------------------------------------------------------
    // REPLACE
    // -----------------------------------------------------------------------

    private SolOperation parseReplace() {
        ts.consume("replace");
        String tagName = derivedTagName(ts.next());
        ts.consume("with");

        List<ReplacementElement> replacements = new ArrayList<>();
        if (ts.tryConsume("null")) {
            // empty = remove
        } else {
            replacements = parseReplacementPattern(tagName);
        }

        Map<String, Expr> dims = new LinkedHashMap<>();
        if (ts.tryConsume("dims")) {
            do {
                String dimTarget = parseTarget();
                ts.consume("=");
                Expr expr = parseExpr();
                dims.put(dimTarget, expr);
            } while (ts.tryConsume(","));
        }

        return new ReplaceOp(tagName, List.copyOf(replacements), Map.copyOf(dims));
    }

    private List<ReplacementElement> parseReplacementPattern(String defaultTagName) {
        List<ReplacementElement> elements = new ArrayList<>();
        do {
            String tok = ts.peek();
            if (ts.peekAhead(1).equals("(")) {
                String name = ts.next();
                ts.consume("(");
                String inner = ts.next();
                if (inner.startsWith("@")) { // the raw token: '@x' in quotes is an event name
                    elements.add(copyTag(name, inner.substring(1)));
                    ts.consume(")");
                } else {
                    ts.consume(")");
                    elements.add(new ReplacementElement.NewEvent(name, TokenStream.unquote(inner)));
                }
            } else if (tok.equals("(")) {
                ts.consume("(");
                String inner = ts.next();
                ts.consume(")");
                elements.add(new ReplacementElement.NewEvent(null, TokenStream.unquote(inner)));
            } else {
                // bare tag reference = copy
                String name = ts.next();
                elements.add(copyTag(name, name));
            }
        } while (ts.tryConsume(">>"));
        return elements;
    }

    /** The copy of a tag, or of the part of it that an index or slice right after its name picks. */
    private ReplacementElement copyTag(String newTagName, String sourceTagName) {
        if (!ts.peek().equals("[")) return new ReplacementElement.CopyTag(newTagName, sourceTagName);
        Bracket b = parseBracket();
        return new ReplacementElement.CopyTag(newTagName, sourceTagName, b.from(), b.to());
    }

    // -----------------------------------------------------------------------
    // COMBINE
    // -----------------------------------------------------------------------

    private SolOperation parseCombine() {
        ts.consume("combine");
        Map<String, Expr> aggs = new LinkedHashMap<>();
        // optional: dim = expr, dim = expr, ...  (on same or next line, separated by comma)
        while (ts.hasMore() && !isOperationKeyword(ts.peekKeyword()) && !atCollapse()) {
            String dimName = ts.nextUntil("=").trim();
            if (dimName.isEmpty()) break;
            ts.consume("=");
            Expr expr = parseExpr();
            aggs.put(dimName, expr);
            ts.tryConsume(",");
        }
        return new CombineOp(Map.copyOf(aggs));
    }

    /**
     * True at a {@code collapse} statement inside {@code combine}'s aggregations, where {@code collapse =} is still
     * a dimension. {@code collapse} is no {@link #OPERATION_KEYWORDS operation keyword}: those end patterns, and
     * an event may be named {@code collapse}.
     */
    private boolean atCollapse() {
        return ts.peekKeyword().equals("collapse") && !ts.peekAhead(1).equals("=");
    }

    // -----------------------------------------------------------------------
    // COLLAPSE
    // -----------------------------------------------------------------------

    /** {@code collapse <name | 'name'>}. */
    private SolOperation parseCollapse() {
        ts.consume("collapse");
        String tok = ts.peek();
        boolean quoted = tok.startsWith("'");
        if (!quoted && (!tok.matches("[A-Za-z_][A-Za-z0-9_]*") || isOperationKeyword(ts.peekKeyword())))
            throw new SolParseException("expected an event name but got '"
                    + (ts.hasMore() ? tok : "end of input") + "'", ts.peekStart());
        return new CollapseOp(TokenStream.unquote(ts.next()));
    }

    // -----------------------------------------------------------------------
    // Expression parsing (precedence climbing)
    // -----------------------------------------------------------------------

    private Expr parseExpr() { return parseOr(); }

    private Expr parseOr() {
        Expr left = parseAnd();
        while (ts.tryConsume("or")) left = new Expr.BinaryOp("or", left, parseAnd());
        return left;
    }

    private Expr parseAnd() {
        Expr left = parseNot();
        while (ts.tryConsume("and")) left = new Expr.BinaryOp("and", left, parseNot());
        return left;
    }

    private Expr parseNot() {
        if (ts.tryConsume("not")) return new Expr.UnaryOp("not", parseNot());
        return parseComparison();
    }

    private Expr parseComparison() {
        Expr left = parseAddSub();
        for (String op : new String[]{"<=", ">=", "<", ">", "!=", "="}) {
            if (ts.tryConsume(op)) return new Expr.BinaryOp(op, left, parseAddSub());
        }
        if (ts.tryConsume("between")) {
            Expr lo = parseAddSub(); ts.consume("and"); Expr hi = parseAddSub();
            return new Expr.BetweenExpr(left, lo, hi);
        }
        if (ts.tryConsume("in")) return new Expr.InExpr(left, ts.peek().equals("(") ? parseList() : parseAtom());
        if (ts.tryConsume("like")) return new Expr.BinaryOp("like", left, parseAtom());
        if (ts.tryConsume("similar")) { ts.consume("to"); return new Expr.BinaryOp("similar to", left, parseAtom()); }
        return left;
    }

    /** {@code (item, …)} after {@code in}. */
    private Expr parseList() {
        ts.consume("(");
        List<Expr> items = new ArrayList<>();
        do { items.add(parseExpr()); } while (ts.tryConsume(","));
        ts.consume(")");
        return new Expr.ListExpr(List.copyOf(items));
    }

    private Expr parseAddSub() {
        Expr left = parseMulDiv();
        while (true) {
            if (ts.tryConsume("+")) left = new Expr.BinaryOp("+", left, parseMulDiv());
            else if (ts.tryConsume("-")) left = new Expr.BinaryOp("-", left, parseMulDiv());
            else break;
        }
        return left;
    }

    private Expr parseMulDiv() {
        Expr left = parsePow();
        while (true) {
            if (ts.tryConsume("*")) left = new Expr.BinaryOp("*", left, parsePow());
            else if (ts.tryConsume("/")) left = new Expr.BinaryOp("/", left, parsePow());
            else break;
        }
        return left;
    }

    private Expr parsePow() {
        Expr left = parseUnaryMinus();
        if (ts.tryConsume("^")) return new Expr.BinaryOp("^", left, parsePow());
        return left;
    }

    private Expr parseUnaryMinus() {
        if (ts.tryConsume("-")) return new Expr.UnaryOp("-", parseAtom());
        return parseAtom();
    }

    private Expr parseAtom() {
        String tok = ts.peek();

        // Parenthesised expression
        if (tok.equals("(")) {
            ts.consume("("); Expr e = parseExpr(); ts.consume(")"); return e;
        }

        // String literal
        if (tok.startsWith("'")) {
            return new Expr.Literal(TokenStream.unquote(ts.next()));
        }

        // Numeric literal — may be a combined duration token like "1h", "5min", "10s"
        if (tok.matches("-?\\d+(\\.\\d+)?[A-Za-z]*")) {
            // Try: combined token first (e.g. "1h", "30min", "5.5s")
            java.util.regex.Matcher dm = java.util.regex.Pattern
                    .compile("(-?\\d+(?:\\.\\d+)?)([A-Za-z]+)")
                    .matcher(tok);
            if (dm.matches()) {
                Duration dur = parseDurationSuffix(dm.group(1), dm.group(2));
                if (dur != null) { ts.next(); return new Expr.Literal(dur); }
            }
            // Pure number — then peek for a separate suffix token
            if (tok.matches("-?\\d+(\\.\\d+)?")) {
                String n = ts.next();
                String sfx = ts.peek();
                Duration dur = parseDurationSuffix(n, sfx);
                if (dur != null) { ts.next(); return new Expr.Literal(dur); }
                if (n.contains(".")) return new Expr.Literal(Double.parseDouble(n));
                try {
                    return new Expr.Literal(Long.parseLong(n));
                } catch (NumberFormatException e) {
                    throw new SolParseException("integer out of range: " + n, ts.lastEnd() - n.length());
                }
            }
        }

        // Boolean
        if (tok.equalsIgnoreCase("true"))  { ts.next(); return new Expr.Literal(Boolean.TRUE); }
        if (tok.equalsIgnoreCase("false")) { ts.next(); return new Expr.Literal(Boolean.FALSE); }
        if (tok.equalsIgnoreCase("null"))  { ts.next(); return new Expr.Literal(null); }

        // Parameter reference
        if (tok.startsWith("$")) {
            String name = ts.next().substring(1);
            if (!isDeclared(name)) throw new SolParseException("unknown parameter $" + name);
            return new Expr.ParamRef(name);
        }

        // MATCHED shorthand
        if (tok.equals("MATCHED")) { ts.next(); return new Expr.TagRef("MATCHED"); }

        // Function call or tag/dim reference
        if (tok.matches("[A-Za-z_][A-Za-z0-9_]*")) {
            String name = derivedTagName(ts.next());
            if (ts.peek().equals("(")) {
                // function call
                ts.consume("(");
                List<Expr> args = new ArrayList<>();
                if (!ts.peek().equals(")")) {
                    do { args.add(parseExpr()); } while (ts.tryConsume(","));
                }
                ts.consume(")");
                return new Expr.FunctionCall(name, List.copyOf(args));
            }

            // Tag[n].dim or Tag.dim or Tag[n:m].dim
            Integer sliceFrom = null, sliceTo = null, index = null;
            boolean hasSlice = false;
            if (ts.peek().equals("[")) {
                Bracket b = parseBracket();
                hasSlice  = true;
                sliceFrom = b.from();
                sliceTo   = b.to();
                index     = b.index();
            }

            if (ts.peek().equals(".")) {
                ts.consume(".");
                String dim = ts.next();
                return new Expr.DimRef(name, index, dim, parsePath());
            }

            if (hasSlice) {
                // array slice on tag
                return new Expr.ArraySlice(new Expr.TagRef(name), sliceFrom, sliceTo);
            }

            return new Expr.TagRef(name);
        }

        throw new SolParseException("Unexpected token in expression: '" + tok + "'");
    }

    /**
     * A tag's {@code [n]} or {@code [from:to]}: the bounds of the slice (null = open) and, when it picks one
     * position, that {@code index}.
     */
    private record Bracket(Integer from, Integer to, Integer index) {}

    private Bracket parseBracket() {
        ts.consume("[");
        Integer first = optionalInt("]", ":", true, "index");
        Bracket bracket;
        if (ts.tryConsume(":")) {
            Integer to = optionalInt("]", null, true, "index");
            Integer index = first != null && to != null && to == first + 1 ? first : null; // Tag[n:n+1].dim
            bracket = new Bracket(first, to, index);
        } else {
            if (first == null) throw new SolParseException("expected an index", ts.peekStart());
            bracket = new Bracket(first, first == -1 ? null : first + 1, first); // Tag[-1] runs to the end
        }
        ts.consume("]");
        return bracket;
    }

    private boolean atPathStep() {
        return ts.peek().equals(".") || ts.peek().equals("[");
    }

    /** What follows a dimension: {@code .key} and {@code [position]} steps, empty when neither follows. */
    private List<Object> parsePath() {
        List<Object> path = new ArrayList<>();
        while (atPathStep()) {
            if (ts.tryConsume(".")) {
                String key = ts.peek();
                // a word token, as a dimension name is, and no parameter: `$c` would read a key of that name
                if (!key.matches("(?!\\$)[^\\s()\\[\\]{},.^*+?/=<>\\-|:'!]+"))
                    throw new SolParseException("expected a field name but got '"
                            + (ts.hasMore() ? key : "end of input") + "'", ts.peekStart());
                path.add(ts.next());
            } else {
                ts.consume("[");
                Integer position = optionalInt("]", null, true, "index");
                if (position == null) throw new SolParseException("expected an index", ts.peekStart());
                path.add(position);
                ts.consume("]");
            }
        }
        return path;
    }

    // -----------------------------------------------------------------------
    // Duration suffix parsing
    // -----------------------------------------------------------------------

    /** Parses {@code "500ms"}, {@code "2min"}, … ; null when it isn't a SOL duration literal. */
    static Duration parseDurationLiteral(String s) {
        Matcher m = Pattern.compile("(-?\\d+(?:\\.\\d+)?)\\s*([A-Za-z]+)").matcher(s.trim());
        return m.matches() ? parseDurationSuffix(m.group(1), m.group(2)) : null;
    }

    private static Duration parseDurationSuffix(String number, String suffix) {
        double v = Double.parseDouble(number);
        return switch (suffix) {
            case "ms"  -> Duration.ofMillis((long) v);
            case "s"   -> Duration.ofMillis((long)(v * 1_000));
            case "min" -> Duration.ofMillis((long)(v * 60_000));
            case "h"   -> Duration.ofMillis((long)(v * 3_600_000));
            case "d"   -> Duration.ofMillis((long)(v * 86_400_000));
            case "w"   -> Duration.ofMillis((long)(v * 604_800_000));
            default    -> null;
        };
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    private static final Set<String> OPERATION_KEYWORDS =
            Set.of("match", "filter", "set", "replace", "combine", "param");

    private static boolean isOperationKeyword(String kw) {
        return OPERATION_KEYWORDS.contains(kw);
    }
}
