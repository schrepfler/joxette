package com.sol.parser;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Simple token stream that splits SOL source text into tokens.
 *
 * <p>Tokens are:
 * <ul>
 *   <li>Quoted strings {@code 'value'} (kept verbatim, including spaces and {@code //}; {@code ''} inside one
 *       is a quote, see {@link #unquote})</li>
 *   <li>Multi-char operators: {@code >>}, {@code <=}, {@code >=}, {@code !=}</li>
 *   <li>Decimal numbers {@code 1.5}, {@code 5.5s}</li>
 *   <li>Single-char operators / punctuation: {@code ( ) [ ] { } , . ^ * + ? / = < > - | :}</li>
 *   <li>Identifiers / keywords / numbers (anything else non-whitespace)</li>
 * </ul>
 *
 * <p>A quote that is never closed is a {@link SolParseException} at that quote.
 *
 * <p>Comments ({@code //} to end of line) are skipped. Every token keeps its character
 * offsets in the source, so the parser can report source ranges.
 */
final class TokenStream {

    private static final Pattern TOKEN_PATTERN = Pattern.compile(
            "('[^']*+(?:''[^']*+)*+')" // 1 quoted string, '' inside is a quote (possessive: no recursion on long text)
            + "|(//[^\\n]*)"            // 2 comment (skipped)
            + "|(>>|<=|>=|!="           // 3 multi-char operators
            + "|\\d+\\.\\d+[A-Za-z]*"   //   decimal number, optionally with a duration suffix
            + "|[()\\[\\]{},\\.^*+?/=<>\\-|:]"        // single-char punctuation
            + "|[^\\s()\\[\\]{},\\.^*+?/=<>\\-|:']+)" // word token
            + "|(')"                   // 4 a quote no string starts at: it is never closed
    );

    private record Token(String text, int start, int end) {}

    private final List<Token> tokens;
    private int pos;

    TokenStream(String source) {
        tokens = tokenize(source);
        pos = 0;
    }

    private static List<Token> tokenize(String source) {
        List<Token> result = new ArrayList<>();
        Matcher m = TOKEN_PATTERN.matcher(source);
        while (m.find()) {
            if (m.group(2) != null) continue; // comment
            if (m.group(4) != null) throw new SolParseException("unclosed quote", m.start());
            result.add(new Token(m.group(), m.start(), m.end()));
        }
        return result;
    }

    /** The text of a quoted token (outer quotes removed, {@code ''} read as {@code '}); any other token as it is. */
    static String unquote(String token) {
        if (!token.startsWith("'")) return token;
        return token.substring(1, token.length() - 1).replace("''", "'");
    }

    boolean hasMore() { return pos < tokens.size(); }

    String peek() { return hasMore() ? tokens.get(pos).text() : ""; }

    String peekAhead(int offset) {
        int i = pos + offset;
        return i < tokens.size() ? tokens.get(i).text() : "";
    }

    /** Source offset where the next token starts (source length at the end). */
    int peekStart() {
        return hasMore() ? tokens.get(pos).start() : (tokens.isEmpty() ? 0 : tokens.getLast().end());
    }

    /** Source offset just after the last consumed token. */
    int lastEnd() { return pos == 0 ? 0 : tokens.get(pos - 1).end(); }

    /** Returns the lowercased first word of the current position (for keyword dispatch). */
    String peekKeyword() { return peek().toLowerCase(); }

    String next() {
        if (!hasMore()) throw new SolParseException("Unexpected end of input");
        return tokens.get(pos++).text();
    }

    void consume(String expected) {
        if (!hasMore()) throw new SolParseException("Unexpected end of input");
        String tok = peek();
        if (!tok.equals(expected))
            throw new SolParseException("Expected '" + expected + "' but got '" + tok + "'", peekStart());
        pos++;
    }

    boolean tryConsume(String expected) {
        if (peek().equals(expected)) { pos++; return true; }
        return false;
    }

    /** Consumes tokens concatenating them until the given delimiter token is next. */
    String nextUntil(String delimiter) {
        StringBuilder sb = new StringBuilder();
        while (hasMore() && !peek().equals(delimiter)) {
            if (!sb.isEmpty()) sb.append(' ');
            sb.append(next());
        }
        return sb.toString();
    }
}
