package com.joxette.replay;

import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import com.jayway.jsonpath.Configuration;
import com.jayway.jsonpath.JsonPath;
import com.jayway.jsonpath.PathNotFoundException;
import com.jayway.jsonpath.spi.json.Jackson3JsonNodeJsonProvider;
import com.jayway.jsonpath.spi.mapper.Jackson3MappingProvider;
import com.joxette.index.ParsedValue;
import com.joxette.management.IdSource;
import com.joxette.recording.CassetteBatchWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import java.util.regex.Pattern;

/**
 * Extracts a scalar entity ID from a {@link KafkaMessage} using a configured
 * source/expression pair.
 *
 * <p>Three sources are supported:
 * <dl>
 *   <dt>{@code "key"}</dt>
 *   <dd>The raw message key string. {@code expression} is ignored.</dd>
 *   <dt>{@code "value"}</dt>
 *   <dd>The message value bytes parsed as JSON; {@code expression} is a
 *       JSONPath (e.g. {@code $.order_id}) applied to the parsed document.</dd>
 *   <dt>{@code "header"}</dt>
 *   <dd>The first header whose key equals {@code expression}, decoded as
 *       UTF-8.</dd>
 * </dl>
 *
 * <p>{@link #extract} returns {@link Optional#empty()} both when no id is
 * present (normal) and when extraction threw (a real error) — kept for
 * backward compatibility with callers that only care about the value.
 * {@link #extractDetailed} distinguishes the two via {@link Extraction#failed()}
 * so callers like {@link MessageRouter} can log/alert only on genuine failures.
 */
@Component
public class EntityIdExtractor {

    private static final Logger log = LoggerFactory.getLogger(EntityIdExtractor.class);

    /**
     * Cache of pre-compiled {@link JsonPath} instances, keyed on the raw
     * expression string (e.g. {@code $.order_id}).
     *
     * <p>Compiling a JsonPath expression is pure-syntax work that produces an
     * identical AST for the same string every time — it carries no
     * per-message or per-topic state.  The set of configured expressions is
     * small (typically &lt; 20) and fixed at startup, so the cache never
     * evicts in practice; {@code maximumSize} is a defensive safety cap.
     *
     * <p>{@code recordStats()} adds zero overhead on the hot path and allows
     * the stats to be exposed via Micrometer/Prometheus in the future.
     */
    private final LoadingCache<String, JsonPath> compiledPaths = Caffeine.newBuilder()
            .maximumSize(1_000)
            .recordStats()
            .build(JsonPath::compile);

    /**
     * Outcome of an extraction attempt.
     *
     * <p>{@code failed=true} means the extraction THREW (malformed JSON, JsonPath
     * evaluation error, etc.) — distinct from a normal "no id present" outcome
     * ({@code failed=false, value=Optional.empty()}), which happens whenever the
     * message simply doesn't carry this entity's id (missing key, path not
     * found, absent header). Callers that need to log/alert on genuine
     * extraction errors (see {@link MessageRouter#route}) should branch on
     * {@link #failed()}, not on {@link #value()} being empty.
     */
    public record Extraction(Optional<String> value, boolean failed, String failureReason) {
        static Extraction of(Optional<String> value) { return new Extraction(value, false, null); }
        static Extraction failure(String reason) { return new Extraction(Optional.empty(), true, reason); }
    }

    /**
     * Attempts to extract an entity ID from {@code message} using the given
     * {@code source} discriminant and {@code expression}.
     *
     * @param message    the Kafka message to inspect
     * @param source     where to evaluate the expression
     * @param expression JSONPath for {@code "value"} source; header name for
     *                   {@code "header"} source; ignored for {@code "key"} source
     * @return the extracted entity ID, or empty if no id is present OR extraction failed
     */
    public Optional<String> extract(KafkaMessage message,
                                     com.joxette.management.IdSource source,
                                     String expression) {
        return extractDetailed(message, source, expression).value();
    }

    /**
     * Like {@link #extract}, but distinguishes an extraction failure (an
     * exception thrown while parsing/evaluating) from a normal "no id present"
     * outcome via {@link Extraction#failed()}.
     */
    public Extraction extractDetailed(KafkaMessage message,
                                       com.joxette.management.IdSource source,
                                       String expression) {
        return extractDetailed(message, source, expression, true);
    }

    /** As {@link #extractDetailed(KafkaMessage, com.joxette.management.IdSource, String)}; {@code logFailures=false} keeps read paths quiet. */
    public Extraction extractDetailed(KafkaMessage message,
                                       com.joxette.management.IdSource source,
                                       String expression, boolean logFailures) {
        return switch (source) {
            case KEY    -> Extraction.of(extractFromKey(message.key()));
            case VALUE  -> extractFromJsonDetailed(message.value(), expression, message.topic(), logFailures);
            case HEADER -> extractFromHeaders(message, expression, logFailures);
        };
    }

    /**
     * Jayway over the shared Jackson 3 tree (spec 5.3): one parse per message, however many matchers run. Used only for
     * {@link #SIMPLE_PATH simple definite paths}.
     */
    private static final Configuration JACKSON_TREE = Configuration.builder()
            .jsonProvider(new Jackson3JsonNodeJsonProvider())
            .mappingProvider(new Jackson3MappingProvider())
            .build();

    /**
     * {@code $} followed only by {@code .name}, {@code ['name']}, {@code ["name"]} or {@code [n]} segments: no function
     * calls, filters, wildcards, slices, unions or deep scans. Those can embed sub-paths that Jayway parses lazily with
     * whichever provider evaluates first and caches inside the compiled path, so they always take the legacy path.
     */
    private static final Pattern SIMPLE_PATH = Pattern.compile(
            "\\$(?:\\.[^.\\[\\]()*?@$'\"\\s,\\\\:!=<>&|~]+|\\['[^'\\\\]*'\\]|\\[\"[^\"\\\\]*\"\\]|\\[-?\\d+\\])*");

    /**
     * Container nesting levels json-smart 2.6.1 accepts (verified: 400 nested objects or arrays parse, 401 are rejected
     * as a malicious payload). Jackson accepts more, so deeper shared trees skip the shortcut.
     */
    static final int JSON_SMART_MAX_NESTING_DEPTH = 400;

    /** See {@link #legacyParseCount()}. */
    private final java.util.concurrent.atomic.LongAdder legacyParses = new java.util.concurrent.atomic.LongAdder();

    /**
     * Compiled simple paths for the tree read, kept apart from {@link #compiledPaths} so a tree evaluation can never
     * leave provider-specific state in a path the legacy (json-smart) read uses. Empty for a non-simple expression.
     */
    private final LoadingCache<String, Optional<JsonPath>> treePaths = Caffeine.newBuilder()
            .maximumSize(1_000)
            .build(e -> SIMPLE_PATH.matcher(e).matches() ? Optional.of(JsonPath.compile(e)) : Optional.empty());

    /**
     * Like {@link #extractDetailed(KafkaMessage, IdSource, String, boolean)}, but a value source with a simple definite
     * path ({@link #SIMPLE_PATH}) reads {@code parsed}'s tree instead of parsing again. The result is exactly the legacy
     * one: only String, Boolean, Integer and Long results come from the tree (their text is the same under json-smart);
     * any other expression (functions, filters, wildcards, deep scans), a duplicate key, invalid JSON, a JSON {@code null}
     * document, one nested deeper than {@link #JSON_SMART_MAX_NESTING_DEPTH} levels, any other result type (null,
     * floats, big integers, objects, arrays) or an exception goes through the legacy path, which also keeps today's
     * failure logging.
     */
    public Extraction extractDetailed(KafkaMessage message, ParsedValue parsed, IdSource source, String expression,
                                      boolean logFailures) {
        if (source != IdSource.VALUE || parsed == null) {
            return extractDetailed(message, source, expression, logFailures);
        }
        byte[] value = message.value();
        if (value == null || value.length == 0 || expression == null) {
            return Extraction.of(Optional.empty());
        }
        Optional<JsonPath> treePath;
        try {
            treePath = treePaths.get(expression);
        } catch (RuntimeException e) {
            treePath = Optional.empty();
        }
        if (treePath.isEmpty()) {
            return extractDetailed(message, source, expression, logFailures);
        }
        JsonNode doc = parsed.tree();
        // A JSON null root and a document json-smart would reject as too deep both go to the legacy path, which
        // reports them exactly as today (failed=true).
        if (doc != null && !doc.isNull() && parsed.maxDepth() <= JSON_SMART_MAX_NESTING_DEPTH) {
            try {
                Object result = simpleScalar(treePath.get().read(doc, JACKSON_TREE));
                if (result instanceof String || result instanceof Boolean
                        || result instanceof Integer || result instanceof Long) {
                    return Extraction.of(Optional.of(result.toString()));
                }
            } catch (PathNotFoundException e) {
                return Extraction.of(Optional.empty());
            } catch (RuntimeException e) {
                // the legacy path below decides, and logs, exactly as before
            }
        }
        return extractDetailed(message, source, expression, logFailures);
    }

    /**
     * Jayway's Jackson 3 provider returns leaf {@link JsonNode}s for definite paths (functions such as {@code length()}
     * return plain Java values). Unwraps the node kinds whose text matches json-smart's; anything else, including
     * {@code null} nodes, is returned as-is so the caller falls back to the legacy path.
     */
    private static Object simpleScalar(Object result) {
        if (!(result instanceof JsonNode node)) return result;
        if (node.isString()) return node.stringValue();
        if (node.isBoolean()) return node.booleanValue();
        if (node.isInt()) return node.intValue();
        if (node.isLong()) return node.longValue();
        return node;
    }

    /**
     * Whether evaluating {@code expression} on a message costs one cheap lookup: a key or header matcher, or a value
     * matcher with a {@link #SIMPLE_PATH simple definite path}, which reads the shared tree. Anything else (deep scans,
     * filters, functions, wildcards) re-parses the value and walks it. The conflict check uses this to decide which later
     * matchers run on every message (spec 5.4).
     */
    public boolean isTreeEvaluable(IdSource source, String expression) {
        if (source != IdSource.VALUE) return true;
        if (expression == null) return true;
        try {
            return treePaths.get(expression).isPresent();
        } catch (RuntimeException e) {
            return false;
        }
    }

    /** Values parsed by the legacy (json-smart) path since startup; tests use it to prove a matcher was not evaluated. */
    public long legacyParseCount() {
        return legacyParses.sum();
    }

    private Optional<String> extractFromKey(String key) {
        return Optional.ofNullable(key).filter(k -> !k.isBlank());
    }

    private Extraction extractFromJsonDetailed(byte[] value, String expression, String topic, boolean logFailures) {
        if (value == null || value.length == 0 || expression == null) {
            return Extraction.of(Optional.empty());
        }
        try {
            // compiledPaths.get() returns the cached compiled JsonPath after the
            // first call, avoiding repeated expression parsing on the hot path.
            // Decode to String before passing to JsonPath: avoids the InputStreamReader +
            // json-smart character-by-character reader path, reducing CPU by ~15% per profile.
            JsonPath compiled = compiledPaths.get(expression);
            legacyParses.increment();
            Object result = compiled.read(new String(value, StandardCharsets.UTF_8));
            if (result == null) {
                return Extraction.of(Optional.empty());
            }
            return Extraction.of(Optional.of(result.toString()));
        } catch (PathNotFoundException e) {
            return Extraction.of(Optional.empty());
        } catch (Exception e) {
            if (logFailures) {
                log.warn("EntityIdExtractor: extraction failed for topic '{}', expression '{}': {}",
                        topic, expression, e.toString());
            }
            return Extraction.failure(e.toString());
        }
    }

    /**
     * The first header named {@code headerName}, as its stored text ({@link CassetteBatchWriter#decodeHeaderValue}:
     * UTF-8 if valid, else base64), so the id is what header fields, the timeline and the preview see. Until this
     * change a value that is not UTF-8 was decoded with {@code new String(bytes, UTF_8)}, i.e. replacement characters.
     * A first match with a null value (Kafka allows it) is a failed extraction, never an exception: it used to throw
     * from {@code new String(null)} and fail the whole batch. An empty or blank value is no id (not a failure).
     */
    private Extraction extractFromHeaders(KafkaMessage message, String headerName, boolean logFailures) {
        List<KafkaMessage.Header> headers = message.headers();
        if (headers == null || headerName == null) {
            return Extraction.of(Optional.empty());
        }
        for (KafkaMessage.Header h : headers) {
            if (!headerName.equals(h.key())) continue;
            if (h.value() == null) {
                String reason = "header '" + headerName + "' has a null value";
                if (logFailures) {
                    log.warn("EntityIdExtractor: extraction failed for topic '{}': {}", message.topic(), reason);
                }
                return Extraction.failure(reason);
            }
            // Blank text is no id (spec 7.9, as for keys): a null value is stored as "", so a message rebuilt from stored
            // rows (index preview, re-route jobs) must route like the original, which failed this matcher.
            return Extraction.of(Optional.of(CassetteBatchWriter.decodeHeaderValue(h.value())).filter(v -> !v.isBlank()));
        }
        return Extraction.of(Optional.empty());
    }
}
