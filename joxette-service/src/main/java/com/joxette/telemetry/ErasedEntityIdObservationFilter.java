package com.joxette.telemetry;

import io.micrometer.common.KeyValue;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationFilter;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.server.observation.ServerRequestObservationContext;
import org.springframework.web.util.UriUtils;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Keeps the erased entity id of a GDPR delete ({@code DELETE /v1/cassettes/entities/{type}/{id}}) out of the server
 * request observation: every low- and high-cardinality key value holding the request path (Spring's default convention:
 * {@code http.url}; the OpenTelemetry one: {@code url.path}; and any {@code url.full}-style value containing it) gets
 * the path with the id segment replaced by {@code {entityId}}. Route templates ({@code uri}, {@code http.route}) never
 * hold the id and are left as they are. Filters run before the handlers' {@code onStop}, so neither spans nor meters
 * see the id.
 *
 * <p>Only the delete is redacted: replay GETs, stats and replay-to-topic still carry entity ids in their URLs
 * (docs/security.md).
 */
public class ErasedEntityIdObservationFilter implements ObservationFilter {

    static final String REDACTED_SEGMENT = "{entityId}";

    /** {@code …/cassettes/entities/<type>/<id>} with nothing after the id but an optional slash. */
    private static final Pattern GDPR_DELETE_PATH = Pattern.compile("^(.*/cassettes/entities/[^/]+/)[^/]+/?$");

    @Override
    public Observation.Context map(Observation.Context context) {
        if (!(context instanceof ServerRequestObservationContext serverContext)) return context;
        HttpServletRequest request = serverContext.getCarrier();
        if (request == null || !"DELETE".equalsIgnoreCase(request.getMethod())) return context;
        String rawPath = request.getRequestURI();
        if (rawPath == null) return context;
        Matcher m = GDPR_DELETE_PATH.matcher(rawPath);
        if (!m.matches()) return context;
        String redacted = m.group(1) + REDACTED_SEGMENT;
        String decodedPath = UriUtils.decode(rawPath, StandardCharsets.UTF_8);

        List<KeyValue> low = redact(context.getLowCardinalityKeyValues(), rawPath, decodedPath, redacted);
        List<KeyValue> high = redact(context.getHighCardinalityKeyValues(), rawPath, decodedPath, redacted);
        low.forEach(context::addLowCardinalityKeyValue);
        high.forEach(context::addHighCardinalityKeyValue);
        return context;
    }

    private static List<KeyValue> redact(Iterable<KeyValue> keyValues, String rawPath, String decodedPath, String redacted) {
        List<KeyValue> changed = new ArrayList<>();
        for (KeyValue kv : keyValues) {
            String value = kv.getValue();
            String replaced = value.replace(rawPath, redacted).replace(decodedPath, redacted);
            if (!replaced.equals(value)) changed.add(KeyValue.of(kv.getKey(), replaced));
        }
        return changed;
    }
}
