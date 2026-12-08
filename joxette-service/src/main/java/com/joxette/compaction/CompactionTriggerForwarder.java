package com.joxette.compaction;

import com.joxette.api.error.UpstreamUnavailableException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;

/**
 * Forwards {@code POST /compaction/trigger} from a catalog-mode node without the
 * {@code compaction} role to {@code joxette.compaction.trigger-endpoint} (the Helm/operator
 * {@code <fullname>-compaction} Service), so a trigger that lands on any pod behind the main
 * Service (including the UI's Trigger button) still runs on the compaction tier.
 *
 * <ul>
 *   <li>The body is re-sent as JSON; the caller's {@code X-API-Key} and {@code Authorization}
 *       headers are passed through unchanged (no credentials of our own are added).</li>
 *   <li>{@value #FORWARDED_HEADER} marks the request; a node that would forward a request that
 *       already carries it answers 503 instead (loop guard, see {@code CompactionController}).</li>
 *   <li>The upstream status and body (202 run, 409/400/503 ProblemDetail) are relayed unchanged.</li>
 *   <li>Connection failures and timeouts become a 503 naming the endpoint.</li>
 * </ul>
 */
@Component
public class CompactionTriggerForwarder {

    private static final Logger log = LoggerFactory.getLogger(CompactionTriggerForwarder.class);

    public static final String FORWARDED_HEADER = "X-Joxette-Forwarded";
    static final List<String> PASS_THROUGH_HEADERS = List.of("X-API-Key", HttpHeaders.AUTHORIZATION, "traceparent");
    static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(2);
    /** The compaction node answers after inserting the run record (its own ask timeout is 10 s). */
    static final Duration READ_TIMEOUT = Duration.ofSeconds(15);

    private final RestClient client;

    @Autowired
    public CompactionTriggerForwarder() {
        this(RestClient.builder().requestFactory(requestFactory()));
    }

    /** Tests bind a {@code MockRestServiceServer} to {@code builder}. */
    CompactionTriggerForwarder(RestClient.Builder builder) {
        this.client = builder.build();
    }

    private static JdkClientHttpRequestFactory requestFactory() {
        JdkClientHttpRequestFactory f = new JdkClientHttpRequestFactory(
                HttpClient.newBuilder().connectTimeout(CONNECT_TIMEOUT).build());
        f.setReadTimeout(READ_TIMEOUT);
        return f;
    }

    /** The URL a trigger is forwarded to: controllers live under {@code /v1}. */
    public static String triggerUrl(String endpoint) {
        String base = endpoint.strip();
        while (base.endsWith("/")) base = base.substring(0, base.length() - 1);
        return base + "/v1/compaction/trigger";
    }

    ResponseEntity<String> forward(String endpoint, CompactionController.TriggerRequest body, HttpHeaders incoming) {
        String url = triggerUrl(endpoint);
        try {
            RestClient.RequestBodySpec req = client.post().uri(url)
                    .contentType(MediaType.APPLICATION_JSON)
                    .accept(MediaType.APPLICATION_JSON, MediaType.APPLICATION_PROBLEM_JSON)
                    .header(FORWARDED_HEADER, "1")
                    .headers(h -> PASS_THROUGH_HEADERS.forEach(name -> {
                        List<String> values = incoming.get(name);
                        if (values != null && !values.isEmpty()) h.put(name, values);
                    }));
            if (body != null) req = req.body(body);
            ResponseEntity<String> relayed = req.exchange((request, response) -> {
                byte[] bytes = response.getBody().readAllBytes();
                ResponseEntity.BodyBuilder out = ResponseEntity.status(response.getStatusCode());
                MediaType type = response.getHeaders().getContentType();
                if (type != null) out.contentType(type);
                return out.body(bytes.length == 0 ? null : new String(bytes, StandardCharsets.UTF_8));
            });
            log.info("Forwarded POST /compaction/trigger to {} -> {}", url, relayed.getStatusCode().value());
            return relayed;
        } catch (ResourceAccessException e) {
            throw new UpstreamUnavailableException("Compaction trigger could not be forwarded to " + url
                    + " (the compaction tier): " + e.getMostSpecificCause().getMessage(), e);
        } catch (RestClientException e) {
            throw new UpstreamUnavailableException("Compaction trigger forwarding to " + url + " failed: "
                    + e.getMessage(), e);
        }
    }
}
