package com.joxette.bench.data;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Exports a topic's general cassette from a running Joxette as NDJSON (dataset R's seed), through the replay API so
 * the service's locked catalog is never opened. The window is fetched in slices (the service ends a long NDJSON
 * response early, mid-line); a slice whose body is cut or fails is split in half and fetched again. Lines are kept
 * verbatim, deduplicated on (partition, offset). The output must live under {@code target/bench-data/}: it holds
 * real message values and is never committed.
 */
public final class SeedExporter {

    static final Duration SLICE = Duration.ofHours(1);
    static final Duration MIN_SLICE = Duration.ofSeconds(30);
    private static final ObjectMapper JSON = JsonMapper.builder().build();

    private SeedExporter() {}

    public static Path export(URI joxetteBase, String topic, Instant from, Instant to, Path out) {
        Path normalized = out.toAbsolutePath().normalize();
        if (!normalized.toString().contains("/target/bench-data/")) {
            throw new IllegalArgumentException("seed exports go under target/bench-data/ only: " + out);
        }
        HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
        String apiKey = System.getenv("JOXETTE_API_KEY");
        Set<String> seen = new HashSet<>();
        try {
            Files.createDirectories(normalized.getParent());
            Path tmp = normalized.resolveSibling(normalized.getFileName() + ".part");
            try (BufferedWriter w = Files.newBufferedWriter(tmp, StandardCharsets.UTF_8)) {
                for (Instant a = from; a.isBefore(to); ) {
                    Instant b = a.plus(SLICE).isAfter(to) ? to : a.plus(SLICE);
                    fetch(http, apiKey, joxetteBase, topic, a, b, w, seen);
                    a = b;
                }
            }
            Files.move(tmp, normalized, StandardCopyOption.REPLACE_EXISTING);
            return normalized;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static void fetch(HttpClient http, String apiKey, URI base, String topic, Instant a, Instant b,
                              BufferedWriter w, Set<String> seen) throws IOException, InterruptedException {
        List<String> lines = tryFetch(http, apiKey, base, topic, a, b);
        if (lines == null) {
            Duration half = Duration.between(a, b).dividedBy(2);
            if (half.compareTo(MIN_SLICE) < 0) {
                throw new IllegalStateException("cannot fetch a complete slice " + a + " .. " + b);
            }
            fetch(http, apiKey, base, topic, a, a.plus(half), w, seen);
            fetch(http, apiKey, base, topic, a.plus(half), b, w, seen);
            return;
        }
        for (String line : lines) {
            JsonNode n = JSON.readTree(line);
            if (seen.add(n.get("partition").asInt() + ":" + n.get("offset").asLong())) {
                w.write(line);
                w.newLine();
            }
        }
    }

    /** The slice's lines, or null when the response failed or was cut (a line that doesn't parse, an error frame). */
    private static List<String> tryFetch(HttpClient http, String apiKey, URI base, String topic, Instant a, Instant b)
            throws InterruptedException {
        URI uri = base.resolve("/v1/cassettes/topics/" + URLEncoder.encode(topic, StandardCharsets.UTF_8)
                + "?from=" + a + "&to=" + b);
        HttpRequest.Builder req = HttpRequest.newBuilder(uri).header("Accept", "application/x-ndjson")
                .timeout(Duration.ofMinutes(5)).GET();
        if (apiKey != null && !apiKey.isBlank()) req.header("X-API-Key", apiKey);
        HttpResponse<String> resp;
        try {
            resp = http.send(req.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        } catch (IOException e) {
            return null;
        }
        if (resp.statusCode() != 200) {
            if (resp.statusCode() >= 400 && resp.statusCode() < 500) {
                throw new IllegalStateException("GET " + uri + " -> " + resp.statusCode());
            }
            return null;
        }
        String body = resp.body();
        if (!body.isEmpty() && !body.endsWith("\n")) return null;
        List<String> lines = body.lines().filter(l -> !l.isBlank()).toList();
        for (String line : lines) {
            try {
                JsonNode n = JSON.readTree(line);
                if (n.has("_error") || !n.has("offset") || !n.has("partition")) return null;
            } catch (RuntimeException e) {
                return null;
            }
        }
        return lines;
    }
}
