package com.joxette.bench;

import eu.rekawek.toxiproxy.Proxy;
import eu.rekawek.toxiproxy.ToxiproxyClient;
import eu.rekawek.toxiproxy.model.ToxicDirection;
import eu.rekawek.toxiproxy.model.toxic.Latency;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.toxiproxy.ToxiproxyContainer;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.HexFormat;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * The benchmark's object store: a RustFS container with a Toxiproxy in front of it, on a private
 * Testcontainers network. {@link #s3Endpoint()} goes through the proxy, so a {@link LatencyProfile}
 * shapes everything the benchmark reads; {@link #directEndpoint()} bypasses it (loading data).
 *
 * <p>Bucket creation, object PUT/HEAD and size listing use a minimal SigV4-signed
 * {@code java.net.http} client (path-style, no SDK dependency).
 */
public final class BenchStore implements AutoCloseable {

    public static final String ACCESS_KEY = "joxettedev";
    public static final String SECRET_KEY = "joxettedev123";
    public static final String REGION = "us-east-1";

    private static final int S3_PORT = 9000;
    private static final int PROXY_PORT = 8666;
    private static final String PROXY_NAME = "rustfs";

    private final Network network;
    private final GenericContainer<?> rustfs;
    private final ToxiproxyContainer toxiproxy;
    private final Proxy proxy;
    private final HttpClient http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();

    private BenchStore(Network network, GenericContainer<?> rustfs, ToxiproxyContainer toxiproxy, Proxy proxy) {
        this.network = network;
        this.rustfs = rustfs;
        this.toxiproxy = toxiproxy;
        this.proxy = proxy;
    }

    public static BenchStore start() {
        Network network = Network.newNetwork();
        GenericContainer<?> rustfs = new GenericContainer<>(DockerImageName.parse("rustfs/rustfs:1.0.7"))
                .withNetwork(network)
                .withNetworkAliases("rustfs")
                .withExposedPorts(S3_PORT)
                .withEnv("RUSTFS_VOLUMES", "/data")
                .withEnv("RUSTFS_ACCESS_KEY", ACCESS_KEY)
                .withEnv("RUSTFS_SECRET_KEY", SECRET_KEY)
                .withEnv("RUSTFS_REGION", REGION)
                .withEnv("RUSTFS_CONSOLE_ENABLE", "false")
                .waitingFor(Wait.forHttp("/health/ready").forPort(S3_PORT).forStatusCode(200)
                        .withStartupTimeout(Duration.ofSeconds(90)));
        ToxiproxyContainer toxiproxy = new ToxiproxyContainer(
                DockerImageName.parse("ghcr.io/shopify/toxiproxy:2.12.0"))
                .withNetwork(network);
        try {
            rustfs.start();
            toxiproxy.start();
            ToxiproxyClient client = new ToxiproxyClient(toxiproxy.getHost(), toxiproxy.getControlPort());
            Proxy proxy = client.createProxy(PROXY_NAME, "0.0.0.0:" + PROXY_PORT, "rustfs:" + S3_PORT);
            return new BenchStore(network, rustfs, toxiproxy, proxy);
        } catch (IOException | RuntimeException e) {
            toxiproxy.stop();
            rustfs.stop();
            network.close();
            throw e instanceof RuntimeException re ? re : new IllegalStateException(e);
        }
    }

    /** S3 endpoint through the latency proxy, e.g. {@code http://localhost:32800}. */
    public String s3Endpoint() {
        return "http://" + toxiproxy.getHost() + ":" + toxiproxy.getMappedPort(PROXY_PORT);
    }

    /** S3 endpoint straight to RustFS, unaffected by any profile. */
    public String directEndpoint() {
        return "http://" + rustfs.getHost() + ":" + rustfs.getMappedPort(S3_PORT);
    }

    /** Replaces whatever toxics are set with the profile's downstream latency/jitter and bandwidth. */
    public void apply(LatencyProfile p) {
        try {
            removeAllToxics();
            if (p.latencyMs() > 0 || p.jitterMs() > 0) {
                Latency latency = proxy.toxics().latency("latency", ToxicDirection.DOWNSTREAM, p.latencyMs());
                latency.setJitter(p.jitterMs());
            }
            if (p.bandwidthKbps() != null) {
                proxy.toxics().bandwidth("bandwidth", ToxicDirection.DOWNSTREAM, p.bandwidthKbps());
            }
        } catch (IOException e) {
            throw new IllegalStateException("cannot apply " + p, e);
        }
    }

    /** Names of the toxics currently on the proxy. */
    public List<String> toxicNames() {
        try {
            return proxy.toxics().getAll().stream().map(t -> t.getName()).toList();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private void removeAllToxics() throws IOException {
        for (var t : proxy.toxics().getAll()) {
            t.remove();
        }
    }

    /** Creates the bucket (idempotent) and returns its name. */
    public String createBucket(String name) {
        HttpResponse<String> r = send("PUT", directEndpoint(), "/" + name, "", new byte[0]);
        if (r.statusCode() != 200 && r.statusCode() != 409) {
            throw new IllegalStateException("create bucket " + name + ": " + r.statusCode() + " " + r.body());
        }
        return name;
    }

    public void putObject(String bucket, String key, byte[] data) {
        HttpResponse<String> r = send("PUT", directEndpoint(), "/" + bucket + "/" + key, "", data);
        if (r.statusCode() != 200) {
            throw new IllegalStateException("put " + key + ": " + r.statusCode() + " " + r.body());
        }
    }

    /** HEAD through the proxy; returns the status code. */
    public int headObject(String bucket, String key) {
        return send("HEAD", s3Endpoint(), "/" + bucket + "/" + key, "", new byte[0]).statusCode();
    }

    /** Total size of every object in the bucket, listed directly (not through the proxy). */
    public long bucketBytes(String name) {
        return bucketBytes(name, 1000);
    }

    /** As {@link #bucketBytes(String)} with an explicit page size, to exercise pagination. */
    long bucketBytes(String name, int maxKeys) {
        long total = 0;
        String token = null;
        do {
            String query = "list-type=2&max-keys=" + maxKeys + (token == null ? "" : "&continuation-token=" + enc(token));
            HttpResponse<String> r = send("GET", directEndpoint(), "/" + name, query, new byte[0]);
            if (r.statusCode() != 200) {
                throw new IllegalStateException("list " + name + ": " + r.statusCode() + " " + r.body());
            }
            Matcher m = Pattern.compile("<Size>(\\d+)</Size>").matcher(r.body());
            while (m.find()) {
                total += Long.parseLong(m.group(1));
            }
            Matcher t = Pattern.compile("<NextContinuationToken>([^<]+)</NextContinuationToken>").matcher(r.body());
            token = t.find() ? t.group(1).replace("&amp;", "&") : null;
        } while (token != null);
        return total;
    }

    /** Every object key in the bucket, listed directly (not through the proxy). */
    public List<String> listKeys(String bucket) {
        List<String> keys = new java.util.ArrayList<>();
        String token = null;
        do {
            String query = "list-type=2&max-keys=1000" + (token == null ? "" : "&continuation-token=" + enc(token));
            HttpResponse<String> r = send("GET", directEndpoint(), "/" + bucket, query, new byte[0]);
            if (r.statusCode() != 200) {
                throw new IllegalStateException("list " + bucket + ": " + r.statusCode() + " " + r.body());
            }
            Matcher m = Pattern.compile("<Key>([^<]+)</Key>").matcher(r.body());
            while (m.find()) {
                keys.add(unescapeXml(m.group(1)));
            }
            Matcher t = Pattern.compile("<NextContinuationToken>([^<]+)</NextContinuationToken>").matcher(r.body());
            token = t.find() ? unescapeXml(t.group(1)) : null;
        } while (token != null);
        return keys;
    }

    /** One object's bytes, read directly (not through the proxy). */
    public byte[] getObject(String bucket, String key) {
        HttpResponse<byte[]> r = send("GET", directEndpoint(), "/" + bucket + "/" + key, "", new byte[0],
                BodyHandlers.ofByteArray());
        if (r.statusCode() != 200) {
            throw new IllegalStateException("get " + key + ": " + r.statusCode());
        }
        return r.body();
    }

    /** Copies every object of {@code from} into {@code to} (created if missing), directly, under the same keys. */
    public void copyBucket(String from, String to) {
        createBucket(to);
        for (String key : listKeys(from)) {
            putObject(to, key, getObject(from, key));
        }
    }

    /** Deletes every object of the bucket, then the bucket, directly (not through the proxy). A missing bucket is fine. */
    public void deleteBucket(String name) {
        HttpResponse<String> head = send("HEAD", directEndpoint(), "/" + name, "", new byte[0]);
        if (head.statusCode() == 404) return;
        for (String key : listKeys(name)) {
            HttpResponse<String> r = send("DELETE", directEndpoint(), "/" + name + "/" + key, "", new byte[0]);
            if (r.statusCode() != 204 && r.statusCode() != 200 && r.statusCode() != 404) {
                throw new IllegalStateException("delete " + name + "/" + key + ": " + r.statusCode() + " " + r.body());
            }
        }
        HttpResponse<String> r = send("DELETE", directEndpoint(), "/" + name, "", new byte[0]);
        if (r.statusCode() != 204 && r.statusCode() != 200 && r.statusCode() != 404) {
            throw new IllegalStateException("delete bucket " + name + ": " + r.statusCode() + " " + r.body());
        }
    }

    /** Free bytes on the filesystem rustfs stores its objects on ({@code df} of {@code /data} in its container). */
    public long storeFreeBytes() {
        try {
            var r = rustfs.execInContainer("df", "-Pk", "/data");
            if (r.getExitCode() != 0) throw new IllegalStateException("df /data: " + r.getStderr());
            String[] lines = r.getStdout().strip().split("\n");
            String[] cols = lines[lines.length - 1].trim().split("\\s+");
            return Long.parseLong(cols[3]) * 1024;
        } catch (IOException e) {
            throw new IllegalStateException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    /** Endpoint as {@code host:port}, for DuckDB's S3 secret (no scheme). */
    public String s3HostPort() {
        return toxiproxy.getHost() + ":" + toxiproxy.getMappedPort(PROXY_PORT);
    }

    /** SQL creating a DuckDB S3 secret that reads and writes through the proxy (path-style, plain HTTP). */
    public String duckdbSecretSql(String name) {
        return "CREATE OR REPLACE SECRET " + name + " (TYPE S3, KEY_ID '" + ACCESS_KEY + "', SECRET '" + SECRET_KEY
                + "', REGION '" + REGION + "', ENDPOINT '" + s3HostPort() + "', URL_STYLE 'path', USE_SSL false)";
    }

    @Override
    public void close() {
        close(names -> { });
    }

    /** Resets the toxics, shows the observer what is left on the proxy, then stops the containers. */
    void close(java.util.function.Consumer<List<String>> afterReset) {
        try {
            removeAllToxics();
            afterReset.accept(toxicNames());
        } catch (IOException | RuntimeException ignored) {
            // the containers are going away anyway
        }
        toxiproxy.stop();
        rustfs.stop();
        network.close();
    }

    // ---- minimal SigV4 (path style) ----

    private HttpResponse<String> send(String method, String endpoint, String path, String query, byte[] body) {
        return send(method, endpoint, path, query, body, BodyHandlers.ofString());
    }

    private <T> HttpResponse<T> send(String method, String endpoint, String path, String query, byte[] body,
                                     HttpResponse.BodyHandler<T> handler) {
        try {
            query = canonicalQuery(query);
            path = encodePath(path);
            URI uri = URI.create(endpoint + path + (query.isEmpty() ? "" : "?" + query));
            String amzDate = DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss'Z'").format(ZonedDateTime.now(ZoneOffset.UTC));
            String day = amzDate.substring(0, 8);
            String payloadHash = hex(sha256(body));
            String host = uri.getHost() + ":" + uri.getPort();
            String canonical = method + "\n" + path + "\n" + query + "\n"
                    + "host:" + host + "\nx-amz-content-sha256:" + payloadHash + "\nx-amz-date:" + amzDate + "\n\n"
                    + "host;x-amz-content-sha256;x-amz-date\n" + payloadHash;
            String scope = day + "/" + REGION + "/s3/aws4_request";
            String toSign = "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n" + hex(sha256(canonical.getBytes(StandardCharsets.UTF_8)));
            byte[] key = hmac(("AWS4" + SECRET_KEY).getBytes(StandardCharsets.UTF_8), day);
            key = hmac(key, REGION);
            key = hmac(key, "s3");
            key = hmac(key, "aws4_request");
            String signature = hex(hmac(key, toSign));
            HttpRequest req = HttpRequest.newBuilder(uri)
                    .method(method, body.length == 0 ? BodyPublishers.noBody() : BodyPublishers.ofByteArray(body))
                    .header("x-amz-content-sha256", payloadHash)
                    .header("x-amz-date", amzDate)
                    .header("Authorization", "AWS4-HMAC-SHA256 Credential=" + ACCESS_KEY + "/" + scope
                            + ", SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=" + signature)
                    .timeout(Duration.ofSeconds(60))
                    .build();
            return http.send(req, handler);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    /** SigV4 canonical query: parameters sorted by name (then value); the request uses the same string. */
    private static String canonicalQuery(String query) {
        if (query.isEmpty()) {
            return query;
        }
        return java.util.Arrays.stream(query.split("&")).sorted().collect(java.util.stream.Collectors.joining("&"));
    }

    /** SigV4 canonical URI: each path segment URI-encoded (keys such as {@code epoch_day=1/x.parquet}). */
    static String encodePath(String path) {
        return java.util.Arrays.stream(path.split("/", -1))
                .map(seg -> enc(seg).replace("%7E", "~").replace("*", "%2A"))
                .collect(java.util.stream.Collectors.joining("/"));
    }

    private static String unescapeXml(String s) {
        return s.replace("&lt;", "<").replace("&gt;", ">").replace("&quot;", "\"").replace("&apos;", "'")
                .replace("&amp;", "&");
    }

    private static String enc(String s) {
        return URLEncoder.encode(s, StandardCharsets.UTF_8).replace("+", "%20");
    }

    private static byte[] sha256(byte[] b) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(b);
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static byte[] hmac(byte[] key, String data) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            return mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
        } catch (java.security.GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String hex(byte[] b) {
        return HexFormat.of().formatHex(b);
    }
}
