package com.joxette.bench.query;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The I/O of the statements run since the log was last cleared, from DuckDB's in-memory log (spec 6.5): enable it with
 * {@link #ENABLE} and clear it with {@link #CLEAR} before the statement.
 *
 * <ul>
 *   <li>{@code FileSystem} entries (JSON): {@code READ}s of store files ({@code s3://…}) are Parquet reads. The first
 *       read of a file is its footer when it ends at the end of the file (the size comes from an {@code HTTP} entry's
 *       {@code content-range}); without a size the first read is taken as the footer (DuckLake knows the footer size,
 *       so a cold reader's first request per file is the footer). A read ending exactly where the tail read so far
 *       starts also belongs to the footer (a tail read in two steps: length and magic, then the metadata). Every other
 *       store read, and every read after the first data read of a file, is data. Checked against the catalog's
 *       {@code footer_size} on a real lake ({@code CaseRunnerTest}).
 *       {@code LocalFileSystem} reads of a {@code .ducklake} file are catalog reads; other local reads (the TLS
 *       certificate bundle) are ignored.</li>
 *   <li>{@code readRequests} counts store {@code READ}s; {@code filesOpened} the distinct store files opened or read.</li>
 *   <li>{@code HTTP} entries (DuckDB's struct text, not JSON) count GETs and HEADs to the store.</li>
 * </ul>
 */
public final class IoCapture {

    /** Turns the log on (in memory, every level the two types log at). */
    public static final String ENABLE = "CALL enable_logging(['FileSystem', 'HTTP'], storage = 'memory', level = 'TRACE')";
    /** Empties the in-memory log. */
    public static final String CLEAR = "CALL truncate_duckdb_logs()";

    /**
     * @param rowGroupsTouched distinct (file, row group) pairs a data read starts in ({@link RowGroupMap});
     *                         {@link #NOT_MEASURED} when not mapped
     */
    public record Io(long dataBytes, long footerBytes, long catalogBytes, int readRequests, int filesOpened, int httpGets,
                     int httpHeads, int rowGroupsTouched) {
        public static final int NOT_MEASURED = -1;

        public Io withRowGroupsTouched(int n) {
            return new Io(dataBytes, footerBytes, catalogBytes, readRequests, filesOpened, httpGets, httpHeads, n);
        }
    }

    /** {@link Io} plus, per store file, its data reads ({@code [pos, end)}) and the bytes read as its footer. */
    public record Capture(Io io, Map<String, List<long[]>> dataReads, Map<String, Long> footerBytesByFile) {}

    private static final long DONE = Long.MIN_VALUE;

    /** One {@code duckdb_logs} row: its {@code type} and {@code message}. */
    record LogLine(String type, String message) {}

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Pattern HTTP_TYPE = Pattern.compile("'request': \\{'type': ([A-Z]+),");
    private static final Pattern HTTP_URL = Pattern.compile("'url': '([^']*)'");
    private static final Pattern CONTENT_RANGE = Pattern.compile("content-range=bytes (\\d+)-(\\d+)/(\\d+)");

    private IoCapture() {
    }

    /** The I/O logged on {@code afterQuery}'s database since the last {@link #CLEAR}. */
    public static Io read(Connection afterQuery) throws SQLException {
        return parse(lines(afterQuery));
    }

    static Io parse(List<LogLine> lines) {
        return parseDetail(lines).io();
    }

    /** The I/O and, per store file, its data reads ({@code [pos, end)}) and footer bytes, since the last {@link #CLEAR}. */
    public static Capture capture(Connection afterQuery) throws SQLException {
        return parseDetail(lines(afterQuery));
    }

    static Capture parseDetail(List<LogLine> lines) {
        // file sizes from the HTTP responses, by the store path (/<bucket>/<key>)
        Map<String, Long> sizes = new HashMap<>();
        int gets = 0;
        int heads = 0;
        for (LogLine l : lines) {
            if (!l.type().equals("HTTP")) continue;
            Matcher type = HTTP_TYPE.matcher(l.message());
            if (type.find()) {
                if (type.group(1).equals("GET")) gets++;
                else if (type.group(1).equals("HEAD")) heads++;
            }
            Matcher url = HTTP_URL.matcher(l.message());
            Matcher range = CONTENT_RANGE.matcher(l.message());
            if (url.find() && range.find()) sizes.put(storePath(url.group(1)), Long.parseLong(range.group(3)));
        }
        long data = 0;
        long footer = 0;
        long catalog = 0;
        int reads = 0;
        Set<String> files = new HashSet<>();
        // per file: where the tail read so far starts (the footer phase), or DONE once a read left it
        Map<String, Long> tailStart = new HashMap<>();
        Map<String, List<long[]>> dataReads = new LinkedHashMap<>();
        Map<String, Long> footerByFile = new LinkedHashMap<>();
        for (LogLine l : lines) {
            if (!l.type().equals("FileSystem")) continue;
            JsonNode m = JSON.readTree(l.message());
            String path = m.path("path").asString();
            String op = m.path("op").asString();
            if (path.startsWith("s3://")) {
                if (op.equals("OPEN") || op.equals("READ")) files.add(path);
                if (!op.equals("READ")) continue;
                long pos = Long.parseLong(m.path("pos").asString());
                long bytes = Long.parseLong(m.path("bytes").asString());
                reads++;
                Long size = sizes.get(path.substring("s3:/".length()));
                Long tail = tailStart.get(path);
                boolean isFooter;
                if (tail == null) {
                    isFooter = size == null || pos + bytes == size;   // the first read: the tail of the file
                } else {
                    isFooter = tail != DONE && pos + bytes == tail;    // a second step reading backwards from it
                }
                if (isFooter) {
                    footer += bytes;
                    footerByFile.merge(path, bytes, Long::sum);
                    tailStart.put(path, pos);
                } else {
                    data += bytes;
                    tailStart.put(path, DONE);
                    dataReads.computeIfAbsent(path, k -> new ArrayList<>()).add(new long[] {pos, pos + bytes});
                }
            } else if (op.equals("READ") && (path.endsWith(".ducklake") || path.endsWith(".ducklake.wal"))) {
                catalog += Long.parseLong(m.path("bytes").asString());
            }
        }
        return new Capture(new Io(data, footer, catalog, reads, files.size(), gets, heads, Io.NOT_MEASURED), dataReads,
                footerByFile);
    }

    private static List<LogLine> lines(Connection conn) throws SQLException {
        List<LogLine> lines = new ArrayList<>();
        try (Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT type, message FROM duckdb_logs WHERE type IN ('FileSystem', 'HTTP')"
                     + " ORDER BY timestamp, context_id")) {
            while (rs.next()) lines.add(new LogLine(rs.getString(1), rs.getString(2)));
        }
        return lines;
    }

    /** {@code /<bucket>/<key>} of a path-style request URL, decoded. */
    private static String storePath(String url) {
        return URLDecoder.decode(URI.create(url).getRawPath(), StandardCharsets.UTF_8);
    }
}
