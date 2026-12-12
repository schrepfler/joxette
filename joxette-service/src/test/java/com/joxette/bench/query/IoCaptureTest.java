package com.joxette.bench.query;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link IoCapture} on canned {@code duckdb_logs} lines in DuckDB 2.0.1's formats: {@code FileSystem} messages are JSON,
 * {@code HTTP} messages are DuckDB's struct text.
 */
class IoCaptureTest {

    static final String FILE = "s3://b/main/general_t/epoch_day=20788/ducklake-1.parquet";
    static final String URL = "http://localhost:5/b/main/general_t/epoch_day%3D20788/ducklake-1.parquet";

    static IoCapture.LogLine fs(String json) {
        return new IoCapture.LogLine("FileSystem", json);
    }

    static IoCapture.LogLine http(String method, String range, String contentRange) {
        return new IoCapture.LogLine("HTTP", "{'request': {'type': " + method + ", 'url': '" + URL + "', 'headers': {"
                + "Authorization=redacted" + (range == null ? "" : ", Range='bytes=" + range + "'")
                + ", Host=redacted}, 'start_time': '2026-12-11 18:02:27.182633', 'duration_ms': 6, 'duration_us': 6568,"
                + " 'request_body_length': NULL}, 'response': {'status': PartialContent_206, 'reason': Partial Content,"
                + " 'headers': {content-length=5552" + (contentRange == null ? "" : ", content-range=bytes " + contentRange)
                + ", etag=redacted}}}");
    }

    @Test
    void cannedLinesGiveTheExpectedIo() {
        List<IoCapture.LogLine> lines = List.of(
                fs("{\"fs\":\"LocalFileSystem\",\"path\":\"/etc/ssl/cert.pem\",\"op\":\"OPEN\"}"),
                fs("{\"fs\":\"LocalFileSystem\",\"path\":\"/etc/ssl/cert.pem\",\"op\":\"READ\",\"bytes\":\"322786\",\"pos\":\"0\"}"),
                fs("{\"fs\":\"LocalFileSystem\",\"path\":\"/w/s0-l1-fresh/cold-fresh.ducklake\",\"op\":\"READ\",\"bytes\":\"262144\",\"pos\":\"4096\"}"),
                fs("{\"fs\":\"S3FileSystem\",\"path\":\"" + FILE + "\",\"op\":\"OPEN\"}"),
                http("HEAD", null, null),
                http("GET", "1000-1999", "1000-1999/2000"),
                fs("{\"fs\":\"S3FileSystem\",\"path\":\"" + FILE + "\",\"op\":\"READ\",\"bytes\":\"1000\",\"pos\":\"1000\"}"),
                http("GET", "10-109", "10-109/2000"),
                fs("{\"fs\":\"S3FileSystem\",\"path\":\"" + FILE + "\",\"op\":\"READ\",\"bytes\":\"100\",\"pos\":\"10\"}"),
                fs("{\"fs\":\"S3FileSystem\",\"path\":\"" + FILE + "\",\"op\":\"READ\",\"bytes\":\"50\",\"pos\":\"500\"}"),
                fs("{\"fs\":\"S3FileSystem\",\"path\":\"" + FILE + "\",\"op\":\"CLOSE\"}"));

        IoCapture.Io io = IoCapture.parse(lines);

        assertThat(io).isEqualTo(new IoCapture.Io(150, 1000, 262144, 3, 1, 2, 1, IoCapture.Io.NOT_MEASURED));
    }

    @Test
    void withoutHttpSizesTheFirstReadOfAFileIsItsFooter() {
        List<IoCapture.LogLine> lines = List.of(
                fs("{\"fs\":\"S3FileSystem\",\"path\":\"" + FILE + "\",\"op\":\"READ\",\"bytes\":\"700\",\"pos\":\"9000\"}"),
                fs("{\"fs\":\"S3FileSystem\",\"path\":\"" + FILE + "\",\"op\":\"READ\",\"bytes\":\"300\",\"pos\":\"0\"}"),
                fs("{\"fs\":\"S3FileSystem\",\"path\":\"" + FILE.replace("-1", "-2") + "\",\"op\":\"READ\",\"bytes\":\"20\",\"pos\":\"5\"}"));

        assertThat(IoCapture.parse(lines)).isEqualTo(new IoCapture.Io(300, 720, 0, 3, 2, 0, 0, IoCapture.Io.NOT_MEASURED));
    }

    @Test
    void aReadEndingAtTheEndOfTheFileAfterTheFooterIsData() {
        List<IoCapture.LogLine> lines = List.of(
                http("GET", "1900-1999", "1900-1999/2000"),
                fs("{\"fs\":\"S3FileSystem\",\"path\":\"" + FILE + "\",\"op\":\"READ\",\"bytes\":\"100\",\"pos\":\"1900\"}"),
                http("GET", "1000-1999", "1000-1999/2000"),
                fs("{\"fs\":\"S3FileSystem\",\"path\":\"" + FILE + "\",\"op\":\"READ\",\"bytes\":\"1000\",\"pos\":\"1000\"}"));

        assertThat(IoCapture.parse(lines)).isEqualTo(new IoCapture.Io(1000, 100, 0, 2, 1, 2, 0, IoCapture.Io.NOT_MEASURED));
    }

    @Test
    void aTailReadInTwoStepsIsAllFooterAndTheDataReadsAreKeptPerFile() {
        List<IoCapture.LogLine> lines = List.of(
                http("GET", "1992-1999", "1992-1999/2000"),
                fs("{\"fs\":\"S3FileSystem\",\"path\":\"" + FILE + "\",\"op\":\"READ\",\"bytes\":\"8\",\"pos\":\"1992\"}"),
                http("GET", "1800-1991", "1800-1991/2000"),
                fs("{\"fs\":\"S3FileSystem\",\"path\":\"" + FILE + "\",\"op\":\"READ\",\"bytes\":\"192\",\"pos\":\"1800\"}"),
                http("GET", "4-103", "4-103/2000"),
                fs("{\"fs\":\"S3FileSystem\",\"path\":\"" + FILE + "\",\"op\":\"READ\",\"bytes\":\"100\",\"pos\":\"4\"}"),
                // after a data read, a read that happens to end where the tail started is data
                fs("{\"fs\":\"S3FileSystem\",\"path\":\"" + FILE + "\",\"op\":\"READ\",\"bytes\":\"50\",\"pos\":\"1750\"}"));

        IoCapture.Capture c = IoCapture.parseDetail(lines);

        assertThat(c.io()).isEqualTo(new IoCapture.Io(150, 200, 0, 4, 1, 3, 0, IoCapture.Io.NOT_MEASURED));
        assertThat(c.footerBytesByFile()).containsExactly(java.util.Map.entry(FILE, 200L));
        assertThat(c.dataReads().get(FILE)).containsExactly(new long[] {4, 104}, new long[] {1750, 1800});
    }
}
