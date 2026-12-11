package com.joxette.bench.data;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Base64;
import java.util.Optional;
import java.util.stream.Stream;

/**
 * Dataset R: the records of a seed NDJSON written by {@link SeedExporter} (the general replay's message format), with
 * their original partitions, offsets, timestamps, keys and headers. Close the stream to close the file.
 */
public final class SeedReader {

    private static final ObjectMapper JSON = JsonMapper.builder().build();

    private SeedReader() {}

    public static Stream<ConsumerRecord<String, byte[]>> records(Path seedNdjson) {
        try {
            BufferedReader reader = Files.newBufferedReader(seedNdjson, StandardCharsets.UTF_8);
            return reader.lines().filter(l -> !l.isBlank()).map(SeedReader::parse).onClose(() -> {
                try {
                    reader.close();
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    static ConsumerRecord<String, byte[]> parse(String line) {
        JsonNode n = JSON.readTree(line);
        RecordHeaders headers = new RecordHeaders();
        JsonNode hs = n.get("headers");
        if (hs != null && hs.isArray()) {
            for (JsonNode h : hs) {
                JsonNode v = h.get("value");
                headers.add(new RecordHeader(h.get("key").asString(),
                        v == null || v.isNull() ? null : v.asString().getBytes(StandardCharsets.UTF_8)));
            }
        }
        JsonNode key = n.get("key");
        JsonNode value = n.get("value");
        return new ConsumerRecord<>(n.get("topic").asString(), n.get("partition").asInt(), n.get("offset").asLong(),
                Instant.parse(n.get("timestamp").asString()).toEpochMilli(), TimestampType.CREATE_TIME, -1, -1,
                key == null || key.isNull() ? null : key.asString(),
                value == null || value.isNull() ? null : decodeBase64(value.asString()), headers, Optional.empty());
    }

    /** The replay streams binary as base64; accept either alphabet, padded or not. */
    static byte[] decodeBase64(String s) {
        return Base64.getDecoder().decode(s.replace('-', '+').replace('_', '/'));
    }
}
