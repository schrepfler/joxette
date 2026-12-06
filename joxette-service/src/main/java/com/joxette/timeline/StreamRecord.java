package com.joxette.timeline;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.joxette.replay.CassetteRecord;
import io.swagger.v3.oas.annotations.media.Schema;

import java.util.List;

@JsonInclude(JsonInclude.Include.ALWAYS)
@Schema(description = "The full value and headers of one recorded event")
public record StreamRecord(
        @Schema(description = "Base64url-encoded value (no padding); null when the value was null") String value,
        @Schema(description = "Headers; header values are the stored text (UTF-8, or standard base64 for non-UTF-8 bytes)")
        List<CassetteRecord.Header> headers) {

    public StreamRecord {
        headers = headers == null ? List.of() : List.copyOf(headers);
    }
}
