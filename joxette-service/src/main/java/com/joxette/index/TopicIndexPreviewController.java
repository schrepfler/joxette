package com.joxette.index;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.sql.SQLException;

/** Spec 6.4 preview of a candidate index config. Paths are under /v1 via WebConfig. Takes no write lock: writes nothing. */
@Tag(name = "Metadata index")
@RestController
@RequestMapping("/topics/{topic}/index")
public class TopicIndexPreviewController {

    private final IndexPreviewService preview;

    public TopicIndexPreviewController(IndexPreviewService preview) {
        this.preview = preview;
    }

    @Operation(summary = "Evaluate a candidate index config without writing anything",
            description = "Body: {fields?, entities?: {<type>: [{id?, messageType?, idSource, idExpression}]}, "
                    + "messages?: [{key, value, headers}] (<= 100, values <= 1 MiB) | from, to, sample (<= 2000, default 200; "
                    + "newest first)}; messages and from/to/sample are exclusive. Omitted fields/entities default to the "
                    + "stored config (what ingest routes); an entity type mapped to [] is removed. A matcher may carry the "
                    + "id of one of the pair's existing matchers, kept in matched and in the stamp. Per message: entities, "
                    + "matched, fields, skipped, conflicts (always checked in mode all), indexFailed; totals: per-matcher "
                    + "wins, per-field skips, the stamp the candidate would get, indexEnabled, currentPlanUsable, the "
                    + "ingest conflictCheck and non-fatal warnings (what the write would refuse with 409). Evaluation stops "
                    + "after 10 s and sampling at 64 MiB of values: truncated=true with truncatedReason time|bytes. "
                    + "POST /matchers/preview stays for single-expression checks.")
    @PostMapping(value = "/preview", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public IndexPreviewService.PreviewResponse previewIndex(@PathVariable String topic,
                                                            @RequestBody IndexPreviewService.PreviewRequest body) throws SQLException {
        return preview.preview(topic, body);
    }
}
