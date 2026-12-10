package com.joxette.index;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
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
                    + "messages?: [{key, value, headers}] (<= 100, values <= 1 MiB) | from?, to?, sample (<= 2000, default "
                    + "200), spread (newest (default) | even); from/to within years 1..9999 | sampleId (re-evaluates a "
                    + "cached sample: 5 min after last use, per node; unknown/evicted: 410 ERR_SAMPLE_EXPIRED reason "
                    + "sample-expired; another topic or sample source: 400)}; messages, from/to/sample/spread and sampleId "
                    + "are exclusive. Every sampled answer carries sampleId. newest "
                    + "without from/to samples the newest messages of the whole topic; even needs from/to, keeps every k-th "
                    + "row of the window and reports windowTotal (rows). The sample keeps one row per (partition, offset), "
                    + "the newest recorded copy. An entity_only topic is sampled from the entity tables of the types it "
                    + "feeds (sampledFrom entity, storedIn per message: the type whose copy was kept; only messages that "
                    + "matched an entity when recorded). Omitted fields/entities default to the stored config (what ingest routes); "
                    + "an entity type mapped to [] is removed. A matcher may carry the id of one of the pair's existing "
                    + "matchers, kept in matched and in the stamp. Per message: entities, matched, winners ({<type>: 0-based "
                    + "position of the deciding matcher in the evaluated list: the request's order, or the stored ordinal "
                    + "order for an omitted type}), fields, skipped, conflicts (mode all), indexFailed, stored.messageType (sampled "
                    + "messages; null for entity-sampled ones), storedIn; totals: per-matcher wins, per-field skips, the candidate's stamp, indexEnabled, "
                    + "currentPlanUsable, conflictCheck, warnings (what the write would refuse with 409), sampledFrom "
                    + "(general | entity), "
                    + "sampledAt. Evaluation stops after 10 s and sampling at 64 MiB of values: truncated=true with "
                    + "truncatedReason time|bytes. POST /matchers/preview stays for single-expression checks."
                    + " Header X-Joxette-Preview-Session (optional, a UUID, else 400): a newer request of the same "
                    + "session cancels this one's evaluation (409 reason superseded) and attaches to (same topic and "
                    + "sample spec) or cancels its in-flight sampling (another spec, or messages/sampleId); a request "
                    + "answered 400 or 410 supersedes nothing; per node.")
    @PostMapping(value = "/preview", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public IndexPreviewService.PreviewResponse previewIndex(@PathVariable String topic,
            @RequestHeader(value = IndexPreviewService.SESSION_HEADER, required = false) String session,
            @RequestBody IndexPreviewService.PreviewRequest body) throws SQLException {
        return preview.preview(topic, body, session);
    }
}
