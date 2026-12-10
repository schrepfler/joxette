package com.joxette.management;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.joxette.api.error.ConflictException;
import com.joxette.api.error.ResourceNotFoundException;
import com.joxette.api.error.ValidationException;
import com.joxette.config.events.ConfigEventBus;
import com.joxette.config.events.TopicConfigChanged;
import com.joxette.db.SchemaManager;
import com.joxette.recording.RecorderStatus;
import com.joxette.recording.RecordingCoordinator;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Lazy;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.util.UriUtils;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Management API for topic recording configuration.
 *
 * <p>Every mutating endpoint writes to the catalog and publishes a
 * {@link TopicConfigChanged} event. The {@link com.joxette.recording.RecordingConfigWatcher}
 * on every recording-enabled node receives the event and reconciles its local
 * Kafka consumers — no imperative start/stop calls needed here.
 *
 * <pre>
 * GET    /topics                  list all configured topics
 * POST   /topics                  add a topic (starts recording on all capable nodes)
 * GET    /topics/{topic}          get a single topic's config
 * PUT    /topics/{topic}          update mode
 * DELETE /topics/{topic}          remove topic and stop recording
 * POST   /topics/{topic}/pause    stop recording, keep config
 * POST   /topics/{topic}/resume   restart recording
 * POST   /topics/{topic}/restart  force restart on all recording nodes
 * GET    /topics/{topic}/matchers         the ordered tagging rules (version as ETag)
 * PUT    /topics/{topic}/matchers         replace the ordered tagging rules (also reorders; If-Match)
 * POST   /topics/{topic}/matchers         insert a tagging rule (optional position; default append)
 * PATCH  /topics/{topic}/matchers/{id}    change one tagging rule in place
 * DELETE /topics/{topic}/matchers/{id}    delete one tagging rule (a non-numeric label: deprecated)
 * </pre>
 */
@RestController
@RequestMapping("/topics")
public class TopicController {

    private static final Logger log = LoggerFactory.getLogger(TopicController.class);

    private final ConfigRepository config;
    private final RecordingCoordinator coordinator;
    private final KafkaTopicAdmin kafkaTopicAdmin;
    private final ConfigEventBus eventBus;
    private final SchemaManager schemaManager;

    public record CreateTopicRequest(
            @NotBlank String topic,
            String mode,
            String startFrom,
            String brokerId,
            Boolean createKafkaTopicIfAbsent,
            Integer numPartitions,
            Short replicationFactor
    ) {}
    public record UpdateTopicRequest(String mode, String brokerId) {}
    public record SetRetentionRequest(Integer days) {}
    /**
     * {@code labelFrom}: {@code literal} (default) | {@code value} | {@code firstKey}; {@code position}: 0-based insert
     * position (default append).
     */
    public record AddMatcherRequest(String messageType,
                                    @Schema(allowableValues = {"literal", "value", "firstKey"}) String labelFrom,
                                    String idSource, String idExpression, Integer position) {}
    /** One entry of {@code PUT …/matchers}: an entry with an {@code id} keeps that rule; list order is evaluation order. */
    public record ReplaceTaggingRuleEntry(Integer id, String messageType,
                                          @Schema(allowableValues = {"literal", "value", "firstKey"}) String labelFrom,
                                          String idSource, String idExpression) {}
    /** Absent fields keep their value. */
    public record PatchTaggingRuleRequest(String messageType,
                                          @Schema(allowableValues = {"literal", "value", "firstKey"}) String labelFrom,
                                          String idSource, String idExpression) {}
    /** A rule as {@code POST}/{@code PATCH …/matchers} answer it: the stored rule plus its list's new version. */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record TaggingRuleResponse(String topic, Integer id, Integer ordinal, String messageType, LabelFrom labelFrom,
                                      IdSource idSource, String idExpression, String listVersion) {
        static TaggingRuleResponse of(TopicMatcherConfig r, String listVersion) {
            return new TaggingRuleResponse(r.topic(), r.id(), r.ordinal(), r.messageType(), r.labelFrom(), r.idSource(),
                    r.idExpression(), listVersion);
        }
    }

    public TopicController(ConfigRepository config,
                           @Lazy RecordingCoordinator coordinator,
                           KafkaTopicAdmin kafkaTopicAdmin,
                           ConfigEventBus eventBus,
                           SchemaManager schemaManager) {
        this.config          = config;
        this.coordinator     = coordinator;
        this.kafkaTopicAdmin = kafkaTopicAdmin;
        this.eventBus        = eventBus;
        this.schemaManager   = schemaManager;
    }

    private void publish(String topic, String changeType) {
        eventBus.publishTopicConfig(new TopicConfigChanged(topic, changeType));
    }

    @GetMapping(produces = MediaType.APPLICATION_JSON_VALUE)
    public List<TopicConfig> listTopics() throws SQLException {
        Map<String, RecorderStatus> running = coordinator.listRunning();
        return config.listTopics().stream()
                .map(tc -> new TopicConfig(tc.topic(), tc.mode(), tc.paused(),
                        running.containsKey(tc.topic()), tc.retentionDays(), tc.startFrom(), tc.brokerId()))
                .toList();
    }

    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE,
                 produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<TopicConfig> createTopic(@Valid @RequestBody CreateTopicRequest body)
            throws SQLException {
        if (config.findTopic(body.topic()).isPresent()) {
            throw ConflictException.topicAlreadyExists(body.topic());
        }
        if (Boolean.TRUE.equals(body.createKafkaTopicIfAbsent())) {
            String brokerId = body.brokerId();
            if (!kafkaTopicAdmin.exists(brokerId, body.topic())) {
                kafkaTopicAdmin.createTopic(brokerId, body.topic(),
                        body.numPartitions(), body.replicationFactor());
            } else {
                log.info("Kafka topic '{}' already exists on broker '{}', skipping creation",
                        body.topic(), brokerId);
            }
        }
        String mode = body.mode() != null ? body.mode() : "general";
        String startFrom = body.startFrom() != null ? body.startFrom() : "latest";
        // "entity_only" topics never write to the general cassette table, so skip
        // creating it — mirrors the mode check in SchemaManager.createLakeTables()'s
        // bootstrap-time bulk creation for topics present in joxette.bootstrap.topics.
        // Resolve via TopicMode (case-insensitive, same as ConfigRepository.upsertTopic())
        // rather than raw-string comparison, so mixed-case input like "General" or "BOTH"
        // still gets its general table created.
        if (TopicMode.fromValue(mode).writesGeneral()) {
            schemaManager.createGeneralTable(body.topic());
        }
        TopicConfig tc = config.upsertTopic(body.topic(), mode, false, startFrom, body.brokerId());
        publish(tc.topic(), "created");
        // Report active=false initially — watcher will start recorders asynchronously
        return ResponseEntity.status(201).body(
                new TopicConfig(tc.topic(), tc.mode(), tc.paused(), false,
                        tc.retentionDays(), tc.startFrom(), tc.brokerId()));
    }

    @GetMapping(value = "/{topic}", produces = MediaType.APPLICATION_JSON_VALUE)
    public TopicConfig getTopic(@PathVariable String topic) throws SQLException {
        return config.findTopic(topic)
                .orElseThrow(() -> ResourceNotFoundException.topic(topic));
    }

    @PutMapping(value = "/{topic}",
                consumes = MediaType.APPLICATION_JSON_VALUE,
                produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<TopicConfig> updateTopic(
            @PathVariable String topic,
            @Valid @RequestBody UpdateTopicRequest body) throws SQLException {
        TopicConfig existing = config.findTopic(topic)
                .orElseThrow(() -> ResourceNotFoundException.topic(topic));
        // Mode may be changing from "entity_only" (no general table) to "general"/"both",
        // which needs the general cassette table just as much as createTopic() does.
        // createGeneralTable() is idempotent (CREATE TABLE IF NOT EXISTS), so it is safe
        // to call unconditionally on every mode transition into "general"/"both".
        //
        // When body.mode() is omitted (a partial update, e.g. brokerId-only), resolve
        // against the topic's EXISTING persisted mode rather than defaulting to null —
        // ConfigRepository.upsertTopic()'s TopicMode.fromValue(null) resolves to GENERAL
        // and unconditionally overwrites the stored mode, so leaving this unresolved would
        // silently downgrade an entity_only/both topic to "general" with no table created.
        String mode = body.mode() != null ? body.mode() : existing.mode().getValue();
        if (TopicMode.fromValue(mode).writesGeneral()) {
            schemaManager.createGeneralTable(topic);
        }
        TopicConfig tc = config.upsertTopic(topic, mode, existing.paused(), "latest", body.brokerId());
        publish(topic, "updated");
        return ResponseEntity.ok(tc);
    }

    @DeleteMapping("/{topic}")
    public ResponseEntity<Void> deleteTopic(@PathVariable String topic) throws SQLException {
        boolean deleted = config.deleteTopic(topic);
        if (!deleted) {
            throw ResourceNotFoundException.topic(topic);
        }
        publish(topic, "deleted");
        return ResponseEntity.noContent().build();
    }

    @PostMapping("/{topic}/pause")
    public TopicConfig pauseTopic(@PathVariable String topic) throws SQLException {
        config.findTopic(topic).orElseThrow(() -> ResourceNotFoundException.topic(topic));
        config.setPaused(topic, true);
        publish(topic, "paused");
        return config.findTopic(topic).orElseThrow(() -> ResourceNotFoundException.topic(topic));
    }

    @PutMapping(value = "/{topic}/retention",
                consumes = MediaType.APPLICATION_JSON_VALUE,
                produces = MediaType.APPLICATION_JSON_VALUE)
    public TopicConfig setRetention(
            @PathVariable String topic,
            @Valid @RequestBody SetRetentionRequest body) throws SQLException {
        config.findTopic(topic).orElseThrow(() -> ResourceNotFoundException.topic(topic));
        return config.setTopicRetentionDays(topic, body.days());
    }

    @PostMapping("/{topic}/resume")
    public TopicConfig resumeTopic(@PathVariable String topic) throws SQLException {
        config.findTopic(topic).orElseThrow(() -> ResourceNotFoundException.topic(topic));
        config.setPaused(topic, false);
        publish(topic, "resumed");
        return config.findTopic(topic).orElseThrow(() -> ResourceNotFoundException.topic(topic));
    }

    @PostMapping("/{topic}/restart")
    public ResponseEntity<RecorderStatus> restartTopic(@PathVariable String topic) throws SQLException {
        config.findTopic(topic).orElseThrow(() -> ResourceNotFoundException.topic(topic));
        // Restart is still imperative on this node; watcher reconciliation on other nodes
        // will handle their own consumers based on the unchanged catalog state.
        coordinator.restartTopic(topic);
        RecorderStatus status = coordinator.listRunning().get(topic);
        return status != null ? ResponseEntity.ok(status) : ResponseEntity.accepted().build();
    }

    @GetMapping(value = "/status", produces = MediaType.APPLICATION_JSON_VALUE)
    public Map<String, RecorderStatus> recorderStatus() {
        return coordinator.listRunning();
    }

    // -------------------------------------------------------------------------
    // Message tagging rules (spec 9.1): ordered, addressed by id. The label-addressed forms (POST upsert on an existing
    // literal messageType, DELETE …/matchers/{messageType}) are deprecated for one release, as for entity matchers.
    // -------------------------------------------------------------------------

    /** Deprecated-path WARNs: at most one per (route, topic) per this interval. */
    static final Duration DEPRECATION_WARN_INTERVAL = Duration.ofHours(1);
    private final ConcurrentMap<String, Long> lastDeprecationWarn = new ConcurrentHashMap<>();

    private static IdSource taggingSource(String raw) {
        if (raw == null) throw ValidationException.field("idSource", "is required (key, value or header)");
        try {
            return IdSource.fromValue(raw);
        } catch (IllegalArgumentException e) {
            throw ValidationException.field("idSource", "must be key, value or header (got '" + raw + "')");
        }
    }

    /** Null for null or blank; otherwise trimmed, as the repository stores labels. */
    private static String blankToNull(String s) {
        return s == null || s.isBlank() ? null : s.trim();
    }

    private static String successorLink(String topic, int id) {
        return "</v1/topics/" + UriUtils.encodePathSegment(topic, StandardCharsets.UTF_8) + "/matchers/" + id
                + ">; rel=\"successor-version\"";
    }

    private void requireTopic(String topic) throws SQLException {
        config.findTopic(topic).orElseThrow(() -> ResourceNotFoundException.topic(topic));
    }

    private void warnDeprecated(String route, String topic, String format, Object... args) {
        long now = System.nanoTime();
        boolean[] due = {false};
        lastDeprecationWarn.compute(route + '\u0000' + topic, (k, prev) -> {
            if (prev == null || now - prev >= DEPRECATION_WARN_INTERVAL.toNanos()) {
                due[0] = true;
                return now;
            }
            return prev;
        });
        if (due[0]) log.warn(format, args);
    }

    @GetMapping(value = "/{topic}/matchers", produces = MediaType.APPLICATION_JSON_VALUE)
    @Operation(summary = "The topic's tagging rules in evaluation order",
            description = "Each rule has an `id`, an `ordinal` and `labelFrom` (`literal` | `value` | `firstKey`). The "
                    + "list version is the `ETag`; send it as `If-Match` on `PUT …/matchers`.")
    public ResponseEntity<List<TopicMatcherConfig>> listMatchers(@PathVariable String topic) throws SQLException {
        ConfigRepository.VersionedTagging v = config.underConfigLock(() -> {
            requireTopic(topic);
            return config.versionedTaggingRules(topic);
        });
        return ResponseEntity.ok().eTag(v.version()).body(v.rules());
    }

    /**
     * Replaces the topic's ordered rules (also the reorder operation): an entry with an {@code id} keeps it, one without
     * gets a new one, rules left out are deleted.
     */
    @PutMapping(value = "/{topic}/matchers",
                consumes = MediaType.APPLICATION_JSON_VALUE,
                produces = MediaType.APPLICATION_JSON_VALUE)
    @Operation(operationId = "replaceTaggingRules",   // pinned: EntityController owns "replaceMatchers"
            summary = "Replace the ordered tagging rules (also reorders)",
            description = "With `If-Match: \"<version>\"` the replace is conditional: a stored list whose version differs "
                    + "answers 412 ERR_PRECONDITION_FAILED with `currentVersion`; losing to a concurrent writer answers 412 "
                    + "with `reason: \"concurrent-write\"`. Without `If-Match` it is unconditional. At most 32 rules; exact "
                    + "duplicates (same source, expression and `labelFrom`) are a 400. The new version is the `ETag`.")
    public ResponseEntity<List<TopicMatcherConfig>> replaceMatchers(
            @PathVariable String topic,
            @RequestHeader(value = "If-Match", required = false) String ifMatch,
            @RequestBody List<ReplaceTaggingRuleEntry> body) throws SQLException {
        requireTopic(topic);   // an unknown topic is a 404 before the body is validated (checked again under the lock)
        if (body.contains(null)) throw ValidationException.field("rules", "entries must not be null");
        List<TopicMatcherConfig> rules = body.stream()
                .map(e -> new TopicMatcherConfig(topic, e.id(), null, blankToNull(e.messageType()),
                        LabelFrom.fromWire(e.labelFrom()), taggingSource(e.idSource()), e.idExpression()))
                .toList();
        ConfigRepository.VersionedTagging stored = config.underConfigLock(() -> {
            requireTopic(topic);
            return config.replaceTaggingRules(topic, rules, ifMatch);
        });
        publish(topic, "updated");
        return ResponseEntity.ok().eTag(stored.version()).body(stored.rules());
    }

    /**
     * Inserts a rule at {@code position} (0-based; absent = append). Deprecated for one release: a literal
     * {@code messageType} that exactly one literal rule already has updates that rule in place instead
     * ({@code Deprecation} + {@code Link} headers, {@code position} ignored); several are a 409.
     */
    @PostMapping(value = "/{topic}/matchers",
                 consumes = MediaType.APPLICATION_JSON_VALUE,
                 produces = MediaType.APPLICATION_JSON_VALUE)
    @Operation(summary = "Insert a tagging rule",
            description = "Inserts a rule at `position` (0-based; absent = append). Deprecated for one release: a literal "
                    + "`messageType` that exactly one literal rule already has updates that rule in place and answers with "
                    + "`Deprecation: true` and a `Link` to `PATCH …/matchers/{id}`; several are a 409. Exact duplicates are "
                    + "a 400.")
    @SuppressWarnings("deprecation")
    public ResponseEntity<TaggingRuleResponse> addMatcher(
            @PathVariable String topic,
            @RequestBody AddMatcherRequest body) throws SQLException {
        requireTopic(topic);   // an unknown topic is a 404 before the body is validated (checked again under the lock)
        LabelFrom from = LabelFrom.fromWire(body.labelFrom());
        IdSource source = taggingSource(body.idSource());
        String label = blankToNull(body.messageType());
        record Added(TopicMatcherConfig rule, boolean inPlace, String listVersion) {}
        Added added = config.underConfigLock(() -> {   // decide, write and name the version in one critical section
            requireTopic(topic);
            long sameLabel = label == null || from != LabelFrom.LITERAL ? 0 : config.listTopicMatchers(topic).stream()
                    .filter(r -> r.labelFrom() == LabelFrom.LITERAL && label.equals(r.messageType())).count();
            if (sameLabel > 1) {
                throw new ConflictException("Several tagging rules of topic " + topic + " are labelled '" + label
                        + "'; address them by id");
            }
            TopicMatcherConfig stored = sameLabel == 1
                    ? config.upsertTopicMatcher(topic, label, source.getValue(), body.idExpression())
                    : config.insertTaggingRule(topic, new TopicMatcherConfig(topic, null, null, label, from, source,
                            body.idExpression()), body.position());
            return new Added(stored, sameLabel == 1, config.versionedTaggingRules(topic).version());
        });
        publish(topic, "updated");
        TaggingRuleResponse response = TaggingRuleResponse.of(added.rule(), added.listVersion());
        if (!added.inPlace()) return ResponseEntity.status(201).eTag(added.listVersion()).body(response);
        int id = added.rule().id();
        warnDeprecated("POST", topic, "Deprecated: POST /topics/{}/matchers with existing messageType '{}' updated rule {} "
                + "in place; use PATCH …/matchers/{} (the next release always inserts)", topic, label, id, id);
        return ResponseEntity.status(201).eTag(added.listVersion()).header("Deprecation", "true")
                .header("Link", successorLink(topic, id)).body(response);
    }

    /** Changes one rule in place (position and id kept); absent fields keep their value. */
    @PatchMapping(value = "/{topic}/matchers/{id}",
                  consumes = MediaType.APPLICATION_JSON_VALUE,
                  produces = MediaType.APPLICATION_JSON_VALUE)
    @Operation(operationId = "patchTaggingRule",   // pinned: EntityController owns "patchMatcher"
            summary = "Change one tagging rule in place",
            description = "Position and id are kept; absent (or null) fields keep their value. A rule that becomes "
                    + "`key`-sourced or `firstKey` without an `idExpression` drops its stored expression.")
    public ResponseEntity<TaggingRuleResponse> patchMatcher(
            @PathVariable String topic,
            @PathVariable int id,
            @RequestBody PatchTaggingRuleRequest body) throws SQLException {
        requireTopic(topic);   // an unknown topic is a 404 before the body is validated (checked again under the lock)
        LabelFrom from = body.labelFrom() == null ? null : LabelFrom.fromWire(body.labelFrom());
        IdSource source = body.idSource() == null ? null : taggingSource(body.idSource());
        TaggingRuleResponse response = config.underConfigLock(() -> {
            requireTopic(topic);
            TopicMatcherConfig updated = config.updateTaggingRule(topic, id, body.messageType(), from, source,
                    body.idExpression());
            return TaggingRuleResponse.of(updated, config.versionedTaggingRules(topic).version());
        });
        publish(topic, "updated");
        return ResponseEntity.ok().eTag(response.listVersion()).body(response);
    }

    /**
     * {@code id} is a numeric rule id; the rest are renumbered. A segment that is no rule id of the topic (non-numeric, or
     * numeric without a rule of that id) is the deprecated label form (one release): it deletes the single literal rule
     * with that label, 409 when several have it, 404 when none. An id wins over a label made of the same digits.
     */
    @DeleteMapping("/{topic}/matchers/{id}")
    @Operation(summary = "Delete a tagging rule by id",
            description = "`id` is a numeric rule id. A segment that is no rule id of the topic is the deprecated label "
                    + "form (one release): deletes the single literal rule with that label (409 if several, 404 if none) "
                    + "and answers with `Deprecation: true` and a `Link` to `DELETE …/matchers/{id}`. When a rule has the "
                    + "numeric id, the id wins over a label made of the same digits.")
    @SuppressWarnings("deprecation")
    public ResponseEntity<Void> deleteMatcher(
            @PathVariable String topic,
            @PathVariable("id") String segment) throws SQLException {
        boolean numeric = segment.matches("[0-9]{1,9}");
        record Deleted(int id, boolean byLabel, String version) {}
        Deleted deleted = config.underConfigLock(() -> {   // decide, delete and name the version in one critical section
            requireTopic(topic);
            if (numeric && config.deleteTaggingRuleById(topic, Integer.parseInt(segment))) {
                return new Deleted(Integer.parseInt(segment), false, config.versionedTaggingRules(topic).version());
            }
            List<TopicMatcherConfig> same = config.listTopicMatchers(topic).stream()
                    .filter(r -> r.labelFrom() == LabelFrom.LITERAL && segment.equals(r.messageType())).toList();
            if (same.isEmpty()) {
                throw numeric ? new ResourceNotFoundException("No tagging rule " + segment + " for topic " + topic)
                              : ResourceNotFoundException.topicMatcher(topic, segment);
            }
            config.deleteTopicMatcher(topic, segment);   // 409 when several have the label
            return new Deleted(same.getFirst().id(), true, config.versionedTaggingRules(topic).version());
        });
        publish(topic, "updated");
        if (!deleted.byLabel()) return ResponseEntity.noContent().eTag(deleted.version()).build();
        warnDeprecated("DELETE", topic, "Deprecated: DELETE /topics/{}/matchers/{} (by messageType) deleted rule {}; use "
                + "DELETE …/matchers/{}", topic, segment, deleted.id(), deleted.id());
        return ResponseEntity.noContent().eTag(deleted.version()).header("Deprecation", "true")
                .header("Link", successorLink(topic, deleted.id())).build();
    }
}
