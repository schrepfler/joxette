package com.joxette.index;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.joxette.api.error.ResourceNotFoundException;
import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.api.error.ValidationException;
import com.joxette.config.JoxetteProperties;
import com.joxette.config.events.ConfigEventBus;
import com.joxette.config.events.EntityConfigChanged;
import com.joxette.db.SchemaManager;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig;
import com.joxette.management.IdSource;
import com.joxette.replay.MessageRouter;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import tools.jackson.databind.json.JsonMapper;

import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/** Per-topic metadata index config (spec 6.4). Paths are under /v1 via WebConfig. */
@Tag(name = "Metadata index", description = "Indexed fields, the effective index plan and the stamp history of a topic")
@RestController
@RequestMapping("/topics/{topic}/index")
public class TopicIndexController {

    public record FieldRequest(String name, String source, String expression, String type, Integer position) {}
    public record FieldPatch(String source, String expression) {}
    public record EntityPlan(String type, List<EntitySourceConfig.MatcherConfig> matchers) {}
    /**
     * {@code fields} is this node's applied plan; {@code storedFields} the stored list {@code fieldsVersion} covers (equal
     * to {@code fields} unless this node's plan could not be applied).
     */
    public record IndexPlanResponse(boolean enabled, String stamp, List<IndexedFieldConfig> fields,
                                    List<EntityPlan> entities, boolean variantShredding,
                                    String fieldsVersion, List<IndexedFieldConfig> storedFields) {}

    /** A field as {@code POST}/{@code PATCH …/fields} answer it: the stored field and its list's new version. */
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record FieldResponse(String name, IdSource source, String expression, IndexedFieldType type, String listVersion) {
        static FieldResponse of(IndexedFieldConfig f, String listVersion) {
            return new FieldResponse(f.name(), f.source(), f.expression(), f.type(), listVersion);
        }
    }
    public record StampResponse(String stamp, Instant firstUsedAt, Map<String, Object> config) {}

    private static final JsonMapper JSON = JsonMapper.builder().build();

    private final ConfigRepository config;
    private final IndexConfigRepository index;
    private final MessageRouter router;
    private final ConfigEventBus eventBus;
    private final SchemaManager schemaManager;
    private final JoxetteProperties properties;
    /** Serializes this node's field writes: validate → store → reload → verify. */
    private final ReentrantLock writeLock = new ReentrantLock();

    public TopicIndexController(ConfigRepository config, IndexConfigRepository index, MessageRouter router,
                                ConfigEventBus eventBus, SchemaManager schemaManager, JoxetteProperties properties) {
        this.config = config;
        this.index = index;
        this.router = router;
        this.eventBus = eventBus;
        this.schemaManager = schemaManager;
        this.properties = properties;
    }

    @Operation(summary = "The topic's effective index plan", description = "What the recorder on this node applies now: "
            + "entity types with their matchers in order, indexed fields, the config stamp and the VARIANT probe result; "
            + "plus the stored field list (`storedFields`) and its version (`fieldsVersion`, the `If-Match` value for "
            + "`PUT …/fields`).")
    @GetMapping(produces = MediaType.APPLICATION_JSON_VALUE)
    public IndexPlanResponse getIndexPlan(@PathVariable String topic) throws SQLException {
        requireTopic(topic);
        TopicIndexPlan plan = router.snapshot().plan(topic);
        IndexConfigRepository.VersionedFields stored = index.versionedFields(topic);
        return new IndexPlanResponse(properties.getIndex().isEnabled(), plan.isEmpty() ? null : plan.stamp(), plan.fields(),
                plan.entities().stream().map(r -> new EntityPlan(r.entityType(), r.matchers())).toList(),
                schemaManager.isVariantShredding(), stored.version(), stored.fields());
    }

    @Operation(summary = "Replace the ordered list of indexed fields (also reorders)",
            description = "With `If-Match: \"<version>\"` (the plan's `fieldsVersion`) the replace is conditional: a stored "
                    + "list whose version differs answers 412 ERR_PRECONDITION_FAILED with `currentVersion` (checked before "
                    + "the list is validated); losing to a concurrent writer answers 412 with `reason: \"concurrent-write\"`. "
                    + "Without `If-Match` it is unconditional. The new version is the `ETag`. A 503 with "
                    + "`reason: \"stamp-not-registered\"` means the list WAS stored but this node records the topic without "
                    + "metadata until its next reload.")
    @PutMapping(value = "/fields", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<List<IndexedFieldConfig>> replaceIndexFields(@PathVariable String topic,
            @RequestHeader(value = "If-Match", required = false) String ifMatch,
            @RequestBody List<FieldRequest> body) throws SQLException {
        requireTopic(topic);
        if (body.stream().anyMatch(Objects::isNull)) {
            throw ValidationException.field("fields", "must not contain null entries");
        }
        IndexConfigRepository.VersionedFields stored =
                write(topic, body.stream().map(TopicIndexController::toField).toList(), ifMatch);
        return ResponseEntity.ok().eTag(stored.version()).body(stored.fields());
    }

    @Operation(summary = "Add one indexed field (optional 0-based position, default: append)",
            description = "Answers the field with `listVersion`, the list's new version (also the `ETag`).")
    @PostMapping(value = "/fields", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<FieldResponse> addIndexField(@PathVariable String topic, @RequestBody FieldRequest body) throws SQLException {
        requireTopic(topic);
        IndexedFieldConfig field = toField(body);
        String listVersion = edit(topic, list -> {
            int at = body.position() == null ? list.size() : body.position();
            if (at < 0 || at > list.size()) throw ValidationException.field("position", "must be between 0 and " + list.size());
            list.add(at, field);
        });
        return ResponseEntity.status(201).eTag(listVersion).body(FieldResponse.of(field, listVersion));
    }

    @Operation(summary = "Change an indexed field's source or expression (its type can't change)",
            description = "Answers the field with `listVersion`, the list's new version (also the `ETag`).")
    @PatchMapping(value = "/fields/{name}", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<FieldResponse> patchIndexField(@PathVariable String topic, @PathVariable String name,
                                                         @RequestBody FieldPatch body) throws SQLException {
        requireTopic(topic);
        IndexedFieldConfig[] updated = new IndexedFieldConfig[1];
        String listVersion = edit(topic, list -> {
            int i = indexOf(list, name);
            if (i < 0) throw new ResourceNotFoundException("No indexed field '" + name + "' on topic " + topic);
            IndexedFieldConfig old = list.get(i);
            IdSource source = body.source() == null ? old.source() : parseSource(body.source());
            String expression = body.expression() != null ? body.expression()
                    : source == old.source() ? old.expression() : null;
            updated[0] = normalize(new IndexedFieldConfig(name, source, expression, old.type()));
            list.set(i, updated[0]);
        });
        return ResponseEntity.ok().eTag(listVersion).body(FieldResponse.of(updated[0], listVersion));
    }

    @Operation(summary = "Remove one indexed field (rows that carry it keep it)",
            description = "`204` without a body; the list's new version is the `ETag`.")
    @DeleteMapping("/fields/{name}")
    public ResponseEntity<Void> deleteIndexField(@PathVariable String topic, @PathVariable String name) throws SQLException {
        requireTopic(topic);
        String listVersion = edit(topic, list -> {
            int i = indexOf(list, name);
            if (i < 0) throw new ResourceNotFoundException("No indexed field '" + name + "' on topic " + topic);
            list.remove(i);
        });
        return ResponseEntity.noContent().eTag(listVersion).build();
    }

    @Operation(summary = "The topic's config stamps, newest first, with the config each one hashes")
    @GetMapping(value = "/stamps", produces = MediaType.APPLICATION_JSON_VALUE)
    @SuppressWarnings("unchecked")
    public List<StampResponse> listIndexStamps(@PathVariable String topic) throws SQLException {
        requireTopic(topic);
        return index.listStamps(topic).stream()
                .map(s -> new StampResponse(s.stamp(), s.firstUsedAt(), (Map<String, Object>) JSON.readValue(s.config(), Map.class)))
                .toList();
    }

    // ------------------------------------------------------------------ helpers

    /**
     * Read-modify-write of the stored list under the write lock, so concurrent single-field edits never lose one. Returns
     * the new list's version, computed from the re-read inside the write's own transaction.
     */
    private String edit(String topic, Consumer<List<IndexedFieldConfig>> change) throws SQLException {
        writeLock.lock();
        try {
            List<IndexedFieldConfig> list = new ArrayList<>(index.listFields(topic));
            change.accept(list);
            return write(topic, list, null).version();
        } finally {
            writeLock.unlock();
        }
    }

    /**
     * Validates, stores, reloads this node's router and tells the other nodes. Writes are serialized per node (the lock
     * is reentrant: {@link #edit} holds it across its read) so the validation context and the verification below see
     * this write's own result, not a concurrent one's.
     *
     * <p>Since a topic whose stamp can't be registered no longer fails the reload (it routes without an index, spec 7.3),
     * the reloaded snapshot is checked: if the topic's plan doesn't carry the stored fields, the write is reported as
     * {@code 503} ({@link UpstreamUnavailableException}): the config stays stored and the next reload retries the
     * registration. The change event is published either way, so other nodes pick up the stored config. That 503
     * carries {@code reason: "stamp-not-registered"}, telling "stored, not yet live" apart from other 503s.
     *
     * <p>{@code ifMatch} (raw header, null = unconditional) is checked before validation, so a stale editor's list is
     * refused for being stale rather than judged against a stored list it never saw; the authoritative check runs again
     * inside the replace's transaction. Returns the stored list and its version, re-read in that transaction.
     */
    private IndexConfigRepository.VersionedFields write(String topic, List<IndexedFieldConfig> fields, String ifMatch)
            throws SQLException {
        writeLock.lock();
        try {
            index.requireVersion(topic, ifMatch);
            IndexValidation.Context ctx = context(topic);
            IndexValidation.validate(fields, ctx);
            IndexConfigRepository.VersionedFields stored = index.replaceFields(topic, fields, ifMatch);
            try {
                router.reload();   // registers the new stamp on this node before the call returns
            } finally {
                eventBus.publishEntityConfig(new EntityConfigChanged("*", "index_fields_changed"));
            }
            TopicIndexPlan plan = router.snapshot().plan(topic);
            // judged against what is stored now (what the reload read), not this write's own list: a defensive fresh read,
            // since writeLock already serialises this process's writers and the config database is per process
            // fields only: entity routing may change concurrently (EntityController), and a topic whose entity routing
            // can't be indexed has an empty plan, which is right when no field is stored (deleting the last one)
            if (!plan.fields().equals(index.listFields(topic))) {
                throw new UpstreamUnavailableException("The indexed fields of topic '" + topic + "' were stored, but its "
                        + "index plan could not be applied on this node (the plan could not be built or its config stamp "
                        + "could not be registered; see the joxette.index.plan.failures metric and the log). The topic "
                        + "records without metadata until a later reload applies it; the next config change or periodic "
                        + "reload retries.").withReason("stamp-not-registered");
            }
            return stored;
        } finally {
            writeLock.unlock();
        }
    }

    /** Validation context: current fields, stamp history, entity types fed by the topic and their sibling topics. */
    IndexValidation.Context context(String topic) throws SQLException {
        return IndexValidation.context(topic, config, index, properties);
    }

    public static IndexedFieldConfig toField(FieldRequest r) {
        return normalize(new IndexedFieldConfig(r.name(), parseSource(r.source()), r.expression(), IndexedFieldType.fromWire(r.type())));
    }

    private static IndexedFieldConfig normalize(IndexedFieldConfig f) {
        if (f.source() == IdSource.KEY && (f.expression() == null || f.expression().isEmpty())) {
            return new IndexedFieldConfig(f.name(), f.source(), null, f.type());
        }
        return f;
    }

    private static IdSource parseSource(String raw) {
        if (raw == null) throw ValidationException.field("source", "is required (value, header or key)");
        try {
            return IdSource.fromValue(raw);
        } catch (IllegalArgumentException e) {
            throw ValidationException.field("source", "must be value, header or key (got '" + raw + "')");
        }
    }

    private static int indexOf(List<IndexedFieldConfig> list, String name) {
        for (int i = 0; i < list.size(); i++) if (list.get(i).name().equals(name)) return i;
        return -1;
    }

    private void requireTopic(String topic) throws SQLException {
        config.findTopic(topic).orElseThrow(() -> ResourceNotFoundException.topic(topic));
    }
}
