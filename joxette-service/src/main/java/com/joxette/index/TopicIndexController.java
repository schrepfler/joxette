package com.joxette.index;

import com.joxette.api.error.ResourceNotFoundException;
import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.api.error.ValidationException;
import com.joxette.config.JoxetteProperties;
import com.joxette.config.events.ConfigEventBus;
import com.joxette.config.events.EntityConfigChanged;
import com.joxette.db.SchemaManager;
import com.joxette.management.ConfigRepository;
import com.joxette.management.EntitySourceConfig;
import com.joxette.management.EntityTypeConfig;
import com.joxette.management.IdSource;
import com.joxette.management.TopicConfig;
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
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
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
    public record IndexPlanResponse(boolean enabled, String stamp, List<IndexedFieldConfig> fields,
                                    List<EntityPlan> entities, boolean variantShredding) {}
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
            + "entity types with their matchers in order, indexed fields, the config stamp and the VARIANT probe result.")
    @GetMapping(produces = MediaType.APPLICATION_JSON_VALUE)
    public IndexPlanResponse getIndexPlan(@PathVariable String topic) throws SQLException {
        requireTopic(topic);
        TopicIndexPlan plan = router.snapshot().plan(topic);
        return new IndexPlanResponse(properties.getIndex().isEnabled(), plan.isEmpty() ? null : plan.stamp(), plan.fields(),
                plan.entities().stream().map(r -> new EntityPlan(r.entityType(), r.matchers())).toList(),
                schemaManager.isVariantShredding());
    }

    @Operation(summary = "Replace the ordered list of indexed fields (also reorders)")
    @PutMapping(value = "/fields", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public List<IndexedFieldConfig> replaceIndexFields(@PathVariable String topic, @RequestBody List<FieldRequest> body) throws SQLException {
        requireTopic(topic);
        if (body.stream().anyMatch(Objects::isNull)) {
            throw ValidationException.field("fields", "must not contain null entries");
        }
        return write(topic, body.stream().map(TopicIndexController::toField).toList());
    }

    @Operation(summary = "Add one indexed field (optional 0-based position, default: append)")
    @PostMapping(value = "/fields", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<IndexedFieldConfig> addIndexField(@PathVariable String topic, @RequestBody FieldRequest body) throws SQLException {
        requireTopic(topic);
        IndexedFieldConfig field = toField(body);
        edit(topic, list -> {
            int at = body.position() == null ? list.size() : body.position();
            if (at < 0 || at > list.size()) throw ValidationException.field("position", "must be between 0 and " + list.size());
            list.add(at, field);
        });
        return ResponseEntity.status(201).body(field);
    }

    @Operation(summary = "Change an indexed field's source or expression (its type can't change)")
    @PatchMapping(value = "/fields/{name}", consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public IndexedFieldConfig patchIndexField(@PathVariable String topic, @PathVariable String name, @RequestBody FieldPatch body)
            throws SQLException {
        requireTopic(topic);
        IndexedFieldConfig[] updated = new IndexedFieldConfig[1];
        edit(topic, list -> {
            int i = indexOf(list, name);
            if (i < 0) throw new ResourceNotFoundException("No indexed field '" + name + "' on topic " + topic);
            IndexedFieldConfig old = list.get(i);
            IdSource source = body.source() == null ? old.source() : parseSource(body.source());
            String expression = body.expression() != null ? body.expression()
                    : source == old.source() ? old.expression() : null;
            updated[0] = normalize(new IndexedFieldConfig(name, source, expression, old.type()));
            list.set(i, updated[0]);
        });
        return updated[0];
    }

    @Operation(summary = "Remove one indexed field (rows that carry it keep it)")
    @DeleteMapping("/fields/{name}")
    public ResponseEntity<Void> deleteIndexField(@PathVariable String topic, @PathVariable String name) throws SQLException {
        requireTopic(topic);
        edit(topic, list -> {
            int i = indexOf(list, name);
            if (i < 0) throw new ResourceNotFoundException("No indexed field '" + name + "' on topic " + topic);
            list.remove(i);
        });
        return ResponseEntity.noContent().build();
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

    /** Read-modify-write of the stored list under the write lock, so concurrent single-field edits never lose one. */
    private void edit(String topic, Consumer<List<IndexedFieldConfig>> change) throws SQLException {
        writeLock.lock();
        try {
            List<IndexedFieldConfig> list = new ArrayList<>(index.listFields(topic));
            change.accept(list);
            write(topic, list);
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
     * registration. The change event is published either way, so other nodes pick up the stored config.
     */
    private List<IndexedFieldConfig> write(String topic, List<IndexedFieldConfig> fields) throws SQLException {
        writeLock.lock();
        try {
            IndexValidation.Context ctx = context(topic);
            IndexValidation.validate(fields, ctx);
            index.replaceFields(topic, fields);
            try {
                router.reload();   // registers the new stamp on this node before the call returns
            } finally {
                eventBus.publishEntityConfig(new EntityConfigChanged("*", "index_fields_changed"));
            }
            List<IndexedFieldConfig> stored = index.listFields(topic);
            TopicIndexPlan plan = router.snapshot().plan(topic);
            // fields only: entity routing may change concurrently (EntityController), and a topic whose entity routing
            // can't be indexed has an empty plan, which is right when no field is stored (deleting the last one)
            if (!plan.fields().equals(stored)) {
                throw new UpstreamUnavailableException("The indexed fields of topic '" + topic + "' were stored, but its "
                        + "index plan could not be applied on this node (the plan could not be built or its config stamp "
                        + "could not be registered; see the joxette.index.plan.failures metric and the log). The topic "
                        + "records without metadata until a later reload applies it; the next config change or periodic "
                        + "reload retries.");
            }
            return stored;
        } finally {
            writeLock.unlock();
        }
    }

    /** Validation context: current fields, stamp history, entity types fed by the topic and their sibling topics. */
    IndexValidation.Context context(String topic) throws SQLException {
        List<String> history = index.listStamps(topic).stream().map(IndexConfigRepository.StampRow::config).toList();
        TopicConfig tc = config.findTopic(topic).orElseThrow(() -> ResourceNotFoundException.topic(topic));
        Set<String> types = new LinkedHashSet<>();
        Map<String, List<IndexedFieldConfig>> siblings = new LinkedHashMap<>();
        if (tc.mode().writesEntities()) {
            for (EntityTypeConfig etc : config.listEntityTypes()) {
                List<EntitySourceConfig> sources = config.listSources(etc.entityType());
                if (sources.stream().noneMatch(s -> s.topic().equals(topic))) continue;
                types.add(etc.entityType());
                for (EntitySourceConfig s : sources) {
                    // only siblings that actually write this entity table share its field types
                    if (!s.topic().equals(topic) && !siblings.containsKey(s.topic())
                            && config.findTopic(s.topic()).map(t -> t.mode().writesEntities()).orElse(false)) {
                        siblings.put(s.topic(), index.listFields(s.topic()));
                    }
                }
            }
        }
        return new IndexValidation.Context(index.listFields(topic), history, types, siblings,
                properties.getIndex().getMaxFieldsPerTopic(), properties.getIndex().getMaxMembers());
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
