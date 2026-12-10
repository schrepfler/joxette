package com.joxette.management;

import com.joxette.api.error.ConflictException;
import com.joxette.api.error.ResourceNotFoundException;
import com.joxette.index.EntityIndexScrubService;
import com.joxette.replay.MessageRouter;
import com.joxette.api.error.ValidationException;
import com.joxette.config.events.ConfigEventBus;
import com.joxette.config.events.EntityConfigChanged;
import com.joxette.db.SchemaManager;
import com.joxette.management.IdSource;
import com.joxette.replay.KnownEntitiesRepository;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.util.UriUtils;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Management API for entity-type configuration and source mappings.
 *
 * <p>Every mutating operation publishes an {@link EntityConfigChanged} event.
 * The {@link com.joxette.recording.EntityConfigWatcher} on every node receives it
 * and reloads the local {@link com.joxette.replay.MessageRouter} routing tables
 * immediately — no direct router reload needed here.
 *
 * <pre>
 * GET    /entities                      list all entity types
 * POST   /entities                      create entity type (creates DuckDB table)
 * GET    /entities/{type}               get entity type config
 * PUT    /entities/{type}               update bucket count
 * DELETE /entities/{type}               delete entity type and drop its table
 * GET    /entities/{type}/sources       list source-topic mappings
 * POST   /entities/{type}/sources       add / update a source-topic mapping
 * DELETE /entities/{type}/sources/{t}   remove a source-topic mapping
 * GET    /entities/{type}/sources/{t}/matchers        the ordered list and its version (ETag)
 * PUT    /entities/{type}/sources/{t}/matchers        replace the ordered matcher list (also reorders; If-Match)
 * POST   /entities/{type}/sources/{t}/matchers        insert a matcher (optional position; default append)
 * PATCH  /entities/{type}/sources/{t}/matchers/{id}   change one matcher in place
 * DELETE /entities/{type}/sources/{t}/matchers/{id}   delete one matcher (a non-numeric label: deprecated)
 * </pre>
 */
@RestController
@RequestMapping("/entities")
public class EntityController {

    private static final Logger log = LoggerFactory.getLogger(EntityController.class);

    private final ConfigRepository config;
    private final SchemaManager schemaManager;
    private final ConfigEventBus eventBus;
    private final KnownEntitiesRepository knownEntities;
    private final Connection duckDB;
    /** Scrubs the general rows' index of a deleted type before its table is dropped (spec 8.3). */
    private final EntityIndexScrubService indexScrub;
    /** Reloaded on this node before the scrub of a deleted type, so local recorders stop naming it first. */
    private final MessageRouter router;

    public record CreateEntityRequest(@NotBlank String type, int buckets) {}
    public record UpdateEntityRequest(int buckets) {}
    public record AddSourceRequest(
            @NotBlank String topic,
            String mode,
            List<EntitySourceConfig.MatcherConfig> matchers
    ) {}
    public record SetRetentionRequest(Integer days) {}
    /** {@code messageType} is optional (a label); {@code position} is 0-based, absent = append. */
    // Schema name differs from TopicController.AddMatcherRequest, which would otherwise shadow this one in the OpenAPI doc.
    @Schema(name = "AddEntityMatcherRequest")
    public record AddMatcherRequest(String messageType, String idSource, String idExpression, Integer position) {}
    /** One entry of the full ordered list for {@code PUT …/matchers}: with an {@code id} it keeps that matcher. */
    public record ReplaceMatcherEntry(Integer id, String messageType, String idSource, String idExpression) {}
    /** Absent fields keep their value; an empty {@code messageType} clears the label. */
    public record PatchMatcherRequest(String messageType, String idSource, String idExpression) {}

    /**
     * {@code duckDB} is the same singleton {@link Connection} bean injected into
     * {@link ConfigRepository} and (transitively, via jOOQ's {@code DSLContext}) into
     * {@link KnownEntitiesRepository} — see {@code DuckDBConfig}. Injecting it here too
     * (mirroring {@code CassetteLifecycleService}) lets {@link #updateEntityType} wrap
     * its guard-check-then-write sequence in a single {@code synchronized(duckDB)} block,
     * closing the race where a concurrent {@code known_entities} insert for the same
     * entity type could land between the count check and the bucket-count write.
     */
    public EntityController(ConfigRepository config, SchemaManager schemaManager,
                            ConfigEventBus eventBus, KnownEntitiesRepository knownEntities,
                            Connection duckDB, EntityIndexScrubService indexScrub, MessageRouter router) {
        this.indexScrub    = indexScrub;
        this.router        = router;
        this.config        = config;
        this.schemaManager = schemaManager;
        this.eventBus      = eventBus;
        this.knownEntities = knownEntities;
        this.duckDB        = duckDB;
    }

    private void publish(String entityType, String changeType) {
        eventBus.publishEntityConfig(new EntityConfigChanged(entityType, changeType));
    }

    @GetMapping(produces = MediaType.APPLICATION_JSON_VALUE)
    public List<EntityTypeConfig> listEntityTypes() throws SQLException {
        return config.listEntityTypes();
    }

    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE,
                 produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<EntityTypeConfig> createEntityType(
            @Valid @RequestBody CreateEntityRequest body) throws SQLException {
        SchemaManager.validateEntityType(body.type());
        if (config.findEntityType(body.type()).isPresent()) {
            throw ConflictException.entityTypeAlreadyExists(body.type());
        }
        int buckets = body.buckets() > 0 ? body.buckets() : 256;
        // createEntityTable() wraps its CREATE TABLE DDL in synchronized(conn) against
        // duckLakeManager.getConnection() — the identical Connection instance injected
        // here as duckDB (see DuckDBConfig) — so this DDL can never run concurrently
        // with, e.g., CassetteLifecycleService.rebuildKnownEntities()'s long-held lock.
        schemaManager.createEntityTable(body.type());
        EntityTypeConfig etc = config.upsertEntityType(body.type(), buckets);
        publish(body.type(), "created");
        return ResponseEntity.status(201).body(etc);
    }

    @GetMapping(value = "/{type}", produces = MediaType.APPLICATION_JSON_VALUE)
    public EntityTypeConfig getEntityType(@PathVariable String type) throws SQLException {
        return config.findEntityType(type)
                .orElseThrow(() -> ResourceNotFoundException.entityType(type));
    }

    @PutMapping(value = "/{type}",
                consumes = MediaType.APPLICATION_JSON_VALUE,
                produces = MediaType.APPLICATION_JSON_VALUE)
    public EntityTypeConfig updateEntityType(
            @PathVariable String type,
            @Valid @RequestBody UpdateEntityRequest body) throws SQLException {
        // The guard (countByType) and the conditional write (upsertEntityType) must be
        // atomic as a whole, not just individually synchronized: without a single lock
        // spanning both calls, the recording pipeline's write path could insert the
        // first known_entities row for `type` (via TopicRecorder -> KnownEntitiesRepository
        // .upsertBatch, on the drain/consumer thread) in the gap between the count check
        // returning 0 and the bucket-count write committing, silently reproducing the
        // bucket-desync bug this guard exists to prevent. findEntityType, countByType, and
        // upsertEntityType each still take synchronized(duckDB) internally — reentrant on
        // the same monitor, so nesting them inside this outer block is safe, not a
        // deadlock risk. knownEntities.upsertBatch() also takes this same lock (see
        // KnownEntitiesRepository), which is what makes this block actually exclude it.
        EntityTypeConfig updated;
        synchronized (duckDB) {
            EntityTypeConfig existing = config.findEntityType(type)
                    .orElseThrow(() -> ResourceNotFoundException.entityType(type));
            if (body.buckets() != existing.buckets() && knownEntities.countByType(type) > 0) {
                throw ConflictException.bucketCountChangeRejected(type, existing.buckets(), body.buckets());
            }
            updated = config.upsertEntityType(type, body.buckets());
        }
        publish(type, "updated");
        return updated;
    }

    @PutMapping(value = "/{type}/retention",
                consumes = MediaType.APPLICATION_JSON_VALUE,
                produces = MediaType.APPLICATION_JSON_VALUE)
    public EntityTypeConfig setRetention(
            @PathVariable String type,
            @Valid @RequestBody SetRetentionRequest body) throws SQLException {
        config.findEntityType(type).orElseThrow(() -> ResourceNotFoundException.entityType(type));
        return config.setEntityRetentionDays(type, body.days());
    }

    /**
     * Deletes the type's config and drops its table. Spec 8.3: the general rows whose index names the type must not
     * outlive it (a type recreated under the same name would match stale ids), so, in this order:
     * <ol>
     *   <li>the config is deleted and the change published;</li>
     *   <li>this node's router is reloaded: from then on its recorders no longer route to the type;</li>
     *   <li>every general row naming the type gets {@code metadata = NULL} (no time bound; the topics of its entity rows
     *       and of its mappings), under compaction's locks, which stay held through the DROP
     *       ({@link EntityIndexScrubService#scrubThenDrop}).</li>
     * </ol>
     * Remaining window: batches routed before the reload but still in the write channel, and catalog-mode peers that
     * reload on their own schedule, can write general rows naming the type after the scrub. Those rows name an id no
     * entity table has (like a quarantined partial write) until a repeat delete (idempotent while the table exists or
     * the config does) or a recreate-then-delete clears them.
     *
     * <p>Idempotent: 404 only when neither the config nor the table exists, so a delete that failed with 409 after its
     * config was removed can be repeated; that repeat scrubs every general table with VARIANT metadata (the mappings
     * are gone, and the entity table may be empty while quarantined or in-flight writes still name the type).
     */
    @DeleteMapping("/{type}")
    @Operation(summary = "Delete an entity type",
            description = "Deletes the entity type's config, then clears the metadata index on every general row naming "
                    + "the type and drops its entity table (recorded entity data is deleted). Repeatable until the table "
                    + "is gone.")
    @io.swagger.v3.oas.annotations.responses.ApiResponses({
        @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "204", description = "Deleted"),
        @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "400",
            description = "Invalid entity type name (must match `[a-z][a-z0-9_]*`) (ERR_VALIDATION)",
            content = @io.swagger.v3.oas.annotations.media.Content(mediaType = "application/problem+json",
                schema = @Schema(type = "object"))),
        @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "404",
            description = "No such entity type (neither its config nor its table exists) (ERR_NOT_FOUND)",
            content = @io.swagger.v3.oas.annotations.media.Content(mediaType = "application/problem+json",
                schema = @Schema(type = "object"))),
        @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "409",
            description = "Compaction holds the entity type or a general table whose index must be cleared, or the "
                    + "clearing kept conflicting with concurrent writes (ERR_CONFLICT). The table and index are "
                    + "unchanged; the config may already be deleted. Retry the DELETE.",
            content = @io.swagger.v3.oas.annotations.media.Content(mediaType = "application/problem+json",
                schema = @Schema(type = "object")))
    })
    public ResponseEntity<Void> deleteEntityType(@PathVariable String type) throws SQLException {
        SchemaManager.validateEntityType(type);
        boolean configured = config.findEntityType(type).isPresent();
        if (!configured && !indexScrub.entityTableExists(type)) {
            throw ResourceNotFoundException.entityType(type);
        }
        List<String> mappedTopics = configured
                ? config.listSources(type).stream().map(EntitySourceConfig::topic).toList() : List.of();
        if (configured) {
            config.deleteEntityType(type);
            publish(type, "deleted");
        }
        router.reload();
        // dropEntityTable() wraps its DROP TABLE DDL in synchronized(conn) against the shared duckDB connection
        // a repeat after the config is gone (an earlier 409) has lost the mappings, and its entity table may be empty
        // while general rows still name the type: scrub every general table then
        indexScrub.scrubThenDrop(type, mappedTopics, !configured, () -> schemaManager.dropEntityTable(type));
        return ResponseEntity.noContent().build();
    }

    // -------------------------------------------------------------------------
    // Source mappings
    // -------------------------------------------------------------------------

    @GetMapping(value = "/{type}/sources", produces = MediaType.APPLICATION_JSON_VALUE)
    public List<EntitySourceConfig> listSources(@PathVariable String type) throws SQLException {
        config.findEntityType(type).orElseThrow(() -> ResourceNotFoundException.entityType(type));
        return config.listSources(type);
    }

    @PostMapping(value = "/{type}/sources",
                 consumes = MediaType.APPLICATION_JSON_VALUE,
                 produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<EntitySourceConfig> addSource(
            @PathVariable String type,
            @Valid @RequestBody AddSourceRequest body) throws SQLException {
        config.findEntityType(type).orElseThrow(() -> ResourceNotFoundException.entityType(type));
        EntitySourceConfig src = config.upsertSource(type, body.topic(), body.mode(), body.matchers());
        publish(type, "source_added");
        return ResponseEntity.status(201).body(src);
    }

    @DeleteMapping("/{type}/sources/{topic}")
    public ResponseEntity<Void> deleteSource(
            @PathVariable String type,
            @PathVariable String topic) throws SQLException {
        boolean deleted = config.deleteSource(type, topic);
        if (!deleted) {
            throw ResourceNotFoundException.entitySource(type, topic);
        }
        publish(type, "source_deleted");
        return ResponseEntity.noContent().build();
    }

    // -------------------------------------------------------------------------
    // Ordered matchers of one source mapping, addressed by id (spec 4.4). The label-addressed forms (POST upsert on an
    // existing messageType, DELETE …/matchers/{messageType}) are deprecated for one release (spec 4.6).
    // -------------------------------------------------------------------------

    /** Deprecated-path WARNs: at most one per (route, type, topic) per this interval. */
    static final Duration DEPRECATION_WARN_INTERVAL = Duration.ofHours(1);
    private final ConcurrentMap<String, Long> lastDeprecationWarn = new ConcurrentHashMap<>();

    private static IdSource parseSource(String raw) {
        if (raw == null) return null;
        try {
            return IdSource.fromValue(raw);
        } catch (IllegalArgumentException e) {
            throw ValidationException.field("idSource", "must be key, value or header (got '" + raw + "')");
        }
    }

    private static String matcherPath(String type, String topic, int id) {
        return "/v1/entities/" + UriUtils.encodePathSegment(type, StandardCharsets.UTF_8) + "/sources/"
                + UriUtils.encodePathSegment(topic, StandardCharsets.UTF_8) + "/matchers/" + id;
    }

    private static String successorLink(String type, String topic, int id) {
        return "<" + matcherPath(type, topic, id) + ">; rel=\"successor-version\"";
    }

    private void requireSource(String type, String topic) throws SQLException {
        config.findEntityType(type).orElseThrow(() -> ResourceNotFoundException.entityType(type));
        if (config.listSources(type).stream().noneMatch(s -> s.topic().equals(topic))) {
            throw ResourceNotFoundException.entitySource(type, topic);
        }
    }

    private List<EntitySourceConfig.MatcherConfig> withLabel(String type, String topic, String label) throws SQLException {
        return config.listMatchers(type, topic).stream().filter(m -> label.equals(m.messageType())).toList();
    }

    private void warnDeprecated(String route, String type, String topic, String format, Object... args) {
        long now = System.nanoTime();
        boolean[] due = {false};
        lastDeprecationWarn.compute(route + '\u0000' + type + '\u0000' + topic, (k, prev) -> {
            if (prev == null || now - prev >= DEPRECATION_WARN_INTERVAL.toNanos()) {
                due[0] = true;
                return now;
            }
            return prev;
        });
        if (due[0]) log.warn(format, args);
    }

    @GetMapping(value = "/{type}/sources/{topic}/matchers", produces = MediaType.APPLICATION_JSON_VALUE)
    @Operation(summary = "The pair's ordered matchers with their list version",
            description = "`{version, matchers}`; the version is also the `ETag`. Send it as `If-Match` on `PUT …/matchers`.")
    public ResponseEntity<ConfigRepository.VersionedMatchers> getMatchers(@PathVariable String type,
                                                                          @PathVariable String topic) throws SQLException {
        ConfigRepository.VersionedMatchers v;
        synchronized (duckDB) {
            requireSource(type, topic);
            v = config.versionedMatchers(type, topic);
        }
        return ResponseEntity.ok().eTag(v.version()).body(v);
    }

    /**
     * Replaces the pair's ordered list (also the reorder operation): an entry with an {@code id} keeps it, one without
     * gets a new one, matchers left out are deleted. The whole list is validated, so exact duplicates kept from before
     * validation must be removed in the same call (the 400 names the colliding entries).
     */
    @PutMapping(value = "/{type}/sources/{topic}/matchers",
                consumes = MediaType.APPLICATION_JSON_VALUE,
                produces = MediaType.APPLICATION_JSON_VALUE)
    @Operation(summary = "Replace the ordered matcher list (also reorders)",
            description = "With `If-Match: \"<version>\"` the replace is conditional: a stored list whose version differs "
                    + "answers 412 ERR_PRECONDITION_FAILED with `currentVersion`; losing to a concurrent writer answers 412 "
                    + "with `reason: \"concurrent-write\"`. Without `If-Match` it is unconditional. The new version is the "
                    + "`ETag`.")
    public ResponseEntity<List<EntitySourceConfig.MatcherConfig>> replaceMatchers(
            @PathVariable String type,
            @PathVariable String topic,
            @RequestHeader(value = "If-Match", required = false) String ifMatch,
            @RequestBody List<ReplaceMatcherEntry> body) throws SQLException {
        if (body.contains(null)) throw ValidationException.field("matchers", "entries must not be null");
        List<EntitySourceConfig.MatcherConfig> list = body.stream()
                .map(e -> new EntitySourceConfig.MatcherConfig(e.id(), null, e.messageType(), parseSource(e.idSource()),
                        e.idExpression()))
                .toList();
        ConfigRepository.VersionedMatchers stored;
        synchronized (duckDB) {
            requireSource(type, topic);
            stored = config.replaceMatchers(type, topic, list, ifMatch);
        }
        publish(type, "source_updated");
        return ResponseEntity.ok().eTag(stored.version()).body(stored.matchers());
    }

    /**
     * Inserts a matcher at {@code position} (0-based; absent = append). Deprecated for one release: a
     * {@code messageType} that exactly one matcher of the pair already has updates that matcher in place instead
     * ({@code Deprecation} + {@code Link} headers, {@code position} ignored); several are a 409.
     */
    @PostMapping(value = "/{type}/sources/{topic}/matchers",
                 consumes = MediaType.APPLICATION_JSON_VALUE,
                 produces = MediaType.APPLICATION_JSON_VALUE)
    @Operation(operationId = "addMatcher_1",   // pinned: the generated id it had before; keeps TopicController's "addMatcher"
            description = "Inserts a matcher at `position` (0-based; absent = append). Deprecated for one release: a "
                    + "`messageType` that exactly one matcher already has updates that matcher in place and answers with "
                    + "`Deprecation: true` and a `Link` to `PATCH …/matchers/{id}`; several are a 409.")
    @SuppressWarnings("deprecation")
    public ResponseEntity<MatcherResponse> addMatcher(
            @PathVariable String type,
            @PathVariable String topic,
            @RequestBody AddMatcherRequest body) throws SQLException {
        config.findEntityType(type).orElseThrow(() -> ResourceNotFoundException.entityType(type));
        IdSource source = parseSource(body.idSource());
        String label = body.messageType() == null || body.messageType().isBlank() ? null : body.messageType();
        EntitySourceConfig.MatcherConfig requested = new EntitySourceConfig.MatcherConfig(label, source, body.idExpression());
        boolean inPlace;
        EntitySourceConfig.MatcherConfig stored;
        String listVersion;
        synchronized (duckDB) {   // the version read in the same critical section as the write
            List<EntitySourceConfig.MatcherConfig> same = label == null ? List.of() : withLabel(type, topic, label);
            if (same.size() > 1) {
                throw new ConflictException("Several matchers of " + type + "/" + topic + " are labelled '" + label
                        + "'; address them by id");
            }
            inPlace = same.size() == 1;
            stored = inPlace ? config.addEntityMatcher(type, topic, requested)
                             : config.insertMatcher(type, topic, requested, body.position());
            listVersion = config.versionedMatchers(type, topic).version();
        }
        if (!inPlace) {
            publish(type, "source_added");
            return ResponseEntity.status(201).eTag(listVersion).body(MatcherResponse.of(stored, listVersion));
        }
        int id = stored.id();
        warnDeprecated("POST", type, topic, "Deprecated: POST …/matchers with existing messageType '{}' updated matcher "
                + "{} of {}/{} in place; use PATCH …/matchers/{} (the next release always inserts)",
                label, id, type, topic, id);
        publish(type, "source_updated");
        return ResponseEntity.status(201).eTag(listVersion).header("Deprecation", "true")
                .header("Link", successorLink(type, topic, id)).body(MatcherResponse.of(stored, listVersion));
    }

    /** Changes one matcher in place (position and id kept); absent fields keep their value, {@code ""} clears the label. */
    @PatchMapping(value = "/{type}/sources/{topic}/matchers/{id}",
                  consumes = MediaType.APPLICATION_JSON_VALUE,
                  produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<MatcherResponse> patchMatcher(
            @PathVariable String type,
            @PathVariable String topic,
            @PathVariable int id,
            @RequestBody PatchMatcherRequest body) throws SQLException {
        config.findEntityType(type).orElseThrow(() -> ResourceNotFoundException.entityType(type));
        EntitySourceConfig.MatcherConfig updated;
        String listVersion;
        synchronized (duckDB) {   // the version read in the same critical section as the write
            updated = config.updateMatcher(type, topic, id, body.messageType(), parseSource(body.idSource()),
                    body.idExpression());
            listVersion = config.versionedMatchers(type, topic).version();
        }
        publish(type, "source_updated");
        return ResponseEntity.ok().eTag(listVersion).body(MatcherResponse.of(updated, listVersion));
    }

    /**
     * {@code id} is a numeric matcher id; the rest are renumbered. A segment that is no matcher id of the pair
     * (non-numeric, or numeric without a matcher of that id) is the deprecated label form (one release): it deletes the
     * single matcher with that {@code messageType}, 409 when several have it, 404 when none. An id wins over a label made
     * of the same digits.
     */
    @DeleteMapping("/{type}/sources/{topic}/matchers/{id}")
    @Operation(operationId = "deleteMatcher_1",   // pinned: the generated id it had before
            description = "`id` is a numeric matcher id. A segment that is no matcher id of the pair is the deprecated "
                    + "label form (one release): deletes the single matcher with that `messageType` (409 if several, 404 "
                    + "if none) and answers with `Deprecation: true` and a `Link` to `DELETE …/matchers/{id}`. When a "
                    + "matcher has the numeric id, the id wins over a label made of the same digits.")
    @SuppressWarnings("deprecation")
    public ResponseEntity<Void> deleteMatcher(
            @PathVariable String type,
            @PathVariable String topic,
            @PathVariable("id") String segment) throws SQLException {
        boolean numeric = segment.matches("[0-9]{1,9}");
        int id;
        boolean byLabel;
        String version;
        synchronized (duckDB) {   // decide, delete and name the version in one critical section
            if (numeric && config.deleteMatcherById(type, topic, Integer.parseInt(segment))) {
                id = Integer.parseInt(segment);
                byLabel = false;
            } else {
                List<EntitySourceConfig.MatcherConfig> same = withLabel(type, topic, segment);
                if (same.isEmpty()) {
                    throw numeric ? new ResourceNotFoundException("No matcher " + segment + " for " + type + "/" + topic)
                                  : ResourceNotFoundException.entityMatcher(type, topic, segment);
                }
                id = same.getFirst().id();
                config.deleteEntityMatcher(type, topic, segment);   // 409 when several have the label
                byLabel = true;
            }
            version = config.versionedMatchers(type, topic).version();
        }
        publish(type, "source_deleted");
        if (!byLabel) return ResponseEntity.noContent().eTag(version).build();
        warnDeprecated("DELETE", type, topic, "Deprecated: DELETE …/matchers/{} (by messageType) deleted matcher {} of "
                + "{}/{}; use DELETE …/matchers/{}", segment, id, type, topic, id);
        return ResponseEntity.noContent().eTag(version).header("Deprecation", "true")
                .header("Link", successorLink(type, topic, id)).build();
    }
}
