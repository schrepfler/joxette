# Stream Timeline Grouping (Sub-project 1b) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Entity lanes (`entity:<type>`), an entity type timeline (every entity of one type), stacked timelines sharing one window, Alt-drag a lane out into a new timeline, autocomplete for entity IDs, JSON paths and values, and a remembered grouping per source.

**Architecture:** The backend gains one dimension kind (`ENTITY`) that switches a topics source's rows to the entity table, plus two bounded read endpoints (`/timeline/fields`, `/timeline/values`) on the existing `StreamQueryExecutor`. The UI keeps `StreamTimeline` as the panel component: its URL state becomes panel-prefixed (`p0.` … `p5.`), the window controls and view history move to a shared component and store, and a new `StreamTimelinePage` stacks panels on `/timeline`. Pure functions carry every rule worth testing (URL panels, remembered grouping, the split mapping); the React layers only wire them.

**Tech Stack:** Java 25, Spring Boot 4, DuckDB/DuckLake JDBC, Jackson 3 (`tools.jackson`), JUnit 5 + AssertJ + Mockito; React 19, TypeScript, TanStack Router/Query/Store, `@atlaskit/pragmatic-drag-and-drop`, Vitest + Testing Library, Playwright.

**Spec:** `docs/superpowers/specs/2026-12-06-stream-timeline-grouping-design.md` (with the planning corrections recorded in it).

## Global Constraints

- JDK: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal`; run Maven as `mvn`, never `mvnw`.
- UI: `pnpm` only (never `npm`); never commit `package-lock.json`, `ui/tsconfig.tsbuildinfo`, `test-results`, `playwright-report`.
- Never commit `claude-session.txt`, `claude_session.txt` or `docs/superpowers/plans/2026-12-06-otel-telemetry-deploy.md`.
- Commit messages end with exactly:
  ```
  Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
  Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4
  ```
- Java tests: `@ParameterizedTest` over repeated `@Test`s; Awaitility, never `Thread.sleep`, for async assertions.
- Every value from a request is a bound parameter. SQL text may only contain identifiers built from validated topic names (`SchemaManager.normalize`) and entity types matching `[a-z][a-z0-9_]{0,63}`.
- Every timeline read runs on a `StreamQueryExecutor` (a `duplicate()` connection, 10 s budget, 503 on timeout), never on the shared connection.
- Limits (verbatim from the spec):
  - `/timeline/fields`: `sample` default 2000, max 5000; paths at most depth 6 and 200 paths; `distinct` capped at 1000; up to 5 `sampleValues`; "low cardinality" means `distinct <= 50`.
  - `/timeline/values`: `limit` default 50, max 200; `prefix` is a case-sensitive prefix, bound as a parameter.
  - At most 6 panels.
  - Alt-drag preview: a lane bitmap at most 480 × 64 CSS px, `opacity: 0.6`, soft shadow, theme-aware.
  - Combobox debounce 200 ms.
  - `localStorage` key `joxette.timeline.grouping.<sourceKey>`; `sourceKey` is the sorted topic list joined by `,`, or `entity:<type>`.
- URL: panel params are `p<i>.src`, `p<i>.lanes`, `p<i>.colour`, `p<i>.f`, `p<i>.pin`, `p<i>.hide`, `p<i>.ord`, `p<i>.lc`, `p<i>.sel`. Legacy unprefixed params are read as panel 0 when no prefixed param exists. Writes are always prefixed. Every segment the module does not own is kept byte-for-byte.
- Error responses: `ValidationException` → 400 `ERR_VALIDATION`; `ResourceNotFoundException` → 404; executor timeout → 503 `ERR_UPSTREAM_UNAVAILABLE` (existing `GlobalExceptionHandler`).
- Pre-existing, not to fix here: `StreamServiceTest.pagesEventsWithACursorAndAttributesEntities` fails when run alone (cursor signing key installed by another test); `ui/e2e/telemetry-metrics.e2e.ts:283` is flaky.

## Test commands

- One backend class: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='StreamQueryTest' -Dsurefire.failIfNoSpecifiedTests=false`
- All timeline backend tests: same with `-Dtest='com.joxette.timeline.**'`
- OpenAPI regeneration (writes `docs/openapi.json`): `JAVA_HOME=… mvn -q -pl joxette-service verify -Dit.test=SpringDocIT -Dtest='com.joxette.timeline.**' -Dsurefire.failIfNoSpecifiedTests=false -Dfailsafe.failIfNoSpecifiedTests=false`
- UI unit: `cd ui && pnpm exec vitest run <path>`; all: `pnpm exec vitest run`; types: `pnpm exec tsc -b && rm -f tsconfig.tsbuildinfo`
- UI e2e (mocked, port 5179): `cd ui && pnpm exec playwright test e2e/stream-timeline.e2e.ts`

## File structure

Backend (`joxette-service/src/main/java/com/joxette/timeline/`):

| File | Change | Responsibility |
|---|---|---|
| `StreamDimension.java` | modify | `Kind.ENTITY`, `entity:<type>` parsing and wire form |
| `StreamFilter.java` | modify | `entity:<type>:<id>` filter keys |
| `StreamQuery.java` | modify | same-type check; `entityDimensionType()`, `entityFilterTypes()` |
| `StreamLimits.java` | modify | `ENTITY_TYPE` pattern; fields/values limits |
| `ResolvedSource.java` | modify | `EntityLanes`, `filterBuckets` |
| `StreamCatalog.java` | modify | validates entity dimensions, resolves filter bucket counts |
| `StreamSql.java` | modify | entity-table source, entity hide filters, dedup key, `unattributed`, `fieldsSample`, `values` |
| `StreamService.java` | modify | entity on events, `unattributed` on density, `fields`, `values` |
| `DensityResponse.java` | modify | `unattributed` |
| `EntityAttributor.java` | modify | `attributeAll` |
| `EventValues.java` | modify | `Fields.entities`, `ENTITY` value |
| `StreamFollowService.java` | modify | entity values on live events |
| `JsonFieldSampler.java` | create | walks sampled JSON values into path statistics |
| `FieldPath.java`, `FieldsResponse.java`, `ValueCount.java`, `ValuesResponse.java` | create | DTOs |
| `StreamTimelineController.java` | modify | `GET /fields`, `GET /values`, `entityType=` |
| `StreamSource.java` | modify | `EntityType` source (Task 13) |
| `recording/CassetteRecordingBus.java` | modify | type-wide entity subscription (Task 13) |

UI (`ui/src/`):

| File | Change | Responsibility |
|---|---|---|
| `api/streamTimeline.ts` | modify | `entity:` dimensions, `unattributed`, `fields()`, `values()` |
| `components/stream/streamUrlState.ts` | modify | panel-prefixed parse and write |
| `components/stream/streamPanels.ts` | create | add, remove and move panels (pure) |
| `hooks/useStreamUrlState.ts` | modify | `useStreamUrlState(panel)`, `usePanelsUrlState()` |
| `components/stream/streamGrouping.ts` | create | remembered grouping and first-visit default (pure + storage) |
| `hooks/useStreamGrouping.ts` | create | resolves a panel's lanes and colour, owns the fields query |
| `components/stream/StreamCombobox.tsx` | create | ARIA combobox with debounced, cached suggestions |
| `components/stream/streamSuggest.ts` | create | suggestion fetchers for paths, values and entity IDs |
| `components/stream/StreamToolbar.tsx` | modify | entity options, combobox inputs, `windowControls` slot |
| `components/stream/StreamWindowControls.tsx` | create | Back, Fit (across sources), time window bar |
| `stores/streamViewHistory.ts` | create | shared Back history |
| `stores/streamHover.ts` | create | shared crosshair time |
| `components/stream/StreamCanvas.tsx` | modify | shared crosshair; lane snapshot for the drag preview |
| `components/stream/StreamLanes.tsx` | modify | Alt-drag split source and preview; pin-a-lane combobox |
| `components/stream/streamSplit.ts` | create | the new panel for a dragged lane (pure) |
| `components/stream/StreamTimeline.tsx` | modify | `panel`, `windowControls`, `header`, `split` props; grouping hook; unattributed note |
| `components/stream/StreamTimelinePage.tsx` | create | stacked panels, shared bar, split drop zone |
| `routes/timeline.tsx` | modify | renders `StreamTimelinePage` |
| `routes/entities/$entityType/timeline.tsx` | create | entity type timeline page (Task 14) |
| `hooks/useStreamData.ts` | modify | sums `unattributed` |
| `components/stream/stream.css` | modify | panel header, drop zone, combobox, drag preview |

---

### Task 1: The `entity:<type>` dimension and filter key

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/timeline/StreamLimits.java`
- Modify: `joxette-service/src/main/java/com/joxette/timeline/StreamDimension.java`
- Modify: `joxette-service/src/main/java/com/joxette/timeline/StreamFilter.java`
- Modify: `joxette-service/src/main/java/com/joxette/timeline/StreamQuery.java`
- Test: `joxette-service/src/test/java/com/joxette/timeline/StreamQueryTest.java`

**Interfaces:**
- Produces: `StreamDimension.Kind.ENTITY` (its `arg` is the entity type); `StreamDimension.wire()` → `"entity:<type>"`; `StreamLimits.ENTITY_TYPE` (`Pattern`); `StreamQuery.entityDimensionType()` → `String` or `null`; `StreamQuery.entityFilterTypes()` → `List<String>` (distinct, in order, hide filters only).

- [ ] **Step 1: Write the failing tests** (append to `StreamQueryTest`)

```java
    @ParameterizedTest
    @CsvSource({
            "entity:fixture, fixture",
            "entity:order_v2, order_v2",
    })
    void parsesEntityDimensions(String raw, String type) {
        StreamDimension d = StreamDimension.lane(raw, "lanesBy");
        assertThat(d.kind()).isEqualTo(StreamDimension.Kind.ENTITY);
        assertThat(d.arg()).isEqualTo(type);
        assertThat(d.wire()).isEqualTo(raw);
    }

    @ParameterizedTest
    @ValueSource(strings = {"entity:", "entity:Fixture", "entity:a-b", "entity:x;drop", "entity:1abc"})
    void rejectsBadEntityTypes(String raw) {
        assertThatThrownBy(() -> StreamDimension.lane(raw, "lanesBy"))
                .isInstanceOf(ValidationException.class).hasMessageContaining("entity type");
    }

    @Test
    void parsesAnEntityFilterWhoseIdContainsColons() {
        StreamFilter f = StreamFilter.parse("hide:entity:fixture:12:34");
        assertThat(f.key()).isEqualTo(new StreamDimension(StreamDimension.Kind.ENTITY, "fixture"));
        assertThat(f.value()).isEqualTo("12:34");
    }

    @Test
    void entityLanesAndColourMustNameTheSameType() {
        assertThatThrownBy(() -> StreamQuery.of("t", null, "entity:fixture", "entity:order", null, null, T0, T1))
                .isInstanceOf(ValidationException.class).hasMessageContaining("same entity type");
        StreamQuery q = StreamQuery.of("t", null, "topic", "entity:order", new String[]{"hide:entity:fixture:1", "hide:entity:fixture:2",
                "dim:entity:sport:3", "hide:entity:order:4"}, null, T0, T1);
        assertThat(q.entityDimensionType()).isEqualTo("order");
        assertThat(q.entityFilterTypes()).containsExactly("fixture", "order");
        assertThat(StreamQuery.of("t", null, "topic", null, null, null, T0, T1).entityDimensionType()).isNull();
    }
```

Add any missing imports (`org.junit.jupiter.params.provider.ValueSource`). If the class has no `T0`/`T1`, add `static final Instant T0 = Instant.parse("2026-12-06T10:00:00Z"), T1 = Instant.parse("2026-12-06T11:00:00Z");`.

- [ ] **Step 2: Run them to verify they fail**

Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest='StreamQueryTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: compilation failure (`ENTITY`, `entityDimensionType` unknown).

- [ ] **Step 3: Implement**

`StreamLimits.java`, next to `HEADER_KEY`:

```java
    /** Entity types usable in a dimension; they name tables (lake.main.entity_<type>), so the pattern is strict. */
    public static final Pattern ENTITY_TYPE = Pattern.compile("[a-z][a-z0-9_]{0,63}");
```

`StreamDimension.java`:

```java
    public enum Kind { TOPIC, PARTITION, MESSAGE_TYPE, KEY, HEADER, JSON, ENTITY }
```

In `parse`, before the final `throw`:

```java
        if (raw.startsWith("entity:")) {
            String type = raw.substring("entity:".length());
            if (!StreamLimits.ENTITY_TYPE.matcher(type).matches()) {
                throw ValidationException.field(field, "entity type must match " + StreamLimits.ENTITY_TYPE.pattern()
                        + " (got '" + type + "')");
            }
            return new StreamDimension(Kind.ENTITY, type);
        }
```

Change the final message to `"must be topic, partition, messageType, header:<key>, json:<path> or entity:<type> (got '" + raw + "')"`, update the `lane` Javadoc to list `entity:<type>`, and add `case ENTITY -> "entity:" + arg;` to `wire()`.

`StreamFilter.java`, in `parse`:

```java
        if (rest.startsWith("header:") || rest.startsWith("json:") || rest.startsWith("entity:")) {
```

`StreamQuery.java`, in `build`, after `colour` is parsed:

```java
        if (lanes.kind() == StreamDimension.Kind.ENTITY && colour != null && colour.kind() == StreamDimension.Kind.ENTITY
                && !lanes.arg().equals(colour.arg())) {
            throw ValidationException.field("colourBy", "must use the same entity type as lanesBy ('" + lanes.arg() + "')");
        }
```

and two methods next to `hideFilters()`:

```java
    /** The entity type of an entity lanes or colour dimension (they agree), or null. */
    public String entityDimensionType() {
        if (lanesBy.kind() == StreamDimension.Kind.ENTITY) return lanesBy.arg();
        if (colourBy != null && colourBy.kind() == StreamDimension.Kind.ENTITY) return colourBy.arg();
        return null;
    }

    /** Entity types named by hide filters, distinct, in order. */
    public List<String> entityFilterTypes() {
        return hideFilters().stream().map(StreamFilter::key)
                .filter(k -> k.kind() == StreamDimension.Kind.ENTITY).map(StreamDimension::arg).distinct().toList();
    }
```

Every `switch` over `StreamDimension.Kind` now needs an `ENTITY` arm so the project compiles:
- `StreamSql.value`: `case ENTITY -> s.text("entity_id");`
- `EventValues.value`: `case ENTITY -> null;`

Task 2 and Task 3 give these arms their real behaviour.

- [ ] **Step 4: Run the tests to verify they pass**

Run: the Step 2 command, then `-Dtest='com.joxette.timeline.**'`.
Expected: PASS. The one known order-dependent failure, `pagesEventsWithACursorAndAttributesEntities`, may appear only when `StreamServiceTest` runs alone.

- [ ] **Step 5: Commit**

```bash
git add joxette-service/src/main/java/com/joxette/timeline/ joxette-service/src/test/java/com/joxette/timeline/StreamQueryTest.java
git commit -m "Stream timeline: parse the entity:<type> dimension and filter key

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 2: Density and events by entity, entity hide filters, `unattributed`

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/timeline/ResolvedSource.java`
- Modify: `joxette-service/src/main/java/com/joxette/timeline/StreamCatalog.java`
- Modify: `joxette-service/src/main/java/com/joxette/timeline/StreamSql.java`
- Modify: `joxette-service/src/main/java/com/joxette/timeline/StreamService.java`
- Modify: `joxette-service/src/main/java/com/joxette/timeline/DensityResponse.java`
- Modify: `docs/stream-timeline.md`
- Test: `joxette-service/src/test/java/com/joxette/timeline/StreamServiceTest.java`, `StreamSqlTest.java`, `StreamCatalogTest.java`

**Interfaces:**
- Consumes: Task 1's `Kind.ENTITY`, `entityDimensionType()`, `entityFilterTypes()`.
- Produces:
  - `ResolvedSource.EntityLanes(String type, String table)`; `ResolvedSource.entityLanes()` (nullable); `ResolvedSource.filterBuckets()` (`Map<String,Integer>`); `withEntityLanes(EntityLanes)`, `withFilterBuckets(Map<String,Integer>)`.
  - `DensityResponse.unattributed()` (`Long`, null unless an entity dimension is in use).
  - `StreamCatalog.entityBuckets(String type)` → `int` (404 for an unknown type).

Rules this task implements (from the spec):

- **Allowed:** `lanesBy` or `colourBy` = `entity:<type>` only for a topics source with at least one source topic routed to `<type>`. Otherwise 400. An entity source with an entity dimension is also a 400.
- **Rows:** with an entity dimension the rows come from `lake.main.entity_<type>` where `topic IN (<source topics>)`, plus the window. A message routed to several entities of the type counts once per entity.
- **Hide filter `entity:<type>:<id>`:**
  - When the rows are that type's entity table (entity lanes, or an entity source of that type): `entity_id <> ?`.
  - Otherwise: `NOT EXISTS` against `lake.main.entity_<type>`, pruned by `bucket = computeBucket(type, id, buckets)` and matched on `(topic, kafka_partition, kafka_offset)`.
- **Events:** de-duplicated per `(topic, partition, offset, entity_id)`. With entity lanes, `entity` is `(type, entity_id)` from the row and no attribution runs.
- **`unattributed`:** the count of source-topic events in the aligned window with no row for `<type>`. It ignores hide filters (documented).

- [ ] **Step 1: Write the failing tests**

In `StreamServiceTest` (its `setUp` already creates `orders.events`, `payments.events`, `entity_order`, and routes `order` from `orders.events`):

```java
    void entityRow(String id, int partition, long offset, int seconds) throws Exception {
        DuckDBTestSupport.insertEntityRow(shared, "order", id, MessageRouter.computeBucket("order", id, 256), "x",
                "orders.events", partition, offset, T0.plusSeconds(seconds), T0.plusSeconds(seconds), "k" + offset,
                "{}".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void entityLanesCountPerEntityAndReportUnattributedEvents() throws Exception {
        row("orders.events", 0, 1, 5, null, "{}");
        row("orders.events", 0, 2, 6, null, "{}");
        row("orders.events", 0, 3, 7, null, "{}");          // routed to no order
        entityRow("o-1", 0, 1, 5);
        entityRow("o-1", 0, 2, 6);
        entityRow("o-2", 0, 2, 6);                          // offset 2 belongs to two orders

        DensityResponse d = service.density(q("orders.events", "entity:order", null, null), 60);

        assertThat(d.lanes()).extracting(DensityLane::lane, DensityLane::total)
                .containsExactly(tuple("o-1", 2L), tuple("o-2", 1L));
        assertThat(d.unattributed()).isEqualTo(1L);
        assertThat(service.density(q("orders.events", "topic", null, null), 60).unattributed()).isNull();
    }

    @Test
    void entityLaneEventsCarryTheirEntityAndAppearOncePerEntity() throws Exception {
        row("orders.events", 0, 2, 6, null, "{}");
        entityRow("o-1", 0, 2, 6);
        entityRow("o-2", 0, 2, 6);
        StreamEventPage page = service.events(q("orders.events", "entity:order", null, null), 10, null, null);
        assertThat(page.events()).extracting(StreamEvent::lane, e -> e.entity().id())
                .containsExactlyInAnyOrder(tuple("o-1", "o-1"), tuple("o-2", "o-2"));
        org.mockito.Mockito.verify(router, org.mockito.Mockito.never()).resolveEntityRoutes(any());
    }

    @Test
    void aHideEntityFilterDropsThatEntitysEventsOnATopicView() throws Exception {
        row("orders.events", 0, 1, 5, null, "{}");
        row("orders.events", 0, 2, 6, null, "{}");
        entityRow("o-1", 0, 1, 5);
        StreamQuery hide = StreamQuery.of("orders.events", null, "topic", null, new String[]{"hide:entity:order:o-1"}, null, T0, T1);
        assertThat(service.events(hide, 10, null, null).events()).extracting(StreamEvent::offset).containsExactly(2L);
        assertThat(service.density(hide, 60).lanes().get(0).total()).isEqualTo(1);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "payments.events | entity:order | lanesBy",    // payments.events is not routed to order
            "orders.events   | entity:ghost | lanesBy",    // no such entity type routed
    })
    void rejectsEntityLanesForUnroutedTopics(String topics, String lanes, String field) {
        assertThatThrownBy(() -> service.density(q(topics, lanes, null, null), 60))
                .isInstanceOf(ValidationException.class).hasMessageContaining(field);
    }

    @Test
    void rejectsEntityLanesOnAnEntitySource() {
        assertThatThrownBy(() -> service.density(StreamQuery.of(null, "order:o-1", "entity:order", null, null, null, T0, T1), 60))
                .isInstanceOf(ValidationException.class).hasMessageContaining("topics source");
    }

    @Test
    void anUnknownEntityTypeInAHideFilterIsNotFound() {
        StreamQuery q = StreamQuery.of("orders.events", null, "topic", null, new String[]{"hide:entity:ghost:1"}, null, T0, T1);
        assertThatThrownBy(() -> service.density(q, 60)).isInstanceOf(ResourceNotFoundException.class);
    }
```

(`tuple` is `org.assertj.core.api.Assertions.tuple`.)

In `StreamSqlTest`, check the injection boundary: the entity type is only in the SQL text through the validated pattern, and the id is a parameter:

```java
    @Test
    void entityFiltersBindTheIdAndPruneByBucket() {
        StreamQuery q = StreamQuery.of("orders.events", null, "topic", null, new String[]{"hide:entity:order:x' OR 1=1 --"}, null,
                Instant.parse("2026-12-06T10:00:00Z"), Instant.parse("2026-12-06T11:00:00Z"));
        ResolvedSource src = ResolvedSource.ofTopics(List.of("orders.events"), Map.of()).withFilterBuckets(Map.of("order", 256));
        SqlQuery sql = new StreamSql().density(src, q, 60, q.from(), q.to());
        assertThat(sql.sql()).contains("NOT EXISTS (SELECT 1 FROM lake.main.entity_order x WHERE x.bucket = ")
                .doesNotContain("OR 1=1");
        assertThat(sql.params()).contains("x' OR 1=1 --", MessageRouter.computeBucket("order", "x' OR 1=1 --", 256));
    }
```

- [ ] **Step 2: Run them to verify they fail**

Run: `… -Dtest='StreamServiceTest,StreamSqlTest' …`
Expected: compilation failure (`unattributed()`, `withFilterBuckets` unknown).

- [ ] **Step 3: Implement `ResolvedSource`**

Replace the record header and constructors:

```java
public record ResolvedSource(StreamSource source, List<TopicTable> topics, EntityTable entity, Map<String, Boolean> paused,
                             EntityLanes entityLanes, Map<String, Integer> filterBuckets) {

    public record TopicTable(String topic, String table) {}

    /** A topics source read through one entity type's table: lanes or colour by entity:<type>. */
    public record EntityLanes(String type, String table) {}

    public record EntityTable(String type, String id, String table, int bucket, List<String> routedTopics) {
        public EntityTable {
            routedTopics = List.copyOf(routedTopics);
        }
    }

    public ResolvedSource {
        topics = List.copyOf(topics);
        paused = Map.copyOf(paused);
        filterBuckets = filterBuckets == null ? Map.of() : Map.copyOf(filterBuckets);
    }

    public ResolvedSource(StreamSource source, List<TopicTable> topics, EntityTable entity, Map<String, Boolean> paused) {
        this(source, topics, entity, paused, null, Map.of());
    }

    public ResolvedSource withEntityLanes(EntityLanes lanes) {
        return new ResolvedSource(source, topics, entity, paused, lanes, filterBuckets);
    }

    /** Bucket counts of the entity types named by hide filters, for bucket pruning. */
    public ResolvedSource withFilterBuckets(Map<String, Integer> buckets) {
        return new ResolvedSource(source, topics, entity, paused, entityLanes, buckets);
    }
```

Keep `ofTopics`, `ofEntity`, `isEntity` and `laneTopics` as they are.

- [ ] **Step 4: Implement `StreamCatalog`**

Extract the bucket lookup from `resolveEntity` into a public method and use it there:

```java
    /** The configured bucket count of {@code type} (0/NULL falls back to the default); 404 when the type is unknown. */
    public int entityBuckets(String type) {
        record Found(boolean exists, int buckets) {}
        Found found = executor.query(sql.entityTypeBuckets(type), rs -> {
            if (!rs.next()) return new Found(false, 0);
            int b = rs.getInt(1);
            return new Found(true, rs.wasNull() ? 0 : b);
        });
        if (!found.exists()) throw ResourceNotFoundException.entityType(type);
        return safeBuckets(type, found.buckets());
    }
```

In `resolveEntity`, replace the inline lookup with `int buckets = entityBuckets(type);`. Then wrap `resolve`:

```java
    public ResolvedSource resolve(StreamQuery q) {
        ResolvedSource base = switch (q.source()) {
            case StreamSource.Topics t -> resolveTopics(t.topics());
            case StreamSource.Entity e -> resolveEntity(e.type(), e.id());
        };
        String laneType = q.entityDimensionType();
        if (laneType != null) {
            String field = q.lanesBy().kind() == StreamDimension.Kind.ENTITY ? "lanesBy" : "colourBy";
            if (base.isEntity()) {
                throw ValidationException.field(field, "entity:<type> needs a topics source; an entity source is one entity");
            }
            if (!entityTypesForTopics(base.laneTopics()).contains(laneType)) {
                throw ValidationException.field(field, "no source topic is routed to entity type '" + laneType + "'");
            }
            base = base.withEntityLanes(new ResolvedSource.EntityLanes(laneType, "lake.main.entity_" + laneType));
        }
        Map<String, Integer> buckets = new LinkedHashMap<>();
        for (String type : q.entityFilterTypes()) buckets.put(type, entityBuckets(type));
        return buckets.isEmpty() ? base : base.withFilterBuckets(buckets);
    }
```

- [ ] **Step 5: Implement `StreamSql`**

In `source(...)`, first thing:

```java
        if (src.entityLanes() != null) {
            List<String> topics = src.laneTopics();
            s.text("SELECT topic, kafka_partition, kafka_offset, kafka_timestamp, recorded_at, kafka_key, kafka_value,"
                    + " headers, message_type, entity_id FROM " + src.entityLanes().table() + " WHERE topic IN (");
            for (int i = 0; i < topics.size(); i++) {
                if (i > 0) s.text(", ");
                s.param("CAST(? AS VARCHAR)", topics.get(i));
            }
            s.text(")");
            window(s, from, to);
            return;
        }
```

Make `where` source-aware. Change its signature to `where(Sql s, ResolvedSource src, List<StreamFilter> hide)` and update both callers to pass `src`:

```java
    private static void where(Sql s, ResolvedSource src, List<StreamFilter> hide) {
        s.text(" WHERE TRUE");
        for (StreamFilter f : hide) {
            s.text(" AND ");
            if (f.key().kind() == StreamDimension.Kind.ENTITY) {
                entityHide(s, src, f.key().arg(), f.value());
                continue;
            }
            value(s, f.key());
            s.text(" <> ").param("CAST(? AS VARCHAR)", f.value());
        }
    }

    /** Rows routed to entity {@code id} of {@code type} are dropped. {@code type} matched StreamLimits.ENTITY_TYPE. */
    private static void entityHide(Sql s, ResolvedSource src, String type, String id) {
        boolean sameTable = (src.entityLanes() != null && src.entityLanes().type().equals(type))
                || (src.isEntity() && src.entity().type().equals(type));
        if (sameTable) {
            s.text("entity_id <> ").param("CAST(? AS VARCHAR)", id);
            return;
        }
        int buckets = src.filterBuckets().getOrDefault(type, StreamCatalog.DEFAULT_BUCKETS);
        s.text("NOT EXISTS (SELECT 1 FROM lake.main.entity_" + type + " x WHERE x.bucket = ")
         .param("CAST(? AS INTEGER)", MessageRouter.computeBucket(type, id, buckets))
         .text(" AND x.entity_id = ").param("CAST(? AS VARCHAR)", id)
         .text(" AND x.topic = src.topic AND x.kafka_partition = src.kafka_partition AND x.kafka_offset = src.kafka_offset)");
    }
```

Both `keyed` CTEs read `FROM src`, so `src.topic` names the outer row. `StreamCatalog.DEFAULT_BUCKETS` is package-private, so `StreamSql` (same package) can read it. Also assert `ENTITY_TYPE.matcher(type).matches()` at the top of `entityHide` and throw `IllegalArgumentException` otherwise, as a second guard.

In `events(...)`, change the de-duplication to keep one row per entity:

```java
        s.text(" QUALIFY row_number() OVER (PARTITION BY topic, kafka_partition, kafka_offset, entity_id ORDER BY recorded_at DESC) = 1)");
```

Add the `unattributed` statement after `density`:

```java
    /**
     * Source-topic events in [from, to) with no row in {@code src.entityLanes()}'s table. Hide filters are not applied.
     */
    public SqlQuery unattributed(ResolvedSource src, Instant from, Instant to) {
        Sql s = new Sql();
        s.text("WITH src AS (");
        source(s, src.withEntityLanes(null), from, to);
        s.text(") SELECT count(*) AS n FROM src WHERE NOT EXISTS (SELECT 1 FROM " + src.entityLanes().table()
                + " x WHERE x.topic = src.topic AND x.kafka_partition = src.kafka_partition AND x.kafka_offset = src.kafka_offset");
        window(s, from, to);   // on x.kafka_timestamp (unqualified inside the subquery): prunes the entity table's files
        s.text(")");
        return s.build();
    }
```

`window` emits unqualified `kafka_timestamp`. Inside the subquery that binds to `x`, which is the intent.

- [ ] **Step 6: Implement `StreamService` and `DensityResponse`**

`DensityResponse`: add a last component and a 7-argument constructor so existing callers compile:

```java
        @Schema(description = "With an entity:<type> dimension: source-topic events in the window with no row for that type; else null")
        Long unattributed) {

    public DensityResponse(Instant from, Instant to, long stepSeconds, String lanesBy, String colourBy,
                           List<DensityLane> lanes, OtherLane other) {
        this(from, to, stepSeconds, lanesBy, colourBy, lanes, other, null);
    }
}
```

`StreamService.density`: after `otherLane`, before the `return`:

```java
        Long unattributed = src.entityLanes() == null ? null
                : executor.query(sql.unattributed(src, from, to), rs -> rs.next() ? rs.getLong("n") : 0L);
        return new DensityResponse(from, to, stepSeconds, q.lanesBy().wire(),
                q.colourBy() == null ? null : q.colourBy().wire(), result, otherLane, unattributed);
```

`StreamService.events`: attribution is off when entity lanes give the entity:

```java
        List<StreamSql.EntityTypeBuckets> routed = src.isEntity() ? List.of() : catalog.entityTypeBucketsForTopics(src.laneTopics());
        boolean attribute = !routed.isEmpty() && src.entityLanes() == null;
```

`toEvent`, after the `src.isEntity()` branch:

```java
        } else if (src.entityLanes() != null) {
            entity = new StreamEntityRef(src.entityLanes().type(), rs.getString("entity_id"));
```

- [ ] **Step 7: Document**

In `docs/stream-timeline.md`:
- Add `entity:<type>` to the `lanesBy` / `colourBy` list.
- Add `entity:<type>:<id>` as a filter key.
- Add a section:

```markdown
### Entity dimensions

`lanesBy` / `colourBy` = `entity:<type>` (topics sources only; at least one source topic routed to `<type>`, else 400; both
dimensions must name the same type) reads `lake.main.entity_<type>` for the source topics: one lane per `entity_id`, and a
message routed to several entities of the type counts once per entity. Events with no row for the type leave the view;
`/density` returns their count in the window as `unattributed` (hide filters not applied; `null` without an entity
dimension). Events carry `entity` from the row. A hide filter `entity:<type>:<id>` drops that entity's events
(`NOT EXISTS` against the entity table, pruned by bucket). Live events take the dimension from the recorder's routing
rules: the first entity of the type when a message has several (history shows one event per entity).
```

- [ ] **Step 8: Run the tests**

Run: `… -Dtest='com.joxette.timeline.**' …`
Expected: PASS.

- [ ] **Step 9: Commit**

```bash
git add joxette-service/src docs/stream-timeline.md
git commit -m "Stream timeline: entity lanes, entity hide filters and the unattributed count

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 3: Live events by entity

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/timeline/EntityAttributor.java`
- Modify: `joxette-service/src/main/java/com/joxette/timeline/EventValues.java`
- Modify: `joxette-service/src/main/java/com/joxette/timeline/StreamFollowService.java`
- Test: `joxette-service/src/test/java/com/joxette/timeline/EventValuesTest.java`, `StreamFollowServiceTest.java`, `EntityAttributorTest.java`

**Interfaces:**
- Consumes: Task 1's `Kind.ENTITY`, `StreamQuery.entityDimensionType()`.
- Produces: `EntityAttributor.attributeAll(...)` → `List<StreamEntityRef>` (every route, in router order; empty on failure); `EventValues.Fields.entities()` → `Map<String,String>` (type → first id of that type); 6-argument `Fields` constructor kept (entities empty).

Rules:
- A live topic event's `entity:<type>` value is the first routed id of that type.
- With an entity dimension, a live event with no route of that type is dropped, matching history.
- `event.entity` is the lane's entity when lanes are by entity, else the first route (unchanged).
- Attribution runs before the hide check only when the query uses an entity dimension or an entity hide filter.

- [ ] **Step 1: Write the failing tests**

`EventValuesTest`:

```java
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {"fixture | 42", "order | (none)"})
    void readsTheEntityOfATypeFromTheRoutes(String type, String expected) {
        EventValues.Fields f = new EventValues.Fields("t", 0, null, null, null, List.of(), Map.of("fixture", "42"));
        assertThat(EventValues.value(new StreamDimension(StreamDimension.Kind.ENTITY, type), f)).isEqualTo(expected);
    }
```

`EntityAttributorTest` (follow the file's existing mocking style for `MessageRouter`):

```java
    @Test
    void attributeAllReturnsEveryRouteInOrder() {
        when(router.resolveEntityRoutes(any())).thenReturn(List.of(route("fixture", "1"), route("sport", "s"), route("fixture", "2")));
        assertThat(attributor.attributeAll("t", 0, 1, T0, "k", "{}".getBytes(StandardCharsets.UTF_8), List.of()))
                .containsExactly(new StreamEntityRef("fixture", "1"), new StreamEntityRef("sport", "s"), new StreamEntityRef("fixture", "2"));
    }
```

Here `route(type, id)` builds an `EntityRoute` the way the file already does. Read `com.joxette.replay.EntityRoute` for its constructor.

`StreamFollowServiceTest`, testing the static `toEvent(CassetteRecord, StreamQuery, EntityAttributor)`:

```java
    @Test
    void liveEntityLanesUseTheRoutedIdAndDropEventsWithoutOne() {
        EntityAttributor attributor = mock(EntityAttributor.class);
        StreamQuery q = StreamQuery.forFollow("t", null, "entity:fixture", null, null);
        CassetteRecord r = record("t", 0, 7);   // build a CassetteRecord as the file's other tests do
        when(attributor.attributeAll(any(), anyInt(), anyLong(), any(), any(), any(), any()))
                .thenReturn(List.of(new StreamEntityRef("sport", "s"), new StreamEntityRef("fixture", "42")));
        StreamEvent e = StreamFollowService.toEvent(r, q, attributor);
        assertThat(e.lane()).isEqualTo("42");
        assertThat(e.entity()).isEqualTo(new StreamEntityRef("fixture", "42"));

        when(attributor.attributeAll(any(), anyInt(), anyLong(), any(), any(), any(), any())).thenReturn(List.of());
        assertThat(StreamFollowService.toEvent(r, q, attributor)).isNull();
    }
```

- [ ] **Step 2: Run them to verify they fail**

Run: `… -Dtest='EventValuesTest,EntityAttributorTest,StreamFollowServiceTest' …`
Expected: compilation failure.

- [ ] **Step 3: Implement**

`EntityAttributor`:

```java
    /** Every entity route of the record, in the router's order; empty when none or when routing fails. */
    public List<StreamEntityRef> attributeAll(String topic, int partition, long offset, Instant timestamp, String key,
                                              byte[] value, List<CassetteRecord.Header> headers) {
        try {
            List<KafkaMessage.Header> kafkaHeaders = headers == null ? List.of() : headers.stream()
                    .map(h -> new KafkaMessage.Header(h.key(), h.value() == null ? new byte[0] : h.value().getBytes(StandardCharsets.UTF_8)))
                    .toList();
            KafkaMessage message = new KafkaMessage(topic, partition, offset, timestamp.toEpochMilli(), key, value, kafkaHeaders);
            List<EntityRoute> routes = router.resolveEntityRoutes(message);
            if (routes == null) return List.of();
            return routes.stream().map(r -> new StreamEntityRef(r.entityType(), r.entityId())).toList();
        } catch (RuntimeException e) {
            return List.of();
        }
    }

    /** The first entity route, or null. Attribution never fails a read. (Header note: see attributeAll.) */
    public StreamEntityRef attribute(String topic, int partition, long offset, Instant timestamp, String key,
                                     byte[] value, List<CassetteRecord.Header> headers) {
        List<StreamEntityRef> all = attributeAll(topic, partition, offset, timestamp, key, value, headers);
        return all.isEmpty() ? null : all.get(0);
    }
```

Move the existing Javadoc paragraph about header values onto `attributeAll`.

`EventValues.Fields`:

```java
    public record Fields(String topic, int partition, String messageType, String key, byte[] value,
                         List<Map.Entry<String, String>> headers, Map<String, String> entities) {
        public Fields {
            entities = entities == null ? Map.of() : Map.copyOf(entities);
        }

        public Fields(String topic, int partition, String messageType, String key, byte[] value,
                      List<Map.Entry<String, String>> headers) {
            this(topic, partition, messageType, key, value, headers, Map.of());
        }
    }
```

Document `entities` in the record Javadoc ("entity type → the first routed id of that type"). In `value`: `case ENTITY -> f.entities().get(d.arg());`.

`StreamFollowService`: give `fields(...)` a trailing `Map<String, String> entities` parameter (pass `Map.of()` where not needed). Replace the topic `toEvent`:

```java
    public static StreamEvent toEvent(CassetteRecord r, StreamQuery q, EntityAttributor attributor) {
        byte[] value = decode(r.value());
        String laneType = q.entityDimensionType();
        boolean entityValues = laneType != null || !q.entityFilterTypes().isEmpty();
        List<StreamEntityRef> routes = null;
        Map<String, String> byType = Map.of();
        if (entityValues && attributor != null) {
            routes = attributor.attributeAll(r.topic(), r.partition(), r.offset(), r.timestamp(), r.key(), value, r.headers());
            Map<String, String> m = new LinkedHashMap<>();
            for (StreamEntityRef ref : routes) m.putIfAbsent(ref.type(), ref.id());
            byType = m;
        }
        if (laneType != null && !byType.containsKey(laneType)) return null;   // history has no row for it either
        EventValues.Fields f = fields(r.topic(), r.partition(), r.messageType(), r.key(), value, r.headers(), byType);
        if (!EventValues.passes(q.hideFilters(), f)) return null;
        StreamEntityRef entity;
        if (laneType != null) {
            entity = new StreamEntityRef(laneType, byType.get(laneType));
        } else if (routes != null) {
            entity = routes.isEmpty() ? null : routes.get(0);
        } else {
            entity = attributor == null ? null
                    : attributor.attribute(r.topic(), r.partition(), r.offset(), r.timestamp(), f.key(), value, r.headers());
        }
        return new StreamEvent(r.topic(), r.partition(), r.offset(), r.timestamp(), r.recordedAt(), f.key(), r.messageType(),
                EventValues.value(q.lanesBy(), f), q.colourBy() == null ? null : EventValues.value(q.colourBy(), f),
                entity, EventValues.preview(value));
    }
```

In the entity `toEvent(EntityRecord, String entityType, StreamQuery)`, pass `Map.of(entityType, r.entityId())` as `entities`.

Check how `open(...)` passes `attributor`: entity lanes need it non-null. If `open` passes `null` when no type is routed, that is fine, because the catalog has already rejected entity lanes without a routed type.

- [ ] **Step 4: Run the tests**

Run: `… -Dtest='com.joxette.timeline.**' …`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add joxette-service/src
git commit -m "Stream timeline: live events by entity dimension

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 4: `GET /v1/timeline/fields`

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/timeline/JsonFieldSampler.java`
- Create: `joxette-service/src/main/java/com/joxette/timeline/FieldPath.java`
- Create: `joxette-service/src/main/java/com/joxette/timeline/FieldsResponse.java`
- Modify: `joxette-service/src/main/java/com/joxette/timeline/StreamSql.java`, `StreamService.java`, `StreamTimelineController.java`, `StreamLimits.java`
- Modify: `docs/stream-timeline.md`, `CLAUDE.md` (stream timeline table)
- Test: `joxette-service/src/test/java/com/joxette/timeline/JsonFieldSamplerTest.java` (new), `StreamServiceTest.java`, `StreamTimelineControllerTest.java`

**Interfaces:**
- Produces:
  - `FieldPath(String path, double present, int distinct, List<String> sampleValues)`.
  - `FieldsResponse(List<FieldPath> paths, List<String> entityTypes, boolean messageTypes, int sampled)`.
  - `StreamService.fields(StreamQuery q, int sample)` → `FieldsResponse`.
  - `GET /timeline/fields?topics=|entity=&from&to&sample`. The UI (Task 6) reads `paths`, `entityTypes` (types routed from the source topics; empty for an entity source) and `messageTypes` (any sampled row has a non-null message type).

Method: read the most recent `sample` values in the window, newest first. Values larger than 256 KiB are skipped, because walking them is too costly. Each value is walked in Java with Jackson:
- Object keys add `.name`. Keys that don't match `[A-Za-z_][A-Za-z0-9_-]{0,63}` are skipped, along with their subtree.
- An array adds `[0]`, for its first element only.
- Walking stops at depth 6.
- Only scalar leaves (string, number, boolean, null) become paths.
- A path is kept only if it matches `StreamLimits.JSON_PATH`, and at most 200 paths are kept, in first-seen order.

Per path:
- `present` = rows having it / rows sampled.
- `distinct` = distinct values, capped at 1000; null counts as `(none)`.
- `sampleValues` = the first 5 distinct values.

Paths are sorted by `present` descending, then by path.

- [ ] **Step 1: Write the failing sampler tests** (`JsonFieldSamplerTest.java`)

```java
package com.joxette.timeline;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class JsonFieldSamplerTest {

    @Test
    void findsNestedPathsAndTheFirstArrayElementWithStatistics() {
        JsonFieldSampler s = new JsonFieldSampler();
        s.add("{\"status\":\"PAID\",\"order\":{\"id\":1,\"lines\":[{\"sku\":\"a\"},{\"sku\":\"b\"}]}}");
        s.add("{\"status\":\"OPEN\",\"order\":{\"id\":2}}");
        s.add("not json");
        s.add(null);
        List<FieldPath> paths = s.result();
        assertThat(paths).extracting(FieldPath::path)
                .containsExactly("$.order.id", "$.status", "$.order.lines[0].sku");
        FieldPath status = paths.get(1);
        assertThat(status.present()).isEqualTo(0.5);
        assertThat(status.distinct()).isEqualTo(2);
        assertThat(status.sampleValues()).containsExactly("PAID", "OPEN");
        assertThat(paths.get(0).sampleValues()).containsExactly("1", "2");
    }

    @Test
    void skipsKeysOutsideTheAllowlistAndStopsAtDepthSix() {
        JsonFieldSampler s = new JsonFieldSampler();
        s.add("{\"a b\":{\"x\":1},\"ok\":{\"b\":{\"c\":{\"d\":{\"e\":{\"f\":1,\"g\":{\"h\":1}}}}}}}");
        assertThat(s.result()).extracting(FieldPath::path).containsExactly("$.ok.b.c.d.e.f");
    }

    @Test
    void capsPathsAndDistinctValues() {
        JsonFieldSampler s = new JsonFieldSampler();
        StringBuilder wide = new StringBuilder("{");
        for (int i = 0; i < 250; i++) wide.append(i == 0 ? "" : ",").append("\"k").append(i).append("\":").append(i);
        s.add(wide.append('}').toString());
        for (int i = 0; i < 1100; i++) s.add("{\"k1\":" + i + "}");
        List<FieldPath> paths = s.result();
        assertThat(paths).hasSize(JsonFieldSampler.MAX_PATHS);
        assertThat(paths.stream().filter(p -> p.path().equals("$.k1")).findFirst().orElseThrow().distinct())
                .isEqualTo(JsonFieldSampler.MAX_DISTINCT);
    }

    @ParameterizedTest
    @ValueSource(strings = {"null", "{\"n\":null}"})
    void countsNullAsTheNoneValue(String json) {
        JsonFieldSampler s = new JsonFieldSampler();
        s.add(json);
        assertThat(s.result()).allSatisfy(p -> assertThat(p.sampleValues()).containsExactly(StreamLimits.NONE));
    }
}
```

The second `countsNullAsTheNoneValue` case yields `$.n`. The first (a bare `null`) yields no paths, which `allSatisfy` accepts.

- [ ] **Step 2: Run to verify it fails**

Run: `… -Dtest='JsonFieldSamplerTest' …`
Expected: compilation failure.

- [ ] **Step 3: Implement the DTOs and sampler**

`FieldPath.java`:

```java
package com.joxette.timeline;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.media.Schema;

import java.util.List;

@JsonInclude(JsonInclude.Include.ALWAYS)
@Schema(description = "A JSON path detected in sampled values")
public record FieldPath(
        @Schema(description = "Path in the $.a.b[0] subset") String path,
        @Schema(description = "Fraction of sampled rows that have the path (0-1)") double present,
        @Schema(description = "Distinct values in the sample, capped at 1000; at most 50 makes a good lane") int distinct,
        @Schema(description = "Up to 5 example values; (none) for null") List<String> sampleValues) {
    public FieldPath {
        sampleValues = List.copyOf(sampleValues);
    }
}
```

`FieldsResponse.java`:

```java
package com.joxette.timeline;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.media.Schema;

import java.util.List;

@JsonInclude(JsonInclude.Include.ALWAYS)
@Schema(description = "JSON paths detected in recent values of a source, plus what the default grouping needs")
public record FieldsResponse(
        @Schema(description = "Sorted by present descending, then path; at most 200") List<FieldPath> paths,
        @Schema(description = "Entity types routed from the source topics; empty for an entity source") List<String> entityTypes,
        @Schema(description = "True when a sampled row has a message type") boolean messageTypes,
        @Schema(description = "Rows sampled") int sampled) {
    public FieldsResponse {
        paths = List.copyOf(paths);
        entityTypes = List.copyOf(entityTypes);
    }
}
```

`JsonFieldSampler.java`. Jackson 3: `JsonNode.isString()`, `asString()` and `properties()` replace Jackson 2's `isTextual()`, `asText()` and `fields()`. Check them with `npx ctx7@latest docs` for Jackson 3 if unsure.

```java
package com.joxette.timeline;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/** Walks sampled JSON values into per-path statistics for /timeline/fields. Not thread-safe; one per request. */
public final class JsonFieldSampler {

    public static final int MAX_DEPTH = 6;
    public static final int MAX_PATHS = 200;
    public static final int MAX_DISTINCT = 1000;
    public static final int SAMPLE_VALUES = 5;

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Pattern NAME = Pattern.compile("[A-Za-z_][A-Za-z0-9_-]{0,63}");

    private static final class Stats {
        int present;
        final Set<String> distinct = new LinkedHashSet<>();
        boolean capped;

        void add(String value) {
            if (capped || distinct.contains(value)) return;
            if (distinct.size() == MAX_DISTINCT) {
                capped = true;
                return;
            }
            distinct.add(value);
        }
    }

    private final Map<String, Stats> paths = new LinkedHashMap<>();
    private int rows;

    /** One sampled value (null or unparsable JSON still counts as a sampled row). */
    public void add(String json) {
        rows++;
        if (json == null) return;
        JsonNode root;
        try {
            root = MAPPER.readTree(json);
        } catch (RuntimeException e) {
            return;
        }
        if (root == null || root.isMissingNode()) return;
        walk(root, "$", 0, new HashSet<>());
    }

    private void walk(JsonNode node, String path, int depth, Set<String> seen) {
        if (node.isObject()) {
            if (depth == MAX_DEPTH) return;
            for (Map.Entry<String, JsonNode> e : node.properties()) {
                if (NAME.matcher(e.getKey()).matches()) walk(e.getValue(), path + "." + e.getKey(), depth + 1, seen);
            }
        } else if (node.isArray()) {
            if (depth == MAX_DEPTH || node.isEmpty()) return;
            walk(node.get(0), path + "[0]", depth + 1, seen);
        } else {
            if (depth == 0 || !StreamLimits.JSON_PATH.matcher(path).matches()) return;
            Stats st = paths.get(path);
            if (st == null) {
                if (paths.size() == MAX_PATHS) return;
                st = new Stats();
                paths.put(path, st);
            }
            if (seen.add(path)) st.present++;
            st.add(node.isNull() ? StreamLimits.NONE : node.isString() ? node.asString() : node.toString());
        }
    }

    public List<FieldPath> result() {
        List<FieldPath> out = new ArrayList<>();
        for (Map.Entry<String, Stats> e : paths.entrySet()) {
            Stats st = e.getValue();
            out.add(new FieldPath(e.getKey(), rows == 0 ? 0 : (double) st.present / rows, st.distinct.size(),
                    st.distinct.stream().limit(SAMPLE_VALUES).toList()));
        }
        out.sort(Comparator.comparingDouble(FieldPath::present).reversed().thenComparing(FieldPath::path));
        return out;
    }
}
```

`distinct` reports `min(size, MAX_DISTINCT)`, which equals `size` because adds stop at the cap.

- [ ] **Step 4: Run the sampler tests**

Run: `… -Dtest='JsonFieldSamplerTest' …`
Expected: PASS.

- [ ] **Step 5: Write the failing service and controller tests**

`StreamServiceTest`:

```java
    @Test
    void fieldsSampleRecentValuesAndReportRoutingForTheDefaultGrouping() throws Exception {
        row("orders.events", 0, 1, 5, "Created", "{\"status\":\"PAID\"}");
        row("orders.events", 0, 2, 6, null, "{\"status\":\"OPEN\",\"n\":1}");
        FieldsResponse f = service.fields(q("orders.events", null, null, null), 2000);
        assertThat(f.paths()).extracting(FieldPath::path).containsExactly("$.status", "$.n");
        assertThat(f.entityTypes()).containsExactly("order");
        assertThat(f.messageTypes()).isTrue();
        assertThat(f.sampled()).isEqualTo(2);
        assertThat(service.fields(q("orders.events", null, null, null), 1).sampled()).isEqualTo(1);   // newest first
    }

    @ParameterizedTest
    @CsvSource({"0", "5001"})
    void rejectsBadSampleSizes(int sample) {
        assertThatThrownBy(() -> service.fields(q("orders.events", null, null, null), sample))
                .isInstanceOf(ValidationException.class).hasMessageContaining("sample");
    }
```

`StreamTimelineControllerTest`:

```java
    @Test
    void fieldsDefaultsTheSampleAndReturnsTheContractShape() throws Exception {
        when(service.fields(any(), eq(2000))).thenReturn(new FieldsResponse(
                List.of(new FieldPath("$.status", 1.0, 2, List.of("PAID", "OPEN"))), List.of("order"), true, 2));
        mvc.perform(get("/timeline/fields").param("topics", "orders")
                        .param("from", "2026-12-06T10:00:00Z").param("to", "2026-12-06T11:00:00Z"))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$.paths[0].path").value("$.status"))
           .andExpect(jsonPath("$.paths[0].sampleValues[1]").value("OPEN"))
           .andExpect(jsonPath("$.entityTypes[0]").value("order"))
           .andExpect(jsonPath("$.messageTypes").value(true));
    }
```

- [ ] **Step 6: Implement SQL, service and endpoint**

`StreamLimits`:

```java
    public static final int DEFAULT_FIELDS_SAMPLE = 2000;
    public static final int MAX_FIELDS_SAMPLE = 5000;
    /** Values larger than this are not walked by /fields (they still count as sampled rows). */
    public static final int MAX_FIELDS_VALUE_BYTES = 256 * 1024;
```

`StreamSql`:

```java
    /** The newest {@code sample} values in the window (text, or NULL when not UTF-8 or too large) and their message types. */
    public SqlQuery fieldsSample(ResolvedSource src, Instant from, Instant to, int sample) {
        Sql s = new Sql();
        s.text("WITH src AS (");
        source(s, src, from, to);
        s.text(") SELECT CASE WHEN octet_length(kafka_value) <= " + StreamLimits.MAX_FIELDS_VALUE_BYTES + " THEN " + VALUE_TEXT
                + " END AS v, message_type FROM src ORDER BY kafka_timestamp DESC LIMIT ").param("CAST(? AS INTEGER)", sample);
        return s.build();
    }
```

`StreamService`:

```java
    public FieldsResponse fields(StreamQuery q, int sample) {
        if (sample < 1 || sample > StreamLimits.MAX_FIELDS_SAMPLE) {
            throw ValidationException.field("sample", "must be between 1 and " + StreamLimits.MAX_FIELDS_SAMPLE);
        }
        ResolvedSource src = catalog.resolve(q);
        JsonFieldSampler sampler = new JsonFieldSampler();
        boolean[] messageTypes = {false};
        int sampled = executor.query(sql.fieldsSample(src, q.from(), q.to(), sample), rs -> {
            int n = 0;
            while (rs.next()) {
                n++;
                sampler.add(rs.getString("v"));
                if (rs.getString("message_type") != null) messageTypes[0] = true;
            }
            return n;
        });
        List<String> types = src.isEntity() ? List.of() : catalog.entityTypesForTopics(src.laneTopics());
        return new FieldsResponse(sampler.result(), types, messageTypes[0], sampled);
    }
```

Controller:

```java
    @Operation(summary = "JSON paths detected in recent values",
            description = "Samples the newest `sample` values (default 2000, max 5000) in [from, to). Paths: depth <= 6, at most 200, "
                    + "only the $.a.b[0] subset; arrays by their first element. Also returns the entity types routed from the source "
                    + "topics and whether any sampled row has a message type (the UI's default grouping).")
    @GetMapping("/fields")
    public FieldsResponse fields(
            @RequestParam(required = false) String topics,
            @RequestParam(required = false) String entity,
            @RequestParam Instant from,
            @RequestParam Instant to,
            @RequestParam(defaultValue = "" + StreamLimits.DEFAULT_FIELDS_SAMPLE) int sample) {
        return service.fields(StreamQuery.of(topics, entity, null, null, null, null, from, to), sample);
    }
```

- [ ] **Step 7: Document**

`docs/stream-timeline.md`, endpoints table:

```markdown
| `GET /v1/timeline/fields` | JSON paths in the newest `sample` values (default 2000, max 5000) of the window: `{paths: [{path, present, distinct, sampleValues}], entityTypes, messageTypes, sampled}`. Depth <= 6, at most 200 paths, `distinct` capped at 1000, 5 sample values; values over 256 KiB are skipped. `distinct <= 50` is a good lane. |
```

`CLAUDE.md`, stream timeline table:

```markdown
| GET | `/timeline/fields` | JSON paths detected in recent values, routed entity types, whether message types exist |
```

Change "All four run on" to "All of them run on".

- [ ] **Step 8: Run the tests**

Run: `… -Dtest='com.joxette.timeline.**' …`
Expected: PASS.

- [ ] **Step 9: Commit**

```bash
git add joxette-service/src docs/stream-timeline.md CLAUDE.md
git commit -m "Stream timeline: /timeline/fields detects JSON paths in recent values

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 5: `GET /v1/timeline/values`

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/timeline/ValueCount.java`, `ValuesResponse.java`
- Modify: `joxette-service/src/main/java/com/joxette/timeline/StreamSql.java`, `StreamService.java`, `StreamTimelineController.java`, `StreamLimits.java`
- Modify: `docs/stream-timeline.md`, `CLAUDE.md`; regenerate `docs/openapi.json`
- Test: `joxette-service/src/test/java/com/joxette/timeline/StreamServiceTest.java`, `StreamTimelineControllerTest.java`, `StreamSqlTest.java`

**Interfaces:**
- Produces:
  - `ValueCount(String value, long count)`; `ValuesResponse(List<ValueCount> values)`.
  - `StreamService.values(StreamSource source, StreamDimension dim, List<StreamFilter> filters, String prefix, int limit, Instant from, Instant to)`.
  - `GET /timeline/values?topics=|entity=&dim&prefix&from&to&limit&filter…`.
- `dim` is any filter key: lane dimensions, `key`, `entity:<type>`. Values are the top values by count, then by value; `(none)` for NULL. Hide filters apply.

- [ ] **Step 1: Write the failing tests**

`StreamServiceTest`:

```java
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "messageType |      | 50 | Created=2,(none)=1",
            "messageType | Cr   | 50 | Created=2",
            "messageType |      | 1  | Created=2",
            "key         | k1   | 50 | k1=1",
            "entity:order|      | 50 | o-1=2,o-2=1",
    })
    void listsTheTopValuesOfADimension(String dim, String prefix, int limit, String expected) throws Exception {
        row("orders.events", 0, 1, 5, "Created", "{}");
        row("orders.events", 0, 2, 6, "Created", "{}");
        row("orders.events", 0, 3, 7, null, "{}");
        entityRow("o-1", 0, 1, 5);
        entityRow("o-1", 0, 2, 6);
        entityRow("o-2", 0, 2, 6);
        ValuesResponse r = service.values(new StreamSource.Topics(List.of("orders.events")), StreamDimension.filterKey(dim, "dim"),
                List.of(), prefix, limit, T0, T1);
        assertThat(r.values()).extracting(v -> v.value() + "=" + v.count()).containsExactly(expected.split(","));
    }

    @ParameterizedTest
    @CsvSource({"0", "201"})
    void rejectsBadValueLimits(int limit) {
        assertThatThrownBy(() -> service.values(new StreamSource.Topics(List.of("orders.events")), StreamDimension.TOPIC,
                List.of(), null, limit, T0, T1)).isInstanceOf(ValidationException.class).hasMessageContaining("limit");
    }
```

A `null` CSV cell is an empty prefix, meaning none.

`StreamSqlTest`, the prefix is bound, not inlined:

```java
    @Test
    void valuesBindThePrefix() {
        ResolvedSource src = ResolvedSource.ofTopics(List.of("orders.events"), Map.of());
        SqlQuery sql = new StreamSql().values(src, StreamDimension.TOPIC, List.of(), "a'b", 50,
                Instant.parse("2026-12-06T10:00:00Z"), Instant.parse("2026-12-06T11:00:00Z"));
        assertThat(sql.sql()).contains("starts_with(v, CAST(? AS VARCHAR))").doesNotContain("a'b");
        assertThat(sql.params()).contains("a'b", 50);
    }
```

`StreamTimelineControllerTest`:

```java
    @Test
    void valuesParsesTheDimensionAndDefaultsTheLimit() throws Exception {
        when(service.values(any(), eq(new StreamDimension(StreamDimension.Kind.JSON, "$.status")), any(), eq("P"), eq(50), any(), any()))
                .thenReturn(new ValuesResponse(List.of(new ValueCount("PAID", 3))));
        mvc.perform(get("/timeline/values").param("topics", "orders").param("dim", "json:$.status").param("prefix", "P")
                        .param("from", "2026-12-06T10:00:00Z").param("to", "2026-12-06T11:00:00Z"))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$.values[0].value").value("PAID"))
           .andExpect(jsonPath("$.values[0].count").value(3));
    }
```

- [ ] **Step 2: Run to verify they fail**

Run: `… -Dtest='StreamServiceTest,StreamSqlTest,StreamTimelineControllerTest' …`
Expected: compilation failure.

- [ ] **Step 3: Implement**

`StreamLimits`: `public static final int DEFAULT_VALUES = 50; public static final int MAX_VALUES = 200;`

`ValueCount.java`, `ValuesResponse.java`: follow `StreamEventPage`'s style (`@JsonInclude(ALWAYS)`, `@Schema` on each component; `values` copied with `List.copyOf`).

`StreamSql`:

```java
    /** Top values of {@code dim} in [from, to) by count, then value; hide filters apply; an empty prefix means none. */
    public SqlQuery values(ResolvedSource src, StreamDimension dim, List<StreamFilter> hide, String prefix, int limit,
                           Instant from, Instant to) {
        Sql s = new Sql();
        s.text("WITH src AS (");
        source(s, src, from, to);
        s.text("), keyed AS (SELECT ");
        value(s, dim);
        s.text(" AS v FROM src");
        where(s, src, hide);
        s.text(") SELECT v, count(*) AS n FROM keyed");
        if (prefix != null && !prefix.isEmpty()) s.text(" WHERE starts_with(v, ").param("CAST(? AS VARCHAR)", prefix).text(")");
        s.text(" GROUP BY v ORDER BY n DESC, v LIMIT ").param("CAST(? AS INTEGER)", limit);
        return s.build();
    }
```

`StreamService`:

```java
    public ValuesResponse values(StreamSource source, StreamDimension dim, List<StreamFilter> filters, String prefix, int limit,
                                 Instant from, Instant to) {
        if (limit < 1 || limit > StreamLimits.MAX_VALUES) {
            throw ValidationException.field("limit", "must be between 1 and " + StreamLimits.MAX_VALUES);
        }
        if (prefix != null && prefix.length() > StreamLimits.MAX_VALUE_CHARS) {
            throw ValidationException.field("prefix", "longer than " + StreamLimits.MAX_VALUE_CHARS + " characters");
        }
        // An entity dimension reads its entity table (the catalog checks the routing); any other dimension reads the source.
        StreamDimension lanes = dim.kind() == StreamDimension.Kind.ENTITY ? dim : StreamDimension.TOPIC;
        StreamQuery q = new StreamQuery(source, lanes, null, filters, List.of(), from, to);
        ResolvedSource src = catalog.resolve(q);
        List<ValueCount> out = executor.query(sql.values(src, dim, q.hideFilters(), prefix, limit, from, to), rs -> {
            List<ValueCount> list = new ArrayList<>();
            while (rs.next()) list.add(new ValueCount(rs.getString("v"), rs.getLong("n")));
            return list;
        });
        return new ValuesResponse(out);
    }
```

Controller (`dim` parsed with `StreamDimension.filterKey(dim, "dim")`; `filter` read from the request like `/events`; `from`/`to` checked with `StreamQuery.of`'s rule, so reuse it):

```java
    @Operation(summary = "Most common values of one dimension",
            description = "dim = topic | partition | messageType | key | header:<k> | json:<path> | entity:<type>. "
                    + "Top `limit` values (default 50, max 200) by count in [from, to); `prefix` is a case-sensitive prefix.")
    @Parameter(in = ParameterIn.QUERY, name = "filter", description = "Repeatable <dim|hide>:<key>:<value>; only hide applies",
            array = @ArraySchema(schema = @Schema(type = "string")))
    @GetMapping("/values")
    public ValuesResponse values(
            @RequestParam(required = false) String topics,
            @RequestParam(required = false) String entity,
            @RequestParam String dim,
            @RequestParam(required = false) String prefix,
            @RequestParam Instant from,
            @RequestParam Instant to,
            @RequestParam(defaultValue = "" + StreamLimits.DEFAULT_VALUES) int limit,
            HttpServletRequest request) {
        StreamQuery q = StreamQuery.of(topics, entity, null, null, request.getParameterValues("filter"), null, from, to);
        return service.values(q.source(), StreamDimension.filterKey(dim, "dim"), q.filters(), prefix, limit, from, to);
    }
```

- [ ] **Step 4: Document and regenerate the OpenAPI file**

`docs/stream-timeline.md`:

```markdown
| `GET /v1/timeline/values` | Top values of `dim` (any lane dimension, `key`, `entity:<type>`) in the window: `{values: [{value, count}]}`, by count then value, `(none)` for NULL. `prefix` (case-sensitive, bound), `limit` default 50, max 200; hide filters apply. |
```

`CLAUDE.md`:

```markdown
| GET | `/timeline/values` | Top values of one dimension (prefix, limit <= 200) |
```

Run the OpenAPI regeneration command from "Test commands". `docs/openapi.json` should now gain only `/v1/timeline/fields`, `/v1/timeline/values`, their schemas, and `unattributed` on `DensityResponse`. Check with `git diff --stat docs/openapi.json` and a skim of the diff.

- [ ] **Step 5: Run the tests**

Run: `… -Dtest='com.joxette.timeline.**' …`
Expected: PASS (and `SpringDocIT` passed in Step 4).

- [ ] **Step 6: Commit**

```bash
git add joxette-service/src docs/stream-timeline.md CLAUDE.md docs/openapi.json
git commit -m "Stream timeline: /timeline/values lists the top values of a dimension

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---
### Task 6: UI API and parsing for entity dimensions, fields and values

**Files:**
- Modify: `ui/src/api/streamTimeline.ts`
- Modify: `ui/src/components/stream/streamUrlState.ts`
- Modify: `ui/src/components/stream/streamView.ts`
- Test: `ui/src/api/streamTimeline.test.ts`, `ui/src/components/stream/streamUrlState.test.ts`, `ui/src/components/stream/streamView.test.ts`

**Interfaces:**
- Consumes: Tasks 2, 4, 5's wire formats.
- Produces:
  - `LaneDimension` includes `` `entity:${string}` ``.
  - `DensityResponse.unattributed?: number | null`.
  - `FieldPath`, `FieldsResponse`, `ValueCount`.
  - `LOW_CARDINALITY = 50`.
  - `sourceParams(source)` → `[string, string][]`.
  - `streamTimelineApi.fields(source, fromMs, toMs, sample, signal?)` → `Promise<FieldsResponse>`.
  - `streamTimelineApi.values(source, hide, dim, fromMs, toMs, opts: { prefix?: string; limit?: number }, signal?)` → `Promise<ValueCount[]>`.
  - `entityTypeOf(d: string)` → `string | null`.
- Neither `fields` nor `values` marks the whole stream unavailable on a 503; `getJson` gains a `quiet` option for that.

- [ ] **Step 1: Write the failing tests**

`streamUrlState.test.ts`:

```ts
  it.each([
    ['entity:fixture', 'entity:fixture'],
    ['entity:order_v2', 'entity:order_v2'],
    ['entity:Fixture', null],
    ['entity:', null],
    ['entity:a-b', null],
  ])('parses the entity dimension %s', (raw, expected) => {
    expect(parseDimension(raw)).toBe(expected)
  })

  it('parses an entity filter whose id has colons', () => {
    expect(parseFilter('hide:entity:fixture:12:34')).toEqual({ mode: 'hide', key: 'entity:fixture', value: '12:34' })
  })
```

`streamTimeline.test.ts` (reuse the file's `mockFetch`):

```ts
describe('fields and values', () => {
  it('asks /timeline/fields for a source and window', async () => {
    const fetchFn = mockFetch(200, { paths: [], entityTypes: ['order'], messageTypes: false, sampled: 0 })
    const r = await streamTimelineApi.fields({ kind: 'topics', topics: ['b', 'a'] }, 0, 1000, 500)
    expect(r.entityTypes).toEqual(['order'])
    const u = new URL(String(fetchFn.mock.calls[0][0]))
    expect(u.pathname).toMatch(/\/timeline\/fields$/)
    expect([...u.searchParams]).toEqual([['topics', 'b,a'], ['from', new Date(0).toISOString()], ['to', new Date(1000).toISOString()], ['sample', '500']])
  })

  it('asks /timeline/values with the dimension, prefix, limit and hide chips only', async () => {
    const fetchFn = mockFetch(200, { values: [{ value: 'PAID', count: 3 }] })
    const r = await streamTimelineApi.values({ kind: 'entity', type: 'order', id: 'o1' },
      [{ mode: 'hide', key: 'topic', value: 'x' }, { mode: 'dim', key: 'topic', value: 'y' }], 'json:$.status', 0, 1000, { prefix: 'P', limit: 20 })
    expect(r).toEqual([{ value: 'PAID', count: 3 }])
    const u = new URL(String(fetchFn.mock.calls[0][0]))
    expect(u.searchParams.get('entity')).toBe('order:o1')
    expect(u.searchParams.get('dim')).toBe('json:$.status')
    expect(u.searchParams.get('prefix')).toBe('P')
    expect(u.searchParams.get('limit')).toBe('20')
    expect(u.searchParams.getAll('filter')).toEqual(['hide:topic:x'])
  })

  it('does not mark the stream unavailable when a suggestion read times out', async () => {
    mockFetch(503, { errorCode: 'ERR_UPSTREAM_UNAVAILABLE', detail: 'timed out' })
    await expect(streamTimelineApi.fields({ kind: 'topics', topics: ['a'] }, 0, 1, 1)).rejects.toThrow(StreamUnavailableError)
    expect(streamStatusStore.state.available).toBe(true)
  })
})
```

`streamView.test.ts`:

```ts
  it.each([
    [{ type: 'fixture', id: '1' }, '1', true],
    [{ type: 'fixture', id: '2' }, '1', false],
    [null, '(none)', true],
    [null, '1', false],
    [{ type: 'sport', id: 's' }, '1', null],   // attributed to another type: the fixture is unknown
  ])('judges an entity chip on %j', (entity, value, expected) => {
    const e = { ...baseEvent, entity }   // use the file's existing event fixture
    expect(chipMatches(e, { mode: 'dim', key: 'entity:fixture', value }, 'topic', null)).toBe(expected)
  })
```

- [ ] **Step 2: Run them to verify they fail**

Run: `cd ui && pnpm exec vitest run src/api/streamTimeline.test.ts src/components/stream/streamUrlState.test.ts src/components/stream/streamView.test.ts`
Expected: FAIL.

- [ ] **Step 3: Implement**

`api/streamTimeline.ts`:

```ts
export type LaneDimension = 'topic' | 'partition' | 'messageType' | `header:${string}` | `json:${string}` | `entity:${string}`

/** `entity:<type>` → `<type>`, else null. */
export const entityTypeOf = (d: string): string | null => (d.startsWith('entity:') ? d.slice(7) : null)

/** A path with at most this many distinct values in the sample makes a good lane. */
export const LOW_CARDINALITY = 50

export interface FieldPath { path: string; present: number; distinct: number; sampleValues: string[] }
export interface FieldsResponse { paths: FieldPath[]; entityTypes: string[]; messageTypes: boolean; sampled: number }
export interface ValueCount { value: string; count: number }
```

Add `unattributed?: number | null` to `DensityResponse`. Then factor the source params:

```ts
export function sourceParams(source: StreamSource): [string, string][] {
  return source.kind === 'topics' ? [['topics', source.topics.join(',')]] : [['entity', `${source.type}:${source.id}`]]
}
```

Use `sourceParams` in `queryParams` and `eventRecord`.

Give `getJson` an options argument: `getJson<T>(href, signal?, opts: { quiet?: boolean } = {})`. With `quiet`, skip `markStreamAvailable()` and `markStreamUnavailable(detail)`, but still throw `StreamUnavailableError` on a 503. Then add to `streamTimelineApi`:

```ts
  fields(source: StreamSource, fromMs: number, toMs: number, sample: number, signal?: AbortSignal): Promise<FieldsResponse> {
    return getJson(url('/timeline/fields', [...sourceParams(source), ['from', iso(fromMs)], ['to', iso(toMs)], ['sample', String(sample)]]),
      signal, { quiet: true })
  },

  async values(source: StreamSource, hide: FilterChip[], dim: FilterKey, fromMs: number, toMs: number,
    opts: { prefix?: string; limit?: number }, signal?: AbortSignal): Promise<ValueCount[]> {
    const p: [string, string][] = [...sourceParams(source), ['dim', dim], ['from', iso(fromMs)], ['to', iso(toMs)]]
    if (opts.prefix) p.push(['prefix', opts.prefix])
    if (opts.limit !== undefined) p.push(['limit', String(opts.limit)])
    for (const c of hide) if (c.mode === 'hide') p.push(['filter', encodeFilter(c)])
    return (await getJson<{ values: ValueCount[] }>(url('/timeline/values', p), signal, { quiet: true })).values
  },
```

`streamUrlState.ts`:

```ts
const ENTITY_TYPE = /^[a-z][a-z0-9_]{0,63}$/
```

This replaces the existing `ENTITY_TYPE`; `parseSource` keeps using it. In `parseDimension`, before `return null`:

```ts
  if (raw.startsWith('entity:') && ENTITY_TYPE.test(raw.slice(7))) return raw as LaneDimension
```

In `parseFilter`:

```ts
  const keyEnd = rest.startsWith('header:') || rest.startsWith('json:') || rest.startsWith('entity:')
    ? rest.indexOf(':', rest.indexOf(':') + 1) : rest.indexOf(':')
```

`streamView.ts`, in `chipMatches` before the JSON branch:

```ts
  const type = entityTypeOf(chip.key)
  if (type !== null) {
    // Events carry their first entity route only: another type's route says nothing about this type.
    if (!e.entity) return chip.value === NONE_LANE
    return e.entity.type === type ? e.entity.id === chip.value : null
  }
```

In `dimSupport`, judge entity chips like JSON chips: `if (!chip.key.startsWith('json:') && !chip.key.startsWith('entity:')) return ok`.

- [ ] **Step 4: Run the tests and types**

Run: `cd ui && pnpm exec vitest run && pnpm exec tsc -b && rm -f tsconfig.tsbuildinfo`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add ui/src/api ui/src/components/stream
git commit -m "Stream timeline UI: entity dimensions and the fields / values client

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 7: Panel-prefixed URL state

**Files:**
- Modify: `ui/src/components/stream/streamUrlState.ts`
- Create: `ui/src/components/stream/streamPanels.ts`
- Modify: `ui/src/hooks/useStreamUrlState.ts`
- Test: `ui/src/components/stream/streamUrlState.test.ts`, `ui/src/components/stream/streamPanels.test.ts` (new), `ui/src/hooks/useStreamUrlState.test.tsx`
- Update: every test that reads owned params back from the URL (see Step 6)

**Interfaces:**
- Produces:
  - `MAX_PANELS = 6`.
  - `emptyStreamState()` → `StreamUrlState`.
  - `parsePanels(search)` → `StreamUrlState[]` (at least one).
  - `applyPanelsToSearch(search, panels)` → `string`.
  - `parseStreamSearch(search, panel = 0)`.
  - `applyStreamToSearch(search, s, panel = 0)`: a new selection in `panel` clears every other panel's `selected`.
  - `addPanel(panels, s)` → `StreamUrlState[] | null` (null when full); `removePanel(panels, i)`; `movePanel(panels, i, dir: -1 | 1)`.
  - `useStreamUrlState(panel = 0)`; `usePanelsUrlState()` → `[StreamUrlState[], (update: (ps: StreamUrlState[]) => StreamUrlState[]) => void]`.

- [ ] **Step 1: Write the failing tests**

`streamUrlState.test.ts`:

```ts
describe('panels', () => {
  it('reads legacy unprefixed params as panel 0', () => {
    expect(parsePanels('?src=topics:a&lanes=partition&from=1')).toEqual([
      { ...emptyStreamState(), source: { kind: 'topics', topics: ['a'] }, lanesBy: 'partition' },
    ])
  })

  it('reads prefixed panels and ignores legacy params once a prefixed one exists', () => {
    const ps = parsePanels('?lanes=topic&p1.src=topics:b&p0.src=topics:a&p0.f=dim:topic:x&p9.src=topics:z')
    expect(ps.map(p => p.source)).toEqual([{ kind: 'topics', topics: ['a'] }, { kind: 'topics', topics: ['b'] }])
    expect(ps[0].lanesBy).toBeNull()
    expect(ps[0].filters).toEqual([{ mode: 'dim', key: 'topic', value: 'x' }])
  })

  it('writes prefixed params, drops legacy ones and keeps other segments byte-for-byte', () => {
    const next = applyPanelsToSearch('?from=2026-01-01T00%3A00%3A00Z&lanes=topic&x=%7E',
      [{ ...emptyStreamState(), source: { kind: 'topics', topics: ['a'] } }, { ...emptyStreamState(), lanesBy: 'messageType' }])
    expect(next).toBe('?from=2026-01-01T00%3A00%3A00Z&x=%7E&p0.src=topics%3Aa&p1.lanes=messageType')
  })

  it('round-trips and leaves an unchanged legacy link alone', () => {
    const legacy = '?src=topics%3Aa&lanes=partition'
    expect(applyPanelsToSearch(legacy, parsePanels(legacy))).toBe(legacy)
    const s = { ...emptyStreamState(), source: { kind: 'topics', topics: ['a'] } as const, pinned: ['p 1'] }
    expect(parsePanels(applyPanelsToSearch('', [s, s]))).toEqual([s, s])
  })

  it('caps panels at 6', () => {
    const many = Array.from({ length: 8 }, (_, i) => ({ ...emptyStreamState(), lanesBy: 'topic' as const, pinned: [`${i}`] }))
    expect(parsePanels(applyPanelsToSearch('', many))).toHaveLength(MAX_PANELS)
  })

  it('a new selection in one panel closes the others', () => {
    const sel = { topic: 't', partition: 0, offset: 1 }
    const start = applyPanelsToSearch('', [{ ...emptyStreamState(), selected: sel }, { ...emptyStreamState(), lanesBy: 'topic' }])
    const next = applyStreamToSearch(start, { ...parseStreamSearch(start, 1), selected: { ...sel, offset: 2 } }, 1)
    expect(parsePanels(next).map(p => p.selected?.offset ?? null)).toEqual([null, 2])
    // re-writing panel 0 with its unchanged selection does not close panel 1's
    const again = applyStreamToSearch(next, parseStreamSearch(next, 0), 0)
    expect(parsePanels(again).map(p => p.selected?.offset ?? null)).toEqual([null, 2])
  })
})
```

`streamPanels.test.ts`:

```ts
import { describe, expect, it } from 'vitest'
import { addPanel, movePanel, removePanel } from './streamPanels'
import { emptyStreamState, MAX_PANELS } from './streamUrlState'

const p = (n: string) => ({ ...emptyStreamState(), pinned: [n] })

describe('streamPanels', () => {
  it('adds up to the cap', () => {
    expect(addPanel([p('a')], p('b'))?.map(x => x.pinned[0])).toEqual(['a', 'b'])
    expect(addPanel(Array.from({ length: MAX_PANELS }, (_, i) => p(String(i))), p('x'))).toBeNull()
  })
  it('removes, keeping at least one panel', () => {
    expect(removePanel([p('a'), p('b')], 0).map(x => x.pinned[0])).toEqual(['b'])
    expect(removePanel([p('a')], 0)).toEqual([emptyStreamState()])
  })
  it.each([[0, 1, ['b', 'a', 'c']], [2, -1, ['a', 'c', 'b']], [0, -1, ['a', 'b', 'c']], [2, 1, ['a', 'b', 'c']]] as const)(
    'moves panel %i by %i', (i, dir, expected) => {
      expect(movePanel([p('a'), p('b'), p('c')], i, dir).map(x => x.pinned[0])).toEqual(expected)
    })
})
```

- [ ] **Step 2: Run them to verify they fail**

Run: `cd ui && pnpm exec vitest run src/components/stream/streamUrlState.test.ts src/components/stream/streamPanels.test.ts`
Expected: FAIL (`parsePanels` not exported).

- [ ] **Step 3: Implement `streamUrlState.ts`**

Replace `OWNED`, `parseStreamSearch` and `applyStreamToSearch` with:

```ts
export const MAX_PANELS = 6
const FIELDS = new Set(['src', 'lanes', 'colour', 'f', 'pin', 'hide', 'ord', 'lc', 'sel'])
const PREFIXED = /^p(\d+)\.(src|lanes|colour|f|pin|hide|ord|lc|sel)$/

/** An owned param name: `<field>` (legacy, panel 0) or `p<i>.<field>`. Null for anything else. */
function ownedParam(name: string): { panel: number | null; field: string } | null {
  if (FIELDS.has(name)) return { panel: null, field: name }
  const m = PREFIXED.exec(name)
  return m ? { panel: Number(m[1]), field: m[2] } : null
}

export function emptyStreamState(): StreamUrlState {
  return { ...EMPTY_STREAM_URL_STATE, filters: [], pinned: [], hidden: [], order: [], colours: Object.create(null) as Record<string, string> }
}

function applyField(s: StreamUrlState, field: string, value: string): void {
  switch (field) {
    case 'src': s.source = parseSource(value); break
    case 'lanes': s.lanesBy = parseDimension(value); break
    case 'colour': s.colourBy = parseDimension(value); break
    case 'f': { const f = parseFilter(value); if (f) s.filters.push(f); break }
    case 'pin': if (value) s.pinned.push(value); break
    case 'hide': if (value) s.hidden.push(value); break
    case 'ord': if (value) s.order.push(value); break
    case 'lc': {
      const hex = value.slice(0, 6)
      if (value[6] === ':' && HEX6.test(hex) && value.length > 7) s.colours[value.slice(7)] = `#${hex.toLowerCase()}`
      break
    }
    case 'sel': s.selected = parseSelected(value); break
    default: break
  }
}

/** Every panel's state. Legacy unprefixed params are panel 0 when no prefixed param exists. Panels past 6 are ignored. */
export function parsePanels(search: string): StreamUrlState[] {
  const named: { panel: number | null; field: string; value: string }[] = []
  for (const seg of segments(search)) {
    const eq = seg.indexOf('=')
    if (eq < 0) continue
    const owned = ownedParam(seg.slice(0, eq))
    const value = owned && decode(seg.slice(eq + 1))
    if (owned && value !== null) named.push({ ...owned, value })
  }
  const prefixed = named.some(n => n.panel !== null)
  const panels: StreamUrlState[] = []
  for (const n of named) {
    const i = prefixed ? n.panel : 0
    if (i === null || i >= MAX_PANELS) continue
    while (panels.length <= i) panels.push(emptyStreamState())
    applyField(panels[i], n.field, n.value)
  }
  return panels.length ? panels : [emptyStreamState()]
}

export function parseStreamSearch(search: string, panel = 0): StreamUrlState {
  return parsePanels(search)[panel] ?? emptyStreamState()
}

const encodePanels = (panels: StreamUrlState[]) =>
  panels.slice(0, MAX_PANELS).flatMap((p, i) => ownedSegments(p).map(seg => `p${i}.${seg}`))

/**
 * Rewrites only the owned params (prefixed and legacy), after every other raw segment (kept byte-for-byte).
 * Returns `search` itself when the encoded state already equals what it holds (an unchanged legacy link stays legacy).
 */
export function applyPanelsToSearch(search: string, panels: StreamUrlState[]): string {
  const wanted = encodePanels(panels)
  if (encodePanels(parsePanels(search)).join('&') === wanted.join('&')) return search
  const kept = segments(search).filter(seg => ownedParam(seg.split('=')[0]) === null)
  kept.push(...wanted)
  return kept.length ? `?${kept.join('&')}` : ''
}

const selKey = (r: SelectedRef | null) => (r ? `${r.topic}:${r.partition}:${r.offset}` : null)

/** Writes one panel. A NEW selection there closes the others: one side panel is open at a time. */
export function applyStreamToSearch(search: string, s: StreamUrlState, panel = 0): string {
  const panels = parsePanels(search)
  while (panels.length <= panel) panels.push(emptyStreamState())
  const isNewSelection = s.selected !== null && selKey(s.selected) !== selKey(panels[panel].selected)
  panels[panel] = s
  if (isNewSelection) panels.forEach((p, i) => { if (i !== panel && p.selected) panels[i] = { ...p, selected: null } })
  return applyPanelsToSearch(search, panels)
}
```

Keep `ownedSegments` unchanged (it emits `name=value`). Keep `EMPTY_STREAM_URL_STATE` exported for existing imports.

- [ ] **Step 4: Implement `streamPanels.ts` and the hooks**

```ts
import { emptyStreamState, MAX_PANELS, type StreamUrlState } from './streamUrlState'

/** Appends a panel; null when the page already holds MAX_PANELS. */
export function addPanel(panels: StreamUrlState[], s: StreamUrlState): StreamUrlState[] | null {
  return panels.length >= MAX_PANELS ? null : [...panels, s]
}

/** Removes panel `i`; the page always keeps one (empty) panel. */
export function removePanel(panels: StreamUrlState[], i: number): StreamUrlState[] {
  const rest = panels.filter((_, j) => j !== i)
  return rest.length ? rest : [emptyStreamState()]
}

/** Swaps panel `i` with its neighbour in `dir`; unchanged at either end. */
export function movePanel(panels: StreamUrlState[], i: number, dir: -1 | 1): StreamUrlState[] {
  const j = i + dir
  if (j < 0 || j >= panels.length) return panels
  const out = [...panels]
  ;[out[i], out[j]] = [out[j], out[i]]
  return out
}
```

`useStreamUrlState.ts`:

```ts
export function useStreamUrlState(panel = 0): [StreamUrlState, (update: (s: StreamUrlState) => StreamUrlState) => void] {
  const router = useRouter()
  const raw = useSyncExternalStore(cb => router.history.subscribe(cb), () => router.history.location.search)
  const state = useMemo(() => parseStreamSearch(raw, panel), [raw, panel])
  const set = useCallback((update: (s: StreamUrlState) => StreamUrlState) => {
    const loc = router.history.location
    const next = applyStreamToSearch(loc.search, update(parseStreamSearch(loc.search, panel)), panel)
    if (next !== loc.search) router.history.replace(`${loc.pathname}${next}${loc.hash}`)
  }, [router, panel])
  return [state, set]
}

/** All panels at once (add, remove, move). */
export function usePanelsUrlState(): [StreamUrlState[], (update: (ps: StreamUrlState[]) => StreamUrlState[]) => void] {
  const router = useRouter()
  const raw = useSyncExternalStore(cb => router.history.subscribe(cb), () => router.history.location.search)
  const panels = useMemo(() => parsePanels(raw), [raw])
  const set = useCallback((update: (ps: StreamUrlState[]) => StreamUrlState[]) => {
    const loc = router.history.location
    const next = applyPanelsToSearch(loc.search, update(parsePanels(loc.search)))
    if (next !== loc.search) router.history.replace(`${loc.pathname}${next}${loc.hash}`)
  }, [router])
  return [panels, set]
}
```

`StreamTimeline` gets a prop `panel?: number` (default 0) and calls `useStreamUrlState(panel)`.

- [ ] **Step 5: Run the new tests**

Run: `cd ui && pnpm exec vitest run src/components/stream/streamUrlState.test.ts src/components/stream/streamPanels.test.ts src/hooks/useStreamUrlState.test.tsx`
Expected: the new tests pass. Older assertions that read unprefixed names back from the URL now fail.

- [ ] **Step 6: Update tests that read owned params back**

Find them with `grep -rn "get('\(src\|lanes\|colour\|f\|pin\|hide\|ord\|lc\|sel\)')\|getAll('\(f\|pin\|hide\|ord\|lc\)')" ui/src ui/e2e`. Change each read to the `p0.` name, e.g. `get('sel')` → `get('p0.sel')`, `getAll('f')` → `getAll('p0.f')`. Mount URLs may keep the legacy form: they now also test legacy reading. Expected-search string literals change to the prefixed form. Do not change what a test checks, only the param names.

- [ ] **Step 7: Run everything**

Run: `cd ui && pnpm exec vitest run && pnpm exec tsc -b && rm -f tsconfig.tsbuildinfo && pnpm exec playwright test e2e/stream-timeline.e2e.ts`
Expected: all PASS.

- [ ] **Step 8: Commit**

```bash
git add ui/src ui/e2e
git commit -m "Stream timeline UI: panel-prefixed URL state (p0. to p5.), legacy links read as panel 0

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 8: Remembered grouping, first-visit default, entity lane options, unattributed note

**Files:**
- Create: `ui/src/components/stream/streamGrouping.ts`, `ui/src/components/stream/streamGrouping.test.ts`
- Create: `ui/src/hooks/useStreamGrouping.ts`
- Modify: `ui/src/components/stream/StreamTimeline.tsx`, `ui/src/components/stream/StreamToolbar.tsx`
- Modify: `ui/src/hooks/useStreamData.ts`, `ui/src/components/stream/stream.css`
- Test: `ui/src/hooks/useStreamData.test.tsx`, `ui/src/components/stream/StreamTimeline.test.tsx`; e2e mock in `ui/e2e/stream-timeline.e2e.ts`

**Interfaces:**
- Consumes: Task 6's `streamTimelineApi.fields`, `FieldsResponse`, `entityTypeOf`; Task 7's `useStreamUrlState(panel)`.
- Produces:
  - `Grouping { lanesBy: LaneDimension; colourBy: LaneDimension | null }`.
  - `GROUPING_KEY_PREFIX`; `sourceKey(s)`; `readGrouping(s, storage?)`; `writeGrouping(s, g, storage?)`; `sourceDefaultLanes(s)`; `firstVisitLanes(s, fields)`.
  - `resolveGrouping(source, url, remembered, fields, fieldsSettled, routeDefault)` → `Grouping | null`.
  - `useStreamGrouping(source, url, routeDefault, view)` → `{ grouping: Grouping | null; fields: FieldsResponse | null; fieldsQuery: UseQueryResult<FieldsResponse>; remember(g: Grouping): void }`.
  - `FIELDS_SAMPLE = 500`.
  - `StreamData.unattributed: number | null`.
  - `StreamToolbar` props `entityTypes?: string[]` and `fields?: FieldsResponse | null`.

Rules:
- The URL's `lanes` always wins, with the URL's `colour`.
- Otherwise the remembered `{lanesBy, colourBy}` for `sourceKey`, with the URL's `colour` winning over the remembered one. A remembered `entity:<type>` lane or colour is ignored once `fields` shows the type is not routed any more.
- Otherwise, once `fields` has answered or failed:
  1. for a topics source, its first routed entity type;
  2. otherwise `messageType` if `fields.messageTypes`;
  3. otherwise `partition` for one topic and `topic` for several topics or an entity.
- The data query waits (`null`) until the grouping is known. The fields query: key `['stream', 'fields', sourceKey]`, `FIELDS_SAMPLE` rows of the current view, `staleTime` 60 s, no retry.
- Changing lanes or colour writes the remembered grouping. `localStorage` failures are silent.

- [ ] **Step 1: Write the failing pure tests** (`streamGrouping.test.ts`)

```ts
import { describe, expect, it } from 'vitest'
import {
  firstVisitLanes, GROUPING_KEY_PREFIX, readGrouping, resolveGrouping, sourceKey, writeGrouping, type Grouping,
} from './streamGrouping'

const topics = (...t: string[]) => ({ kind: 'topics', topics: t }) as const
const entity = { kind: 'entity', type: 'order', id: 'o1' } as const
const mem = () => {
  const m = new Map<string, string>()
  return { getItem: (k: string) => m.get(k) ?? null, setItem: (k: string, v: string) => { m.set(k, v) }, m }
}

describe('streamGrouping', () => {
  it('keys a source by its sorted topics or its entity type', () => {
    expect(sourceKey(topics('b', 'a'))).toBe('a,b')
    expect(sourceKey(entity)).toBe('entity:order')
  })

  it('writes and reads a grouping, and ignores broken or unavailable storage', () => {
    const s = mem()
    writeGrouping(topics('a'), { lanesBy: 'entity:fixture', colourBy: 'messageType' }, s)
    expect(s.m.get(`${GROUPING_KEY_PREFIX}a`)).toBe('{"lanesBy":"entity:fixture","colourBy":"messageType"}')
    expect(readGrouping(topics('a'), s)).toEqual({ lanesBy: 'entity:fixture', colourBy: 'messageType' })
    s.m.set(`${GROUPING_KEY_PREFIX}a`, '{"lanesBy":"nope"}')
    expect(readGrouping(topics('a'), s)).toBeNull()
    s.m.set(`${GROUPING_KEY_PREFIX}a`, 'not json')
    expect(readGrouping(topics('a'), s)).toBeNull()
    const throwing = { getItem: () => { throw new Error('denied') }, setItem: () => { throw new Error('denied') } }
    expect(readGrouping(topics('a'), throwing)).toBeNull()
    expect(() => writeGrouping(topics('a'), { lanesBy: 'topic', colourBy: null }, throwing)).not.toThrow()
  })

  it.each([
    [topics('a'), { entityTypes: ['fixture', 'sport'], messageTypes: true }, 'entity:fixture'],
    [topics('a'), { entityTypes: [], messageTypes: true }, 'messageType'],
    [topics('a'), { entityTypes: [], messageTypes: false }, 'partition'],
    [topics('a', 'b'), { entityTypes: [], messageTypes: false }, 'topic'],
    [entity, { entityTypes: [], messageTypes: true }, 'messageType'],
    [entity, null, 'topic'],
  ] as const)('first visit to %j with %j uses %s', (source, fields, expected) => {
    expect(firstVisitLanes(source, fields)).toBe(expected)
  })

  const remembered: Grouping = { lanesBy: 'entity:fixture', colourBy: 'messageType' }
  it.each([
    ['the URL wins', { lanesBy: 'partition', colourBy: null }, remembered, null, true, { lanesBy: 'partition', colourBy: null }],
    ['remembered, URL colour wins', { lanesBy: null, colourBy: 'topic' }, remembered, null, false, { lanesBy: 'entity:fixture', colourBy: 'topic' }],
    ['remembered colour', { lanesBy: null, colourBy: null }, remembered, null, false, remembered],
    ['stale remembered entity type', { lanesBy: null, colourBy: null }, remembered,
      { entityTypes: [], messageTypes: false }, true, { lanesBy: 'partition', colourBy: null }],
    ['waits for fields', { lanesBy: null, colourBy: null }, null, null, false, null],
    ['first visit', { lanesBy: null, colourBy: null }, null, { entityTypes: ['order'], messageTypes: false }, true,
      { lanesBy: 'entity:order', colourBy: null }],
  ] as const)('%s', (_name, url, rem, fields, settled, expected) => {
    expect(resolveGrouping(topics('a'), url, rem, fields, settled, 'topic')).toEqual(expected)
  })

  it('uses the route default before a source is chosen', () => {
    expect(resolveGrouping(null, { lanesBy: null, colourBy: null }, null, null, false, 'topic')).toEqual({ lanesBy: 'topic', colourBy: null })
  })
})
```

- [ ] **Step 2: Run to verify it fails**

Run: `cd ui && pnpm exec vitest run src/components/stream/streamGrouping.test.ts`
Expected: FAIL (module missing).

- [ ] **Step 3: Implement `streamGrouping.ts`**

```ts
import { entityTypeOf, type FieldsResponse, type LaneDimension, type StreamSource } from '../../api/streamTimeline'
import { parseDimension } from './streamUrlState'

export const GROUPING_KEY_PREFIX = 'joxette.timeline.grouping.'

export interface Grouping { lanesBy: LaneDimension; colourBy: LaneDimension | null }
type Storage = { getItem(k: string): string | null; setItem(k: string, v: string): void }
type FieldsLike = Pick<FieldsResponse, 'entityTypes' | 'messageTypes'>

function browserStorage(): Storage | null {
  try {
    return window.localStorage
  } catch {
    return null
  }
}

/** The sorted topic list, or `entity:<type>`. */
export function sourceKey(s: StreamSource): string {
  return s.kind === 'topics' ? [...s.topics].sort().join(',') : `entity:${s.type}`
}

export function readGrouping(s: StreamSource, storage: Storage | null = browserStorage()): Grouping | null {
  try {
    const raw = storage?.getItem(GROUPING_KEY_PREFIX + sourceKey(s))
    if (!raw) return null
    const v = JSON.parse(raw) as { lanesBy?: unknown; colourBy?: unknown }
    const lanesBy = parseDimension(typeof v.lanesBy === 'string' ? v.lanesBy : null)
    if (!lanesBy) return null
    return { lanesBy, colourBy: parseDimension(typeof v.colourBy === 'string' ? v.colourBy : null) }
  } catch {
    return null
  }
}

export function writeGrouping(s: StreamSource, g: Grouping, storage: Storage | null = browserStorage()): void {
  try {
    storage?.setItem(GROUPING_KEY_PREFIX + sourceKey(s), JSON.stringify({ lanesBy: g.lanesBy, colourBy: g.colourBy }))
  } catch {
    // private mode, quota, blocked storage: the default is used next time
  }
}

/** The backend's own default: partition for one topic, topic for several topics or an entity. */
export function sourceDefaultLanes(s: StreamSource): LaneDimension {
  return s.kind === 'topics' && s.topics.length === 1 ? 'partition' : 'topic'
}

export function firstVisitLanes(s: StreamSource, fields: FieldsLike | null): LaneDimension {
  if (fields && s.kind === 'topics' && fields.entityTypes.length > 0) return `entity:${fields.entityTypes[0]}`
  if (fields?.messageTypes) return 'messageType'
  return sourceDefaultLanes(s)
}

const routedOrUnknown = (d: LaneDimension | null, fields: FieldsLike | null) => {
  const type = d ? entityTypeOf(d) : null
  return type === null || fields === null || fields.entityTypes.includes(type)
}

/**
 * The panel's grouping: the URL wins, then the remembered choice, then the first-visit default.
 * Null while the default still waits for /timeline/fields.
 */
export function resolveGrouping(source: StreamSource | null, url: { lanesBy: LaneDimension | null; colourBy: LaneDimension | null },
                                remembered: Grouping | null, fields: FieldsLike | null, fieldsSettled: boolean,
                                routeDefault: LaneDimension): Grouping | null {
  if (url.lanesBy) return { lanesBy: url.lanesBy, colourBy: url.colourBy }
  if (!source) return { lanesBy: routeDefault, colourBy: url.colourBy }
  if (remembered && routedOrUnknown(remembered.lanesBy, fields)) {
    const colourBy = url.colourBy ?? (routedOrUnknown(remembered.colourBy, fields) ? remembered.colourBy : null)
    return { lanesBy: remembered.lanesBy, colourBy }
  }
  if (!fieldsSettled) return null
  return { lanesBy: firstVisitLanes(source, fields), colourBy: url.colourBy }
}
```

- [ ] **Step 4: Run the pure tests**

Run: `cd ui && pnpm exec vitest run src/components/stream/streamGrouping.test.ts`
Expected: PASS.

- [ ] **Step 5: Implement the hook and wire it**

`hooks/useStreamGrouping.ts`:

```ts
import { useCallback, useMemo, useRef, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { streamTimelineApi, type LaneDimension, type StreamSource } from '../api/streamTimeline'
import { readGrouping, resolveGrouping, sourceKey, writeGrouping, type Grouping } from '../components/stream/streamGrouping'
import type { View } from '../components/stream/streamLayout'

/** Rows /timeline/fields samples for the pickers and the first-visit default. */
export const FIELDS_SAMPLE = 500

export function useStreamGrouping(source: StreamSource | null, url: { lanesBy: LaneDimension | null; colourBy: LaneDimension | null },
                                  routeDefault: LaneDimension, view: View) {
  const viewRef = useRef(view)
  viewRef.current = view
  const key = source ? sourceKey(source) : ''
  const fieldsQuery = useQuery({
    queryKey: ['stream', 'fields', key],
    enabled: source !== null,
    queryFn: ({ signal }) => streamTimelineApi.fields(source!, viewRef.current.t0, viewRef.current.t1, FIELDS_SAMPLE, signal),
    staleTime: 60_000,
    retry: false,
  })
  const [version, setVersion] = useState(0)
  // eslint-disable-next-line react-hooks/exhaustive-deps -- version re-reads storage after remember()
  const remembered = useMemo(() => (source ? readGrouping(source) : null), [key, version])
  const fields = fieldsQuery.data ?? null
  const settled = fieldsQuery.isSuccess || fieldsQuery.isError
  const grouping = resolveGrouping(source, url, remembered, fields, settled, routeDefault)
  const remember = useCallback((g: Grouping) => {
    if (!source) return
    writeGrouping(source, g)
    setVersion(v => v + 1)
  }, [source])
  return { grouping, fields, fieldsQuery, remember }
}
```

`StreamTimeline.tsx`:
- Replace `const lanesBy = url.lanesBy ?? defaultLanesBy` and `const colourBy = url.colourBy` with:

```ts
  const { grouping, fields, remember: rememberGrouping } = useStreamGrouping(source, url, defaultLanesBy, view)
  const lanesBy = grouping?.lanesBy ?? defaultLanesBy
  const colourBy = grouping?.colourBy ?? null
```

  `view` is declared after these lines today; move this block below the `view` memo.
- The data query waits: `const query = useMemo(() => (source && grouping ? { … } : null), […, grouping])`.
- `onLanesBy`: after `setUrlNow(...)`, call `rememberGrouping({ lanesBy: d, colourBy })`. `onColourBy`: `rememberGrouping({ lanesBy, colourBy: d })`.
- Pass `entityTypes={fields?.entityTypes ?? []}` and `fields={fields}` to `StreamToolbar`.
- While `source && !grouping`, show `<div className="sv-empty">Choosing lanes…</div>` where the empty-source message shows.
- The unattributed note, under the legend:

```tsx
      {data.unattributed ? (
        <div className="sv-unattributed" role="note" data-testid="stream-unattributed">
          {short(data.unattributed)} events in the loaded range have no {entityTypeOf(lanesBy) ?? entityTypeOf(colourBy ?? '')}
        </div>
      ) : null}
```

`StreamToolbar.tsx`, `DimensionPicker`: add `entityTypes: string[]`. Build the options from `BASIC` plus one per type, keeping the current value even when it is not routed (yet):

```ts
  const entityOptions = [...new Set([...entityTypes.map(t => `entity:${t}`), ...(value?.startsWith('entity:') ? [value] : [])])]
    .map(v => ({ value: v, label: `Entity · ${v.slice(7)}` }))
```

Render `{entityOptions.map(o => <option key={o.value} value={o.value}>{o.label}</option>)}` after `BASIC`. `kind` already equals `value` for entity dimensions.

`useStreamData.ts`: give `MergedDensity` `unattributed: number | null`. In `mergeDensity`, sum `c.response.unattributed` over the chunks that report a number (null when none do), and expose it as `StreamData.unattributed`.

`stream.css`: `.sv-unattributed { padding: 2px 10px; color: var(--ink-secondary); font: 0.75rem var(--font-body); }`

- [ ] **Step 6: Write the wiring tests**

`useStreamData.test.tsx` (or the `mergeDensity` unit tests):

```ts
  it('sums unattributed across chunks, null when no chunk reports it', () => {
    const r = (u: number | null) => ({ response: { ...EMPTY_DENSITY, unattributed: u }, fetchedAtMs: 0 })
    expect(mergeDensity([r(2), r(3)], [], 60, false).unattributed).toBe(5)
    expect(mergeDensity([r(null)], [], 60, false).unattributed).toBeNull()
  })
```

`EMPTY_DENSITY` is a `DensityResponse` with no lanes; define it in the test if the file has none.

`StreamTimeline.test.tsx`:
- In `beforeEach`, add `fieldsSpy = vi.spyOn(streamTimelineApi, 'fields').mockResolvedValue({ paths: [], entityTypes: [], messageTypes: false, sampled: 0 })` and `localStorage.clear()`.
- Tests that depended on `topic` lanes for a single-topic source should pass `lanes=topic` in their mount URL. Then add:

```ts
  it('first visit groups by the routed entity type, and a lanes change is remembered per source', async () => {
    fieldsSpy.mockResolvedValue({ paths: [], entityTypes: ['order'], messageTypes: true, sampled: 1 })
    mount('/?src=topics:orders')
    await waitFor(() => expect(densitySpy.mock.calls.at(-1)?.[0].lanesBy).toBe('entity:order'))
    fireEvent.change(screen.getByRole('combobox', { name: 'Lanes' }), { target: { value: 'messageType' } })
    expect(JSON.parse(localStorage.getItem('joxette.timeline.grouping.orders')!)).toEqual({ lanesBy: 'messageType', colourBy: null })
  })

  it('an explicit lanes= wins over the remembered grouping', async () => {
    localStorage.setItem('joxette.timeline.grouping.orders', '{"lanesBy":"messageType","colourBy":null}')
    mount('/?src=topics:orders&lanes=partition')
    await waitFor(() => expect(densitySpy.mock.calls.at(-1)?.[0].lanesBy).toBe('partition'))
  })
```

`fieldsSpy` is declared with the file's other spies. The `Lanes` select's accessible role may be `combobox` (a `<select>`); match the existing tests' query for it.

`e2e/stream-timeline.e2e.ts`, in the mock setup (before `return mock`):

```ts
  await page.route(`${API}/v1/timeline/fields**`, route => route.fulfill({ json: {
    paths: [{ path: '$.status', present: 1, distinct: 2, sampleValues: ['PAID', 'OPEN'] }], entityTypes: [], messageTypes: true, sampled: 10 } }))
```

Existing e2e tests that assume partition/topic lanes add an explicit `lanes=` to their URL if they now get `messageType`.

- [ ] **Step 7: Run everything**

Run: `cd ui && pnpm exec vitest run && pnpm exec tsc -b && rm -f tsconfig.tsbuildinfo && pnpm exec playwright test e2e/stream-timeline.e2e.ts`
Expected: all PASS.

- [ ] **Step 8: Commit**

```bash
git add ui/src ui/e2e
git commit -m "Stream timeline UI: remembered grouping per source, entity lanes in the pickers, unattributed note

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 9: `StreamCombobox`, path and value autocomplete

**Files:**
- Create: `ui/src/components/stream/StreamCombobox.tsx`, `ui/src/components/stream/StreamCombobox.test.tsx`
- Create: `ui/src/components/stream/streamSuggest.ts`, `ui/src/components/stream/streamSuggest.test.ts`
- Modify: `ui/src/components/stream/StreamToolbar.tsx`, `ui/src/components/stream/StreamLanes.tsx`, `ui/src/components/stream/StreamTimeline.tsx`, `ui/src/components/stream/stream.css`
- Test: `ui/src/components/stream/StreamTimeline.test.tsx`, `ui/e2e/stream-timeline.e2e.ts`

**Interfaces:**
- Consumes: Task 6's `values`, `FieldsResponse`, `LOW_CARDINALITY`; Task 8's `fields` on the toolbar.
- Produces:
  - `ComboOption { value: string; label?: string; hint?: string; group?: string; mark?: string }`.
  - `StreamCombobox` props: `label`, `value`, `onChange(text)`, `onCommit(value)`, `onCancel?()`, `onBlur?()`, `suggest(text, signal)`, `suggestKey`, `placeholder?`, `size?`, `autoFocus?`, `invalid?`, `className?`, `testId?`.
  - `SUGGEST_DEBOUNCE_MS = 200`.
  - `pathOptions(fields, text)` → `ComboOption[]`.
  - `ValueSuggest = (dim: FilterKey, prefix: string, signal: AbortSignal) => Promise<ComboOption[]>`.
  - `StreamToolbar` prop `suggestValues?: ValueSuggest`; `StreamLanes` props `suggestValues?: ValueSuggest` and `lanesBy: LaneDimension`.

Where autocomplete appears:

| Input | Suggestions |
|---|---|
| Lanes / Colour "JSON path…" box | Detected paths from `fields`, no request. Low-cardinality paths first, marked "good lane"; free text still commits. |
| A chip's value editor | `/timeline/values` for the chip's key, prefix = the typed text. |
| "Add filter" box | Once the text has a valid key and its `:` (`json:$.status:`), the values of that key with prefix = the rest. Picking one fills `key:value` and adds the chip. |
| A new "Pin a lane" box at the top of the gutter | Values of the current lanes dimension; picking one pins it. |

Empty and error states are inline in the list: "Loading…", "No suggestions", "Suggestions unavailable" (503) or "Could not load suggestions". Free text always works.

- [ ] **Step 1: Write the failing tests**

`streamSuggest.test.ts`:

```ts
import { describe, expect, it } from 'vitest'
import { pathOptions } from './streamSuggest'

const fields = { entityTypes: [], messageTypes: false, sampled: 10, paths: [
  { path: '$.id', present: 1, distinct: 1000, sampleValues: ['1'] },
  { path: '$.status', present: 0.9, distinct: 3, sampleValues: ['PAID'] },
  { path: '$.order.state', present: 0.5, distinct: 12, sampleValues: ['x'] },
] }

describe('pathOptions', () => {
  it('lists low-cardinality paths first, marked, then the rest, filtered by the typed text', () => {
    expect(pathOptions(fields, '').map(o => [o.value, o.mark ?? null, o.group])).toEqual([
      ['$.status', 'good lane', 'Detected fields'], ['$.order.state', 'good lane', 'Detected fields'], ['$.id', null, 'Detected fields'],
    ])
    expect(pathOptions(fields, '$.or').map(o => o.value)).toEqual(['$.order.state'])
    expect(pathOptions(fields, '').find(o => o.value === '$.id')!.hint).toBe('100% · 1000+ values')
    expect(pathOptions(null, '')).toEqual([])
  })
})
```

`StreamCombobox.test.tsx`:

```tsx
// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest'
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { useState } from 'react'
import { StreamCombobox, SUGGEST_DEBOUNCE_MS } from './StreamCombobox'
import { StreamUnavailableError } from '../../api/streamTimeline'

function Host({ suggest, onCommit }: { suggest: (t: string) => Promise<{ value: string }[]>; onCommit: (v: string) => void }) {
  const [v, setV] = useState('')
  return (
    <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
      <StreamCombobox label="Value" value={v} onChange={setV} onCommit={onCommit} suggest={t => suggest(t)} suggestKey={['t']} />
    </QueryClientProvider>
  )
}

afterEach(() => { cleanup(); vi.useRealTimers() })

describe('StreamCombobox', () => {
  it('debounces, lists options, moves with the arrows and commits with Enter', async () => {
    vi.useFakeTimers()
    const suggest = vi.fn(async (t: string) => [{ value: `${t}1` }, { value: `${t}2` }])
    const onCommit = vi.fn()
    render(<Host suggest={suggest} onCommit={onCommit} />)
    const box = screen.getByRole('combobox', { name: 'Value' })
    fireEvent.focus(box)
    fireEvent.change(box, { target: { value: 'a' } })
    fireEvent.change(box, { target: { value: 'ab' } })
    await act(async () => { await vi.advanceTimersByTimeAsync(SUGGEST_DEBOUNCE_MS) })
    expect(suggest).toHaveBeenLastCalledWith('ab')
    expect(suggest.mock.calls.filter(c => c[0] === 'a')).toHaveLength(0)
    expect(box.getAttribute('aria-expanded')).toBe('true')
    fireEvent.keyDown(box, { key: 'ArrowDown' })
    fireEvent.keyDown(box, { key: 'ArrowDown' })
    expect(box.getAttribute('aria-activedescendant')).toBe(screen.getAllByRole('option')[1].id)
    fireEvent.keyDown(box, { key: 'Enter' })
    expect(onCommit).toHaveBeenCalledWith('ab2')
  })

  it('commits free text with Enter and closes with Escape', async () => {
    const onCommit = vi.fn()
    render(<Host suggest={async () => []} onCommit={onCommit} />)
    const box = screen.getByRole('combobox', { name: 'Value' })
    fireEvent.focus(box)
    fireEvent.change(box, { target: { value: 'free' } })
    fireEvent.keyDown(box, { key: 'Escape' })
    expect(box.getAttribute('aria-expanded')).toBe('false')
    fireEvent.keyDown(box, { key: 'Enter' })
    expect(onCommit).toHaveBeenCalledWith('free')
  })

  it('says suggestions are unavailable on a 503 and keeps free text', async () => {
    render(<Host suggest={async () => { throw new StreamUnavailableError('timed out') }} onCommit={() => {}} />)
    const box = screen.getByRole('combobox', { name: 'Value' })
    fireEvent.focus(box)
    expect(await screen.findByText('Suggestions unavailable')).toBeTruthy()
    fireEvent.change(box, { target: { value: 'x' } })
    expect((box as HTMLInputElement).value).toBe('x')
  })
})
```

`StreamTimeline.test.tsx` (wiring):

```ts
  it('suggests values for a chip being edited and applies the picked one', async () => {
    const valuesSpy = vi.spyOn(streamTimelineApi, 'values').mockResolvedValue([{ value: 'OPEN', count: 4 }])
    const router = mount('/?src=topics:orders&lanes=topic&f=dim:json:$.status:PAID')
    fireEvent.click(await screen.findByRole('button', { name: 'Change value of json:$.status filter, now PAID' }))
    const input = screen.getByRole('combobox', { name: 'New value for json:$.status filter' })
    fireEvent.change(input, { target: { value: 'O' } })
    const option = await screen.findByRole('option', { name: /OPEN/ })
    expect(valuesSpy).toHaveBeenLastCalledWith({ kind: 'topics', topics: ['orders'] }, [], 'json:$.status', T0, T1,
      { prefix: 'O', limit: 20 }, expect.any(AbortSignal))
    fireEvent.mouseDown(option)
    await waitFor(() => expect(new URLSearchParams(router.history.location.search).getAll('p0.f')).toEqual(['dim:json:$.status:OPEN']))
  })
```

- [ ] **Step 2: Run to verify they fail**

Run: `cd ui && pnpm exec vitest run src/components/stream/streamSuggest.test.ts src/components/stream/StreamCombobox.test.tsx`
Expected: FAIL (modules missing).

- [ ] **Step 3: Implement `streamSuggest.ts`**

```ts
import { LOW_CARDINALITY, type FieldsResponse, type FilterKey } from '../../api/streamTimeline'

export interface ComboOption { value: string; label?: string; hint?: string; group?: string; mark?: string }
export type ValueSuggest = (dim: FilterKey, prefix: string, signal: AbortSignal) => Promise<ComboOption[]>

const DETECTED = 'Detected fields'

/** Detected JSON paths containing `text`: low-cardinality first (a good lane), then by how often they are present. */
export function pathOptions(fields: Pick<FieldsResponse, 'paths'> | null, text: string): ComboOption[] {
  if (!fields) return []
  const hint = (present: number, distinct: number) => `${Math.round(present * 100)}% · ${distinct}${distinct >= 1000 ? '+' : ''} values`
  return fields.paths
    .filter(p => p.path.includes(text))
    .map(p => ({ p, low: p.distinct <= LOW_CARDINALITY }))
    .sort((a, b) => Number(b.low) - Number(a.low))   // stable: keeps the server's present-descending order within each group
    .map(({ p, low }) => ({ value: p.path, group: DETECTED, hint: hint(p.present, p.distinct), ...(low ? { mark: 'good lane' } : {}) }))
}
```

- [ ] **Step 4: Implement `StreamCombobox.tsx`**

```tsx
import { Fragment, useEffect, useId, useState, type KeyboardEvent } from 'react'
import { useQuery } from '@tanstack/react-query'
import { StreamUnavailableError } from '../../api/streamTimeline'
import { useDebounce } from '../../hooks/useDebounce'
import type { ComboOption } from './streamSuggest'

export const SUGGEST_DEBOUNCE_MS = 200

export interface StreamComboboxProps {
  label: string
  value: string
  onChange(text: string): void
  /** Enter on the text, or a picked option (its value). */
  onCommit(value: string): void
  /** Escape with the list already closed. */
  onCancel?(): void
  onBlur?(): void
  suggest(text: string, signal: AbortSignal): Promise<ComboOption[]>
  /** Cache key for the suggestions; the debounced text is appended. */
  suggestKey: readonly unknown[]
  placeholder?: string
  size?: number
  autoFocus?: boolean
  invalid?: boolean
  className?: string
  testId?: string
}

/** ARIA 1.2 combobox: a text box with a listbox of suggestions; free text always commits. */
export function StreamCombobox(p: StreamComboboxProps) {
  const id = useId()
  const listId = `${id}-list`
  const [open, setOpen] = useState(false)
  const [active, setActive] = useState(-1)
  const text = useDebounce(p.value, SUGGEST_DEBOUNCE_MS)
  const q = useQuery({
    queryKey: [...p.suggestKey, text],
    queryFn: ({ signal }) => p.suggest(text, signal),
    enabled: open,
    staleTime: 30_000,
    retry: false,
  })
  const options = q.data ?? []
  useEffect(() => setActive(-1), [text, open])

  const pick = (o: ComboOption) => {
    p.onChange(o.value)
    p.onCommit(o.value)
    setOpen(false)
  }
  const onKeyDown = (e: KeyboardEvent<HTMLInputElement>) => {
    if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
      e.preventDefault()
      e.stopPropagation()   // the page's ↑ ↓ change lanes
      setOpen(true)
      if (options.length === 0) return
      setActive(a => (e.key === 'ArrowDown' ? Math.min(options.length - 1, a + 1) : Math.max(-1, a - 1)))
    } else if (e.key === 'Enter') {
      e.preventDefault()
      if (open && active >= 0 && options[active]) pick(options[active])
      else {
        p.onCommit(p.value)
        setOpen(false)
      }
    } else if (e.key === 'Escape') {
      e.preventDefault()
      e.stopPropagation()
      if (open) setOpen(false)
      else p.onCancel?.()
    }
  }

  return (
    <span className={`sv-combo${p.className ? ` ${p.className}` : ''}`}>
      <input
        role="combobox" aria-label={p.label} aria-expanded={open} aria-controls={listId} aria-autocomplete="list"
        aria-activedescendant={open && active >= 0 ? `${id}-o${active}` : undefined} aria-invalid={p.invalid || undefined}
        data-testid={p.testId} value={p.value} placeholder={p.placeholder} size={p.size} autoFocus={p.autoFocus}
        onFocus={() => setOpen(true)}
        onChange={e => { p.onChange(e.target.value); setOpen(true) }}
        onKeyDown={onKeyDown}
        onBlur={() => { setOpen(false); p.onBlur?.() }}
      />
      {open && (
        <ul id={listId} role="listbox" aria-label={`${p.label} suggestions`} className="sv-suggest sv-combo-list">
          {q.isError && (
            <li role="presentation" className="hint">
              {q.error instanceof StreamUnavailableError ? 'Suggestions unavailable' : 'Could not load suggestions'}
            </li>
          )}
          {!q.isError && q.isFetching && options.length === 0 && <li role="presentation" className="hint">Loading…</li>}
          {!q.isError && !q.isFetching && options.length === 0 && <li role="presentation" className="hint">No suggestions</li>}
          {options.map((o, i) => (
            <Fragment key={o.value}>
              {o.group && o.group !== options[i - 1]?.group && <li role="presentation" className="sv-combo-group">{o.group}</li>}
              <li id={`${id}-o${i}`} role="option" aria-selected={i === active} className="sv-option"
                onMouseDown={e => { e.preventDefault(); pick(o) }}>
                {o.label ?? o.value}
                {o.mark && <span className="sv-combo-mark">{o.mark}</span>}
                {o.hint && <span className="hint">{o.hint}</span>}
              </li>
            </Fragment>
          ))}
        </ul>
      )}
    </span>
  )
}
```

`stream.css`:

```css
.sv-combo { position: relative; display: inline-flex; }
.sv-combo-list { min-width: 240px; }
.sv-combo-list [role=option] { display: flex; gap: 8px; align-items: baseline; padding: 4px 8px; border-radius: 4px; cursor: pointer; }
.sv-combo-list [role=option][aria-selected=true], .sv-combo-list [role=option]:hover { background: var(--accent-wash); }
.sv-combo-group { padding: 4px 8px 2px; color: var(--ink-tertiary); font: 600 0.6875rem var(--font-body); text-transform: uppercase; }
.sv-combo-mark { padding: 0 4px; border-radius: 3px; background: var(--accent-wash); color: var(--accent); font: 0.6875rem var(--font-body); }
```

- [ ] **Step 5: Wire it in**

`StreamTimeline.tsx`: a value suggester bound to this panel's source, hide chips and window:

```ts
  const suggestValues = useCallback<ValueSuggest>(async (dim, prefix, signal) => {
    if (!source) return []
    const values = await streamTimelineApi.values(source, url.filters, dim, view.t0, view.t1, { prefix, limit: 20 }, signal)
    return values.map(v => ({ value: v.value, hint: short(v.count) }))
  }, [source, url.filters, view.t0, view.t1])
```

Pass it to `StreamToolbar` (`suggestValues`) and `StreamLanes` (`suggestValues`, `lanesBy`).

`StreamToolbar.tsx`:
- **DimensionPicker:** the header/JSON path text input becomes a `StreamCombobox` only for `json:`. Use `label={`${label} JSON path`}`, `suggest={async t => pathOptions(fields, t)}`, `suggestKey={['stream', 'paths', fields?.sampled ?? 0, label]}`, `onCommit={a => commit('json:', a)}` and `onBlur={() => commit(current, arg)}`. The header key stays a plain input.
- **FilterChipView:** the inline value `<input>` becomes a `StreamCombobox` with `label={`New value for ${c.key} filter`}`, `autoFocus`, `invalid={invalid}` and `suggestKey={['stream', 'values', c.key]}`. Wire it as:
  - `suggest={(t, s) => suggestValues ? suggestValues(c.key, t, s) : Promise.resolve([])}`
  - `onCommit={v => commitValue(v, true)}`
  - `onCancel={cancel}`
  - `onBlur={() => commit(false)}`

  `commitValue(v, keepOpen)` is the existing `commit` taking the value explicitly, so a picked option needs no extra render. Keep `data-testid="stream-chip-value-input"`.
- **"Add filter" input:** becomes a `StreamCombobox` with:
  - `label="Add filter"`
  - `suggestKey={['stream', 'filter-values', key]}`
  - `onCommit={v => addChip(v)}`, where `addChip` takes the text explicitly.
  - `suggest`: split the typed text with the same key-end rule as `parseFilter`. If `parseFilterKey(keyPart)` is valid and the text has the `:` after the key, return `suggestValues(key, rest)` mapped to `{ ...o, value: `${keyPart}:${o.value}` }`; otherwise `[]`.

`StreamLanes.tsx`: in the gutter header (`sv-axis-gap`), next to "Lanes", a `StreamCombobox` with:
- `label="Pin a lane"`, `placeholder="Pin…"`, `size={10}`
- `suggestKey={['stream', 'pin', lanesBy]}`
- `suggest={(t, s) => props.suggestValues?.(props.lanesBy, t, s) ?? Promise.resolve([])}`
- `onCommit={v => { if (v) { props.onPin(v); setPinText('') } }}`, where `pinText` is local state for `value`/`onChange`.

The `onPin` toggle would unpin an already-pinned lane, so skip values already pinned: `props.lanes.some(l => l.key === v && l.pinned)`.

e2e (`stream-timeline.e2e.ts`), a values mock and one autocomplete test:

```ts
  await page.route(`${API}/v1/timeline/values**`, route => route.fulfill({ json: { values: [{ value: 'PAID', count: 7 }, { value: 'OPEN', count: 3 }] } }))
```

```ts
test('autocomplete a JSON path into lanes', async ({ page }) => {
  await mockStream(page)   // the file's existing setup helper
  await page.goto(`/timeline?${src('orders')}&lanes=topic`)
  await page.getByRole('combobox', { name: 'Lanes' }).selectOption('json:')
  const box = page.getByRole('combobox', { name: 'Lanes JSON path' })
  await box.fill('$.st')
  await page.getByRole('option', { name: /\$\.status/ }).click()
  await expect.poll(() => new URL(page.url()).searchParams.get('p0.lanes')).toBe('json:$.status')
})
```

Use the file's actual setup helper name and `goto` style.

- [ ] **Step 6: Run everything**

Run: `cd ui && pnpm exec vitest run && pnpm exec tsc -b && rm -f tsconfig.tsbuildinfo && pnpm exec playwright test e2e/stream-timeline.e2e.ts`
Expected: all PASS.

- [ ] **Step 7: Commit**

```bash
git add ui/src ui/e2e
git commit -m "Stream timeline UI: combobox autocomplete for JSON paths, filter values and lane pins

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 10: Entity ID autocomplete (source picker and Find)

**Files:**
- Modify: `ui/src/components/stream/streamSuggest.ts`, `ui/src/components/stream/StreamToolbar.tsx`
- Test: `ui/src/components/stream/streamSuggest.test.ts`, `ui/src/components/stream/StreamTimeline.test.tsx`

**Interfaces:**
- Consumes: `cassettesApi.searchEntities(type, { q, limit, sortBy })` and `entitiesApi.list()` (both in `ui/src/api/client.ts`); Task 9's `StreamCombobox`.
- Produces: `entityOptions(type: string, text: string)` → `Promise<ComboOption[]>`. It searches with `q=text`, `limit=20`, `sortBy='lastActive'` (contains, case-insensitive, most recently active first). Each option's `value` is the id and its `hint` is `last seen <clock time>`.

Spec correction, recorded in the spec: the known-entities listing has no `prefix` or `active_since`, so suggestions come from `/cassettes/entities/{type}/search`.

- [ ] **Step 1: Write the failing tests**

`streamSuggest.test.ts`:

```ts
  it('searches entity ids by the typed text, most recently active first', async () => {
    const spy = vi.spyOn(cassettesApi, 'searchEntities').mockResolvedValue({
      data: [{ entityType: 'order', entityId: 'o-12', firstSeen: '', lastSeen: '2026-12-06T10:00:00Z', messageCount: 3,
        sourceTopics: [], lastMessageType: null }], hasMore: false } as never)
    const opts = await entityOptions('order', 'o-1')
    expect(spy).toHaveBeenCalledWith('order', { q: 'o-1', limit: 20, sortBy: 'lastActive' })
    expect(opts.map(o => o.value)).toEqual(['o-12'])
    expect(opts[0].hint).toMatch(/^last seen /)
  })
```

`StreamTimeline.test.tsx`:

```ts
  it('opens an entity picked from the source picker suggestions', async () => {
    vi.spyOn(entitiesApi, 'list').mockResolvedValue([{ entityType: 'order' }] as never)
    vi.spyOn(cassettesApi, 'searchEntities').mockResolvedValue({ data: [{ entityType: 'order', entityId: 'o-7', lastSeen: '' }], hasMore: false } as never)
    const router = mount('/?src=topics:orders&lanes=topic')
    fireEvent.click(await screen.findByTestId('stream-source'))
    fireEvent.change(screen.getByRole('combobox', { name: 'Entity type' }), { target: { value: 'order' } })
    const id = screen.getByRole('combobox', { name: 'Entity id' })
    fireEvent.focus(id)
    fireEvent.change(id, { target: { value: 'o-' } })
    fireEvent.mouseDown(await screen.findByRole('option', { name: /o-7/ }))
    await waitFor(() => expect(new URLSearchParams(router.history.location.search).get('p0.src')).toBe('entity:order:o-7'))
  })
```

- [ ] **Step 2: Run to verify they fail**

Run: `cd ui && pnpm exec vitest run src/components/stream/streamSuggest.test.ts src/components/stream/StreamTimeline.test.tsx`
Expected: FAIL.

- [ ] **Step 3: Implement**

`streamSuggest.ts`:

```ts
import { cassettesApi } from '../../api/client'
import { clock } from './streamDraw'

export async function entityOptions(type: string, text: string): Promise<ComboOption[]> {
  const page = await cassettesApi.searchEntities(type, { q: text, limit: 20, sortBy: 'lastActive' })
  return page.data.map(e => {
    const t = Date.parse(e.lastSeen)
    return { value: e.entityId, ...(Number.isFinite(t) ? { hint: `last seen ${clock(t, 'second')}` } : {}) }
  })
}
```

Check `clock`'s precision argument names in `streamDraw.ts` and use the seconds form.

`StreamToolbar.tsx`, `SourcePicker`: replace the "entity type:id" text input with:
- a `<select aria-label="Entity type">` whose options come from `useQuery({ queryKey: ['entities'], queryFn: entitiesApi.list, staleTime: 30_000 })`, each its `entityType`, defaulting to the current source's type or the first;
- a `StreamCombobox` with `label="Entity id"`, `suggestKey={['stream', 'entity-ids', type]}` and `suggest={t => entityOptions(type, t)}`;
- `onCommit={id => { if (id) { onSource({ kind: 'entity', type, id }); setOpen(false) } }}`.

Keep the "Open entity" submit button: it commits the typed id.

`StreamToolbar.tsx`, Find, when `findKind === 'entity'`:
- The Find input becomes a `StreamCombobox` with `label="Find"`, `suggestKey={['stream', 'find-entity', findType]}`, `suggest={t => entityOptions(findType, t)}` and `onCommit={id => { setFindText(id); if (id) p.onFind(`entity:${id}`) }}`.
- `findType` is local state defaulting to `p.entityTypes[0]`. A `<select aria-label="Entity type for find">` lets the user change it when `p.entityTypes.length > 1`.
- With no routed entity types, the combobox suggests nothing (`suggest={async () => []}`) and free text still finds.

- [ ] **Step 4: Run everything**

Run: `cd ui && pnpm exec vitest run && pnpm exec tsc -b && rm -f tsconfig.tsbuildinfo && pnpm exec playwright test e2e/stream-timeline.e2e.ts`
Expected: all PASS. If an e2e test types into the old "entity type:id" box, update it to the new type select and id combobox.

- [ ] **Step 5: Commit**

```bash
git add ui/src ui/e2e
git commit -m "Stream timeline UI: entity id autocomplete in the source picker and Find

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 11: Stacked timelines on `/timeline`

**Files:**
- Create: `ui/src/stores/streamViewHistory.ts`, `ui/src/stores/streamHover.ts`
- Create: `ui/src/components/stream/StreamWindowControls.tsx`
- Create: `ui/src/components/stream/StreamTimelinePage.tsx`, `ui/src/components/stream/StreamTimelinePage.test.tsx`
- Modify: `ui/src/components/stream/StreamTimeline.tsx`, `StreamToolbar.tsx`, `StreamCanvas.tsx`, `streamView.ts`, `stream.css`
- Modify: `ui/src/routes/timeline.tsx`
- Test: `ui/src/components/stream/streamView.test.ts`, `ui/e2e/stream-timeline.e2e.ts`

**Interfaces:**
- Consumes: Task 7's `usePanelsUrlState`, `removePanel`, `movePanel`, `useStreamUrlState(panel)`.
- Produces:
  - `pushView(v)`, `popView()` → `View | undefined`, `clearViewHistory()`, `useCanGoBack()` → `boolean`.
  - `streamHoverStore`: TanStack `Store<{ t: number | null; panel: number | null }>`; `setHover(panel, t)`.
  - `fitRangeOutcomeAll(sources)` → `Promise<{ view: View | null; unavailable: boolean }>`.
  - `StreamWindowControls({ sources }: { sources: StreamSource[] })`.
  - `StreamTimeline` props `panel?: number` (0), `windowControls?: boolean` (true), `header?: ReactNode`.
  - `StreamToolbar` prop `windowControls?: ReactNode`, which replaces `canBack`, `onBack`, `onFit` and `onLive`.
  - `StreamCanvas` prop `panelId?: number`.

Rules:
- `/timeline` renders one shared bar (Back, Fit across every panel's source, the time window with Live), then the panels.
- Panels share the window through the existing store, the crosshair through `streamHoverStore`, and Back through the shared history.
- With more than one panel, each has a header: "Timeline N · <source>", collapse, move up, move down, remove.
- One side panel is open at a time (Task 7's URL rule).
- Each panel has its own data and follow connection; a 409 shows in that panel only.
- Topic and entity routes stay single-panel and keep their window controls in the toolbar.

- [ ] **Step 1: Write the failing tests**

`streamView.test.ts`:

```ts
  it('fits the union of every source', async () => {
    vi.spyOn(cassettesApi, 'getTopicSummary').mockImplementation(async t => (t === 'a'
      ? { from: '2026-01-01T00:00:00Z', to: '2026-01-01T01:00:00Z' } : { from: '2026-01-01T02:00:00Z', to: '2026-01-01T03:00:00Z' }) as never)
    const { view } = await fitRangeOutcomeAll([{ kind: 'topics', topics: ['a'] }, { kind: 'topics', topics: ['b'] }])
    expect(view!.t0).toBeLessThan(Date.parse('2026-01-01T00:00:00Z'))
    expect(view!.t1).toBeGreaterThan(Date.parse('2026-01-01T03:00:00Z'))
  })
```

`StreamTimelinePage.test.tsx`: copy `StreamTimeline.test.tsx`'s spies and the jsdom setup (`ResizeObserver`, `clientWidth`, `getContext`, `FakeEventSource`, the density, events, fields and record spies), then:

```tsx
function mountPage(path: string) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const root = createRootRoute()
  const index = createRoute({ getParentRoute: () => root, path: '/',
    component: () => <QueryClientProvider client={qc}><StreamTimelinePage /></QueryClientProvider> })
  const router = createRouter({ routeTree: root.addChildren([index]), history: createMemoryHistory({ initialEntries: [path] }) })
  render(<Provider router={router} />)
  return router
}
const params = (r: ReturnType<typeof mountPage>) => new URLSearchParams(r.history.location.search)

describe('StreamTimelinePage', () => {
  it('stacks panels under one window bar, each with its own data', async () => {
    mountPage('/?p0.src=topics:orders&p0.lanes=topic&p1.src=topics:payments&p1.lanes=topic')
    expect(await screen.findAllByTestId(/^stream-panel-\d$/)).toHaveLength(2)
    expect(screen.getAllByTestId('stream-fit')).toHaveLength(1)
    expect(screen.getAllByTestId('stream-back')).toHaveLength(1)
    await waitFor(() => expect(new Set(densitySpy.mock.calls.map(c => encodeSource(c[0].source)))).toEqual(
      new Set(['topics:orders', 'topics:payments'])))
  })

  it('moves and removes panels through their headers', async () => {
    const router = mountPage('/?p0.src=topics:orders&p0.lanes=topic&p1.src=topics:payments&p1.lanes=topic')
    fireEvent.click(await screen.findByRole('button', { name: 'Move timeline 2 up' }))
    await waitFor(() => expect(params(router).get('p0.src')).toBe('topics:payments'))
    fireEvent.click(screen.getByRole('button', { name: 'Remove timeline 2' }))
    await waitFor(() => expect(params(router).get('p1.src')).toBeNull())
    expect(screen.queryByRole('button', { name: /Remove timeline/ })).toBeNull()   // one panel: no headers
  })

  it('a single panel is the default view', async () => {
    mountPage('/?src=topics:orders&lanes=topic')
    expect(await screen.findAllByTestId(/^stream-panel-\d$/)).toHaveLength(1)
  })
})
```

- [ ] **Step 2: Run to verify they fail**

Run: `cd ui && pnpm exec vitest run src/components/stream/streamView.test.ts src/components/stream/StreamTimelinePage.test.tsx`
Expected: FAIL.

- [ ] **Step 3: Implement the stores and `fitRangeOutcomeAll`**

`stores/streamViewHistory.ts`:

```ts
import { Store, useStore } from '@tanstack/react-store'
import type { View } from '../components/stream/streamLayout'

/** The timeline's Back history, shared by every panel on the page (they share one window). */
export const streamViewHistory = new Store<{ views: View[] }>({ views: [] })

export const pushView = (v: View) => streamViewHistory.setState(s => ({ views: [...s.views.slice(-49), v] }))
export function popView(): View | undefined {
  const last = streamViewHistory.state.views.at(-1)
  if (last) streamViewHistory.setState(s => ({ views: s.views.slice(0, -1) }))
  return last
}
export const clearViewHistory = () => streamViewHistory.setState(() => ({ views: [] }))
export const useCanGoBack = () => useStore(streamViewHistory, s => s.views.length > 0)
```

Check how other stores in `ui/src/stores/` import `Store`/`useStore` (e.g. `timeWindow.ts`) and use the same package.

`stores/streamHover.ts`:

```ts
import { Store } from '@tanstack/react-store'

/** The time under the pointer in one panel, drawn as a crosshair in the others. */
export const streamHoverStore = new Store<{ t: number | null; panel: number | null }>({ t: null, panel: null })
export const setHover = (panel: number, t: number | null) =>
  streamHoverStore.setState(s => (s.t === t && s.panel === panel ? s : { t, panel }))
```

`streamView.ts`:

```ts
/** Fit across sources: the union of their recorded ranges. */
export async function fitRangeOutcomeAll(sources: StreamSource[]): Promise<{ view: View | null; unavailable: boolean }> {
  const outcomes = await Promise.all(sources.map(fitRangeOutcome))
  const views = outcomes.flatMap(o => (o.view ? [o.view] : []))
  return {
    view: views.length ? { t0: Math.min(...views.map(v => v.t0)), t1: Math.max(...views.map(v => v.t1)) } : null,
    unavailable: outcomes.some(o => o.unavailable),
  }
}
```

- [ ] **Step 4: Implement `StreamWindowControls` and slim the toolbar**

Move Back, Fit and the `TimeWindowBar` out of `StreamToolbar` into `StreamWindowControls.tsx`. Keep their `data-testid`s, titles and labels exactly as they are today:

```tsx
import { useEffect, useRef, useState } from 'react'
import type { StreamSource } from '../../api/streamTimeline'
import { goLive, resolveWindow, setWindow, URL_SPAN_BOUNDS, useTimeWindowState } from '../../stores/timeWindow'
import { clearViewHistory, popView, pushView, useCanGoBack } from '../../stores/streamViewHistory'
import { TimeWindowBar } from '../TimeWindowBar'
import { fitRangeOutcomeAll } from './streamView'

/** Back, Fit (across every source on the page) and the shared time window. */
export function StreamWindowControls({ sources }: { sources: StreamSource[] }) {
  const win = useTimeWindowState()
  const canBack = useCanGoBack()
  const [error, setError] = useState<string | null>(null)
  const mounted = useRef(true)
  useEffect(() => () => { mounted.current = false }, [])
  const sourcesId = sources.map(s => JSON.stringify(s)).join('|')
  useEffect(() => setError(null), [win.live, win.from, win.to, win.spanMs, sourcesId])
  const now = resolveWindow(win, Date.now())
  const back = () => {
    const v = popView()
    if (v) setWindow(v.t0, v.t1, URL_SPAN_BOUNDS)
  }
  const fit = async () => {
    if (sources.length === 0) return
    setError(null)
    const { view, unavailable } = await fitRangeOutcomeAll(sources)
    if (!mounted.current) return
    if (view) {
      pushView({ t0: now.from, t1: now.to })
      setWindow(view.t0, view.t1, URL_SPAN_BOUNDS)
    } else {
      setError(unavailable ? 'Recordings are unavailable right now; try Fit again later' : 'No recorded range to fit')
    }
  }
  return (
    <>
      <button type="button" className="sv-back" onClick={back} disabled={!canBack} aria-label="Back to the previous view"
        title="Back to the previous view" data-testid="stream-back">←</button>
      <button type="button" onClick={() => void fit()} data-testid="stream-fit" title="Fit the whole recording">Fit</button>
      <TimeWindowBar onLive={() => { clearViewHistory(); goLive(now.to - now.from, URL_SPAN_BOUNDS) }} compact />
      {error && <span className="sv-error" role="alert">{error}</span>}
    </>
  )
}
```

`StreamToolbar`:
- Remove the `canBack`, `onBack`, `onFit` and `onLive` props.
- Add `windowControls?: ReactNode`, rendered where Back, Fit and `TimeWindowBar` were.

`StreamTimeline`:
- Delete `history`, `back` and `fit` with their `fitError` state.
- `remember` becomes `const remember = useCallback(() => pushView(view), [view])`.
- When `windowControls` (default true), pass `windowControls={<StreamWindowControls sources={source ? [source] : []} />}` and run `useEffect(() => clearViewHistory(), [])`, so a standalone timeline starts with an empty Back.
- `fitError` no longer feeds the toolbar's `error`.
- Keyboard shortcuts that called `back` or `fit` (check `keyAction`) call `popView` + `setWindow`, and `fitRangeOutcomeAll([source])`.
- The `header` prop renders above the toolbar.

- [ ] **Step 5: Shared crosshair in `StreamCanvas`**

- Add `panelId?: number` to `StreamCanvasProps`.
- Where the hover position is set, when `panelId !== undefined`, call `setHover(panelId, timeAt(x, view, size.w))`. On leave, call `setHover(panelId, null)`.
- Read `const shared = useStore(streamHoverStore)`.
- In the overlay draw effect, draw a crosshair for another panel's hover:

```ts
      if (!hover && props.panelId !== undefined && shared.t !== null && shared.panel !== props.panelId) {
        const x = xAt(shared.t, props.view, size.w)
        if (x >= 0 && x <= size.w) drawCrosshair(octx, x, size, colors)
      }
```

Add `shared` to that effect's dependencies. Check `xAt`'s argument order in `streamLayout.ts`/`streamDraw.ts`. `StreamTimeline` passes `panelId={panelProp}` only when it has a `header` or `windowControls === false` (stacked use), so single timelines never touch the store.

- [ ] **Step 6: Implement `StreamTimelinePage` and the route**

```tsx
import { useEffect, useState } from 'react'
import { encodeSource } from './streamUrlState'
import { usePanelsUrlState } from '../../hooks/useStreamUrlState'
import { clearViewHistory } from '../../stores/streamViewHistory'
import { movePanel, removePanel } from './streamPanels'
import { StreamTimeline } from './StreamTimeline'
import { StreamWindowControls } from './StreamWindowControls'
import type { StreamSource } from '../../api/streamTimeline'

const sourceLabel = (s: StreamSource | null) =>
  !s ? 'no source' : s.kind === 'topics' ? s.topics.join(', ') : `${s.type} / ${s.id}`

/** /timeline: one shared window bar, then up to 6 stacked timelines (one by default). */
export function StreamTimelinePage() {
  const [panels, setPanels] = usePanelsUrlState()
  const [collapsed, setCollapsed] = useState<Set<number>>(new Set())
  useEffect(() => clearViewHistory(), [])
  const sources = panels.flatMap(p => (p.source ? [p.source] : []))
  const stacked = panels.length > 1
  return (
    <div className="sv-page">
      <div className="sv-page-bar" data-testid="stream-page-bar"><StreamWindowControls sources={sources} /></div>
      <div className="sv-panels">
        {panels.map((p, i) => {
          const n = i + 1
          const header = stacked ? (
            <div className="sv-panel-head">
              <button type="button" aria-expanded={!collapsed.has(i)} aria-label={`${collapsed.has(i) ? 'Expand' : 'Collapse'} timeline ${n}`}
                onClick={() => setCollapsed(c => { const x = new Set(c); if (x.has(i)) x.delete(i); else x.add(i); return x })}>
                {collapsed.has(i) ? '▸' : '▾'}
              </button>
              <span className="sv-panel-title">Timeline {n} · {sourceLabel(p.source)}</span>
              <button type="button" aria-label={`Move timeline ${n} up`} disabled={i === 0}
                onClick={() => setPanels(ps => movePanel(ps, i, -1))}>↑</button>
              <button type="button" aria-label={`Move timeline ${n} down`} disabled={i === panels.length - 1}
                onClick={() => setPanels(ps => movePanel(ps, i, 1))}>↓</button>
              <button type="button" aria-label={`Remove timeline ${n}`} onClick={() => setPanels(ps => removePanel(ps, i))}>×</button>
            </div>
          ) : null
          return (
            <section key={`${i}:${p.source ? encodeSource(p.source) : ''}`} className={`sv-panel${collapsed.has(i) ? ' collapsed' : ''}`}
              aria-label={`Timeline ${n}`} data-testid={`stream-panel-${i}`}>
              {collapsed.has(i) ? header : (
                <StreamTimeline panel={i} initialSource={null} defaultLanesBy="topic" windowControls={false} header={header} />
              )}
            </section>
          )
        })}
      </div>
    </div>
  )
}
```

Collapsed state is keyed by index. Moving or removing a panel resets it: add `setCollapsed(new Set())` to the move and remove handlers.

`routes/timeline.tsx`: render `<StreamTimelinePage />` in place of `<StreamTimeline … />`.

`stream.css`:

```css
.sv-page { display: flex; flex-direction: column; flex: 1; min-height: 0; gap: 8px; }
.sv-page-bar { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
.sv-panels { display: flex; flex-direction: column; gap: 10px; flex: 1; min-height: 0; overflow-y: auto; }
.sv-panel { display: flex; flex-direction: column; flex: 1 0 320px; min-height: 0; }
.sv-panel.collapsed { flex: 0 0 auto; }
.sv-panel-head { display: flex; align-items: center; gap: 6px; padding: 4px 6px; color: var(--ink-secondary); font: 0.8125rem var(--font-body); }
.sv-panel-title { flex: 1; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
```

- [ ] **Step 7: e2e**

In `stream-timeline.e2e.ts`:

```ts
test('two stacked timelines share zoom and Live', async ({ page }) => {
  const mock = await mockStream(page)   // the file's setup helper; it records density requests
  await page.goto(`/timeline?p0.src=${encodeURIComponent('topics:orders')}&p0.lanes=topic&p1.src=${encodeURIComponent('topics:payments')}&p1.lanes=topic`)
  await expect(page.getByTestId(/^stream-panel-\d$/)).toHaveCount(2)
  await expect(page.getByTestId('stream-fit')).toHaveCount(1)
  const canvas = page.getByTestId('stream-panel-0').locator('canvas').first()
  const box = (await canvas.boundingBox())!
  await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2)
  await page.mouse.wheel(0, -400)
  const { from, to } = urlWindow(page)   // existing helper
  await expect.poll(() => mock.densityTopicsFor(from, to)).toEqual(expect.arrayContaining(['orders', 'payments']))
})
```

If the mock lacks a way to see which topics were asked for a window, add a small helper `densityTopicsFor(from, to)` that returns the `topics` param of density requests overlapping `[from, to)`.

Re-run the P5 test (canvas top unchanged when leaving Live). The window controls now sit in the page bar on `/timeline`; if the P5 test was written against `/timeline`, update its locators, not its assertion.

- [ ] **Step 8: Run everything**

Run: `cd ui && pnpm exec vitest run && pnpm exec tsc -b && rm -f tsconfig.tsbuildinfo && pnpm exec playwright test e2e/stream-timeline.e2e.ts`
Expected: all PASS.

- [ ] **Step 9: Commit**

```bash
git add ui/src ui/e2e
git commit -m "Stream timeline UI: stacked timelines on /timeline sharing one window, Back and crosshair

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 12: Alt-drag a lane out into a new timeline

**Files:**
- Create: `ui/src/components/stream/streamSplit.ts`, `ui/src/components/stream/streamSplit.test.ts`
- Modify: `ui/src/components/stream/StreamLanes.tsx`, `StreamCanvas.tsx`, `StreamTimeline.tsx`, `StreamTimelinePage.tsx`, `stream.css`
- Test: `ui/src/components/stream/StreamLanes.test.tsx`, `ui/e2e/stream-timeline.e2e.ts`

**Interfaces:**
- Consumes:
  - Task 7's `addPanel`, `emptyStreamState`, `MAX_PANELS`, `usePanelsUrlState`.
  - Task 11's page and `StreamTimeline` props.
  - `setCustomNativeDragPreview` from `@atlaskit/pragmatic-drag-and-drop/element/set-custom-native-drag-preview` and `pointerOutsideOfPreview` from `@atlaskit/pragmatic-drag-and-drop/element/pointer-outside-of-preview`. Check the paths with ctx7 or in `node_modules/@atlaskit/pragmatic-drag-and-drop/`.
  - `monitorForElements`, `dropTargetForElements` from the element adapter.
- Produces:
  - `SPLIT_DND_TYPE = 'stream-lane-split'`.
  - `LaneDrag { type: 'stream-lane-split'; panel: number; lane: string; lanesBy: LaneDimension; source: StreamSource }`.
  - `isLaneDrag(data)`.
  - `panelFromLane(d)` → `StreamUrlState`.
  - `dropOnPanel(target, targetLanesBy, d)` → `StreamUrlState`.
  - `renderLanePreview(container, lane: { label: string; colour: string }, snapshot: HTMLCanvasElement | null)`.
  - `StreamCanvas` prop `snapshotRef?: MutableRefObject<((lane: string) => HTMLCanvasElement | null) | null>`.
  - `StreamLanes` props `split?: { panel: number; lanesBy: LaneDimension; source: StreamSource } | null` and `snapshot?(lane: string): HTMLCanvasElement | null`.
  - `StreamTimeline` prop `split?: boolean`.

Rules:
- **Starting a split:** in a gutter row, an Alt-drag (Option on macOS) carries a `LaneDrag`. A plain drag stays the reorder. The "other" row can't be dragged.
- **Preview:** on an Alt-drag start, a custom native drag preview shows the lane label, the colour swatch and a bitmap of the lane's strip. The bitmap is copied from the base canvas over the lane's y-range and the visible width, at most 480 × 64 CSS px. The preview uses `opacity: 0.6`, a soft shadow and theme tokens. If the lane is out of view or the copy fails, it shows only the label and swatch.
- **Drop zone:** "Drop to open in a new timeline" appears below the last panel during a split drag. Dropping there adds `panelFromLane(drag)`. With 6 panels it is disabled, with the tooltip "At most 6 timelines".
- **New panel by the dragged lane's dimension:**
  - `entity:<type>` → source `entity=<type>:<lane>`, `lanesBy=topic`;
  - `topic` → source `topics=<lane>`;
  - any other dimension → the same source plus a `dim:<lanesBy>:<lane>` chip (others fade), with lanes from the remembered default (`lanesBy` left unset).
- **Secondary target, another panel's toolbar:** if that panel's lanes use the same dimension, the lane is pinned there. Otherwise a `dim:<lanesBy>:<lane>` chip is added. Nothing is added twice.
- **Routes:** topic and entity routes don't pass `split`, so Alt-drag there is a plain reorder.

- [ ] **Step 1: Write the failing pure tests** (`streamSplit.test.ts`)

```ts
import { describe, expect, it } from 'vitest'
import { dropOnPanel, isLaneDrag, panelFromLane, SPLIT_DND_TYPE, type LaneDrag } from './streamSplit'
import { emptyStreamState } from './streamUrlState'

const src = { kind: 'topics', topics: ['orders', 'payments'] } as const
const drag = (lanesBy: LaneDrag['lanesBy'], lane: string): LaneDrag => ({ type: SPLIT_DND_TYPE, panel: 0, lane, lanesBy, source: src })

describe('panelFromLane', () => {
  it.each([
    ['entity:fixture', '42', { source: { kind: 'entity', type: 'fixture', id: '42' }, lanesBy: 'topic', filters: [] }],
    ['topic', 'payments', { source: { kind: 'topics', topics: ['payments'] }, lanesBy: null, filters: [] }],
    ['partition', '3', { source: src, lanesBy: null, filters: [{ mode: 'dim', key: 'partition', value: '3' }] }],
    ['messageType', '(none)', { source: src, lanesBy: null, filters: [{ mode: 'dim', key: 'messageType', value: '(none)' }] }],
    ['header:__TypeId__', 'A', { source: src, lanesBy: null, filters: [{ mode: 'dim', key: 'header:__TypeId__', value: 'A' }] }],
    ['json:$.status', 'PAID', { source: src, lanesBy: null, filters: [{ mode: 'dim', key: 'json:$.status', value: 'PAID' }] }],
  ] as const)('a %s lane opens the right panel', (lanesBy, lane, expected) => {
    expect(panelFromLane(drag(lanesBy, lane))).toEqual({ ...emptyStreamState(), ...expected })
  })
})

describe('dropOnPanel', () => {
  it('pins on a panel with the same lanes, else adds a dim chip, never twice', () => {
    const t = { ...emptyStreamState(), source: src }
    const pinned = dropOnPanel(t, 'partition', drag('partition', '3'))
    expect(pinned.pinned).toEqual(['3'])
    expect(dropOnPanel(pinned, 'partition', drag('partition', '3'))).toBe(pinned)
    const chipped = dropOnPanel(t, 'topic', drag('partition', '3'))
    expect(chipped.filters).toEqual([{ mode: 'dim', key: 'partition', value: '3' }])
    expect(dropOnPanel(chipped, 'topic', drag('partition', '3'))).toBe(chipped)
  })
})

it('recognises split drag data only', () => {
  expect(isLaneDrag({ ...drag('topic', 'a') })).toBe(true)
  expect(isLaneDrag({ 'joxette:stream-lane': true, lane: 'a' })).toBe(false)
})
```

- [ ] **Step 2: Run to verify it fails**

Run: `cd ui && pnpm exec vitest run src/components/stream/streamSplit.test.ts`
Expected: FAIL.

- [ ] **Step 3: Implement `streamSplit.ts`**

```ts
import { entityTypeOf, type FilterChip, type LaneDimension, type StreamSource } from '../../api/streamTimeline'
import { emptyStreamState, type StreamUrlState } from './streamUrlState'

export const SPLIT_DND_TYPE = 'stream-lane-split'
const MAX_PINNED = 50

export interface LaneDrag { type: typeof SPLIT_DND_TYPE; panel: number; lane: string; lanesBy: LaneDimension; source: StreamSource }

export function isLaneDrag(data: Record<string | symbol, unknown>): data is LaneDrag & Record<string | symbol, unknown> {
  return data.type === SPLIT_DND_TYPE && typeof data.lane === 'string' && typeof data.lanesBy === 'string'
    && typeof data.panel === 'number' && typeof data.source === 'object' && data.source !== null
}

/** The timeline a dragged lane opens. */
export function panelFromLane(d: LaneDrag): StreamUrlState {
  const s = emptyStreamState()
  const type = entityTypeOf(d.lanesBy)
  if (type !== null) return { ...s, source: { kind: 'entity', type, id: d.lane }, lanesBy: 'topic' }
  if (d.lanesBy === 'topic') return { ...s, source: { kind: 'topics', topics: [d.lane] } }
  return { ...s, source: d.source, filters: [{ mode: 'dim', key: d.lanesBy, value: d.lane }] }
}

/** A lane dropped on another panel: pinned there when that panel uses the same lanes, else a dim chip. */
export function dropOnPanel(target: StreamUrlState, targetLanesBy: LaneDimension, d: LaneDrag): StreamUrlState {
  if (targetLanesBy === d.lanesBy) {
    return target.pinned.includes(d.lane) ? target : { ...target, pinned: [...target.pinned, d.lane].slice(0, MAX_PINNED) }
  }
  const chip: FilterChip = { mode: 'dim', key: d.lanesBy, value: d.lane }
  return target.filters.some(c => c.key === chip.key && c.value === chip.value) ? target : { ...target, filters: [...target.filters, chip] }
}

/** The Alt-drag preview: label and swatch, plus the lane's bitmap when there is one. Theme tokens are global (design/tokens.css). */
export function renderLanePreview(container: HTMLElement, lane: { label: string; colour: string }, snapshot: HTMLCanvasElement | null): void {
  const box = document.createElement('div')
  box.className = 'sv-drag-preview'
  box.dataset.testid = 'stream-drag-preview'
  const head = document.createElement('div')
  head.className = 'sv-drag-preview-head'
  const swatch = document.createElement('span')
  swatch.className = 'sv-swatch'
  swatch.style.background = lane.colour
  const name = document.createElement('span')
  name.textContent = lane.label
  head.append(swatch, name)
  box.append(head)
  if (snapshot) {
    snapshot.className = 'sv-drag-preview-strip'
    box.append(snapshot)
  }
  container.append(box)
}
```

- [ ] **Step 4: Run the pure tests**

Run: `cd ui && pnpm exec vitest run src/components/stream/streamSplit.test.ts`
Expected: PASS.

- [ ] **Step 5: Lane snapshot in `StreamCanvas`**

Add `snapshotRef` to the props and register the function in an effect that runs every render (the closure reads current props):

```ts
  const PREVIEW_MAX_W = 480
  const PREVIEW_MAX_H = 64
  useEffect(() => {
    const ref = props.snapshotRef
    if (!ref) return
    ref.current = (laneKey: string) => {
      const base = baseRef.current
      const i = props.lanes.findIndex(l => l.key === laneKey)
      if (!base || i < 0 || size.w === 0) return null
      const top = AXIS_H + i * props.laneHeight - props.scrollTop
      if (top < AXIS_H || top + props.laneHeight > size.h) return null   // scrolled out of view
      const cssW = Math.min(PREVIEW_MAX_W, size.w)
      const cssH = Math.min(PREVIEW_MAX_H, props.laneHeight)
      const out = document.createElement('canvas')
      out.width = Math.round(cssW * size.dpr)
      out.height = Math.round(cssH * size.dpr)
      out.style.width = `${cssW}px`
      out.style.height = `${cssH}px`
      const ctx = out.getContext('2d')
      if (!ctx) return null
      try {
        ctx.drawImage(base, 0, top * size.dpr, size.w * size.dpr, props.laneHeight * size.dpr, 0, 0, out.width, out.height)
      } catch {
        return null
      }
      return out
    }
    return () => { ref.current = null }
  })
```

Put the two constants at module level. Check that the base canvas's backing store is scaled by `size.dpr` (the existing draw code sets `canvas.width = w * dpr`); adjust the source rectangle if it is not.

`StreamTimeline`:
- create `const snapshotRef = useRef<((lane: string) => HTMLCanvasElement | null) | null>(null)`;
- pass it to `StreamCanvas`;
- pass `snapshot={lane => snapshotRef.current?.(lane) ?? null}` to `StreamLanes`;
- pass `split={split && source ? { panel, lanesBy, source } : null}` to `StreamLanes`.

- [ ] **Step 6: The Alt-drag source in `StreamLanes`**

In `LaneRow`'s `draggable({...})`:

```ts
      getInitialData: ({ input }) => {
        const split = propsRef.current?.split
        return split && input.altKey
          ? { type: SPLIT_DND_TYPE, panel: split.panel, lane: key, lanesBy: split.lanesBy, source: split.source }
          : { [LANE_DND_TYPE]: true, lane: key }
      },
      onGenerateDragPreview: ({ nativeSetDragImage, source }) => {
        if (!isLaneDrag(source.data)) return   // a reorder keeps the browser's row preview
        const lane = propsRef.current?.lanes.find(l => l.key === key)
        setCustomNativeDragPreview({
          nativeSetDragImage,
          getOffset: pointerOutsideOfPreview({ x: '16px', y: '8px' }),
          render: ({ container }) => renderLanePreview(container, { label: lane?.label ?? key, colour: lane?.colour ?? 'transparent' },
            propsRef.current?.snapshot?.(key) ?? null),
        })
      },
```

`propsRef` holds `StreamLanesProps`, which now include `split` and `snapshot`. The reorder drop target already checks `source.data[LANE_DND_TYPE] === true`, so a split drag never reorders.

`stream.css`:

```css
.sv-drag-preview { max-width: 480px; padding: 4px 6px; opacity: 0.6; border: 1px solid var(--rule-strong); border-radius: var(--radius-md);
  background: var(--surface-raised); color: var(--ink-primary); box-shadow: var(--shadow-lg); font: 0.75rem var(--font-mono); }
.sv-drag-preview-head { display: flex; align-items: center; gap: 6px; margin-bottom: 3px; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.sv-drag-preview-strip { display: block; border-radius: 3px; }
.sv-split-zone { display: grid; place-items: center; min-height: 64px; border: 2px dashed var(--accent); border-radius: var(--radius-md);
  color: var(--accent); background: var(--accent-wash); font: 0.8125rem var(--font-body); }
.sv-split-zone.over { background: var(--surface-raised); }
.sv-split-zone[aria-disabled=true] { border-color: var(--rule-strong); color: var(--ink-tertiary); background: none; }
.sv-root.split-target { box-shadow: 0 0 0 2px var(--accent); }
```

- [ ] **Step 7: Drop targets**

`StreamTimelinePage`: a monitor shows the zone while a split drag is under way, and the zone adds the panel:

```tsx
  const [dragging, setDragging] = useState(false)
  const [over, setOver] = useState(false)
  const zoneRef = useRef<HTMLDivElement>(null)
  const full = panels.length >= MAX_PANELS
  useEffect(() => monitorForElements({
    canMonitor: ({ source }) => isLaneDrag(source.data),
    onDragStart: () => setDragging(true),
    onDrop: () => { setDragging(false); setOver(false) },
  }), [])
  useEffect(() => {
    const el = zoneRef.current
    if (!el || !dragging) return
    return dropTargetForElements({
      element: el,
      canDrop: ({ source }) => isLaneDrag(source.data) && !full,
      onDragEnter: () => setOver(true),
      onDragLeave: () => setOver(false),
      onDrop: ({ source }) => {
        if (isLaneDrag(source.data)) setPanels(ps => addPanel(ps, panelFromLane(source.data)) ?? ps)
      },
    })
  }, [dragging, full, setPanels])
```

and, after the panels:

```tsx
        {dragging && (
          <div ref={zoneRef} className={`sv-split-zone${over ? ' over' : ''}`} data-testid="stream-split-zone"
            aria-disabled={full} title={full ? 'At most 6 timelines' : undefined}>
            {full ? 'At most 6 timelines' : 'Drop to open in a new timeline'}
          </div>
        )}
```

Pass `split` to each page panel's `StreamTimeline`.

`StreamTimeline`, when `split`, registers its root (`sv-root`) as the secondary target:

```ts
  useEffect(() => {
    const el = rootRef.current
    if (!el || !split) return
    return dropTargetForElements({
      element: el,
      canDrop: ({ source }) => isLaneDrag(source.data) && source.data.panel !== panel,
      onDragEnter: () => el.classList.add('split-target'),
      onDragLeave: () => el.classList.remove('split-target'),
      onDrop: ({ source }) => {
        el.classList.remove('split-target')
        if (isLaneDrag(source.data)) {
          const d = source.data
          setUrlNow(u => dropOnPanel(u, lanesBy, d))
        }
      },
    })
  }, [split, panel, lanesBy, setUrlNow])
```

`rootRef` is the `sv-root` element; add a ref if there is none.

- [ ] **Step 8: Component and e2e tests**

`StreamLanes.test.tsx`: Alt without `split` stays a reorder. Testing pragmatic-dnd in jsdom is not practical, so assert the data through a small exported helper:

```ts
export function laneDragData(split: StreamLanesProps['split'], key: string, altKey: boolean): Record<string, unknown> {
  return split && altKey
    ? { type: SPLIT_DND_TYPE, panel: split.panel, lane: key, lanesBy: split.lanesBy, source: split.source }
    : { [LANE_DND_TYPE]: true, lane: key }
}
```

Use it inside `getInitialData`, and test it:

```ts
  it.each([
    [null, true, false],
    [{ panel: 1, lanesBy: 'partition', source: { kind: 'topics', topics: ['t'] } }, false, false],
    [{ panel: 1, lanesBy: 'partition', source: { kind: 'topics', topics: ['t'] } }, true, true],
  ] as const)('drag data with split %j and alt %s is a split: %s', (split, alt, isSplit) => {
    expect(isLaneDrag(laneDragData(split, '3', alt))).toBe(isSplit)
  })
```

e2e. Playwright's mouse drags fire native HTML5 drag events in Chromium. Hold Alt through the drag with `page.keyboard.down('Alt')`:

```ts
test('alt-drag a lane onto the drop zone opens it in a new timeline; a plain drag still reorders', async ({ page }) => {
  await mockStream(page)
  await page.goto(`/timeline?${src('orders')}&lanes=partition`)
  const lane = page.getByTestId('stream-lane-1')
  const box = (await lane.boundingBox())!
  await page.keyboard.down('Alt')
  await page.mouse.move(box.x + 20, box.y + box.height / 2)
  await page.mouse.down()
  await page.mouse.move(box.x + 20, box.y + box.height / 2 + 30, { steps: 5 })
  const zone = page.getByTestId('stream-split-zone')
  await expect(zone).toBeVisible()
  const z = (await zone.boundingBox())!
  await page.mouse.move(z.x + z.width / 2, z.y + z.height / 2, { steps: 5 })
  await page.mouse.up()
  await page.keyboard.up('Alt')
  await expect(page.getByTestId(/^stream-panel-\d$/)).toHaveCount(2)
  const u = new URL(page.url())
  expect(u.searchParams.getAll('p1.f')).toEqual(['dim:partition:1'])
  expect(u.searchParams.get('p1.src')).toBe('topics:orders')
})
```

If Chromium does not carry Alt into `dragstart`, dispatch the drag with `page.evaluate`: create a `DataTransfer`, then `dragstart` (with `altKey: true`), `dragenter`/`dragover` on the zone, and `drop` and `dragend`, all as `DragEvent`s with `bubbles: true`. Keep the assertions the same.

The existing reorder e2e test (if any) must still pass. That covers "a plain drag still reorders"; otherwise add a plain-drag case asserting `p0.ord` changes.

- [ ] **Step 9: Run everything, then check by hand**

Run: `cd ui && pnpm exec vitest run && pnpm exec tsc -b && rm -f tsconfig.tsbuildinfo && pnpm exec playwright test e2e/stream-timeline.e2e.ts`
Expected: all PASS.

Manual check, against the dev server on 5173 and Joxette on 8080 after the backend tasks are deployed:
1. Open `feed.betgenius.fixture.v1` on `/timeline`. On a first visit, lanes should be by fixture (if a fixture entity type is routed).
2. Alt-drag one fixture lane out and confirm a second timeline opens on that fixture.
3. Check the drag preview in light and in dark mode.

- [ ] **Step 10: Commit**

```bash
git add ui/src ui/e2e
git commit -m "Stream timeline UI: Alt-drag a lane into a new timeline, with a translucent lane preview

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 13: Backend, the entity type source

Runs after Task 5. It needs Task 2's entity dimension handling and Task 3's follow changes.

**Files:**
- Modify: `joxette-service/src/main/java/com/joxette/recording/CassetteRecordingBus.java`
- Modify: `joxette-service/src/main/java/com/joxette/timeline/StreamSource.java`, `StreamQuery.java`, `ResolvedSource.java`, `StreamCatalog.java`, `StreamSql.java`, `StreamService.java`, `StreamFollowService.java`, `StreamTimelineController.java`
- Modify: `docs/stream-timeline.md`, `CLAUDE.md`; regenerate `docs/openapi.json`
- Test: `joxette-service/src/test/java/com/joxette/recording/CassetteRecordingBusTest.java` (or the bus's existing test class), `timeline/StreamQueryTest.java`, `StreamServiceTest.java`, `StreamFollowServiceTest.java`, `StreamTimelineControllerTest.java`

**Interfaces:**
- Consumes: Task 1's `Kind.ENTITY`; Task 2's `ResolvedSource`, `entityHide`, dedup per `entity_id`; Task 3's `Fields.entities`.
- Produces:
  - `StreamSource.EntityType(String type)`.
  - `StreamSource.parse(topics, entity, entityType)`, where exactly one is given.
  - `ResolvedSource.EntityTypeTable(String type, String table, List<String> routedTopics)` and `ResolvedSource.entityType()` (nullable).
  - `CassetteRecordingBus.subscribeEntityType(String type)` → `EntitySubscription`.
  - The query param `entityType=<type>` on `/density`, `/events`, `/follow`, `/fields` and `/values`.

Rules (spec addendum):
- **Rows:** `lake.main.entity_<type>`, every topic, plus the window.
- **Default lanes:** `entity:<type>`. `entity:<other type>` as lanes or colour is a 400.
- **Entity on events:** `(type, entity_id)` from the row.
- **`unattributed`:** null.
- **Hide filter `entity:<type>:<id>`** on the same type: `entity_id <> ?`.
- **Lane status:** the type's routed topics.
- **Follow:** one type-wide bus subscription, counted towards the follow capacity.

- [ ] **Step 1: Write the failing tests**

Bus test (follow the existing bus test's way of publishing a `WriteBatch` with entity items):

```java
    @Test
    void aTypeWideSubscriptionReceivesEveryEntityOfTheTypeAndCountsOnce() {
        CassetteRecordingBus.EntitySubscription sub = bus.subscribeEntityType("order");
        assertThat(bus.activeSubscriptionCount()).isEqualTo(1);
        bus.publish(batchWithEntityRoutes("orders.events", route("order", "o-1"), route("order", "o-2"), route("sport", "s")));
        assertThat(sub.queue()).extracting(EntityRecord::entityId).containsExactly("o-1", "o-2");
        sub.close();
        assertThat(bus.activeSubscriptionCount()).isZero();
    }
```

`batchWithEntityRoutes` and `route` stand for however the existing bus tests build a batch whose entity items carry those routes. Reuse their builders.

`StreamQueryTest`:

```java
    @ParameterizedTest
    @CsvSource(delimiter = '|', nullValues = "-", value = {
            "orders | -       | -     | ",            // topics only: fine
            "-      | -       | order | ",            // entityType only: fine
            "orders | -       | order | exactly one",
            "-      | order:1 | order | exactly one",
            "-      | -       | Bad!  | entity type",
    })
    void parsesTheEntityTypeSource(String topics, String entity, String entityType, String error) {
        if (error == null) {
            assertThatCode(() -> StreamSource.parse(topics, entity, entityType)).doesNotThrowAnyException();
        } else {
            assertThatThrownBy(() -> StreamSource.parse(topics, entity, entityType))
                    .isInstanceOf(ValidationException.class).hasMessageContaining(error);
        }
    }

    @Test
    void anEntityTypeSourceDefaultsToLanesByItsEntity() {
        assertThat(StreamQuery.of(null, null, "order", null, null, null, null, T0, T1).lanesBy().wire()).isEqualTo("entity:order");
    }
```

`StreamQuery.of` gains `entityType` as its third argument. Update every existing `StreamQuery.of(...)` / `forFollow(...)` call in main and test code, passing `null`. (`StreamSource.parse` validates the type with the same messages as `entity=`; match the substring your implementation produces.)

`StreamServiceTest`:

```java
    @Test
    void anEntityTypeSourceReadsEveryEntityOfTheType() throws Exception {
        entityRow("o-1", 0, 1, 5);
        entityRow("o-1", 0, 2, 6);
        entityRow("o-2", 0, 2, 6);
        StreamQuery q = StreamQuery.of(null, null, "order", null, null, null, null, T0, T1);
        DensityResponse d = service.density(q, 60);
        assertThat(d.lanesBy()).isEqualTo("entity:order");
        assertThat(d.lanes()).extracting(DensityLane::lane, DensityLane::total).containsExactly(tuple("o-1", 2L), tuple("o-2", 1L));
        assertThat(d.unattributed()).isNull();
        assertThat(service.events(q, 10, null, null).events()).extracting(e -> e.entity().id()).containsExactly("o-1", "o-1", "o-2");
        StreamQuery hide = StreamQuery.of(null, null, "order", null, null, new String[]{"hide:entity:order:o-1"}, null, T0, T1);
        assertThat(service.events(hide, 10, null, null).events()).extracting(e -> e.entity().id()).containsExactly("o-2");
    }

    @Test
    void anEntityTypeSourceRejectsAnotherEntityTypeAndUnknownTypes() {
        assertThatThrownBy(() -> service.density(StreamQuery.of(null, null, "order", "entity:sport", null, null, null, T0, T1), 60))
                .isInstanceOf(ValidationException.class);
        assertThatThrownBy(() -> service.density(StreamQuery.of(null, null, "ghost", null, null, null, null, T0, T1), 60))
                .isInstanceOf(ResourceNotFoundException.class);
    }
```

The argument order of `StreamQuery.of` is now `(topics, entity, entityType, lanesBy, colourBy, filters, pinned, from, to)`.

`StreamFollowServiceTest`: opening a follow for `entityType=order` subscribes once with `subscribeEntityType("order")`. A record from that subscription becomes an event in lane `o-1` with `entity` `(order, o-1)`. Use the file's existing open/session test pattern.

`StreamTimelineControllerTest`: `/timeline/density?entityType=order&from=…&to=…&step=60` reaches `service.density` with `q.source()` equal to `new StreamSource.EntityType("order")`. Capture it with `ArgumentCaptor`, as the file does for other params.

- [ ] **Step 2: Run them to verify they fail**

Run: `… -Dtest='com.joxette.timeline.**,CassetteRecordingBusTest' …` (use the bus test class's actual name).
Expected: compilation failure.

- [ ] **Step 3: Implement the bus**

In `CassetteRecordingBus`:

```java
    private final ConcurrentHashMap<String, CopyOnWriteArrayList<EntitySubscription>> typeSubs = new ConcurrentHashMap<>();

    /** Every routed record of {@code entityType}, whatever its id (the stream timeline's entity type source). */
    public EntitySubscription subscribeEntityType(String entityType) {
        Objects.requireNonNull(entityType, "entityType");
        EntitySubscription sub = new EntitySubscription(new EntityKey(entityType, ""), defaultCapacity, true);
        typeSubs.computeIfAbsent(entityType, k -> new CopyOnWriteArrayList<>()).add(sub);
        return sub;
    }
```

Use the same map type as `entitySubs` (check its declaration).

`EntitySubscription` gains `private final boolean typeWide`. The existing constructor passes `false`. In `close()`, branch:

```java
                if (typeWide) {
                    CopyOnWriteArrayList<EntitySubscription> list = typeSubs.get(key.entityType());
                    if (list != null) {
                        list.remove(this);
                        typeSubs.computeIfPresent(key.entityType(), (k, v) -> v.isEmpty() ? null : v);
                    }
                    return;
                }
```

Then:
- `activeSubscriptionCount()` also sums `typeSubs`.
- `publish`'s fast path becomes `topicSubs.isEmpty() && entitySubs.isEmpty() && typeSubs.isEmpty()`.
- In the entity fanout loop, deliver to both lists, building the `EntityRecord` once:

```java
            for (EntityRoute route : item.routes()) {
                CopyOnWriteArrayList<EntitySubscription> subs = entitySubs.get(new EntityKey(route.entityType(), route.entityId()));
                CopyOnWriteArrayList<EntitySubscription> wide = typeSubs.get(route.entityType());
                boolean anySubs = subs != null && !subs.isEmpty();
                boolean anyWide = wide != null && !wide.isEmpty();
                if (!anySubs && !anyWide) continue;
                EntityRecord er = toEntityRecord(route, item.message(), recordedAt);
                if (anySubs) for (EntitySubscription sub : subs) deliver(sub, er);
                if (anyWide) for (EntitySubscription sub : wide) deliver(sub, er);
            }
```

- [ ] **Step 4: Implement the source**

`StreamSource`:
- `record EntityType(String type) implements StreamSource {}`
- `parse(String topics, String entity, String entityType)`: count the non-blank params. Anything but exactly one gives `ValidationException.field("source", "give exactly one of topics=<a,b>, entity=<type>:<id> or entityType=<type>")`.
- For `entityType`, run `SchemaManager.validateEntityType(type)` and also require `StreamLimits.ENTITY_TYPE` (the table name is built from it), then return `new EntityType(type)`.

`StreamQuery`:
- `of` and `forFollow` take `entityType` after `entity`, and `build` passes it to `StreamSource.parse`.
- The default `lanesBy` becomes:

```java
        StreamDimension lanes = lanesBy == null || lanesBy.isBlank()
                ? switch (source) {
                    case StreamSource.EntityType t -> new StreamDimension(StreamDimension.Kind.ENTITY, t.type());
                    case StreamSource.Topics t when t.topics().size() == 1 -> StreamDimension.PARTITION;
                    default -> StreamDimension.TOPIC;
                }
                : StreamDimension.lane(lanesBy, "lanesBy");
```

The record-lookup query in `StreamService.record` passes `StreamDimension.TOPIC`, which stays valid. The record endpoint (`/timeline/record`) also accepts `entityType`. It reads the type table by `(topic, partition, offset)` within ±1 s: `source()` handles it, and the topic check applies only to topics sources.

`ResolvedSource`:
- Add a component `EntityTypeTable entityType`, with `record EntityTypeTable(String type, String table, List<String> routedTopics)`.
- Keep the 4- and 6-argument constructors (passing `null`).
- Add `static ResolvedSource ofEntityType(String type, List<String> routedTopics, Map<String, Boolean> paused)`, with `SchemaManager.validateEntityType(type)` and table `"lake.main.entity_" + type`.
- `laneTopics()` returns `entityType.routedTopics()` when set.

`StreamCatalog.resolve`:
- New `case StreamSource.EntityType t -> resolveEntityType(t.type())`. It calls `entityBuckets(type)` only to 404 an unknown type, reads `entitySourceTopics(type)` for the routed topics, then their paused flags, as `resolveEntity` does.
- After that, when `base.entityType() != null`, an entity dimension must name the same type. Otherwise throw `ValidationException.field(field, "an entity type source only has entity:" + type)`. Skip the topics-source routing check for it, and don't set `entityLanes`.

`StreamSql`:
- In `source(...)`:

```java
        if (src.entityType() != null) {
            s.text("SELECT topic, kafka_partition, kafka_offset, kafka_timestamp, recorded_at, kafka_key, kafka_value,"
                    + " headers, message_type, entity_id FROM " + src.entityType().table() + " WHERE TRUE");
            window(s, from, to);
            return;
        }
```

- In `entityHide`, `sameTable` also holds for `src.entityType() != null && src.entityType().type().equals(type)`.
- `find(... ENTITY ...)`: an entity type source matches `entity_id = ?` directly, like an entity source.

`StreamService`:
- `events`: no attribution for an entity type source (`routed` is empty when `src.isEntity() || src.entityType() != null`).
- `toEvent`: `else if (src.entityType() != null) entity = new StreamEntityRef(src.entityType().type(), rs.getString("entity_id"));`
- `density`: `unattributed` stays null, because `entityLanes` is null for this source.
- `fields`: `entityTypes` is `List.of(type)` for an entity type source, so the UI's first-visit default can use it.

`StreamFollowService.open`:

```java
            int needed = src.isEntity() || src.entityType() != null ? 1 : src.topics().size();
            …
            if (src.entityType() != null) {
                String type = src.entityType().type();
                FollowSubscription<EntityRecord, ?> follow = FollowSubscription.forEntity(bus.subscribeEntityType(type));
                feeds.add(new StreamFollowSession.Feed<>(follow, r -> toEvent(r, type, q)));
            } else if (src.isEntity()) {
```

`toEvent(EntityRecord, type, q)` already sets `entity` from `r.entityId()`. Its `Fields.entities` is `Map.of(type, r.entityId())`, so the `entity:<type>` lane is the id.

`StreamTimelineController`: add `@Parameter(description = "<entityType>: every entity of one type") @RequestParam(required = false) String entityType` to `/density`, `/events`, `/follow`, `/fields`, `/values` and `/record`, and pass it through.

- [ ] **Step 5: Document**

`docs/stream-timeline.md`: in "Common parameters", the source becomes "`topics=a,b` **or** `entity=<type>:<id>` **or** `entityType=<type>`. Exactly one." Add:

```markdown
### Entity type source

`entityType=<type>` reads `lake.main.entity_<type>` for every entity and every topic (so `entity_only` topics are covered).
Lanes default to `entity:<type>` (one per entity); another type's entity dimension is a 400; events carry `entity` from the
row, once per entity; `unattributed` is `null`. Follow uses one type-wide recording-bus subscription. Live, a message routed
to two entities of the type shows once (follow de-duplicates per (topic, partition) offset); history shows it per entity.
```

In `CLAUDE.md`'s stream timeline section, mention the `entityType=` source in one line. Regenerate `docs/openapi.json` with the `SpringDocIT` command, and check that the diff only adds the `entityType` params.

- [ ] **Step 6: Run the tests**

Run: `… -Dtest='com.joxette.timeline.**,com.joxette.recording.**' …`, then the `SpringDocIT` command.
Expected: PASS.

- [ ] **Step 7: Commit**

```bash
git add joxette-service/src docs/stream-timeline.md CLAUDE.md docs/openapi.json
git commit -m "Stream timeline: entity type source (every entity of one type), with a type-wide follow subscription

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

### Task 14: UI, the entity type timeline page

Runs after Task 13 and Task 10. Task 12 is optional: without it, the split rule is simply not exercised here.

**Files:**
- Modify: `ui/src/api/streamTimeline.ts`, `ui/src/components/stream/streamUrlState.ts`, `streamGrouping.ts`, `StreamToolbar.tsx`, `streamView.ts`
- Create: `ui/src/routes/entities/$entityType/timeline.tsx`
- Modify: `ui/src/routes/entities/$entityType/index.tsx` (link)
- Test: `streamUrlState.test.ts`, `streamGrouping.test.ts`, `ui/src/api/streamTimeline.test.ts`, `ui/src/routes/streamRoutes.test.ts`, `ui/e2e/stream-timeline.e2e.ts`

**Interfaces:**
- Consumes: Task 13's `entityType=` param.
- Produces:
  - `StreamSource` adds `{ kind: 'entityType'; type: string }`.
  - `encodeSource` gives `entities:<type>`, and `parseSource` reads it.
  - `sourceParams` gives `[['entityType', type]]`.
  - `sourceKey` gives `entities:<type>`; `sourceDefaultLanes` and `firstVisitLanes` give `entity:<type>`.
  - Route `/entities/$entityType/timeline`.

Rules:
- **The page** has the topic timeline page's layout. It is locked to `{ kind: 'entityType', type }`, single panel, with no summary panel (none exists for a type).
- **The entity type page** links to it: "Timeline of all <type> entities".
- **On `/timeline`, the source picker** offers the configured entity types under "Entity type" (from `entitiesApi.list`). Picking one sets the source.
- **Fit for an entity type** uses the min `firstSeen` and max `lastSeen` across its entities. Read them from `cassettesApi.listEntities(type, { sortBy: 'lastActive', limit: 1 })` for the latest. For the earliest, check what the type's storage or stats endpoint returns (`GET /entities/{entity_type}` stats). If no endpoint gives a time range, Fit says "No recorded range to fit" for this source; record that as a follow-up rather than adding an endpoint here.
- **Every `switch` on `source.kind`** needs the new arm. Find them with `grep -rn "kind === 'topics'\|kind === 'entity'\|source.kind" ui/src`. Examples: source labels ("order (all)"), `fetchSelectedEvent`, and the trace, which keeps using the selected event's own entity.

- [ ] **Step 1: Write the failing tests**

`streamUrlState.test.ts`:

```ts
  it.each([
    ['entities:order', { kind: 'entityType', type: 'order' }],
    ['entities:Order', null],
    ['entities:', null],
  ] as const)('parses the entity type source %s', (raw, expected) => {
    expect(parseSource(raw)).toEqual(expected)
    if (expected) expect(encodeSource(expected)).toBe(raw)
  })
```

`streamGrouping.test.ts`:

```ts
  it('an entity type source keys and defaults by its entity', () => {
    const s = { kind: 'entityType', type: 'order' } as const
    expect(sourceKey(s)).toBe('entities:order')
    expect(firstVisitLanes(s, { entityTypes: ['order'], messageTypes: true })).toBe('entity:order')
    expect(firstVisitLanes(s, null)).toBe('entity:order')
  })
```

`streamTimeline.test.ts`: `queryParams({ ...q, source: { kind: 'entityType', type: 'order' } }, false)[0]` is `['entityType', 'order']`.

`routes/streamRoutes.test.ts`: follow how the file checks the topic and entity routes, and add that `/entities/order/timeline` renders a timeline locked to `entities:order`, with no source picker (`stream-source` absent).

e2e:

```ts
test('the entity type timeline shows one lane per entity', async ({ page }) => {
  const mock = await mockStream(page)
  await page.goto('/entities/order/timeline')
  await expect.poll(() => mock.lastDensityParam('entityType')).toBe('order')
  await expect.poll(() => mock.lastDensityParam('lanesBy')).toBe('entity:order')
})
```

Add `lastDensityParam(name)` to the mock if it lacks a way to read the last density request's params. Make the density mock answer an `entityType` source with lanes such as `o-1`, `o-2`.

- [ ] **Step 2: Run to verify they fail**

Run: `cd ui && pnpm exec vitest run src/components/stream src/api src/routes/streamRoutes.test.ts`
Expected: FAIL.

- [ ] **Step 3: Implement**

`api/streamTimeline.ts`:

```ts
export type StreamSource =
  | { kind: 'topics'; topics: string[] }
  | { kind: 'entity'; type: string; id: string }
  | { kind: 'entityType'; type: string }
```

and in `sourceParams`:

```ts
  if (source.kind === 'entityType') return [['entityType', source.type]]
```

`streamUrlState.ts`:

```ts
export function encodeSource(s: StreamSource): string {
  return s.kind === 'topics' ? `topics:${s.topics.join(',')}` : s.kind === 'entity' ? `entity:${s.type}:${s.id}` : `entities:${s.type}`
}
```

and in `parseSource`, before `return null`:

```ts
  if (raw.startsWith('entities:')) {
    const type = raw.slice(9)
    return ENTITY_TYPE.test(type) ? { kind: 'entityType', type } : null
  }
```

`streamGrouping.ts`:
- `sourceKey`: `s.kind === 'entityType' ? `entities:${s.type}` : …`.
- `sourceDefaultLanes` and `firstVisitLanes` return `` `entity:${s.type}` `` for `entityType` first.

`routes/entities/$entityType/timeline.tsx`: copy `routes/topics/$topic_.timeline.tsx`'s structure with these changes:
- `createFileRoute('/entities/$entityType/timeline')`;
- `source = useMemo(() => ({ kind: 'entityType', type: entityType }), [entityType])`;
- back link to `/entities/$entityType`;
- title "Timeline · all <type>";
- `<StreamTimeline initialSource={source} defaultLanesBy={`entity:${entityType}`} lockSource />`, with no `summary`.

Run `pnpm exec tsr generate` (or the project's route-generation step: check `package.json` scripts for `tsr` or the Vite plugin) so `routeTree.gen.ts` picks it up.

`routes/entities/$entityType/index.tsx`: add a `Link` to `/entities/$entityType/timeline` next to the type's existing actions, labelled "Timeline of all {entityType} entities".

`StreamToolbar.tsx`, `SourcePicker`: below the entity id form, an "Entity type" row. Use `<select aria-label="Entity type timeline">` with the configured types and an "Open type" button that calls `onSource({ kind: 'entityType', type })`. The button label reads `{source.type} (all)` for this kind.

Fit (`streamView.ts` `fitRangeOutcome`): add the `entityType` arm per the rule above.

- [ ] **Step 4: Run everything**

Run: `cd ui && pnpm exec vitest run && pnpm exec tsc -b && rm -f tsconfig.tsbuildinfo && pnpm exec playwright test e2e/stream-timeline.e2e.ts`
Expected: all PASS.

- [ ] **Step 5: Commit**

```bash
git add ui/src ui/e2e
git commit -m "Stream timeline UI: entity type timeline page (/entities/<type>/timeline) and source

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

## Spec coverage (self-review)

| Spec item | Task |
|---|---|
| `entity:<type>` parsing, validation, routed-only, 400 | 1, 2 |
| Density from the entity table, top-50/pinned/other unchanged, once per entity | 2 |
| `unattributed` | 2 (backend), 8 (UI note) |
| Events by entity, `entity` set directly | 2 |
| Entity filter / hide chip (`EXISTS` on the entity table) | 2 (server hide), 6 (client dim) |
| Follow via the recorder's routing rules | 3 |
| `/timeline/fields` (sample, depth, 200 paths, `present`/`distinct`/`sampleValues`, allowlist, `entityTypes`) | 4 |
| `/timeline/values` (dim incl. `entity:` and `key`, prefix bound, limit, `(none)`) | 5 |
| Entity autocomplete (corrected to `/search`) | 10 |
| Panel URL state, legacy as p0, byte-for-byte, 6 cap | 7 |
| Page: shared toolbar row, panels with headers, shared window and crosshair, one side panel | 7 (side panel rule), 11 |
| Per-panel data, 409 inline per panel | 11 (existing per-panel error display) |
| Topic/entity routes single-panel and locked | 11 |
| Alt-drag split, drop zone, secondary header target, mapping per dimension | 12 |
| Drag preview (bitmap ≤ 480 × 64, opacity 0.6, shadow, theme-aware, fallback) | 12 |
| `StreamCombobox` (ARIA, keys, 200 ms, Query cache), pickers, chip values, pin, source, Find | 9, 10 |
| Empty/error states inline, 503 "unavailable", free text kept | 6 (quiet 503), 9 |
| Remembered grouping, `localStorage` key, fallback order, URL wins, storage failures silent | 8 |
| Testing table: unit, integration, Vitest, e2e, manual | every task; manual in 12 |
| Addendum: entity type source, type-wide follow, `/entities/<type>/timeline`, picker | 13, 14 |
