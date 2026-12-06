# Stream Timeline Backend (Sub-project 1, backend) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Give the unified stream timeline its read API over Joxette's recordings:
- `GET /v1/timeline/density`: counts per (lane, colour, bucket), the top 50 lanes plus pinned plus an `other` lane;
- `GET /v1/timeline/events`: events in time order, paged with a signed cursor, with an optional `find`;
- `GET /v1/timeline/follow`: one multiplexed SSE connection carrying `event`, `lane-status`, `unavailable` and `available` for every lane of a source.

The UI is the companion plan, `2026-12-06-stream-timeline-ui.md`. Its API types mirror the DTOs in Task 5 and the SSE payloads in Task 6 field for field.

**Architecture:**
- **Package.** Everything new lives in `com.joxette.timeline` in `joxette-service`, under the path prefix `/v1/timeline` so it never overlaps the existing saved-stream API (`com.joxette.streams.StreamController`, `/v1/streams/{id}`), which is untouched. The new controller is called `StreamTimelineController` so its bean name does not clash with `streamController`.
- **Request model.** `StreamQuery.of(...)` validates every raw parameter into records: `StreamSource` (`Topics` or `Entity`), `StreamDimension` (`topic`, `partition`, `messageType`, `header:<k>`, `json:<path>`), `StreamFilter` (`<mode>:<key>:<value>`), pinned lanes, `from`/`to`. Header keys and JSON paths match allowlist patterns; every value is bound as a JDBC parameter.
- **SQL.** `StreamSql` builds `SqlQuery(sql, params)` objects: a `UNION ALL` of the selected general tables (each contributing its constant topic name) or the entity table filtered by `entity_id` and its `bucket`, a lane expression and a colour expression per dimension, `hide` filters, and either a density aggregation (`time_bucket` aligned to the epoch, windowed rank, fold into `other`) or a keyset-paged event list with `QUALIFY` de-duplication.
- **Isolation.** `StreamQueryExecutor` runs every statement (including the config-table lookups) on a **fresh `DuckDBConnection#duplicate()`** of a dedicated `streamsDuckDbConnection` bean, on a virtual thread, at most 8 at once, with `SET http_timeout = 10` on that connection and a 10 s `Future.get` bound. A timeout or any SQL failure becomes `UpstreamUnavailableException` (503 `ERR_UPSTREAM_UNAVAILABLE`). It never touches the shared `Connection` or its `synchronized(duckDB)` monitor.
- **Entity attribution.** Each event carries `entity: {type, id}` when routed. For an entity source it is the source entity. For topic sources, `EntityAttributor` asks `MessageRouter.resolveEntityRoutes(KafkaMessage)`, a new side-effect-free method split out of `route()`, so attribution follows exactly the routing rules the recorder applies.
- **Follow.** `StreamFollowService` multiplexes the existing replay follow mechanism: one `CassetteRecordingBus` subscription and one `FollowSubscription` (its own cursor) per topic, or one entity subscription for an entity source. One virtual thread per feed maps records with the Java mirror of the SQL dimension semantics (`EventValues`) and writes through the shared non-blocking `SseEventWriter` (256-event queue, close on overflow). `LaneStatusHub` turns `ConfigEventBus` topic events (`paused`, `resumed`, `deleted`) into `lane-status`; a heartbeat-cadence probe of the config tables through the executor emits `unavailable` once on failure and `available` on recovery.
- **Shared SSE writer.** `SseEventWriter` moves from `com.joxette.telemetry.read` to `com.joxette.api.sse`, with the task name and the shutdown error passed in, so telemetry and streams share it.

**Tech Stack:** Java 25, Spring Boot 4 (Spring MVC, `SseEmitter`), DuckDB JDBC 2.0.1.0 with DuckLake, Jackson 3 (`tools.jackson`), springdoc, Apache Pekko typed (`ConfigEventBus`), JUnit 5, AssertJ, Mockito, Awaitility, Testcontainers (`apache/kafka-native:4.0.2`).

## Global Constraints

- **Spec (binding):** `docs/superpowers/specs/2026-12-06-stream-timeline-design.md`, sections "Backend (joxette-service)", "Failure handling" and the Testing rows "Request validation and SQL builder", "Density and events", "Follow" and "API contract".
- **Read sources:** only the general cassette tables `lake.main.general_<SchemaManager.normalize(topic)>` and the entity tables `lake.main.entity_<type>`, plus the config tables `topic_configs`, `entity_type_configs` and `entity_source_mappings`. Never the telemetry lake.
- **Isolation:** every query runs on a fresh `duplicate()` of `streamsDuckDbConnection`, never on the shared `Connection` and never inside `synchronized(duckDB)`. At most 8 stream queries run at once; waiting for a slot counts towards the timeout.
- **Timeout:** 10 s per query (`StreamLimits.QUERY_TIMEOUT`). The duplicate gets `SET http_timeout = 10` (seconds; `Statement.cancel()` does not unblock a stuck httpfs read, see `ReconciliationService`) and `SET TimeZone = 'UTC'`. A timeout or SQL failure is `UpstreamUnavailableException` → 503 `ERR_UPSTREAM_UNAVAILABLE`.
- **Inputs (`StreamQuery`):**
  - source: exactly one of `topics=a,b,c` (1–20 recorded topics) or `entity=<type>:<id>` (split at the first `:`; the id may contain `:`; 1–512 chars);
  - `lanesBy`: `topic` | `partition` | `messageType` | `header:<k>` | `json:<path>`; default `topic` for multi-topic and entity sources, `partition` for a single topic;
  - `colourBy`: optional, same dimensions;
  - `filter` (repeatable): `<mode>:<key>:<value>` with mode `dim` | `hide` and key `messageType` | `partition` | `key` | `topic` | `header:<k>` | `json:<path>`. Only `hide` is applied on the server; `dim` is accepted and ignored. At most 20 filters; value ≤ 1024 chars;
  - `pinned` (repeatable): at most 50 values, each ≤ 512 chars;
  - `from`, `to`: ISO-8601 instants, `from < to`.
- **Allowlists:** topic names `[A-Za-z0-9._-]{1,249}`; header keys `[A-Za-z0-9._-]{1,128}`; JSON paths `\$(\.[A-Za-z_][A-Za-z0-9_-]{0,63}|\[[0-9]{1,4}\]){1,16}`; entity types `[a-z][a-z0-9_]*` (`SchemaManager.validateEntityType`). None of these patterns admit `:`, which makes `filter` parsing unambiguous.
- **Errors:** malformed input → 400 `ERR_VALIDATION` via `ValidationException.field(...)`; a topic that is not in `topic_configs` → 404 `ResourceNotFoundException.topic`; an entity type that is not configured → 404 `ResourceNotFoundException.entityType`; a topic whose mode is `entity_only` (no general table) in a `topics` source → 400 `ERR_VALIDATION`; a bad cursor → 400 `ERR_INVALID_CURSOR`. No controller catches or translates; `GlobalExceptionHandler` renders everything.
- **Density:**
  - `step` in whole seconds, `step ≥ 1`. `from` is floored and `to` ceiled to multiples of `step` since the epoch; the response carries the aligned values. More than **2,000** buckets → 400, not a clamp (the UI caches chunks by `(query, step, chunkStart)`).
  - Bucket start `t` is **epoch milliseconds** (a JSON number), from `epoch_ms(time_bucket(to_seconds(step), kafka_timestamp, TIMESTAMPTZ '1970-01-01 00:00:00+00'))` — epoch-aligned whatever the session time zone (verified on DuckDB 2.0.1 with `TimeZone='Europe/Zagreb'`).
  - Lanes: pinned values first, then by count; at most **50** lanes in total, pinned always included (each pin takes one of the 50 slots even when it has no events, so `50 − pinned` unpinned lanes are kept); everything else is folded into `other: {total, values, buckets}` (`values` = number of distinct folded lane values). `other` is `null` when nothing was folded. A pinned value with no events is returned with `total: 0` and no buckets.
  - Buckets with no events are omitted. `byColour` is `{}` when `colourBy` is absent.
  - Density counts are not de-duplicated (duplicates are rare and harmless for a density strip); events are.
- **Lane values:** a NULL dimension value is the lane `"(none)"` (`StreamLimits.NONE`) in SQL, in Java and in the UI.
- **Events:** time order `(kafka_timestamp, topic, kafka_partition, kafka_offset)`; at most **2,000** per page (`limit` 1–2000, default 2000); `cursor` is opaque and signed with `CursorSignature`; duplicates are removed with `QUALIFY row_number() OVER (PARTITION BY topic, kafka_partition, kafka_offset ORDER BY recorded_at DESC) = 1`. `preview` is the first 256 characters of the value as UTF-8, or of its standard base64 when it is not UTF-8. `key` is the key as UTF-8, else base64. The full value comes from the existing cassette replay endpoints.
- **Find** (`/events` only): `find=key:<v>` | `entity:<id>` | `text:<v>` | `json:<path>:<v>`, at most 1 per request; matches are returned in time order like any page.
- **Follow:** events from the moment of connection; the client fills gaps with `GET /events`. Payloads: `event` = one `StreamEvent`; `lane-status` = `{topic, state}` with `state` `recording` | `paused` | `removed`, sent once per topic on connect and on every change; `unavailable` = `{detail}`; `available` = `{}`. Heartbeats are SSE comments at `joxette.replay.follow.heartbeat-seconds` (15 s). One bus subscription per topic counts towards `joxette.replay.follow.max-subscriptions` → 409 `ConflictException.followCapacityReached` when the source would exceed it. A bus subscription overflow or a full writer queue closes the connection.
- **Repo rules:**
  - Build with `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn …`; there is no `mvnw`.
  - Use Awaitility (`await().atMost(...).untilAsserted(...)`), never `Thread.sleep`.
  - Prefer `@ParameterizedTest` (`@CsvSource` for scalars, `@MethodSource` for objects).
  - RFC 7807 typed exceptions from `com.joxette.api.error`; no controller-level catch/translate.
  - Never pass `$$` SQL through `duckdb -c`; use `duckdb -f <file>` for any manual check.
  - Never open the live `joxette-service/data/joxette.ducklake` (a running Joxette holds it); copy it to a scratch directory first. Do not touch the live Joxette on 8080 or the dev server on 5173.
- **Commits:** stage exact paths only (never `git add -A`); never commit `claude-session.txt`, `claude_session.txt`, `package-lock.json`, `test-results` or `playwright-report`; do not push. Every commit message ends with exactly:
  ```
  Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
  Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4
  ```
- **Verified against the real recording** (a copy of `joxette.ducklake`, RustFS on `localhost:9000`): general tables have **no** `kafka_value_str` column (it is dropped by `SchemaManager` migrations; `CLAUDE.md` is out of date), `metadata` is NULL for the fixture topic, and the JSON lives in `kafka_value` BLOB. So the JSON expression is `TRY(json_extract_string(TRY(decode(kafka_value)), ?))`: `decode` fails on non-UTF-8 and `json_extract_string` throws `Malformed JSON` on non-JSON text, and both must yield NULL. `headers` is `STRUCT(key VARCHAR, value VARCHAR)[]`. The density query shape below ran in 0.16 s for a 1 h window of `feed.betgenius.fixture.v1`.

---

## File Structure

```
joxette-service/src/main/java/com/joxette/api/sse/SseEventWriter.java        (moved from telemetry/read; task name + shutdown error injected)
joxette-service/src/test/java/com/joxette/api/sse/SseEventWriterTest.java    (moved)
joxette-service/src/main/java/com/joxette/telemetry/read/TelemetryController.java, SseLiveSubscriber.java, MultiplexedStream.java  (modify: import + constructor)
joxette-service/src/main/java/com/joxette/replay/CursorSignature.java        (modify: public)
joxette-service/src/main/java/com/joxette/replay/TopicReplayService.java     (modify: mapHeaders public)
joxette-service/src/main/java/com/joxette/replay/MessageRouter.java          (modify: resolveEntityRoutes)
joxette-service/src/main/java/com/joxette/config/DuckDBConfig.java           (modify: streamsDuckDbConnection bean)
joxette-service/src/main/java/com/joxette/timeline/
    StreamLimits.java          constants (limits, timeout, NONE)
    StreamDimension.java       lanesBy / colourBy / filter key
    StreamFilter.java          <mode>:<key>:<value>
    StreamSource.java          sealed: Topics | Entity
    StreamFind.java            find=<kind>:...
    StreamQuery.java           validated request
    StreamCursor.java          signed keyset cursor
    SqlQuery.java              sql + positional params
    ResolvedSource.java        source + table names + bucket + routed topics
    StreamSql.java             SQL builder (config, density, events)
    StreamQueryExecutor.java   duplicate() per query, 10 s, ≤ 8 concurrent
    StreamCatalog.java         resolves a StreamQuery against the config tables
    EventValues.java           Java mirror of the SQL dimension / filter / preview semantics
    EntityAttributor.java      entity {type,id} for topic events via MessageRouter
    DensityBucket.java, DensityLane.java, OtherLane.java, DensityResponse.java
    StreamEntityRef.java, StreamEvent.java, StreamEventPage.java, LaneStatus.java
    StreamService.java         density + events
    LaneStatusHub.java         ConfigEventBus → listeners
    StreamFollowSession.java   one SSE connection, one VT per feed
    StreamFollowService.java   opens sessions (capacity, subscriptions, initial status)
    StreamTimelineConfig.java  executor bean
    StreamTimelineController.java  GET /timeline/density|events|follow
joxette-service/src/test/java/com/joxette/timeline/
    StreamQueryTest.java, StreamCursorTest.java, StreamSqlTest.java, EventValuesTest.java,
    StreamQueryExecutorTest.java, StreamServiceTest.java, StreamFollowSessionTest.java,
    StreamTimelineControllerTest.java
joxette-service/src/test/java/com/joxette/it/StreamTimelineIT.java, StreamFollowIT.java
docs/openapi.json (regenerated), docs/stream-timeline.md (create), CLAUDE.md (modify)
```

**Contract with the UI plan** (`2026-12-06-stream-timeline-ui.md`, `ui/src/api/streamTimeline.ts`):

| Endpoint / event | JSON |
|---|---|
| `GET /v1/timeline/density?(topics=…\|entity=…)&lanesBy&colourBy&filter*&pinned*&from&to&step` | `DensityResponse {from: ISO, to: ISO, stepSeconds: number, lanesBy: string, colourBy: string\|null, lanes: DensityLane[], other: OtherLane\|null}` |
| | `DensityLane {lane: string, total: number, pinned: boolean, buckets: DensityBucket[]}` |
| | `OtherLane {total: number, values: number, buckets: DensityBucket[]}` |
| | `DensityBucket {t: number /* epoch ms */, count: number, byColour: Record<string, number>}` |
| `GET /v1/timeline/events?…&from&to&limit&cursor&find` | `StreamEventPage {events: StreamEvent[], cursor: string\|null, hasMore: boolean}` |
| | `StreamEvent {topic, partition, offset, timestamp: ISO, recordedAt: ISO, key: string\|null, messageType: string\|null, lane: string, colour: string\|null, entity: {type, id}\|null, preview: string\|null}` |
| `GET /v1/timeline/follow?…` (SSE) | `event: event` → `StreamEvent`; `event: lane-status` → `{topic, state: 'recording'\|'paused'\|'removed'}`; `event: unavailable` → `{detail}`; `event: available` → `{}`; `: heartbeat` comments |

All DTO fields are always present (`@JsonInclude(ALWAYS)`), so `null` is explicit.

---

### Task 1: Move `SseEventWriter` to `com.joxette.api.sse`

**Files:**
- Move: `joxette-service/src/main/java/com/joxette/telemetry/read/SseEventWriter.java` → `joxette-service/src/main/java/com/joxette/api/sse/SseEventWriter.java`
- Move: `joxette-service/src/test/java/com/joxette/telemetry/read/SseEventWriterTest.java` → `joxette-service/src/test/java/com/joxette/api/sse/SseEventWriterTest.java`
- Modify: `joxette-service/src/main/java/com/joxette/telemetry/read/TelemetryController.java`, `SseLiveSubscriber.java`, `MultiplexedStream.java`

**Interfaces:**
- Consumes: `BackgroundTaskRegistry.submit(String, Runnable)`, `UpstreamUnavailableException.telemetry(String, Throwable)`.
- Produces: `public final class SseEventWriter` in `com.joxette.api.sse` with
  - `public static final int CAPACITY = 256`
  - `public SseEventWriter(SseEmitter emitter, BackgroundTaskRegistry registry, String taskName, Supplier<? extends RuntimeException> shutdownError)`
  - `public void offer(SseEmitter.SseEventBuilder event) throws IOException`, `public void event(String name, String data) throws IOException`, `public void comment(String text) throws IOException`, `public void close()`, `public boolean isClosed()`.

- [ ] **Step 1: Move the test and make it use the new constructor (failing).**
```bash
cd /Users/schrepfler/repos/joxette
mkdir -p joxette-service/src/test/java/com/joxette/api/sse joxette-service/src/main/java/com/joxette/api/sse
git mv joxette-service/src/test/java/com/joxette/telemetry/read/SseEventWriterTest.java joxette-service/src/test/java/com/joxette/api/sse/SseEventWriterTest.java
```
In the moved test, change the first line to `package com.joxette.api.sse;`, add the field and helper below to the class, and replace every `new SseEventWriter(emitter, registry)` (five occurrences) with `writer()`:
```java
    private SseEventWriter writer() {
        return new SseEventWriter(emitter, registry, "test-sse-writer",
                () -> new IllegalStateException("shutting down"));
    }
```
Add one test at the end of the class (before `StubEmitter`):
```java
    @Test
    void aStoppedRegistryRaisesTheInjectedShutdownError() {
        registry.stop();
        assertThatThrownBy(() -> new SseEventWriter(emitter, registry, "test-sse-writer",
                () -> new IllegalStateException("shutting down")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("shutting down");
    }
```

- [ ] **Step 2: Run it; it does not compile.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service test -Dtest=SseEventWriterTest`
Expected: compilation failure, `cannot find symbol: class SseEventWriter` in package `com.joxette.api.sse`.

- [ ] **Step 3: Move the class and generalise it.**
```bash
git mv joxette-service/src/main/java/com/joxette/telemetry/read/SseEventWriter.java joxette-service/src/main/java/com/joxette/api/sse/SseEventWriter.java
```
Replace the whole file `joxette-service/src/main/java/com/joxette/api/sse/SseEventWriter.java` with:
```java
package com.joxette.api.sse;

import com.joxette.lifecycle.BackgroundTaskRegistry;
import org.springframework.http.MediaType;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * Decouples producers (hub pollers, follow feeds) from a slow SSE client. {@link #offer} never
 * blocks: it queues into a bounded buffer that one writer virtual thread drains into
 * {@link SseEmitter#send}. A client that falls {@value #CAPACITY} events behind, or a failed
 * write, closes the writer and completes the emitter; later offers throw {@link IOException}
 * so the producer drops the subscriber.
 *
 * <p>Shared by the telemetry streams ({@code com.joxette.telemetry.read}) and the stream
 * timeline follow ({@code com.joxette.timeline}).
 */
public final class SseEventWriter {

    public static final int CAPACITY = 256;

    private final SseEmitter emitter;
    private final BlockingQueue<SseEmitter.SseEventBuilder> queue = new ArrayBlockingQueue<>(CAPACITY);
    private final AtomicBoolean closed = new AtomicBoolean();
    private final String taskName;
    private volatile Thread writer;
    private final BackgroundTaskRegistry.TaskHandle handle;

    /**
     * @param taskName      name of the writer task in {@link BackgroundTaskRegistry}
     * @param shutdownError thrown when the registry no longer accepts tasks (the node is
     *                      shutting down); callers pass a typed 503
     */
    public SseEventWriter(SseEmitter emitter, BackgroundTaskRegistry registry, String taskName,
                          Supplier<? extends RuntimeException> shutdownError) {
        this.emitter = emitter;
        this.taskName = taskName;
        try {
            this.handle = registry.submit(taskName, this::drain);
        } catch (IllegalStateException e) {
            throw shutdownError.get();
        }
    }

    /** Queues an event without blocking; throws once the writer is closed or when the buffer is full. */
    public void offer(SseEmitter.SseEventBuilder event) throws IOException {
        if (closed.get()) throw new IOException("SSE stream closed");
        if (!queue.offer(event)) {
            close();
            throw new IOException("SSE client too slow: " + CAPACITY + " events buffered");
        }
        // a concurrent close() may have cleared the queue just before our offer landed
        if (closed.get()) throw new IOException("SSE stream closed");
    }

    public void event(String name, String data) throws IOException {
        offer(SseEmitter.event().name(name).data(data, MediaType.APPLICATION_JSON));
    }

    public void comment(String text) throws IOException {
        offer(SseEmitter.event().comment(text));
    }

    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        queue.clear();
        if (Thread.currentThread() == writer) {
            completeEmitter();
        } else {
            handle.cancel();
            Thread.ofVirtual().name(taskName + "-complete").start(this::completeEmitter);
        }
    }

    public boolean isClosed() {
        return closed.get();
    }

    private void drain() {
        writer = Thread.currentThread();
        try {
            while (!closed.get()) {
                emitter.send(queue.take());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException | RuntimeException e) {
            // client gone or emitter already completed
        } finally {
            close();
        }
    }

    private void completeEmitter() {
        try {
            emitter.complete();
        } catch (IllegalStateException ignored) {
            // already completed
        }
    }
}
```

- [ ] **Step 4: Update the telemetry users.**
In `TelemetryController.java`:
- after `import com.joxette.lifecycle.BackgroundTaskRegistry;` add
  ```java
  import com.joxette.api.error.UpstreamUnavailableException;
  import com.joxette.api.sse.SseEventWriter;
  ```
- replace both occurrences of `SseEventWriter writer = new SseEventWriter(emitter, tasks);` with `SseEventWriter writer = telemetryWriter(emitter);`
- add this method directly above `private SseEmitter subscribe(LiveKey key) {`:
  ```java
      private SseEventWriter telemetryWriter(SseEmitter emitter) {
          return new SseEventWriter(emitter, tasks, "telemetry-sse-writer",
                  () -> UpstreamUnavailableException.telemetry("live streams are shutting down", null));
      }
  ```

In `SseLiveSubscriber.java`, after `import tools.jackson.databind.ObjectMapper;` add `import com.joxette.api.sse.SseEventWriter;`.
In `MultiplexedStream.java`, after `import tools.jackson.databind.ObjectMapper;` add `import com.joxette.api.sse.SseEventWriter;`.

- [ ] **Step 5: Run the writer test and the telemetry tests.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service test -Dtest='SseEventWriterTest,com.joxette.telemetry.read.*Test'`
Expected: BUILD SUCCESS; `SseEventWriterTest` runs 6 tests. `grep -rn "telemetry.read.SseEventWriter" joxette-service/src` prints nothing.

- [ ] **Step 6: Commit.**
```bash
git add joxette-service/src/main/java/com/joxette/api/sse/SseEventWriter.java \
        joxette-service/src/test/java/com/joxette/api/sse/SseEventWriterTest.java \
        joxette-service/src/main/java/com/joxette/telemetry/read/TelemetryController.java \
        joxette-service/src/main/java/com/joxette/telemetry/read/SseLiveSubscriber.java \
        joxette-service/src/main/java/com/joxette/telemetry/read/MultiplexedStream.java
git status --short   # the two old paths show as renames (R), already staged by git mv
git commit -m "Move SseEventWriter to com.joxette.api.sse for reuse by the stream timeline

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---
### Task 2: Request model, validation and the signed cursor

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/timeline/StreamLimits.java`, `StreamDimension.java`, `StreamFilter.java`, `StreamSource.java`, `StreamFind.java`, `StreamQuery.java`, `StreamCursor.java`
- Modify: `joxette-service/src/main/java/com/joxette/replay/CursorSignature.java` (make it public), `joxette-service/src/test/java/com/joxette/replay/CursorSigningKeyTestExtension.java` (make it public)
- Test: `joxette-service/src/test/java/com/joxette/timeline/StreamQueryTest.java`, `StreamCursorTest.java`

**Interfaces:**
- Consumes: `ValidationException.field(String, String)`, `InvalidCursorException(String, Throwable)`, `SchemaManager.validateEntityType(String)`, `CursorSignature.sign/verify`.
- Produces:
  - `public final class StreamLimits` with `MAX_TOPICS = 20`, `MAX_LANES = 50`, `MAX_BUCKETS = 2000`, `MAX_EVENTS_PER_PAGE = 2000`, `MAX_PINNED = 50`, `MAX_FILTERS = 20`, `PREVIEW_CHARS = 256`, `MAX_VALUE_CHARS = 1024`, `MAX_LANE_VALUE_CHARS = 512`, `MAX_ENTITY_ID_CHARS = 512`, `MAX_CONCURRENT_QUERIES = 8`, `Duration QUERY_TIMEOUT = 10 s`, `String NONE = "(none)"`, `Pattern TOPIC`, `HEADER_KEY`, `JSON_PATH`.
  - `public record StreamDimension(Kind kind, String arg)` with `enum Kind { TOPIC, PARTITION, MESSAGE_TYPE, KEY, HEADER, JSON }`, `static StreamDimension lane(String raw, String field)`, `static StreamDimension filterKey(String raw, String field)`, `String wire()`.
  - `public record StreamFilter(Mode mode, StreamDimension key, String value)` with `enum Mode { DIM, HIDE }`, `static StreamFilter parse(String raw)`.
  - `public sealed interface StreamSource` with `record Topics(List<String> topics)`, `record Entity(String type, String id)`, `static StreamSource parse(String topics, String entity)`, `List<String> label()`.
  - `public record StreamFind(Kind kind, String path, String value)` with `enum Kind { KEY, ENTITY, TEXT, JSON }`, `static StreamFind parse(String raw)` (null for null/blank).
  - `public record StreamQuery(StreamSource source, StreamDimension lanesBy, StreamDimension colourBy, List<StreamFilter> filters, List<String> pinned, Instant from, Instant to)` with `static StreamQuery of(String topics, String entity, String lanesBy, String colourBy, String[] filters, String[] pinned, Instant from, Instant to)`, `static StreamQuery forFollow(String topics, String entity, String lanesBy, String colourBy, String[] filters)`, `List<StreamFilter> hideFilters()`.
  - `public record StreamCursor(long timestampMicros, String topic, int partition, long offset)` with `String encode()`, `static StreamCursor decode(String)`.
  - `CursorSignature` becomes `public final class` with `public static String sign(String)` and `public static String verify(String)`.

- [ ] **Step 1: Write the failing validation tests.** `joxette-service/src/test/java/com/joxette/timeline/StreamQueryTest.java`:
```java
package com.joxette.timeline;

import com.joxette.api.error.ValidationException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StreamQueryTest {

    private static final Instant FROM = Instant.parse("2026-12-06T10:00:00Z");
    private static final Instant TO = Instant.parse("2026-12-06T11:00:00Z");

    private static StreamQuery topics(String topics, String lanesBy, String colourBy) {
        return StreamQuery.of(topics, null, lanesBy, colourBy, null, null, FROM, TO);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "topic             | TOPIC        | ",
            "partition         | PARTITION    | ",
            "messageType       | MESSAGE_TYPE | ",
            "header:__TypeId__ | HEADER       | __TypeId__",
            "header:x-corr.id  | HEADER       | x-corr.id",
            "json:$.order_id   | JSON         | $.order_id",
            "json:$.a.b[0].c   | JSON         | $.a.b[0].c",
    })
    void parsesEveryLaneDimension(String raw, StreamDimension.Kind kind, String arg) {
        StreamQuery q = topics("a,b", raw, raw);
        assertThat(q.lanesBy()).isEqualTo(new StreamDimension(kind, arg));
        assertThat(q.colourBy()).isEqualTo(new StreamDimension(kind, arg));
        assertThat(q.lanesBy().wire()).isEqualTo(raw);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "orders     | PARTITION",
            "orders,pay | TOPIC",
    })
    void defaultsLanesByToPartitionForOneTopicAndTopicOtherwise(String topics, StreamDimension.Kind kind) {
        assertThat(topics(topics, null, null).lanesBy().kind()).isEqualTo(kind);
        assertThat(topics(topics, "", null).colourBy()).isNull();
    }

    @Test
    void defaultsLanesByToTopicForAnEntity() {
        StreamQuery q = StreamQuery.of(null, "order:ord:42", null, null, null, null, FROM, TO);
        assertThat(q.source()).isEqualTo(new StreamSource.Entity("order", "ord:42"));
        assertThat(q.lanesBy().kind()).isEqualTo(StreamDimension.Kind.TOPIC);
    }

    @Test
    void deduplicatesAndTrimsTopicsInOrder() {
        StreamQuery q = topics(" b , a,b,,a ", null, null);
        assertThat(q.source()).isEqualTo(new StreamSource.Topics(java.util.List.of("b", "a")));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "header:a:b",            // ':' not allowed in a header key
            "header:",               // empty header key
            "header:a b",            // space
            "json:order_id",         // must start with $
            "json:$.a;DROP TABLE x", // injection attempt
            "json:$.a'||'b",         // quote
            "json:$..a",             // recursive descent not allowed
            "json:$.a[*]",           // wildcard not allowed
            "key",                   // KEY is a filter key, not a lane dimension
            "offset",                // unknown
            "TOPIC",                 // case-sensitive
    })
    void rejectsBadLaneDimensions(String raw) {
        assertThatThrownBy(() -> topics("a", raw, null))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("lanesBy");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "hide:messageType:OrderCreated     | HIDE | MESSAGE_TYPE | | OrderCreated",
            "dim:partition:3                    | DIM  | PARTITION    | | 3",
            "hide:key:k:with:colons             | HIDE | KEY          | | k:with:colons",
            "hide:topic:orders                  | HIDE | TOPIC        | | orders",
            "hide:header:__TypeId__:com.x.Order | HIDE | HEADER       | __TypeId__ | com.x.Order",
            "dim:json:$.status:a:b              | DIM  | JSON         | $.status | a:b",
            "hide:messageType:                  | HIDE | MESSAGE_TYPE | | ''",
    })
    void parsesFilters(String raw, StreamFilter.Mode mode, StreamDimension.Kind kind, String arg, String value) {
        StreamFilter f = StreamFilter.parse(raw);
        assertThat(f).isEqualTo(new StreamFilter(mode, new StreamDimension(kind, arg), value == null ? "" : value));
    }

    @ParameterizedTest
    @ValueSource(strings = {"messageType:x", "show:messageType:x", "hide:messageType", "hide:json:$.a'b:x", "hide:header:a b:x", "hide:offset:1"})
    void rejectsBadFilters(String raw) {
        assertThatThrownBy(() -> StreamFilter.parse(raw))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("filter");
    }

    @Test
    void keepsOnlyHideFiltersForTheServer() {
        StreamQuery q = StreamQuery.of("a", null, null, null,
                new String[]{"dim:partition:1", "hide:partition:2"}, null, FROM, TO);
        assertThat(q.filters()).hasSize(2);
        assertThat(q.hideFilters()).extracting(StreamFilter::value).containsExactly("2");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', nullValues = "NULL", value = {
            "NULL      | NULL         | source",
            "a         | order:1      | source",
            "a b       | NULL         | topics",
            "NULL      | Order:1      | entityType",
            "NULL      | order        | entity",
            "NULL      | order:       | entity",
            "''        | NULL         | source",
    })
    void rejectsBadSources(String topics, String entity, String field) {
        assertThatThrownBy(() -> StreamQuery.of(topics, entity, null, null, null, null, FROM, TO))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining(field);
    }

    @Test
    void enforcesTheLimits() {
        String twentyOne = String.join(",", IntStream.range(0, 21).mapToObj(i -> "t" + i).toList());
        assertThatThrownBy(() -> topics(twentyOne, null, null)).hasMessageContaining("at most 20");
        String[] pins = IntStream.range(0, 51).mapToObj(i -> "v" + i).toArray(String[]::new);
        assertThatThrownBy(() -> StreamQuery.of("a", null, null, null, null, pins, FROM, TO))
                .hasMessageContaining("pinned");
        String[] filters = IntStream.range(0, 21).mapToObj(i -> "hide:partition:" + i).toArray(String[]::new);
        assertThatThrownBy(() -> StreamQuery.of("a", null, null, null, filters, null, FROM, TO))
                .hasMessageContaining("filter");
        assertThatThrownBy(() -> StreamQuery.of("a", null, null, null, null, null, TO, FROM))
                .hasMessageContaining("from");
        assertThatThrownBy(() -> StreamQuery.of("a", null, null, null, null, null, null, TO))
                .hasMessageContaining("from");
    }

    @Test
    void followNeedsNoWindow() {
        StreamQuery q = StreamQuery.forFollow("a,b", null, "messageType", null, new String[]{"hide:partition:0"});
        assertThat(q.from()).isNull();
        assertThat(q.to()).isNull();
        assertThat(q.hideFilters()).hasSize(1);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "key:ord-1           | KEY    |          | ord-1",
            "entity:ord:1        | ENTITY |          | ord:1",
            "text:payment failed | TEXT   |          | payment failed",
            "json:$.status:PAID  | JSON   | $.status | PAID",
    })
    void parsesFind(String raw, StreamFind.Kind kind, String path, String value) {
        assertThat(StreamFind.parse(raw)).isEqualTo(new StreamFind(kind, path, value));
    }

    @ParameterizedTest
    @ValueSource(strings = {"key:", "json:status:x", "json:$.a", "grep:x"})
    void rejectsBadFind(String raw) {
        assertThatThrownBy(() -> StreamFind.parse(raw)).isInstanceOf(ValidationException.class).hasMessageContaining("find");
    }
}
```
`joxette-service/src/test/java/com/joxette/timeline/StreamCursorTest.java`:
```java
package com.joxette.timeline;

import com.joxette.api.error.InvalidCursorException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

// CursorSignature throws until a key is installed; in production CursorSigningKey does that.
@org.junit.jupiter.api.extension.ExtendWith(com.joxette.replay.CursorSigningKeyTestExtension.class)
class StreamCursorTest {

    @Test
    void roundTrips() {
        StreamCursor c = new StreamCursor(1_796_515_200_123_456L, "feed.betgenius.fixture.v1", 2, 99_000L);
        assertThat(StreamCursor.decode(c.encode())).isEqualTo(c);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "garbage", "eyJ0cyI6MX0.bad-signature"})
    void rejectsTamperedOrMalformedCursors(String raw) {
        assertThatThrownBy(() -> StreamCursor.decode(raw)).isInstanceOf(InvalidCursorException.class);
    }

    @Test
    void rejectsACursorWhosePayloadWasEdited() {
        String encoded = new StreamCursor(1L, "a", 0, 1L).encode();
        String tampered = "X" + encoded.substring(1);
        assertThatThrownBy(() -> StreamCursor.decode(tampered)).isInstanceOf(InvalidCursorException.class);
    }
}
```

- [ ] **Step 2: Run them; they do not compile.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service test -Dtest='StreamQueryTest,StreamCursorTest'`
Expected: compilation failure, `package com.joxette.timeline does not exist`.

- [ ] **Step 3: Make `CursorSignature` public.** In `joxette-service/src/main/java/com/joxette/replay/CursorSignature.java` change exactly:
  - `final class CursorSignature {` → `public final class CursorSignature {`
  - `    static String sign(String payload) {` → `    public static String sign(String payload) {`
  - `    static String verify(String signed) {` → `    public static String verify(String signed) {`

  (`install` stays package-private.)

  In `joxette-service/src/test/java/com/joxette/replay/CursorSigningKeyTestExtension.java` change `final class CursorSigningKeyTestExtension implements BeforeAllCallback {` to `public final class CursorSigningKeyTestExtension implements BeforeAllCallback {`, so tests outside `com.joxette.replay` can install the deterministic key.

- [ ] **Step 4: Write the model.** `joxette-service/src/main/java/com/joxette/timeline/StreamLimits.java`:
```java
package com.joxette.timeline;

import java.time.Duration;
import java.util.regex.Pattern;

/** The spec's limits for the stream timeline API. */
public final class StreamLimits {

    public static final int MAX_TOPICS = 20;
    public static final int MAX_LANES = 50;
    public static final int MAX_BUCKETS = 2000;
    public static final int MAX_EVENTS_PER_PAGE = 2000;
    public static final int MAX_PINNED = 50;
    public static final int MAX_FILTERS = 20;
    public static final int PREVIEW_CHARS = 256;
    public static final int MAX_VALUE_CHARS = 1024;
    public static final int MAX_LANE_VALUE_CHARS = 512;
    public static final int MAX_ENTITY_ID_CHARS = 512;
    public static final int MAX_CONCURRENT_QUERIES = 8;
    public static final Duration QUERY_TIMEOUT = Duration.ofSeconds(10);

    /** The lane (and colour) value of a NULL dimension value. Shared with the UI. */
    public static final String NONE = "(none)";

    /** Kafka's legal topic characters. */
    public static final Pattern TOPIC = Pattern.compile("[A-Za-z0-9._-]{1,249}");
    /** Header keys we accept in a dimension; no ':' so filter parsing is unambiguous. */
    public static final Pattern HEADER_KEY = Pattern.compile("[A-Za-z0-9._-]{1,128}");
    /** A JSONPath subset: $ followed by .name and [index] steps only. */
    public static final Pattern JSON_PATH = Pattern.compile("\\$(\\.[A-Za-z_][A-Za-z0-9_-]{0,63}|\\[[0-9]{1,4}\\]){1,16}");

    private StreamLimits() {}
}
```
`joxette-service/src/main/java/com/joxette/timeline/StreamDimension.java`:
```java
package com.joxette.timeline;

import com.joxette.api.error.ValidationException;

/** One lane / colour dimension, or one filter key. {@code arg} is the header key or JSON path. */
public record StreamDimension(Kind kind, String arg) {

    public enum Kind { TOPIC, PARTITION, MESSAGE_TYPE, KEY, HEADER, JSON }

    public static final StreamDimension TOPIC = new StreamDimension(Kind.TOPIC, null);
    public static final StreamDimension PARTITION = new StreamDimension(Kind.PARTITION, null);

    /** {@code lanesBy} / {@code colourBy}: topic, partition, messageType, header:&lt;k&gt;, json:&lt;path&gt;. */
    public static StreamDimension lane(String raw, String field) {
        StreamDimension d = parse(raw, field);
        if (d.kind() == Kind.KEY) {
            throw ValidationException.field(field, "'key' is a filter key, not a lane dimension");
        }
        return d;
    }

    /** A filter key: the lane dimensions plus {@code key}. */
    public static StreamDimension filterKey(String raw, String field) {
        return parse(raw, field);
    }

    private static StreamDimension parse(String raw, String field) {
        if (raw == null) throw ValidationException.field(field, "is required");
        switch (raw) {
            case "topic": return TOPIC;
            case "partition": return PARTITION;
            case "messageType": return new StreamDimension(Kind.MESSAGE_TYPE, null);
            case "key": return new StreamDimension(Kind.KEY, null);
            default: break;
        }
        if (raw.startsWith("header:")) {
            String key = raw.substring("header:".length());
            if (!StreamLimits.HEADER_KEY.matcher(key).matches()) {
                throw ValidationException.field(field, "header key must match " + StreamLimits.HEADER_KEY.pattern());
            }
            return new StreamDimension(Kind.HEADER, key);
        }
        if (raw.startsWith("json:")) {
            String path = raw.substring("json:".length());
            if (!StreamLimits.JSON_PATH.matcher(path).matches()) {
                throw ValidationException.field(field, "JSON path must look like $.a.b[0] (got '" + path + "')");
            }
            return new StreamDimension(Kind.JSON, path);
        }
        throw ValidationException.field(field,
                "must be topic, partition, messageType, header:<key> or json:<path> (got '" + raw + "')");
    }

    /** The wire form, the inverse of parsing. */
    public String wire() {
        return switch (kind) {
            case TOPIC -> "topic";
            case PARTITION -> "partition";
            case MESSAGE_TYPE -> "messageType";
            case KEY -> "key";
            case HEADER -> "header:" + arg;
            case JSON -> "json:" + arg;
        };
    }
}
```
`joxette-service/src/main/java/com/joxette/timeline/StreamFilter.java`:
```java
package com.joxette.timeline;

import com.joxette.api.error.ValidationException;

/** A filter chip, {@code <mode>:<key>:<value>}. Only {@link Mode#HIDE} is applied on the server. */
public record StreamFilter(Mode mode, StreamDimension key, String value) {

    public enum Mode { DIM, HIDE }

    public static StreamFilter parse(String raw) {
        if (raw == null) throw ValidationException.field("filter", "is required");
        int first = raw.indexOf(':');
        if (first < 0) throw ValidationException.field("filter", "must be <dim|hide>:<key>:<value> (got '" + raw + "')");
        Mode mode = switch (raw.substring(0, first)) {
            case "dim" -> Mode.DIM;
            case "hide" -> Mode.HIDE;
            default -> throw ValidationException.field("filter", "mode must be dim or hide (got '" + raw + "')");
        };
        String rest = raw.substring(first + 1);
        int keyEnd;
        if (rest.startsWith("header:") || rest.startsWith("json:")) {
            int prefix = rest.indexOf(':') + 1;
            keyEnd = rest.indexOf(':', prefix);
        } else {
            keyEnd = rest.indexOf(':');
        }
        if (keyEnd < 0) throw ValidationException.field("filter", "must be <dim|hide>:<key>:<value> (got '" + raw + "')");
        StreamDimension key = StreamDimension.filterKey(rest.substring(0, keyEnd), "filter");
        String value = rest.substring(keyEnd + 1);
        if (value.length() > StreamLimits.MAX_VALUE_CHARS) {
            throw ValidationException.field("filter", "value longer than " + StreamLimits.MAX_VALUE_CHARS + " characters");
        }
        return new StreamFilter(mode, key, value);
    }
}
```
`joxette-service/src/main/java/com/joxette/timeline/StreamSource.java`:
```java
package com.joxette.timeline;

import com.joxette.api.error.ValidationException;
import com.joxette.db.SchemaManager;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/** Exactly one of {@code topics=a,b,c} or {@code entity=<type>:<id>}. */
public sealed interface StreamSource {

    record Topics(List<String> topics) implements StreamSource {
        public Topics {
            topics = List.copyOf(topics);
        }
    }

    record Entity(String type, String id) implements StreamSource {}

    static StreamSource parse(String topics, String entity) {
        boolean hasTopics = topics != null && !topics.isBlank();
        boolean hasEntity = entity != null && !entity.isBlank();
        if (hasTopics == hasEntity) {
            throw ValidationException.field("source", "give exactly one of topics=<a,b> or entity=<type>:<id>");
        }
        if (hasEntity) {
            int colon = entity.indexOf(':');
            if (colon <= 0 || colon == entity.length() - 1) {
                throw ValidationException.field("entity", "must be <type>:<id> (got '" + entity + "')");
            }
            String type = entity.substring(0, colon);
            String id = entity.substring(colon + 1);
            SchemaManager.validateEntityType(type);
            if (id.length() > StreamLimits.MAX_ENTITY_ID_CHARS) {
                throw ValidationException.field("entity", "id longer than " + StreamLimits.MAX_ENTITY_ID_CHARS + " characters");
            }
            return new Entity(type, id);
        }
        Set<String> unique = new LinkedHashSet<>();
        for (String part : topics.split(",")) {
            String t = part.trim();
            if (t.isEmpty()) continue;
            if (!StreamLimits.TOPIC.matcher(t).matches()) {
                throw ValidationException.field("topics", "'" + t + "' is not a valid topic name");
            }
            unique.add(t);
        }
        if (unique.isEmpty()) throw ValidationException.field("topics", "give at least one topic");
        if (unique.size() > StreamLimits.MAX_TOPICS) {
            throw ValidationException.field("topics", "at most " + StreamLimits.MAX_TOPICS + " topics");
        }
        return new Topics(new ArrayList<>(unique));
    }
}
```
`joxette-service/src/main/java/com/joxette/timeline/StreamFind.java`:
```java
package com.joxette.timeline;

import com.joxette.api.error.ValidationException;

/** {@code find=key:<v> | entity:<id> | text:<v> | json:<path>:<v>}. */
public record StreamFind(Kind kind, String path, String value) {

    public enum Kind { KEY, ENTITY, TEXT, JSON }

    public static StreamFind parse(String raw) {
        if (raw == null || raw.isBlank()) return null;
        int colon = raw.indexOf(':');
        if (colon < 0) throw ValidationException.field("find", "must be key:, entity:, text: or json:<path>: (got '" + raw + "')");
        String kind = raw.substring(0, colon);
        String rest = raw.substring(colon + 1);
        StreamFind find = switch (kind) {
            case "key" -> new StreamFind(Kind.KEY, null, rest);
            case "entity" -> new StreamFind(Kind.ENTITY, null, rest);
            case "text" -> new StreamFind(Kind.TEXT, null, rest);
            case "json" -> {
                int end = rest.indexOf(':');
                if (end < 0) throw ValidationException.field("find", "must be json:<path>:<value>");
                String path = rest.substring(0, end);
                if (!StreamLimits.JSON_PATH.matcher(path).matches()) {
                    throw ValidationException.field("find", "JSON path must look like $.a.b[0] (got '" + path + "')");
                }
                yield new StreamFind(Kind.JSON, path, rest.substring(end + 1));
            }
            default -> throw ValidationException.field("find", "kind must be key, entity, text or json (got '" + kind + "')");
        };
        if (find.value().isEmpty()) throw ValidationException.field("find", "value is empty");
        if (find.value().length() > StreamLimits.MAX_VALUE_CHARS) {
            throw ValidationException.field("find", "value longer than " + StreamLimits.MAX_VALUE_CHARS + " characters");
        }
        return find;
    }
}
```
`joxette-service/src/main/java/com/joxette/timeline/StreamQuery.java`:
```java
package com.joxette.timeline;

import com.joxette.api.error.ValidationException;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;

/** A validated stream timeline request. {@code from}/{@code to} are null for follow. */
public record StreamQuery(StreamSource source, StreamDimension lanesBy, StreamDimension colourBy,
                          List<StreamFilter> filters, List<String> pinned, Instant from, Instant to) {

    public StreamQuery {
        filters = List.copyOf(filters);
        pinned = List.copyOf(pinned);
    }

    public static StreamQuery of(String topics, String entity, String lanesBy, String colourBy,
                                 String[] filters, String[] pinned, Instant from, Instant to) {
        if (from == null || to == null) throw ValidationException.field("from", "from and to are required");
        if (!from.isBefore(to)) throw ValidationException.field("from", "must be before to");
        StreamQuery q = build(topics, entity, lanesBy, colourBy, filters, pinned);
        return new StreamQuery(q.source, q.lanesBy, q.colourBy, q.filters, q.pinned, from, to);
    }

    public static StreamQuery forFollow(String topics, String entity, String lanesBy, String colourBy, String[] filters) {
        return build(topics, entity, lanesBy, colourBy, filters, null);
    }

    private static StreamQuery build(String topics, String entity, String lanesBy, String colourBy,
                                     String[] filters, String[] pinned) {
        StreamSource source = StreamSource.parse(topics, entity);
        StreamDimension lanes = lanesBy == null || lanesBy.isBlank()
                ? (source instanceof StreamSource.Topics t && t.topics().size() == 1 ? StreamDimension.PARTITION : StreamDimension.TOPIC)
                : StreamDimension.lane(lanesBy, "lanesBy");
        StreamDimension colour = colourBy == null || colourBy.isBlank() ? null : StreamDimension.lane(colourBy, "colourBy");
        List<StreamFilter> parsed = new ArrayList<>();
        if (filters != null) {
            if (filters.length > StreamLimits.MAX_FILTERS) {
                throw ValidationException.field("filter", "at most " + StreamLimits.MAX_FILTERS + " filters");
            }
            for (String f : filters) parsed.add(StreamFilter.parse(f));
        }
        LinkedHashSet<String> pins = new LinkedHashSet<>();
        if (pinned != null) {
            for (String p : pinned) {
                if (p.length() > StreamLimits.MAX_LANE_VALUE_CHARS) {
                    throw ValidationException.field("pinned", "value longer than " + StreamLimits.MAX_LANE_VALUE_CHARS + " characters");
                }
                pins.add(p);
            }
            if (pins.size() > StreamLimits.MAX_PINNED) {
                throw ValidationException.field("pinned", "at most " + StreamLimits.MAX_PINNED + " pinned lanes");
            }
        }
        return new StreamQuery(source, lanes, colour, parsed, new ArrayList<>(pins), null, null);
    }

    /** The filters the server applies. */
    public List<StreamFilter> hideFilters() {
        return filters.stream().filter(f -> f.mode() == StreamFilter.Mode.HIDE).toList();
    }
}
```
`joxette-service/src/main/java/com/joxette/timeline/StreamCursor.java`:
```java
package com.joxette.timeline;

import com.joxette.api.error.InvalidCursorException;
import com.joxette.replay.CursorSignature;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

/** Keyset position after the last returned event: (kafka_timestamp µs, topic, partition, offset). */
public record StreamCursor(long timestampMicros, String topic, int partition, long offset) {

    public String encode() {
        String raw = timestampMicros + "|" + partition + "|" + offset + "|" + topic;
        String payload = Base64.getUrlEncoder().withoutPadding().encodeToString(raw.getBytes(StandardCharsets.UTF_8));
        return CursorSignature.sign(payload);
    }

    public static StreamCursor decode(String encoded) {
        try {
            String payload = CursorSignature.verify(encoded);
            String raw = new String(Base64.getUrlDecoder().decode(payload), StandardCharsets.UTF_8);
            String[] parts = raw.split("\\|", 4);
            if (parts.length != 4 || parts[3].isEmpty()) throw new IllegalArgumentException("expected 4 parts");
            return new StreamCursor(Long.parseLong(parts[0]), parts[3], Integer.parseInt(parts[1]), Long.parseLong(parts[2]));
        } catch (InvalidCursorException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new InvalidCursorException("Invalid stream cursor: " + encoded, e);
        }
    }
}
```

- [ ] **Step 5: Run the tests.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service test -Dtest='StreamQueryTest,StreamCursorTest,TopicCursorTest,EntityCursorTest'`
Expected: BUILD SUCCESS. `TopicCursorTest` and `EntityCursorTest` still pass after `CursorSignature` became public.

- [ ] **Step 6: Commit.**
```bash
git add joxette-service/src/main/java/com/joxette/replay/CursorSignature.java \
        joxette-service/src/test/java/com/joxette/replay/CursorSigningKeyTestExtension.java \
        joxette-service/src/main/java/com/joxette/timeline/StreamLimits.java \
        joxette-service/src/main/java/com/joxette/timeline/StreamDimension.java \
        joxette-service/src/main/java/com/joxette/timeline/StreamFilter.java \
        joxette-service/src/main/java/com/joxette/timeline/StreamSource.java \
        joxette-service/src/main/java/com/joxette/timeline/StreamFind.java \
        joxette-service/src/main/java/com/joxette/timeline/StreamQuery.java \
        joxette-service/src/main/java/com/joxette/timeline/StreamCursor.java \
        joxette-service/src/test/java/com/joxette/timeline/StreamQueryTest.java \
        joxette-service/src/test/java/com/joxette/timeline/StreamCursorTest.java
git commit -m "Stream timeline: request model, validation and signed cursor

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---
### Task 3: SQL builder (lane / colour expressions, density, events, find) and the Java mirror of its semantics

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/timeline/SqlQuery.java`, `ResolvedSource.java`, `StreamSql.java`, `EventValues.java`
- Test: `joxette-service/src/test/java/com/joxette/timeline/StreamSqlTest.java`, `EventValuesTest.java`

**Interfaces:**
- Consumes: `StreamQuery`, `StreamDimension`, `StreamFilter`, `StreamFind`, `StreamCursor`, `StreamLimits` (Task 2); `SchemaManager.normalize(String)`; `MessageRouter.computeBucket(String, String, int)`; `CassetteRecord.Header`; test support `DuckDBTestSupport.newConnection()` (in-memory DuckDB with `lake` attached, the `headers_get` macro and the config tables).
- Produces:
  - `public record SqlQuery(String sql, List<Object> params)` with `void bind(PreparedStatement ps) throws SQLException`.
  - `public record ResolvedSource(StreamSource source, List<TopicTable> topics, EntityTable entity, Map<String, Boolean> paused)` with nested `record TopicTable(String topic, String table)`, `record EntityTable(String type, String id, String table, int bucket, List<String> routedTopics)`, factories `static ResolvedSource ofTopics(List<String> topics, Map<String, Boolean> paused)` and `static ResolvedSource ofEntity(String type, String id, int buckets, List<String> routedTopics, Map<String, Boolean> paused)`, plus `boolean isEntity()` and `List<String> laneTopics()`.
  - `public final class StreamSql` with `SqlQuery topicConfigs(List<String> topics)`, `SqlQuery entityTypeBuckets(String type)`, `SqlQuery entitySourceTopics(String type)`, `SqlQuery entityTypesForTopics(List<String> topics)`, `SqlQuery probe()`, `SqlQuery density(ResolvedSource src, StreamQuery q, long stepSeconds, Instant alignedFrom, Instant alignedTo)`, `SqlQuery events(ResolvedSource src, StreamQuery q, StreamCursor after, int limit, StreamFind find, List<String> findEntityTypes)`.
  - Density result columns: `lane VARCHAR` (NULL = folded into `other`), `colour VARCHAR`, `t BIGINT` (epoch ms), `n BIGINT`, `other_values BIGINT`.
  - Events result columns: `topic, kafka_partition, kafka_offset, ts_us, ra_us, key_text, message_type, lane, colour, entity_id, preview, kafka_value, headers`.
  - `public final class EventValues` with `record Fields(String topic, int partition, String messageType, String key, byte[] value, List<CassetteRecord.Header> headers)`, `static String value(StreamDimension d, Fields f)`, `static boolean passes(List<StreamFilter> hide, Fields f)`, `static String jsonExtractString(byte[] value, String path)`, `static String preview(byte[] value)`, `static String keyText(byte[] key)`.

SQL shape (verified with the DuckDB 2.0.1 CLI against a copy of the real catalog and an in-memory replica; parameters shown as `?`):
```sql
WITH src AS (
  SELECT CAST(? AS VARCHAR) AS topic, kafka_partition, kafka_offset, kafka_timestamp, recorded_at,
         kafka_key, kafka_value, headers, message_type, CAST(NULL AS VARCHAR) AS entity_id
  FROM lake.main.general_orders_events
  WHERE TRUE AND kafka_timestamp >= make_timestamptz(CAST(? AS BIGINT)) AND kafka_timestamp < make_timestamptz(CAST(? AS BIGINT))
  UNION ALL
  SELECT CAST(? AS VARCHAR) AS topic, … FROM lake.main.general_payments_events WHERE …
), keyed AS (
  SELECT COALESCE(CAST(<lane expr> AS VARCHAR), '(none)') AS lane,
         COALESCE(CAST(<colour expr> AS VARCHAR), '(none)') AS colour,
         epoch_ms(time_bucket(to_seconds(CAST(? AS BIGINT)), kafka_timestamp, TIMESTAMPTZ '1970-01-01 00:00:00+00')) AS t
  FROM src WHERE TRUE AND COALESCE(CAST(<filter key expr> AS VARCHAR), '(none)') <> CAST(? AS VARCHAR)
), counted AS (
  SELECT lane, colour, t, count(*) AS n FROM keyed GROUP BY lane, colour, t
), totals AS (
  SELECT lane, sum(n) AS total, (lane IN (CAST(? AS VARCHAR), …)) AS is_pinned FROM counted GROUP BY lane
), ranked AS (
  SELECT lane, total, is_pinned, row_number() OVER (PARTITION BY is_pinned ORDER BY total DESC, lane) AS rnk FROM totals
), kept AS (
  -- 50 minus the number of pinned values: a pin keeps its slot even when it has no events
  SELECT lane, total, is_pinned OR rnk <= CAST(? AS INTEGER) AS keep FROM ranked
)
SELECT CASE WHEN k.keep THEN c.lane END AS lane, c.colour, c.t, CAST(sum(c.n) AS BIGINT) AS n,
       (SELECT count(*) FROM kept WHERE NOT keep) AS other_values
FROM counted c JOIN kept k ON c.lane = k.lane
GROUP BY 1, 2, 3 ORDER BY 1 NULLS LAST, 3, 2
```
Lane / colour / filter-key expressions over `src`:

| Dimension | Expression |
|---|---|
| `topic` | `topic` (the constant per table, or the entity row's `topic`) |
| `partition` | `kafka_partition` |
| `messageType` | `message_type` |
| `key` (filter only) | `COALESCE(TRY(decode(kafka_key)), base64(kafka_key))` |
| `header:<k>` | `headers_get(headers, CAST(? AS VARCHAR))` |
| `json:<path>` | `TRY(json_extract_string(TRY(decode(kafka_value)), CAST(? AS VARCHAR)))` |

The spec wrote `json_extract_string(kafka_value_str, path)`; that column no longer exists (see Global Constraints), so the value is decoded from `kafka_value`.

- [ ] **Step 1: Write the failing SQL tests.** `joxette-service/src/test/java/com/joxette/timeline/StreamSqlTest.java`:
```java
package com.joxette.timeline;

import com.joxette.support.DuckDBTestSupport;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class StreamSqlTest {

    static final Instant T0 = Instant.parse("2026-12-06T10:00:00Z");
    static final Instant T1 = Instant.parse("2026-12-06T11:00:00Z");

    Connection conn;
    final StreamSql sql = new StreamSql();

    @BeforeEach
    void setUp() throws Exception {
        conn = DuckDBTestSupport.newConnection();
        DuckDBTestSupport.createGeneralCassetteTable(conn, "orders.events");
        DuckDBTestSupport.createGeneralCassetteTable(conn, "payments.events");
        DuckDBTestSupport.createEntityTable(conn, "order");
    }

    @AfterEach
    void tearDown() throws Exception {
        conn.close();
    }

    /** One general row; {@code secondsAfterT0} places it, value is JSON text or raw bytes. */
    void general(String topic, int partition, long offset, int secondsAfterT0, String key, String json,
                 String messageType, String headerKey, String headerValue) throws SQLException {
        String table = "lake.main.general_" + com.joxette.db.SchemaManager.normalize(topic);
        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO " + table
                + " (recorded_at, kafka_offset, kafka_partition, kafka_timestamp, kafka_key, kafka_value, metadata, headers, message_type)"
                + " VALUES (?, ?, ?, ?, ?, ?, NULL, CASE WHEN ? IS NULL THEN [] ELSE [{'key': ?, 'value': ?}] END, ?)")) {
            Instant ts = T0.plusSeconds(secondsAfterT0);
            ps.setTimestamp(1, Timestamp.from(ts.plusMillis(5)));
            ps.setLong(2, offset);
            ps.setInt(3, partition);
            ps.setTimestamp(4, Timestamp.from(ts));
            ps.setBytes(5, key == null ? null : key.getBytes(StandardCharsets.UTF_8));
            ps.setBytes(6, json == null ? null : json.getBytes(StandardCharsets.UTF_8));
            ps.setString(7, headerKey);
            ps.setString(8, headerKey);
            ps.setString(9, headerValue);
            ps.setString(10, messageType);
            ps.executeUpdate();
        }
    }

    void entity(String id, String topic, int partition, long offset, int secondsAfterT0, String messageType) throws SQLException {
        DuckDBTestSupport.insertEntityRow(conn, "order", id, com.joxette.replay.MessageRouter.computeBucket("order", id, 256),
                messageType, topic, partition, offset, T0.plusSeconds(secondsAfterT0), T0.plusSeconds(secondsAfterT0),
                "k-" + id, ("{\"order_id\":\"" + id + "\"}").getBytes(StandardCharsets.UTF_8));
    }

    List<Map<String, Object>> run(SqlQuery q) throws SQLException {
        List<Map<String, Object>> rows = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(q.sql())) {
            q.bind(ps);
            try (ResultSet rs = ps.executeQuery()) {
                int n = rs.getMetaData().getColumnCount();
                while (rs.next()) {
                    Map<String, Object> row = new LinkedHashMap<>();
                    for (int i = 1; i <= n; i++) row.put(rs.getMetaData().getColumnLabel(i), rs.getObject(i));
                    rows.add(row);
                }
            }
        }
        return rows;
    }

    static StreamQuery query(String topics, String lanesBy, String colourBy, String[] filters, String[] pinned) {
        return StreamQuery.of(topics, null, lanesBy, colourBy, filters, pinned, T0, T1);
    }

    static ResolvedSource both() {
        return ResolvedSource.ofTopics(List.of("orders.events", "payments.events"), Map.of());
    }

    @Test
    void densityCountsPerLaneColourAndEpochAlignedBucket() throws Exception {
        general("orders.events", 0, 1, 5, "k1", "{\"s\":\"A\"}", "OrderCreated", null, null);
        general("orders.events", 1, 2, 30, "k2", "{\"s\":\"A\"}", "OrderCreated", null, null);
        general("orders.events", 1, 3, 70, "k3", "{\"s\":\"B\"}", "OrderPaid", null, null);
        general("payments.events", 0, 1, 10, "k1", "{\"s\":\"A\"}", null, null, null);

        var rows = run(sql.density(both(), query("orders.events,payments.events", "topic", "partition", null, null), 60, T0, T1));

        long minute0 = T0.toEpochMilli(), minute1 = T0.plusSeconds(60).toEpochMilli();
        assertThat(rows).extracting(r -> r.get("lane") + "|" + r.get("colour") + "|" + r.get("t") + "|" + r.get("n"))
                .containsExactlyInAnyOrder(
                        "orders.events|0|" + minute0 + "|1",
                        "orders.events|1|" + minute0 + "|1",
                        "orders.events|1|" + minute1 + "|1",
                        "payments.events|0|" + minute0 + "|1");
        assertThat(rows).allSatisfy(r -> assertThat(((Number) r.get("other_values")).longValue()).isZero());
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "topic             | orders.events,payments.events",
            "partition         | 0,1",
            "messageType       | (none),OrderCreated",
            "header:__TypeId__ | (none),com.x.Order",
            "json:$.s          | A,B",
            "json:$.n.v[1]     | (none),2",
    })
    void everyLaneDimension(String lanesBy, String expected) throws Exception {
        general("orders.events", 0, 1, 1, "k1", "{\"s\":\"A\",\"n\":{\"v\":[1,2]}}", "OrderCreated", "__TypeId__", "com.x.Order");
        general("payments.events", 1, 1, 2, "k2", "{\"s\":\"B\"}", null, null, null);
        general("payments.events", 1, 2, 3, "k3", "not json at all", null, null, null);

        var rows = run(sql.density(both(), query("orders.events,payments.events", lanesBy, null, null, null), 3600, T0, T1));

        List<String> lanes = rows.stream().map(r -> (String) r.get("lane")).distinct().sorted().toList();
        List<String> want = new ArrayList<>(List.of(expected.split(",")));
        if (lanesBy.equals("json:$.s")) want.add("(none)");   // the non-JSON row
        assertThat(lanes).containsExactlyInAnyOrderElementsOf(want);
    }

    @Test
    void foldsEverythingAfterTheTop50IntoOtherAndAlwaysKeepsPinnedLanes() throws Exception {
        long offset = 0;
        for (int type = 0; type < 60; type++) {
            for (int copy = 0; copy <= 60 - type; copy++) {   // type 0 is the busiest, type 59 the quietest
                general("orders.events", 0, offset++, (int) (offset % 3000), null, "{}", "t" + type, null, null);
            }
        }
        var rows = run(sql.density(both(), query("orders.events,payments.events", "messageType", null, null, new String[]{"t59"}), 3600, T0, T1));

        List<String> kept = rows.stream().map(r -> (String) r.get("lane")).filter(java.util.Objects::nonNull).distinct().toList();
        assertThat(kept).hasSize(50).contains("t59", "t0").doesNotContain("t49");
        assertThat(rows).allSatisfy(r -> assertThat(((Number) r.get("other_values")).longValue()).isEqualTo(10));
        long folded = rows.stream().filter(r -> r.get("lane") == null).mapToLong(r -> ((Number) r.get("n")).longValue()).sum();
        long expectedFolded = 0;
        for (int type = 49; type <= 58; type++) expectedFolded += 61 - type;
        assertThat(folded).isEqualTo(expectedFolded);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '"', value = {
            "hide:messageType:OrderCreated    | 2",
            "hide:partition:1                 | 2",
            "hide:key:k1                      | 2",
            "hide:topic:payments.events       | 2",
            "hide:header:__TypeId__:com.x.Ord | 2",
            "hide:json:$.s:A                  | 1",
            "dim:messageType:OrderCreated     | 3",
            "hide:messageType:x' OR '1'='1    | 3",
    })
    void appliesHideFiltersAndBindsTheirValues(String filter, long expected) throws Exception {
        general("orders.events", 0, 1, 1, "k1", "{\"s\":\"A\"}", "OrderCreated", "__TypeId__", "com.x.Ord");
        general("orders.events", 1, 2, 2, "k2", "{\"s\":\"A\"}", null, null, null);
        general("payments.events", 0, 1, 3, "k3", "{\"s\":\"B\"}", null, null, null);

        var rows = run(sql.density(both(), query("orders.events,payments.events", "topic", null, new String[]{filter}, null), 3600, T0, T1));

        assertThat(rows.stream().mapToLong(r -> ((Number) r.get("n")).longValue()).sum()).isEqualTo(expected);
    }

    @Test
    void eventsArePagedInTimeOrderWithoutDuplicates() throws Exception {
        general("orders.events", 0, 1, 10, "k1", "{\"s\":\"A\"}", null, null, null);
        general("orders.events", 0, 1, 10, "k1", "{\"s\":\"A\"}", null, null, null);   // at-least-once duplicate
        general("payments.events", 0, 7, 10, "k2", "{\"s\":\"B\"}", null, null, null);   // same instant, other topic
        general("orders.events", 1, 2, 20, "k3", "x".repeat(400), null, null, null);
        StreamQuery q = query("orders.events,payments.events", "topic", "partition", null, null);

        var first = run(sql.events(both(), q, null, 2, null, List.of()));
        assertThat(first).extracting(r -> r.get("topic") + ":" + r.get("kafka_offset"))
                .containsExactly("orders.events:1", "payments.events:7");
        var last = first.get(1);
        StreamCursor after = new StreamCursor(((Number) last.get("ts_us")).longValue(), (String) last.get("topic"),
                ((Number) last.get("kafka_partition")).intValue(), ((Number) last.get("kafka_offset")).longValue());

        var second = run(sql.events(both(), q, after, 2, null, List.of()));
        assertThat(second).extracting(r -> r.get("topic") + ":" + r.get("kafka_offset")).containsExactly("orders.events:2");
        assertThat((String) second.get(0).get("preview")).hasSize(256);
        assertThat(second.get(0).get("lane")).isEqualTo("orders.events");
        assertThat(second.get(0).get("colour")).isEqualTo("1");
        assertThat(second.get(0).get("key_text")).isEqualTo("k3");
    }

    @Test
    void readsTheEntityTableFilteredByIdAndBucket() throws Exception {
        entity("o-1", "orders.events", 0, 1, 1, "OrderCreated");
        entity("o-1", "payments.events", 0, 9, 2, "PaymentTaken");
        entity("o-2", "orders.events", 0, 2, 3, "OrderCreated");
        ResolvedSource src = ResolvedSource.ofEntity("order", "o-1", 256, List.of("orders.events", "payments.events"), Map.of());
        StreamQuery q = StreamQuery.of(null, "order:o-1", null, "messageType", null, null, T0, T1);

        var events = run(sql.events(src, q, null, 10, null, List.of()));

        assertThat(events).extracting(r -> r.get("lane") + "|" + r.get("colour") + "|" + r.get("entity_id"))
                .containsExactly("orders.events|OrderCreated|o-1", "payments.events|PaymentTaken|o-1");
        var density = run(sql.density(src, q, 3600, T0, T1));
        assertThat(density).hasSize(2);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "key:k2               | orders.events:2",
            "text:needle          | orders.events:2",
            "json:$.s:B           | payments.events:5",
            "entity:o-9           | payments.events:5",
    })
    void findsByKeyTextJsonAndEntity(String find, String expected) throws Exception {
        general("orders.events", 0, 1, 1, "k1", "{\"s\":\"A\"}", null, null, null);
        general("orders.events", 0, 2, 2, "k2", "{\"s\":\"A\",\"t\":\"a needle here\"}", null, null, null);
        general("payments.events", 0, 5, 3, "k3", "{\"s\":\"B\"}", null, null, null);
        entity("o-9", "payments.events", 0, 5, 3, "PaymentTaken");

        var rows = run(sql.events(both(), query("orders.events,payments.events", "topic", null, null, null),
                null, 50, StreamFind.parse(find), List.of("order")));

        assertThat(rows).extracting(r -> r.get("topic") + ":" + r.get("kafka_offset")).containsExactly(expected);
    }

    @Test
    void configQueriesReadThePlainTables() throws Exception {
        try (var st = conn.createStatement()) {
            st.execute("INSERT INTO topic_configs (topic, mode, paused) VALUES ('orders.events', 'both', false), ('audit', 'general', true)");
            st.execute("INSERT INTO entity_type_configs (entity_type, bucket_count) VALUES ('order', 64)");
            st.execute("INSERT INTO entity_source_mappings (entity_type, topic) VALUES ('order', 'orders.events')");
        }
        assertThat(run(sql.topicConfigs(List.of("orders.events", "audit", "missing"))))
                .extracting(r -> r.get("topic") + "|" + r.get("mode") + "|" + r.get("paused"))
                .containsExactlyInAnyOrder("orders.events|both|false", "audit|general|true");
        assertThat(run(sql.entityTypeBuckets("order"))).extracting(r -> r.get("bucket_count")).containsExactly(64);
        assertThat(run(sql.entitySourceTopics("order"))).extracting(r -> r.get("topic")).containsExactly("orders.events");
        assertThat(run(sql.entityTypesForTopics(List.of("orders.events")))).extracting(r -> r.get("entity_type")).containsExactly("order");
        assertThat(run(sql.probe())).hasSize(1);
    }
}
```
`joxette-service/src/test/java/com/joxette/timeline/EventValuesTest.java`:
```java
package com.joxette.timeline;

import com.joxette.replay.CassetteRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/** EventValues must agree with the SQL expressions, because follow events use it and history uses SQL. */
class EventValuesTest {

    static Connection duck;

    @BeforeAll
    static void open() throws Exception {
        duck = DriverManager.getConnection("jdbc:duckdb:");
    }

    @AfterAll
    static void close() throws Exception {
        duck.close();
    }

    static String duckJson(byte[] value, String path) throws Exception {
        try (PreparedStatement ps = duck.prepareStatement(
                "SELECT TRY(json_extract_string(TRY(decode(CAST(? AS BLOB))), CAST(? AS VARCHAR)))")) {
            ps.setBytes(1, value);
            ps.setString(2, path);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getString(1);
            }
        }
    }

    static String duckPreview(byte[] value) throws Exception {
        try (PreparedStatement ps = duck.prepareStatement(
                "SELECT left(COALESCE(TRY(decode(CAST(? AS BLOB))), base64(CAST(? AS BLOB))), 256)")) {
            ps.setBytes(1, value);
            ps.setBytes(2, value);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getString(1);
            }
        }
    }

    static Stream<Arguments> jsonCases() {
        String doc = "{\"a\":null,\"n\":1.50,\"i\":7,\"b\":true,\"o\":{\"x\": 1, \"y\":[1, 2]},\"s\":\"hi\",\"arr\":[{\"k\":\"v\"}]}";
        return Stream.of(
                Arguments.of(doc, "$.a"), Arguments.of(doc, "$.n"), Arguments.of(doc, "$.i"), Arguments.of(doc, "$.b"),
                Arguments.of(doc, "$.o"), Arguments.of(doc, "$.s"), Arguments.of(doc, "$.arr[0].k"),
                Arguments.of(doc, "$.missing"), Arguments.of(doc, "$.o.y[1]"), Arguments.of(doc, "$.s[0]"),
                Arguments.of("not json", "$.a"), Arguments.of("[1,2,3]", "$[2]"), Arguments.of("", "$.a"));
    }

    @ParameterizedTest
    @MethodSource("jsonCases")
    void jsonExtractStringMatchesDuckDb(String json, String path) throws Exception {
        byte[] value = json.getBytes(StandardCharsets.UTF_8);
        assertThat(EventValues.jsonExtractString(value, path)).isEqualTo(duckJson(value, path));
    }

    @Test
    void nonUtf8ValuesExtractNothing() throws Exception {
        byte[] value = {(byte) 0xff, (byte) 0xfe, '{', '}'};
        assertThat(EventValues.jsonExtractString(value, "$.a")).isNull();
        assertThat(duckJson(value, "$.a")).isNull();
    }

    static Stream<Arguments> previewCases() {
        return Stream.of(
                Arguments.of((Object) "short".getBytes(StandardCharsets.UTF_8)),
                Arguments.of((Object) "é".repeat(300).getBytes(StandardCharsets.UTF_8)),
                Arguments.of((Object) new byte[]{(byte) 0xff, 0x00, 0x10}));
    }

    @ParameterizedTest
    @MethodSource("previewCases")
    void previewMatchesDuckDb(byte[] value) throws Exception {
        assertThat(EventValues.preview(value)).isEqualTo(duckPreview(value));
    }

    @Test
    void dimensionsAndFiltersMatchTheSqlSemantics() {
        var f = new EventValues.Fields("orders", 3, null, "k1",
                "{\"s\":\"A\"}".getBytes(StandardCharsets.UTF_8),
                List.of(new CassetteRecord.Header("h", "1"), new CassetteRecord.Header("h", "2")));
        assertThat(EventValues.value(StreamDimension.TOPIC, f)).isEqualTo("orders");
        assertThat(EventValues.value(StreamDimension.PARTITION, f)).isEqualTo("3");
        assertThat(EventValues.value(new StreamDimension(StreamDimension.Kind.MESSAGE_TYPE, null), f)).isEqualTo(StreamLimits.NONE);
        assertThat(EventValues.value(new StreamDimension(StreamDimension.Kind.HEADER, "h"), f)).isEqualTo("1");
        assertThat(EventValues.value(new StreamDimension(StreamDimension.Kind.HEADER, "nope"), f)).isEqualTo(StreamLimits.NONE);
        assertThat(EventValues.value(new StreamDimension(StreamDimension.Kind.JSON, "$.s"), f)).isEqualTo("A");
        assertThat(EventValues.value(new StreamDimension(StreamDimension.Kind.KEY, null), f)).isEqualTo("k1");
        assertThat(EventValues.passes(List.of(StreamFilter.parse("hide:partition:3")), f)).isFalse();
        assertThat(EventValues.passes(List.of(StreamFilter.parse("hide:partition:4")), f)).isTrue();
        assertThat(EventValues.passes(List.of(StreamFilter.parse("hide:messageType:(none)")), f)).isFalse();
    }

    @Test
    void keyTextIsUtf8OrBase64() {
        assertThat(EventValues.keyText("k".getBytes(StandardCharsets.UTF_8))).isEqualTo("k");
        assertThat(EventValues.keyText(new byte[]{(byte) 0xff})).isEqualTo("/w==");
        assertThat(EventValues.keyText(null)).isNull();
    }
}
```

- [ ] **Step 2: Run them; they do not compile.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service test -Dtest='StreamSqlTest,EventValuesTest'`
Expected: compilation failure, `cannot find symbol: class StreamSql` / `EventValues` / `SqlQuery` / `ResolvedSource`.

- [ ] **Step 3: Write `SqlQuery` and `ResolvedSource`.** `joxette-service/src/main/java/com/joxette/timeline/SqlQuery.java`:
```java
package com.joxette.timeline;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/** A statement and its positional parameters. User input only ever travels in {@code params}. */
public record SqlQuery(String sql, List<Object> params) {

    public SqlQuery {
        params = Collections.unmodifiableList(new ArrayList<>(params));
    }

    public void bind(PreparedStatement ps) throws SQLException {
        for (int i = 0; i < params.size(); i++) {
            ps.setObject(i + 1, params.get(i));
        }
    }
}
```
`joxette-service/src/main/java/com/joxette/timeline/ResolvedSource.java`:
```java
package com.joxette.timeline;

import com.joxette.db.SchemaManager;
import com.joxette.replay.MessageRouter;

import java.util.List;
import java.util.Map;

/**
 * A source checked against the config tables: the tables to read, the entity bucket, the
 * topics whose lanes it shows, and which of those topics are paused.
 */
public record ResolvedSource(StreamSource source, List<TopicTable> topics, EntityTable entity, Map<String, Boolean> paused) {

    public record TopicTable(String topic, String table) {}

    public record EntityTable(String type, String id, String table, int bucket, List<String> routedTopics) {
        public EntityTable {
            routedTopics = List.copyOf(routedTopics);
        }
    }

    public ResolvedSource {
        topics = List.copyOf(topics);
        paused = Map.copyOf(paused);
    }

    public static ResolvedSource ofTopics(List<String> topics, Map<String, Boolean> paused) {
        List<TopicTable> tables = topics.stream()
                .map(t -> new TopicTable(t, "lake.main.general_" + SchemaManager.normalize(t)))
                .toList();
        return new ResolvedSource(new StreamSource.Topics(topics), tables, null, paused);
    }

    public static ResolvedSource ofEntity(String type, String id, int buckets, List<String> routedTopics,
                                          Map<String, Boolean> paused) {
        SchemaManager.validateEntityType(type);
        EntityTable table = new EntityTable(type, id, "lake.main.entity_" + type,
                MessageRouter.computeBucket(type, id, buckets), routedTopics);
        return new ResolvedSource(new StreamSource.Entity(type, id), List.of(), table, paused);
    }

    public boolean isEntity() {
        return entity != null;
    }

    /** The topics whose recorder state the view reports (lane-status). */
    public List<String> laneTopics() {
        return isEntity() ? entity.routedTopics() : topics.stream().map(TopicTable::topic).toList();
    }
}
```

- [ ] **Step 4: Write `StreamSql`.** `joxette-service/src/main/java/com/joxette/timeline/StreamSql.java`:
```java
package com.joxette.timeline;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

/**
 * Builds every stream timeline statement. Identifiers in the SQL text come only from
 * validated topic names (via {@link com.joxette.db.SchemaManager#normalize}) and validated
 * entity types; every value, header key and JSON path is a bound parameter.
 */
public final class StreamSql {

    static final String EPOCH = "TIMESTAMPTZ '1970-01-01 00:00:00+00'";
    static final String KEY_TEXT = "COALESCE(TRY(decode(kafka_key)), base64(kafka_key))";
    static final String VALUE_TEXT = "TRY(decode(kafka_value))";
    private static final Pattern ENTITY_TYPE = Pattern.compile("[a-z][a-z0-9_]*");

    // ------------------------------------------------------------------ config tables

    public SqlQuery topicConfigs(List<String> topics) {
        return new SqlQuery("SELECT topic, mode, paused FROM topic_configs WHERE topic IN (" + placeholders(topics.size()) + ")",
                new ArrayList<>(topics));
    }

    public SqlQuery entityTypeBuckets(String type) {
        return new SqlQuery("SELECT bucket_count FROM entity_type_configs WHERE entity_type = ?", List.of(type));
    }

    public SqlQuery entitySourceTopics(String type) {
        return new SqlQuery("SELECT DISTINCT topic FROM entity_source_mappings WHERE entity_type = ? ORDER BY topic", List.of(type));
    }

    public SqlQuery entityTypesForTopics(List<String> topics) {
        return new SqlQuery("SELECT DISTINCT entity_type FROM entity_source_mappings WHERE topic IN ("
                + placeholders(topics.size()) + ") ORDER BY entity_type", new ArrayList<>(topics));
    }

    /** A cheap read of the config tables: the follow stream's catalog health probe. */
    public SqlQuery probe() {
        return new SqlQuery("SELECT count(*) AS n FROM topic_configs", List.of());
    }

    // ------------------------------------------------------------------ density

    public SqlQuery density(ResolvedSource src, StreamQuery q, long stepSeconds, Instant alignedFrom, Instant alignedTo) {
        Sql s = new Sql();
        s.text("WITH src AS (");
        source(s, src, alignedFrom, alignedTo);
        s.text("), keyed AS (SELECT ");
        value(s, q.lanesBy());
        s.text(" AS lane, ");
        colour(s, q.colourBy());
        s.text(" AS colour, epoch_ms(time_bucket(to_seconds(").param("CAST(? AS BIGINT)", stepSeconds)
         .text("), kafka_timestamp, " + EPOCH + ")) AS t FROM src");
        where(s, q.hideFilters());
        s.text("), counted AS (SELECT lane, colour, t, count(*) AS n FROM keyed GROUP BY lane, colour, t)");
        s.text(", totals AS (SELECT lane, sum(n) AS total, ");
        if (q.pinned().isEmpty()) {
            s.text("FALSE");
        } else {
            s.text("(lane IN (");
            for (int i = 0; i < q.pinned().size(); i++) {
                if (i > 0) s.text(", ");
                s.param("CAST(? AS VARCHAR)", q.pinned().get(i));
            }
            s.text("))");
        }
        s.text(" AS is_pinned FROM counted GROUP BY lane)");
        s.text(", ranked AS (SELECT lane, total, is_pinned,"
                + " row_number() OVER (PARTITION BY is_pinned ORDER BY total DESC, lane) AS rnk FROM totals)");
        // pinned values take their slots even when they have no events, so the rest share what is left
        s.text(", kept AS (SELECT lane, total, is_pinned OR rnk <= ")
         .param("CAST(? AS INTEGER)", StreamLimits.MAX_LANES - q.pinned().size()).text(" AS keep FROM ranked)");
        s.text(" SELECT CASE WHEN k.keep THEN c.lane END AS lane, c.colour, c.t, CAST(sum(c.n) AS BIGINT) AS n,"
                + " (SELECT count(*) FROM kept WHERE NOT keep) AS other_values"
                + " FROM counted c JOIN kept k ON c.lane = k.lane"
                + " GROUP BY 1, 2, 3 ORDER BY 1 NULLS LAST, 3, 2");
        return s.build();
    }

    // ------------------------------------------------------------------ events

    /**
     * Events after {@code after} (exclusive) in {@code (kafka_timestamp, topic, partition, offset)}
     * order. Callers pass {@code limit + 1} to detect a further page.
     *
     * @param findEntityTypes entity types routed from the source topics; used by {@code find=entity:}
     */
    public SqlQuery events(ResolvedSource src, StreamQuery q, StreamCursor after, int limit, StreamFind find,
                           List<String> findEntityTypes) {
        Sql s = new Sql();
        s.text("WITH src AS (");
        source(s, src, q.from(), q.to());
        s.text("), keyed AS (SELECT topic, kafka_partition, kafka_offset, kafka_timestamp, recorded_at, kafka_key,"
                + " kafka_value, headers, message_type, entity_id, ");
        value(s, q.lanesBy());
        s.text(" AS lane, ");
        colour(s, q.colourBy());
        s.text(" AS colour FROM src");
        where(s, q.hideFilters());
        if (find != null) {
            s.text(" AND ");
            find(s, src, find, findEntityTypes);
        }
        s.text(" QUALIFY row_number() OVER (PARTITION BY topic, kafka_partition, kafka_offset ORDER BY recorded_at DESC) = 1)");
        s.text(" SELECT topic, kafka_partition, kafka_offset, epoch_us(kafka_timestamp) AS ts_us, epoch_us(recorded_at) AS ra_us, "
                + KEY_TEXT + " AS key_text, message_type, lane, colour, entity_id, left(COALESCE(" + VALUE_TEXT
                + ", base64(kafka_value)), " + StreamLimits.PREVIEW_CHARS + ") AS preview, kafka_value, headers FROM keyed");
        if (after != null) {
            s.text(" WHERE (epoch_us(kafka_timestamp), topic, kafka_partition, kafka_offset) > (")
             .param("CAST(? AS BIGINT)", after.timestampMicros()).text(", ")
             .param("CAST(? AS VARCHAR)", after.topic()).text(", ")
             .param("CAST(? AS INTEGER)", after.partition()).text(", ")
             .param("CAST(? AS BIGINT)", after.offset()).text(")");
        }
        s.text(" ORDER BY kafka_timestamp, topic, kafka_partition, kafka_offset LIMIT ").param("CAST(? AS INTEGER)", limit);
        return s.build();
    }

    // ------------------------------------------------------------------ pieces

    private static void source(Sql s, ResolvedSource src, Instant from, Instant to) {
        if (src.isEntity()) {
            ResolvedSource.EntityTable e = src.entity();
            s.text("SELECT topic, kafka_partition, kafka_offset, kafka_timestamp, recorded_at, kafka_key, kafka_value,"
                    + " headers, message_type, entity_id FROM " + e.table() + " WHERE bucket = ")
             .param("CAST(? AS INTEGER)", e.bucket())
             .text(" AND entity_id = ").param("CAST(? AS VARCHAR)", e.id());
            window(s, from, to);
            return;
        }
        List<ResolvedSource.TopicTable> topics = src.topics();
        for (int i = 0; i < topics.size(); i++) {
            if (i > 0) s.text(" UNION ALL ");
            s.text("SELECT ").param("CAST(? AS VARCHAR)", topics.get(i).topic())
             .text(" AS topic, kafka_partition, kafka_offset, kafka_timestamp, recorded_at, kafka_key, kafka_value,"
                     + " headers, message_type, CAST(NULL AS VARCHAR) AS entity_id FROM " + topics.get(i).table() + " WHERE TRUE");
            window(s, from, to);
        }
    }

    private static void window(Sql s, Instant from, Instant to) {
        if (from != null) s.text(" AND kafka_timestamp >= make_timestamptz(").param("CAST(? AS BIGINT)", micros(from)).text(")");
        if (to != null) s.text(" AND kafka_timestamp < make_timestamptz(").param("CAST(? AS BIGINT)", micros(to)).text(")");
    }

    /** {@code COALESCE(CAST(<expr> AS VARCHAR), '(none)')}. */
    private static void value(Sql s, StreamDimension d) {
        s.text("COALESCE(CAST(");
        switch (d.kind()) {
            case TOPIC -> s.text("topic");
            case PARTITION -> s.text("kafka_partition");
            case MESSAGE_TYPE -> s.text("message_type");
            case KEY -> s.text(KEY_TEXT);
            case HEADER -> s.text("headers_get(headers, ").param("CAST(? AS VARCHAR)", d.arg()).text(")");
            case JSON -> s.text("TRY(json_extract_string(" + VALUE_TEXT + ", ").param("CAST(? AS VARCHAR)", d.arg()).text("))");
        }
        s.text(" AS VARCHAR), '" + StreamLimits.NONE + "')");
    }

    private static void colour(Sql s, StreamDimension d) {
        if (d == null) s.text("CAST(NULL AS VARCHAR)");
        else value(s, d);
    }

    private static void where(Sql s, List<StreamFilter> hide) {
        s.text(" WHERE TRUE");
        for (StreamFilter f : hide) {
            s.text(" AND ");
            value(s, f.key());
            s.text(" <> ").param("CAST(? AS VARCHAR)", f.value());
        }
    }

    private static void find(Sql s, ResolvedSource src, StreamFind find, List<String> entityTypes) {
        switch (find.kind()) {
            case KEY -> s.text(KEY_TEXT + " = ").param("CAST(? AS VARCHAR)", find.value());
            case TEXT -> s.text("contains(COALESCE(" + VALUE_TEXT + ", ''), ").param("CAST(? AS VARCHAR)", find.value()).text(")");
            case JSON -> s.text("TRY(json_extract_string(" + VALUE_TEXT + ", ").param("CAST(? AS VARCHAR)", find.path())
                          .text(")) = ").param("CAST(? AS VARCHAR)", find.value());
            case ENTITY -> {
                if (src.isEntity()) {
                    s.text("entity_id = ").param("CAST(? AS VARCHAR)", find.value());
                    return;
                }
                List<String> types = entityTypes.stream().filter(t -> ENTITY_TYPE.matcher(t).matches()).toList();
                if (types.isEmpty()) {
                    s.text("FALSE");
                    return;
                }
                s.text("(topic, kafka_partition, kafka_offset) IN (");
                for (int i = 0; i < types.size(); i++) {
                    if (i > 0) s.text(" UNION ALL ");
                    s.text("SELECT topic, kafka_partition, kafka_offset FROM lake.main.entity_" + types.get(i) + " WHERE entity_id = ")
                     .param("CAST(? AS VARCHAR)", find.value());
                }
                s.text(")");
            }
        }
    }

    static long micros(Instant t) {
        return Math.addExact(Math.multiplyExact(t.getEpochSecond(), 1_000_000L), t.getNano() / 1_000L);
    }

    private static String placeholders(int n) {
        return String.join(", ", java.util.Collections.nCopies(n, "?"));
    }

    /** Text and parameters appended together, so their order always agrees. */
    private static final class Sql {
        private final StringBuilder sb = new StringBuilder();
        private final List<Object> params = new ArrayList<>();

        Sql text(String text) {
            sb.append(text);
            return this;
        }

        Sql param(String placeholderSql, Object value) {
            sb.append(placeholderSql);
            params.add(value);
            return this;
        }

        SqlQuery build() {
            return new SqlQuery(sb.toString(), params);
        }
    }
}
```

- [ ] **Step 5: Write `EventValues`.** `joxette-service/src/main/java/com/joxette/timeline/EventValues.java`:
```java
package com.joxette.timeline;

import com.joxette.replay.CassetteRecord;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

/**
 * The Java mirror of {@link StreamSql}'s expressions, for records that arrive over the
 * follow bus and never pass through SQL. {@code EventValuesTest} checks parity with DuckDB.
 */
public final class EventValues {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** What a dimension reads from one record. {@code key} is already text (UTF-8 or base64). */
    public record Fields(String topic, int partition, String messageType, String key, byte[] value,
                         List<CassetteRecord.Header> headers) {}

    private EventValues() {}

    /** {@code COALESCE(CAST(<expr> AS VARCHAR), '(none)')}. */
    public static String value(StreamDimension d, Fields f) {
        String v = switch (d.kind()) {
            case TOPIC -> f.topic();
            case PARTITION -> Integer.toString(f.partition());
            case MESSAGE_TYPE -> f.messageType();
            case KEY -> f.key();
            case HEADER -> header(f.headers(), d.arg());
            case JSON -> jsonExtractString(f.value(), d.arg());
        };
        return v == null ? StreamLimits.NONE : v;
    }

    /** True when no hide filter matches. */
    public static boolean passes(List<StreamFilter> hide, Fields f) {
        for (StreamFilter filter : hide) {
            if (filter.mode() == StreamFilter.Mode.HIDE && value(filter.key(), f).equals(filter.value())) return false;
        }
        return true;
    }

    /** {@code TRY(json_extract_string(TRY(decode(value)), path))} for the allowlisted path subset. */
    public static String jsonExtractString(byte[] value, String path) {
        String text = utf8OrNull(value);
        if (text == null) return null;
        JsonNode node;
        try {
            node = MAPPER.readTree(text);
        } catch (RuntimeException e) {
            return null;
        }
        for (Object step : steps(path)) {
            if (node == null) return null;
            if (step instanceof Integer index) {
                node = node.isArray() ? node.get(index) : null;
            } else {
                node = node.isObject() ? node.get((String) step) : null;
            }
        }
        if (node == null || node.isNull() || node.isMissingNode()) return null;
        if (node.isTextual()) return node.textValue();
        if (node.isValueNode()) return node.asText();
        return MAPPER.writeValueAsString(node);
    }

    /** {@code left(COALESCE(TRY(decode(value)), base64(value)), 256)}, counting code points. */
    public static String preview(byte[] value) {
        if (value == null) return null;
        String text = utf8OrNull(value);
        if (text == null) text = Base64.getEncoder().encodeToString(value);
        if (text.codePointCount(0, text.length()) <= StreamLimits.PREVIEW_CHARS) return text;
        return text.substring(0, text.offsetByCodePoints(0, StreamLimits.PREVIEW_CHARS));
    }

    /** {@code COALESCE(TRY(decode(key)), base64(key))}. */
    public static String keyText(byte[] key) {
        if (key == null) return null;
        String text = utf8OrNull(key);
        return text != null ? text : Base64.getEncoder().encodeToString(key);
    }

    private static String header(List<CassetteRecord.Header> headers, String key) {
        if (headers == null) return null;
        for (CassetteRecord.Header h : headers) {
            if (key.equals(h.key())) return h.value();
        }
        return null;
    }

    static String utf8OrNull(byte[] bytes) {
        if (bytes == null) return null;
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes))
                    .toString();
        } catch (CharacterCodingException e) {
            return null;
        }
    }

    /** "$.a.b[0]" → ["a", "b", 0]. The path already matched {@link StreamLimits#JSON_PATH}. */
    static List<Object> steps(String path) {
        List<Object> steps = new ArrayList<>();
        int i = 1;
        while (i < path.length()) {
            char c = path.charAt(i);
            if (c == '.') {
                int end = i + 1;
                while (end < path.length() && path.charAt(end) != '.' && path.charAt(end) != '[') end++;
                steps.add(path.substring(i + 1, end));
                i = end;
            } else if (c == '[') {
                int end = path.indexOf(']', i);
                steps.add(Integer.parseInt(path.substring(i + 1, end)));
                i = end + 1;
            } else {
                throw new IllegalArgumentException("not an allowlisted JSON path: " + path);
            }
        }
        return steps;
    }
}
```

- [ ] **Step 6: Run the tests.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service test -Dtest='StreamSqlTest,EventValuesTest'`
Expected: BUILD SUCCESS. The empty-string case prints `null` on both sides: DuckDB's `json_extract_string` raises on `''` and `TRY` turns that into NULL; Jackson's `readTree("")` gives a missing node, which `jsonExtractString` returns as `null`.

- [ ] **Step 7: Commit.**
```bash
git add joxette-service/src/main/java/com/joxette/timeline/SqlQuery.java \
        joxette-service/src/main/java/com/joxette/timeline/ResolvedSource.java \
        joxette-service/src/main/java/com/joxette/timeline/StreamSql.java \
        joxette-service/src/main/java/com/joxette/timeline/EventValues.java \
        joxette-service/src/test/java/com/joxette/timeline/StreamSqlTest.java \
        joxette-service/src/test/java/com/joxette/timeline/EventValuesTest.java
git commit -m "Stream timeline: SQL builder for density, events and find, plus the Java mirror of its semantics

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---
### Task 4: `StreamQueryExecutor` (duplicate per query, 10 s, ≤ 8 at once) and `StreamCatalog`

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/timeline/StreamQueryExecutor.java`, `StreamCatalog.java`, `LaneStatus.java`, `StreamTimelineConfig.java`
- Modify: `joxette-service/src/main/java/com/joxette/config/DuckDBConfig.java` (new `streamsDuckDbConnection` bean)
- Test: `joxette-service/src/test/java/com/joxette/timeline/StreamQueryExecutorTest.java`, `StreamCatalogTest.java`

**Interfaces:**
- Consumes: `SqlQuery`, `StreamSql`, `ResolvedSource` (Task 3); `StreamQuery`, `StreamSource` (Task 2); `UpstreamUnavailableException.database(String, Throwable)`, `ResourceNotFoundException.topic(String)`, `ResourceNotFoundException.entityType(String)`, `ValidationException.field`, `JoxetteException`.
- Produces:
  - `public final class StreamQueryExecutor implements AutoCloseable` with `StreamQueryExecutor(Connection base, Duration timeout, int maxConcurrent)`, `<T> T query(SqlQuery q, RowMapper<T> mapper)`, nested `@FunctionalInterface interface RowMapper<T> { T map(ResultSet rs) throws SQLException; }`, `void close()`.
  - `public record LaneStatus(String topic, State state)` with `enum State { RECORDING, PAUSED, REMOVED }` serialised as `recording` / `paused` / `removed`.
  - `public class StreamCatalog` with `StreamCatalog(StreamQueryExecutor executor, StreamSql sql)`, `ResolvedSource resolve(StreamQuery q)`, `Map<String, LaneStatus.State> laneStates(List<String> topics)`, `List<String> entityTypesForTopics(List<String> topics)`.
  - Beans: `Connection streamsDuckDbConnection` (a `duplicate()` of the shared connection, used only as the parent of per-query duplicates), `StreamSql`, `StreamQueryExecutor streamQueryExecutor`, `StreamCatalog`.

- [ ] **Step 1: Write the failing executor and catalog tests.** `joxette-service/src/test/java/com/joxette/timeline/StreamQueryExecutorTest.java`:
```java
package com.joxette.timeline;

import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.api.error.ValidationException;
import com.joxette.support.DuckDBTestSupport;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

class StreamQueryExecutorTest {

    static final SqlQuery SLOW = new SqlQuery(
            "SELECT sum(hash(a.range * b.range)) FROM range(200000) a, range(200000) b", List.of());

    Connection shared;
    Connection base;

    @BeforeEach
    void setUp() throws Exception {
        shared = DuckDBTestSupport.newConnection();
        base = ((DuckDBConnection) shared).duplicate();
    }

    @AfterEach
    void tearDown() throws Exception {
        base.close();
        shared.close();
    }

    @Test
    void runsOnItsOwnDuplicateAndNeverWaitsForTheSharedMonitor() throws Exception {
        try (var executor = new StreamQueryExecutor(base, Duration.ofSeconds(5), 8)) {
            CountDownLatch held = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            Thread holder = Thread.ofVirtual().start(() -> {
                synchronized (shared) {
                    held.countDown();
                    try {
                        release.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            });
            held.await();
            Long n = executor.query(new SqlQuery("SELECT CAST(? AS BIGINT) + 1 AS n", List.of(41L)), rs -> {
                rs.next();
                return rs.getLong(1);
            });
            assertThat(n).isEqualTo(42L);
            release.countDown();
            holder.join();
        }
    }

    @Test
    void seesTheLakeCatalogAndTheMacros() throws Exception {
        DuckDBTestSupport.createGeneralCassetteTable(shared, "a");
        try (var executor = new StreamQueryExecutor(base, Duration.ofSeconds(5), 8)) {
            Long n = executor.query(new SqlQuery(
                    "SELECT count(*) FROM lake.main.general_a WHERE headers_get(headers, 'x') IS NULL", List.of()), rs -> {
                rs.next();
                return rs.getLong(1);
            });
            assertThat(n).isZero();
        }
    }

    @Test
    void aSlowQueryTimesOutAsA503() {
        try (var executor = new StreamQueryExecutor(base, Duration.ofMillis(300), 8)) {
            long start = System.nanoTime();
            assertThatThrownBy(() -> executor.query(SLOW, rs -> rs.next()))
                    .isInstanceOf(UpstreamUnavailableException.class)
                    .hasMessageContaining("timed out after 300 ms");
            assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(5));
        }
    }

    @Test
    void waitingForASlotCountsTowardsTheTimeout() throws Exception {
        try (var executor = new StreamQueryExecutor(base, Duration.ofMillis(400), 1)) {
            CompletableFuture<Object> first = CompletableFuture.supplyAsync(() -> {
                try {
                    return executor.query(SLOW, rs -> rs.next());
                } catch (RuntimeException e) {
                    return e;
                }
            });
            await().atMost(Duration.ofSeconds(2)).until(() -> executor.activeQueries() == 1);
            assertThatThrownBy(() -> executor.query(new SqlQuery("SELECT 1", List.of()), rs -> rs.next()))
                    .isInstanceOf(UpstreamUnavailableException.class)
                    .hasMessageContaining("timed out");
            assertThat(first.get(5, TimeUnit.SECONDS)).isInstanceOf(UpstreamUnavailableException.class);
        }
    }

    @Test
    void sqlErrorsBecome503AndTypedExceptionsPassThrough() {
        try (var executor = new StreamQueryExecutor(base, Duration.ofSeconds(5), 8)) {
            assertThatThrownBy(() -> executor.query(new SqlQuery("SELECT * FROM lake.main.no_such_table", List.of()), rs -> rs.next()))
                    .isInstanceOf(UpstreamUnavailableException.class)
                    .hasMessageContaining("no_such_table");
            assertThatThrownBy(() -> executor.query(new SqlQuery("SELECT 1", List.of()), rs -> {
                throw new ValidationException("bad");
            })).isInstanceOf(ValidationException.class);
        }
    }

    @Test
    void releasesSlotsAndConnections() throws Exception {
        try (var executor = new StreamQueryExecutor(base, Duration.ofSeconds(5), 2)) {
            for (int i = 0; i < 20; i++) executor.query(new SqlQuery("SELECT 1", List.of()), rs -> rs.next());
            assertThat(executor.activeQueries()).isZero();
        }
    }
}
```
`joxette-service/src/test/java/com/joxette/timeline/StreamCatalogTest.java`:
```java
package com.joxette.timeline;

import com.joxette.api.error.ResourceNotFoundException;
import com.joxette.api.error.ValidationException;
import com.joxette.support.DuckDBTestSupport;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StreamCatalogTest {

    static final Instant T0 = Instant.parse("2026-12-06T10:00:00Z");
    Connection shared;
    StreamQueryExecutor executor;
    StreamCatalog catalog;

    @BeforeEach
    void setUp() throws Exception {
        shared = DuckDBTestSupport.newConnection();
        executor = new StreamQueryExecutor(((DuckDBConnection) shared).duplicate(), Duration.ofSeconds(5), 8);
        catalog = new StreamCatalog(executor, new StreamSql());
        try (var st = shared.createStatement()) {
            st.execute("INSERT INTO topic_configs (topic, mode, paused) VALUES "
                    + "('orders.events', 'both', false), ('audit', 'general', true), ('pay', 'entity_only', false)");
            st.execute("INSERT INTO entity_type_configs (entity_type, bucket_count) VALUES ('order', 64)");
            st.execute("INSERT INTO entity_source_mappings (entity_type, topic) VALUES ('order', 'orders.events'), ('order', 'pay')");
        }
    }

    @AfterEach
    void tearDown() throws Exception {
        executor.close();
        shared.close();
    }

    static StreamQuery q(String topics, String entity) {
        return StreamQuery.of(topics, entity, null, null, null, null, T0, T0.plusSeconds(60));
    }

    @Test
    void resolvesRecordedTopicsWithTheirPausedState() {
        ResolvedSource src = catalog.resolve(q("orders.events,audit", null));
        assertThat(src.topics()).extracting(ResolvedSource.TopicTable::table)
                .containsExactly("lake.main.general_orders_events", "lake.main.general_audit");
        assertThat(src.paused()).isEqualTo(Map.of("orders.events", false, "audit", true));
    }

    @Test
    void anUnknownTopicIs404AndAnEntityOnlyTopicIs400() {
        assertThatThrownBy(() -> catalog.resolve(q("orders.events,nope", null))).isInstanceOf(ResourceNotFoundException.class);
        assertThatThrownBy(() -> catalog.resolve(q("pay", null)))
                .isInstanceOf(ValidationException.class).hasMessageContaining("entity_only");
    }

    @Test
    void resolvesAnEntityWithItsBucketAndRoutedTopics() {
        ResolvedSource src = catalog.resolve(q(null, "order:o-1"));
        assertThat(src.entity().bucket()).isEqualTo(com.joxette.replay.MessageRouter.computeBucket("order", "o-1", 64));
        assertThat(src.entity().routedTopics()).containsExactly("orders.events", "pay");
        assertThatThrownBy(() -> catalog.resolve(q(null, "nope:1"))).isInstanceOf(ResourceNotFoundException.class);
    }

    @Test
    void reportsLaneStates() {
        assertThat(catalog.laneStates(List.of("orders.events", "audit", "gone"))).isEqualTo(Map.of(
                "orders.events", LaneStatus.State.RECORDING, "audit", LaneStatus.State.PAUSED, "gone", LaneStatus.State.REMOVED));
        assertThat(catalog.entityTypesForTopics(List.of("pay"))).containsExactly("order");
    }
}
```

- [ ] **Step 2: Run them; they do not compile.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service test -Dtest='StreamQueryExecutorTest,StreamCatalogTest'`
Expected: compilation failure, `cannot find symbol: class StreamQueryExecutor`.

- [ ] **Step 3: Write the executor.** `joxette-service/src/main/java/com/joxette/timeline/StreamQueryExecutor.java`:
```java
package com.joxette.timeline;

import com.joxette.api.error.JoxetteException;
import com.joxette.api.error.UpstreamUnavailableException;
import org.duckdb.DuckDBConnection;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Runs stream timeline statements off the recording path. Each query gets a fresh
 * {@link DuckDBConnection#duplicate()} of {@code base} (same database instance, its own native
 * handle and settings), runs on a virtual thread, and is abandoned after {@code timeout}.
 * At most {@code maxConcurrent} run at once; waiting for a slot counts towards the timeout.
 *
 * <p>{@code SET http_timeout} bounds a wedged object-storage read inside DuckDB, which
 * {@link Statement#cancel()} alone cannot unblock (see {@code ReconciliationService}).
 * Never touches the shared connection or its {@code synchronized(duckDB)} monitor.
 */
public final class StreamQueryExecutor implements AutoCloseable {

    @FunctionalInterface
    public interface RowMapper<T> {
        T map(ResultSet rs) throws SQLException;
    }

    private final DuckDBConnection base;
    private final Duration timeout;
    private final Semaphore slots;
    private final AtomicInteger active = new AtomicInteger();
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

    public StreamQueryExecutor(Connection base, Duration timeout, int maxConcurrent) {
        this.base = (DuckDBConnection) base;
        this.timeout = timeout;
        this.slots = new Semaphore(maxConcurrent, true);
    }

    public <T> T query(SqlQuery q, RowMapper<T> mapper) {
        long deadline = System.nanoTime() + timeout.toNanos();
        AtomicReference<Statement> running = new AtomicReference<>();
        Future<T> future = executor.submit(() -> {
            if (!slots.tryAcquire(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS)) {
                throw new TimeoutException("waiting for a query slot");
            }
            active.incrementAndGet();
            try (Connection conn = duplicate()) {
                try (Statement set = conn.createStatement()) {
                    set.execute("SET TimeZone = 'UTC'");
                    set.execute("SET http_timeout = " + Math.max(1, (timeout.toMillis() + 999) / 1000));
                }
                try (PreparedStatement ps = conn.prepareStatement(q.sql())) {
                    running.set(ps);
                    q.bind(ps);
                    try (ResultSet rs = ps.executeQuery()) {
                        return mapper.map(rs);
                    }
                }
            } finally {
                active.decrementAndGet();
                slots.release();
            }
        });
        try {
            return future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            cancelQuietly(running.get());
            future.cancel(true);
            throw UpstreamUnavailableException.database("stream query timed out after " + timeout.toMillis() + " ms", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause() == null ? e : e.getCause();
            if (cause instanceof JoxetteException typed) throw typed;
            if (cause instanceof TimeoutException) {
                throw UpstreamUnavailableException.database("stream query timed out after " + timeout.toMillis()
                        + " ms (" + cause.getMessage() + ")", cause);
            }
            throw UpstreamUnavailableException.database(firstLine(cause), cause);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            future.cancel(true);
            throw UpstreamUnavailableException.database("stream query interrupted", e);
        }
    }

    /** Queries currently holding a slot (tests and diagnostics). */
    int activeQueries() {
        return active.get();
    }

    private Connection duplicate() throws SQLException {
        synchronized (base) {   // the parent duplicate's own monitor, never the shared connection's
            return base.duplicate();
        }
    }

    private static void cancelQuietly(Statement st) {
        if (st == null) return;
        try {
            st.cancel();
        } catch (SQLException | RuntimeException ignored) {
            // the statement finished or the connection is gone
        }
    }

    private static String firstLine(Throwable t) {
        String m = t.getMessage() == null ? t.getClass().getSimpleName() : t.getMessage();
        int nl = m.indexOf('\n');
        return nl < 0 ? m : m.substring(0, nl);
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }
}
```

- [ ] **Step 4: Write `LaneStatus` and `StreamCatalog`.** `joxette-service/src/main/java/com/joxette/timeline/LaneStatus.java`:
```java
package com.joxette.timeline;

import com.fasterxml.jackson.annotation.JsonProperty;
import io.swagger.v3.oas.annotations.media.Schema;

/** The {@code lane-status} SSE payload: whether a topic's recorder is running. */
@Schema(description = "Recorder state of one topic, sent as event: lane-status")
public record LaneStatus(
        @Schema(description = "Topic name") String topic,
        @Schema(description = "recording | paused | removed") State state) {

    public enum State {
        @JsonProperty("recording") RECORDING,
        @JsonProperty("paused") PAUSED,
        @JsonProperty("removed") REMOVED
    }
}
```
`joxette-service/src/main/java/com/joxette/timeline/StreamCatalog.java`:
```java
package com.joxette.timeline;

import com.joxette.api.error.ResourceNotFoundException;
import com.joxette.api.error.ValidationException;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Checks a {@link StreamQuery} against the config tables, read through the executor (a
 * duplicated connection), so validation never waits on the shared monitor either.
 */
public class StreamCatalog {

    private record TopicRow(String mode, boolean paused) {}

    private final StreamQueryExecutor executor;
    private final StreamSql sql;

    public StreamCatalog(StreamQueryExecutor executor, StreamSql sql) {
        this.executor = executor;
        this.sql = sql;
    }

    public ResolvedSource resolve(StreamQuery q) {
        return switch (q.source()) {
            case StreamSource.Topics t -> resolveTopics(t.topics());
            case StreamSource.Entity e -> resolveEntity(e.type(), e.id());
        };
    }

    private ResolvedSource resolveTopics(List<String> topics) {
        Map<String, TopicRow> rows = topicRows(topics);
        Map<String, Boolean> paused = new LinkedHashMap<>();
        for (String t : topics) {
            TopicRow row = rows.get(t);
            if (row == null) throw ResourceNotFoundException.topic(t);
            if ("entity_only".equals(row.mode())) {
                throw ValidationException.field("topics", "'" + t + "' records entity cassettes only (mode entity_only); "
                        + "open one of its entities instead");
            }
            paused.put(t, row.paused());
        }
        return ResolvedSource.ofTopics(topics, paused);
    }

    private ResolvedSource resolveEntity(String type, String id) {
        Integer buckets = executor.query(sql.entityTypeBuckets(type), rs -> rs.next() ? rs.getInt(1) : null);
        if (buckets == null) throw ResourceNotFoundException.entityType(type);
        List<String> routed = executor.query(sql.entitySourceTopics(type), rs -> {
            List<String> out = new ArrayList<>();
            while (rs.next()) out.add(rs.getString(1));
            return out;
        });
        Map<String, Boolean> paused = new HashMap<>();
        topicRows(routed).forEach((t, row) -> paused.put(t, row.paused()));
        return ResolvedSource.ofEntity(type, id, buckets, routed, paused);
    }

    /** RECORDING, PAUSED, or REMOVED (no longer in {@code topic_configs}) per topic. */
    public Map<String, LaneStatus.State> laneStates(List<String> topics) {
        Map<String, TopicRow> rows = topicRows(topics);
        Map<String, LaneStatus.State> states = new HashMap<>();
        for (String t : topics) {
            TopicRow row = rows.get(t);
            states.put(t, row == null ? LaneStatus.State.REMOVED : row.paused() ? LaneStatus.State.PAUSED : LaneStatus.State.RECORDING);
        }
        return states;
    }

    public List<String> entityTypesForTopics(List<String> topics) {
        if (topics.isEmpty()) return List.of();
        return executor.query(sql.entityTypesForTopics(topics), rs -> {
            List<String> out = new ArrayList<>();
            while (rs.next()) out.add(rs.getString(1));
            return out;
        });
    }

    private Map<String, TopicRow> topicRows(List<String> topics) {
        if (topics.isEmpty()) return Map.of();
        return executor.query(sql.topicConfigs(topics), rs -> {
            Map<String, TopicRow> out = new HashMap<>();
            while (rs.next()) out.put(rs.getString("topic"), new TopicRow(rs.getString("mode"), rs.getBoolean("paused")));
            return out;
        });
    }
}
```

- [ ] **Step 5: Wire the beans.** In `joxette-service/src/main/java/com/joxette/config/DuckDBConfig.java`, directly after the `healthDuckDbConnection` bean method (the block ending `return ((DuckDBConnection) duckDbConnection).duplicate();\n    }` after `public Connection healthDuckDbConnection(...)`), insert:
```java

    /**
     * Parent of the stream timeline's per-query duplicates ({@code StreamQueryExecutor}).
     * Stream reads (density, events, follow probes) reach object storage, so they never run
     * on the shared connection: each query duplicates this connection, which only ever locks
     * its own monitor around {@code duplicate()}.
     */
    @Bean(destroyMethod = "close")
    public Connection streamsDuckDbConnection(Connection duckDbConnection) throws SQLException {
        return ((DuckDBConnection) duckDbConnection).duplicate();
    }
```
`joxette-service/src/main/java/com/joxette/timeline/StreamTimelineConfig.java`:
```java
package com.joxette.timeline;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.sql.Connection;

@Configuration(proxyBeanMethods = false)
public class StreamTimelineConfig {

    @Bean
    public StreamSql streamSql() {
        return new StreamSql();
    }

    @Bean(destroyMethod = "close")
    public StreamQueryExecutor streamQueryExecutor(@Qualifier("streamsDuckDbConnection") Connection base) {
        return new StreamQueryExecutor(base, StreamLimits.QUERY_TIMEOUT, StreamLimits.MAX_CONCURRENT_QUERIES);
    }

    @Bean
    public StreamCatalog streamCatalog(StreamQueryExecutor executor, StreamSql sql) {
        return new StreamCatalog(executor, sql);
    }
}
```

- [ ] **Step 6: Run the tests.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service test -Dtest='StreamQueryExecutorTest,StreamCatalogTest,DuckDBConfig*'`
Expected: BUILD SUCCESS. `aSlowQueryTimesOutAsA503` finishes in well under 5 s (the cancelled DuckDB statement stops).

- [ ] **Step 7: Commit.**
```bash
git add joxette-service/src/main/java/com/joxette/timeline/StreamQueryExecutor.java \
        joxette-service/src/main/java/com/joxette/timeline/StreamCatalog.java \
        joxette-service/src/main/java/com/joxette/timeline/LaneStatus.java \
        joxette-service/src/main/java/com/joxette/timeline/StreamTimelineConfig.java \
        joxette-service/src/main/java/com/joxette/config/DuckDBConfig.java \
        joxette-service/src/test/java/com/joxette/timeline/StreamQueryExecutorTest.java \
        joxette-service/src/test/java/com/joxette/timeline/StreamCatalogTest.java
git commit -m "Stream timeline: query executor on duplicated connections with a 10 s timeout, and source resolution

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---
### Task 5: DTOs, entity attribution and `StreamService` (density folding, events paging, find)

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/timeline/DensityBucket.java`, `DensityLane.java`, `OtherLane.java`, `DensityResponse.java`, `StreamEntityRef.java`, `StreamEvent.java`, `StreamEventPage.java`, `EntityAttributor.java`, `StreamService.java`
- Modify: `joxette-service/src/main/java/com/joxette/replay/MessageRouter.java` (side-effect-free `resolveEntityRoutes`), `joxette-service/src/main/java/com/joxette/replay/TopicReplayService.java` (`mapHeaders` public), `joxette-service/src/main/java/com/joxette/timeline/StreamTimelineConfig.java` (beans)
- Test: `joxette-service/src/test/java/com/joxette/timeline/StreamServiceTest.java`, `joxette-service/src/test/java/com/joxette/replay/MessageRouterTest.java` (one new test)

**Interfaces:**
- Consumes: Tasks 2–4; `MessageRouter`, `KafkaMessage(String topic, int partition, long offset, long timestampMs, String key, byte[] value, List<KafkaMessage.Header> headers)`, `KafkaMessage.Header(String key, byte[] value)`, `EntityRoute(String entityType, String entityId, int entityBucket, String messageType, String topic)`, `TopicReplayService.mapHeaders(Object)`.
- Produces (all records `@JsonInclude(JsonInclude.Include.ALWAYS)`):
  - `public record DensityBucket(long t, long count, Map<String, Long> byColour)`
  - `public record DensityLane(String lane, long total, boolean pinned, List<DensityBucket> buckets)`
  - `public record OtherLane(long total, long values, List<DensityBucket> buckets)`
  - `public record DensityResponse(Instant from, Instant to, long stepSeconds, String lanesBy, String colourBy, List<DensityLane> lanes, OtherLane other)`
  - `public record StreamEntityRef(String type, String id)`
  - `public record StreamEvent(String topic, int partition, long offset, Instant timestamp, Instant recordedAt, String key, String messageType, String lane, String colour, StreamEntityRef entity, String preview)`
  - `public record StreamEventPage(List<StreamEvent> events, String cursor, boolean hasMore)`
  - `MessageRouter`: `public List<EntityRoute> resolveEntityRoutes(KafkaMessage message)`.
  - `public class EntityAttributor` with `EntityAttributor(MessageRouter router)` and `StreamEntityRef attribute(String topic, int partition, long offset, Instant timestamp, String key, byte[] value, List<CassetteRecord.Header> headers)` (null when not routed; never throws).
  - `public class StreamService` with `StreamService(StreamCatalog catalog, StreamQueryExecutor executor, StreamSql sql, EntityAttributor attributor)`, `DensityResponse density(StreamQuery q, long stepSeconds)`, `StreamEventPage events(StreamQuery q, int limit, String cursor, StreamFind find)`, `static Instant floor(Instant t, long stepSeconds)`, `static Instant ceil(Instant t, long stepSeconds)`.

- [ ] **Step 1: Write the failing tests.** Append to `joxette-service/src/test/java/com/joxette/replay/MessageRouterTest.java`, inside the class before its final `}`:
```java
    @Test
    void resolveEntityRoutes_agreesWithRoute_andNeverCountsFailures() {
        StubConfigRepository repo = new StubConfigRepository();
        repo.addTopic("orders.events", TopicMode.BOTH);
        repo.addEntityType("order", 256);
        repo.addSource("order", "orders.events", TopicMode.ENTITY_ONLY,
                List.of(matcher("order", IdSource.VALUE, "$.order_id")));
        MessageRouter router = routerFor(repo);

        KafkaMessage ok = jsonMessage("orders.events", "{\"order_id\":\"ORD-5\"}");
        assertThat(router.resolveEntityRoutes(ok)).isEqualTo(router.route(ok).entityRoutes());

        double before = TEST_METRICS.entityExtractionFailures("orders.events", "order").count();
        assertThat(router.resolveEntityRoutes(jsonMessage("orders.events", "not json"))).isEmpty();
        assertThat(TEST_METRICS.entityExtractionFailures("orders.events", "order").count()).isEqualTo(before);
        assertThat(router.resolveEntityRoutes(jsonMessage("unrouted.topic", "{\"order_id\":\"x\"}"))).isEmpty();
    }
```
`joxette-service/src/test/java/com/joxette/timeline/StreamServiceTest.java`:
```java
package com.joxette.timeline;

import com.joxette.api.error.ResourceNotFoundException;
import com.joxette.api.error.ValidationException;
import com.joxette.replay.EntityRoute;
import com.joxette.replay.KafkaMessage;
import com.joxette.replay.MessageRouter;
import com.joxette.support.DuckDBTestSupport;
import org.duckdb.DuckDBConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class StreamServiceTest {

    static final Instant T0 = Instant.parse("2026-12-06T10:00:00Z");
    static final Instant T1 = Instant.parse("2026-12-06T11:00:00Z");

    Connection shared;
    StreamQueryExecutor executor;
    MessageRouter router;
    StreamService service;

    @BeforeEach
    void setUp() throws Exception {
        shared = DuckDBTestSupport.newConnection();
        executor = new StreamQueryExecutor(((DuckDBConnection) shared).duplicate(), Duration.ofSeconds(5), 8);
        router = mock(MessageRouter.class);
        when(router.resolveEntityRoutes(any())).thenReturn(List.of());
        StreamSql sql = new StreamSql();
        service = new StreamService(new StreamCatalog(executor, sql), executor, sql, new EntityAttributor(router));
        DuckDBTestSupport.createGeneralCassetteTable(shared, "orders.events");
        DuckDBTestSupport.createGeneralCassetteTable(shared, "payments.events");
        DuckDBTestSupport.createEntityTable(shared, "order");
        try (var st = shared.createStatement()) {
            st.execute("INSERT INTO topic_configs (topic, mode, paused) VALUES ('orders.events', 'both', false), ('payments.events', 'general', false)");
            st.execute("INSERT INTO entity_type_configs (entity_type, bucket_count) VALUES ('order', 256)");
            st.execute("INSERT INTO entity_source_mappings (entity_type, topic) VALUES ('order', 'orders.events')");
        }
    }

    @AfterEach
    void tearDown() throws Exception {
        executor.close();
        shared.close();
    }

    void row(String topic, int partition, long offset, int seconds, String messageType, String json) throws Exception {
        DuckDBTestSupport.insertCassetteRow(shared, topic, partition, offset, T0.plusSeconds(seconds), T0.plusSeconds(seconds),
                "k" + offset, json.getBytes(StandardCharsets.UTF_8), messageType);
    }

    static StreamQuery q(String topics, String lanesBy, String colourBy, String[] pinned) {
        return StreamQuery.of(topics, null, lanesBy, colourBy, null, pinned, T0, T1);
    }

    @Test
    void foldsDensityRowsIntoLanesWithColourSharesAndAddsEmptyPinnedLanes() throws Exception {
        row("orders.events", 0, 1, 5, "Created", "{}");
        row("orders.events", 1, 2, 10, "Created", "{}");
        row("orders.events", 1, 3, 70, "Paid", "{}");
        row("payments.events", 0, 1, 20, null, "{}");

        DensityResponse d = service.density(q("orders.events,payments.events", "topic", "messageType", new String[]{"ghost.topic"}), 60);

        assertThat(d.stepSeconds()).isEqualTo(60);
        assertThat(d.lanesBy()).isEqualTo("topic");
        assertThat(d.colourBy()).isEqualTo("messageType");
        assertThat(d.lanes()).extracting(DensityLane::lane).containsExactly("ghost.topic", "orders.events", "payments.events");
        DensityLane ghost = d.lanes().get(0);
        assertThat(ghost.pinned()).isTrue();
        assertThat(ghost.total()).isZero();
        assertThat(ghost.buckets()).isEmpty();
        DensityLane orders = d.lanes().get(1);
        assertThat(orders.total()).isEqualTo(3);
        assertThat(orders.buckets()).containsExactly(
                new DensityBucket(T0.toEpochMilli(), 2, Map.of("Created", 2L)),
                new DensityBucket(T0.plusSeconds(60).toEpochMilli(), 1, Map.of("Paid", 1L)));
        assertThat(d.lanes().get(2).buckets().get(0).byColour()).isEqualTo(Map.of(StreamLimits.NONE, 1L));
        assertThat(d.other()).isNull();
    }

    @Test
    void returnsAnOtherLaneWithItsTotalAndDistinctValues() throws Exception {
        long offset = 0;
        for (int type = 0; type < 55; type++) {
            for (int copy = 0; copy <= 55 - type; copy++) row("orders.events", 0, offset++, (int) (offset % 3000), "t" + type, "{}");
        }
        DensityResponse d = service.density(q("orders.events", "messageType", null, null), 3600);

        assertThat(d.lanes()).hasSize(50);
        assertThat(d.other()).isNotNull();
        assertThat(d.other().values()).isEqualTo(5);
        long expected = 0;
        for (int type = 50; type < 55; type++) expected += 56 - type;
        assertThat(d.other().total()).isEqualTo(expected);
        assertThat(d.lanes().get(0).buckets().get(0).byColour()).isEmpty();
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "2026-12-06T10:00:30Z | 2026-12-06T10:59:10Z | 60 | 2026-12-06T10:00:00Z | 2026-12-06T11:00:00Z",
            "2026-12-06T10:00:00Z | 2026-12-06T10:00:01Z | 1  | 2026-12-06T10:00:00Z | 2026-12-06T10:00:01Z",
    })
    void alignsTheWindowToTheStep(Instant from, Instant to, long step, Instant alignedFrom, Instant alignedTo) {
        DensityResponse d = service.density(StreamQuery.of("orders.events", null, null, null, null, null, from, to), step);
        assertThat(d.from()).isEqualTo(alignedFrom);
        assertThat(d.to()).isEqualTo(alignedTo);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "0    | step",
            "1    | 2000",   // 3600 buckets
            "-5   | step",
    })
    void rejectsBadSteps(long step, String message) {
        assertThatThrownBy(() -> service.density(q("orders.events", null, null, null), step))
                .isInstanceOf(ValidationException.class).hasMessageContaining(message);
    }

    @Test
    void anUnknownTopicIs404() {
        assertThatThrownBy(() -> service.density(q("nope", null, null, null), 60)).isInstanceOf(ResourceNotFoundException.class);
    }

    @Test
    void pagesEventsWithACursorAndAttributesEntities() throws Exception {
        for (int i = 0; i < 5; i++) row("orders.events", 0, i, i, null, "{\"order_id\":\"o-" + i + "\"}");
        when(router.resolveEntityRoutes(any(KafkaMessage.class))).thenAnswer(inv -> {
            KafkaMessage m = inv.getArgument(0);
            String json = new String(m.value(), StandardCharsets.UTF_8);
            String id = json.substring(json.indexOf("o-"), json.lastIndexOf('"'));
            return List.of(new EntityRoute("order", id, 0, "order", m.topic()));
        });
        StreamQuery query = q("orders.events", null, null, null);

        List<StreamEvent> all = new ArrayList<>();
        String cursor = null;
        int pages = 0;
        do {
            StreamEventPage page = service.events(query, 2, cursor, null);
            all.addAll(page.events());
            cursor = page.cursor();
            pages++;
            assertThat(page.hasMore()).isEqualTo(cursor != null);
        } while (cursor != null);

        assertThat(pages).isEqualTo(3);
        assertThat(all).extracting(StreamEvent::offset).containsExactly(0L, 1L, 2L, 3L, 4L);
        assertThat(all).extracting(e -> e.entity().id()).containsExactly("o-0", "o-1", "o-2", "o-3", "o-4");
        StreamEvent first = all.get(0);
        assertThat(first.lane()).isEqualTo("0");
        assertThat(first.colour()).isNull();
        assertThat(first.key()).isEqualTo("k0");
        assertThat(first.timestamp()).isEqualTo(T0);
        assertThat(first.preview()).isEqualTo("{\"order_id\":\"o-0\"}");
    }

    @Test
    void anEntitySourceAttributesEveryEventToThatEntity() throws Exception {
        String id = "o-7";
        DuckDBTestSupport.insertEntityRow(shared, "order", id, MessageRouter.computeBucket("order", id, 256), "OrderCreated",
                "orders.events", 0, 3, T0.plusSeconds(1), T0.plusSeconds(1), "k3", "{}".getBytes(StandardCharsets.UTF_8));
        StreamEventPage page = service.events(StreamQuery.of(null, "order:" + id, null, null, null, null, T0, T1), 10, null, null);
        assertThat(page.events()).singleElement().satisfies(e -> {
            assertThat(e.entity()).isEqualTo(new StreamEntityRef("order", id));
            assertThat(e.lane()).isEqualTo("orders.events");
        });
    }

    @ParameterizedTest
    @CsvSource({"0", "2001"})
    void rejectsBadLimits(int limit) {
        assertThatThrownBy(() -> service.events(q("orders.events", null, null, null), limit, null, null))
                .isInstanceOf(ValidationException.class).hasMessageContaining("limit");
    }

    @Test
    void findsAnEntityAcrossTheTopicsRoutedTables() throws Exception {
        row("orders.events", 0, 1, 1, null, "{}");
        row("orders.events", 0, 2, 2, null, "{}");
        DuckDBTestSupport.insertEntityRow(shared, "order", "o-2", MessageRouter.computeBucket("order", "o-2", 256), "x",
                "orders.events", 0, 2, T0.plusSeconds(2), T0.plusSeconds(2), "k2", "{}".getBytes(StandardCharsets.UTF_8));
        StreamEventPage page = service.events(q("orders.events", null, null, null), 50, null, StreamFind.parse("entity:o-2"));
        assertThat(page.events()).extracting(StreamEvent::offset).containsExactly(2L);
    }
}
```

- [ ] **Step 2: Run them; they fail.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service test -Dtest='StreamServiceTest,MessageRouterTest'`
Expected: compilation failure: `cannot find symbol: method resolveEntityRoutes(KafkaMessage)` and `class StreamService`.

- [ ] **Step 3: Split the entity matching out of `MessageRouter.route`.** In `joxette-service/src/main/java/com/joxette/replay/MessageRouter.java` replace this block of `route(...)`:
```java
            for (EntitySourceEntry entry : entries) {
                // Try each matcher in declaration order; stop at first match
                for (EntitySourceConfig.MatcherConfig matcher : entry.matchers()) {
                    EntityIdExtractor.Extraction extraction =
                            extractor.extractDetailed(message, matcher.idSource(), matcher.idExpression());
                    if (extraction.failed()) {
                        log.warn("MessageRouter: entity-id extraction failed topic='{}' entityType='{}' " +
                                        "messageType='{}' source={} expression='{}': {}",
                                message.topic(), entry.entityType(), matcher.messageType(),
                                matcher.idSource(), matcher.idExpression(), extraction.failureReason());
                        metrics.entityExtractionFailures(message.topic(), entry.entityType()).increment();
                        continue;
                    }
                    Optional<String> entityId = extraction.value();
                    if (entityId.isPresent()) {
                        int bucketCount = t.entityBuckets().getOrDefault(entry.entityType(), 256);
                        int bucket = computeBucket(entry.entityType(), entityId.get(), bucketCount);
                        entityRoutes.add(new EntityRoute(
                                entry.entityType(),
                                entityId.get(),
                                bucket,
                                matcher.messageType(),
                                message.topic()));
                        break; // one route per entity-source entry per message
                    }
                }
                // Per-mapping mode promotion
```
with:
```java
            for (EntitySourceEntry entry : entries) {
                matchEntry(t, entry, message, true).ifPresent(entityRoutes::add);
                // Per-mapping mode promotion
```
and add these two methods directly above `public static int computeBucket(`'s javadoc (`/**\n     * Stable bucket assignment`):
```java
    /**
     * The entity routes {@link #route} produces for {@code message}, without logging or
     * counting extraction failures. Read paths (the stream timeline) use it to attribute
     * recorded events to entities with exactly the recorder's rules.
     */
    public List<EntityRoute> resolveEntityRoutes(KafkaMessage message) {
        RoutingTables t = this.tables;
        TopicMode topicMode = t.topicModes().getOrDefault(message.topic(), TopicMode.GENERAL);
        if (!topicMode.writesEntities()) return List.of();
        List<EntityRoute> routes = new ArrayList<>();
        for (EntitySourceEntry entry : t.topicSourceEntries().getOrDefault(message.topic(), List.of())) {
            matchEntry(t, entry, message, false).ifPresent(routes::add);
        }
        return List.copyOf(routes);
    }

    /** Tries the entry's matchers in declaration order; the first extracted id wins. */
    private Optional<EntityRoute> matchEntry(RoutingTables t, EntitySourceEntry entry, KafkaMessage message,
                                             boolean recordFailures) {
        for (EntitySourceConfig.MatcherConfig matcher : entry.matchers()) {
            EntityIdExtractor.Extraction extraction =
                    extractor.extractDetailed(message, matcher.idSource(), matcher.idExpression());
            if (extraction.failed()) {
                if (recordFailures) {
                    log.warn("MessageRouter: entity-id extraction failed topic='{}' entityType='{}' " +
                                    "messageType='{}' source={} expression='{}': {}",
                            message.topic(), entry.entityType(), matcher.messageType(),
                            matcher.idSource(), matcher.idExpression(), extraction.failureReason());
                    metrics.entityExtractionFailures(message.topic(), entry.entityType()).increment();
                }
                continue;
            }
            Optional<String> entityId = extraction.value();
            if (entityId.isPresent()) {
                int bucketCount = t.entityBuckets().getOrDefault(entry.entityType(), 256);
                int bucket = computeBucket(entry.entityType(), entityId.get(), bucketCount);
                return Optional.of(new EntityRoute(entry.entityType(), entityId.get(), bucket,
                        matcher.messageType(), message.topic()));
            }
        }
        return Optional.empty();
    }

```
In `TopicReplayService.java` change `    static List<CassetteRecord.Header> mapHeaders(Object headersObj) throws SQLException {` to `    public static List<CassetteRecord.Header> mapHeaders(Object headersObj) throws SQLException {`.

- [ ] **Step 4: Write the DTOs.** `joxette-service/src/main/java/com/joxette/timeline/DensityBucket.java`:
```java
package com.joxette.timeline;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.media.Schema;

import java.util.Map;

@JsonInclude(JsonInclude.Include.ALWAYS)
@Schema(description = "Event count in one bucket of one lane; buckets with no events are omitted")
public record DensityBucket(
        @Schema(description = "Bucket start, epoch milliseconds, aligned to stepSeconds since the epoch") long t,
        @Schema(description = "Events in the bucket") long count,
        @Schema(description = "Count per colourBy value; empty when colourBy is absent") Map<String, Long> byColour) {
}
```
`DensityLane.java`:
```java
package com.joxette.timeline;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.media.Schema;

import java.util.List;

@JsonInclude(JsonInclude.Include.ALWAYS)
@Schema(description = "One lane: one value of the lanesBy dimension")
public record DensityLane(
        @Schema(description = "Lane value; \"(none)\" when the dimension is NULL") String lane,
        @Schema(description = "Events in the window") long total,
        @Schema(description = "True when the request pinned this value") boolean pinned,
        @Schema(description = "Non-empty buckets in time order") List<DensityBucket> buckets) {
}
```
`OtherLane.java`:
```java
package com.joxette.timeline;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.media.Schema;

import java.util.List;

@JsonInclude(JsonInclude.Include.ALWAYS)
@Schema(description = "Every lane value beyond the 50 returned lanes, folded together")
public record OtherLane(
        @Schema(description = "Events in the folded lanes") long total,
        @Schema(description = "Number of distinct folded lane values") long values,
        @Schema(description = "Non-empty buckets in time order") List<DensityBucket> buckets) {
}
```
`DensityResponse.java`:
```java
package com.joxette.timeline;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.media.Schema;

import java.time.Instant;
import java.util.List;

@JsonInclude(JsonInclude.Include.ALWAYS)
@Schema(description = "Counts per (lane, colour, bucket) over [from, to)")
public record DensityResponse(
        @Schema(description = "Window start, floored to the step") Instant from,
        @Schema(description = "Window end, ceiled to the step") Instant to,
        @Schema(description = "Bucket width in seconds") long stepSeconds,
        @Schema(description = "The lanesBy dimension") String lanesBy,
        @Schema(description = "The colourBy dimension, or null") String colourBy,
        @Schema(description = "At most 50 lanes: pinned first, then by count") List<DensityLane> lanes,
        @Schema(description = "Everything else, or null when nothing was folded") OtherLane other) {
}
```
`StreamEntityRef.java`:
```java
package com.joxette.timeline;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.media.Schema;

@JsonInclude(JsonInclude.Include.ALWAYS)
@Schema(description = "The entity an event is routed to")
public record StreamEntityRef(@Schema(description = "Entity type") String type,
                              @Schema(description = "Entity id") String id) {
}
```
`StreamEvent.java`:
```java
package com.joxette.timeline;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.media.Schema;

import java.time.Instant;

@JsonInclude(JsonInclude.Include.ALWAYS)
@Schema(description = "One recorded event, as listed by /timeline/events and pushed by /timeline/follow")
public record StreamEvent(
        @Schema(description = "Source topic") String topic,
        @Schema(description = "Kafka partition") int partition,
        @Schema(description = "Kafka offset") long offset,
        @Schema(description = "Kafka (producer) timestamp") Instant timestamp,
        @Schema(description = "When Joxette recorded it") Instant recordedAt,
        @Schema(description = "Key as UTF-8, or base64 when not UTF-8") String key,
        @Schema(description = "Message type, or null") String messageType,
        @Schema(description = "Its lanesBy value") String lane,
        @Schema(description = "Its colourBy value, or null without colourBy") String colour,
        @Schema(description = "Routed entity, or null") StreamEntityRef entity,
        @Schema(description = "First 256 characters of the value (UTF-8, else base64)") String preview) {
}
```
`StreamEventPage.java`:
```java
package com.joxette.timeline;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.swagger.v3.oas.annotations.media.Schema;

import java.util.List;

@JsonInclude(JsonInclude.Include.ALWAYS)
@Schema(description = "A page of events in time order")
public record StreamEventPage(
        @Schema(description = "At most 2000 events") List<StreamEvent> events,
        @Schema(description = "Pass back as cursor for the next page; null on the last page") String cursor,
        @Schema(description = "True when another page exists") boolean hasMore) {
}
```

- [ ] **Step 5: Write `EntityAttributor` and `StreamService`.** `joxette-service/src/main/java/com/joxette/timeline/EntityAttributor.java`:
```java
package com.joxette.timeline;

import com.joxette.replay.CassetteRecord;
import com.joxette.replay.EntityRoute;
import com.joxette.replay.KafkaMessage;
import com.joxette.replay.MessageRouter;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;

/** Which entity a recorded topic event belongs to, by the recorder's own routing rules. */
public class EntityAttributor {

    private final MessageRouter router;

    public EntityAttributor(MessageRouter router) {
        this.router = router;
    }

    /** The first entity route, or null. Attribution never fails a read. */
    public StreamEntityRef attribute(String topic, int partition, long offset, Instant timestamp, String key,
                                     byte[] value, List<CassetteRecord.Header> headers) {
        try {
            List<KafkaMessage.Header> kafkaHeaders = headers == null ? List.of() : headers.stream()
                    .map(h -> new KafkaMessage.Header(h.key(), h.value() == null ? null : h.value().getBytes(StandardCharsets.UTF_8)))
                    .toList();
            KafkaMessage message = new KafkaMessage(topic, partition, offset, timestamp.toEpochMilli(), key, value, kafkaHeaders);
            List<EntityRoute> routes = router.resolveEntityRoutes(message);
            if (routes == null || routes.isEmpty()) return null;
            EntityRoute route = routes.get(0);
            return new StreamEntityRef(route.entityType(), route.entityId());
        } catch (RuntimeException e) {
            return null;
        }
    }
}
```
`joxette-service/src/main/java/com/joxette/timeline/StreamService.java`:
```java
package com.joxette.timeline;

import com.joxette.api.error.ValidationException;
import com.joxette.replay.CassetteRecord;
import com.joxette.replay.TopicReplayService;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/** Density and events for the stream timeline. */
public class StreamService {

    private final StreamCatalog catalog;
    private final StreamQueryExecutor executor;
    private final StreamSql sql;
    private final EntityAttributor attributor;

    public StreamService(StreamCatalog catalog, StreamQueryExecutor executor, StreamSql sql, EntityAttributor attributor) {
        this.catalog = catalog;
        this.executor = executor;
        this.sql = sql;
        this.attributor = attributor;
    }

    // ------------------------------------------------------------------ density

    private record Row(String lane, String colour, long t, long n, long otherValues) {}

    private static final class Bucket {
        long count;
        final Map<String, Long> byColour = new LinkedHashMap<>();
    }

    public DensityResponse density(StreamQuery q, long stepSeconds) {
        if (stepSeconds < 1) throw ValidationException.field("step", "must be at least 1 second");
        Instant from = floor(q.from(), stepSeconds);
        Instant to = ceil(q.to(), stepSeconds);
        long buckets = (to.getEpochSecond() - from.getEpochSecond()) / stepSeconds;
        if (buckets > StreamLimits.MAX_BUCKETS) {
            throw ValidationException.field("step", "would return " + buckets + " buckets; at most "
                    + StreamLimits.MAX_BUCKETS + " (use a larger step or a shorter window)");
        }
        ResolvedSource src = catalog.resolve(q);
        List<Row> rows = executor.query(sql.density(src, q, stepSeconds, from, to), rs -> {
            List<Row> out = new ArrayList<>();
            while (rs.next()) {
                out.add(new Row(rs.getString("lane"), rs.getString("colour"), rs.getLong("t"), rs.getLong("n"),
                        rs.getLong("other_values")));
            }
            return out;
        });

        boolean colours = q.colourBy() != null;
        Map<String, TreeMap<Long, Bucket>> lanes = new HashMap<>();
        TreeMap<Long, Bucket> other = new TreeMap<>();
        long otherValues = 0;
        for (Row r : rows) {
            otherValues = r.otherValues();
            TreeMap<Long, Bucket> target = r.lane() == null ? other : lanes.computeIfAbsent(r.lane(), k -> new TreeMap<>());
            Bucket b = target.computeIfAbsent(r.t(), k -> new Bucket());
            b.count += r.n();
            if (colours) b.byColour.merge(r.colour() == null ? StreamLimits.NONE : r.colour(), r.n(), Long::sum);
        }

        Set<String> pinned = new LinkedHashSet<>(q.pinned());
        List<DensityLane> result = new ArrayList<>();
        for (Map.Entry<String, TreeMap<Long, Bucket>> e : lanes.entrySet()) {
            List<DensityBucket> list = toBuckets(e.getValue());
            result.add(new DensityLane(e.getKey(), list.stream().mapToLong(DensityBucket::count).sum(),
                    pinned.contains(e.getKey()), list));
        }
        for (String p : pinned) {
            if (!lanes.containsKey(p)) result.add(new DensityLane(p, 0, true, List.of()));
        }
        List<String> pinOrder = new ArrayList<>(pinned);
        result.sort(Comparator
                .comparing((DensityLane l) -> l.pinned() ? pinOrder.indexOf(l.lane()) : Integer.MAX_VALUE)
                .thenComparing(DensityLane::total, Comparator.reverseOrder())
                .thenComparing(DensityLane::lane));

        OtherLane otherLane = otherValues == 0 ? null : new OtherLane(
                other.values().stream().mapToLong(b -> b.count).sum(), otherValues, toBuckets(other));
        return new DensityResponse(from, to, stepSeconds, q.lanesBy().wire(),
                q.colourBy() == null ? null : q.colourBy().wire(), result, otherLane);
    }

    private static List<DensityBucket> toBuckets(TreeMap<Long, Bucket> buckets) {
        List<DensityBucket> out = new ArrayList<>(buckets.size());
        buckets.forEach((t, b) -> out.add(new DensityBucket(t, b.count, Map.copyOf(b.byColour))));
        return out;
    }

    public static Instant floor(Instant t, long stepSeconds) {
        return Instant.ofEpochSecond(Math.floorDiv(t.getEpochSecond(), stepSeconds) * stepSeconds);
    }

    public static Instant ceil(Instant t, long stepSeconds) {
        Instant floored = floor(t, stepSeconds);
        return floored.equals(t) ? t : floored.plusSeconds(stepSeconds);
    }

    // ------------------------------------------------------------------ events

    public StreamEventPage events(StreamQuery q, int limit, String cursor, StreamFind find) {
        if (limit < 1 || limit > StreamLimits.MAX_EVENTS_PER_PAGE) {
            throw ValidationException.field("limit", "must be between 1 and " + StreamLimits.MAX_EVENTS_PER_PAGE);
        }
        StreamCursor after = cursor == null || cursor.isBlank() ? null : StreamCursor.decode(cursor);
        ResolvedSource src = catalog.resolve(q);
        List<String> findTypes = find != null && find.kind() == StreamFind.Kind.ENTITY && !src.isEntity()
                ? catalog.entityTypesForTopics(src.laneTopics()) : List.of();
        record Fetched(StreamEvent event, long timestampMicros) {}
        List<Fetched> rows = executor.query(sql.events(src, q, after, limit + 1, find, findTypes), rs -> {
            List<Fetched> out = new ArrayList<>();
            while (rs.next()) out.add(new Fetched(toEvent(rs, src), rs.getLong("ts_us")));
            return out;
        });
        boolean hasMore = rows.size() > limit;
        List<Fetched> page = hasMore ? rows.subList(0, limit) : rows;
        String next = null;
        if (hasMore) {
            Fetched last = page.get(page.size() - 1);
            next = new StreamCursor(last.timestampMicros(), last.event().topic(), last.event().partition(),
                    last.event().offset()).encode();
        }
        return new StreamEventPage(page.stream().map(Fetched::event).toList(), next, hasMore);
    }

    private StreamEvent toEvent(ResultSet rs, ResolvedSource src) throws SQLException {
        String topic = rs.getString("topic");
        int partition = rs.getInt("kafka_partition");
        long offset = rs.getLong("kafka_offset");
        Instant timestamp = fromMicros(rs.getLong("ts_us"));
        String key = rs.getString("key_text");
        StreamEntityRef entity;
        if (src.isEntity()) {
            entity = new StreamEntityRef(src.entity().type(), rs.getString("entity_id"));
        } else {
            List<CassetteRecord.Header> headers = TopicReplayService.mapHeaders(rs.getObject("headers"));
            entity = attributor.attribute(topic, partition, offset, timestamp, key, rs.getBytes("kafka_value"), headers);
        }
        return new StreamEvent(topic, partition, offset, timestamp, fromMicros(rs.getLong("ra_us")), key,
                rs.getString("message_type"), rs.getString("lane"), rs.getString("colour"), entity, rs.getString("preview"));
    }

    static Instant fromMicros(long micros) {
        return Instant.ofEpochSecond(Math.floorDiv(micros, 1_000_000L), Math.floorMod(micros, 1_000_000L) * 1_000L);
    }
}
```
Add to `StreamTimelineConfig` (imports `com.joxette.replay.MessageRouter`):
```java
    @Bean
    public EntityAttributor entityAttributor(MessageRouter router) {
        return new EntityAttributor(router);
    }

    @Bean
    public StreamService streamService(StreamCatalog catalog, StreamQueryExecutor executor, StreamSql sql,
                                       EntityAttributor attributor) {
        return new StreamService(catalog, executor, sql, attributor);
    }
```

- [ ] **Step 6: Run the tests.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service test -Dtest='StreamServiceTest,MessageRouterTest,TopicReplayService*Test'`
Expected: BUILD SUCCESS; every existing `MessageRouterTest` case still passes.

- [ ] **Step 7: Commit.**
```bash
git add joxette-service/src/main/java/com/joxette/timeline/DensityBucket.java \
        joxette-service/src/main/java/com/joxette/timeline/DensityLane.java \
        joxette-service/src/main/java/com/joxette/timeline/OtherLane.java \
        joxette-service/src/main/java/com/joxette/timeline/DensityResponse.java \
        joxette-service/src/main/java/com/joxette/timeline/StreamEntityRef.java \
        joxette-service/src/main/java/com/joxette/timeline/StreamEvent.java \
        joxette-service/src/main/java/com/joxette/timeline/StreamEventPage.java \
        joxette-service/src/main/java/com/joxette/timeline/EntityAttributor.java \
        joxette-service/src/main/java/com/joxette/timeline/StreamService.java \
        joxette-service/src/main/java/com/joxette/timeline/StreamTimelineConfig.java \
        joxette-service/src/main/java/com/joxette/replay/MessageRouter.java \
        joxette-service/src/main/java/com/joxette/replay/TopicReplayService.java \
        joxette-service/src/test/java/com/joxette/timeline/StreamServiceTest.java \
        joxette-service/src/test/java/com/joxette/replay/MessageRouterTest.java
git commit -m "Stream timeline: density folding, paged events with entity attribution, find

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---
### Task 6: Multiplexed follow: `LaneStatusHub`, `StreamFollowSession`, `StreamFollowService`

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/timeline/LaneStatusHub.java`, `StreamFollowSession.java`, `StreamFollowService.java`
- Modify: `joxette-service/src/main/java/com/joxette/timeline/StreamTimelineConfig.java` (bean)
- Test: `joxette-service/src/test/java/com/joxette/timeline/StreamFollowSessionTest.java`

**Interfaces:**
- Consumes: `CassetteRecordingBus.subscribeTopic(String)`, `subscribeEntity(String, String)`, `activeSubscriptionCount()`, `TopicSubscription.queue()`; `FollowSubscription.forTopic(TopicSubscription)`, `forEntity(EntitySubscription)`, `awaitNext(Duration)`, `onEmitted(R)`, `isOverflowed()`, `close()`; `ConfigEventBus.subscribeToTopicConfig/unsubscribeFromTopicConfig(ActorRef<TopicConfigChanged>)`; `TopicConfigChanged(String topic, String changeType)`; `JoxetteProperties.getReplay().getFollow().getMaxSubscriptions()/getHeartbeatSeconds()`; `ConflictException.followCapacityReached(int)`; `BackgroundTaskRegistry.submit`; `SseEventWriter` (Task 1); `EventValues`, `EntityAttributor`, `StreamCatalog`, `LaneStatus`, `StreamEvent` (Tasks 3–5).
- Produces:
  - `public class LaneStatusHub` (`@Component`) with `LaneStatusHub(ConfigEventBus bus, ActorSystem<Void> system)`, `@PostConstruct void start()`, `@PreDestroy void stop()`, `AutoCloseable register(Consumer<TopicConfigChanged> listener)`, package-private `void dispatch(TopicConfigChanged e)`.
  - `public final class StreamFollowSession implements AutoCloseable` with nested `interface Sink { void event(String name, String data) throws IOException; void comment(String text) throws IOException; void close(); static Sink sse(SseEventWriter w); }`, `record Feed<R>(FollowSubscription<R, ?> follow, Function<R, StreamEvent> mapper)`, constructor `StreamFollowSession(Sink sink, ObjectMapper json, List<Feed<?>> feeds, List<String> laneTopics, Supplier<Map<String, LaneStatus.State>> probe, Duration heartbeat, BackgroundTaskRegistry tasks)`, `void start(Map<String, LaneStatus.State> initial)`, `void onTopicConfig(TopicConfigChanged e)`, `void addCloseHook(Runnable hook)`, `boolean isClosed()`, `void close()`.
  - `public class StreamFollowService` with `StreamFollowService(StreamCatalog catalog, CassetteRecordingBus bus, LaneStatusHub hub, EntityAttributor attributor, JoxetteProperties properties, ObjectMapper json, BackgroundTaskRegistry tasks)`, `StreamFollowSession open(StreamQuery q, SseEventWriter writer)`, `static StreamEvent toEvent(CassetteRecord r, StreamQuery q, EntityAttributor attributor)`, `static StreamEvent toEvent(EntityRecord r, String entityType, StreamQuery q)`.
- SSE wire format: `event: event` / `data: <StreamEvent>`; `event: lane-status` / `data: {"topic":"…","state":"recording|paused|removed"}`; `event: unavailable` / `data: {"detail":"…"}`; `event: available` / `data: {}`; `: heartbeat`.

- [ ] **Step 1: Write the failing session tests.** `joxette-service/src/test/java/com/joxette/timeline/StreamFollowSessionTest.java`:
```java
package com.joxette.timeline;

import com.joxette.config.JoxetteProperties;
import com.joxette.config.events.TopicConfigChanged;
import com.joxette.lifecycle.BackgroundTaskRegistry;
import com.joxette.recording.CassetteRecordingBus;
import com.joxette.replay.CassetteRecord;
import com.joxette.replay.FollowSubscription;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class StreamFollowSessionTest {

    static final class RecordingSink implements StreamFollowSession.Sink {
        final List<String> lines = new CopyOnWriteArrayList<>();
        final AtomicBoolean closed = new AtomicBoolean();
        volatile boolean failing;

        @Override public void event(String name, String data) throws IOException {
            if (failing) throw new IOException("client gone");
            lines.add(name + "|" + data);
        }
        @Override public void comment(String text) throws IOException {
            if (failing) throw new IOException("client gone");
            lines.add(":" + text);
        }
        @Override public void close() { closed.set(true); }

        List<String> named(String name) {
            return lines.stream().filter(l -> l.startsWith(name + "|")).map(l -> l.substring(name.length() + 1)).toList();
        }
    }

    final ObjectMapper json = new ObjectMapper();
    BackgroundTaskRegistry tasks;
    CassetteRecordingBus bus;
    RecordingSink sink;
    final AtomicReference<RuntimeException> probeFailure = new AtomicReference<>();
    final Map<String, LaneStatus.State> probeStates = new HashMap<>(Map.of("a", LaneStatus.State.RECORDING, "b", LaneStatus.State.RECORDING));

    @BeforeEach
    void setUp() {
        tasks = new BackgroundTaskRegistry();
        tasks.start();
        bus = new CassetteRecordingBus(new JoxetteProperties());
        sink = new RecordingSink();
    }

    @AfterEach
    void tearDown() {
        tasks.stop();
    }

    static CassetteRecord record(String topic, int partition, long offset, String messageType, String json) {
        Instant ts = Instant.parse("2026-12-06T10:00:00Z").plusMillis(offset);
        return new CassetteRecord(topic, partition, offset, ts, ts.plusMillis(3), "k" + offset,
                Base64.getUrlEncoder().withoutPadding().encodeToString(json.getBytes(StandardCharsets.UTF_8)), List.of(), messageType);
    }

    StreamFollowSession open(StreamQuery q, CassetteRecordingBus.TopicSubscription... subs) {
        List<StreamFollowSession.Feed<?>> feeds = java.util.Arrays.stream(subs)
                .<StreamFollowSession.Feed<?>>map(s -> new StreamFollowSession.Feed<>(FollowSubscription.forTopic(s),
                        r -> StreamFollowService.toEvent(r, q, new EntityAttributor(null))))
                .toList();
        StreamFollowSession session = new StreamFollowSession(sink, json, feeds, List.of("a", "b"), () -> {
            RuntimeException e = probeFailure.get();
            if (e != null) throw e;
            return Map.copyOf(probeStates);
        }, Duration.ofMillis(100), tasks);
        session.start(Map.of("a", LaneStatus.State.RECORDING, "b", LaneStatus.State.PAUSED));
        return session;
    }

    @Test
    void multiplexesEventsFromEveryTopicAndAppliesHideFilters() {
        var a = bus.subscribeTopic("a");
        var b = bus.subscribeTopic("b");
        StreamQuery q = StreamQuery.forFollow("a,b", null, "messageType", "partition", new String[]{"hide:messageType:Noise"});
        try (StreamFollowSession session = open(q, a, b)) {
            a.queue().offer(record("a", 0, 1, "Created", "{}"));
            b.queue().offer(record("b", 2, 7, "Paid", "{\"x\":1}"));
            a.queue().offer(record("a", 0, 2, "Noise", "{}"));

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(sink.named("event")).hasSize(2));
            assertThat(sink.named("event")).anySatisfy(d -> assertThat(d).contains("\"topic\":\"a\"", "\"lane\":\"Created\"", "\"colour\":\"0\""))
                    .anySatisfy(d -> assertThat(d).contains("\"topic\":\"b\"", "\"offset\":7", "\"preview\":\"{\\\"x\\\":1}\""));
            assertThat(session.isClosed()).isFalse();
        }
        assertThat(bus.activeSubscriptionCount()).isZero();
        assertThat(sink.closed).isTrue();
    }

    @Test
    void sendsLaneStatusOnConnectAndOnEveryChange() {
        var a = bus.subscribeTopic("a");
        try (StreamFollowSession session = open(StreamQuery.forFollow("a,b", null, null, null, null), a)) {
            assertThat(sink.named("lane-status")).containsExactly(
                    "{\"topic\":\"a\",\"state\":\"recording\"}", "{\"topic\":\"b\",\"state\":\"paused\"}");
            session.onTopicConfig(new TopicConfigChanged("a", "paused"));
            session.onTopicConfig(new TopicConfigChanged("a", "paused"));      // no change: nothing sent
            session.onTopicConfig(new TopicConfigChanged("other", "deleted")); // not ours
            session.onTopicConfig(new TopicConfigChanged("b", "deleted"));
            assertThat(sink.named("lane-status")).containsExactly(
                    "{\"topic\":\"a\",\"state\":\"recording\"}", "{\"topic\":\"b\",\"state\":\"paused\"}",
                    "{\"topic\":\"a\",\"state\":\"paused\"}", "{\"topic\":\"b\",\"state\":\"removed\"}");
        }
    }

    @Test
    void reportsCatalogFailuresOnceAndRecovers() {
        var a = bus.subscribeTopic("a");
        try (StreamFollowSession session = open(StreamQuery.forFollow("a,b", null, null, null, null), a)) {
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(sink.lines).contains(":heartbeat"));
            probeFailure.set(new com.joxette.api.error.UpstreamUnavailableException("Database unavailable: boom"));
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(sink.named("unavailable")).hasSize(1));
            await().pollDelay(Duration.ofMillis(350)).atMost(Duration.ofSeconds(5))
                    .untilAsserted(() -> assertThat(sink.named("unavailable")).hasSize(1));   // once per outage
            assertThat(sink.named("unavailable").get(0)).contains("boom");

            probeStates.put("a", LaneStatus.State.REMOVED);
            probeFailure.set(null);
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                assertThat(sink.named("available")).containsExactly("{}");
                assertThat(sink.named("lane-status")).contains("{\"topic\":\"a\",\"state\":\"removed\"}");
            });
        }
    }

    @Test
    void aFailingClientClosesTheSessionAndItsSubscriptions() {
        var a = bus.subscribeTopic("a");
        StreamFollowSession session = open(StreamQuery.forFollow("a", null, null, null, null), a);
        AtomicBoolean hookRan = new AtomicBoolean();
        session.addCloseHook(() -> hookRan.set(true));
        sink.failing = true;
        a.queue().offer(record("a", 0, 1, null, "{}"));
        await().atMost(Duration.ofSeconds(5)).until(session::isClosed);
        assertThat(hookRan).isTrue();
        assertThat(bus.activeSubscriptionCount()).isZero();
        await().atMost(Duration.ofSeconds(5)).until(() -> tasks.getRunningTasks().isEmpty());
    }

    @Test
    void hubDispatchesToRegisteredListenersUntilUnregistered() throws Exception {
        LaneStatusHub hub = new LaneStatusHub(null, null);
        List<String> seen = new CopyOnWriteArrayList<>();
        AutoCloseable registration = hub.register(e -> seen.add(e.topic() + ":" + e.changeType()));
        hub.dispatch(new TopicConfigChanged("a", "paused"));
        registration.close();
        hub.dispatch(new TopicConfigChanged("a", "resumed"));
        assertThat(seen).containsExactly("a:paused");
    }
}
```

- [ ] **Step 2: Run it; it does not compile.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service test -Dtest=StreamFollowSessionTest`
Expected: compilation failure, `cannot find symbol: class StreamFollowSession`.

- [ ] **Step 3: Write `LaneStatusHub`.** `joxette-service/src/main/java/com/joxette/timeline/LaneStatusHub.java`:
```java
package com.joxette.timeline;

import com.joxette.config.events.ConfigEventBus;
import com.joxette.config.events.TopicConfigChanged;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.apache.pekko.actor.typed.ActorRef;
import org.apache.pekko.actor.typed.ActorSystem;
import org.apache.pekko.actor.typed.Props;
import org.apache.pekko.actor.typed.javadsl.Behaviors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

/**
 * Fans topic config events (cluster-wide, via {@link ConfigEventBus}) out to open follow
 * sessions, which turn {@code paused} / {@code resumed} / {@code deleted} into lane-status.
 * One adapter actor for the whole node.
 */
@Component
public class LaneStatusHub {

    private static final Logger log = LoggerFactory.getLogger(LaneStatusHub.class);

    private final ConfigEventBus bus;
    private final ActorSystem<Void> system;
    private final Set<Consumer<TopicConfigChanged>> listeners = ConcurrentHashMap.newKeySet();
    private volatile ActorRef<TopicConfigChanged> adapter;

    public LaneStatusHub(ConfigEventBus bus, ActorSystem<Void> system) {
        this.bus = bus;
        this.system = system;
    }

    @PostConstruct
    public void start() {
        if (system == null || bus == null) return;
        adapter = system.systemActorOf(
                Behaviors.receive(TopicConfigChanged.class)
                        .onAnyMessage(e -> {
                            dispatch(e);
                            return Behaviors.same();
                        })
                        .build(),
                "stream-lane-status-adapter", Props.empty());
        bus.subscribeToTopicConfig(adapter);
    }

    @PreDestroy
    public void stop() {
        ActorRef<TopicConfigChanged> a = adapter;
        if (a != null && bus != null) bus.unsubscribeFromTopicConfig(a);
    }

    public AutoCloseable register(Consumer<TopicConfigChanged> listener) {
        listeners.add(listener);
        return () -> listeners.remove(listener);
    }

    void dispatch(TopicConfigChanged e) {
        for (Consumer<TopicConfigChanged> l : listeners) {
            try {
                l.accept(e);
            } catch (RuntimeException ex) {
                log.debug("lane-status listener failed for {}: {}", e, ex.getMessage());
            }
        }
    }
}
```

- [ ] **Step 4: Write `StreamFollowSession`.** `joxette-service/src/main/java/com/joxette/timeline/StreamFollowSession.java`:
```java
package com.joxette.timeline;

import com.joxette.api.sse.SseEventWriter;
import com.joxette.config.events.TopicConfigChanged;
import com.joxette.lifecycle.BackgroundTaskRegistry;
import com.joxette.replay.FollowSubscription;
import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * One {@code /timeline/follow} connection. Each feed (one per topic, or one entity) gets a
 * virtual thread that awaits records on its own {@link FollowSubscription} cursor, maps them
 * and writes {@code event}. A probe thread sends heartbeats, reads the recorder states through
 * the catalog every heartbeat, and turns failures into one {@code unavailable} per outage and
 * {@code available} on recovery. Any write failure, or a subscription overflow, closes the
 * whole connection; the client reconnects and fills the gap with {@code GET /timeline/events}.
 */
public final class StreamFollowSession implements AutoCloseable {

    /** Where the session writes; never blocks. */
    public interface Sink {
        void event(String name, String data) throws IOException;
        void comment(String text) throws IOException;
        void close();

        static Sink sse(SseEventWriter writer) {
            return new Sink() {
                @Override public void event(String name, String data) throws IOException { writer.event(name, data); }
                @Override public void comment(String text) throws IOException { writer.comment(text); }
                @Override public void close() { writer.close(); }
            };
        }
    }

    /** A follow subscription and how its records become events (null = hidden by a filter). */
    public record Feed<R>(FollowSubscription<R, ?> follow, Function<R, StreamEvent> mapper) {}

    private static final Duration POLL = Duration.ofMillis(500);

    private final Sink sink;
    private final ObjectMapper json;
    private final List<Feed<?>> feeds;
    private final List<String> laneTopics;
    private final Supplier<Map<String, LaneStatus.State>> probe;
    private final Duration heartbeat;
    private final BackgroundTaskRegistry tasks;
    private final Map<String, LaneStatus.State> states = new ConcurrentHashMap<>();
    private final List<Runnable> closeHooks = new CopyOnWriteArrayList<>();
    private final List<BackgroundTaskRegistry.TaskHandle> handles = new CopyOnWriteArrayList<>();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final CountDownLatch closedLatch = new CountDownLatch(1);
    private volatile boolean unavailable;

    public StreamFollowSession(Sink sink, ObjectMapper json, List<Feed<?>> feeds, List<String> laneTopics,
                               Supplier<Map<String, LaneStatus.State>> probe, Duration heartbeat,
                               BackgroundTaskRegistry tasks) {
        this.sink = sink;
        this.json = json;
        this.feeds = List.copyOf(feeds);
        this.laneTopics = List.copyOf(laneTopics);
        this.probe = probe;
        this.heartbeat = heartbeat;
        this.tasks = tasks;
    }

    public void start(Map<String, LaneStatus.State> initial) {
        for (String topic : laneTopics) {
            LaneStatus.State state = initial.getOrDefault(topic, LaneStatus.State.RECORDING);
            states.put(topic, state);
            send("lane-status", new LaneStatus(topic, state));
        }
        for (Feed<?> feed : feeds) handles.add(tasks.submit("stream-follow-feed", () -> runFeed(feed)));
        handles.add(tasks.submit("stream-follow-probe", this::runProbe));
    }

    public void onTopicConfig(TopicConfigChanged e) {
        if (!states.containsKey(e.topic())) return;
        LaneStatus.State next = switch (e.changeType()) {
            case "paused" -> LaneStatus.State.PAUSED;
            case "resumed", "created" -> LaneStatus.State.RECORDING;
            case "deleted" -> LaneStatus.State.REMOVED;
            default -> null;
        };
        if (next != null) transition(e.topic(), next);
    }

    public void addCloseHook(Runnable hook) {
        closeHooks.add(hook);
        if (closed.get()) hook.run();
    }

    public boolean isClosed() {
        return closed.get();
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        closedLatch.countDown();
        for (Feed<?> feed : feeds) feed.follow().close();
        sink.close();
        for (Runnable hook : closeHooks) {
            try {
                hook.run();
            } catch (RuntimeException ignored) {
                // best effort
            }
        }
        for (BackgroundTaskRegistry.TaskHandle h : handles) {
            if (h.thread() != Thread.currentThread()) h.cancel();
        }
    }

    private <R> void runFeed(Feed<R> feed) {
        try {
            while (!closed.get()) {
                if (feed.follow().isOverflowed()) {
                    close();
                    return;
                }
                R next = feed.follow().awaitNext(POLL);
                if (next == null) continue;
                feed.follow().onEmitted(next);
                StreamEvent event = feed.mapper().apply(next);
                if (event != null) send("event", event);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException e) {
            close();
        }
    }

    private void runProbe() {
        try {
            while (!closedLatch.await(heartbeat.toMillis(), TimeUnit.MILLISECONDS)) {
                comment("heartbeat");
                Map<String, LaneStatus.State> now;
                try {
                    now = probe.get();
                } catch (RuntimeException e) {
                    if (!unavailable) {
                        unavailable = true;
                        send("unavailable", Map.of("detail", e.getMessage() == null ? "catalog read failed" : e.getMessage()));
                    }
                    continue;
                }
                if (unavailable) {
                    unavailable = false;
                    sendRaw("available", "{}");
                }
                for (String topic : new ArrayList<>(laneTopics)) {
                    LaneStatus.State s = now.get(topic);
                    if (s != null) transition(topic, s);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void transition(String topic, LaneStatus.State next) {
        LaneStatus.State previous = states.put(topic, next);
        if (previous != next) send("lane-status", new LaneStatus(topic, next));
    }

    private void send(String name, Object payload) {
        sendRaw(name, json.writeValueAsString(payload));
    }

    private void sendRaw(String name, String data) {
        if (closed.get()) return;
        try {
            sink.event(name, data);
        } catch (IOException e) {
            close();
        }
    }

    private void comment(String text) {
        if (closed.get()) return;
        try {
            sink.comment(text);
        } catch (IOException e) {
            close();
        }
    }
}
```

- [ ] **Step 5: Write `StreamFollowService`.** `joxette-service/src/main/java/com/joxette/timeline/StreamFollowService.java`:
```java
package com.joxette.timeline;

import com.joxette.api.error.ConflictException;
import com.joxette.api.sse.SseEventWriter;
import com.joxette.config.JoxetteProperties;
import com.joxette.lifecycle.BackgroundTaskRegistry;
import com.joxette.recording.CassetteRecordingBus;
import com.joxette.replay.CassetteRecord;
import com.joxette.replay.EntityRecord;
import com.joxette.replay.FollowSubscription;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

/** Opens {@code /timeline/follow} sessions on the recording bus. */
public class StreamFollowService {

    private final StreamCatalog catalog;
    private final CassetteRecordingBus bus;
    private final LaneStatusHub hub;
    private final EntityAttributor attributor;
    private final JoxetteProperties properties;
    private final ObjectMapper json;
    private final BackgroundTaskRegistry tasks;

    public StreamFollowService(StreamCatalog catalog, CassetteRecordingBus bus, LaneStatusHub hub,
                               EntityAttributor attributor, JoxetteProperties properties, ObjectMapper json,
                               BackgroundTaskRegistry tasks) {
        this.catalog = catalog;
        this.bus = bus;
        this.hub = hub;
        this.attributor = attributor;
        this.properties = properties;
        this.json = json;
        this.tasks = tasks;
    }

    public StreamFollowSession open(StreamQuery q, SseEventWriter writer) {
        ResolvedSource src = catalog.resolve(q);
        int needed = src.isEntity() ? 1 : src.topics().size();
        int max = properties.getReplay().getFollow().getMaxSubscriptions();
        if (bus.activeSubscriptionCount() + needed > max) throw ConflictException.followCapacityReached(max);

        List<StreamFollowSession.Feed<?>> feeds = new ArrayList<>();
        try {
            if (src.isEntity()) {
                String type = src.entity().type();
                FollowSubscription<EntityRecord, ?> follow = FollowSubscription.forEntity(bus.subscribeEntity(type, src.entity().id()));
                feeds.add(new StreamFollowSession.Feed<>(follow, r -> toEvent(r, type, q)));
            } else {
                for (ResolvedSource.TopicTable t : src.topics()) {
                    FollowSubscription<CassetteRecord, ?> follow = FollowSubscription.forTopic(bus.subscribeTopic(t.topic()));
                    feeds.add(new StreamFollowSession.Feed<>(follow, r -> toEvent(r, q, attributor)));
                }
            }
            List<String> laneTopics = src.laneTopics();
            StreamFollowSession session = new StreamFollowSession(StreamFollowSession.Sink.sse(writer), json, feeds, laneTopics,
                    () -> catalog.laneStates(laneTopics),
                    Duration.ofSeconds(properties.getReplay().getFollow().getHeartbeatSeconds()), tasks);
            AutoCloseable registration = hub.register(session::onTopicConfig);
            session.addCloseHook(() -> {
                try {
                    registration.close();
                } catch (Exception ignored) {
                    // removing from a set never fails
                }
            });
            session.start(catalog.laneStates(laneTopics));
            return session;
        } catch (RuntimeException e) {
            feeds.forEach(f -> f.follow().close());
            throw e;
        }
    }

    /** A bus record as a stream event, or null when a hide filter matches. */
    public static StreamEvent toEvent(CassetteRecord r, StreamQuery q, EntityAttributor attributor) {
        byte[] value = r.value() == null ? null : Base64.getUrlDecoder().decode(r.value());
        EventValues.Fields f = new EventValues.Fields(r.topic(), r.partition(), r.messageType(), r.key(), value, r.headers());
        if (!EventValues.passes(q.hideFilters(), f)) return null;
        StreamEntityRef entity = attributor == null ? null
                : attributor.attribute(r.topic(), r.partition(), r.offset(), r.timestamp(), r.key(), value, r.headers());
        return new StreamEvent(r.topic(), r.partition(), r.offset(), r.timestamp(), r.recordedAt(), r.key(), r.messageType(),
                EventValues.value(q.lanesBy(), f), q.colourBy() == null ? null : EventValues.value(q.colourBy(), f),
                entity, EventValues.preview(value));
    }

    public static StreamEvent toEvent(EntityRecord r, String entityType, StreamQuery q) {
        byte[] value = r.value() == null ? null : Base64.getUrlDecoder().decode(r.value());
        EventValues.Fields f = new EventValues.Fields(r.topic(), r.partition(), r.messageType(), r.key(), value, r.headers());
        if (!EventValues.passes(q.hideFilters(), f)) return null;
        return new StreamEvent(r.topic(), r.partition(), r.offset(), r.timestamp(), r.recordedAt(), r.key(), r.messageType(),
                EventValues.value(q.lanesBy(), f), q.colourBy() == null ? null : EventValues.value(q.colourBy(), f),
                new StreamEntityRef(entityType, r.entityId()), EventValues.preview(value));
    }
}
```
In the test, `new EntityAttributor(null)` makes `attribute(...)` hit a `NullPointerException` inside its `try`, which returns null, so test events have `entity: null`.

Add to `StreamTimelineConfig` (imports `com.joxette.config.JoxetteProperties`, `com.joxette.lifecycle.BackgroundTaskRegistry`, `com.joxette.recording.CassetteRecordingBus`, `tools.jackson.databind.ObjectMapper`):
```java
    @Bean
    public StreamFollowService streamFollowService(StreamCatalog catalog, CassetteRecordingBus bus, LaneStatusHub hub,
                                                   EntityAttributor attributor, JoxetteProperties properties,
                                                   ObjectMapper json, BackgroundTaskRegistry tasks) {
        return new StreamFollowService(catalog, bus, hub, attributor, properties, json, tasks);
    }
```

- [ ] **Step 6: Run the tests.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service test -Dtest=StreamFollowSessionTest`
Expected: BUILD SUCCESS (5 tests).

- [ ] **Step 7: Commit.**
```bash
git add joxette-service/src/main/java/com/joxette/timeline/LaneStatusHub.java \
        joxette-service/src/main/java/com/joxette/timeline/StreamFollowSession.java \
        joxette-service/src/main/java/com/joxette/timeline/StreamFollowService.java \
        joxette-service/src/main/java/com/joxette/timeline/StreamTimelineConfig.java \
        joxette-service/src/test/java/com/joxette/timeline/StreamFollowSessionTest.java
git commit -m "Stream timeline: multiplexed follow with lane-status and catalog health events

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---
### Task 7: `StreamTimelineController`: `GET /v1/timeline/density`, `/events`, `/follow`

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/timeline/StreamTimelineController.java`
- Test: `joxette-service/src/test/java/com/joxette/timeline/StreamTimelineControllerTest.java`

**Interfaces:**
- Consumes: `StreamQuery.of/forFollow`, `StreamFind.parse` (Task 2); `StreamService.density/events` (Task 5); `StreamFollowService.open` (Task 6); `SseEventWriter` (Task 1); `GlobalExceptionHandler`.
- Produces (paths are under the global `/v1` prefix from `WebConfig`):
  - `GET /timeline/density?topics|entity, lanesBy, colourBy, filter*, pinned*, from, to, step` → `DensityResponse`
  - `GET /timeline/events?topics|entity, lanesBy, colourBy, filter*, from, to, limit=2000, cursor, find` → `StreamEventPage`
  - `GET /timeline/follow?topics|entity, lanesBy, colourBy, filter*` → `text/event-stream`
  - `filter` and `pinned` are read with `HttpServletRequest#getParameterValues`, because a `List<String>` binding would split a single value on its commas.

- [ ] **Step 1: Write the failing controller test.** `joxette-service/src/test/java/com/joxette/timeline/StreamTimelineControllerTest.java`:
```java
package com.joxette.timeline;

import com.joxette.api.error.ConflictException;
import com.joxette.api.error.GlobalExceptionHandler;
import com.joxette.api.error.ResourceNotFoundException;
import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.lifecycle.BackgroundTaskRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class StreamTimelineControllerTest {

    static final Instant T0 = Instant.parse("2026-12-06T10:00:00Z");

    @Mock StreamService service;
    @Mock StreamFollowService follow;
    final BackgroundTaskRegistry registry = new BackgroundTaskRegistry();
    MockMvc mvc;

    @BeforeEach
    void setUp() {
        registry.start();
        mvc = MockMvcBuilders.standaloneSetup(new StreamTimelineController(service, follow, registry))
                .setControllerAdvice(new GlobalExceptionHandler())
                .build();
    }

    @AfterEach
    void tearDown() {
        registry.stop();
    }

    @Test
    void densityReturnsTheContractShape() throws Exception {
        when(service.density(any(), eq(60L))).thenReturn(new DensityResponse(T0, T0.plusSeconds(3600), 60, "topic", null,
                List.of(new DensityLane("orders", 3, false, List.of(new DensityBucket(T0.toEpochMilli(), 3, Map.of()))),
                        new DensityLane("ghost", 0, true, List.of())),
                null));

        mvc.perform(get("/timeline/density").param("topics", "orders,payments").param("lanesBy", "topic")
                        .param("from", "2026-12-06T10:00:00Z").param("to", "2026-12-06T11:00:00Z").param("step", "60")
                        .param("filter", "hide:json:$.note:a,b").param("pinned", "ghost").param("pinned", "x,y"))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$.from").value("2026-12-06T10:00:00Z"))
           .andExpect(jsonPath("$.stepSeconds").value(60))
           .andExpect(jsonPath("$.colourBy").value(nullValue()))
           .andExpect(jsonPath("$.other").value(nullValue()))
           .andExpect(jsonPath("$.lanes[0].lane").value("orders"))
           .andExpect(jsonPath("$.lanes[0].buckets[0].t").value(T0.toEpochMilli()))
           .andExpect(jsonPath("$.lanes[0].buckets[0].byColour").isMap())
           .andExpect(jsonPath("$.lanes[1].pinned").value(true));

        ArgumentCaptor<StreamQuery> q = ArgumentCaptor.forClass(StreamQuery.class);
        verify(service).density(q.capture(), eq(60L));
        assertThat(q.getValue().filters()).singleElement().satisfies(f -> assertThat(f.value()).isEqualTo("a,b"));
        assertThat(q.getValue().pinned()).containsExactly("ghost", "x,y");
    }

    @Test
    void eventsReturnsAPageWithExplicitNulls() throws Exception {
        when(service.events(any(), eq(2000), eq(null), eq(null))).thenReturn(new StreamEventPage(List.of(
                new StreamEvent("orders", 1, 42, T0, T0.plusMillis(5), "k", null, "1", null, null, "{}")), null, false));

        mvc.perform(get("/timeline/events").param("topics", "orders")
                        .param("from", "2026-12-06T10:00:00Z").param("to", "2026-12-06T11:00:00Z"))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$.events[0].offset").value(42))
           .andExpect(jsonPath("$.events[0].timestamp").value("2026-12-06T10:00:00Z"))
           .andExpect(jsonPath("$.events[0].entity").value(nullValue()))
           .andExpect(jsonPath("$.events[0].colour").value(nullValue()))
           .andExpect(jsonPath("$.cursor").value(nullValue()))
           .andExpect(jsonPath("$.hasMore").value(false));
    }

    @Test
    void eventsPassesLimitCursorAndFind() throws Exception {
        when(service.events(any(), anyInt(), any(), any())).thenReturn(new StreamEventPage(List.of(), null, false));
        mvc.perform(get("/timeline/events").param("entity", "order:o-1").param("limit", "50").param("cursor", "abc")
                        .param("find", "json:$.status:PAID")
                        .param("from", "2026-12-06T10:00:00Z").param("to", "2026-12-06T11:00:00Z"))
           .andExpect(status().isOk());
        verify(service).events(any(), eq(50), eq("abc"), eq(new StreamFind(StreamFind.Kind.JSON, "$.status", "PAID")));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', nullValues = "NULL", value = {
            "NULL   | NULL    | NULL                | 2026-12-06T10:00:00Z | 2026-12-06T11:00:00Z",
            "orders | order:1 | NULL                | 2026-12-06T10:00:00Z | 2026-12-06T11:00:00Z",
            "orders | NULL    | offset              | 2026-12-06T10:00:00Z | 2026-12-06T11:00:00Z",
            "orders | NULL    | json:$.a;DROP TABLE | 2026-12-06T10:00:00Z | 2026-12-06T11:00:00Z",
            "orders | NULL    | header:a:b          | 2026-12-06T10:00:00Z | 2026-12-06T11:00:00Z",
            "orders | NULL    | NULL                | 2026-12-06T11:00:00Z | 2026-12-06T10:00:00Z",
    })
    void invalidRequestsAre400Validation(String topics, String entity, String lanesBy, String from, String to) throws Exception {
        var req = get("/timeline/density").param("from", from).param("to", to).param("step", "60");
        if (topics != null) req.param("topics", topics);
        if (entity != null) req.param("entity", entity);
        if (lanesBy != null) req.param("lanesBy", lanesBy);
        mvc.perform(req)
           .andExpect(status().isBadRequest())
           .andExpect(jsonPath("$.errorCode").value("ERR_VALIDATION"));
    }

    @Test
    void notFoundAndUnavailableAreRenderedByTheHandler() throws Exception {
        when(service.density(any(), anyLong())).thenThrow(ResourceNotFoundException.topic("nope"));
        mvc.perform(get("/timeline/density").param("topics", "nope")
                        .param("from", "2026-12-06T10:00:00Z").param("to", "2026-12-06T11:00:00Z").param("step", "60"))
           .andExpect(status().isNotFound())
           .andExpect(jsonPath("$.errorCode").value("ERR_NOT_FOUND"));

        when(service.events(any(), anyInt(), any(), any()))
                .thenThrow(UpstreamUnavailableException.database("stream query timed out after 10000 ms", null));
        mvc.perform(get("/timeline/events").param("topics", "orders")
                        .param("from", "2026-12-06T10:00:00Z").param("to", "2026-12-06T11:00:00Z"))
           .andExpect(status().isServiceUnavailable())
           .andExpect(jsonPath("$.errorCode").value("ERR_UPSTREAM_UNAVAILABLE"));
    }

    @Test
    void followStartsAnSseStream() throws Exception {
        when(follow.open(any(), any())).thenReturn(new StreamFollowSession(new StreamFollowSession.Sink() {
            @Override public void event(String name, String data) { }
            @Override public void comment(String text) { }
            @Override public void close() { }
        }, new tools.jackson.databind.ObjectMapper(), List.of(), List.of(), Map::of, java.time.Duration.ofSeconds(15), registry));
        mvc.perform(get("/timeline/follow").param("topics", "a,b").param("lanesBy", "topic"))
           .andExpect(request().asyncStarted());
    }

    @Test
    void followCapacityIs409() throws Exception {
        when(follow.open(any(), any())).thenThrow(ConflictException.followCapacityReached(64));
        mvc.perform(get("/timeline/follow").param("topics", "a"))
           .andExpect(status().isConflict())
           .andExpect(jsonPath("$.errorCode").value("ERR_CONFLICT"));
    }
}
```

- [ ] **Step 2: Run it; it does not compile.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service test -Dtest=StreamTimelineControllerTest`
Expected: compilation failure, `cannot find symbol: class StreamTimelineController`.

- [ ] **Step 3: Write the controller.** `joxette-service/src/main/java/com/joxette/timeline/StreamTimelineController.java`:
```java
package com.joxette.timeline;

import com.joxette.api.error.UpstreamUnavailableException;
import com.joxette.api.sse.SseEventWriter;
import com.joxette.lifecycle.BackgroundTaskRegistry;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.Parameters;
import io.swagger.v3.oas.annotations.enums.ParameterIn;
import io.swagger.v3.oas.annotations.media.ArraySchema;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.time.Instant;

@Tag(name = "Stream Timeline", description = "Density, events and live follow over recorded topics or one entity, "
        + "for the unified stream timeline. Reads the cassettes on a duplicated connection with a 10 s timeout.")
@RestController
@RequestMapping("/timeline")
public class StreamTimelineController {

    private final StreamService service;
    private final StreamFollowService follow;
    private final BackgroundTaskRegistry tasks;

    public StreamTimelineController(StreamService service, StreamFollowService follow, BackgroundTaskRegistry tasks) {
        this.service = service;
        this.follow = follow;
        this.tasks = tasks;
    }

    @Operation(summary = "Event counts per lane, colour and bucket",
            description = "Top 50 lanes by count (pinned first) plus an `other` lane. step >= 1 s; at most 2000 buckets (400 otherwise). "
                    + "Bucket t is epoch milliseconds; empty buckets are omitted.")
    @Parameters({
            @Parameter(in = ParameterIn.QUERY, name = "filter", description = "Repeatable <dim|hide>:<key>:<value>; only hide applies",
                    array = @ArraySchema(schema = @Schema(type = "string"))),
            @Parameter(in = ParameterIn.QUERY, name = "pinned", description = "Repeatable lane value that is always returned",
                    array = @ArraySchema(schema = @Schema(type = "string")))
    })
    @GetMapping("/density")
    public DensityResponse density(
            @Parameter(description = "Comma-separated recorded topics (1-20)") @RequestParam(required = false) String topics,
            @Parameter(description = "<entityType>:<entityId>") @RequestParam(required = false) String entity,
            @Parameter(description = "topic | partition | messageType | header:<key> | json:<path>") @RequestParam(required = false) String lanesBy,
            @Parameter(description = "Same dimensions as lanesBy; optional") @RequestParam(required = false) String colourBy,
            @RequestParam Instant from,
            @RequestParam Instant to,
            @Parameter(description = "Bucket width in seconds (>= 1)") @RequestParam long step,
            HttpServletRequest request) {
        StreamQuery q = StreamQuery.of(topics, entity, lanesBy, colourBy,
                request.getParameterValues("filter"), request.getParameterValues("pinned"), from, to);
        return service.density(q, step);
    }

    @Operation(summary = "Events in time order, paged",
            description = "At most 2000 per page; pass cursor back for the next page. find = key:<v> | entity:<id> | text:<v> | json:<path>:<v>.")
    @Parameter(in = ParameterIn.QUERY, name = "filter", description = "Repeatable <dim|hide>:<key>:<value>; only hide applies",
            array = @ArraySchema(schema = @Schema(type = "string")))
    @GetMapping("/events")
    public StreamEventPage events(
            @RequestParam(required = false) String topics,
            @RequestParam(required = false) String entity,
            @RequestParam(required = false) String lanesBy,
            @RequestParam(required = false) String colourBy,
            @RequestParam Instant from,
            @RequestParam Instant to,
            @RequestParam(defaultValue = "2000") int limit,
            @RequestParam(required = false) String cursor,
            @RequestParam(required = false) String find,
            HttpServletRequest request) {
        StreamQuery q = StreamQuery.of(topics, entity, lanesBy, colourBy, request.getParameterValues("filter"), null, from, to);
        return service.events(q, limit, cursor, StreamFind.parse(find));
    }

    @Operation(summary = "Live events for every lane of a source (SSE)",
            description = "event: event (StreamEvent), event: lane-status ({topic, state}), event: unavailable ({detail}), "
                    + "event: available ({}); heartbeats are comments. Starts at the moment of connection; fill gaps with /timeline/events.")
    @Parameter(in = ParameterIn.QUERY, name = "filter", description = "Repeatable <dim|hide>:<key>:<value>; only hide applies",
            array = @ArraySchema(schema = @Schema(type = "string")))
    @GetMapping(value = "/follow", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter follow(
            @RequestParam(required = false) String topics,
            @RequestParam(required = false) String entity,
            @RequestParam(required = false) String lanesBy,
            @RequestParam(required = false) String colourBy,
            HttpServletRequest request) {
        StreamQuery q = StreamQuery.forFollow(topics, entity, lanesBy, colourBy, request.getParameterValues("filter"));
        SseEmitter emitter = new SseEmitter(0L);
        SseEventWriter writer = new SseEventWriter(emitter, tasks, "stream-follow-writer",
                () -> new UpstreamUnavailableException("live streams are shutting down"));
        StreamFollowSession session;
        try {
            session = follow.open(q, writer);
        } catch (RuntimeException e) {
            writer.close();
            throw e;
        }
        emitter.onCompletion(session::close);
        emitter.onTimeout(session::close);
        emitter.onError(t -> session.close());
        return emitter;
    }
}
```

- [ ] **Step 4: Run the test.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service test -Dtest='StreamTimelineControllerTest,StreamControllerTest'`
Expected: BUILD SUCCESS. The existing `StreamControllerTest` (saved stream definitions) is unaffected, if present.

- [ ] **Step 5: Commit.**
```bash
git add joxette-service/src/main/java/com/joxette/timeline/StreamTimelineController.java \
        joxette-service/src/test/java/com/joxette/timeline/StreamTimelineControllerTest.java
git commit -m "Stream timeline: GET /v1/timeline/density, /events and /follow

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---
### Task 8: Integration tests against real DuckLake and Kafka

**Files:**
- Create: `joxette-service/src/test/java/com/joxette/it/StreamTimelineIT.java`, `joxette-service/src/test/java/com/joxette/it/StreamFollowIT.java`

**Interfaces:**
- Consumes: the full service under `@SpringBootTest(webEnvironment = RANDOM_PORT)`, `@ActiveProfiles("it")` (in-memory DuckLake catalog, `batch-size: 10`, `batch-timeout-ms: 100`), `KafkaContainer("apache/kafka-native:4.0.2")`, `POST /v1/topics`, `POST /v1/entities`, `POST /v1/entities/{type}/sources`, `POST /v1/topics/{topic}/pause`, `DuckDBTestSupport.countRows`.
- Produces: no production interfaces.

- [ ] **Step 1: Write the density and events IT.** `joxette-service/src/test/java/com/joxette/it/StreamTimelineIT.java`:
```java
package com.joxette.it;

import com.joxette.support.DuckDBTestSupport;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;
import org.springframework.web.util.UriComponentsBuilder;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.JsonNode;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("it")
@Testcontainers
class StreamTimelineIT {

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("apache/kafka-native:4.0.2"));

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("joxette.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    static final String ORDERS = "stl.orders";
    static final String PAYMENTS = "stl.payments";
    static final String ENTITY = "stlorder";
    static boolean seeded;
    static Instant from;
    static Instant to;

    @LocalServerPort int port;
    @Autowired Connection duckDB;
    RestClient http;

    @BeforeEach
    void seed() throws Exception {
        http = RestClient.create();
        if (seeded) return;
        createKafkaTopic(ORDERS, 2);
        createKafkaTopic(PAYMENTS, 1);
        post("/v1/topics", Map.of("topic", ORDERS, "mode", "both", "startFrom", "earliest"));
        post("/v1/topics", Map.of("topic", PAYMENTS, "mode", "general", "startFrom", "earliest"));
        post("/v1/entities", Map.of("type", ENTITY, "buckets", 256));
        post("/v1/entities/" + ENTITY + "/sources", Map.of("topic", ORDERS, "mode", "both",
                "matchers", List.of(Map.of("messageType", "order", "idSource", "value", "idExpression", "$.order_id"))));

        from = Instant.now().minusSeconds(600);
        try (KafkaProducer<String, byte[]> producer = newProducer()) {
            for (int i = 0; i < 6; i++) {
                String id = "o-" + (i % 3 + 1);
                var rec = new ProducerRecord<>(ORDERS, i % 2, id, b("{\"order_id\":\"" + id + "\",\"n\":" + i + "}"));
                rec.headers().add(new RecordHeader("__TypeId__", b(i < 3 ? "OrderCreated" : "OrderPaid")));
                producer.send(rec).get(5, TimeUnit.SECONDS);
            }
            for (int seq = 0; seq < 55; seq++) {
                producer.send(new ProducerRecord<>(PAYMENTS, 0, "p" + seq, b("{\"seq\":" + seq + "}"))).get(5, TimeUnit.SECONDS);
            }
        }
        to = Instant.now().plusSeconds(600);
        await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
            assertThat(DuckDBTestSupport.countRows(duckDB, "lake.main.general_stl_orders")).isGreaterThanOrEqualTo(6);
            assertThat(DuckDBTestSupport.countRows(duckDB, "lake.main.general_stl_payments")).isGreaterThanOrEqualTo(55);
            assertThat(DuckDBTestSupport.countRows(duckDB, "lake.main.entity_" + ENTITY)).isGreaterThanOrEqualTo(6);
        });
        seeded = true;
    }

    @Test
    void densityCountsPerLaneAndColour() {
        JsonNode d = get("/v1/timeline/density", Map.of("topics", List.of(ORDERS + "," + PAYMENTS), "lanesBy", List.of("topic"),
                "colourBy", List.of("header:__TypeId__"), "step", List.of("60")));

        assertThat(d.get("stepSeconds").asLong()).isEqualTo(60);
        Map<String, Long> totals = new HashMap<>();
        long created = 0;
        for (JsonNode lane : d.get("lanes")) {
            totals.put(lane.get("lane").asText(), lane.get("total").asLong());
            for (JsonNode bucket : lane.get("buckets")) {
                assertThat(bucket.get("t").asLong() % 60_000).isZero();
                JsonNode c = bucket.get("byColour").get("OrderCreated");
                if (c != null) created += c.asLong();
            }
        }
        assertThat(totals).isEqualTo(Map.of(ORDERS, 6L, PAYMENTS, 55L));
        assertThat(created).isEqualTo(3);
        assertThat(d.get("other").isNull()).isTrue();
    }

    @Test
    void foldsBeyondFiftyLanesAndKeepsPinnedOnes() {
        JsonNode d = get("/v1/timeline/density", Map.of("topics", List.of(PAYMENTS), "lanesBy", List.of("json:$.seq"),
                "pinned", List.of("never-seen"), "step", List.of("600")));

        assertThat(d.get("lanes")).hasSize(50);
        assertThat(d.get("lanes").get(0).get("lane").asText()).isEqualTo("never-seen");
        assertThat(d.get("lanes").get(0).get("total").asLong()).isZero();
        assertThat(d.get("other").get("values").asLong()).isEqualTo(6);   // 55 values, 49 kept beside the pin
        assertThat(d.get("other").get("total").asLong()).isEqualTo(6);
    }

    @Test
    void hideFiltersApplyOnTheServer() {
        JsonNode d = get("/v1/timeline/density", Map.of("topics", List.of(ORDERS + "," + PAYMENTS), "lanesBy", List.of("topic"),
                "filter", List.of("hide:topic:" + PAYMENTS, "dim:topic:" + ORDERS), "step", List.of("60")));
        List<String> lanes = new ArrayList<>();
        d.get("lanes").forEach(l -> lanes.add(l.get("lane").asText()));
        assertThat(lanes).containsExactly(ORDERS);
    }

    @Test
    void pagesEventsWithACursorAndAttributesEntities() {
        List<JsonNode> events = new ArrayList<>();
        String cursor = null;
        do {
            Map<String, List<String>> params = new HashMap<>(Map.of("topics", List.of(ORDERS + "," + PAYMENTS), "limit", List.of("7")));
            if (cursor != null) params.put("cursor", List.of(cursor));
            JsonNode page = get("/v1/timeline/events", params);
            page.get("events").forEach(events::add);
            cursor = page.get("cursor").isNull() ? null : page.get("cursor").asText();
            assertThat(page.get("hasMore").asBoolean()).isEqualTo(cursor != null);
        } while (cursor != null);

        assertThat(events).hasSize(61);
        for (int i = 1; i < events.size(); i++) {
            assertThat(Instant.parse(events.get(i).get("timestamp").asText()))
                    .isAfterOrEqualTo(Instant.parse(events.get(i - 1).get("timestamp").asText()));
        }
        JsonNode order = events.stream().filter(e -> e.get("topic").asText().equals(ORDERS)).findFirst().orElseThrow();
        assertThat(order.get("entity").get("type").asText()).isEqualTo(ENTITY);
        assertThat(order.get("entity").get("id").asText()).startsWith("o-");
        assertThat(order.get("preview").asText()).contains("order_id");
        JsonNode payment = events.stream().filter(e -> e.get("topic").asText().equals(PAYMENTS)).findFirst().orElseThrow();
        assertThat(payment.get("entity").isNull()).isTrue();
    }

    @Test
    void readsAnEntitySource() {
        JsonNode page = get("/v1/timeline/events", Map.of("entity", List.of(ENTITY + ":o-1")));
        assertThat(page.get("events")).hasSize(2);
        page.get("events").forEach(e -> {
            assertThat(e.get("lane").asText()).isEqualTo(ORDERS);
            assertThat(e.get("entity").get("id").asText()).isEqualTo("o-1");
        });
        JsonNode found = get("/v1/timeline/events", Map.of("topics", List.of(ORDERS), "find", List.of("entity:o-2")));
        assertThat(found.get("events")).hasSize(2);
    }

    @Test
    void rejectsUnknownTopicsAndBadPaths() {
        assertThatThrownBy(() -> get("/v1/timeline/density", Map.of("topics", List.of("stl.nope"), "step", List.of("60"))))
                .isInstanceOf(HttpClientErrorException.NotFound.class);
        assertThatThrownBy(() -> get("/v1/timeline/density", Map.of("topics", List.of(ORDERS),
                "lanesBy", List.of("json:$.a') OR 1=1 --"), "step", List.of("60"))))
                .isInstanceOf(HttpClientErrorException.BadRequest.class)
                .hasMessageContaining("ERR_VALIDATION");
        // a day at a 1 s step is 86,400 buckets: more than 2,000 is a 400, not a clamp
        UriComponentsBuilder day = UriComponentsBuilder.fromUriString("http://localhost:" + port + "/v1/timeline/density")
                .queryParam("topics", ORDERS).queryParam("step", "1")
                .queryParam("from", from.toString()).queryParam("to", from.plusSeconds(86_400).toString());
        assertThatThrownBy(() -> http.get().uri(day.encode().build().toUri()).retrieve().body(JsonNode.class))
                .isInstanceOf(HttpClientErrorException.BadRequest.class)
                .hasMessageContaining("2000");
    }

    // ------------------------------------------------------------------ helpers

    JsonNode get(String path, Map<String, List<String>> params) {
        UriComponentsBuilder b = UriComponentsBuilder.fromUriString("http://localhost:" + port + path)
                .queryParam("from", from.toString()).queryParam("to", to.toString());
        params.forEach((k, vs) -> vs.forEach(v -> b.queryParam(k, v)));
        return http.get().uri(b.encode().build().toUri()).retrieve().body(JsonNode.class);
    }

    void post(String path, Object body) {
        try {
            http.post().uri("http://localhost:" + port + path).body(body).retrieve().toBodilessEntity();
        } catch (HttpClientErrorException.Conflict ignored) {
            // already registered by an earlier run in the same context
        }
    }

    static void createKafkaTopic(String topic, int partitions) throws Exception {
        try (AdminClient admin = AdminClient.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1))).all().get(10, TimeUnit.SECONDS);
        }
    }

    static KafkaProducer<String, byte[]> newProducer() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        return new KafkaProducer<>(props);
    }

    static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
```
`foldsBeyondFiftyLanesAndKeepsPinnedOnes`: 55 distinct `$.seq` values, one event each, plus one pin with no events: the pin takes one of the 50 slots, 49 values (ties broken by lane value) take the rest, and 6 values are folded into `other`.

- [ ] **Step 2: Write the follow IT.** `joxette-service/src/test/java/com/joxette/it/StreamFollowIT.java`:
```java
package com.joxette.it;

import com.joxette.support.DuckDBTestSupport;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.client.RestClient;
import org.springframework.web.util.UriComponentsBuilder;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("it")
@Testcontainers
class StreamFollowIT {

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("apache/kafka-native:4.0.2"));

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("joxette.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("joxette.replay.follow.heartbeat-seconds", () -> "1");
    }

    static final String A = "stf.a";
    static final String B = "stf.b";
    final ObjectMapper json = new ObjectMapper();

    @LocalServerPort int port;
    @Autowired Connection duckDB;

    /** One SSE connection; collects (event name, data) pairs on a virtual thread. */
    final class Sse implements AutoCloseable {
        final HttpClient client = HttpClient.newHttpClient();
        final List<Map.Entry<String, JsonNode>> events = new CopyOnWriteArrayList<>();

        Sse(String query) {
            HttpRequest req = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/v1/timeline/follow?" + query))
                    .header("Accept", "text/event-stream").build();
            Thread.ofVirtual().start(() -> {
                try {
                    HttpResponse<java.util.stream.Stream<String>> res = client.send(req, HttpResponse.BodyHandlers.ofLines());
                    String[] name = {"message"};
                    res.body().forEach(line -> {
                        if (line.startsWith("event:")) name[0] = line.substring(6).trim();
                        else if (line.startsWith("data:")) events.add(Map.entry(name[0], json.readTree(line.substring(5).trim())));
                        else if (line.isEmpty()) name[0] = "message";
                    });
                } catch (Exception ignored) {
                    // closed by the test
                }
            });
        }

        List<JsonNode> named(String name) {
            return events.stream().filter(e -> e.getKey().equals(name)).map(Map.Entry::getValue).toList();
        }

        @Override
        public void close() {
            client.shutdownNow();
        }
    }

    @Test
    void oneConnectionCarriesBothTopicsLaneStatusAndTheGapIsFilledAfterReconnect() throws Exception {
        createKafkaTopic(A);
        createKafkaTopic(B);
        RestClient http = RestClient.create();
        String base = "http://localhost:" + port;
        http.post().uri(base + "/v1/topics").body(Map.of("topic", A, "mode", "general", "startFrom", "earliest")).retrieve().toBodilessEntity();
        http.post().uri(base + "/v1/topics").body(Map.of("topic", B, "mode", "general", "startFrom", "earliest")).retrieve().toBodilessEntity();
        try (var producer = newProducer()) {
            producer.send(new ProducerRecord<>(A, "warm", b("{}"))).get(5, TimeUnit.SECONDS);
            producer.send(new ProducerRecord<>(B, "warm", b("{}"))).get(5, TimeUnit.SECONDS);
        }
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            assertThat(DuckDBTestSupport.countRows(duckDB, "lake.main.general_stf_a")).isGreaterThanOrEqualTo(1);
            assertThat(DuckDBTestSupport.countRows(duckDB, "lake.main.general_stf_b")).isGreaterThanOrEqualTo(1);
        });

        Instant lastSeen;
        try (Sse sse = new Sse("topics=" + A + "," + B + "&lanesBy=topic")) {
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(sse.named("lane-status"))
                    .extracting(n -> n.get("topic").asText() + ":" + n.get("state").asText())
                    .contains(A + ":recording", B + ":recording"));

            try (var producer = newProducer()) {
                producer.send(new ProducerRecord<>(A, "a1", b("{\"n\":1}"))).get(5, TimeUnit.SECONDS);
                producer.send(new ProducerRecord<>(B, "b1", b("{\"n\":2}"))).get(5, TimeUnit.SECONDS);
            }
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(sse.named("event"))
                    .extracting(e -> e.get("lane").asText()).contains(A, B));

            http.post().uri(base + "/v1/topics/" + A + "/pause").retrieve().toBodilessEntity();
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(sse.named("lane-status"))
                    .extracting(n -> n.get("topic").asText() + ":" + n.get("state").asText())
                    .contains(A + ":paused"));

            lastSeen = sse.named("event").stream().map(e -> Instant.parse(e.get("timestamp").asText()))
                    .max(Instant::compareTo).orElseThrow();
        }

        // disconnected: these two are missed by the stream
        try (var producer = newProducer()) {
            producer.send(new ProducerRecord<>(B, "gap1", b("{\"gap\":1}"))).get(5, TimeUnit.SECONDS);
            producer.send(new ProducerRecord<>(B, "gap2", b("{\"gap\":2}"))).get(5, TimeUnit.SECONDS);
        }
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(DuckDBTestSupport.countRows(duckDB, "lake.main.general_stf_b")).isGreaterThanOrEqualTo(4));

        try (Sse again = new Sse("topics=" + A + "," + B + "&lanesBy=topic")) {
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(again.named("lane-status"))
                    .extracting(n -> n.get("topic").asText() + ":" + n.get("state").asText())
                    .contains(A + ":paused", B + ":recording"));
            // the client's gap fill: GET /events from the last event it saw
            URI uri = UriComponentsBuilder.fromUriString(base + "/v1/timeline/events")
                    .queryParam("topics", A + "," + B)
                    .queryParam("from", lastSeen.toString())
                    .queryParam("to", Instant.now().plusSeconds(60).toString())
                    .encode().build().toUri();
            JsonNode page = http.get().uri(uri).retrieve().body(JsonNode.class);
            assertThat(page.get("events")).extracting(e -> e.get("key").asText()).contains("gap1", "gap2");
        }
    }

    static void createKafkaTopic(String topic) throws Exception {
        try (AdminClient admin = AdminClient.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(10, TimeUnit.SECONDS);
        }
    }

    static KafkaProducer<String, byte[]> newProducer() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        return new KafkaProducer<>(props);
    }

    static byte[] b(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
```

- [ ] **Step 3: Run the ITs; they must pass against the code from Tasks 1–7.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am verify -Dit.test='StreamTimelineIT,StreamFollowIT' -Dtest=NoUnitTests -Dsurefire.failIfNoSpecifiedTests=false`
Expected: BUILD SUCCESS, both ITs green. A failure here is a defect in Tasks 1–7 (or in an assumption about the recorder's timing); fix the production code, not the assertion, unless the assertion contradicts the Global Constraints.

- [ ] **Step 4: Commit.**
```bash
git add joxette-service/src/test/java/com/joxette/it/StreamTimelineIT.java \
        joxette-service/src/test/java/com/joxette/it/StreamFollowIT.java
git commit -m "Stream timeline: ITs for density, events, entity source and multiplexed follow

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---
### Task 9: OpenAPI contract, docs and full verification

**Files:**
- Modify: `docs/openapi.json` (regenerated), `CLAUDE.md`
- Create: `docs/stream-timeline.md`

**Interfaces:**
- Consumes: everything above.
- Produces: the committed API contract that the UI plan's `ui/src/api/streamTimeline.ts` is checked against.

- [ ] **Step 1: Regenerate the OpenAPI document.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-service -am test -Dtest=SpringDocIT -Dsurefire.failIfNoSpecifiedTests=false && git diff --stat docs/openapi.json`
Expected: `docs/openapi.json` changes. `grep -c '"/v1/timeline/density"\|"/v1/timeline/events"\|"/v1/timeline/follow"' docs/openapi.json` prints `3`; the schemas `DensityResponse`, `DensityLane`, `DensityBucket`, `OtherLane`, `StreamEvent`, `StreamEntityRef`, `StreamEventPage` and `LaneStatus` are present; `jq '.components.schemas.DensityBucket.properties.t.type' docs/openapi.json` prints `"integer"`. The existing `/v1/streams/{id}` paths are unchanged (`git diff docs/openapi.json | grep -c '"/v1/streams/{id}"'` prints `0`).

- [ ] **Step 2: Check the operator contract test.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q -pl joxette-operator -am test -Dtest=OpenApiContractTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: BUILD SUCCESS. Only paths were added.

- [ ] **Step 3: Write the runbook.** `docs/stream-timeline.md`:
````markdown
# Stream timeline API

Read API behind the UI's unified stream timeline (`/stream`, `/topics/<t>/timeline`, `/entities/<type>/<id>/timeline`).
It reads only the general cassette tables and the entity tables, on a fresh `duplicate()` of the
`streamsDuckDbConnection` bean per query (never the shared connection), at most 8 queries at once,
each bounded by 10 s (`SET http_timeout = 10` plus a `Future.get` bound). A timeout or catalog
failure is a 503 `ERR_UPSTREAM_UNAVAILABLE`.

| Endpoint | Notes |
|---|---|
| `GET /v1/timeline/density` | `step` ≥ 1 s, ≤ 2000 buckets (else 400). Top 50 lanes (pins take slots first), the rest in `other {total, values, buckets}`. Bucket `t` is epoch ms; empty buckets omitted. |
| `GET /v1/timeline/events` | Time order `(timestamp, topic, partition, offset)`, ≤ 2000 per page, signed `cursor`, de-duplicated by `(topic, partition, offset)`. `find=key:… \| entity:… \| text:… \| json:<path>:…`. |
| `GET /v1/timeline/follow` | SSE: `event`, `lane-status {topic, state}`, `unavailable {detail}`, `available {}`, `: heartbeat`. One bus subscription per topic (counts towards `joxette.replay.follow.max-subscriptions`). Starts at connect; clients fill gaps with `/events`. |

Common parameters: `topics=a,b` (1–20 recorded topics, not `entity_only`) **or** `entity=<type>:<id>`;
`lanesBy` / `colourBy` = `topic | partition | messageType | header:<key> | json:<path>`;
repeatable `filter=<dim|hide>:<key>:<value>` (key also `key` and `topic`; only `hide` applies on the server);
repeatable `pinned=<lane value>`; `from`, `to` ISO-8601. A NULL dimension value is the lane `(none)`.

```bash
curl -s "localhost:8080/v1/timeline/density?topics=feed.betgenius.fixture.v1&lanesBy=partition&colourBy=header:__TypeId__&from=$(date -u -v-1H +%FT%TZ)&to=$(date -u +%FT%TZ)&step=60" | jq '.lanes[] | {lane, total}'
curl -N "localhost:8080/v1/timeline/follow?topics=feed.betgenius.fixture.v1&lanesBy=partition"
```

Known limits:
- JSON dimensions decode `kafka_value` (the old `kafka_value_str` column is gone); non-UTF-8 or non-JSON values read as `(none)`.
- Density counts are not de-duplicated; events are.
- Entity attribution of topic events uses the node's `MessageRouter` routing tables.
````

- [ ] **Step 4: Update CLAUDE.md.** In the `### Cassette Replay` section's table area, after the `**Entity cassettes:**` table, add:
```markdown
**Stream timeline** (`com.joxette.timeline`, see [`docs/stream-timeline.md`](docs/stream-timeline.md)):

| Method | Path | Description |
|---|---|---|
| GET | `/timeline/density` | Counts per (lane, colour, bucket); top 50 lanes + pinned + `other` |
| GET | `/timeline/events` | Events in time order, ≤ 2000 per page, signed cursor, `find` |
| GET | `/timeline/follow` | Multiplexed SSE: `event`, `lane-status`, `unavailable`, `available` |

All three run on per-query `duplicate()`s of `streamsDuckDbConnection` with a 10 s timeout (503 on timeout), never on the shared connection.
```
In the `### DuckDB as Catalog` bullet that lists the work running on its own `duplicate()`, change `compaction, retention, reconciliation, health/metrics probes (beans in `DuckDBConfig`), plus per-writer and per-export connections` to `compaction, retention, reconciliation, health/metrics probes, stream timeline reads (beans in `DuckDBConfig`), plus per-writer and per-export connections`. In the Schema section, under the general cassette DDL, add the line: `Note: kafka_value_str has been dropped by a SchemaManager migration; JSON is read with TRY(decode(kafka_value)).`

- [ ] **Step 5: Run the full verification.**
Run: `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal mvn -q clean verify`
Expected: exit 0, and `git status --short docs/openapi.json` shows no further change after this run.

- [ ] **Step 6: Commit.**
```bash
git add docs/openapi.json docs/stream-timeline.md CLAUDE.md
git commit -m "Stream timeline: OpenAPI contract and docs

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---

## Spec coverage

| Spec item | Task |
|---|---|
| All endpoints read general + entity cassettes, never the telemetry lake | 3 (`StreamSql.source`), Global Constraints |
| Run on `DuckDBConnection#duplicate()`, 10 s timeout, timeout → `UpstreamUnavailableException` 503 | 4 (`StreamQueryExecutor`, `streamsDuckDbConnection`) |
| `StreamQuery`: `topics` (1–20) or `entity=<type>:<id>` | 2 |
| `lanesBy` dimensions and defaults (topic; partition for a single topic) | 2 |
| `colourBy` optional, same dimensions | 2, 3 |
| `filter` chips `key:value` with `dim`/`hide`; only `hide` on the server | 2 (`StreamFilter`, `hideFilters`), 3 (`where`), 6 (`EventValues.passes`) |
| `from`, `to` ISO-8601; `pinned` repeatable | 2, 7 |
| `GET /v1/timeline/density`: per (lane, colour, bucket), step ≥ 1 s, > 2000 buckets → 400 | 3, 5, 7 |
| Top 50 + pinned + `other` with total and distinct values | 3 (ranked/kept), 5 (folding), 8 |
| Lane `{lane, total, buckets:[{t, count, byColour}]}`, empty buckets omitted | 5 (DTOs), 7 |
| `GET /v1/timeline/events`: time order, ≤ 2000 per page, cursor | 3, 5, 7, 8 |
| Event fields `topic, partition, offset, timestamp, recordedAt, key, messageType, lane, colour, entity, preview(256)` | 5 (`StreamEvent`), 3 (`preview`) |
| Full value via existing replay endpoints | UI plan (side panel); nothing new here |
| `GET /v1/timeline/follow`: one connection for all lanes, one cursor per topic over the existing follow mechanism | 6 (`FollowSubscription` per topic on `CassetteRecordingBus`) |
| Non-blocking `SseEventWriter` from 3a: queue of 256, close on overflow, heartbeats | 1 (move), 6, 7 |
| `event`, `lane-status {topic, state}`, `unavailable`, `available` | 6 |
| Validation: RFC 7807 `ERR_VALIDATION`; unknown topic 404; entity type configured; allowlisted paths/keys; bound values | 2, 4 (`StreamCatalog`), 7 |
| Limits: 20 topics, 50 lanes, 2000 buckets, 2000 events | 2 (`StreamLimits`), 5 |
| SQL shape: `time_bucket` grouped by lane and colour over `UNION ALL` (constant topic per table) or the entity table by `entity_id` | 3 |
| Lane expressions per dimension; `headers_get`; JSON extraction | 3 (adapted: `kafka_value_str` no longer exists) |
| Top 50 via a windowed rank, rest folded into `other` | 3 |
| Retention bounds history; no extra cap | Global Constraints (no cap added) |
| `SseEventWriter` moved to a shared package; users updated | 1 |
| Failure: timeout / catalog failure → 503; other lanes keep working | 4; per-lane retry is in the UI plan |
| Failure: unknown topic / entity type → 404 / 400 RFC 7807 | 4, 7 |
| Failure: recorder paused / removed while live → `lane-status` | 6 (`LaneStatusHub`, probe), 8 |
| Failure: slow follow client → closed on overflow, client reconnects and fills the gap | 1, 6, 8 (gap fill via `/events`) |
| Failure: many lane values → top 50 + other, pinned always included | 3, 5, 8 |
| Recording unaffected: duplicated connection with a timeout | 4 |
| Testing: `@ParameterizedTest` over dimensions, limits and injection attempts | 2, 3, 7 |
| Testing: ITs on real DuckLake + Kafka: counts per lane/colour/bucket, top 50 + other, pinned, entity source, hide filters, events paging | 8 (`StreamTimelineIT`) |
| Testing: follow IT with two topics, lane-status after pause, gap fill after reconnect | 8 (`StreamFollowIT`) |
| Testing: `SpringDocIT` regenerates `docs/openapi.json` | 9 |
