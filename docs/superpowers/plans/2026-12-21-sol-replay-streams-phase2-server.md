# SOL replay streams, phase 2: server — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Give the editor everything it needs from the server: SOL errors as positioned `400`s; per-session segments with recorded and replayed time in the batch preview; menu data; replay of a named stream into Kafka on the shared schedule; and recipes.

**Architecture:**
- **Preview and replay share code.** Both load sequences through one loader (`StreamSequenceLoader`), run the same engine, and time events with `Schedule.of` from phase 1. This keeps the preview and the replay from disagreeing.
- **Segments** are computed by a pure class from the original records and the `SolResult`.
- **Across entities**, the replay merges per-entity schedules lazily: an entity is loaded only when the replay clock reaches its session start.
- **Sending** reuses `FlowReplayEngine`'s target-topic and partition resolution, and sleeps until each message's scheduled offset on a monotonic clock.
- **Recipes** live in a plain DuckDB config table, with built-in recipes defined in code.

**Tech Stack:** Java 25, Spring Boot 4, jOOQ DSL (plain names, as in `StreamDefinitionRepository`), DuckDB, Jox, JUnit 5, Testcontainers Kafka for one IT.

**Spec:** `docs/superpowers/specs/2026-12-21-sol-replay-stream-editor-design.md`: sections 2, 3, 5.2, 5.3 (server part) and 5.4, plus phase 2 under "Phases". Phase 1 (on this branch) provides `dt`/`pace`, `Schedule`, `SolProgram`/params, `SolResult.matchOperation`/`elementSpans` and `PatternElement.range`.

## Global Constraints

- `sol` stays zero-dependency; Joxette types stay in `joxette-sol`/`joxette-service`.
- **Errors** are RFC 7807, raised through typed exceptions (`docs/error-handling.md`); every new code goes into `ErrorCodes` and that doc's catalog. A SOL parse error is `400 ERR_SOL_PARSE` with extension `position` (character offset, or `-1`). A parameter error is `400 ERR_SOL_PARAM` with extension `param`.
- **The preview and the replay must not disagree** (spec anti-goal). Both load through `StreamSequenceLoader` and time events with `com.sol.engine.Schedule.of`.
- **Type-wide replay** needs a window of at most **31 days**, taken from the request, else from the stream's `source.from/to`. A single-entity replay may omit the window.
- **Rejected with `400`:**
  - a stream with `output=state` (or `diff`);
  - a stream with `solOutput` other than `events`;
  - `source.lastN`;
  - `source.dedup` other than `offset`/null.
- **Restamp on the stream path:** an emitted timestamp = replay start (wall clock) + the message's scheduled offset.
- **Order of transforms per emitted message:** the stored stream `transform` steps first (a fan-out copy keeps its message's offset), then the request's `transforms` (field substitutions, restamp).
- **Recipes** are instance-wide. Built-ins are read-only (`409` on write). Writes need `X-API-Key` (the existing `SecurityConfig` covers non-GET).
- **Recipe placeholders** are `{{name:type}}`, with `type` ∈ `tag | event | duration | number | string`. Double braces, because SOL already uses `{n,m}` for quantifiers.
- **Build:** `export JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal; unset JDK_JAVA_OPTIONS`. Use `mvn` (no `mvnw`). After any `sol`/`joxette-sol` change, run `mvn -q -pl sol,joxette-sol install -DskipTests` before service tests.
- **Tests:**
  - service tests one class at a time: `mvn -q -pl joxette-service test -Dtest=<Class>`;
  - ITs: `mvn -pl joxette-service verify -Dtest=<IT> -Dit.test=<IT> -Dsurefire.failIfNoSpecifiedTests=false -Dfailsafe.failIfNoSpecifiedTests=false`;
  - `@ParameterizedTest` for shared shapes; Awaitility for async; no `Thread.sleep` in tests.
- **Commits:** stage the named files only. Trailers:
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>` and
  `Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4`.
- **Docs:** each task updates what it changes in `CLAUDE.md` (REST tables), `docs/error-handling.md` and `docs/sol-specification.md`.

## Review Focus

1. **A type-wide replay over a window with many entities.** Memory must stay bounded by the sessions active at once, never by all entities in the window. Tested in Task 6 (`ScheduledMergeTest.loadsEntitiesOnlyWhenTheirStartIsReached`).
2. **An entity whose SOL result is empty, or a stored transform that drops every message.** It sends nothing and the replay goes on to the others. Tested in Task 7.
3. **The client disconnecting mid-replay.** The SSE `CancelReplay` path must stop the merge loop while it sleeps. Tested in Task 7 (cancel test, Awaitility).
4. **A recipe template that is valid alone but uses names the clicked element lacks** (for example `after({{tag:tag}})` on a gap). The server only checks the template parses after substitution; binding is the UI's job. Tested in Task 9.
5. **Parameters sent as JSON.** Durations arrive as strings (`"500ms"`) and integers as `Integer`; binding accepts both and maps a mismatch to `400 ERR_SOL_PARAM`. Tested in Tasks 1 and 4.

---

### Task 1: SOL errors become positioned `400`s

**Files:**
- Modify: `sol/src/main/java/com/sol/parser/SolParseException.java`, `sol/src/main/java/com/sol/parser/SolParser.java` (`parseProgram`)
- Modify: `joxette-service/src/main/java/com/joxette/api/error/GlobalExceptionHandler.java`, `ErrorCodes.java`, `ErrorTypes.java`
- Test: `sol/src/test/java/com/sol/parser/ParseErrorPositionTest.java`, `joxette-service/src/test/java/com/joxette/it/SolErrorsIT.java`
- Docs: `docs/error-handling.md` catalog

**Interfaces:**
- Produces:
  - `SolParseException(String message, int position)` with `int position()`. The old 1-argument constructor sets `-1`.
  - `SolParser.parseProgram` rethrows any position-less `SolParseException` with `TokenStream.peekStart()`: the start of the token parsing stopped at, or the end of the last token at end of input.
  - Handler mappings:
    - `SolParseException` → `400`, `type …/sol-parse`, `errorCode ERR_SOL_PARSE`, extension `position`.
    - `SolParamException` → `400`, `ERR_SOL_PARAM`, extension `param`.

- [ ] **Step 1: Failing tests.**
  - `ParseErrorPositionTest`, `@ParameterizedTest(query, position)`:
    - `"match A(a >> B(b)"` → `10` (the `>>` where `)` was expected)
    - `"match A(a)\nset A.topic = 1"` → `23` (the `=` after the rejected target)
    - `"match A(a)\nfilter A.x = "` → `23` (end of input: end of the last token)
  - `SolErrorsIT`:
    - `POST /v1/cassettes/entities/order/sol-examples` with query `"match A(a >> B(b)"` → `400`, `errorCode = ERR_SOL_PARSE`, `position = 10`.
    - The `ERR_SOL_PARAM` case needs the `params` request field, so it is added in Task 4.
  - Model the IT on `it/SolMatchIT.java` (same app bootstrap, DuckDB seeding through `DuckDBTestSupport`).
- [ ] **Step 2: Run, expect FAIL** (wrong position / `500`): `mvn -q -pl sol test -Dtest=ParseErrorPositionTest`, then the IT command for `SolErrorsIT`.
- [ ] **Step 3: Implement** the exception change, the rethrow in `parseProgram` (`TokenStream.peekStart()`), and the two handler methods in the style of the existing `JoxetteException` handler (`decorate(...)`, extensions via `setProperty`).
- [ ] **Step 4: Run, expect PASS:** both tests, plus `mvn -q -pl sol test` and `SolMatchIT`.
- [ ] **Step 5: Document** both codes in `docs/error-handling.md`.
- [ ] **Step 6: Commit** `feat: SOL parse/param errors as positioned 400 problems`.

### Task 2: Element spans follow the pipeline

**Files:**
- Modify: `sol/src/main/java/com/sol/engine/SolEngine.java`, `SolResult.java` (javadoc)
- Test: `sol/src/test/java/com/sol/engine/ElementSpanTest.java`
- Docs: `docs/sol-specification.md` "Source positions and element spans"

**Interfaces:**
- Produces: `SolResult.elementSpans` index the **final** sequence. They are kept as hidden tags named `#<element>` in the tag state, so `replace` remaps them like any tag. They are stripped from `SolResult.tags()` and from what `SolResultMapper` sees. The parser can't produce `#` names. `match split` keeps its phase-1 behaviour (first occurrence, original indices), documented.

- [ ] **Step 1: Failing tests** (add to `ElementSpanTest`), on a@0 x@1 y@2 b@3 c@4:
  - `spansFollowAReplace`: `match A(a) >> Gap()* >> B(b)\nreplace Gap with null` → spans `[(0,0,1), (1,1,1), (2,1,2)]`.
  - `hiddenTagsAreNotExposed`: `r.tags().keySet()` has no key starting with `#`.
  - `combineClearsSpans`: `match A(a)\ncombine` → `elementSpans` empty, while `matchOperation` stays `0`.
- [ ] **Step 2: Run, expect FAIL:** `mvn -q -pl sol test -Dtest=ElementSpanTest`.
- [ ] **Step 3: Implement.** In `applyMatch` (non-split), put `#i` tags for each span into the tag map. At the end of `execute`, read them back in element order and remove them from the returned tags.
- [ ] **Step 4: Run, expect PASS:** `mvn -q -pl sol test`, then `install` and `mvn -q -pl joxette-sol test`.
- [ ] **Step 5: Commit** `feat(sol): element spans index the final sequence`.

### Task 3: One sequence loader for preview and replay

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/streams/StreamSequenceLoader.java`
- Modify: `joxette-service/src/main/java/com/joxette/replay/EntityReplayService.java` (two queries)
- Test: `joxette-service/src/test/java/com/joxette/streams/StreamSequenceLoaderTest.java`

**Interfaces:**
- Produces (Spring `@Component`):
  - `List<EntityRecord> load(String entityType, String entityId, LoadOptions o)`, where `record LoadOptions(Instant from, Instant to, List<String> messageTypes)`. It uses the `streamEntityEvents` overload that takes `messageTypes` (the one with `Order`, `follow`, `hooks`, `messageTypes`), in ascending order, with the identity pipeline.
  - `static LoadOptions LoadOptions.of(StreamDefinition.SourceOptions s, Instant fromOverride, Instant toOverride)`. It throws `ValidationException` for `lastN` (`"lastN is not supported for SOL streams"`) and for `dedup` other than `OFFSET`/null.
- Produces in `EntityReplayService`:
  - `List<SessionStart> sessionStarts(String entityType, Instant from, Instant to, SessionStart after, int limit)`, with `record SessionStart(String entityId, Instant firstTs)`. Keyset paged on `(min(kafka_timestamp), entity_id)` ascending, over the window, with the same connection discipline as `listEntities`.
  - `WindowCount countWindow(String entityType, Instant from, Instant to)`, with `record WindowCount(long entities, long messages)`.

- [ ] **Step 1: Failing tests** (`StreamSequenceLoaderTest`, against `DuckDBTestSupport` seeded entity rows):
  - `loadsInTimestampOrder`;
  - `messageTypesFilter`;
  - `sessionStartsArePagedByFirstTimestampThenId`: three entities with first timestamps t2, t1, t1 → pages of 2 give `[(e2,t1), (e3,t1)]` then `[(e1,t2)]`;
  - `countWindow` gives `(3, <rows>)`;
  - `@ParameterizedTest` that `lastN = 5` and `dedup = VALUE` throw `ValidationException`.
- [ ] **Step 2: Run, expect FAIL:** `mvn -q -pl joxette-service test -Dtest=StreamSequenceLoaderTest`.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run, expect PASS.**
- [ ] **Step 5: Commit** `feat(streams): shared sequence loader, session starts and window counts`.

### Task 4: Segments, timing and parameters in the batch preview

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/replay/SolSegments.java` (pure)
- Modify: `joxette-service/src/main/java/com/joxette/replay/SolMatchService.java`; `CassetteController.SolExamplesRequest`/`solExamples`
- Test: `joxette-service/src/test/java/com/joxette/replay/SolSegmentsTest.java`, `SolMatchServiceBatchTest.java`, `it/SolErrorsIT.java` (param case)
- Docs: `CLAUDE.md` (sol-examples row), OpenAPI annotations on the request

**Interfaces:**
- Consumes: Task 2 spans; Task 3 loader; `SolProgram`, `Schedule`.
- Produces:
  - `SolSegments.compute(List<EntityRecord> original, SolResult result, List<PatternElement> pattern, double speed) → Timed(List<Segment> segments, List<Instant> timestamps, long originalTotalMs, long replayedTotalMs)`.
    - `record Segment(String kind /* prefix|tag|gap|suffix */, String label, Integer element, int from, int to, int count, Instant firstTs, Instant lastTs, long originalMs, long replayedMs)`.
    - `from`/`to` index the post-pipeline events.
    - `element` is the pattern index (null for prefix/suffix).
    - `kind` is `tag` when the element has a tag name or is a bare single-event element (label = that name), else `gap` (label null). Anchors are skipped.
    - `originalMs` = the sum over the segment's events of the event's **recorded** gap: that record's `ts` minus the previous record's `ts` in `original`, clamped to ≥ 0. The record is found by `(topic, partition, offset)`. A synthetic event counts 0.
    - `replayedMs` = the sum of its `Schedule` waits.
    - `originalTotalMs` = last − first original record `ts`.
    - `replayedTotalMs` = `Schedule.total`.
    - An unmatched result has no segments, and `replayedTotalMs` is computed over all its events.
  - `SolExamplesRequest` gains `Map<String,Object> params`, `Double speed` (default 1, `> 0` else `400`) and `List<String> messageTypes` (passed to the loader).
  - `SolSequenceExample` gains `segments`, `timestamps` (truncated like `events`), `originalTotalMs`, `replayedTotalMs`.
  - `SolBatchResult` gains `originalTotalMs`, `replayedTotalMs` (sums over matched sequences) and `matchOperation`.
  - `ModelRow` gains `String kind`, `Integer element`, `Integer sourceStart`, `Integer sourceEnd`, `Long medianOriginalMs`, `Long p90OriginalMs`.
    - Rows are built per pattern element of the last match operation, in pattern order: Prefix, each non-anchor element, then Suffix.
    - The count is the number of matched sequences where that element's segment is non-empty.
    - Median and p90 are taken over those segments' `originalMs`, nearest-rank.
    - The existing `label`/`gap`/`count` stay, with `gap = (kind == "gap")`.
  - `matchAcrossEntities` takes `(entityType, SolProgram program, Map<String,?> params, LoadOptions, double speed, maxSequences, exampleLimit)`. The controller parses with `parseProgram`.

- [ ] **Step 1: Failing unit tests** (`SolSegmentsTest`). Records are built like `SolResultMapperTest.records`, at 0s, 10s, 20s, 100s, 110s with types `home, search, x, checkout, confirm`.
  - Query `match home >> search >> Wander()* >> checkout\nset Wander.pace = 0s`, speed 1 → segments (`originalMs`/`replayedMs`):
    - `tag home [0,1)` 0/0
    - `tag search [1,2)` 10000/10000
    - `tag Wander [2,3)` 10000/0 (a named wildcard is a tag)
    - `tag checkout [3,4)` 80000/80000
    - `suffix [4,5)` 10000/10000

    There is no prefix segment, because empty prefix/suffix segments are omitted. Totals: original 110000, replayed 100000.
  - Unnamed gap `match home >> * >> checkout` → the middle segment is `kind gap`, `label null`, `element 1`, `[1,3)`.
  - Unmatched → `segments` empty and `replayedTotalMs = 110000`.
  - A removed event (`replace search with null`) → the following event's replayed wait spans the removed one.
- [ ] **Step 2: Failing service tests** (`SolMatchServiceBatchTest`, existing fixture style):
  - `modelRowsCarryElementPositionAndTiming`: for `match A(a) >> * >> B(b)`, rows are `Prefix`, `A` (element 0, `sourceStart` 6, `sourceEnd` 10), the gap (element 1, source `*`), `B`, `Suffix`, with medians over the fixture.
  - `paramsAreBound`: `param cap = 2s … least(X.dt, $cap)` with `params {"cap":"1s"}` changes `replayedTotalMs`.
  - `speedHalvesReplayedTime`.
- [ ] **Step 3: Run, expect FAIL:** `-Dtest=SolSegmentsTest`, then `-Dtest=SolMatchServiceBatchTest`.
- [ ] **Step 4: Implement**, and add the `SolErrorsIT` case: query `"param cap = 2s\nmatch A(a)"` with `params {"cap": 5}` → `400 ERR_SOL_PARAM`, `param = cap`.
- [ ] **Step 5: Run, expect PASS:** both classes, `SolErrorsIT`, `SolMatchIT`, `SunburstServiceTest`.
- [ ] **Step 6: Document** the request and response fields (CLAUDE.md row and OpenAPI descriptions).
- [ ] **Step 7: Commit** `feat(sol): segments, timing and params in the batch preview`.

### Task 5: Menu data in the batch preview

**Files:**
- Modify: `SolMatchService.java` (aggregation), `SolBatchResult`
- Test: `SolMatchServiceBatchTest.java`; `it/StreamTimelineIT.java` (one case)
- Docs: `docs/stream-timeline.md` (a note that the SOL editor uses `/fields`/`/values` with `entityType` + `only:messageType:<event>`)

**Interfaces:**
- Produces: `SolBatchResult.next`: `List<NextEvents>`, with `record NextEvents(int element, String event, List<Share> next)` and `record Share(String event, int count, double share)`.
  - Over matched sequences, for each post-pipeline event inside an element's segment, count the name of the event that follows it in the post-pipeline sequence, or `"(end)"`.
  - Keep the top 5 per `(element, event)`, and at most 20 events per element by count.
- Payload-field items need no new endpoint: the UI calls `GET /v1/timeline/fields?entityType=<t>` and `GET /v1/timeline/values?entityType=<t>&dim=json:<path>&filter=only:messageType:<event>`. When events are named by topic (no message type), the filter is `only:topic:<event>`.
- "Same path" counts come from the sunburst endpoint in phase 4; there is nothing to do here.

- [ ] **Step 1: Failing tests.**
  - `nextEventsPerElement`: two matched sessions `a,b,c` and `a,b,d` with `match A(a) >> B(b) >> *` → for `(1, "b")`, next is `[{c,1,0.5}, {d,1,0.5}]`.
  - `StreamTimelineIT.valuesFilteredByMessageTypeOnAnEntityTypeSource` returns only that message type's values.
- [ ] **Step 2: Run, expect FAIL.**
- [ ] **Step 3: Implement.** The `StreamTimelineIT` case may already pass. If so, keep it as the contract and note in the ledger that it passed at once.
- [ ] **Step 4: Run, expect PASS.**
- [ ] **Step 5: Commit** `feat(sol): next-event menu data; document field menus via timeline`.

### Task 6: The scheduled merge (pure)

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/streams/replay/ScheduledMerge.java`, `ScheduledMessage.java`, `ReplayClock.java`
- Test: `joxette-service/src/test/java/com/joxette/streams/replay/ScheduledMergeTest.java`

**Interfaces:**
- Produces:
  - `record ScheduledMessage(EntityRecord record, Duration offset)`, where `offset` is measured from the replay start.
  - `interface SessionSource { List<SessionStart> next(int limit); List<ScheduledMessage> schedule(SessionStart s, Duration startOffset); }`. The second method returns that entity's messages with absolute offsets (`startOffset` + `Schedule` offset), already mapped back to records.
  - `interface ReplayClock { long nanoTime(); void sleepUntil(long nanos) throws InterruptedException; }`, with `ReplayClock.SYSTEM` (`System.nanoTime`, `LockSupport.parkNanos` loop, interrupt-aware).
  - `final class ScheduledMerge implements Iterator<ScheduledMessage>`, built from `(SessionSource src, Instant windowStart, double speed, int pageSize)`. Before returning the next message, it loads every session whose `startOffset = (firstTs − windowStart) / speed` is ≤ that message's offset, or ≤ the next not-yet-loaded session's start when the heap is empty. A min-heap on `(offset, entityId, index)` gives a deterministic order.
  - `static void emit(ScheduledMerge m, ReplayClock clock, Consumer<ScheduledMessage> send)` sleeps until each message's offset (relative to the start `nanoTime`), then sends it.

- [ ] **Step 1: Failing tests** with a fake `SessionSource` and a fake clock (records sleeps; no real time):
  - `interleavesSessionsByScheduledTime`: e1 starts at 0s with offsets 0/5s/10s; e2 starts at 3s with offsets 0/1s → order `e1@0, e2@3, e2@4, e1@5, e1@10`.
  - `speedScalesSessionStarts`: speed 2 → e2 starts at 1.5s.
  - `loadsEntitiesOnlyWhenTheirStartIsReached`: 1000 sessions 1 h apart, each with one message; the fake source counts `schedule` calls. After taking 3 messages, at most 4 sessions are loaded.
  - `emitSleepsUntilEachOffset`: the fake clock's `sleepUntil` targets equal the start + offsets.
  - `emptySessionsAreSkipped`.
  - `interruptStopsEmit`: a clock that throws `InterruptedException` → `emit` returns and the thread stays interrupted.
- [ ] **Step 2: Run, expect FAIL:** `-Dtest=ScheduledMergeTest`.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run, expect PASS.**
- [ ] **Step 5: Commit** `feat(streams): lazy scheduled merge across entity sessions`.

### Task 7: `POST /streams/{id}/replay-to-topic`

**Files:**
- Create:
  - `joxette-service/src/main/java/com/joxette/streams/replay/StreamReplayService.java`
  - `StreamReplayRequest.java`
  - `joxette-service/src/main/java/com/joxette/replay/ReplaySseLauncher.java` (extracted from `CassetteController.replayViaSse`, which then delegates to it)
- Modify:
  - `StreamController.java` (new endpoint);
  - `FlowReplayEngine.java`: a new `sendScheduled(Iterator<ScheduledMessage>, ReplayToTopicRequest, ReplayClock, Instant wallStart, Function<EntityRecord, List<EntityRecord>> storedTransform, Consumer<ReplayProgress>)`, reusing `resolveTargetTopic`/`resolvePartition`/PRESERVE checks; restamp per Global Constraints, the request transformer with restamp off.
- Test:
  - `joxette-service/src/test/java/com/joxette/streams/replay/StreamReplayServiceTest.java` (fake `RecordSink`, fake clock);
  - `joxette-service/src/test/java/com/joxette/it/StreamReplayIT.java` (Kafka Testcontainers, modelled on `ReplayToTopicIT`).
- Docs: `CLAUDE.md` Replay to Kafka table; the streams section of the docs that describe named derived streams.

**Interfaces:**
- Produces:
  - `record StreamReplayRequest(String targetTopic, Map<String,String> topicMappings, PartitionStrategy partitionStrategy, ReplayTransformConfig transforms, Instant from, Instant to, String entityId, Map<String,Object> params)`, with `ReplayToTopicRequest toReplayRequest()`.
  - Endpoint: `POST /v1/streams/{id}/replay-to-topic?speed=1.0`, `text/event-stream` of `ReplayProgress`.
  - Status codes:
    - `404`: unknown stream;
    - `400` (`ValidationException`, field named):
      - output/solOutput/lastN/dedup as in Global Constraints;
      - type-wide replay without a window, or a window > 31 d;
      - `speed ≤ 0`;
      - `entityId` given while the stream binds a different one;
    - `400 ERR_SOL_PARAM`: bad `params`.
  - Entity: the request's `entityId`, else the stream's `entityId`; null means type-wide.
  - `StreamReplayService.run(StreamDefinition, StreamReplayRequest, double speed, ReplayClock, Consumer<ReplayProgress>)` builds the `SessionSource`. Per session it:
    1. loads through `StreamSequenceLoader`;
    2. runs `SolEngine` on the bound program (no SOL → all records);
    3. maps back with `SolResultMapper`;
    4. schedules with `Schedule.of` on the result's events (only those that mapped to a record);
    5. then passes the result to `sendScheduled`.

    The stored `transform` steps run through `new TransformPipeline(steps, metadataInjector)` on `new ReplayMessage(record)` → `toEntityRecord()`.

- [ ] **Step 1: Failing unit tests** (`StreamReplayServiceTest`):
  - `singleEntityFollowsThePace`: SOL `match A(a) >> B(b)\nset B.pace = 1s`, records a@0 b@60 → the fake clock sees sleeps to 0 and 1s; the sink got a, b.
  - `restampUsesTheSchedule`: `transforms.restamp = true` → sent timestamps are wallStart + 0 and + 1s.
  - `unmatchedEntitiesSendNothing`: with `filter MATCHED`, of two entities only the matching one sends.
  - `storedTransformRunsBeforeRequestTransforms`: a stored step sets `$.env = "a"` and the request substitution sets `$.env = "b"` → sent `env = "b"`.
  - `storedTransformDroppingEverythingIsFine`.
  - `@ParameterizedTest rejects`: each 400 case above → `ValidationException` naming its field.
  - `cancelStopsTheReplay`: run on a virtual thread with `ReplayClock.SYSTEM` and a 1-hour gap, interrupt it, then `await().atMost(2, SECONDS)` until it ends; the sink got only the first message.
- [ ] **Step 2: Failing IT** (`StreamReplayIT`, needs Docker): create a stream with SOL and a window, `POST …/replay-to-topic` with `speed=1000` → the final SSE event is `completed` and the target topic holds the matching entities' messages in scheduled order.
- [ ] **Step 3: Run, expect FAIL:** `-Dtest=StreamReplayServiceTest`; the IT command for `StreamReplayIT`. If Docker isn't running, the executor stops and asks the user to start it. This is the only step that needs Docker.
- [ ] **Step 4: Implement:** extract `ReplaySseLauncher`, add `sendScheduled`, the service and the endpoint.
- [ ] **Step 5: Run, expect PASS:** both, plus `ReplayToTopicIT` (unchanged behaviour of the extracted SSE launcher).
- [ ] **Step 6: Document** the endpoint, its body, the bounds and the 400s.
- [ ] **Step 7: Commit** `feat(streams): replay a named stream to Kafka on the SOL schedule`.

### Task 8: Replay estimate

**Files:**
- Modify: `StreamController.java`, `StreamReplayService.java`
- Test: `StreamReplayServiceTest.java` (estimate cases)
- Docs: `CLAUDE.md`

**Interfaces:**
- Produces: `POST /v1/streams/{id}/replay-estimate?speed=` with a `StreamReplayRequest` body (targets ignored). It returns `record ReplayEstimate(long entities, long messages, long sampledEntities, long sampledMatched, long replayedMs, boolean sampled)`.
  - `entities`/`messages` come from `countWindow` (exact).
  - `replayedMs` is the end of the merged schedule over the first `min(entities, 500)` sessions by start. `sampled = entities > 500`.
  - It validates exactly like the replay, through one shared method.

- [ ] **Step 1: Failing tests:**
  - `estimateCountsTheWindowAndSchedulesTheSample`: 3 entities → `entities 3, sampled false`, and `replayedMs` equals the last offset the replay test computes for the same data.
  - `estimateValidatesLikeTheReplay`: the same 400 cases.
- [ ] **Step 2: Run, expect FAIL.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run, expect PASS.**
- [ ] **Step 5: Commit** `feat(streams): replay estimate`.

### Task 9: Recipes

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/streams/recipes/{SolRecipe.java, BuiltInRecipes.java, SolRecipeRepository.java, SolRecipeController.java}`
- Modify: `joxette-service/src/main/java/com/joxette/db/SchemaManager.java` (DDL next to `stream_definitions`); `joxette-service/src/test/java/com/joxette/support/DuckDBTestSupport.java` (the same DDL, as it mirrors `stream_definitions`)
- Test: `joxette-service/src/test/java/com/joxette/streams/recipes/SolRecipeRepositoryTest.java`, `SolRecipeControllerTest.java` (or an IT if the controller tests in this module are ITs; follow `StreamDefinitionRepositoryTest`'s style for the repository)
- Docs: `CLAUDE.md` (new table and endpoints), `docs/sol-specification.md` (recipe templates)

**Interfaces:**
- Produces:
  - DDL:
    ```sql
    CREATE TABLE IF NOT EXISTS sol_recipes (
      id VARCHAR PRIMARY KEY CHECK (id ~ '^[a-z][a-z0-9_-]*$'),
      name VARCHAR NOT NULL,
      template VARCHAR NOT NULL,
      applies_to VARCHAR[] NOT NULL,
      created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
      updated_at TIMESTAMPTZ NOT NULL DEFAULT now())
    ```
    It is a plain config table, restored with snapshots like `stream_definitions` (my call: "like other config tables"; it isn't in `RESTORE_PRESERVED_TABLES`).
  - `record SolRecipe(String id, String name, String template, List<String> appliesTo, List<Placeholder> placeholders, boolean builtIn, Instant createdAt, Instant updatedAt)`, with `record Placeholder(String name, String type)`.
    - `placeholders` is parsed from `{{name:type}}` in template order, de-duplicated by name.
    - `appliesTo` ⊆ `chip, tag, gap, prefix, suffix, row, run`.
  - Built-ins (ids prefixed `builtin-`, read-only):
    - `builtin-cap-pauses` (tag, gap, prefix, suffix): `set {{target:tag}}.pace = least({{target:tag}}.dt, {{cap:duration}})`
    - `builtin-fixed-wait` (tag, gap, prefix, suffix): `set {{target:tag}}.pace = {{wait:duration}}`
    - `builtin-remove-events` (tag, gap, prefix, suffix): `replace {{target:tag}} with null`
    - `builtin-split-on-gap` (row): `match split Session()+ if duration(Session[-1], SUFFIX[0]) > {{gap:duration}}`

    "Remove consecutive repeats" is not expressible in SOL today (no back-references). It is left out, and that is ledgered.
  - API under `/v1/sol-recipes`:
    - `GET` (built-ins first, then saved by name);
    - `GET /{id}`;
    - `POST` (`201`, `409` on an existing id);
    - `PUT /{id}`;
    - `DELETE /{id}` (`204`).

    Writes to a `builtin-` id → `409` (`ConflictException`). A template is validated by substituting samples (`tag`→`X`, `event`→`x`, `duration`→`1s`, `number`→`1`, `string`→`'s'`) and running `SolParser.parseProgram`; a failure → `400 ERR_SOL_PARSE`. Unknown placeholder types or `appliesTo` values → `400`.

- [ ] **Step 1: Failing tests:**
  - repository CRUD round trip;
  - `builtInsAreListedFirstAndReadOnly`;
  - `@ParameterizedTest placeholdersAreParsed` (`least({{t:tag}}.dt, {{cap:duration}})` → `[t:tag, cap:duration]`; a repeated name counts once);
  - `@ParameterizedTest invalidTemplatesAre400` (`set {{t:tag}}.pace =` → `ERR_SOL_PARSE`; `{{x:color}}` → validation);
  - `builtInTemplatesAllValidate` (every built-in passes its own validation);
  - Review Focus 4: `afterOnAGapStillValidates` (`set after({{t:tag}}).pace = 0s` parses after substitution).
- [ ] **Step 2: Run, expect FAIL.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run, expect PASS**, plus `RestoreSnapshotIT` (the new table rides along with snapshots).
- [ ] **Step 5: Document.**
- [ ] **Step 6: Commit** `feat(streams): SOL recipes with built-ins`.
