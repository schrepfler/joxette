# SOL replay streams, phase 1: engine — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Give SOL the timing model the replay-stream editor needs: computed `dt`, settable `pace`, element-wise duration arithmetic, `least`/`greatest`, `after(Tag)`, `param`/`$name`, pattern element source ranges and spans, and one pure scheduling function.

**Architecture:** Everything except the reserved-name rule in the adapter lives in the zero-dependency `sol` module. The engine recomputes `dt` on every event after every operation. `pace` is an ordinary event dim, coerced to a non-negative `Duration` on `set`. `Schedule.of(events, speed)` turns the final events into waits and offsets. Parameters are declared in the text and bound by rewriting `$name` references into literals before execution, so the engine never sees them.

**Tech Stack:** Java 25, Maven, JUnit Jupiter (`@ParameterizedTest`), no new dependencies.

**Spec:** `docs/superpowers/specs/2026-12-21-sol-replay-stream-editor-design.md` (section 1, phase 1 under "Phases", and 5.3 and 5.6 for params and copy verification).

## Global Constraints

- `sol` stays zero-dependency (JUnit/SLF4J only, as today); Joxette types stay in `joxette-sol`.
- Spellings (builder's call, settled here): `dt` and `pace`, no underscore. Reserved event dims: `name, ts, topic, partition, offset, recorded_at, key, entity_id, message_type, dt, pace`.
- `dt[0] = 0`, `dt[i] = max(0, ts[i] − ts[i−1])` as a `Duration`, over the sequence as it stands after each operation.
- `pace`: `Duration` or a number of milliseconds; negative → `0`; `null` → unset; any other type → recorded as an unexpected null (the existing "show must go on" model), dim left unchanged.
- Schedule: wait = `pace` if set, else `dt / speed`; offsets = cumulative sum of waits.
- Errors: parse-time problems throw `SolParseException`; bad parameter overrides throw the new `SolParamException`; evaluation problems are recorded via `EvalContext.recordNull` (never thrown).
- Build: `export JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal; unset JDK_JAVA_OPTIONS`; `mvn`, no `mvnw`. Commands below assume both.
- Tests: TDD; `@ParameterizedTest` wherever cases share a shape; no `Thread.sleep`.
- Commits: stage the named files only, never whole folders. Trailers:
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>` and
  `Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4`.
- Each task documents what it adds in `docs/sol-specification.md` (SET, REPLACE, Functions & Operators, Time & Duration, a new "Timing" section, a new "Parameters" section).

## Review Focus

1. **A payload field named `offset`, `dt` or `pace`.** It must not override the record's own `offset`, and must not change replay timing. Tested in Task 8 (`EntityRecordAdapterTest`).
2. **Tags that are empty or missing.** `*` matching zero events, a tag absent because the match failed, or `after(X)` on the last event: `set`/`replace` do nothing, expressions record a null, and nothing throws. Tested in Tasks 1 and 4.
3. **Equal or reversed timestamps after a reorder.** Waits are never negative and the offsets never go backwards. Tested in Tasks 2 and 7.
4. **Element-wise arithmetic over two tags of different lengths.** The result is null with a recorded "length mismatch", never a truncated list. Tested in Task 3.
5. **Quoted strings containing `//` or runs of spaces.** The new offset-keeping tokenizer must keep them verbatim; today `//` inside a string is cut as a comment. Tested in Task 5.

---

### Task 1: `set Tag.dim` works; read-only dims are rejected

**Files:**
- Modify: `sol/src/main/java/com/sol/parser/SolParser.java` (`parseSet`, the `dims` targets in `parseReplace`)
- Modify: `sol/src/main/java/com/sol/model/Event.java` (constants)
- Modify: `sol/src/test/java/com/sol/engine/SolEdgeCaseTest.java:527-538` (flip the known-limitation test)
- Create: `sol/src/test/java/com/sol/engine/SolSetTargetTest.java`
- Docs: `docs/sol-specification.md` SET section

**Interfaces:**
- Produces: `Event.RESERVED_DIMS` (`Set<String>`, the 11 names in Global Constraints) and `Event.READ_ONLY_DIMS` = `name, ts, topic, partition, offset, dt`. Set targets reach `SolEngine.applySetTarget` in canonical form without spaces: `dim`, `Tag.dim`, `Tag[n:m].dim`. Task 4 adds `after(Tag).dim` to the same form.

- [ ] **Step 1: Write the failing tests** in `SolSetTargetTest`. Use the `seq`/`ev` helpers in the style of `SolEngineTest`, with events a@0s, b@60s, b@120s, c@180s.
  - `setTagDimSetsEveryEventOfTheTag`: `match A(a) >> B(b)+ >> C(c)\nset B.label = 'x'` → events 1 and 2 have `label == "x"`; events 0 and 3 have `null`.
  - `setSlicedTagDimSetsOnlyTheSlice`: `... \nset B[0].label = 'first'` → only event 1.
  - `setOnMissingTagIsANoOp`: `match Z(z)\nset Z.label = 'x'` → no event has `label`, and nothing is thrown.
  - `@ParameterizedTest @ValueSource(strings = {"topic","partition","offset","dt","name","ts"}) readOnlyDimsAreRejected(d)`: `match A(a)\nset A.<d> = 1` throws `SolParseException` whose message contains `read-only dimension '<d>'`. The same holds for `match A(a)\nreplace A with A dims A.<d> = 1`.
  - `sequenceLevelDimOfAReservedNameIsAllowed`: `match A(a)\nset topic = 'x'` → `r.sequence().dim("topic") == "x"`. This is a sequence dim, not an event dim.
- [ ] **Step 2: Run, expect FAIL:** `mvn -q -pl sol test -Dtest=SolSetTargetTest`. The first two tests fail with null labels, and the reserved-dim cases fail because nothing is thrown.
- [ ] **Step 3: Implement.** In `parseSet` and in the `dims` loop of `parseReplace`, build the target from `ts.nextUntil("=")` with the spaces removed (tokens never contain spaces outside quoted strings, and targets have none). Reject a target that contains `.` and whose part after the last `.` is in `Event.READ_ONLY_DIMS`, with `SolParseException("cannot set read-only dimension '" + d + "'")`.
- [ ] **Step 4:** In `SolEdgeCaseTest`, replace `setTagDotDimLimitationDoesNotMutateEventDim` with `setTagDotDimMutatesEventDim`, which asserts that `label == "tagged"`. Remove the limitation comment.
- [ ] **Step 5: Run, expect PASS:** `mvn -q -pl sol test`. All sol tests pass.
- [ ] **Step 6: Document** in the spec's SET section: `Tag.dim` and `Tag[n:m].dim` targets set each event, and the list of read-only dims.
- [ ] **Step 7: Commit** `fix(sol): set Tag.dim mutates the tag's events; reject read-only dims`.

### Task 2: `dt`, `pace`, and independent copies

**Files:**
- Modify: `sol/src/main/java/com/sol/engine/SolEngine.java` (`execute`, `applySetTarget`, `buildReplacement`)
- Create: `sol/src/test/java/com/sol/engine/SolTimingTest.java`
- Docs: `docs/sol-specification.md`, new "Timing" section under Data Model

**Interfaces:**
- Consumes: Task 1 (canonical `Tag.dim` targets).
- Produces: after `SolEngine.execute`, every event of every result sequence has `dt` (a `Duration`). `pace`, when set, is always stored as a non-negative `Duration` (or `null` = unset). A `CopyTag` replacement produces new `Event` instances with copied dims.

- [ ] **Step 1: Write the failing tests** in `SolTimingTest`, with events a@0s, b@60s, c@180s unless stated otherwise.
  - `dtIsTheTimeSinceThePreviousEvent`: `match A(a)` → dt = `[0s, 60s, 120s]`.
  - `removingEventsKeepsTheClock`: `match A(a) >> B(b) >> C(c)\nreplace B with null` → events `[a, c]`, c.dt = `180s`.
  - `aMovedEventGetsZeroDt`: `match A(a) >> B(b) >> C(c)\nreplace C with C >> A\nreplace A with null` → names `[b, c, a]`, dt = `[0s, 120s, 0s]`.
  - `@ParameterizedTest paceIsCoercedOnSet(expr, expected)`, all on `match A(a) >> B(b)\nset B.pace = <expr>`:
    - `2s` → `2s`
    - `1500` → `1500ms`
    - `-5s` → `0s`
    - `-20` → `0s`
    - `null` → `null`
  - `nonDurationPaceIsRecordedNotSet`: `set B.pace = 'x'` → b.pace is `null`, and `unexpectedNulls` has an entry whose reason contains `pace`.
  - `paceSurvivesLaterOperations`: `match A(a) >> B(b)\nset B.pace = 0s\nmatch C(c)\nfilter MATCHED` → b.pace = `0s`.
  - `copiedEventsAreIndependent`: on a single event a@0s, `match A(a)\nreplace A with A >> A\nset A[0].pace = 1s` → event 0 pace `1s`, event 1 pace `null`, and the two are not the same instance (`assertNotSame`).
- [ ] **Step 2: Run, expect FAIL:** `mvn -q -pl sol test -Dtest=SolTimingTest`.
- [ ] **Step 3: Implement.**
  - Add `private static void recomputeDt(Sequence s)` and call it on every sequence before the first operation and after each one.
  - In `applySetTarget`, when the dim is `pace`, coerce each value (both the scalar and per-element list branches) per Global Constraints. A non-coercible value goes through the `EvalContext` of the calling `applySet`: pass it in, or return a reason that `applySet` records.
  - In `buildReplacement`, `CopyTag` adds `new Event(e.name(), e.ts(), e.dims())` for each source event.
- [ ] **Step 4: Run, expect PASS:** `mvn -q -pl sol test`. All sol tests pass.
- [ ] **Step 5: Document** the Timing section: the `dt` definition and "keep the clock", `pace` coercion, copies carrying their `pace`, and the moved-event example.
- [ ] **Step 6: Commit** `feat(sol): computed dt, coerced pace, independent replace copies`.

### Task 3: Duration arithmetic, broadcasting, `least`/`greatest`, type errors

**Files:**
- Modify: `sol/src/main/java/com/sol/expr/ExpressionEvaluator.java` (`compare`, `arithmetic`, `evalFunction`)
- Create: `sol/src/test/java/com/sol/expr/ExpressionArithmeticTest.java`
- Docs: `docs/sol-specification.md` Mathematical, Relational, Time & Duration

**Interfaces:**
- Consumes: Task 2 (`dt` on events, `pace` coercion of list values).
- Produces: new functions `least(a, b)` and `greatest(a, b)`, plus the broadcasting rules below. `min`/`max`/`sum`/`avg` stay single-list aggregates, unchanged.

Rules:

| Left | Op | Right | Result |
|---|---|---|---|
| Duration | `+ -` | Duration | Duration |
| Duration | `* /` | Number | Duration (`/ 0` → recorded null) |
| Number | `*` | Duration | Duration |
| Duration | `/` | Duration | Double (ratio) |
| Number | `+ - * / ^` | Number | Double (as today) |
| Instant | (existing rules) | | unchanged |
| anything else | | | recorded null, reason starting `type error:` |

Broadcasting:
- A `List` operand (a tag broadcast) applies the operator element-wise; the other operand may be a scalar or a list of the same length.
- Lists of different lengths give a recorded null with reason `length mismatch`.
- A `null` element yields a `null` element and records nothing.
- The same broadcasting applies to `< > <= >=`, `least` and `greatest`.
- `least`/`greatest` need operands of one kind (Duration/Duration, Number/Number or Instant/Instant); otherwise `type error:`.

- [ ] **Step 1: Write the failing tests.** Use a helper `Object out(String expr)` that runs `match X(a)+\nset out = <expr>` on X events at 0s, 10s and 40s (dt `[0, 10s, 30s]`) and returns `r.sequence().dim("out")`, plus a helper that returns the unexpected-null reasons.
  - `@ParameterizedTest durationArithmetic(expr, expected)`:
    - `2s * 3` → 6s
    - `3 * 2s` → 6s
    - `10s / 4` → 2500ms
    - `6s / 2s` → `3.0`
    - `1s + 500ms` → 1500ms
    - `2s - 5s` → −3s
    - `1 + 2` → `3.0`
  - `@ParameterizedTest leastGreatest`:
    - `least(2s, 5s)` → 2s
    - `greatest(2s, 5s)` → 5s
    - `least(3, 1.5)` → `1.5`
  - `@ParameterizedTest broadcasts(expr, expectedList)`:
    - `X.dt / 10` → `[0s, 1s, 3s]`
    - `least(X.dt, 20s)` → `[0s, 10s, 20s]`
    - `X.dt > 5s` → `[false, true, true]`
    - `X.dt * 2` → `[0s, 20s, 60s]`
  - `@ParameterizedTest typeErrorsAreRecorded(expr)` over `'a' + 1`, `2s + 1`, `least(2s, 5)`, `2s * 'x'`: `out` is null and a reason starts with `type error:`.
  - `lengthMismatchIsRecorded`: `match X(a)+ >> Y(b)+` on a, a, b gives `X.dt + Y.dt` = null, with reason `length mismatch`.
  - `setPaceFromBroadcastSetsEachEvent`: `match X(a)+\nset X.pace = X.dt / 10` → pace `[0s, 1s, 3s]`.
- [ ] **Step 2: Run, expect FAIL:** `mvn -q -pl sol test -Dtest=ExpressionArithmeticTest`.
- [ ] **Step 3: Implement** the table and the broadcasting rules in `arithmetic` and `compare`, and add `least`/`greatest` to the eager branch of `evalFunction`. Arithmetic and unary minus stop using the silent `toDouble` fallback; `toDouble` stays for the aggregates.
- [ ] **Step 4: Run, expect PASS:** `mvn -q -pl sol test`. If an existing test relied on `Duration / n` being a double, rule on it in the ledger: the spec makes it a Duration.
- [ ] **Step 5: Document** the table, broadcasting, `least`/`greatest` vs the `min`/`max` aggregates, and the `type error:` nulls.
- [ ] **Step 6: Commit** `feat(sol): element-wise duration arithmetic, least/greatest, type errors`.

### Task 4: `after(Tag)`

**Files:**
- Modify: `sol/src/main/java/com/sol/model/Tag.java` (static resolver)
- Modify: `sol/src/main/java/com/sol/expr/EvalContext.java` (`tag`)
- Modify: `sol/src/main/java/com/sol/engine/SolEngine.java` (`applySetTarget`, `applyReplace`)
- Modify: `sol/src/main/java/com/sol/parser/SolParser.java` (`parseAtom`, `parseReplace`)
- Create: `sol/src/test/java/com/sol/engine/SolAfterTagTest.java`
- Docs: `docs/sol-specification.md` Tags section

**Interfaces:**
- Consumes: Task 1 (space-free targets, so `after(B).pace` arrives intact); Tasks 2 and 3.
- Produces: `public static Tag Tag.resolve(String name, Sequence seq, Map<String, Tag> tags)`. It returns:
  - `SEQ`: the whole sequence;
  - `after(X)`: `Tag("after(X)", X.to(), seq.size())` when X exists, else `null`;
  - otherwise `tags.get(name)`.

  The parser produces the tag name `after(X)` in `TagRef`/`DimRef`/`ArraySlice` and in `ReplaceOp.tagName`.

- [ ] **Step 1: Write the failing tests**, with events a@0s, b@60s, c@160s, d@170s and `match A(a) >> B(b)` unless stated otherwise.
  - `afterCoversTheEventsAfterTheTag`: `set out = length(after(B))` → `2`.
  - `setAfterPaceCapsTheRest`: `set after(B).pace = least(after(B).dt, 30s)` → c.pace 30s, d.pace 10s; a and b have no pace.
  - `afterTheLastEventIsEmpty`: `match A(a) >> * >> D(d)\nset out = length(after(D))` → `0`.
  - `afterAMissingTagIsANoOp`: `set after(Z).pace = 1s` → no pace on any event; `set out = length(after(Z))` → null, with an unexpected null recorded.
  - `replaceAfterRemovesTheRest`: `replace after(B) with null` → names `[a, b]`.
  - `afterTagIsNotKeptAsATag`: after the replace above, `r.tags()` has no key starting with `after(`.
- [ ] **Step 2: Run, expect FAIL:** `mvn -q -pl sol test -Dtest=SolAfterTagTest`.
- [ ] **Step 3: Implement.**
  - In `parseAtom`, the identifier `after` followed by `(` reads `ident )` and continues as a tag named `after(<ident>)` (slice and `.dim` handling as for any tag). `parseReplace` accepts the same form.
  - `EvalContext.tag`, `applySetTarget` and `applyReplace` resolve through `Tag.resolve`.
  - `applyReplace` doesn't `put` a derived `after(...)` tag into the new tag map.
- [ ] **Step 4: Run, expect PASS:** `mvn -q -pl sol test`.
- [ ] **Step 5: Document** `after(Tag)` with the "from this point on" example from the spec.
- [ ] **Step 6: Commit** `feat(sol): after(Tag) denotes the events after a tag`.

### Task 5: Source ranges for pattern elements; element spans in the result

**Files:**
- Modify: `sol/src/main/java/com/sol/parser/TokenStream.java` (keep offsets)
- Modify: `sol/src/main/java/com/sol/parser/SolParser.java` (`parsePattern`, `parsePatternElement`)
- Modify: `sol/src/main/java/com/sol/engine/SolOperation.java` (`PatternElement`)
- Modify: `sol/src/main/java/com/sol/engine/MatchEngine.java`
- Modify: `sol/src/main/java/com/sol/engine/SolEngine.java`
- Modify: `sol/src/main/java/com/sol/engine/SolResult.java`
- Create: `sol/src/test/java/com/sol/parser/PatternPositionTest.java`
- Create: `sol/src/test/java/com/sol/engine/ElementSpanTest.java`

**Interfaces:**
- Produces:
  - `record SolOperation.SourceRange(int start, int end)`: character offsets into the query string passed to `SolParser.parse`, end exclusive.
  - `PatternElement` gains a 6th component, `SourceRange range`, and keeps a 5-argument constructor that sets `range = null`.
  - `record SolResult.ElementSpan(int element, int from, int to)`, where `element` is the index in the `MatchOp`/`MatchSplitOp` `pattern()` list (anchors included).
  - `SolResult` gains `int matchOperation`: the index in the operation list of the last match operation, `-1` if none. It also gains `List<ElementSpan> elementSpans`: the spans of that match (the first occurrence for `match split`), indexed into the sequence as it stood right after that match, empty when it didn't match. The 4-argument `SolResult` constructor stays and delegates with `-1, List.of()`.
  - A zero-count element (a `*` that took no events) still gets a span with `from == to`.

- [ ] **Step 1: Write the failing parser tests** in `PatternPositionTest`. For each case, assert `q.substring(range.start(), range.end())` per element.
  - `match A(a) >> * >> B(b)+ if A.x = 1` → `["A(a)", "*", "B(b)+"]`.
  - `// note\nmatch start >> A(a) >> end` → `["start", "A(a)", "end"]`.
  - `match  Tag( x | y ){2,3}` → `["Tag( x | y ){2,3}"]`.
  - `quotedStringsKeepCommentsAndSpaces`: `match A(a)\nfilter SEQ.x = 'a  //b'` parses, and the filter's literal is `"a  //b"`.
- [ ] **Step 2: Write the failing engine tests** in `ElementSpanTest`, on a, x, y, b, c:
  - `match A(a) >> * >> B(b)` → `matchOperation 0`, spans `[(0,0,1), (1,1,3), (2,3,4)]`.
  - `match A(a) >> * >> X(x)` on a, x → the gap span is `(1,1,1)`.
  - `match Z(z)` → `matchOperation 0`, spans empty.
  - `match A(a)\nfilter MATCHED\nmatch B(b)` → `matchOperation 2`, spans `[(0,3,4)]`.
  - `match split A(a)` on a, b, a → spans `[(0,0,1)]`.
  - `match start >> A(a)` → spans `[(0,0,0), (1,0,1)]`. The start anchor spans nothing.
- [ ] **Step 3: Run, expect FAIL:** `mvn -q -pl sol test -Dtest='PatternPositionTest,ElementSpanTest'`.
- [ ] **Step 4: Implement.**
  - `TokenStream` scans the original source with one regex whose alternatives are, in order: quoted string, comment `//[^\n]*` (skipped), operators, punctuation, word. It keeps each token's start and end, and exposes `int peekStart()` and `int lastEnd()`.
  - `parsePatternElement` and the anchor and `*` branches record `new SourceRange(start, lastEnd())`, where the range includes the quantifier.
  - `MatchEngine` records a span per non-anchor element through the recursion, mapped back to its index in the full pattern; anchors get `(i, pos, pos)`.
  - `MatchOccurrence` and the `tryMatch` result carry the spans.
  - `SolEngine` threads `matchOperation` and the spans into `SolResult`.
- [ ] **Step 5: Run, expect PASS:** `mvn -q -pl sol test`.
- [ ] **Step 6: Commit** `feat(sol): source ranges for pattern elements and per-element match spans`.

### Task 6: Parameters (`param` / `$name`)

**Files:**
- Create: `sol/src/main/java/com/sol/parser/SolProgram.java`
- Create: `sol/src/main/java/com/sol/parser/SolParamException.java`
- Create: `sol/src/main/java/com/sol/parser/ParamBinder.java`
- Modify: `sol/src/main/java/com/sol/expr/Expr.java` (`ParamRef`)
- Modify: `sol/src/main/java/com/sol/expr/ExpressionEvaluator.java`
- Modify: `sol/src/main/java/com/sol/parser/SolParser.java`
- Create: `sol/src/test/java/com/sol/parser/SolParamsTest.java`
- Docs: `docs/sol-specification.md`, new "Parameters" section

**Interfaces:**
- Produces:
  - `record Expr.ParamRef(String name)`. Evaluated unbound, it records a null with reason `unbound parameter $<name>`.
  - `record SolProgram(List<ParamDecl> params, List<SolOperation> operations)`, with nested `record ParamDecl(String name, Object defaultValue)`, where `defaultValue` is a `Duration`, `Long`, `Double`, `String` or `Boolean`. Its method `List<SolOperation> bind(Map<String, ?> overrides)` returns the operations with every `ParamRef` replaced by a `Literal`.
  - `SolParser.parseProgram(String)`. `SolParser.parse(String)` becomes `parseProgram(q).bind(Map.of())`, so existing callers get the defaults.
  - `SolParamException(String name, String message)` extends `RuntimeException` and has a `name()` accessor. Phase 2 maps it to `400`.
- Override coercion in `bind`:

| Declared default | Accepted override |
|---|---|
| Duration | `Duration`, or a `String` in SOL duration syntax (`"500ms"`, `"2min"`) |
| Long | `Integer` or `Long` |
| Double | any `Number` (widened) |
| String | `String` |
| Boolean | `Boolean` |

  Anything else throws `SolParamException` with message `parameter <name> expects <duration|integer|number|string|boolean>`; an unknown name gives `unknown parameter <name>`.

- [ ] **Step 1: Write the failing tests** in `SolParamsTest`, on events a@0s, b@60s.
  - `defaultIsUsed`: `param cap = 2s\nmatch A(a) >> B(b)\nset B.pace = least(B.dt, $cap)`, bound with `Map.of()` → b.pace 2s.
  - `@ParameterizedTest overrideIsUsed`: `"500ms"` → 500ms; `Duration.ofSeconds(1)` → 1s.
  - `parseAppliesDefaults`: `SolParser.parse("param min = 2\nmatch A(a)+\nfilter length(A) >= $min")` on a, a → matched; on a alone → filtered out.
  - `negativeDefault`: `param x = -5` → default `-5L`.
  - `@ParameterizedTest parseErrors(query, messageFragment)`:
    - `match A(a)\nset A.pace = $nope` → `unknown parameter $nope`
    - `param x = 1\nparam x = 2\nmatch A(a)` → `duplicate parameter x`
    - `match A(a)\nparam x = 1` → `param must come before the first operation`
    - `param x = A.ts\nmatch A(a)` → `param x needs a literal default`
  - `@ParameterizedTest bindErrors(declaration, override, messageFragment)`:
    - `2s` ← `5` → `expects duration`
    - `3` ← `"x"` → `expects integer`
    - `true` ← `"yes"` → `expects boolean`
    - unknown name `y` → `unknown parameter y`
  - `@ParameterizedTest widening`: `3` ← `Integer 5` → `5L`; `1.5` ← `2` → `2.0`.
  - `unboundRefIsRecorded`: executing `parseProgram(q).operations()` without binding records `unbound parameter $cap`.
- [ ] **Step 2: Run, expect FAIL:** `mvn -q -pl sol test -Dtest=SolParamsTest`.
- [ ] **Step 3: Implement.**
  - Add `param` to `OPERATION_KEYWORDS`, so a late `param` ends the previous operation and `parseOperations` reports it.
  - Leading `param <ident> = [-]<literal>` lines become `ParamDecl`s.
  - `parseAtom` turns a word token starting with `$` into `ParamRef`, after checking the name is declared.
  - `ParamBinder` rewrites `Expr` trees in every operation: match conditions, filter, set, replace `dims`, combine aggregations.
- [ ] **Step 4: Run, expect PASS:** `mvn -q -pl sol test`.
- [ ] **Step 5: Document** the Parameters section: syntax, the types, the four parse errors, and the override table.
- [ ] **Step 6: Commit** `feat(sol): named parameters with typed defaults`.

### Task 7: The scheduling function

**Files:**
- Create: `sol/src/main/java/com/sol/engine/Schedule.java`
- Create: `sol/src/test/java/com/sol/engine/ScheduleTest.java`
- Docs: `docs/sol-specification.md` Timing section

**Interfaces:**
- Consumes: Task 2 (`pace` stored as a `Duration`).
- Produces: `public record Schedule(List<Duration> waits, List<Duration> offsets, Duration total)` with `public static Schedule of(List<Event> events, double speed)`.
  - `dt` is recomputed from `ts` in the given order, with the same formula as the engine, so the function is also correct for events that never went through the engine.
  - A `pace` that is a `Number` counts as milliseconds. A negative `pace` counts as `0`. A `pace` of any other type is ignored, and `dt / speed` is used instead.
  - `dt / speed` is computed as `Duration.ofNanos(Math.round(dt.toNanos() / speed))`.
  - `speed` that is not finite or is ≤ 0 throws `IllegalArgumentException`.
  - `total` is the last offset, or `Duration.ZERO` when there are no events.

- [ ] **Step 1: Write the failing tests.**
  - `@ParameterizedTest(name = "{0}") waits(name, events, speed, expectedWaits, expectedOffsets)`, with ts in seconds and pace per event:
    - "speed 1 keeps recorded gaps": 0, 10, 40 @1 → waits `[0, 10, 30]`, offsets `[0, 10, 40]`
    - "speed 2 halves": @2 → waits `[0, 5, 15]`
    - "pace overrides one event": pace 1s on the third → waits `[0, 10, 1]`
    - "pace on the first event delays the start": pace 3s on the first → waits `[3, 10, 30]`
    - "reorder clamps to zero": 0, 40, 10 → waits `[0, 40, 0]`
    - "number pace is milliseconds": pace `1500` → `1.5s`
    - "negative pace is zero": pace `Duration.ofSeconds(-2)` → `0`
  - `@ParameterizedTest @ValueSource(doubles = {0, -1, Double.NaN, Double.POSITIVE_INFINITY}) rejectsBadSpeed`.
  - `emptyScheduleIsZero`.
  - End to end through `SolParser.parse` + `SolEngine.execute` (spec-required cases), on a@0, b@60, c@180:
    - `filterKeepsTheClock`: `match A(a) >> B(b) >> C(c)\nreplace B with null` at speed 1 → waits `[0, 180s]`
    - `paceSurvivesALaterFilter`: `match A(a) >> B(b)\nset B.pace = 1s\nfilter MATCHED` → waits `[0, 1s, 120s]`
    - `reorderClampsToZero`: the moved-event SOL from Task 2 → waits `[0, 120s, 0]`
- [ ] **Step 2: Run, expect FAIL:** `mvn -q -pl sol test -Dtest=ScheduleTest`.
- [ ] **Step 3: Implement** `Schedule.of`.
- [ ] **Step 4: Run, expect PASS:** `mvn -q -pl sol test`.
- [ ] **Step 5: Document** in the Timing section: the wait formula, speed, offsets, and that preview and replay share this function.
- [ ] **Step 6: Commit** `feat(sol): pure scheduling function for replay timing`.

### Task 8: Adapter reserved names; copy and duplicate behaviour through the mapper

**Files:**
- Modify: `joxette-sol/src/main/java/com/joxette/sol/EntityRecordAdapter.java:39-60`
- Create: `joxette-sol/src/test/java/com/joxette/sol/EntityRecordAdapterTest.java`
- Modify: `joxette-sol/src/test/java/com/joxette/sol/SolResultMapperTest.java`
- Docs: `docs/sol-specification.md` "Mapping to Joxette" section

**Interfaces:**
- Consumes: `Event.RESERVED_DIMS` (Task 1); independent copies (Task 2).
- Produces: payload fields whose names are in `Event.RESERVED_DIMS` are not copied into dims. The verified behaviour of section 5.6, pinned by tests, for phase 2 to build on.

- [ ] **Step 1: Write the failing test** `EntityRecordAdapterTest.payloadCannotOverrideReservedDims`. The record has offset 7, and its value (base64url JSON) is `{"offset": 99, "pace": "x", "dt": 5, "status": "ok"}`. Assert:
  - `dim("offset") == 7L`;
  - `dim("pace")` and `dim("dt")` are `null`;
  - `dim("status") == "ok"`.
- [ ] **Step 2: Write the mapper tests** in `SolResultMapperTest`, using the existing record helpers. These pin the behaviour the spec asks to verify, and may pass at once after Task 2. Record in the ledger which ones did.
  - `duplicateEmitsTheRecordTwice`: `match A(a)\nreplace A with A >> A` → `records` = `[ra, ra]`.
  - `moveEmitsTheRecordAtItsNewPosition`: a, b, c with `match A(a) >> B(b) >> C(c)\nreplace C with C >> A\nreplace A with null` → `records` = `[rb, rc, ra]`.
  - `syntheticEventsAreNotEmitted`: `replace A with N(new_event)` → `records` has no entry for it (already covered; keep if present).
- [ ] **Step 3: Install sol and run, expect the adapter test to FAIL:**
  `mvn -q -pl sol install -DskipTests && mvn -q -pl joxette-sol test -Dtest=EntityRecordAdapterTest`.
- [ ] **Step 4: Implement:** in `toEvent`, copy only those value entries whose key is not in `Event.RESERVED_DIMS`.
- [ ] **Step 5: Run, expect PASS:** `mvn -q -pl joxette-sol test`.
- [ ] **Step 6: Check the SOL service tests, one class at a time:**
  - `mvn -q -pl joxette-service test -Dtest=SolMatchServiceBatchTest`
  - `mvn -q -pl joxette-service test -Dtest=SunburstServiceTest`

  Both should PASS. If a failure comes from events now carrying `dt`, or from `set Tag.dim` now taking effect, rule on it in the ledger and fix the test's expectation only when the spec supports the new behaviour.
- [ ] **Step 7: Document** in "Mapping to Joxette":
  - reserved names win over payload fields;
  - a copied event is sent once per copy (duplicate sends the same message twice);
  - moving uses `replace Y with Y >> X` then `replace X with null`, in that order;
  - synthetic events are not sent.
- [ ] **Step 8: Commit** `feat(joxette-sol): reserved dims win over payload; pin copy/move replay mapping`.
