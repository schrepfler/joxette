# SOL Parameters, Nested Fields and Field Hints Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Conditions in SOL do what they say (numbers, lists, quoted names, nested fields), parameter values can be tried and replayed from the UI, and the editor suggests each event's real fields and values.

**Architecture:** The zero-dependency `sol` engine gets the language changes first. The service returns the parsed `param` declarations, and a new `sol-hints` endpoint samples recent messages per event in DuckDB and reads them in Java. The editor sends parameter values and builds its completions from the hints.

**Tech Stack:** Java 25, Spring Boot 4, DuckDB/DuckLake, JUnit 5, React 19, TypeScript, CodeMirror 6, TanStack Query, vitest, Playwright.

**Spec:** `docs/superpowers/specs/2026-12-22-sol-hints-params-design.md`

## Global Constraints

- `JAVA_HOME=~/.sdkman/candidates/java/25.5.5.0+3-graal`, `unset JDK_JAVA_OPTIONS`, `mvn` (no wrapper). Service test classes run one at a time. Awaitility, never `Thread.sleep`. Prefer `@ParameterizedTest`.
- `sol/` keeps zero dependencies. No DuckDB community extension, no schema registry.
- UI uses pnpm only. Never open `application-local.yml`.
- Never stage `claude-session.txt`, `claude_session.txt`, `ui/tsconfig.tsbuildinfo`, `target/`, `.superpowers/`. Never push.
- Hint limits: newest **200** messages per event, **50** events, **100** fields per event, **256 KiB** per message, depth **6**, only `[0]` of a list, **10** values when at most **50** are distinct, texts over **128** characters never returned.
- Hints run on `streamQueryExecutor` (10 s including the queue), never on the shared connection.
- Parameter values are never put in the page URL or the saved stream.
- Hints are notes, never errors. A failed or slow hint request never delays typing, the preview or a replay.
- New REST fields are documented in `docs/openapi.json` through `SpringDocIT`.

## Review Focus

1. A saved stream with `filter SEQ.x != 5`: results change only for numbers that are equal by value, nothing else (Task 1).
2. An edit that renames a parameter with a changed value: the preview recovers by itself, without a request loop (Task 5).
3. Messages whose fields differ in kind between messages, or are null or empty lists: a kind of `mixed`, never a failure (Task 7).
4. Event names and values with quotes, dots, spaces or non-Latin letters: suggested in a form that matches (Tasks 3, 8).
5. Typing while hints load, or after they failed: today's names are still offered (Task 8).

---

### Task 1: Numbers by value, lists, quoted names and quotes

**Files:**
- Modify: `sol/src/main/java/com/sol/parser/TokenStream.java`, `sol/src/main/java/com/sol/parser/SolParser.java`, `sol/src/main/java/com/sol/parser/ParamBinder.java`, `sol/src/main/java/com/sol/expr/Expr.java`, `sol/src/main/java/com/sol/expr/ExpressionEvaluator.java`, `sol/src/main/java/com/sol/engine/SolFieldRefs.java`
- Modify: `docs/sol-specification.md`
- Test: `sol/src/test/java/com/sol/expr/ExpressionEqualityTest.java` (new), `sol/src/test/java/com/sol/parser/QuotedNamesTest.java` (new)

**Interfaces:**
- Produces: `record Expr.ListExpr(List<Expr> items) implements Expr`; `static boolean ExpressionEvaluator.valuesEqual(Object l, Object r)`; quoted strings with `''` anywhere a string stands; quoted event names in patterns, stored without quotes in `PatternElement.names()` / `excluded()`.

- [ ] **Step 1: Write the failing tests**

`ExpressionEqualityTest`, one event `a` with dims `n=Integer 5`, `d=5.0`, `big=9007199254740993L`, `s="pro"`, `nan=Double.NaN`; each row is `match A(a) if <condition>` and whether it matches:

```java
@ParameterizedTest
@CsvSource(delimiter = '|', quoteCharacter = '"', value = {
    "A[0].n = 5 | true", "A[0].n = 5.0 | true", "A[0].d = 5 | true", "A[0].n != 5 | false",
    "A[0].n = 6 | false", "A[0].n != 6 | true", "A[0].big = 9007199254740992 | false",
    "A[0].s = 5 | false", "A[0].s != 5 | true", "A[0].nan = A[0].nan | true",
    "A[0].n in (4, 5) | true", "A[0].n in (4, 6) | false", "A[0].s in ('pro', 'free') | true",
    "A[0].s in ('pro') | true", "A[0].s in ('free') | false", "'a' in SEQ.name | true", "'a' in (SEQ.name) | true",
    "A[0].missing in ('pro') | false", "A[0].s in ('free', null) | false"})
void conditionMatches(String condition, boolean expected)
```

plus `aParameterCanBeInAList` (`param p = 'pro'`, `A[0].s in ('free', $p)`, bound to the default and to `'x'`), and `fieldsInAListAreReferenced` (`SolFieldRefs.of` over `A[0].s in (A[0].n, 'x')` has dims `s` and `n`).

`QuotedNamesTest`: `match A('orders.events')`, `match 'orders.events' >> *`, `match A('x.y' | b)`, `match A(^'x.y')` against events of those names; `'O''Brien'` as a value equals `O'Brien`; `''` is the empty text; `match A('end')` names an event, not the anchor; source ranges of elements include the quotes; an unclosed quote still gives a `SolParseException`.

- [ ] **Step 2: Run them, see them fail** — `mvn -q -pl sol test -Dtest='ExpressionEqualityTest,QuotedNamesTest'`. Expected: failures on the rows above that the spec's table lists as broken.

- [ ] **Step 3: Implement**
  - Token pattern for strings: `'(?:[^']|'')*'`. One helper `unquote(String token)` removes the outer quotes and turns `''` into `'`; it replaces the `replaceAll("^'|'$", "")` and is used for event names in `parsePatternElement` and `parseEventList`.
  - `parseComparison`: after `in`, a `(` starts a comma-separated list → `ListExpr`; anything else is parsed as today.
  - `evalIn`: a `ListExpr` with one item whose value is a `List` uses that list; otherwise compares with each item through `valuesEqual`. Nulls in the list never match.
  - `valuesEqual`: two finite numbers compare exactly (through `BigDecimal`), so 2^53 + 1 isn't 2^53; NaN equals NaN as today; everything else is `Objects.equals`. Used by `=`, `!=` and `in`.
  - Handle `ListExpr` in `ParamBinder`, `SolFieldRefs` and `ExpressionEvaluator`'s switches.

- [ ] **Step 4: Run the whole module** — `mvn -q -pl sol,joxette-sol -am test`. Expected: all pass. A test that pinned the old number equality is changed only if it contradicts the spec, and is named in the report.

- [ ] **Step 5: Document** in `docs/sol-specification.md`: number equality, lists after `in`, quoted event names, `''`. Say that `=` and `!=` between numbers changed on 2026-12-22.

- [ ] **Step 6: Commit** `feat(sol): numbers equal by value, lists after in, quoted event names`

### Task 2: Nested fields

**Files:**
- Modify: `Expr.java`, `SolParser.java`, `ExpressionEvaluator.java` (paths as in Task 1), `docs/sol-specification.md`
- Test: `sol/src/test/java/com/sol/expr/NestedFieldTest.java` (new), `sol/src/test/java/com/sol/engine/SolFieldRefsTest.java`, `joxette-service/src/test/java/com/joxette/streams/StreamSequenceLoaderBatchTest.java`

**Interfaces:**
- Produces: `record Expr.DimRef(String tagName, Integer index, String dimName, List<Object> path)` with a 3-argument constructor for an empty path; path items are `String` (key) or `Integer` (position, negative from the end).

- [ ] **Step 1: Write the failing tests** — an event with `address={city: X, geo: {lat: 45.8}}`, `items=[{sku: s1}, {sku: s2}]`, `plan="pro"`; `set r = <expression>` gives:

| Expression | `r` |
|---|---|
| `A[0].address.city` | `X` |
| `A[0].address.geo.lat` | `45.8` |
| `A[0].items[0].sku`, `A[0].items[-1].sku` | `s1`, `s2` |
| `A[0].items[5].sku`, `A[0].address.zip`, `A[0].plan.x`, `A[0].address[0]` | null |
| `A.address.city` over two events, the second without `address` | `[X, null]` |
| `SEQ.address.city` | one value per event |

  Also: works in `if`, `filter`, `combine` (`max(A.address.geo.lat)`); `set A[0].address.city = 'Y'` and the same in `replace … dims` throw `SolParseException("cannot set a nested field")` with the position of the nested part; `set after(A).pace = 2s` still parses; `SolFieldRefs` lists `address`, not `address.city`.

- [ ] **Step 2: Run them, see them fail** — `mvn -q -pl sol test -Dtest='NestedFieldTest,SolFieldRefsTest'`.
- [ ] **Step 3: Implement.** After the dimension name, `parseAtom` reads `.name` and `[int]` until neither follows. Evaluation walks `Map`s and `List`s; anything else gives null through `ctx.recordNull`, as a missing index does. The broadcast view applies the path per element and stays lazy.
- [ ] **Step 4:** Add a loader test: `A[0].address.city` gives the same result from a page loaded with `SolFieldPlan.forPreview` and one with `forReplay`, for an object, a list, and a payload without the key. Run `mvn -q -pl sol,joxette-sol -am test`, then `StreamSequenceLoaderBatchTest`. Expected: pass.
- [ ] **Step 5:** Document it in `docs/sol-specification.md`.
- [ ] **Step 6: Commit** `feat(sol): read nested fields`

### Task 3: The UI's SOL text tools know the new forms

**Files:**
- Modify: `ui/src/components/sol-language.ts`, `ui/src/components/sol-editor/solEdits.ts`, `ui/src/components/sol-editor/StreamEditor.tsx` (`defaultStreamSol`), `ui/src/components/sol-editor/elementMenus.ts`
- Test: `ui/src/components/sol-language.test.ts`, `ui/src/components/sol-editor/solEdits.test.ts`, `ui/src/components/sol-editor/elementMenus.test.ts`, `joxette-sol/src/test/java/com/joxette/sol/EditorTemplatesTest.java`

**Interfaces:**
- Produces in `solEdits.ts`: `solString(value: string): string` (doubles `'`, never refuses), `patternEvent(name: string): string` (the bare name when it is a plain, unreserved name, else quoted).
- Changes in `makeCompletionProvider`: field paths `$.value.a.b` are offered only as `a.b` after a tag's dot; `$.…` paths are never offered.

- [ ] **Step 1: Failing tests:** `solString("O'Brien")` is `'O''Brien'`; `patternEvent('orders.events')` is `'orders.events'` in quotes and `patternEvent('home')` is `home`; naming an unnamed `'orders.events'` gives a tag made of its letters and digits (`Orders_events('orders.events')`); "Only sessions with", "Exclude this entity", "Add to pattern here", "Rename tag" and "Keep only this path" work on such names; a new stream over topic-named events starts with quoted names; completion after `$` lists only parameters; highlighting treats `'O''Brien'` as one string.
- [ ] **Step 2: Run, see them fail** — `cd ui && pnpm exec vitest run src/components/sol-language.test.ts src/components/sol-editor/solEdits.test.ts src/components/sol-editor/elementMenus.test.ts`.
- [ ] **Step 3: Implement.** Follow every caller of `solString` and `isPatternEvent`; items disabled only because a name couldn't be written become available.
- [ ] **Step 4:** Add the lines these edits write to `EditorTemplatesTest`, each matching an event of that name.
- [ ] **Step 5:** Run full vitest, `tsc -b --noEmit` and `mvn -q -pl sol,joxette-sol -am test`. Expected: pass.
- [ ] **Step 6: Commit** `feat(ui): SOL edits write quoted names and values, no invalid field paths`

### Task 4: The server returns the parameters

**Files:**
- Create: `joxette-service/src/main/java/com/joxette/streams/SolParam.java`
- Modify: `sol/src/main/java/com/sol/parser/SolParamException.java`, `SolProgram.java`, `joxette-service/.../replay/SolMatchService.java`, `.../streams/StreamDefinition.java` or a response type in `StreamController.java`, `.../api/error/GlobalExceptionHandler.java`, `docs/error-handling.md`, `docs/openapi.json`
- Test: `joxette-service/src/test/java/com/joxette/streams/SolParamTest.java` (new), `SolMatchServicePageTest`, `StreamDefinitionRepositoryTest`, `CassetteControllerSolExamplesPageTest`

**Interfaces:**
- Produces: `record SolParam(String name, String type, Object defaultValue)` with JSON names `name`, `type`, `default`; `static List<SolParam> SolParam.of(SolProgram)`; `SolBatchResult.params`; `solParams` on stream answers; `params` on `ERR_SOL_PARAM` problems; `SolParamException.declared()` → `List<ParamDecl>`.

- [ ] **Step 1: Failing tests:** every type with its wire name (`duration`, `integer`, `number`, `string`, `boolean`); durations `0s`, `1.5s`, `90s`, `2h`, `1d`, `-2s`, `1ms` print as text that `SolParser.parseDurationLiteral` reads back to the same value; order as declared; `[]` without any, in page and count mode; a stream without SOL or with broken SOL has no `solParams` and still loads; `PUT` with `solParams` in the body ignores it; an unknown name and a wrong type both give a 400 whose `params` lists the declarations, for `sol-examples` and `sol-groups`.
- [ ] **Step 2: Run, see them fail**, one class at a time: `mvn -q -pl joxette-service -am test -Dtest=SolParamTest -Dsurefire.failIfNoSpecifiedTests=false`.
- [ ] **Step 3: Implement.** `solParams` is computed when a stream is read and is never stored.
- [ ] **Step 4:** Run the four classes, `StreamReplayServiceTest`, then `SpringDocIT` to regenerate `docs/openapi.json`. Expected: pass.
- [ ] **Step 5: Commit** `feat: SOL parameters in preview and stream answers`

### Task 5: Parameters panel in the editor

**Files:**
- Create: `ui/src/components/sol-editor/solParams.ts`, `ui/src/components/sol-editor/ParametersPanel.tsx`, tests beside them
- Modify: `ui/src/api/client.ts`, `useStreamPreview.ts`, `useSolGroups.ts`, `StreamEditor.tsx`, `solEdits.ts`

**Interfaces:**
- Produces: `type ParamValue = string | number | boolean`; `interface SolParam { name: string; type: 'duration'|'integer'|'number'|'string'|'boolean'; default: ParamValue }`; `parseParam(p: SolParam, text: string): { value: ParamValue } | { problem: string }`; `keepFitting(values, params)` → the values whose name and type are still declared; `setDefaultsEdit(query, values): SolEdit | Refusal`; `StreamPreviewInput.params` and `SolGroupsInput.params` (`Record<string, ParamValue>`); `StreamPreviewState.params: SolParam[]`.

- [ ] **Step 1: Failing tests**
  - `parseParam`: `2min` and `90s` for a duration, `abc` gives `Use a duration like 2s, 5min, 1h`; `1.5` for an integer gives `Use a whole number`; text is taken as typed, also when empty.
  - Panel: absent without parameters; inputs in order with `default 5min`; a change sends `params` in the preview after the debounce and in `sol-groups`, and leaves the query text alone; an invalid value sends nothing, shows its problem and marks the preview as not current; **Set as default** rewrites only the changed `param` literals and one undo restores the text; **Reset** goes back to the defaults; both are disabled without changes.
  - Only values that differ from the default are sent.
  - Recovery: with `cap` changed, the query renames it to `limit`; the first answer is `ERR_SOL_PARAM` with `params: [limit]`; the UI drops `cap` and asks exactly once more. A second `ERR_SOL_PARAM` is shown as an error, not retried.
  - Nothing about values appears in the URL or in the body of Save.
- [ ] **Step 2: Run, see them fail.**
- [ ] **Step 3: Implement.** Values live in `StreamEditor` state; the debounce covers query and values together; both hooks have the values in their query key.
- [ ] **Step 4:** Full vitest and tsc. Expected: pass.
- [ ] **Step 5: Commit** `feat(ui): try SOL parameter values in the editor`

### Task 6: Parameters when timing and replaying

**Files:**
- Modify: `TimingPanel.tsx`, `solEdits.ts`, `StreamReplayDialog.tsx`, `StreamEditor.tsx` in `ui/src/components/sol-editor/`, `ui/e2e/sol-stream-editor.e2e.ts`, `EditorTemplatesTest.java`
- Test: `TimingPanel.test.tsx`, `solEdits.test.ts`, `StreamReplayDialog.test.tsx`

**Interfaces:**
- Consumes: `SolParam`, `parseParam`, `ParamValue` (Task 5), `StreamDefinition.solParams` (Task 4).
- Produces: `TimingRule` kinds `cap` and `fixed` take an optional `param?: string`; `freeParamName(query: string, base: 'cap' | 'wait'): string`; dialog prop `initialParams?: Record<string, ParamValue>`; `ParameterInputs` shared by panel and dialog.

- [ ] **Step 1: Failing tests**
  - Timing: "Use a parameter" appears for **Cap at** and **Fixed wait** only; the name starts as `cap` or `wait`, `cap2` when taken; applying on `match a >> * >> b` gives `param cap = 2s` as the first line and `set Gap1.pace = least(Gap1.dt, $cap)`; with existing `param` lines it goes after the last; one undo removes both; `1x` and a taken name block Apply with a reason.
  - Dialog: lists `solParams` with `initialParams` or the defaults; estimate and replay carry the changed values; changing one asks for a new estimate; an invalid one disables Start and is the reason shown; inputs are disabled while running; a stream without parameters shows nothing.
- [ ] **Step 2: Run, see them fail.**
- [ ] **Step 3: Implement.** Offsets of the element edits must account for the inserted first line. Add the written SOL to `EditorTemplatesTest`.
- [ ] **Step 4:** One e2e flow: cap a gap with a parameter, change it in the panel, see the request carry it, save, open the dialog, start with another value. Run vitest, tsc, the Playwright spec and `mvn -q -pl sol,joxette-sol -am test`. Expected: pass.
- [ ] **Step 5: Commit** `feat(ui): make a wait a parameter and set parameters when replaying`

### Task 7: The hints endpoint

**Files:**
- Create in `joxette-service/src/main/java/com/joxette/streams/hints/`: `SolHints.java` (answer records), `FieldHintSampler.java`, `SolHintsService.java`
- Modify: `CassetteController.java`, `docs/stream-timeline.md`, `CLAUDE.md` (API table), `docs/openapi.json`, `docs/benchmarks/2026-12-21-sol-preview-loading.md`
- Test: `joxette-service/src/test/java/com/joxette/streams/hints/FieldHintSamplerTest.java`, `SolHintsServiceTest.java`

**Interfaces:**
- Produces: `GET /cassettes/entities/{entityType}/sol-hints` as in the spec; `SolHints(int sampledPerEvent, List<EventHints> events, boolean eventsCut)`, `EventHints(String name, int sampled, List<FieldHint> fields)`, `FieldHint(String name, String kind, boolean indexed, double present, int distinct, List<ValueCount> values, String example, Object min, Object max)`.

- [ ] **Step 1: Measure first** (the controller runs this, with the fixture data on the local storage container, whose clock must agree with the host). Cold and warm, for a 7-day window and without a window:
  - *Per event:* rank `(event, position)` over the narrow columns only, keep 200 per event and the 50 events with the newest messages, then join back to read `kafka_value`.
  - *Newest 5000:* the newest 5000 messages of the window, plus the list of event names.

  Rule: use *per event* when it takes under 2 s cold with a 7-day window, else *newest 5000*, where events outside the sample come with `sampled: 0`. Write the numbers and the choice into the benchmark document before building.

- [ ] **Step 2: Failing tests**
  - Sampler: kinds `text`, `number`, `boolean`, `date`, `list`, `mixed`; null leaves the kind alone, a field that is only null is `text`; `2026-12-01` and `2026-12-01T10:00:00Z` are dates, `20261201` isn't; one non-date text makes it `text`; `min`/`max` compare numbers as numbers (3 < 12.5) and dates as time; 50 distinct values give the 10 most common, by count then value, 51 give an `example` only; a text of 129 characters counts as distinct and is never returned; nested names, `items[0].sku`, depth 7 left out; keys that aren't plain names left out; a payload field `name` or `key` left out with everything below it; broken JSON and non-objects count as sampled; at most 100 fields, the most present ones.
  - Service: event names by message type, else topic; a rare event next to a busy one gets hints (or `sampled: 0` under the fallback); the window is applied; 51 events give 50 and `eventsCut`; the same message recorded twice counts once; an index field whose expression is `$.tier` has the stats of `tier` and its declared kind, one from a header only name and kind; an index field wins over a payload key named `ix_…`; unknown type 404; a type without a table gives no events; a timeout is a 503; a cancelled `requestId` ends with `ERR_REQUEST_CANCELLED`.
- [ ] **Step 3: Run, see them fail**, one class at a time.
- [ ] **Step 4: Implement** on `streamQueryExecutor`, with `requestId` handled as in `sol-examples`. No server cache.
- [ ] **Step 5:** Run both classes and `SpringDocIT`. Document the endpoint. Expected: pass.
- [ ] **Step 6: Commit** `feat: sampled field hints per event`

### Task 8: Hints in the editor

**Files:**
- Create: `ui/src/components/sol-hints.ts`, `ui/src/components/sol-hints.test.ts`
- Modify: `ui/src/components/sol-language.ts`, `SolEditor.tsx`, `StreamEditor.tsx`, `ui/src/api/client.ts`, `EditorTemplatesTest.java`
- Test: `sol-language.test.ts`, `StreamEditor.test.tsx`

**Interfaces:**
- Consumes: the `sol-hints` answer (Task 7), `solString` (Task 3).
- Produces: `solHints(entityType, { from, to }, signal)` in the API client; `SolLanguageOptions.hints?: SolHints`; `eventsOfTag(query: string, tag: string): string[] | null` (null = can't tell); `fieldAt(query: string, pos: number): { tag: string; index: string | null; field: string } | null`.

- [ ] **Step 1: Failing tests**
  - `eventsOfTag`: `A(checkout | view)` gives both; `checkout` unnamed, `A()`, `A(^x)`, `SEQ`, `PREFIX` give null; quoted names come without quotes.
  - Fields: after `A[0].` only that tag's events' fields, most present first, detail `text · 92%`; index fields `number · indexed`; all events' fields when the tag isn't clear, a field in several events once; `dt`, `pace` and the other built-ins stay.
  - Index: in `if A.pl|` picking `plan` writes `A[0].plan`; in `max(A.am|` it writes `A.amount`; for `A(view)+` both `A[0].` and `A[-1].` are offered.
  - Values: after `A[0].plan = ` the common values quoted with counts, `'O''Brien'` included; numbers and booleans unquoted; also after `!=` and inside `in (`; none for a field with only an example.
  - Notes, severity `info`: an unknown field, "not seen in the 200 recent checkout messages"; `A.plan = 'pro'` in a condition, "A.plan is a list and never equals one value; use A[0].plan", with a fix that writes it. Neither appears without hints.
  - Loading and failure: completion gives today's names; no error toast; the preview isn't delayed. Hints are asked once per type and window and kept 10 minutes.
- [ ] **Step 2: Run, see them fail.**
- [ ] **Step 3: Implement.** Changing the hints must not rebuild the editor's state or lose the undo history.
- [ ] **Step 4:** In `EditorTemplatesTest`, one row per kind of suggestion, evaluated against an event holding that value: it must match, not only parse. Run vitest, tsc and `mvn -q -pl sol,joxette-sol -am test`. Expected: pass.
- [ ] **Step 5: Commit** `feat(ui): suggest each event's fields and values`

### Task 9: Parameter suggestions, docs and final checks

**Files:**
- Modify: `ParametersPanel.tsx`, `StreamReplayDialog.tsx`, `sol-hints.ts`, `ui/e2e/sol-stream-editor.e2e.ts`, `docs/stream-timeline.md`, `CLAUDE.md`, `docs/superpowers/plans/2026-12-21-sol-replay-streams-followups.md`, `docs/benchmarks/2026-12-21-sol-preview-loading.md`
- Test: `ParametersPanel.test.tsx`, `sol-hints.test.ts`

**Interfaces:**
- Produces: `fieldOfParam(query: string, name: string): { tag: string; field: string } | null`, the field a parameter is compared with (`=`, `!=`, `<`, `>`, `<=`, `>=`, either side, or in an `in` list).

- [ ] **Step 1: Failing tests:** `A[0].plan = $plan`, `$min <= A[0].amount` and `A[0].plan in ('x', $plan)` find the field; the input then offers the field's values and still takes any text; a number shows `0.5 to 940 in recent messages`; without a field or hints it is a plain input. The dialog behaves the same when opened from the editor.
- [ ] **Step 2: Run, see them fail. Step 3: Implement. Step 4: Run, see them pass.**
- [ ] **Step 5:** One e2e flow: complete a field, pick a value, see the note for an unknown field.
- [ ] **Step 6:** Time the preview's first page on `main` and the branch on the fixture data, two runs each, alternating; more than 10 % slower stops the task for a look. Add hint times.
- [ ] **Step 7:** Document for users (parameters, nested fields, hints and their limits). In the follow-ups document mark parameters as done and list what is left of phase 5.
- [ ] **Step 8: Commit** `feat(ui): parameter inputs suggest values`, `docs: SOL parameters and hints`
