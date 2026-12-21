# SOL replay streams — rulings and follow-ups (phases 2 and 3)

The decisions taken while executing phase 2 (server) and phase 3 (editor), and the minor findings
that were deferred. Phases 2 and 3 are on `main` (`0553f3e5`). The working notes they came from
have been deleted; this file is the record.

- Spec: `docs/superpowers/specs/2026-12-21-sol-replay-stream-editor-design.md`
- Plans: `2026-12-21-sol-replay-streams-phase2-server.md`, `2026-12-21-sol-replay-streams-phase3-editor.md`

Each ruling reads: what was decided — why — what it costs if wrong.

## Phase 2 rulings (server)

- `builtin-split-on-gap`: if the plan's template didn't parse, substitute the closest valid SOL — the spec wants a split-on-gap recipe, the exact text was the plan's guess — a recipe with slightly different text.
- No "remove consecutive repeats" recipe — SOL has no back-references — one fewer built-in.
- Stream window `to` is **inclusive** everywhere, matching `streamEntityEvents` — preview and replay must not disagree — a one-row edge difference from a half-open convention.
- The removed-event test uses a named element — `replace` needs a tag, the brief's `replace search` isn't valid SOL — none.
- Empty tag/gap segments are omitted like prefix/suffix; `timestamps` are post-pipeline event timestamps — brief silent — the UI may want empty placeholders later.
- `StreamTimelineIT` needs Docker (the plan said only Task 7 did) — written and compiled, run when Docker is up — IT unverified until then.
- Scheduling: `sleepUntil` takes an absolute `nanoTime` target; a `firstTs` before the window start gives start offset 0; `speed` must be finite and > 0; ties order by (offset, entityId, index) — brief silent — small API reshapes.
- `emit` checks the interrupt flag on every iteration, not only in `sleepUntil` — a catch-up burst at high speed would otherwise ignore an SSE cancel — none.
- Kept the security fix that runs the API-key filter on async dispatch — it tightens (same check on async) and fixes broken POST SSE streams — if wrong, double-auth overhead on async dispatch only.
- Preview and replay both schedule over **all** post-pipeline events (synthetic included); replay sends only the record-mapped ones at their full-schedule offsets — spec anti-goal "preview and replay must not disagree" — none.
- Estimate semantics: `replayedMs` = max sent offset over the ≤ 500-session sample (no sleep/send); `messages` = window rows before SOL; single entity → `entities = 1`, `messages` = loaded rows; target fields ignored — brief silent — may need tuning.
- I5: the earliest session start is the time origin (spec §3; the plan's Task 6 had deviated) — none.
- I7: session starts are paged 10 000 at a time on the shared connection, not on a `duplicate()` — simplest, bounded memory — each page's shared-lock hold grows; revisit if windows hold > 1M entities.
- I4: 15 s SSE comment heartbeat while sleeping; a failed write cancels — small extra traffic.
- Final-review minors M1–M6 fixed in the same wave; M7 and the rest deferred (below).
- The PRESERVE check lives in `ReplayTargetTopics.checkPreserve` (controller, after target creation, before the stream opens), not in `prepare()` — `prepare` is shared with the estimate and would see missing targets as 1 partition — source topics not in the config are still checked at send time (ends with `event: error`).

## Phase 3 rulings (editor)

- The stale-preview rule is one shared export (`STALE_REASON`, `isStale(ctx)`) — footer, model panel and dialog must agree — none.
- "Remove events" edits use `filter 'e' in SEQ.name` — the plan's `any(SEQ.name == …)` is invalid (SOL has no `==`; `any()` means non-null), verified against the engine — none.
- `$` completion merges params and JSON field paths; param labels are `$cap` — none.
- Durations are printed with `compactDuration` everywhere (`2h05m`, `22m`, `1m30s`, `0.5s`) — none.
- The stream id regex is the server's `^[a-z][a-z0-9_-]*$` — none.
- A type-wide replay prefills the stream's source window; PUT keeps the stream's stored outputs (PUT replaces the whole definition) — none.
- I3: "Open entity/message" opens a new tab so the unsaved draft survives — one more tab.
- I4: an entity-bound stream shows a banner and replays only the bound entity; the preview stays type-wide — the preview shows more than the replay sends.
- The footer total and the dialog estimate stay different numbers — they measure different things (examples at the preview speed vs. a sample of the window) — users may read them as a contradiction.
- Scope set at planning time: "Remove `<event>` events" is offered only on pattern elements; an element is named before it can be timed (`*` → `Gap1()*`, `ev` → `Ev(ev)`).

## Deferred to later phases

- **Phase 4 (visual tabs):** original-vs-reshaped toggle, Barcode and Sunburst views, scrubber.
- **Phase 5 (dynamic editing):** run menu, "Pin as example", params in the replay dialog, recipes in element menus. Needs settable synthetic-event pace by name first (phase 2 minor below).

## Deferred minors — phase 2

SOL language:
- `:` is now its own token, so event/tag names containing `:` (e.g. message type `urn:order`) no longer parse.
- `A[-1:0].x` resolves to the last event.
- `set A[x].y = 1` → NumberFormatException in `SolEngine.parseSlice` (500).
- Quantifier `{3,1}` is not validated.
- `replace A with A[-1]` is rejected though documented (pre-existing).
- Synthetic event pace only settable through an indexed target (`set A[1].pace`); `set P.pace` / dims on a replaced tag silently no-op.
- `SolResult.matched()` is false after `match split` (pre-existing).

Replay:
- PRESERVE rejection happens after target-topic auto-creation; not checked up front on the cassette replay-to-topic endpoints.
- `CassetteController` news up `ReplaySseLauncher`/`ReplayTargetTopics` instead of injecting them (M7).
- `x-replay-id` header is a fresh UUID, not the coordinator id (and is added even without stored steps); restamp `wallStart` uses `Instant.now()`, not `ReplayClock`.
- Coordinator logs "failed (sent=0)" after "completed".
- Heartbeat only during waits between messages.
- Single-entity estimate loads twice; no controller-level estimate test.
- Docs: `docs/security.md` lacks the async-dispatch note; openapi.json drift; the no-SOL params error names one param.

Preview / loader:
- A clipped example segment keeps its full count/times.
- `StreamSequenceLoader` javadoc still says `to` is exclusive.
- `sessionStarts` javadoc should say `after` must come from the same window; limit concatenated, not bound.
- Tag/label rule duplicated between `SolSegments.compute` and `SolMatchService.buildModel` (extract `isTag`/`labelOf`); `Integer.MAX_VALUE` suffix sentinel.
- Duplicate `appliesTo` values accepted on recipes.

Tests:
- `StreamTimelineIT` can't discriminate two message types (fixture all "order"); uses `dim=key`, not a JSON path; no test of caps / "(end)" / name ties.
- No test of an entity starting before `from`; `speedScalesSessionStarts` asserts one element; no tie-break or look-ahead page bound test; no engine-level test of the split-on-gap template; removed-event assertion thin.

## Deferred minors — phase 3

SOL edits:
- removeFromPattern / addToPattern can produce `* >> *`.
- Scale factor can print in exponent notation.
- `solString` doesn't refuse control characters.
- Name/Timing offered on `(a | b)` with a misleading refusal.
- `parseDuration` accepts 0.4 ms and `1e3`.
- `compactDuration` gives `60s` near one minute and pads `1m05s`.

Editor behaviour:
- Error line:col computed against newer text.
- Client rejects `to == from`; window prefill drops milliseconds.
- Folds keyed by element survive pattern edits.
- "Open message" ignores the index.
- Keyboard menu anchor uses the pre-scroll position; ContextMenu key may open the menu twice.
- First Save remounts the editor.
- Focus falls to `<body>` when a new result drops the focused row.
- Timing panel can follow a different element after an insert.
- Speed outside the list gives a blank select; duplicate tag aria-labels; unstyled select and buttons.
- `inputRef` assigned during render.

Canvas:
- Viewport uses `getBoundingClientRect` (includes scrollbars); no pointer test with a scrolled container.
- O(n²) hover hit-testing; outlines not clipped; empty segments draw nothing.

Code / tests:
- Duplicated fetch boilerplate; a non-2xx before the stream opens is a raw `Error`.
- Dead regex clause; thin `waitFor` margin; stale-check tests have gaps.
- e2e copies layout constants and asserts little of the request bodies.
