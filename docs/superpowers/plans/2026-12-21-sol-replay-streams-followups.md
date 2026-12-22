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
- **Phase 5 (dynamic editing), first part. Done 2026-12-22** (branch `sol-hints-params`,
  `docs/superpowers/specs/2026-12-22-sol-hints-params-design.md`): the Parameters panel, "Use a parameter" in the Timing panel,
  parameters in the replay dialog; nested fields (`A[0].address.city`), numbers equal by value, lists after `in` and quoted
  event names in SOL; field hints (`sol-hints`) for completion, notes and parameter values.
- **Phase 5, still open** (numbers from the replay-stream editor design):
  - 5.1 controls inside menu items (a duration or value field whose effect the preview shows before Enter writes it);
  - 5.2 items computed from the clicked element: "Only where `<field>` `<op>` `<value>`" (the field hints have what it needs), the
    next events (the server sends them as `next`, the UI doesn't use them), the number of sessions on the same path;
  - 5.4 recipes in the element menus and "Save the last edit as a recipe". **Done 2026-12-22** (branch `sol-recipes-menu`,
    `docs/superpowers/specs/2026-12-22-sol-recipes-menu-design.md`), with 5.2's field filter as "Keep only entities where…".
    Deferred:
    - a recipe writes a number quoted when the field hints don't know the field or say `mixed`;
    - `appliesTo: run` is offered nowhere until the run menu exists;
    - `set`, `replace` and `filter` by tag after a `match split` followed by `match` hit the wrong pieces or throw (older than
      this work);
    - `replace … dims` uses the tag bounds from before the replacement;
    - inserting through an empty `after(X)` leaves `SEQ` short;
    - an event name with characters outside ASCII needs quotes after `collapse`;
    - saved recipes that use `PREFIX` or `SUFFIX` aren't disabled after a later `combine`;
    - `replace before(B)` after a `match split` followed by `match` throws, like `after(B)`;
    - keep-only recipes stay offered on a step an earlier line emptied (the count shows 0);
    - entities a later `filter` removed appear as empty rows in the preview;
  - 5.6 timeline editing (cut, trim, copy, paste, duplicate, remove). Needs a settable pace for synthetic events by name first
    (phase 2 minor below);
  - the run menu (shift-click), "Pin as example" and "Drop this path" (SOL has no "not this path" form);
  - left over from the first part: saving parameter values with a stream and field hints for topic SOL (non-goals there), and
    suggestions for a parameter in `between`.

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

## Gap analysis against Motif (2026-12-21)

Compared on local data (entity type `fixture`, 100 and 500 sequences) against frames of
`motif-docs-wayback/Autoquery-4.mp4` and `motif-introduction.mp4` (Examples with tag bars
and the sequence model at 0:15 of Autoquery; Barcode with A/B colouring, a hover tooltip and the Path panel at
3:30 of the introduction). Already on par: two-panel layout, live run on edit, equal-width
chips with tag header bars, tag colours shared by editor, model, rows, sunburst, barcode
and session bands, event-name completion, status line. Beyond Motif on purpose: timing
actions, Replayed/Recorded, the session panel with dry-run log and durations.

Not a gap: the editor's tag marks are already a solid 2 px underline plus wash
(`SolEditor.tsx` `tagTokenDecorations`), as in Motif, which also gives a tag red. They read as
a wavy error squiggle only in compressed screenshots.

Gaps, most important first, each with the direction we are looking at:

1. **Preview speed. Done 2026-12-21** (`sol-preview-batched-loading`: pages of 100 entities in one batched
   query on `solQueryExecutor`, narrow field plan, page cache (pages expire 60 s after load, per-page partials after 10 min unread, both dropped on erasure); cursor scrolling replaced "Load next 100" (`sol-preview-cursor-scroll`); warm 100 sequences 0.21 s, 500 sequences
   0.34 s warm and 2.6 s cold, was ~12 s and 78 s–2.5 min; see `docs/benchmarks/2026-12-21-sol-preview-loading.md`).
   Text below is the analysis that led to it. Motif updates as you type; ours takes ~12 s for 100 sequences and
   78 s–2.5 min for 500, so live preview doesn't work on real data. Measured: 18 of 20 stack samples
   during a 100-sequence preview were in `DuckDBNative.duckdb_jdbc_execute` under
   `EntityReplayService.queryEntityEvents`; the SOL engine and JSON parsing barely appear.
   `SolMatchService.matchAcrossEntities` lists entities from `known_entities` (pages of 100) and runs one
   bucket-pruned query per entity through `StreamSequenceLoader.load`, sequentially, on the
   shared connection under `synchronized (duckDB)`: ~120 ms each against object storage,
   reading full `kafka_value` blobs (the first 100 entities: ~15k messages, 2–5 MB per entity).
   The UI re-sends the whole preview on every edit, so each keystroke pays the load again.
   Directions:
   - (a) one batched load per page of entities (`entity_id IN (…)` with the matching bucket
     list, one ordered scan, split per entity in Java), on a per-request `duplicate()`
     connection instead of the shared lock (like the timeline reads);
   - (b) cache the loaded sequences per (entity type, window, message types, sample size)
     for a short time, so an edit to the SOL text re-runs only the engine (milliseconds);
     bounded by bytes, keyed so a new recording or a deletion invalidates it;
   - (c) load what SOL needs (names, timestamps, positions, the dimensions the query
     reads) and fetch values for the shown examples only;
   - (d) sample instead of taking the first N by id (Motif samples), and show the sample
     size in the status line.
   Measured on a read-only copy of the local catalog (DuckDB 2.0.1 CLI, 8 threads, rustfs on
   localhost, no added latency; `entity_fixture`: 739k rows, 863 MB, 5364 entities, 256
   buckets; warm, cold within 10 %):

   | Query | Rows | Time |
   |---|---|---|
   | One entity, full columns, bucket-pruned (today, ×N) | 397 | 0.14 s |
   | 100 entities, full columns, one query | 14,947 (110 MB values) | 0.19 s |
   | 100 entities, names + timestamps + positions, `list() … GROUP BY entity_id` | 14,947 | 0.08 s |
   | 500 entities, same | 98,296 | 0.12 s |
   | Whole table, names + timestamps | 738,791 (5364 sequences) | 0.13 s |
   | Prefilter: entities with both `coverage` and `fixture` | 939 | 0.11 s |
   | Prefilter: `coverage` before a later `fixture` (`string_agg` + regex) | 664 | 0.12 s |

   Not measured yet: moving those rows through JDBC into Java and running the engine on
   them, and latency to real S3 (one parallel scan should hide most of it, unlike N
   sequential queries).
   Pushing down to DuckDB, in order of safety: build the sequences there (narrow `list()`
   per entity); extract only the payload fields the program reads (`kafka_value->>'$.f'`,
   found by walking the parsed program) instead of decoding whole values; a conservative
   prefilter derived from the pattern (event names that every match must contain, in order)
   to skip entities that cannot match, with the Java engine still deciding every match.
   Compiling all of SOL to SQL is not proposed: `if`/`set`/`replace`/`filter` and the timing
   rules would be implemented twice, against the anti-goal that preview and replay never
   disagree.
   Contract to keep: preview and replay load through the same function
   (`StreamSequenceLoader`), so a batched path must return exactly the same events.
2. **The match is off-screen in Examples.** Rows start at the first prefix event; with
   prefixes of hundreds of `marketSet` events the tagged part is beyond the right edge (the
   gap fold exists only for `*` elements, and only when the user folds it). Directions:
   fold Prefix and Suffix by default past a few chips (same fold chip, "⋯ 268 · 2d6h"), or
   align rows on the first tag (Motif's Barcode has an alignment control), or both.
3. **Barcode means something else in Motif.** Motif's Barcode is a sideways tree of the
   common paths: one column per step (axis 0…12, START … CONTINUE/END), bar height
   proportional to the sequences taking that path, names inside the bars, a count axis,
   hover with counts (and an A/B difference with "colour by compare"), a Path side panel.
   Ours is one small cell per event, one row per sequence; our Sunburst is the radial form
   of Motif's tree but has no labels on arcs, Prefix and Suffix in the same grey, no hover
   counts, and sits left-aligned in its panel. Direction: a sideways tree layout as a
   second mode of the Sunburst tab (same `SolSunburst` tree from the server, new layout),
   labels inside wide-enough cells, hover counts, centring fix; distinct greys for Prefix
   and Suffix in both modes. Keep our per-sequence Barcode (it shows where in each row the
   match sits) but consider renaming it to avoid the clash.
4. **Row styling.** Motif draws a small coloured label with a thin line above a tag and
   leaves Prefix and `*` nearly unmarked; it has taller rows, larger chips, column headers
   ("Actor user_id | Sequence") and dimension columns (`split_index`, `split_count` after
   `match split`). Ours draws full labelled bars for prefix and every gap. Direction:
   lighter bars for Prefix/Suffix/unnamed gaps, column headers, dimension columns for
   split sequences (check what ours shows after `match split` first).
5. **Sequence model. Done 2026-12-22** (`sol-model-chain`: the panel is a chain from All to Matched with reach per step, the
   largest drop marked, and a step highlight shared by Examples, Barcode and Paths; see
   `docs/superpowers/specs/2026-12-22-sol-model-chain-design.md`). Text below is the analysis that led to it. Motif: a vertical chain with arrows between steps, `*` shown as
   "Unnamed Tag", Prefix ~0% when prefixes are empty, and per-step focus, dimension and
   outcome icons. Ours: a flat list where every row shows the same ~24% here. Direction:
   decide what the percentage means (share of sequences in which the step is non-empty)
   and lay the list out as a chain; focus = highlight in Examples/Sunburst.
6. **Left-panel tools.** Partly done (2026-12-22): completion now knows each event's fields and values. Missing: Events and Dimensions sub-tabs (catalog of event names
   and fields, which the UI already fetches for completion), Add recipe (phase 5), Shuffle
   sample (needs 1d), query history (Motif's clock icon), a View options side panel
   (colour by events or tags, alignment, path details).
7. **Other Motif tabs.** Table: DONE (2026-12-22, branch `sol-table-tab`; sequences or split pieces grouped by a field,
   see `docs/superpowers/specs/2026-12-22-sol-table-tab-design.md`). Still open for it: clicking a group to list its
   sequences, grouping by two fields, CSV. Outcome, Plot and Graph are not planned.

Also seen in the same run, not Motif-related: Play at ×1 over sessions spanning days
(3316 h) shows nothing moving; a default speed fitted to the session length would help.

## Deferred minors — preview batched loading (2026-12-21)

Server (`StreamSequenceLoader`, `SolFieldPlan`, `IndexFieldColumns`, `SequencePageCache`, `SolIndexFields`):
- A payload key literally named `ix_foo` with no index field of that name is never fetched in the narrow plan, so narrow and full loads diverge for it (document or fetch it).
- Lower-case `nan`/`inf` in a payload key the query doesn't read still diverges: the full load keeps only `value_raw`, the narrow load keeps the picked fields.
- `SolFieldPlan.key()` separators could collide with odd payload keys; a `listSources` failure surfaces as `IllegalStateException`.
- `loadPage` / `countEntities` don't retry transient object-store errors (entity loads do).
- `TRY(decode(...)::JSON)` is evaluated up to 4× per row; the arm-I predicate repeats ~7× per row with its own binds; the `needsRaw` re-read builds one OR clause per affected row; `java.sql.Array` isn't freed.
- A narrow plan with any VALUE-source `ix_` field loads the full `kafka_value` for every arm-F row (could be limited to topics with a VALUE field).
- `stamps.current()` may refresh on the caller thread through the timeline's executor (10 s, outside the SOL budget and retry).
- Concurrent identical page loads both hit storage (check-then-put); revisit with Caffeine `AsyncCache`. The same race can cache pre-erasure data for ≤ 60 s in a microsecond window (re-check the generation after `put`).
- An erasure that outlives its request (503 `erasure-running` not repeated, an interrupted retention drain) invalidates the cache before its commit; publish `EntityRowsRemoved` again when the drain completes.
- A snapshot restore doesn't invalidate the preview cache.
- `replay-estimate` runs on `solReplayQueryExecutor` and can delay a running replay.
- `pageSize <= 0` isn't validated; a missing entity table logs a WARN with SQL before the loader swallows it.
- `SolIndexFields` wraps `SQLException` as `IllegalStateException` (generic 500); `sol-fields` OpenAPI: 404 schema inferred wrongly, 200 has none.
- The single-entity replay estimate does an extra full load to count messages (pre-existing); a `statements == null` fallback returns empty `ix_` dims silently.

UI:
- A late `sol-fields` response rebuilds the CodeMirror state and drops undo history.
- `sol-fields` 404 is retried 3× by React Query.

Tests and docs:
- No walker test reaches `IfExpr` (unreachable from the parser); `SolFieldPlanTest` doesn't assert `ixByTopic` for whole events + `ix_`, nor `key()` changing with an expression; exactness test lacks a KEY-source field and an explicit JSON null; no tests for `loadEntities` on a missing table or for keys needing escaping; the one-arg test constructor leaves the SOL executor null; no test for full-run vs narrow-run disagreement in examples; no `ix_` completion assertion in the e2e.
- `docs/stream-timeline.md` executor paragraph should state exactly which loads retry (replay single-entity 5 min per attempt; preview example reloads retry; page scans and counts don't); the benchmark doc cites the follow-ups doc for numbers that are in the design spec; the SOL spec doesn't explain arm I/F.

## Deferred minors — preview cursor scroll (2026-12-21)

Server (`SolScanPartial`, `PreviewCursor`, `SolMatchService.previewPage`, `SequencePageCache`):
- Each cached partial keeps the replayed/recorded sunburst steps of its matched sequences (≤ 100 per page); measure.
- `PreviewCursor.decode` turns a missing signing key (`IllegalStateException`) into a 400 invalid-cursor; no test edits the payload while keeping the old signature.
- A blank `cursor` is a 400 while a missing one is the first page; `cursor`/`includeUnmatched` without `paged` silently run count mode.
- Cosmetic: misaligned continuation lines in `SolMatchService`, a stray blank line in `SequencePageCache`, a stale "links" test name.

UI (`editorUrlState`, `useStreamPreview`, `StreamEditor`, `SequenceCanvas`):
- After a refresh, the saved scroll offset can be applied to a different query's rows (it is re-saved under the new key).
- A cursor rejected during restore brings back only page 1; restore after a failed first page applies to whichever query succeeds first.
- The "query omitted from the link" notice is lost on reload; clearing `sol` with `undefined` while omitted leaves the notice on (the editor clears with `''`).
- Restoring or clamping `scrollTop` fires a scroll event counted as a user scroll (≤ 1 extra request, resets the auto-load count).
- `navigate({ href })` on stream creation round-trips the search through the router's JSON parser (an `example` id like `1.50` becomes `1.5`, selection lost); the router also canonicalises number-like values on first mount.
- The unmount flush of the pending `sol` write compares only the pathname; a link click within 300 ms of typing loses the last edit in the old history entry.
- Unknown URL params are re-encoded (`%20` → `+`); the 6000-character limit counts only the search string.
- Refs assigned during render; one committed frame shows neither pending nor error; `setScroll` re-renders on every scroll event.
- The sunburst filter misses earlier pages' examples for a node that was pruned when those pages were built (pre-existing `pathNodes` cut).
- ESLint isn't installed in `ui/`, so the `exhaustive-deps` suppressions are unchecked; URL round-trip tests lack `& # + %`; the unmount test doesn't assert the in-flight request was aborted.

## Deferred minors — Table tab (2026-12-22)

- Tests: a match mark passing through `filter`/`set`; `sol-groups` over an empty window or an exact multiple of a page;
  the 500/5000 bounds and `ERR_SOL_PARAM`/404 on `sol-groups`; a quick double tab switch or an edit after a stopped restore.
- Code: the hidden-field rule and the request setup are duplicated between the preview and `sol-groups`; nullable fields
  aren't marked in OpenAPI; a fully qualified `Stream` in `SolGroups`.
- UI: the row list loses its scroll position after Table (as after Paths), and after a reload on Table plus a group
  change; Ctrl-Enter inside the 300 ms debounce, back to an already scanned text, shows the cached table (as the preview).
- After a reload the table's data can be up to twice the page max age old (a rescan may read a still-cached page), and
  "Scan 500 more" may add older cached scans. The preview's own totals ignore the age of scans, as before.
