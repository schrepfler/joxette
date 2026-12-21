# SOL replay-stream editor — design

Status: approved 2026-12-21. Mockup: https://claude.ai/artifact/J65xBu2DVFyferM1TcCC95 (private to the owner).

## Intent

Make SOL the language for **authoring replay streams**. A user writes one SOL
expression and immediately sees, across sample entities, how it reshapes each
session: which events stay, how tags reorder them, and how the time between
segments is cut, fixed or scaled from a pattern position onward. The expression
is saved as a named stream and replayed into Kafka for every entity the pattern
matches.

Why: replay today has one global `speed` multiplier (`ReplayEngine.applyDelay`
waits `(next − prev) / speed` between every pair). Real sessions have dead time
(an hour idle after a search) and the user wants "real time until X, then skip
the idle stretch" or "cap every pause after X at 2 s", expressed once by pattern
and applied to every entity. Later, an AI assistant should turn a sentence
("replay checkouts, skip the idle time after search") into the same SOL, so the
whole replay stream must be expressible as a single SOL text.

The UI takes Motif's Autoquery as the model (reference: `motif-docs-wayback/Autoquery-4.mp4`):
live results while typing, one row per entity, equal-width event chips, tag
header bars over matched spans, `*` regions as grey unnamed spans, a sequence
model chain with the share of sequences reaching each step. In this view
**order matters, proportions and distances do not**.

## Goals

1. **Timing in SOL.** Every event carries an engine-computed `dt` (time since
   the previous event in the recorded order) and an optional `pace` (the wait
   before this event on replay). `set` writes `pace` per tag or slice, e.g.
   ```
   match Browse()* >> search_page >> Idle()* >> checkout
   set Idle.pace = 0
   set SUFFIX.pace = least(SUFFIX.dt, 2s)
   ```
2. **Segments with time.** The SOL batch result returns, per example session,
   the ordered segments (Prefix, each tag, each unnamed gap, Suffix) with event
   count, first/last timestamp, original duration and replayed duration.
3. **Replay plan.** Replaying a stream applies each emitted event's wait:
   `pace` when set, else `dt / speed`. With `restamp`, emitted timestamps follow
   the replayed schedule, so consumers see the compressed session.
4. **Replay a stream across entities.** A named stream with SOL can be replayed
   into Kafka for one entity or for every entity of its type.
5. **The editor.** Autoquery-style: live preview on typing, ordinal canvas rows
   (original and reshaped), gap folding, per-gap "original → replayed"
   durations, total replay time, and model-panel actions that write SOL.

## Non-goals

- The AI / natural-language assistant (designed for, not built: see "AI later").
- Pause tokens (synthetic `Pause` events for `dt > N`); may come later on top of `pace`.
- Proportional (time-scaled) widths in the sequence rows (only the selected
  row's replay bars and its segment table show time to scale).
- Topic (general-cassette) replay through SOL: entity streams only.
- Replaying synthetic events created by `replace` (they have no recorded
  message; they are dropped as today by `SolResultMapper`).

## Anti-goals

- The preview and the replay disagree. Both must run the same engine and the
  same scheduling function; what the editor shows as the replayed duration is
  what the replay takes (up to Kafka send latency).
- Timing rules stored anywhere but the SOL text (no parallel JSON plan that
  can drift from tag names).
- UI controls that change behaviour without changing the SOL: every editor
  action (fold a gap, cut it, cap it) is an edit to the SOL text the user sees.

## Approaches considered

- **A. Timing inside SOL (chosen).** Reserved per-event `pace`, computed `dt`;
  one text describes the stream; preview = replay; one target for an AI. Cost:
  a SOL extension.
- **B. Separate timing plan in the stream definition** (`timing: [{after: tag, rule}]`).
  SOL unchanged, but two artifacts to keep in sync, tag renames break it, an AI
  must emit both. Rejected.
- **C. Pause tokens only.** Covers only "pauses longer than N"; kept as a
  possible later addition on top of A.

## Design

### 1. SOL engine (`sol/`, zero-dependency library)

- **`dt`** ("keep the clock", decided): the time since the previous event of
  the sequence **as it stands when `dt` is read**: `dt[0] = 0`,
  `dt[i] = max(0, ts[i] − ts[i−1])` (a `Duration`). The engine recomputes it
  after every operation that drops, adds or reorders events. So dropping events
  (`filter`, a `replace` that removes them, dedup) never shortens a replay: the
  next kept event waits its full recorded time since the previous kept one, as
  replay does today. Only `pace` changes timing, so every timing change is
  visible in the SOL text. An event moved before an earlier-timestamped one
  gets `dt = 0`.
- **`pace`**: an ordinary dimension that the engine never sets; `set` writes it.
  Must evaluate to a `Duration` (or a number of milliseconds); anything else is
  a parse/eval error reported like other SOL errors. Negative → 0.
- **Name collision**: event dims include the decoded message value fields
  (`EntityRecordAdapter`) in the same map as the engine/adapter dims (`name`,
  `ts`, `topic`, `partition`, `offset`, `recorded_at`, `key`, `entity_id`,
  `message_type`), and `SolResultMapper` relies on `topic`/`partition`/`offset`
  to map events back to records. One reserved-name rule covers all of them plus
  `dt` and `pace`: reserved dims always win over a payload field of the same
  name, and `set` on `topic`/`partition`/`offset` is rejected. The exact
  spellings of `dt`/`pace` (vs `_dt`/`_pace`) are the builder's call, documented
  in `docs/sol-specification.md`.
- **Duration arithmetic, element-wise** (today it isn't: `min`/`max` are
  single-list aggregates, `Duration / number` returns a `double`, and a tag
  broadcast like `X.dt / 10` silently evaluates to `0.0`). Add:
  - `least(a, b)` / `greatest(a, b)`, element-wise, new names so the aggregate
    `min`/`max` keep their meaning (my call);
  - `Duration * number`, `Duration / number` returning a `Duration`;
  - broadcasting of arithmetic and comparison over a tag's per-event values, so
    `set X.pace = least(X.dt, 2s)` and `set X.pace = X.dt / 10` set each event;
  - a type error instead of a silent `0.0` when an operand can't be converted.
  Examples in this doc use `least`.
- **Slicing after a tag**: `after(Tag)` denotes the events after the tag's last
  event (to the end of the sequence), usable wherever a tag is, so "from this
  point on" works for a middle tag: `set after(search_page).pace = least(after(search_page).dt, 2s)`
  (my call; the builder may pick another spelling if the parser makes it simpler).
- **Scheduling function** (one, shared by preview and replay), pure, in `sol`
  or `joxette-sol`: given the post-pipeline events and `speed`, returns each
  event's wait = `pace` if set else `dt / speed` (`dt` as of the end of the
  pipeline), and the offsets (cumulative sum). A `pace` stays with its event
  through later operations. Tested directly, including: filter keeps the clock,
  reorder clamps to 0, `pace` survives a later filter.

### 2. Segments in the batch result (`SolMatchService.matchAcrossEntities`)

`SolSequenceExample` gains `segments`: ordered list of
`{kind: prefix|tag|gap|suffix, label (tag name or null), from, to (event
indexes, as spans today), count, firstTs, lastTs, originalMs, replayedMs}`.
`originalMs` = sum of the recorded gaps over the segment's events (before the
pipeline) (time spent reaching and
inside it); `replayedMs` = sum of the scheduled waits. Plus per example
`originalTotalMs` / `replayedTotalMs`, and in the batch summary the totals over
all matched sequences (for "this stream replays in ~X instead of Y"). Event
timestamps per example are returned too (the canvas tooltip shows them).
Existing `tags` spans stay for compatibility until the old UI is removed.

Model rows need the **position** needed to edit the SOL. Today a gap row is
derived from the spans of adjacent user tags (keyed `"tagA→tagB"`) with no link
to a `*` pattern element, and `SolParser` exposes no element index. So the
parser records each pattern element's index and source range, and gap rows are
counted per `*` element (and tag rows per element), so a model-panel action can
rewrite exactly that element in the text.

### 3. Replay of a stream (`joxette-service`, `ReplayEngine`/`FlowReplayEngine`)

- New endpoint `POST /streams/{id}/replay-to-topic` (body: the existing
  `ReplayToTopicRequest` fields: target/topic mappings, partition strategy,
  `speed`, transforms incl. `restamp`; plus `entityId` optional).
  The stored stream's own `transform` list runs first, the request's
  `transforms` (restamp, field substitutions) after it. A stream with
  `output=state` or `solOutput` other than `events` is rejected with `400`
  (my calls).
- **Bounds** (my call): a type-wide replay requires a window, from the stream's
  `source.from/to` or the request (≤ 31 days, as re-route jobs), and the editor
  shows an estimate (entities and messages in the window, replayed duration)
  before it starts, like the re-route dialog. The preview samples the first
  500 entities by id, as today. Also usable
  through the schedulable `/replay` form if that's cheap; otherwise later.
- **Only matching entities replay** (decided): the editor writes
  `filter MATCHED` into a new stream's SOL, visibly and removable; the replay
  runs the SOL as written. An entity whose result is empty sends nothing.
- Per entity: load its records, run the stream's SOL, map surviving events back
  to records (`SolResultMapper`), compute the schedule with the shared function.
- **Across entities** (entity-type stream): each entity's session keeps its
  original start relative to the earliest session start in the window, divided
  by `speed`; inside a session the schedule above applies. All entities'
  scheduled messages are merged by scheduled time and sent in that order. This
  is my call: it keeps cross-entity interleaving recognisable while letting each
  session's internal gaps be reshaped. Memory: records are loaded per entity in
  bounded batches; the builder decides the merge structure (e.g. a heap over
  per-entity iterators) and documents the entity-count / memory bound.
- `applyDelay` is replaced on this path by "sleep until scheduled offset"
  against a monotonic clock, so rounding doesn't accumulate.
- `restamp`: an emitted message's timestamp = replay start + its scheduled
  offset (today restamp shifts by a constant; this path uses the schedule).

### 4. Editor (UI)

Home: the stream editor under `routes/streams` (create/edit a named stream).
Only the entity-type SOL explorer (`SolExplorerPanel` + `SolExamplesPane`,
entity-type page) is replaced by it; that page links to "New replay stream"
prefilled with its type. `components/sequence/*` (the NFA match-sequences UI,
`SequenceQueryPanel`), `SolQueryPanel` and `SequenceBarcodeView` stay where they
are on the topic and entity pages: topic SOL is a non-goal (my call).

Layout (Autoquery):

```
┌ Query ─────────────────────────┬ Examples │ Barcode │ … ──────────────────────────────┐
│ match Browse()* >> search_page │ entity   │ ▀home_page▀ ▀▀▀▀ gap ▀▀▀▀ ▀search_page▀   │
│   >> Idle()* >> checkout       │ 12363    │ [home][click][⋯ 14 · 2h05m → 0s][search]  │
│ set Idle.pace = 0              │          │                                           │
│                                │ 9782     │ …                                         │
├ Sequence model ────────────────┤          │                                           │
│ Prefix          ~0%            │          │                                           │
│ search_page    ~32%   ✂ ⏱      │ 500 seqs · 160 matched · replay 3h10m → 22m (×1)  │
│ (gap)          ~16%   ✂ ⏱      │                                                   │
│ checkout       ~32%            │                                                   │
└────────────────────────────────┴───────────────────────────────────────────────────┘
```

- **Editor**: the existing CodeMirror `SolEditor` + `sol-language`, with event
  name completion from the entity type's message types (as in the video) and
  completion of `dt`/`pace`. Lint markers from the server's parse errors.
- **Autoquery**: run on edit, debounced (~300 ms), aborting the in-flight
  request (`AbortSignal`, as elsewhere in the UI); the examples dim while a run
  is pending; a parse error keeps the last good result, dimmed, with the error.
- **Ordinal canvas**: a sequence mode for the stream timeline renderer
  (`components/stream/StreamCanvas.tsx` / `streamDraw.ts`): x = event index ×
  chip width instead of `xAt(time)`; rows = entities (virtualised); chips
  coloured by tag (existing `sol-colors`), tag header bars with names, grey
  unnamed gaps, Prefix/Suffix. Reuse the renderer's hover, keyboard
  navigation, selection and tooltip machinery; the builder decides whether this
  is a mode of `StreamCanvas` or a sibling component sharing `streamDraw`.
- **Actions on canvas elements**: chips, tag bars, folded gaps (and sunburst
  arcs) are hit-tested on the canvas: hover highlights, click selects,
  right-click or Enter opens an action menu anchored at the element (Timing…,
  Show in Examples, Keep only this path, Drop this path, Zoom). Every action
  edits the SOL text. A visually hidden, focusable list mirrors the drawn
  elements for keyboard and screen readers (arrow keys move between them), as
  the timeline canvas does today.
- **Element menus** (View items change only the view, SOL items edit the query
  and preview the line they write; mockup: "Menus on the example rows"):
  - *Event chip*: Open message · Add to pattern here · Only sessions with
    `<event>` (`filter any(SEQ.name == …)`) · Remove `<event>` events · Timing
    for `<event>`….
  - *Tag bar*: Timing for this tag… · Timing from here on… (`after(tag)`) ·
    Rename tag · Remove from pattern (back to `*`) · Show in sunburst.
  - *Folded gap*: Expand in every row · Timing for this gap… · Name this gap
    (`*` → `Gap1()*`) · Show its events in Barcode.
  - *Prefix / Suffix*: Timing… · Don't replay the prefix (`replace PREFIX with null`).
  - *Row header*: Open entity · Replay just this entity… · Exclude this entity
    (`filter SEQ.entity_id != …`) · Pin as example.
  - *Shift-click a run of chips*: Tag each of these… · Remove these events ·
    Open messages.
- **Sunburst tab** (after `docs/sunburst-sequence-reference.md`, the Observable
  NFL-plays chart; `SunburstChart.tsx` exists on the entity-type page and is the
  starting point): over the replayed (or recorded) sequences, gaps folded as one
  node; centre = session start, ring = step, arc angle = share of sequences with
  that exact path; colour by tag (default), by event, or by chance of reaching a
  target tag. Hover shows the path as a breadcrumb with count, share and
  recorded → replayed time; click selects; double-click zooms; the same action
  menu as the rows ("Keep only this path" writes the path into the `match`).
  Drawn on canvas with the same hit-testing and hidden-list accessibility.
- **Original vs reshaped**: a toggle (or paired rows) between the recorded
  session and the post-SOL session; in the reshaped view moved events keep
  their tag colour so reordering is visible.
- **Gaps**: a gap segment can be folded to one chip `⋯ N events · original →
  replayed` (view-only, all rows at once, per gap position); a gap whose
  `pace` was changed always shows both durations.
- **Model panel actions** (write SOL, never hidden state): on a gap row, "cut"
  names the `*` (e.g. `*` → `Gap1()*`, unique name) and appends
  `set Gap1.pace = 0`; "cap…" asks for a duration and appends
  `set Gap1.pace = least(Gap1.dt, <d>)`; "scale…" appends `set Gap1.pace = Gap1.dt / <n>`.
  On a tag row the same actions apply to that tag. "From here on" writes the rule on
  `after(<tag>)`. If the SOL can't be edited mechanically (the
  position no longer matches), the action is disabled with a tooltip.
- **Footer**: sequences scanned / matched (= entities that would replay), original vs replayed total at the
  chosen `speed`.
- **Save / Replay**: save as a named stream (existing CRUD); "Replay to topic"
  opens the existing replay dialog fields against the new stream endpoint.

### 5. Dynamic menus, parameters, recipes, scrubber, timeline editing

Mockup boards "Dynamic menus: four options" and "Editing on a timeline". All six
are in scope.

**5.1 Parameters inside menu items.** A menu item can carry controls (duration
field + slider, operator + value). While a control changes, the editor runs the
preview with the candidate SOL (same debounce/abort as Autoquery) and the item
shows the effect (replayed total, sessions affected); Enter writes the line,
Escape discards it. The query text changes only on Enter.

**5.2 Items computed from the clicked element.** The batch result gains, per
pattern position, what the menus need (computed over the scanned sample):
- *next events*: for an event name at a position, the distribution of the
  following event (the same counts the sunburst draws), top 5 with shares;
- *payload fields*: for an event name, its value fields (JSON paths, as the
  timeline's field detection) with type and top values / range, so a chip menu
  offers "Only where `<field>` `<op>` `<value>`" (writes a `match`/`if`
  condition on that event's tag, naming the event if needed);
- *gap durations*: per gap segment, median and p90 of its recorded duration,
  shown in the gap menu and used as slider bounds;
- *same path*: the number of sessions sharing the clicked path, linking to
  that arc in the sunburst.
The builder decides whether these ride on the batch response or a follow-up
request per opened menu (lazy is preferred if the response grows large).

**5.3 Named stream parameters (SOL extension).** `param <name> = <literal>`
lines at the top of a SOL text declare parameters with a typed default
(duration, number, string, boolean); `$<name>` references them in any
expression. Errors: unknown `$name`, duplicate `param`, a `param` after the
first operation, a value of another type. The editor shows a Parameters panel
(values used by the preview, not written back unless "Set as default"); menus
offer "Make this a parameter" on a literal they wrote. Replay requests gain
`params: {name: value}` (validated against the declared types, `400` on
mismatch or unknown name); the replay dialog asks for every declared parameter
with its default. This is also the surface an AI fills in.

**5.4 Recipes as menu items.** A recipe = name + SOL template with typed
`{placeholders}` + the element kinds it applies to (chip, tag, gap, prefix/suffix,
row, run of chips) + the target a placeholder binds to (the clicked tag/event).
Stored in a plain DuckDB table (`sol_recipes`, like other config tables), CRUD
under `/sol-recipes` (writes need `X-API-Key`), preserved across snapshot
restore like the other config tables. Shipped built-ins (read-only): Motif's
recipe list that applies here (cap pauses, split on gap, fixed wait, remove
events, remove consecutive repeats). "Save the last edit as a recipe…" turns
the last menu edit into a template. Joxette has no user identity, so recipes
are instance-wide; the menu marks them *built-in* or *saved* instead of
"yours/team" (my call; the mockup's labels change accordingly).

**5.5 Scrubber (time-warp preview).** For a selected session, two time-scaled
tracks — recorded and replayed — joined by bands per segment (a cut segment's
band narrows to a point), a playhead on the replayed track mirrored on the
recorded one, play/pause at the chosen speed, and a dry-run log of the events
at the playhead (target topic and partition as the replay would compute them;
nothing is sent). "All N, merged" plays the interleaved schedule of the preview
sample (not every entity). Uses the shared scheduling function's offsets, so it
plays exactly what the replay will send.

**5.6 Timeline editing (cut / trim / copy / paste / duplicate / remove).** On
the recorded track of a selected session, a brush selection snaps to segment
edges (a segment = a tag, gap, prefix or suffix, so the edit maps to a pattern
position and applies to every session). Operations and the SOL they write:
- Cut time → `set X.pace = 0s`; Trim to d (or drag the edge handle) →
  `set X.pace = least(X.dt, d)` or a fixed wait;
- Remove events → `replace X with null` (clock kept, as decided);
- Duplicate ×n → `replace X with X >> X …`: sends the same messages again;
  the action confirms this and the replay dialog repeats the warning;
- Copy + Paste after Y → reorder via `replace` with copied tags.
The builder first verifies what `ReplaceOp`/`CopyTag` and `SolResultMapper`
do today with copied and duplicated events (whether a copied event maps back to
its record and is emitted twice) and extends the engine where needed; the
exact SOL for paste is settled then. Undo/redo is the editor's text history
(each operation is one transaction). An edit list shows operations in order,
each with its SOL line.

### 6. AI later (not built here)

The design keeps everything an assistant needs: one SOL text per stream, a
parse/validate path that returns positioned errors, and the batch preview
(segments + totals) as machine-readable feedback, so an assistant can draft
SOL, check it and show the user the preview. Nothing in this project depends
on it.

## Phases

One implementation plan per phase, each shippable on its own:
1. **SOL engine**: `dt`, `pace`, element-wise duration arithmetic, `least` /
   `greatest`, `after(Tag)`, `param` / `$name`, pattern element positions,
   the scheduling function; replace/copy verification for 5.6.
2. **Server**: segments + timing in the batch result, menu data (5.2), stream
   replay with schedule and `params`, recipes table and API.
3. **Editor core**: stream editor route, Autoquery, ordinal canvas rows with
   hit-testing and the hidden accessible list, model panel, static element
   menus, Timing panel, footer, save/replay; replace the entity-type explorer.
4. **Visual tabs**: sunburst, scrubber.
5. **Dynamic editing**: parameter menu items, computed items, parameters panel,
   recipes in menus, timeline editing.

## Constraints

- `sol` stays zero-dependency (see the SOL module split memory); Joxette types
  stay in `joxette-sol` / `joxette-service`.
- Error responses: RFC 7807 via typed exceptions (`docs/error-handling.md`).
- UI: pnpm, design-system tokens, existing renderer licence header kept on
  adapted files.
- Tests: TDD, `@ParameterizedTest` for scheduling cases, Awaitility for the
  replay timing tests (no `Thread.sleep` in assertions); scheduling is a pure
  function so most timing tests need no clock.
- Docs: `docs/sol-specification.md` (new reserved dims, functions, examples),
  CLAUDE.md REST table (new endpoint), `docs/stream-timeline.md` (sequence mode).

## Left to the builder

- Reserved name spelling; exact `ExpressionEvaluator` additions.
- `StreamCanvas` mode vs sibling component; chip width, virtualisation details.
- Merge structure and memory bound for multi-entity replay.
- Whether the schedulable `/replay` form is included in this project.
- Debounce interval and sample sizes (default: 500 sequences scanned, 25 rows shown, as today).
