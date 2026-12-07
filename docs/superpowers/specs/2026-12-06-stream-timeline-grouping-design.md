# Stream Timeline: Grouping, Stacked Timelines and Autocomplete (Design)

**Status:** approved in brainstorming on 2026-12-06. This is sub-project 1b of the stream timeline. It builds on `2026-12-06-stream-timeline-design.md` (sub-project 1, the unified stream timeline) and on its implementation.

## Goal

Make the timeline useful for entity-shaped feeds such as `feed.betgenius.fixture.v1`. On those feeds the partition is a storage detail; the entity (the fixture) is what users follow.

- Group events into **one lane per entity**.
- Show **several timelines stacked** on one page, with one shared time window.
- Create a new timeline by **Alt-dragging a lane out** of an existing one. While dragging, a translucent image of the lane follows the cursor.
- Offer **autocomplete** for entity IDs, for JSON paths detected in the payloads, and for field values.
- **Remember** the user's last grouping for each source.

The default view stays a single timeline.

## Decisions

| Topic | Decision |
|---|---|
| Entity lanes | New lane and colour dimension `entity:<type>`. Lane value = `entity_id`. Counted in DuckDB from `lake.main.entity_<type>`, filtered to the source topics. |
| Stacked timelines | One page holds an ordered list of panels. All panels share the time window (zoom, pan, Live and the crosshair). Each panel has its own source, lanes, colour, filters, pins, hidden lanes, order and colours. |
| Split gesture | Alt-drag (Option on macOS) a lane from the gutter onto the "drop to split into a new timeline" zone. A plain drag still reorders lanes. Built with `@atlaskit/pragmatic-drag-and-drop`. |
| Drag preview | Alt-drag: a custom native drag preview (`setCustomNativeDragPreview`) showing a snapshot of that lane, at about 60 % opacity. Plain reorder drag: the existing lighter row preview. |
| Autocomplete | Entity IDs from the existing known-entities listing. Detected JSON paths and field values from two new bounded endpoints. |
| Default grouping | The last `lanesBy`/`colourBy` per source, kept in `localStorage`. First visit: the source's first routed entity type, otherwise `messageType` if any rows have one, otherwise `partition` for a single topic and `topic` for several (the backend's own default). An explicit `lanes=` in the URL always wins. |

## Backend

### `entity:<type>` dimension
- **Parsing.** `StreamDimension` gains `Kind.ENTITY`, written `entity:<type>`. `<type>` is validated with `SchemaManager.validateEntityType` and must be a configured entity type.
- **Allowed as a lane dimension:** `lanesBy=entity:<type>` is allowed for a topics source when at least one source topic is routed to `<type>`. Otherwise the request is a 400.
- **Allowed as a colour dimension:** `colourBy=entity:<type>` is allowed under the same condition. When `lanesBy` and `colourBy` are both entity dimensions they must name the same type. Either way the rows come from the entity table, so events with no row for `<type>` leave the view (counted in `unattributed`).
- **Density.** The `src` rows come from `lake.main.entity_<type>` with `topic IN (<source topics>)` and the window predicates. The lane expression is `entity_id`. Top-50 + pinned + `other` folding is unchanged.
  - Messages routed to several entities of the same type count once per entity, which is the entity table's semantics.
  - Messages not routed to `<type>` do not appear. The response gains `unattributed: number`, the count in the window of source-topic events with no row for `<type>`, so the UI can say "N events have no fixture".
- **Events.** With `lanesBy=entity:<type>`, rows come from the entity table, so `lane = entity_id` and `entity` is set directly.
- **Filters.** A filter or hide chip `entity:<type>:<id>` is allowed. The server evaluates it as an `EXISTS` against the entity table on `(topic, kafka_partition, kafka_offset)`.
- **Follow.** `EventValues` maps the dimension through `EntityAttributor` (the recorder's routing rules), so live events land in the same lanes.

### `GET /v1/timeline/fields`
- **Purpose.** Lists the JSON paths detected in recorded payloads, so users don't have to type them.
- **Inputs.**
  - `topics=…` or `entity=<type>:<id>`
  - `from`, `to`
  - `sample` (default 2000, max 5000)
- **Method.**
  - Read the most recent `sample` values in the window through `StreamQueryExecutor`, which has a 10 s limit.
  - Use DuckDB `json_structure` or `json_keys`, walking objects and arrays: nested object keys become `$.a.b`, and array elements become `$.a[0]` for the first element only.
  - Paths are limited to depth 6 and to 200 paths.
- **Response.** `{ paths: [{ path, present, distinct, sampleValues }] }`.
  - `present` is the fraction of sampled rows that have the path.
  - `distinct` is the number of distinct values of the path in the sample, capped at 1000.
  - `sampleValues` holds up to 5 example values.
  - Paths are sorted by `present` descending, then by path. A path is "low cardinality" when `distinct <= 50`; the UI marks it as a good lane choice.
- **Constraints.** Every returned path must pass the existing `JSON_PATH` allowlist. Keys that can't be expressed in that syntax are skipped.

### `GET /v1/timeline/values`
- **Purpose.** Lists the most common values of one dimension.
- **Inputs.**
  - the source
  - `dim` (any lane dimension, including `entity:<type>` and `key`)
  - `prefix` (optional, case-sensitive prefix match, bound as a parameter)
  - `from`, `to`
  - `limit` (default 50, max 200)
- **Response.** `{ values: [{ value, count }] }`, the top values by count. `(none)` is included for NULL.

### Entity autocomplete
- Reuse `GET /cassettes/entities/{entity_type}/search?q=&sortBy=lastActive&limit=20`, the known-entities search. It matches anywhere in the id, ignoring case, and lists the most recently active entities first.
- (Correction during planning: the listing endpoint accepts neither `prefix` nor `active_since`; search covers both needs.)

## Frontend

### Stacked panels
- **URL state.** `streamUrlState` moves from one set of params to panel-prefixed params: `p0.src`, `p0.lanes`, `p0.colour`, `p0.f`, `p0.pin`, `p0.hide`, `p0.ord`, `p0.lc`, `p0.sel`, `p1.…`, and so on. Up to 6 panels.
  - The unprefixed params from sub-project 1 are still read as `p0`, so existing links keep working.
  - Writes use the prefixed form.
  - Only the owned params are spliced, and other segments are kept byte-for-byte. This is the same rule as sub-project 1.
- **`StreamTimelinePage`.** It renders the shared toolbar row: time window, Live, Fit across all panels, and Back.
  - Below that come N `StreamTimeline` panels, each with its own header: source, lanes, colour, chips, collapse, remove, and move up or down.
  - The panels share the time window and crosshair through a shared hover store.
  - Only one side panel is open at a time, the one for the panel whose event is selected.
- **Data.** Each panel has its own `useStreamData`. A page with N panels opens N follow connections. The backend follow capacity applies, and a 409 shows on that panel only.
- **Routes.** The topic and entity routes stay single-panel and locked. `/timeline` allows stacking.

### Split by Alt-drag
- **Drag sources.** Gutter rows are pragmatic-dnd draggables.
  - On drag start with Alt held, `getInitialData` carries `{ type: 'stream-lane-split', panel, lane, lanesBy, source }`.
  - Without Alt, the drag stays the existing reorder.
- **Drop zone.** A drop zone appears below the last panel during a split drag, labelled "Drop to open in a new timeline". Dropping on another panel's header adds the lane to that panel as a filter or pin instead, a secondary target.
- **New panel**, by the dragged lane's dimension:
  - a value dimension (`messageType`, `header:*`, `json:*`, `partition`): the same source, plus a filter chip `dim:<dimension>:<value>`, which shows only matching events, with the remembered default lanes;
  - `entity:<type>`: source `entity=<type>:<value>`, `lanesBy=topic`;
  - `topic`: source `topics=<value>`.
- **Preview.** On an Alt-drag start, `setCustomNativeDragPreview` renders a preview element holding:
  - the lane label and colour swatch;
  - a bitmap of that lane's strip, copied from the base canvas with `drawImage` over the lane's y-range and the visible width, scaled to at most 480 × 64 CSS px;
  - styled at `opacity: 0.6` with a soft shadow, theme-aware.
  - If the copy fails (for example, the lane is scrolled out of view), the preview falls back to label and swatch only.

### Autocomplete
- **Shared combobox.** A single `StreamCombobox` component following the ARIA combobox pattern: keyboard up/down/Enter/Esc, a 200 ms debounce, and responses cached by TanStack Query.
- **Where it is used:**
  - **Lanes and Colour pickers:** a "Detected fields" group from `/timeline/fields`. Low-cardinality paths are marked and sorted first. Free-text JSON path entry stays available.
  - **Filter chip value and lane pin:** `/timeline/values` for the chosen dimension.
  - **Source picker and Find (entity search):** entity IDs from the known-entities listing, with a type selector when several entity types exist.
- **Empty and error states.** These are inline. A 503 shows "unavailable" without blocking free-text entry.

### Remembered grouping
- `localStorage` key `joxette.timeline.grouping.<sourceKey>`, where `sourceKey` is the sorted topic list or `entity:<type>`. It holds `{ lanesBy, colourBy }`.
- It is written when the user changes lanes or colour, and read when a panel has no `lanes=` param.
- The first-visit fallback resolves from the routing configuration (the entity types for the topics, from `StreamCatalog.entityTypesForTopics`, exposed through `/timeline/fields` as `entityTypes`), then from message types (non-NULL), then partition.

## Failure handling

| Failure | Behaviour |
|---|---|
| `lanesBy=entity:<type>` for topics not routed to it | 400 `ERR_VALIDATION`. The UI only offers routed types. |
| `fields` or `values` query times out | 503 for that request. The combobox shows "unavailable", and free text still works. |
| Too many panels (> 6) | The split drop zone is disabled, with a tooltip. |
| Follow capacity reached on a new panel | That panel shows the 409 inline. The other panels keep working. |
| `localStorage` unavailable | The fallback default is used, with no error. |

## Testing

| Layer | Approach |
|---|---|
| `entity:<type>` dimension | Unit tests for `StreamQuery`/`StreamSql`, using `@ParameterizedTest`: valid, unrouted 400, injection. Integration tests: density and events by entity against a real DuckLake; `unattributed` count; the entity filter chip. |
| `fields` / `values` | Unit tests for the SQL builders and the path allowlist. Integration tests: nested paths and arrays detected; caps (depth, count, sample); prefix binding; `(none)`. |
| Panel URL state | Vitest: prefixed round trip; legacy unprefixed links read as `p0`; byte-for-byte preservation of other params; 6-panel cap. |
| Split action | Vitest for the pure "new panel from lane" mapping, one case per dimension kind. |
| Remembered default | Vitest for the per-source key, write on change, fallback order, and the URL always winning. |
| E2E (Playwright, mocked) | Alt-drag a lane onto the drop zone to create a second panel with the right chip or source; a plain drag still reorders; autocomplete a JSON path into lanes; pick an entity from autocomplete; two panels share zoom and Live. |
| Manual | `feed.betgenius.fixture.v1` with lanes by fixture; split a fixture into its own timeline; check the drag preview in light and dark. |

## Out of scope

- Server-side saved panel layouts (that belongs to Saved Sets in sub-project 3).
- Autocomplete on header names. These can be added to `/timeline/fields` later.
- Kafka-direct sources for panels (sub-project 2).

## Addendum: entity type timeline (2026-12-07)

A timeline over every entity of one type, beside the per-entity timeline.

- **Source kind.** `entityType=<type>` (UI `src=entities:<type>`), exactly one of `topics`, `entity` or `entityType`. The type must be configured (404 otherwise).
  - **Rows:** `lake.main.entity_<type>` with the window predicates, every topic, so `entity_only` topics are covered.
  - **Lane-status topics:** the type's routed topics.
- **Dimensions.**
  - The default `lanesBy` is `entity:<type>`: one lane per `entity_id`, with top-50, pinned and `other` folding.
  - `entity:<other type>` is a 400.
  - The usual dimensions work too: topic, partition, messageType, header, json.
- **Events.** De-duplicated per `(topic, partition, offset, entity_id)`, like entity lanes. A message routed to two entities shows once per entity, and `entity` comes from the row. `unattributed` is `null` (every row has an entity).
- **Follow.** A new type-wide subscription on the recording bus, `subscribeEntityType(type)`, receives every routed record of the type. It counts as one subscription towards the follow capacity.
  - **Known limit:** live, a message routed to two entities of the type shows once, because follow de-duplicates per (topic, partition) offset. History shows it once per entity.
- **`/fields` and `/values`** accept the new source.
- **UI.**
  - **New page** `/entities/<type>/timeline`: single panel, source locked, linked from the entity type page. The static `timeline` segment wins over `$entityId`, so an entity whose id is literally `timeline` can't be opened at `/entities/<type>/timeline` (known limit).
  - **Source picker on `/timeline`:** offers "Entity type …", so type timelines can be stacked and split there.
  - **Remembered grouping:** `sourceKey` is `entities:<type>`, and the first-visit default is `entity:<type>`.
  - **Alt-drag:** dragging an entity lane out opens that entity's own timeline (`entity=<type>:<id>`), per the existing split rule.
