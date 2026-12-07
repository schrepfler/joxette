# Stream timeline: colour first, interactive legend, legend drag to a new timeline

Date: 2026-12-07. Builds on sub-project 1b (grouping) and the pickers work (`2026-12-07-stream-timeline-pickers-design.md`).

## Goal

Choosing what to look at should colour events, not split them into many lanes. Lanes stay coarse unless the user asks for them. A live legend explains the colours: hovering a group highlights it, and dragging a group out opens a timeline showing only that group.

## 1. Colour-first defaults

`firstVisitLanes` / `resolveGrouping` (ui/src/components/stream/streamGrouping.ts) change for sources with no URL lanes and no remembered grouping:

- **Lanes:** `topic` for every source kind. A single topic gives one lane, which replaces the old `partition` default for one topic. Entity and entity type sources keep their source but are laned by `topic` too.
- **Colour,** first match wins:
  1. `messageType` when `/timeline/fields` reports `messageTypes: true`;
  2. otherwise `entity:<type>` for the first routed entity type (`fields.entityTypes[0]`), and for an entity type source its own type;
  3. otherwise none.
- **Unchanged:**
  - A URL `lanes` / `colour` still wins.
  - A remembered grouping (`joxette.timeline.grouping.<sourceKey>`) still wins.
  - The colour/lanes same-entity-type rule still applies; with `topic` lanes, any routed entity type is a valid colour.
- **Fallback:** while `/fields` is loading, the default still waits ("Choosing lanes…"). When `/fields` fails, lanes are `topic` and there is no colour.

## 2. Interactive legend

The `ColourLegend` component (StreamToolbar.tsx) becomes interactive. It is shown whenever a colour dimension is set.

- **Content:** the colour groups in the current view, from the existing `colourLegend(canvasLanes, view, step)`, so it updates as the view pans, zooms or follows live.
  - Each entry shows its swatch, value and count, sorted by count descending.
  - The first 12 entries are shown, then a "+N more" button that expands the full list. The expanded list has a filter input (case-insensitive contains) and scrolls past 12 rows.
  - The `(none)` entry keeps its dashed swatch and title.
- **Hover a legend entry,** or focus it with the keyboard:
  - Events of that group are drawn normally on every lane.
  - All other events are drawn faded. This uses the same fade the dim chips use, applied as a transient highlight with no URL change.
  - Leaving the entry clears the highlight.
- **Hover an event on the canvas:** the legend entry of that event's colour value is marked (`aria-current="true"`, highlighted row). The existing canvas hover state supplies it.
- **Click an entry:** it toggles a dim chip `dim:<colourDimension>:<value>`, a persistent highlight in the URL like any chip. A second click removes that chip. The entry shows it is pinned (`aria-pressed`).
- **Accessibility:** entries are buttons in a `role="group"` labelled `Colour legend: <dimension label>`. Hover and focus behave the same. Count text is not announced on every live update.

## 3. Drag a legend entry into a new timeline

- **Drag:** legend entries are draggable with pragmatic-drag-and-drop, as a new drag type `stream-legend-group` carrying `{ panel, source, dimension, value }`. No Alt key is needed.
- **Drop:** while a legend entry is dragged on `/timeline`, the existing new-timeline drop zone (Task 12 of 1b) is shown. Dropping there adds a panel built as follows:
  - **source:** the dragged panel's source;
  - **lanes:** the dragged panel's lanes;
  - **colour:** the dragged panel's colour dimension;
  - **filter:** one chip `only:<dimension>:<value>`.
  - The existing rules apply: at most 6 panels, the drop zone is disabled when full, and every new panel has a source.
- **Single-source pages** (entity, topic and entity type pages, and their full-page routes) have no drop zone. On those pages a legend entry offers "Open in a new timeline" in its tooltip and context action. It navigates to `/timeline` with the current panel as p0 and the new panel as p1.
- **Drag preview:** the swatch and value, themed like the lane drag preview.
- **Alt-dragging a lane** is unchanged.

## 4. "Only" filter

A new filter mode next to `dim` and `hide`. It keeps only the events whose `key` equals `value`.

- **URL / wire:** `only:<key>:<value>`, with the same key grammar as hide, including `entity:<type>` keys and `(none)`. It goes through the same `parseFilter` and `encodeFilter` as hide.
- **Backend:**
  - `StreamFilter` gains mode `ONLY`. Every endpoint that applies hide filters applies only filters as their positive counterpart, with the same bound-parameter rules: density, events, follow, fields, values, header-keys, range and record (record ignores filters as today).
    - For a value dimension: `value = ?`.
    - For `(none)`: `value IS NULL`.
    - For an entity key on the same entity table: `entity_id = ?`.
    - Otherwise `EXISTS (…)`, pruned by bucket and bounded by the window like the hide `NOT EXISTS`.
  - Several only chips on the same key are OR-ed, and chips on different keys are AND-ed. Hide chips still apply on top.
- **Follow (live):** `EventValues.passes` applies only filters the same way.
- **UI:**
  - The filter-mode toggle (`FILTER_MODES`) gains `only`, titled "Show only matching events".
  - Only chips are sent to the server like hide chips (`streamQueryId` includes them).
  - Chips show the mode as the label (`only`) and use the existing editable-value chip.
  - `chipMatches`/`isDimmedBy` are unaffected; only chips are server-side.
- **Docs:** `docs/stream-timeline.md` filter grammar, CLAUDE.md timeline table note, and `docs/openapi.json` regenerated (description changes only).

## 5. Testing

- **Backend:**
  - real-DuckDB tests for only on each dimension kind (topic, partition, messageType, header, json, entity on the same table, entity via EXISTS, `(none)`);
  - OR within a key and AND across keys;
  - only combined with hide;
  - density/events/values agree;
  - follow `passes`;
  - `StreamFilter` parsing.
- **UI unit:**
  - the new first-visit defaults (each fields shape and source kind; remembered and URL groupings still win);
  - legend hover fades other groups (the canvas draw receives the highlight) and canvas hover marks the entry;
  - legend click toggles the dim chip;
  - legend "+N more" with filter;
  - legend drag builds the right panel;
  - the "Open in a new timeline" navigation;
  - the only mode in the toggle and chips.
- **E2e:**
  - a first visit to a topic gives one lane coloured by message type;
  - hovering a legend entry fades others (checked through an exposed draw-state attribute, not pixels);
  - dragging a legend entry to the zone adds a panel whose density request carries `filter=only:…`.

## Out of scope

Colour palette changes. Server-side top-N folding of high-cardinality colours (P4) stays a separate item. The legend shows what the density/events in view contain.
