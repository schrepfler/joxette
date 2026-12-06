# Stream Timeline (StreamView port): Design

**Status:** approved in brainstorming on 2026-12-06. This document covers sub-project 1 of 3.

## Goal

Joxette gets one timeline view for its recorded event streams. The view adapts the interaction and visual design of [event-catalog/streamview](https://github.com/event-catalog/streamview), which is Apache-2.0 licensed.

- **One component at every scale.** The same view shows many topics, one topic, or one entity. Each lane is one value of a dimension that the user picks.
- **It replaces today's timelines.** The component takes over from `CassetteTimeline` on the topic and entity timeline pages. Every feature of today's timelines carries over. `CassetteTimeline` is deleted at the end.
- **Live and historical.** The view uses the shared, URL-synced time window from the telemetry UI work (sub-project 3b).

## Decomposition

| # | Sub-project | Contents |
|---|---|---|
| 1 | **Unified stream timeline** (this spec) | The new component, the `/timeline` page and the two existing timeline routes, fed by Joxette's recordings (the lake) for both live and history. Shareable view links. |
| 2 | Live from Kafka | A selectable source that reads topics straight from Kafka through a read-only consumer, including topics that Joxette does not record. |
| 3 | Collaboration | Saved Sets, timeline notes, embed code and copy-trace-as-JSON. These need server-side storage. |

## Decisions

| Topic | Decision |
|---|---|
| Approach | Port StreamView's canvas renderer, interactions and visual design to TypeScript React modules. Reimplement its engine's layout and binning in TypeScript. Do not vendor the Rust/WASM engine. |
| Aggregation | Server-side. Zoomed out, each lane shows density from DuckDB `time_bucket` counts. Zoomed in, the view loads individual events in chunks. |
| Lanes | `lanesBy` is one of `topic`, `partition`, `messageType`, `header:<key>`, `json:<path>`. It replaces today's "Group by". |
| Colour | `colourBy` uses the same dimensions and is optional. It replaces today's "And by". StreamView's failure (red) and changed-payload (amber) flags are **not** adopted, because Joxette has no such concept. Colour comes from message types and user groupings. |
| Trace | Clicking an event of a routed entity loads the entity cassette, highlights its events, and joins them with a line across lanes. It needs no correlation-ID heuristics. |
| Live source (this sub-project) | Joxette's recordings only, through a multiplexed follow SSE. Kafka-direct is sub-project 2. |
| Licence | Keep StreamView's `LICENSE` and `NOTICE` in `ui/src/components/stream/`. Each ported file carries an origin and "modified" header. Do not use their fonts or logos. |

## Architecture

### Backend (joxette-service)

All three endpoints read the recorded cassettes, meaning the general topic tables and the entity tables. They never read the telemetry lake. They run on a `DuckDBConnection#duplicate()`, like compaction and the health probes, so they never contend with the recording write path. Each query has a 10 s timeout. A query that times out returns `UpstreamUnavailableException`, a 503.

**Common inputs** (`StreamQuery`):
- `source`: exactly one of
  - `topics=a,b,c` (1–20 recorded topics);
  - `entity=<type>:<id>`.
- `lanesBy`: as in Decisions. The default is `topic` for multi-topic and entity sources, and `partition` for a single topic.
- `colourBy`: optional. Same dimensions as `lanesBy`.
- `filter`: repeatable. Each filter is a `key:value` chip, where the key is one of:
  - `messageType`
  - `partition`
  - `key`, the Kafka key
  - `header:<k>`
  - `json:<path>`

  Each chip has a `mode`, either `dim` or `hide`. Only `hide` filters are applied on the server; `dim` is client-side.
- `from`, `to` (ISO-8601 UTC).
- `pinned`: repeatable lane values that are always included.

**Endpoints:**

- **`GET /v1/timeline/density`**: counts per (lane, colour, bucket) over `[from, to)` at `step`.
  - `step` is at least 1 s. A request may return at most 2,000 buckets; more is a 400.
  - Result: the top 50 lane values by count in the window, plus `pinned`, plus an `other` lane with its total and its number of distinct values.
  - Each lane returns `{lane, total, buckets:[{t, count, byColour:{value: count}}]}`. Buckets with no events are omitted, and the client treats a missing bucket as zero.
- **`GET /v1/timeline/events`**: the events in `[from, to)`, in time order, at most 2,000 per page, with a cursor.
  - Each event carries `topic`, `partition`, `offset`, `timestamp`, `recordedAt`, `key`, `messageType`, `lane`, `colour`, `entity` (`{type, id}` when routed) and `preview` (the first 256 characters of the value).
  - The full value is fetched through the existing cassette replay endpoints.
- **`GET /v1/timeline/follow`** (SSE): live events for the source, with one connection carrying all lanes.
  - It multiplexes the existing replay follow mechanism, one cursor per topic.
  - It writes through the non-blocking `SseEventWriter` from sub-project 3a: a bounded queue of 256 that closes the connection on overflow, plus heartbeats.
  - Events:
    - `event` carries the same shape as an `/events` item.
    - `lane-status` reports `{topic, state: recording | paused | removed}`. It is sent when a recorder pauses or is removed.
    - `unavailable` and `available` are sent on catalog read failures.

**Validation:** request errors use the typed exceptions and RFC 7807 bodies with `ERR_VALIDATION`.
- Topic names must be recorded topics; an unknown topic is a 404 `ResourceNotFoundException`.
- JSON paths and header keys are validated against an allowlist pattern, and values are bound as parameters, never interpolated.
- Entity types must be configured.
- Limits: at most 20 topics, at most 50 lanes, at most 2,000 buckets per density request, and at most 2,000 events per page.

**SQL shape:**
- **Density:** `time_bucket(INTERVAL step, kafka_timestamp)`, grouped by the lane expression and the colour expression, over a `UNION ALL` of the selected general cassette tables (or the entity table filtered by `entity_id`). Each table contributes its constant topic name.
- **Lane expression** per dimension:
  - `topic`: a constant per table;
  - `partition`: `kafka_partition`;
  - `messageType`: `message_type`;
  - `header:<k>`: `headers_get(headers, k)`;
  - `json:<path>`: `json_extract_string(kafka_value_str, path)`.
- **Top 50:** a `QUALIFY` or a windowed rank picks the top 50 lanes, and the rest are folded into `other`.
- Retention bounds what history exists. There is no extra cap.

### Frontend (`ui/src/components/stream/`)

| Unit | Responsibility |
|---|---|
| `StreamCanvas.tsx` | The canvas lane renderer ported from StreamView: lane headers, density cells (stacked by colour share), event markers, the trace line, crosshair, hover tooltip. Theme colours come from tokens through `getComputedStyle`, so dark mode works. |
| `streamLayout.ts` | Pure TypeScript layout reimplemented from StreamView's engine: lane ordering (pinned first, then by count; user reorder persists in the URL), the time↔x mapping, marker placement, the density/events switch per lane and chunk. |
| `useStreamData.ts` | Chooses density or events per lane by zoom. It loads both in chunks through the TanStack Query cache from 3b, keyed by `(query, step, chunkStart)` and never by raw "now" while live. It merges follow events into the newest chunk. A reconnect refetches the gap from the end of the loaded data. Failed chunks refetch on recovery. |
| `streamUrlState.ts` | Serialises and parses the URL: `source`, `lanesBy`, `colourBy`, filters, pinned/hidden/order and lane colours, and the selected event (`topic:partition:offset`). The time window stays in the existing `from`/`to` params. This makes view links shareable. |
| `StreamToolbar.tsx` | The source picker (topics multi-select, or an entity), the `lanesBy`/`colourBy` pickers (with header and JSON-path inputs), filter chips (dim/hide), Find, the time-range picker, Fit and Back. It reuses `TimeWindowBar`'s Live behaviour. |
| `StreamSidePanel.tsx` | A resizable panel showing the selected event's JSON (the existing `JsonView`). Clicking any value adds a filter chip. It also lists the trace steps with the time between them and links to each step. |
| `StreamTimeline.tsx` | Composes the units above. Its props are `initialSource`, `defaultLanesBy`, and the dataset summary panel slot. |

**Routes:**
- `/timeline` is new, for multi-topic, and is added to the nav.
- `/topics/$topic/timeline` becomes `StreamTimeline` with a single-topic source and `lanesBy=partition`.
- `/entities/$type/$id/timeline` becomes `StreamTimeline` with source `entity=type:id` and `lanesBy=topic`.
- `CassetteTimeline.tsx` and its tests are deleted once nothing imports it.

## Behaviour

**Density vs events.** For each lane, the view uses the density counts for the visible window. If the visible events across the lanes number at most 2,000, it fetches them and draws markers. Otherwise it draws density cells. Lanes switch independently.

**Live.**
- When the window is pinned to now, one `/timeline/follow` connection feeds all lanes.
- Each event is appended to the newest chunk, and its density bucket is incremented on the client.
- Scrolling back unpins the view, and the Live button re-pins it, matching `/metrics`.

**Interactions:**
- **Navigation:** drag to pan, wheel or pinch to zoom around the cursor, a time-range picker, Fit, and Back (to the previous view).
- **Keyboard:** ← → move to the previous or next event across lanes in time order, ↑ ↓ change lane, and Esc closes the panel.
- **Lane headers:** each shows its value, its count in the window, and a colour swatch that can be changed. A lane can be pinned, hidden, or dragged to reorder. Lanes are capped at 50 visible, with the rest collapsed into "other (N values)".
- **Filter chips:** `key:value`, set to dim or hide. Clicking a JSON value in the side panel adds a chip.
- **Find:** search by key, by entity ID, by a JSON-path value, or by full-text match on the value. Results are listed, and clicking one jumps to and selects that event.
- **Trace:** clicking an entity event draws its trace across lanes, and the side panel lists the steps. When the topic has no entity routing, the trace control is disabled with a tooltip, and "filter by this key" is offered instead.
- **Dataset summary:** a collapsible right-hand panel showing the existing `DatasetSummaryPanel`, driven by the same window and filters.

**Carried over from today's timelines:**

| Today | New view |
|---|---|
| Partition colouring (topic timeline) | Default `lanesBy=partition` |
| Topic colouring (entity timeline) | `lanesBy=topic` |
| "Group by" / "And by" (message type, header, JSON path) | `lanesBy` / `colourBy` |
| JSON panel (`JsonView`) | The side panel |
| ← → stepping | Kept, now across lanes |
| Pan, zoom, Fit | Kept, on the shared window |
| Progressive "load more" | Chunked loading, plus live |
| Density bar charts and partition heatmap | Replaced by per-lane density strips |
| Highlight predicate (dimming) | Filter chips in dim mode |
| Dataset summary panel | Kept, as a collapsible side panel |

## Failure handling

| Failure | Behaviour |
|---|---|
| A query times out or the catalog read fails | A 503 for that request. The affected lane shows an inline error with Retry, and other lanes keep working. Data refetches when the read recovers. |
| Unknown topic or entity type | A 404 or 400 using RFC 7807. The toolbar shows the error. |
| A recorder is paused or removed while the view is live | `lane-status` marks the lane "not recording", and history stays visible. |
| A slow client on follow | The connection is closed on queue overflow. The client reconnects and fills the gap. |
| A lane dimension with many values | The top 50 plus an "other" lane. Pinned values are always included. |
| Recording is unaffected | All queries run on a duplicated connection with a timeout, never through the shared write path. |

## Testing

| Layer | Approach |
|---|---|
| Request validation and SQL builder | Unit tests, using `@ParameterizedTest` over the `lanesBy` and `colourBy` dimensions, the limits, and injection attempts in JSON paths and header keys. |
| Density and events | Integration tests against a real DuckLake with Kafka Testcontainers. They cover counts per lane, colour and bucket; the top 50 plus `other`; pinned lanes; entity sources; hide filters; and events paging with a cursor. |
| Follow | An integration test with two topics on one SSE connection. It covers events from both topics, `lane-status` after a pause, and gap fill after a reconnect. |
| API contract | `SpringDocIT` regenerates `docs/openapi.json`. |
| UI units | Vitest for `streamLayout` (placement, the density/events switch, lane caps and order), `streamUrlState` (round trip), chunk keys (no raw now while live), filter chips, keyboard navigation and trace building. |
| UI end-to-end | Playwright with a mocked backend. It covers: zoom switching from density to events; a pan loading the adjacent chunk; Live re-pinning; a click opening the side panel; clicking a value adding a chip; a trace drawn across lanes; a copied URL reopening the same view; and both timeline routes rendering the new component. |
| Manual | A visual check on the running stack with the `feed.betgenius.fixture.v1` recording (about 428k rows), in light and dark mode. |

## Out of scope (this sub-project)

- Reading topics straight from Kafka, including topics that are not recorded (sub-project 2).
- Saved Sets, timeline notes, embed and copy-trace (sub-project 3).
- Failure and changed-payload flags.
- StreamView's own server, its storage and its broker adapters.

## Addendum (2026-12-06): StreamView JSON preview in the side panel

The side panel renders the selected event with a port of StreamView's JSON preview (`highlight()`, `index.html` 1565–1590, and its `pre.code` CSS, lines 132–135 and 234–239). It does not use the generic `JsonView` tree. `JsonView` stays unchanged everywhere else.

- **Meta grid** (StreamView's `dt`/`dd` cells): topic, partition, offset, Kafka timestamp, recorded at, key, message type and entity.
- **Headers**: one line per header, `key: value`. Clicking one adds a `header:<key>` chip.
- **Payload**: pretty-printed, one line per JSON line, coloured by token type (key, string, number, boolean/null, punctuation).
  - Every scalar whose path is a valid `json:` path is a button: "Filter the timeline by this value". It adds a dim chip.
  - When a matching chip is active, the button is marked active, and clicking it removes the chip.
  - An empty string is not clickable.
- **Large values**: arrays longer than 50 items show the first 50 and a "+N more" toggle. Rendering is plain lines, not a component tree, so it stays fast.
- **Copy JSON** copies the record (key, headers, value). **Copy** on the trace header copies all events of the trace as JSON.
- **Colours and fonts** come only from Joxette's tokens, so dark mode works. StreamView's fonts are not used.
