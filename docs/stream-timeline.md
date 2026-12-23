# Stream timeline API

Read API behind the UI's unified stream timeline (`/timeline`, `/topics/<t>/timeline`, `/entities/<type>/<id>/timeline`,
`/entities/<type>/timeline`).
Code: `joxette-service/src/main/java/com/joxette/timeline/`. It reads only the general cassette tables and the
entity tables (plus the config tables), never the telemetry lake.

## Query execution

Every density, events, find, range and record query, and the follow stream's catalog reads and heartbeat probe, runs on its own
`duplicate()` of the `streamsDuckDbConnection` bean, never on the shared connection and never inside
`synchronized(duckDB)`, so a slow read cannot block recording. Follow *events* come from the in-memory recording bus,
not from DuckDB.

- A fixed pool of 8 platform threads (JNI calls pin virtual-thread carriers) caps concurrency at 8 queries.
  Record lookups (`/record`) have a separate pool of 2, so the side panel never waits behind density or events queries,
  and the SOL editor's field hints another 2, so slow hints never hold up the timeline.
- Each query has a 10 s budget. Waiting for a free slot counts towards it.
- Each duplicate gets `SET TimeZone = 'UTC'`, `SET http_retries = 1` and `SET http_timeout = 10` (settings are per connection).
  The timeout bounds a wedged object-storage read that `Statement.cancel()` cannot unblock.
- A timeout or SQL failure is a 503 `ERR_UPSTREAM_UNAVAILABLE`. The detail says `queued` (never got a slot) or `running`.
  SQL and paths are never returned to the client. The executor logs them at WARN; the global exception handler also
  logs each 503 at ERROR with its cause chain.

### Cancelling abandoned reads

The JSON reads are synchronous, and Tomcat only notices a closed connection when it writes the response, i.e. after the
query; a proxy may even keep its upstream connection open. So the browser says so: `/density`, `/events`, `/values`,
`/range`, `/fields` and `/header-keys` take an optional `requestId=<uuid>` query parameter (anything but a UUID that
round-trips is 400 on field `requestId`; an id still in use is 409, so one request can never cancel another), and
`POST /v1/timeline/requests/{id}/cancel` (no body) cancels that request: a statement still queued is skipped, a running one gets
`Statement.cancel()`. The request then ends with 503 `ERR_REQUEST_CANCELLED` (Joxette has no 499; the client has gone, so
the body is best effort), logged at DEBUG, and `joxette.timeline.requests.cancelled{endpoint}` counts it: the counter counts requests that
ended cancelled, so a cancel that arrives after the request's last statement (the read then answers normally) leaves no
trace, nor does one for an unknown id. The UI's
`getJson` adds a fresh `crypto.randomUUID()` to the URL of these six reads (`cancellable`) whenever it is given an
`AbortSignal`, after any cache key was derived (the id never enters TanStack Query keys or `streamQueryId`); `/matchers`
and `/record` never carry an id or send a cancel. On an abort before the response arrives it sends the cancel POST with `keepalive: true` and no headers or body, ignoring its outcome. Both are CORS-simple requests: a
custom header would have made every cross-origin timeline GET preflighted (the preflight cache is per URL). The cancel
needs no `X-API-Key` (see [security.md](security.md)). Without `requestId` nothing changes. At most 1024
requests are cancellable at once; past that a request runs uncancellable and a WARN is logged (at most once a minute).
Cancellation is per node: the registry of cancellable requests is in memory, so the cancel POST must reach the replica
that runs the read. With several replicas behind a load balancer that needs session affinity (sticky sessions) for
`/v1/timeline/*`; otherwise a cancel that lands on another replica is a no-op (still 204) and the query runs to its
10 s timeout. Not covered: a non-browser client that just drops the connection still runs to the 10 s timeout. The stamp registry load a
request may trigger is detached from its cancel (it serves every request).

### Server-Timing

With `joxette.timeline.server-timing=true` (default off), the JSON responses of `/density`, `/events`, `/values`, `/range`,
`/fields` and `/header-keys` carry `Server-Timing: wait;dur=…, query;dur=…, build;dur=…, serialize;dur=…` (milliseconds).
`wait` is the time the request's statements queued for a pool thread; `query` is their on-thread time, execution plus
fetching and mapping rows (value decoding is inside it); `build` is the service's remaining work (lanes, `other`, cursors);
`serialize` is writing the response body. Not sent on `/follow`, `/record`, `/matchers` or errors. With the flag on the
controller serializes the body itself (same bytes as without it). Read it in browser devtools: Network, select the request,
Timing tab (Server Timing section); the rest of the request's total (queueing, stalled, waiting, content download) is browser
and transport. If `wait` + `query` + `build` + `serialize` is at least 90 % of the request's total on a realistic deployment,
a WebSocket transport would not help.

## Endpoints

| Endpoint | Notes |
|---|---|
| `GET /v1/timeline/density` | `step` in seconds, 1 to 366 days (366 * 86400 s), else 400. At most 2000 buckets, else 400 (not clamped); `from`/`to` are floored/ceiled to multiples of `step` and returned aligned. Lanes: pinned first, then kept lanes (`keep`) that have events, then by count, at most 50 in total (each pin takes a slot, even with no events: `total: 0`; a kept lane without events takes none and is not returned); the rest fold into `other {total, values, buckets}` (`null` if nothing folded). Bucket `t` is epoch milliseconds; empty buckets are omitted; `byColour` is `{}` without `colourBy`. Counts are not de-duplicated. |
| `GET /v1/timeline/events` | Time order `(timestamp, topic, partition, offset)`, `limit` 1 to 2000 (default 2000), signed opaque `cursor`, de-duplicated by `(topic, partition, offset)`, plus `entity_id` for row-per-entity sources (an entity type source, or `entity:<type>` lanes), so a message routed to two entities shows once per entity. `preview` is the first 256 chars of the value. Optional `find`. With `dim` chips each event also carries `dimmed` (see Dim chips). |
| `GET /v1/timeline/follow` | SSE, see below. Takes `dim` chips like `/events`. |
| `GET /v1/timeline/fields` | JSON paths in the newest `sample` values (default 2000, max 5000) of the window: `{paths: [{path, present, distinct, sampleValues}], entityTypes, messageTypes, sampled}`. Depth <= 6, at most 200 paths, `distinct` capped at 1000, 5 sample values; values over 256 KiB are skipped; leaves over 128 characters count toward `distinct` but are never returned as sample values. `distinct <= 50` is a good lane. |
| `GET /v1/timeline/values` | Top values of `dim` (any lane dimension, `key`, `entity:<type>`; here `dim` names the dimension, on `/events` and `/follow` it is a dim chip) in the window: `{values: [{value, count}]}`, by count then value, `(none)` for NULL. `prefix` (case-sensitive, bound), `limit` default 50, max 200; hide and only filters apply. |
| `GET /v1/timeline/header-keys` | Header keys in the window, for the Lanes and Colour box: `{keys: [{key, present, distinct, sampleValues}], sampled}`. Without `q` the newest 2000 rows of the window are read (the `/fields` sample and order); with `q` (at most 128 characters, else 400; a case-insensitive substring of the key, `\`, `%` and `_` matched literally, bound) every row of the window is scanned. Top `limit` (default 20, 1 to 50) keys by the rows carrying them, then key. `present` is the share of the rows read carrying the key (a key repeated in one row counts once), `distinct` its distinct values over every occurrence, capped at 1000, and `sampleValues` up to 5 distinct values (sorted) of at most 128 characters; `sampled` is the number of rows read. Same source params and checks as the other reads (400/404, `entity_only` topics only via their entity type). Runs on the density/events pool. |
| `GET /v1/timeline/range` | The source's recorded span, `{from, to}`: its first and last Kafka timestamps (ISO instants), both `null` when it has no rows. Same source params (`topics=`, `entity=` or `entityType=`) and checks as the other reads (400/404, `entity_only` topics only via their entity type); unbounded in time, an entity source still prunes by its bucket. Runs on the density/events pool. Fit uses it. |
| `GET /v1/timeline/matchers` | Names for a `matcher:<type>` dimension's ids: `topics=` (a topics source) and `type=<entity type>`, `{type, matchers: [{id, name, ordinal, label}]}` (see Matcher dimension). Empty unless index reads are on. |
| `POST /v1/timeline/requests/{id}/cancel` | No body. Cancels the read sent with `requestId={id}` (see Cancelling abandoned reads); that read then ends with 503 `ERR_REQUEST_CANCELLED`. Always 204: unknown, finished and malformed ids alike (no oracle). Needs no `X-API-Key` (see [security.md](security.md)). |
| `GET /v1/timeline/record` | One event's full value (base64url) and headers by `topic`, `partition`, `offset`, looked up within 1 s of its Kafka timestamp `at` in the source's table (`topics=`, `entity=` or `entityType=`). `topic` must be a source topic for a topics source. 404 when not there. |

Common parameters:

- `topics=a,b` (1 to 20 recorded topics, none `entity_only`) **or** `entity=<type>:<id>` (split at the first `:`, id 1 to 512 chars) **or** `entityType=<type>` (see Entity type source). Exactly one.
- `lanesBy` / `colourBy` = `topic | partition | messageType | header:<key> | json:<path> | entity:<type> | matcher:<type>` (see Entity dimensions and Matcher dimension). Default `lanesBy` is `partition` for a single topic, `entity:<type>` for an entity type source, else `topic`.
- `filter`, repeatable (at most 20): `<dim|hide|only>:<key>:<value>`. Key is a lane dimension, `key`, or `entity:<type>` (value is the entity id).
  `hide` drops matching events and `only` keeps only matching events, both on the server (`/density`, `/events`, `/values`,
  `/follow`); several `only` filters on one key are OR-ed, keys are AND-ed, and hide filters apply on top. `filter=dim:…` is
  accepted and ignored: dim chips travel as `dim` (below).
  Empty values are rejected (400); use `(none)` to match NULL or missing values. A `partition` filter value must be an integer.
- `dim` (`/events` and `/follow` only), repeatable (at most 20): `<key>:<value>`, a dim chip with the filters' keys, value
  rules and limits (400 on the `dim` field). Dim chips select nothing; see Dim chips.
- `pinned` (`/density` only), repeatable (at most 50, each at most 512 chars): lane values that are always returned. They count towards the 50-lane cap.
- `keep` (`/density` only), repeatable (each at most 512 chars; distinct `pinned` and `keep` values at most 50, else 400 on `keep`):
  lane values ranked ahead of the other unpinned lanes when they have events in the window; returned with `pinned: false`.
  The browser requests a view as several 500-bucket chunks and each chunk ranks its own lanes, so a lane near 50th could be
  a lane in one chunk and fold into `other` in the next (a gap over that chunk, a low total). Once a chunk of the view
  returns `other`, the UI fixes the lanes it shows (pins, hidden lanes, manual and automatic order and the 50-lane cap
  applied; minus the pinned ones) as the view's keep set and refetches every chunk once with it; later chunks (pans) use
  the same set; hiding or unhiding a lane recomputes it once (from the first pass), and a new query or step starts
  without one. While the set applies, the UI draws only pinned and kept lanes:
  a lane the server returns in a kept lane's free slot (a kept lane with no events in that chunk) goes to `other` in the
  browser, so a lane is a lane in every chunk or in none. Views that never fold a lane send no `keep`.
- `from`, `to`: ISO-8601 instants, `from < to` (density and events only).
- A NULL dimension value is the lane `(none)`.

Limits: 20 topics, 50 lanes, 2000 buckets, 2000 events per page, 20 filters, filter values 1024 chars.
Header keys match `[A-Za-z0-9._-]{1,128}`; JSON paths are a `$.a.b[0]` subset. Invalid values are a 400 `ERR_VALIDATION`;
a missing required parameter is a 400 `ERR_MISSING_PARAMETER` and an unparsable one (e.g. a non-ISO instant or a
non-numeric `step`) a 400 `ERR_TYPE_MISMATCH`; an unknown topic or entity type a 404, a bad cursor a 400 `ERR_INVALID_CURSOR`.

Header values are the stored text: UTF-8, or standard base64 for non-UTF-8 bytes. JSON dimensions decode `kafka_value`
(`kafka_value_str` no longer exists); non-UTF-8 or non-JSON values read as `(none)`.

### Dim chips

`/events` and `/follow` judge each `dim` chip on the full record and return `dimmed` on every event: `true` when the event
misses any chip (its value differs from the chip's), `false` when it matches them all. The field is absent without `dim`.
Dim chips never change which events are returned, their order, the cursor, de-duplication or entity lanes, and `/density`
does not take them: in the UI a dim change refetches the events in view, and density only for the live reconnect gap
(follow reopens with the new chips, and what arrived meanwhile is refetched as after any reconnect).

- Values are the filters' values (`(none)` for NULL), so a chip on a header, or on a JSON path past the 256-character
  `preview`, is judged as reliably as a hide filter. History judges in SQL with bound parameters, over the page's rows only (an outer select after the limit, the value decoded once); follow judges the bus
  record with the same rules (`EventValues.dimmed`).
- A chip the server cannot judge counts as a match (does not dim): a `json:` chip on a value that is not JSON (or not
  UTF-8, or NULL; `json_valid` is false). This mirrors the browser, which never dims on what it cannot read. A JSON value
  without the path is `(none)`, which is judged.
- `entity:<type>` chips: on the rows' own entity table (entity lanes or colour of that type, an entity or entity type
  source of that type) the row's `entity_id`; otherwise the entity of that type the recorder's routing rules give the record
  (as attribution does), `(none)` when none. Without routing rules (no attributor) such a chip cannot be judged and matches.

The UI sends its dim chips and prefers `dimmed` to judging the event's preview, which it still does for an event judged by
other chips (until refetched) or without the field.

### Find (events only)

`find=key:<v> | entity:<id> | text:<v> | json:<path>:<v>`, at most one, value non-empty (max 1024 chars).
Matches come back in time order like any page. `entity:` find prunes by entity bucket and by the time window.

### Entity attribution

For topic sources, each event may carry `entity {type, id}`. It is computed with the recorder's own routing rules via the
side-effect-free `MessageRouter.resolveEntityRoutes`, and extraction failures are never logged. Entity sources take the
entity from the entity table.

### Entity dimensions

`lanesBy` / `colourBy` = `entity:<type>` (topics sources only; at least one source topic routed to `<type>`, else 400; both
dimensions must name the same type) reads `lake.main.entity_<type>` for the source topics: one lane per `entity_id`, and a
message routed to several entities of the type counts once per entity. Events with no row for the type leave the view;
`/density` returns their count in the window as `unattributed` (hide filters not applied; `null` without an entity
dimension). Events carry `entity` from the row. A hide filter `entity:<type>:<id>` drops that entity's events
(`NOT EXISTS` against the entity table, pruned by bucket). An only filter `entity:<type>:<id>` keeps only that entity's
events (`EXISTS`, pruned by bucket and bounded by the window; `entity_id = ?` on the type's own table), and
`entity:<type>:(none)` keeps the events with no row for the type. Live events take the dimension from the recorder's routing
rules: the first entity of the type when a message has several (history shows one event per entity).

### Entity type source

`entityType=<type>` reads `lake.main.entity_<type>` for every entity and every topic (so `entity_only` topics are covered).
Only entity types matching `[a-z][a-z0-9_]{0,63}` can be used: a type longer than 64 characters can't be a timeline
source or an `entity:<type>` lanes / colour dimension (400).
Lanes default to `entity:<type>` (one per entity); another type's entity dimension is a 400; events carry `entity` from the
row, once per entity; `unattributed` is `null`. Follow uses one type-wide recording-bus subscription. Live, a message routed
to two entities of the type shows once (follow de-duplicates per (topic, partition) offset); history shows it per entity.

In the UI the source is `entities:<type>` (`p<i>.src`; its remembered grouping is keyed `entities:<type>`), opened from
the entity type page at `/entities/<type>/timeline` (locked, one panel, no summary) or from the source picker's
"Entity type" row on `/timeline`. Fit works for it like any other source: `/timeline/range?entityType=<type>` spans
every entity of the type.

The SOL editor's field menus use these reads, with no endpoint of their own: `GET /v1/timeline/fields?entityType=<t>` lists
payload paths, and `GET /v1/timeline/values?entityType=<t>&dim=json:<path>&filter=only:messageType:<event>` lists a path's
values for one event (`only:topic:<event>` when events are named by topic). What follows each event comes from the SOL batch
preview's `next`.

A locked single-source timeline (topic, entity, entity type pages) opens on the shared time window. If its first load
shows no events, it runs Fit once, exactly as the Fit button does (Back returns to the previous window); it never
repeats that for the source, and does nothing when Fit finds no range (a source with no rows, a 404 or 503 range).

Fit reads `/timeline/range` for every panel's source and spans the union, with 2 % room either side (at least 2 s).
A 503 from it shows the "unavailable" notice, as before.
The stacked `/timeline` page does not auto-fit.

### Follow

SSE events: `event` (a `StreamEvent`), `lane-status {topic, state}` (`recording | paused | removed`), `unavailable {detail}`,
`available {}`, plus `: heartbeat` comments every `joxette.replay.follow.heartbeat-seconds` (default 15 s).

- Starts at the moment of connection; clients fill gaps with `/events`.
- `lane-status` is sent once per topic on connect and again on pause, resume or delete.
- Events are de-duplicated by the per-(topic, partition) offset high-water mark. The mark is reset when a lane is removed or re-created.
- Keys are raw strings (the bus carries the key as the consumer string).
- `unavailable` / `available` come from a heartbeat probe that reads recorder states through the catalog each heartbeat:
  one `unavailable` per outage, `available` on recovery.
- On a recording-bus subscription overflow the server sends `unavailable` and then closes. A full per-connection writer
  queue (a client that falls 256 events behind) closes the connection without a notice. Either way the client reconnects
  and refills via `/events`.
- One bus subscription per topic (one for an entity) counts towards `joxette.replay.follow.max-subscriptions`, shared with the
  existing follow endpoints. Exceeding it is a 409.

```bash
curl -s "localhost:8080/v1/timeline/density?topics=feed.betgenius.fixture.v1&lanesBy=partition&colourBy=header:__TypeId__&from=$(date -u -v-1H +%FT%TZ)&to=$(date -u +%FT%TZ)&step=60" | jq '.lanes[] | {lane, total}'
curl -N "localhost:8080/v1/timeline/follow?topics=feed.betgenius.fixture.v1&lanesBy=partition"
```

## Metadata index

With `joxette.index.enabled` (writes, default false) and `joxette.index.read-enabled` (reads, default true: see
Known limits) both on,
read per request, and indexed rows present (see `docs/metadata-index.md`), each request resolves S: the config stamps
whose rows the index can answer for every substituted dimension (json/header/key dimensions whose field has today's
definition and a string/long/boolean type; entity types the stamp routes). Every source select of the `src` CTE becomes
two arms over the same table(s):

- arm I: `CAST(metadata.stamp AS VARCHAR) IN (S) AND metadata.skipped IS NULL`. Substituted dimensions read
  `metadata.fields."<name>"` / `metadata.entities.<type>`, and `only` filters on them reach the Parquet scan, where arm
  I skips row groups (string and long fields, entities; see Known limits for what arm F still reads);
- arm F: every other row, read exactly as before (decode `kafka_value`, probe entity tables).

Entity filters and `find=entity:` on topics sources move into the arms, so entity-table probes run only for arm F rows.
`entity:<type>` lanes and colour, and `unattributed`, keep today's entity-table statements (reading them from the general
tables is deferred: general and entity rows don't always carry the same stamp). Topic-source events take their entity
from the row's `metadata.entities` when its stamp routes exactly the entity types the live router routes for the topic,
otherwise from the router; live `/follow` applies the same rule to the bus record's metadata. `/fields` paths and
`/header-keys` keys carry `indexed: {name, type, substitutes}` when every source topic indexes them in the stamp it writes
today. Dim chips always decode.

Results equal the all-decode read (`MetadataIndexReadExactnessTest`: a corpus of awkward values written through the
recorder's path in phases — index off, on, a field redefined, then a GDPR erase and an entity truncate — on Parquet and
inlined rows). GDPR delete, entity retention, entity truncate and entity-type delete clear the general rows' `metadata`
so those rows fall back to arm F. Known divergences, accepted: copies of one message (same topic, partition, offset)
routed to different ids answer per copy in arm I; a partial write (general row committed, entity row quarantined) keeps
an indexed id no entity table has. `read-enabled=false` switches reads back without stopping writes.

### Matcher dimension

`matcher:<type>` (lanes, colour, `hide`/`only` filter keys and `dim` chips; topics sources only, a `400` with `entity=` or
`entityType=`, `/values` included) shows which entity matcher produced each event's `<type>` id. Its values are matcher
ids (stable across renames and reorders); `only`/`hide`/`dim` take an id (digits) or `(none)`. It is answered only from
the index: `metadata.matched.<type>` for rows whose stamp is in S_T, the stamps of the source topics whose config routes
the type at all (spec 7.4; not attribution's "exactly today's types" rule, because the id is an ingest-time fact valid
under any stamp that routed the type). Rows recorded without the index, under a stamp that doesn't route the type, or
with no matching matcher are `(none)`; there is no decode fallback. With entity lanes the entity table's rows are read,
which carry the same metadata.

**It needs both `joxette.index.enabled` (default false) and `joxette.index.read-enabled`** (default true). With
reads off, or when a table the request reads has no VARIANT `metadata`, every event is `(none)` (a NULL
column, no error), so a saved view keeps working. The check is strict: every general table of the source topics must
have VARIANT `metadata` too, even with entity lanes, which read only the entity table (live `/follow` carries general
rows). An `only` filter on an id also carries
`TRY_CAST(metadata.matched."<type>" AS BIGINT) = ?` in every base select, so BIGINT statistics can skip row groups.

`GET /v1/timeline/matchers?topics=…&type=<type>` returns `{id, name, ordinal, label}` for every id the source topics'
stamps record for the type: `name` is the matcher's current label (from today's matcher table; null when unnamed or
deleted), `ordinal` its position in the newest stamp listing it, `label` the name or `#<ordinal + 1>`. "Newest" is the
stamp the recorder writes for the topic today first (the registry's own order is by first registration, which is stale
after a config revert), then, for ids no longer in today's config, the most recently registered stamp listing them.

In the UI the Lanes and Colour boxes offer "Matcher · <type>" for every routed entity type (`/timeline/fields`
`entityTypes`), on topics sources only and only when `/config/runtime` reports both `joxette.index.enabled` and
`read-enabled`; otherwise it is not offered, but a URL that carries it (`lanes=matcher:<type>`, `f=only:matcher:<type>:<id>`)
still loads. Lane captions, legend entries, chips and the side panel show the `label` from `/timeline/matchers` (cached
per source and type for 60 s); URLs, requests and chip values stay ids, an id the answer does not list shows as `#?<id>`.
The entity matcher editor's hits & misses lanes link to the timeline by matcher under the same condition.

Live `/follow` reads the same ids from the bus record's metadata, from an S_T resolved once per session and refreshed
with its attribution set (registry generation or TTL), never per record.

## Sequence mode (stream editor)

The replay-stream editor (`/streams/new?entityType=<type>`, `/streams/{id}/edit`) is the sequence view of an entity type. It
reuses none of the timeline endpoints: the preview is `POST /v1/cassettes/entities/{type}/sol-examples` in page mode
(below; speeds 0.5 to 10), re-run 300 ms after the last keystroke with the previous request aborted; a parse error keeps
the last good result, dimmed, with the error. Each example is one row of equal-width chips
(order matters, time does not) under bars for the pattern elements the server reports in `segments`; a bar shows
`originalMs → replayedMs` (for example `2s → 0s`). The canvas draws only the visible rows; the hidden list
`Sequence elements` is the keyboard path (arrow keys move, Enter or the menu key opens the element menu).

The preview scans entities in pages of 100 (by `entity_id`, only entities with events in the window and message types),
each loaded with only the payload keys and `ix_` fields the query references, and caches every page by entity type,
window, message types, that field plan and the page start (`SequencePageCache`). A keystroke that changes the query but
not the fields it references, or a larger `maxSequences`, reuses the pages already loaded. A cached page or entity total
is reused while younger than `joxette.sol.preview-cache-max-age` (default 60 s) from when it was loaded, so the preview can
lag recording by up to that long; a GDPR entity delete, entity truncate, entity-type delete or entity retention run in this
process drops every entry of the type at once (another node's are seen once the entries expire). Idle entries go after 10
minutes; the cache holds at most `joxette.sol.preview-cache-max-bytes` (default 256 MB) or 10 % of the max heap,
whichever is smaller, of estimated heap (value, key, headers, ids and `ix_` dims at 2 bytes per char, plus 300 bytes per
record). Counts, the model, next events and the sunburst come from the pages; the example rows are run again on their
entities' full records. The result's `entityTotal` is the number of entities with events in the window and types
(`totalSequences` of them were scanned); count mode (no `paged`) caps `maxSequences` at 5000. Measured
2026-12-21 on local data: `docs/benchmarks/2026-12-21-sol-preview-loading.md`.

**Scrolling.** The editor loads the preview a page at a time (`useStreamPreview`, a TanStack `useInfiniteQuery` keyed by
entity type, query text, speed, the unmatched toggle and the saved stream's window and message types): scrolling the
Examples or Barcode rows to within one viewport height of the bottom loads the next page (one scroll, one request).
Loading without a scroll is bounded: a page whose end is already in view, or a response without rows (10 empty pages
scanned), loads the next one by itself, but at most 4 requests per query object run without a user scroll (the first
page included); then the editor stops and the status line offers "Keep scanning" (4 more). A user scroll that reaches
the end, the button, or a new query object (text after its debounce, speed, toggle, window, types) starts the count
again. A next page that fails leaves the loaded rows as they are (not dimmed, no error banner) and stops loading: the
status line says "Couldn't load more" with a Retry button, which asks for that page again and, once it loads, lets
scrolling continue. So a query that
matches nothing, typical halfway through typing a tag, costs at most 4 requests (each up to 10 pages) on the server's 2
preview slots. There is no scan limit otherwise: it ends when every entity in the window has been scanned. The status line reads "N of M entities scanned · K matched",
then "all M entities scanned · K matched", or "no matches in N entities scanned" when the end came without a row.
"Include unmatched" (`includeUnmatched`) adds the scanned unmatched entities as rows and starts again at page 1.
Ctrl/Cmd-Enter reloads the query from page 1 even when its text is unchanged. Loaded pages stay cached for 30 minutes,
so Back to the editor shows the same rows without a request, and a cached preview is never refetched on its own
(Ctrl/Cmd-Enter is the refresh). A sunburst "Show these in Examples" filter follows its node across appended pages
(found again by its path of kind, name and element) and goes only when that path is pruned from the new tree.

**URL.** The editor's query object lives in the URL, written with `replace` (editing, switching tabs or selecting an
example never adds a history entry): `sol` (the query text, written 300 ms after the last keystroke, since browsers
throttle `history.replaceState`, and at once when the editor is left or the page hidden; left out when it is the saved
query, or a new stream's generated one), `speed`, `unmatched=true`, `tab` (`paths` | `barcode` | `table`; an old `sunburst` link opens Paths), `chart=radial` (the Paths chart; the default `tree` is left out), `example` (the selected entity id; cleared when
the query text (except by the session's own timeline), speed or toggle change, or when it isn't among the loaded rows), `layout` (`full` | `fold` | `align`;
the default `both` and unknown values are left out), `marks=bars` (the default `markers` is left out), `split`
(`off` | `rows`; the default `dividers` is left out; unknown values of either read as the default), `group` and `measure`
(the Table tab's choices, below), `sample` (the shuffled order), `pin` (repeated, a pinned entity id), `colour=events` (the default
`tags` is left out) and `pages` (pages loaded; a refresh or
shared link loads that many again, at most 20 (a larger value stays in the URL until the next load writes the count),
then puts the rows back at the scroll offset saved in sessionStorage under
`sol-preview-scroll:<path + search>`). On `/streams/{id}/edit` a `sol` in the URL wins over the saved query and the
editor shows "unsaved changes"; Save drops it from the URL. Saving a new stream opens `/streams/{id}/edit` with the same
`speed`, `unmatched`, `tab`, `example`, `layout`, `marks`, `split` and `pages`. A link that would pass 6000 characters leaves `sol` out and
the editor says "Query too long to keep in the link — a refresh reverts to the saved query". The window and message
types come from the saved stream, never from the URL. **Privacy:** the SOL text in a link reaches the browser history,
anything the link is shared through, and the access logs of every server or proxy it passes; it carries whatever
literals the query holds (ids, field values). No redaction is applied.

**Page mode.** With `paged: true` (and, after the first page, the previous response's `cursor`) a request is one cursor
page instead of a count: it scans pages after the cursor until one has a row (a matched entity, or any entity with
`includeUnmatched`, matched ones first), 10 pages are scanned, or the window ends, and returns that page's rows as
`examples` with `pagesScanned` and `nextCursor` (omitted after the last page); `maxSequences` and `exampleLimit` are
ignored. Totals, model, next events and sunburst cover every entity from the start through the last scanned page and
equal count mode over those entities: each page's scan is kept as a partial in `SequencePageCache`, keyed by the page
and the program (SHA-256 of the query text, the parameters sorted by name with each value's type, and the speed: any
edit of the text scans anew, and `= 1` and `= '1'` never share), with the page's link to the next one, weighed (ids,
next events and sunburst steps at 2 bytes per char plus fixed per-item overheads) under the pages' bound and invalidated
like them, but with no max age: a partial goes only after 10 minutes without access, so a scroll after a minute of
reading merges cached partials and loads only its new pages (its totals can lag data recorded since its scan meanwhile). The cursor (`sp1|`, signed like the timeline's) holds the
last entity id and a fingerprint of the type, window and message types, not the program: a query edit continues from
the same position, and a cursor of another type, window or types is `400 ERR_INVALID_CURSOR`.

Preview loads (page scans, the entity count, the examples' full-record reload) run on `solQueryExecutor` (30 s including
the queue wait, 2 slots, `503` on timeout), never on the shared connection. Each preview request carries a `requestId`
like the timeline reads, and the editor posts `POST /v1/timeline/requests/{id}/cancel` when a newer keystroke supersedes it,
so an abandoned preview stops (`503 ERR_REQUEST_CANCELLED`) and frees its slot. A stream replay's single-entity loads run on
their own `solReplayQueryExecutor` (2 slots), so previews never delay a running replay: each load has 5 minutes per
attempt and up to 4 attempts. Entity loads, the preview's example reload included, retry transient object-store errors;
page scans and counts don't. Two caveats: an entry younger than the max age is reused even if recording added entities
since, so `entityTotal` and the pages may come from slightly different moments; and a repeated request still runs one
small full-record load for its examples.

Every behaviour change is a SOL edit the user sees in the text; only the View items (fold a gap in every row, open an entity
or message, replay one entity) change nothing. An element action that rewrites at a `sourceStart/sourceEnd` is disabled
while the shown result is for an earlier query text. "Replay to topic" runs the saved stream
(`POST /v1/streams/{id}/replay-estimate`, then `replay-to-topic`), so it is disabled while the text differs from the saved SOL.
The entity-type page's SOL view and the Streams page link here ("New replay stream", "Open in editor").

### Parameters

A query can start with `param` lines and use them as `$name` (`docs/sol-specification.md`, "Parameters"). The **Parameters**
panel under the query lists them in order, each with its default, so other values can be tried without editing the query:

- **A value** goes to the preview and every tab 300 ms after the last keystroke. It isn't in the query text, the URL or the
  saved stream, so a reload goes back to the defaults. One that can't be read (`2 mi` for a duration) shows why and isn't
  sent; the last valid result stays, dimmed.
- **Set as default** writes the changed values into the `param` lines, as one undo step. **Reset** drops them.
- **Editing the query** keeps a value while a parameter of that name and type is declared. When one was renamed, removed or
  retyped, its value is dropped and the preview runs with the rest.
- **Suggestions.** When the query compares a parameter with a field of an event (`A[0].plan = $plan`, `$min <= A[0].amount`,
  `A[0].plan in ('free', $plan)`, `$plan in A.plan`), its input offers the field's common values that fit the parameter's type,
  or shows the range of a number or date (`0.5 to 940 in recent messages`). They come from the field hints (below); any other
  value can be typed. There are no suggestions for:
  - a duration;
  - a parameter compared with several fields;
  - one used in a calculation (`A[0].n > $min + 1`, `max(A.n) > $min`), in `between`, or in its own brackets
    (`A[0].plan = ($plan)`);
  - a comparison with a list (`A.plan = $plan`, which never matches);
  - a field of the sequence (`SEQ.plan`).

**Use a parameter**, in the timing form for "Cap at" and "Fixed wait", makes the wait a parameter: it adds
`param cap = 2s` below the other `param` lines (or as the first line) and writes `$cap` instead of the duration, as one undo
step. A name that is taken or invalid blocks Apply.

**The replay dialog** lists the stream's parameters too, starting from the values in the panel, with the same suggestions.
They go with the estimate, which follows each change, and with the replay. A value that can't be read disables Start.

In the API: `sol-examples` answers with `params`, the declarations in order (`[{name, type, default}]`, `[]` without any; `type`
is `duration`, `integer`, `number`, `string` or `boolean`, a duration's default is SOL text such as `"5min"`). A
`400 ERR_SOL_PARAM` carries the same list. `GET /v1/streams` and `GET /v1/streams/{id}` have it as `solParams`, left out when
the stream has no SOL or it doesn't parse. Values are sent as `params: {"cap": "2min"}`.

### Fields and values while typing

The editor suggests what SOL accepts, from the newest messages of each event ("Field hints", below):

- After `A[0].`: the fields of the events `A` can match, most present first, with their kind and how often they are present
  (`number · 92%`), nested ones included (`address.city`, `items[0].sku`), along with the built-in ones (`ts`, `dt`, `topic`…).
- After `A.` in a condition: the same, and picking one writes the index too (`A[0].plan`), because `A.plan` is a list with one
  value per event. A tag that can match several events offers `[0]` and `[-1]`. Inside a function that takes a list
  (`max(A.amount)`) no index is written.
- After `A[0].plan =`, `!=` or `in (`: the field's common values, quoted.
- Notes, never errors: `'plann' not seen in the 200 recent checkout messages`, and on `A.plan = 'pro'` that a list never equals
  one value, with a button that writes `A[0].plan`.

The hints load when the editor opens and are kept for 10 minutes per entity type and window; so is a failure, so reopening
the editor doesn't repeat a request that was too slow. They are optional: until they arrive, or when they fail, names come
from the type's message types and fields. A new stream over a type without message types opens with the placeholders
`event_a` and `event_b`, which the hints' first two event names replace (no undo step, not an edit), unless the text was
edited, run or saved by then. The placeholders match nothing, so they are previewed only once no names can come, or at once
with Ctrl/Cmd-Enter or "Include unmatched". The hints come from at most 200 messages per event, so a rare field or value may be missing, and a note doesn't prove that a field
doesn't exist. In a lake with many files they come from the recently recorded ones only: the line "Suggestions come from
messages recorded since …" under the query says so, and no event is flagged as unknown then.

### Recipes

The element menus have a third group, **Recipes**, after View and SOL: the built-ins in the server's order, then the saved
ones by name, marked *saved*. The Paths menu and the sequence model panel have none. A recipe appends lines to the query
(`docs/sol-specification.md`, "Recipe templates"); a step it refers to is named in the same edit when it has no name.

| Recipe | Offered on | Appends |
|---|---|---|
| Keep only entities where… | a step's bar or its events (not a gap) | `filter Tag[0].<field> <op> <value>` |
| Start at `<step>` | the same | `replace before(Tag) with null` |
| Stop after `<step>` | the same | `replace after(Tag) with null` |
| Keep only slow or fast matches… | the same | `filter duration(From, Tag) <op> <duration>` |
| Remove repeats of `<event>` | any event | `collapse <event>` |

- **Start at / Stop after** use the matched occurrence (the first) and keep a repeated step's whole run. An entity that
  doesn't match the pattern is left whole; one that matched while the (optional) step took no event is cut at the position
  the step would have had. They don't change the waits between the events that remain.
- **Keep only… and slow or fast** also drop an entity that doesn't have the step they read, one whose optional step took no
  event included. The effect line shows it. The duration runs from the first event of `from` to the first event of the
  clicked step.
- An event in a gap, the prefix or the suffix has no step of its own, so only recipes that name no step are offered there.

A recipe that can't apply is listed but disabled, with the reason: the preview is for an earlier query, the element has no
position in the query, no step comes before this one, a group needs a name first, two steps share a name, or a later
`match split`, `match` or `combine` took the step away. While the recipes load, or when loading fails, the group says so and
the rest of the menu works.

**Without blanks** (Start at, Stop after, Remove repeats) the item shows its SOL and adds it at once, as one undo step.

**With blanks** a form opens under the step in the model, where the timing form does (one of the two at a time; above the steps when the click has none), showing the line it will write:

- The clicked step (`target`) and the clicked event are filled in. Another step is a choice of the steps before the clicked
  one, the first selected. The operator starts as `=`, or `>` before a duration.
- A field suggests the fields of the step's events, nested and `ix_` ones included, and a value the field's common values
  ("Field hints"). A value is written as a number or boolean when the hints say the field is one, else quoted. When
  they don't know the field or say `mixed` and the value reads as a number, the form asks **Number** or **Text**, starting
  at Number; one with a leading 0 is a text.
- **Effect.** 300 ms after the last change the candidate query is counted over the first 100 entities (`sol-groups`,
  `remaining`), with the preview's window, message types, parameter values and speed; a newer change cancels the request.
  It reads "53 of the first 100 entities stay" ("N of M entities stay" when M is all of them): the entities with an event
  left after the whole query. A slow or failed count never blocks Add.
- The query changes only on **Add** or Enter, as one undo step. Escape and Cancel leave it. Add is off while a blank is
  empty or wrong.
- When the query is edited the form follows its step, and closes when the step is gone.

**Save as recipe…** appears under the query after a menu, Timing or recipe edit that appended whole lines, until the text
changes again. The dialog asks for a name and shows the template; the id is made from the name. Every step in the lines
becomes a blank (the clicked one is `target`). The clicked event is a blank unless unticked; fields, values, durations,
numbers and texts become blanks when ticked. The recipe is offered on the kind of place the edit was made on (a step, a
gap, the prefix, the suffix or an entity row). With a blank for the event it is offered on events instead; one made on an
event that names no step is offered on such events too. It isn't offered for an edit that changes the pattern (naming a
step aside), that declares or uses a parameter, or that refers to a step other than the clicked one and those before it.

**Manage recipes…**, at the end of the group once something is saved, lists the saved recipes with Rename and Delete
(Delete asks first). Built-ins aren't listed. Saved recipes are shared by everyone who uses the installation, and both
dialogs say so. The editor sends no `X-API-Key`, so where one is configured, saving, renaming and deleting are refused
unless something in front of the service adds it; the error shows in the dialog.

### Working on the preview

**More in the element menus.**

- **Next event.** An event's menu lists what follows the match most often, "Then `paid` · 60%"; picking one adds it to the end
  of the pattern.
- **Counts.** The timing item of a gap shows its median and p90, and "Show in Paths" the number of sequences on the same path.
- **Timing form.** It opens right under the step's row in the model, so only the rows below move; the button that opened it is
  marked and closes it again. Opening it from an event's menu brings the Model tab up. The rule is a row of segments with its
  value beside it. A slider sets the duration, up to the recorded waits. Under it the form says what the change does:
  "First 100 entities replay in 4h instead of 2d". The query changes only on Apply.

**Several events.** Shift-click (or Shift with the arrow keys) selects the events of one row between two chips. "Use these
events…" then offers to keep or drop the sessions with that run, to add the events to the pattern when they lie in one gap,
the prefix or the suffix, and the saved recipes that apply to a run. Escape or Clear ends the selection.

**Pinned entities.** "Pin on top", in the menu of an entity's name, keeps that entity as the first row, marked `▲`, while the
query changes, at most 10. It stays when it doesn't match or isn't in the scanned pages: the editor asks for it by id
(`entityIds`). Until both answers are there the earlier rows stay, so rows of two queries never mix. Totals, model and Paths
leave pinned entities out unless the scan reached them.

**Shuffle** scans the entities in another order (`sample`), so that the first 100 aren't always the lowest ids; the Table
tab and the counts in forms follow it. The order is repeatable and kept in the URL. **In order** goes back.

**Colour** switches the chips of Examples and Barcode between the step's colour and one colour per event name.

**Under the query**, beside Model:

- **Events** and **Fields** list what the field hints found ("Field hints"); a click writes the name at the cursor.
- **History** keeps the last 50 queries of the entity type that gave a result for 3 seconds, were run with Ctrl/Cmd-Enter or
  were saved. A click restores one, as a change that can be undone. It is stored in this browser only (`localStorage`), with
  whatever ids and values the queries hold, until "Clear history".

**Timeline edits.** In the session panel, drag over the recorded track or tick steps in the table. The edits apply to whole
steps, in every sequence and not only the one shown, and each is written into the query:

| Edit | Writes |
|---|---|
| Cut the time | `set A.pace = 0s` |
| Trim gaps to 2s | `set A.pace = least(A.dt, 2s)` |
| Remove events | `replace A with null` |
| Repeat… | `replace A with A >> A` |
| Copy, then Paste before / after | `replace B with A >> B` / `replace B with B >> A` |
| Copy, then Move before / after | the same, and the copied step is removed from its place |

- Repeat and Paste send messages more than once, so they ask first ("Send again"), and the replay dialog says it again.
- Pasting works only next to a step that has an event in every match; next to an optional step or a gap it is refused, as the
  copy would be lost wherever that step is empty.
- **Edits** lists the lines that change timing or events, each with Remove. "Undo the last change" is the editor's undo.
- The panel stays on the session that was edited.

### Sequence model

The panel under the query shows the pattern as a chain: All (scanned sequences), the model's rows, Matched. Each `model`
row carries `reached`, the scanned sequences that satisfied the pattern at least up to that step (the scanned total for
the prefix, the matched total for the suffix), and `optional`, true when the step allows zero events and so can't lose a
sequence; `count` stays the matched sequences with events there. The rows are there when nothing matched too (`count` 0,
no timings), so the panel shows where a query loses its sequences.

- A step that isn't optional shows its reach: a percentage of the scanned sequences, a bar and the count. The one with the
  largest loss since the previous shown reach adds it in points, `(−45 pts)`.
- An optional step, the prefix and the suffix show only "in N% of matches" (left out when nothing matched).
- When Matched is below the last step's reach, its tooltip says why: those sequences had every step but don't count as
  matched: the `if` condition, the end of the pattern, an empty match or another operation ruled them out. A later operation
  lowers Matched only after `match split`; a plain `match` followed by a `filter` still counts as matched.
- After `match split`, the suffix's share and timing cover everything after the first match, while its highlight lights only
  the events after the last one.
- Each step is two lines: name, percentage, bar, count and loss on the first (the bars start at the same x), the timings and
  the actions on the second. A highlight leaves unmatched sequences as they are; matched ones without the step fade.
- A step without a name reads "Unnamed".

A step's name is a toggle: pressed, the step keeps its colour in Examples, Barcode and Paths and everything else fades.
Clicking it again, or Escape inside the panel, clears it. After `match split`, Examples and Barcode highlight every
occurrence of the step, and the events between two matches are neither prefix nor suffix. The Recorded view lights the same
events as Replayed; its bars and folds don't follow the later matches, so one that spans several steps stays faded, as do
removed records. In a split row cut at 80 events, the events after the last shown match count as Suffix. In Paths a step
lights only the first match after `match split`, and later matches count as the suffix there; a removed record inside the
match is neither. The highlight survives a tab or view switch and an appended page (one without rows too), clears on a new
result, and isn't in the URL. "Show its events in Barcode" sets the same highlight; "Show in Paths" and "Show these k in
Examples" clear it.

### Result tabs

The result area has three tabs, Examples (chips), Paths and Barcode, and a Replayed/Recorded toggle. Replayed shows the
events after the query's `replace`/`filter`/`set` steps. Recorded shows the records the loader returned (at most 80 per
example, `recordedTruncated` otherwise): a record the query removed is drawn faded with a strike line and its menu offers only
"Open message"; a record that maps to several reshaped events is shown once, on its first copy. "Removed" comes from the
example's `recordedKept` (one flag per shown record, true when any reshaped event of the full, uncapped list replays it), so a
record whose only copy lands past the 80 shown events is drawn as kept; its menu is the removed one's, as it has no shown copy. Examples and Barcode draw order,
not time (x = slot); the Barcode is the same rows as unlabelled colour strips for scanning many sessions, the hidden list keeps
the labels.

**Row layout.** A `Full | Fold | Align | Fold + align` control (`role="group"` "Row layout", before the
Replayed/Recorded toggle, shown on Examples and Barcode) picks how rows are laid out; default `Fold + align`, kept in
the URL as `layout`. It is presentation only: tags are never folded and the query is unchanged. **Fold** folds a row's
leading run (events before its first tag) and trailing run (after its last tag) into one chip `⋯ <n> events · <span>`
when it would hide more than 3 events; in `Fold + align` the last 2 events before the first tag stay visible. A
recorded prefix with removed records folds as one chip too. **Align** shifts rows so their first tag chips share one
column; rows without a shown tag (unmatched, or a tag past the 80-event cap) stay at the start. On a new result, mode or
tab the rows scroll so that column sits 3 chips right of the entity column; within the same result (a next page, an
unfolded edge, the other view) a moved column shifts the scroll by as much, so the chips in view stay put, and a
restored vertical offset is kept. An edge fold's menu offers "Unfold prefix" (or suffix), which opens that edge in
every row; while the mode folds, a prefix/suffix bar or chip of an opened edge offers "Fold prefix" (suffix) again.
Opened edges are per session, not in the URL, and fold again on a new query object (text, speed, unmatched).

**Marks, header row and field columns.** A `Bars | Markers` control (`role="group"` "Marks", Examples and Barcode,
default Markers, URL `marks=bars`) picks how segments are drawn. **Markers:** a tag gets a 2 px line in its colour
across its chips (one unbroken line for a multi-event tag) with its label in a tab of the same colour standing on the line's start;
prefix, suffix and unnamed gaps get a faint 1 px hairline and no label. Only the first tag of a run gets a label tab:
a tagged segment that follows one with the same tag joins its line with no tab; a different tag starts its own tab,
and other segments stay 2 px apart. Barcode draws no labels. **Bars** is the full-height labelled bar drawing. Either
way the hit areas are the bars' rectangles, so every prefix, suffix and gap menu stays reachable. A header row
(`Entity`, one header per field column, `Sequence`) stays above the rows. Field columns are the shown examples'
sequence fields (the final sequence's dims, plus `split_count` when split; in Rows mode each row's own piece's), never
`entity_id`; at most 4 are shown, then a `+N` header whose tooltip lists the rest; values are short text.

**Split.** After `match split` an example carries its pieces (one `split_index` group each). When some shown example
has more than one piece, an `Off | Dividers | Rows` control (`role="group"` "Split", default Dividers, URL
`split=off|rows`) picks how they show. **Off:** one row per entity. **Dividers:** one row per entity, a dashed divider
where each later piece starts, its `split_index` above it (Examples only) and its fields in the divider's tooltip, and
a `split_count` column. **Rows:** one row per piece, each repeating the entity id with `split_index` and `split_count`
columns; Up/Down step through piece rows, every piece row keeps the entity's row menu, an `example` link scrolls to the
entity's first piece, and the footer's status line starts with "N pieces of M entities · " (the shown entities; totals,
the model, Paths and replay still count entities). Pieces the 80-event cap cuts are counted (the engine's
`split_count`) and marked "+k more pieces" on the last shown piece. The Recorded view lays rows as Off: the control is
disabled there with the tooltip "Split pieces show in the Replayed view".

In the hidden `Sequence elements` list, Space selects a row or element (the session panel follows the row) and
Enter or the menu key opens its menu. Time is drawn to scale only in the session panel.

**Paths.** A `Tree | Radial` switch (`role="group"` "Chart", default Tree, URL `chart=radial`) draws the same tree two
ways. **Tree** (sideways, like Motif's common-paths view): column 0 is the zoom focus (`START` at the root), then one column
per step, up to 12; each bar is as tall as its share of the focus's sequences (a bar keeps the radial chart's 0.5° cut-off and is
painted at least 1 px tall), with its name inside when it is at least 14 px tall (truncated with `…`, dark or white ink
by the fill's luminance); a step axis on top and a count axis (0 … focus count) on the left;
columns are at least 72 px wide and the chart scrolls sideways beyond that, keeping the selected or
keyboard-focused bar in view; clicking column 0 zooms out. **Radial** is the
sunburst below (8 rings), with horizontal labels on arcs that hold them. In both, when colouring by tag, prefix events are
grey and suffix events (after a tag on their path, also above the zoom focus) a lighter grey (in the dark theme a darker one, nearer the page); both charts are centred in the
panel. Selection, zoom, hover, the breadcrumb, the hidden list and the node menus are shared: switching chart keeps them, and
a selected node the new chart can't draw at that zoom is revealed (or, when too thin for either chart, its nearest drawable
ancestor is selected). "Show in Paths" reveals within 12 levels in Tree, 8 in
Radial.

**Radial.** One tree of the matched sequences (the ones that replay, depth at most 12), per view. Each pattern element (tag, or
an unnamed gap, named `⋯`) is one node; prefix and suffix events are one node each; in the Recorded tree a run of recorded events
that map into one element folds into that element's node, every other record (removed ones too) is its own node. The server
prunes each child narrower than 0.5° of the full circle (`count < max(1, ceil(rootCount × 0.5 / 360))`, the client's
`MIN_ARC_RAD`) with its subtree; parents keep their counts, so the pruned share shows as a gap, and an example's
`pathNodes`/`recordedPathNodes` stop at its last kept node ("Show in Paths" on a pruned node selects that ancestor, and
zooms to wherever the node is drawn: past the 8 rings or too thin at the current zoom). Colour modes: by tag, by event (each
event name its own colour), and "chance of reaching" a tag (the share of sequences whose path has that tag at or after the node). The tree is a
canvas mirrored by the hidden `Sequence tree` (arrow keys, Enter or the menu key, `+`/`-` to zoom). When sequences matched but
the replayed tree is empty while the recorded one is not (no element spans, or every reshaped event removed), Replayed says
"Nothing to chart in the replayed sequences — switch to Recorded"; when both trees are empty it says "Matched sequences have
no pattern elements to chart" and the Replayed/Recorded toggle is hidden on this tab. Node menus: timing for the
node's element ("Timing for the prefix…"/"…suffix…" on a prefix or suffix event), "Show these k in Examples" (filters Examples and Barcode to the example rows through the node, banner
`k of n examples pass through <name> · Show all`; it cannot reach sessions outside the examples shown), "Zoom in" (a node with
children), "Zoom out" (any node while zoomed; the centre is not a node), and
"Keep only this path". That item edits the SOL: it writes `start >> <prefix events> >>` before the first pattern element and
` >> <suffix events>` after the last (a path that ends inside the prefix gets `start >> e1 >> * >> `). It is available in
Replayed only (disabled with "Switch to Replayed to keep a path" in Recorded) and refuses with: "Only for queries with one
match", "This path's order differs from the pattern", `"<name>" can't be written as a pattern event`, "Not available while the
query reshapes the prefix or suffix"; when it would change nothing it is disabled with "Already narrowed to this path".
SOL-editing items are disabled while the preview is stale. "Drop this path" is its opposite: it
puts `match <path>` and `filter not MATCHED` before the query's own match, whose steps, colours and model stay as they are.
Each further path adds another pair. Selecting a node also shows its path under the chart: how many sequences take it, their
share of all and of the step before, the average times to it, and what follows with its share.

**Session panel.** Under the tabs, for one example or all of them merged. A recorded and a replayed track are joined by warp
bands. Replayed edges are laid end to end (`replayedMs`). Recorded edges come from the recorded timestamps: every band (prefix,
tag, gap or suffix) starts at the record just before its first replayed record (at 0 when that is the first record) and ends at
its last replayed record, so `A >> * >> B` over A@0, x@1s, y@2s, B@5s gives 0–0, 0–2s and 2s–5s; an element that matched no
events is a zero-width band at the previous edge; where there is no record to read (only synthetic events, past the cap) a
start falls back to the previous edge and an end to the band's own start plus `originalMs`; edges never decrease and stay within the session's recorded span. A
copy's second pass is not counted, and bare track is time no kept event covers (a dropped prefix up to the first kept record's
predecessor, removed records). A cut segment narrows to a point on the replayed track; an unmatched example is one band.
Hovering the replayed track names the replayed band under the pointer and its replayed duration (the range input's
tooltip). The playhead is a range input over the replayed track (drag or arrow keys of 100 ms, Page keys of 1 s; the end is reachable) and maps back to a recorded position by the band it is in (inside a cut band, the
band's recorded end). Play runs 1:1 in wall time over the replayed schedule (which already includes `speed`) and is disabled
with "Nothing to play: the replay takes 0s" when the replay takes 0s. The dry-run log shows the last three events at the
playhead and the next one, each as `topic p<partition> #<offset> → <topic>`, `sent`, `not-sent` (a synthetic event, "synthetic
— not sent") or `sent` with "beyond the shown events" (past the 80-record cap). The `→ <topic>` is identity routing: the replay
dialog's topic mappings and partition strategy are not applied, so a replay with other routing names the source topic here. The
segment table lists Segment, Events (each segment's full `count`, past the cap too), Recorded (the band's width), Replayed, an
Uncovered row (the recorded time no band covers) when there is any, so the Recorded column sums to the Total, and a Total
row. Uncovered also holds the time of segments past the 80 shown events (they are not in the example), which still replays.
Merged mode lays every session on one timeline, each shifted by its start relative to the earliest (over
`speed`), synthetic events left out; it covers every shown example and ignores the sunburst's path filter. Switching
Replayed/Recorded clears the selection, the path filter and the sunburst zoom.

**Table.** The fourth tab groups the scanned sequences by a field, one row per value, with counts, the share that
matched and median times. **Group by** offers every field the query sets on the sequence (`set plan = SEQ[0].plan`) plus
Matched; **Measure** adds the sum and average of a number or duration field. All is pinned first; a click on a header
sorts the rest. After `match split` a row counts pieces instead of sequences; the events after the last match are their
own, unmatched piece.

- **URL.** `tab=table`, `group` (a field or `#matched`; left out for the default) and `measure`. The sorting and how much
  is scanned are not kept.
- **How much is scanned.** The first 500 entities, in ID order, so not a random sample; **Scan 500 more** goes up to 5,000
  (`limit reached`). An edit of the query, speed, window or types starts again at 500. One table covers at most 200,000
  sequences or pieces, and a page of 100 entities at most 50,000: the scan stops before the page that would pass either,
  and the footer says `stopped early: too many pieces` instead of offering more.
- **What is counted.** The footer says how many entities the query left out: those whose sequence (or every piece) a
  filter removed. `filter MATCHED` after the last plain `match` is the exception. The table skips it, or every group would
  read 100 % matched; the footer says how many sequences that adds (`includes 290 sequences removed by filter MATCHED`).
- **Emptied sequences.** A sequence that `replace SEQ with …` left without events, but no filter removed, still counts,
  with its fields and whether it matched. It has no times, so the medians leave it out; `—` is a median over none.
- **Refresh.** A new group or measure is answered from the scans already made while they are cached. Ctrl/Cmd-Enter
  reloads: pages scanned longer ago than `joxette.sol.preview-cache-max-age` (60 s) are scanned again.

`POST /v1/cassettes/entities/{type}/sol-groups` answers it: body
`{query, from, to, messageTypes, params, speed, maxSequences, groupBy, measure, refresh}`, optional `requestId`, errors as
`sol-examples`. It returns one row per value of `groupBy` plus an `all` row over everything: units, matched, median
recorded and replayed time, and the sum and average of the `measure` field (a number or duration). `remaining` is the number
of scanned entities with at least one event left after the whole query, every filter applied, the skipped `filter MATCHED`
(below) included; a recipe's form shows it ("Recipes").

- **Unit.** A split piece after a `match split` with no `combine` after it (`unit` = `piece`), else the whole sequence
  (`sequence`). A piece left without events is not counted; a sequence is unless a filter removed it, with null times
  when it has no events. `empty` counts the entities that ended with no unit.
- **`filter MATCHED`.** A bare `filter MATCHED` after the last operation that matches is not applied when that operation
  is a plain `match`, so the removed sequences are counted as unmatched, with the fields the query sets
  (`matchedFilterSkipped`; `restored` = the units it would have removed). Every other filter narrows the table, and after
  `match split` it is kept. One consequence: `replace MATCHED with X` after a skipped `filter MATCHED` inserts `X` into
  unmatched sequences too, as the engine does without the filter.
- **Extent.** `maxSequences` counts scanned entities: default 500, rounded up to whole pages of 100, at most 5,000 (0 or
  less scans one page). `scanned` of `entityTotal` were read and `hasMore` says some are left. The request is not a
  cursor, it names the whole extent; the pages are the preview's, so with the same query a new group or measure reads
  nothing again while the scans are cached (10 min after their last use). `refresh: true` repeats the scans older than the
  page max age. `unitLimitReached` says that the unit limit stopped the scan; `scanned` is then what the rows cover,
  possibly 0. No example rows are loaded.
- **Groups.** Without `groupBy` (or blank) it is the first field the query sets that some unit has and that isn't a
  duration (those differ for almost every sequence), else `#matched` when the query has a match, else the first such
  duration, else `groupBy` is null and only `all` is given. An unknown name gives one group with a null value. Null also
  stands for an unset field. In a `number` field, NaN, the infinities and integers beyond 2^53 − 1 are strings. At most
  200 `groups` come back, largest first; `other` covers the `otherValues` remaining ones. Nulls are not omitted from the
  JSON.

### Field hints

`GET /v1/cassettes/entities/{type}/sol-hints?from=&to=` (both optional, inclusive; optional `requestId`) says what the
newest messages of each event look like, so the editor can suggest fields and values ("Fields and
values while typing"). It is a sample, never a rule: a field that isn't listed may still exist.

```json
{ "sampledPerEvent": 200, "eventsCut": false,
  "events": [ { "name": "checkout", "sampled": 200, "fields": [
    { "name": "plan", "kind": "text", "indexed": false, "present": 1.0, "distinct": 2,
      "values": [ { "value": "pro", "count": 140 }, { "value": "free", "count": 60 } ] },
    { "name": "amount", "kind": "number", "indexed": false, "present": 0.92, "distinct": 180, "values": [],
      "example": "12.5", "min": 0.5, "max": 940 } ] } ] }
```

- **Sample.** The newest 200 messages of each event (the message type, else the topic) in the window, for the 50 events with
  the newest messages; `eventsCut` says there are more. A message recorded twice counts once, as its latest copy. A
  message over 256 KiB is not read and not in `sampled`; a broken, empty or non-object one is.
- **Limit.** At most `joxette.sol.hints-max-files` data files are read (default 1000, `0` = no limit): the most recently
  recorded ones among those whose range of Kafka times touches the window, found in the catalog's file statistics without
  opening any. When there are more, `recordedFrom` is the `recorded_at` from which on messages were looked at (absent
  otherwise): older messages are left out, in the files that are read too, and so is an event or field seen only in them. A
  range can touch the window without a message in it, so when fewer than 200 messages are found that way, every file of the
  window is read after all, without `recordedFrom`; if that takes too long, the few are the answer. After old data is recorded again, that data is the newest. The limit counts files, not
  rows. Only with the embedded catalog; on Quack or PostgreSQL every file of the window is read.
- **Names.** What follows `A[0].`: `address.city`, `items[0].sku` (only the first element of a list), at most 6 steps
  (`[0]` is one) and 100 fields per event, the most present ones. Left out with everything below them: keys that aren't
  plain names (letters, digits and `_`, at most 64 characters), top-level keys that SOL hides behind a built-in field
  (`name`, `key`, `topic`, `offset`…), and top-level keys starting with `ix_`, which the preview only reads as index fields.
- **`kind`.** `text`, `number`, `boolean`, `list`, `mixed`, or `date` when every text is an ISO date or date-time (SOL still
  compares those as text). A null counts as present and never changes the kind; a field that is only null is `text`. An
  object is no field, its fields are.
- **Values.** With at most 50 distinct values the 10 most common, by count then value, else a recent `example`. A text over
  128 characters is counted but never returned. `values` and `example` also leave out numbers SOL can't write (`NaN`, beyond
  a 64-bit integer, closer to 0 than 0.000001), and an `example` is written without an exponent. `min` and `max` are the
  range seen, so they may hold such numbers (never `NaN` or infinity); they compare numbers as numbers and dates as time
  (UTC without an offset). Numbers in `values`, `min` and `max` are JSON numbers, which may have an exponent (`1.0E-4`);
  integers beyond 2^53 − 1 are texts.
- **Index fields.** The `ix_` fields of the topics the event's sampled messages came from, with their declared kind and
  `indexed: true`. One that reads the message value has the values SOL sees. One read from a header or the key has only
  name and kind (`present` and `distinct` are 0). A `timestamp` field has a range and an `example` but no `values`, because
  SOL holds it as a time, which equals no text.
- **Cost.** It runs on two query threads of its own (`solHintsQueryExecutor`), never on the shared connection and never in a
  slot of the timeline or the preview, with one 10 s budget for all its statements, the wait for a thread included (`503`
  past it): one picks the messages on the narrow columns and reads their sizes, then the values follow in
  batches of at most 32 MB. Nothing is cached. On 740k messages in 2,700 files the first request
  took about 3.3 s and later ones 0.66 s: `docs/benchmarks/2026-12-21-sol-preview-loading.md`.

`404` for an unknown type; a type with nothing recorded has no events.

## Known limits

- Exponent doubles in JSON lanes can render differently live (`1.0E21`) than in history (`1e21`).
- Entity attribution uses today's routing config for rows recorded without the metadata index (before it was enabled,
  on an older node, or scrubbed by an erasure). An indexed row uses the entities it was recorded with only when its
  stamp routes exactly the entity types today's router routes for the topic; otherwise today's config applies too.
- A deleted topic's follow feed stays open until the client disconnects (so a topic re-created under the same name is followed without reconnecting).
- Density counts are not de-duplicated; events are. The events statement de-duplicates (newest `recorded_at` copy per
  key), applies the cursor, orders and limits on the key columns only (filters and `find` may still read the value),
  then fetches the page's rows (value, headers, lanes, colour, attribution) by joining their key, `kafka_timestamp` and
  `recorded_at` back to the source, so the hash join's min/max filter prunes that second scan to the page's span
  (`src` is `NOT MATERIALIZED`, inlined per use). Before, every column of every row in the window went through the
  blocking dedup window: a 2001-row first page over 7 days of a 650k-row, 5 GB topic took 8–9 s cold / 3–5 s warm,
  now 1.7–1.9 s / 0.3–0.5 s (two topics: 22 s / 12 s → 2.8 s / 0.5 s).
- `only:entity:<type>:(none)` against another table (a topics source, or another entity type) is a `NOT EXISTS` with no
  bucket to prune by (there is no id), bounded only by the window, for rows recorded without the metadata index: on a
  large entity type it is the most expensive chip. Indexed rows of a topics source answer it from
  `metadata.entities.<type> IS NULL`.
- An `only` filter on an indexed `boolean` field compares text only (`CAST(x AS VARCHAR) IN (?)`), so arm I can't skip
  row groups by it; `string` and `long` fields (a typed `CAST(x AS BIGINT) = ?` per canonical value) and entities can.
- The metadata index is used per query kind: density and values split general tables on the flat `ix_stamp` column
  (filtered: about ×0.2 warm, about 1 % of the bytes; unfiltered density at parity), entity filters stay entity-table
  probes, events never arm and skip index attribution under an `only` filter. After that `only` fix (only-filtered
  events run the reads-off statement) no measured query is more than 10 % slower, so `read-enabled` defaults to true (`docs/benchmarks/2026-12-11-index-read-cost.md`, "Routing check"; the
  D7 window and network profiles weren't re-measured). Rows written before `ix_stamp` aren't backfilled: they decode.
  Entity tables still split on `metadata` (`NOT COALESCE(stamp IN S …, FALSE)`), whose arm F can't be pruned.
- An entity whose id is literally `timeline` is unreachable at `/entities/<type>/timeline` in the UI (the static segment
  wins); its timeline is still at `/entities/<type>/timeline/timeline`, and `/timeline?p0.src=entity:<type>:timeline` works.
