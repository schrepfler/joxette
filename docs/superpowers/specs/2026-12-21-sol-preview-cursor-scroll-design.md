# SOL preview: cursor pages, infinite scroll, URL-driven cache — design

Date: 2026-12-21 · Branch: `sol-preview-batched-loading` (builds on the batched loader)

## Intent

The stream editor's preview should behave like a normal TanStack page: the whole query lives in the URL, results come
from the TanStack Query cache, scrolling the example rows loads more entities, and Back/Forward/refresh return to the
same rows at the same scroll position without a blank fetch. The server already pages entities by id and caches pages;
this exposes that as a cursor.

## Goals

- Scroll the Examples (and Barcode) rows to the bottom → the next 100 entities load; no "Load next 100" button.
- No scan limit for scrolling: it ends when every entity in the window has been scanned ("all N entities scanned").
- Each scroll costs one new page of work however deep, on the server and in the browser.
- The query object (SOL text, params, window, message types, speed, unmatched toggle, tab, selected example, pages
  loaded) is in the URL; Back/Forward/refresh/shared link restore it, served from cache where possible.
- Typing never adds history entries.

## Non-goals

- Shuffle / random sampling, the pattern prefilter (both still later).
- Changing the replay path, the replay dialog or `replay-estimate`.
- Compressing the URL.

## Approaches considered

1. **Cached preview, URL-driven, keep "Load next 100".** Smallest; no server change; no scrolling for more rows.
2. **Cursor pages + `useInfiniteQuery` (chosen).** Server returns one page of rows plus running totals and a cursor;
   the client appends rows and takes totals from the newest page. Infinite scroll, cache, URL.
3. **Merge per-page aggregates in the browser.** Rejected: model medians/p90 and the sunburst's pruning need the whole
   set, so the browser would get them wrong.

The user chose 2, with cursors like the timeline's and no scroll limit.

## Server

`POST /v1/cassettes/entities/{type}/sol-examples` gains `cursor` (string, optional) in the body. Response gains
`nextCursor` (null after the last page). With `paged: true` (and a `cursor` for later pages), the request is one page:

- **Cursor**: opaque, HMAC-signed through `CursorSignature` with its own prefix (`sp1|`), payload = last entity id of
  the page plus a fingerprint of (entity type, from, to, message types). A cursor from another type/window/types, a
  timeline or replay cursor, or a tampered one → `400 ERR_INVALID_CURSOR` (`InvalidCursorException`). The SOL text and
  params are not in the fingerprint: a position is valid for any program on the same entities.
- **Page**: the next 100 entities after the cursor (`StreamSequenceLoader.loadPage` via `SequencePageCache`, as now).
- **Rows** (`examples`): the page's matched entities, in entity-id order, each built from a full load like today's
  examples. With `includeUnmatched: true` the page's unmatched entities follow its matched ones. A page with no rows
  is skipped on the server (decision 4).
- **Running totals** (`totalSequences`, `matchedSequences`, `model`, `next`, `sunburst`, sums, `entityTotal`): over
  every entity from the start up to and including this page. Computed by merging per-page partials:
  - A `PagePartial` holds the page's counts, sums, per-slot duration lists, next-event counts and a sunburst builder
    fragment; it is cached (Caffeine, same weight/max-age rules as `SequencePageCache`) under
    (page key, program fingerprint = canonical bound ops + speed).
  - The response merges the partials of pages 1..n (each cached or recomputed from the page cache) and builds model,
    next and sunburst once. Counts and trees add up; medians/p90 come from the merged duration lists.
  - Cost per scroll: one new page (load + engine) plus a merge over n small partials.
- **Count mode** (no `paged`): unchanged, `maxSequences` capped at 5000, for API clients.

## Client

- `ui/src/components/sol-editor/useStreamPreview.ts` replaces `useAutoquery`: `useInfiniteQuery` keyed by
  `['sol-preview', entityType, queryObject]` where `queryObject` is the debounced (300 ms) URL query object minus tab
  and selection; `initialPageParam: null`, `getNextPageParam: p => p.nextCursor ?? undefined`; `placeholderData:
  keepPreviousData` so the old rows stay while a new query loads; `gcTime` 30 min; the request passes `signal` +
  `requestId` so superseded and unmounted fetches are cancelled on the server (existing `cancelOnServer`).
- Rows = all pages' `examples` concatenated; totals, model, sunburst = the last page's.
- `SequenceCanvas` calls `onReachEnd` when its scroller is within one viewport of the bottom; the editor calls
  `fetchNextPage()` unless already fetching or `hasNextPage` is false. Footer: "N of M entities scanned · K matched"
  and, at the end, "all M entities scanned".
- URL: the editor's query object goes in readable search params (`sol`, `speed`, `unmatched`, `tab`, `example`,
  `pages`; decision 9), written with `replace` (no history entries while editing).
  `pages` records how many pages are loaded so a refresh or shared link refetches that many (decision 6).
- On `/streams/{id}/edit` a `sol` param wins over the saved query and shows "unsaved changes"; Save drops it from the
  URL. If the encoded SOL text would push the URL past 6000 characters, `sol` is left out and the editor shows "query
  too long to keep in the link".
- Scroll position: the canvas scroller gets `data-scroll-restoration-id="sol-preview-rows"` so the router's scroll
  restoration (already on) restores it; with cached pages the rows render synchronously on Back.

## Constraints

- Server rules from the batched-loading branch stay: loads on `solQueryExecutor`, page size 100, entity-id order,
  index fields exact, RFC 7807 errors through typed exceptions.
- No personal or message data is added to URLs by the app beyond the SOL text the user typed (the timeline already
  puts filter values in its URL); documented in the editor help.
- pnpm only; TDD; `@ParameterizedTest`; Awaitility.

## Decisions from the builder check

1. **Cursor vs. program.** The cursor is an entity-id position; the entity set (entities with events in the window and
   types) doesn't depend on the program, so a cursor stays valid when the SOL text changes. Page contents still depend
   on the field plan (`PageKey` keeps `plan.key()`). A `PagePartial` is keyed by its `PageKey` plus the program
   fingerprint: the bound operations' canonical form (`List<SolOperation>.toString()` after `SolProgram.bind`), plus
   speed — whitespace- and comment-only edits keep the fingerprint.
2. **Exact totals.** Acceptance criterion: merged totals for pages 1..n equal count mode over the same first n×100
   entities, field for field (model, next, sunburst, sums, counts). `matchOperation`/pattern are carried in each partial
   and the merge takes the last page's non-empty one, as count mode takes the last matched entity's. The sunburst is fed
   from the scan only (as now); example rows only look their paths up in the merged tree up to their own page.
3. **Size and lifetime.** Scrolling is unbounded; a partial is small (counts, one duration per matched segment, a tree
   fragment) and is weighed and expired like pages (same max age, same erasure invalidation). After expiry a deep merge
   recomputes the missing partials from pages (cost grows with depth only then). A URL's `pages` is capped at 20 when
   restoring.
4. **Empty pages are skipped on the server.** One page request scans pages until it has at least one row, has scanned
   10 pages, or reaches the end; the response reports `pagesScanned` and `nextCursor`. "Row" means matched entity, or
   any entity when `includeUnmatched` is on. One scroll = one request.
5. **Query change mid-scroll.** Old rows and totals stay, dimmed, with the existing "Loading preview…" state until the
   new first page arrives. `example` is cleared when the query object (minus `tab`) changes, and when the selected entity
   isn't in the restored rows.
6. **`pages` and restoring.** `pages` is not part of the query key; it is written (replace) after each successful
   `fetchNextPage`. With a warm cache on Back, all pages come from the cache synchronously. After a refresh the client
   fetches pages one after another up to `pages` (capped at 20), each served by the server's page cache.
7. **Window.** The editor takes `from`/`to`/message types from the saved stream's source (absolute or open, not
   relative), so they don't go in the URL. A null bound is fingerprinted as null. Cursors live only in the TanStack
   cache, never in the URL; a cursor that fails verification (e.g. a key change) gets `400`, and the client restarts at
   the first page.
8. **Request contract.** First page: `paged: true`, no cursor. Later pages: `paged: true` + `cursor`. In page mode
   `maxSequences` and `exampleLimit` are ignored; every row-qualifying entity on the scanned pages is a row (≤ 100 per
   page), each from one batched full `loadEntities` per response.
9. **URL keys and Back.** `/streams/{id}/edit` has no search params today; `/streams/new` has `entityType`. New keys:
   `sol`, `speed`, `unmatched`, `tab`, `example`, `pages`. Every write is a `replace`, by design: Back leaves the editor
   and returns to it intact, it doesn't step through edits, tabs or selections. Over 6000 characters `sol` is omitted;
   the editor then keeps the draft only in memory and the notice says a refresh would revert to the saved query.
10. **Scroll restoration.** `SequenceCanvas` draws only visible rows over a full-height spacer, so restoring a scroll
    offset only needs the rows' layout present. Warm Back: rows are there at first render and the router's element
    restoration (`data-scroll-restoration-id`) applies. After a refresh: the editor restores the saved offset itself
    once the `pages` loop finishes (sessionStorage, keyed by the URL).
11. **Privacy.** SOL text in links reaches history and server access logs; the editor's help says so. No redaction.

## Left to the builder

- Exact `PagePartial` shape and how the sunburst builder fragments merge (counts add; pruning only at `build()`).
- How `pages` drives the initial refetch (a loop of `fetchNextPage` after mount is acceptable).
- Test fixtures; playwright covers scroll-to-load, Back restoring rows + scroll, and a pasted link.
