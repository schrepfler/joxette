# Stream Timeline UI (Sub-project 1, UI) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** One timeline component for Joxette's recorded streams, ported from [event-catalog/streamview](https://github.com/event-catalog/streamview) (Apache-2.0):
- a canvas lane renderer with lane headers, per-lane density strips stacked by colour share, event markers, a trace line across lanes, a crosshair and a hover tooltip;
- StreamView's interactions: drag pan, wheel/pinch zoom around the cursor, shift-drag range zoom, time-range presets, Fit, Back, ← → ↑ ↓ Esc, filter chips (dim/hide), Find, a resizable side panel, lane pin / hide / drag-reorder / colour;
- a new `/timeline` page (multi-topic), and the topic and entity timeline pages moved onto the same component; `CassetteTimeline` is deleted.

It reads the backend from the companion plan, `2026-12-06-stream-timeline-backend.md` (Tasks 5–7). `ui/src/api/streamTimeline.ts` mirrors those DTOs and SSE payloads field for field.

**Architecture:**
- **Pure core.** `streamLayout.ts` reimplements StreamView's engine/layout in TypeScript: the time↔x mapping, zoom and pan, the step ladder and chunk grid, lane ordering (pinned, manual order, count), the 50-lane cap, the density/events switch per lane, hit testing, keyboard stepping and trace building. `streamUrlState.ts` serialises the whole view into the URL beside the shared `from`/`to`. Both have Vitest suites.
- **Data.** `useStreamData` asks `/v1/timeline/density` per chunk (500 buckets of the current step, cached under `['stream','density', queryId, step, chunkStart]`; the newest chunk's request end is computed in the `queryFn`, never keyed by raw now). When the visible events number ≤ 2,000 it also loads `/v1/timeline/events` per chunk (`['stream','events', queryId, step, chunkStart]`) and those lanes draw markers. While live, one `/v1/timeline/follow` connection (`useStreamFollow`, reopened with backoff) appends events to the newest chunk and increments its density on the client; a reconnect or `available` refetches the chunks from the end of the loaded data; `streamStatusStore` flipping back to available refetches errored chunks.
- **Canvas port.** `streamDraw.ts` holds StreamView's drawing functions, adapted (each cites its `index.html` line range). `StreamCanvas.tsx` owns two canvases (base + overlay), the frame loop, pointer and wheel handling and the tooltip. `StreamLanes.tsx` is the gutter. `stream.css` ports StreamView's spacing and type scale onto Joxette's tokens. Colours come from tokens through `getComputedStyle`, re-read on theme changes, so dark mode works.
- **Composition.** `StreamToolbar` (source picker, lanes/colour pickers, chips, Find, `TimeWindowBar`, Fit, Back), `StreamSidePanel` (resizable; event meta, `JsonView` whose values add chips, trace steps), and `StreamTimeline` (props `initialSource`, `defaultLanesBy`, `summary` slot) compose the units. The window is the shared 3b store; the rest of the view lives in the URL.

**Tech Stack:** React 19, TypeScript 6 (strict, `verbatimModuleSyntax`), Vite 8, TanStack Router / Query (5) / Store (0.11), Vitest 5 + jsdom + Testing Library, `@playwright/test` 1.65.2, `@microlink/react-json-view` 1.31, pnpm.

## Global Constraints

- **Spec (binding):** `docs/superpowers/specs/2026-12-06-stream-timeline-design.md`, sections "Frontend", "Routes", "Behaviour", "Failure handling" and the Testing rows "UI units", "UI end-to-end" and "Manual". The API contract is the backend plan's Tasks 5–7 and `docs/openapi.json` after its Task 9. **The backend plan must be merged first.**
- **Licence:** `ui/src/components/stream/LICENSE` (Apache-2.0, verbatim) and `ui/src/components/stream/NOTICE` (StreamView's NOTICE verbatim, plus a Joxette modification paragraph) are kept. Every ported file starts with the header below. No Geist fonts, no StreamView logo, no broker icons; the UI uses Joxette's fonts and tokens.
  ```ts
  // Adapted from event-catalog/streamview (server/ui/index.html at 959269664357cc957e9755136abe45b34ce01737),
  // Copyright 2026 EventCatalog Ltd, Apache License 2.0 — see ./LICENSE and ./NOTICE.
  // Modified for Joxette: <one line saying what changed>.
  ```
- **Source of the port:** `/private/tmp/claude-501/-Users-schrepfler-repos-joxette/58f4064f-8ae8-4ea5-99d0-578a27eb0b5f/scratchpad/streamview-src/index.html` (sha256 `82ae2a66…999b`, 3,126 lines; identical to `server/ui/index.html` at the commit above). Line ranges below refer to this file.
- **API (from the backend plan):**
  - `GET /v1/timeline/density?(topics=a,b|entity=t:id)&lanesBy&colourBy&filter*&pinned*&from&to&step` → `DensityResponse`; bucket `t` is **epoch ms**; at most 2,000 buckets per request (400 otherwise); top 50 lanes, pinned first, plus `other`.
  - `GET /v1/timeline/events?…&from&to&limit(≤2000)&cursor&find` → `StreamEventPage`.
  - `GET /v1/timeline/follow?…` (SSE) → `event` (`StreamEvent`), `lane-status` (`{topic, state}`), `unavailable` (`{detail}`), `available` (`{}`).
  - Only `hide` chips are sent as `filter=hide:<key>:<value>`; `dim` stays on the client, so dimming never changes a cache key.
  - A NULL dimension value is the lane `"(none)"` (`NONE_LANE`).
  - A 503 with `errorCode: "ERR_UPSTREAM_UNAVAILABLE"` becomes `StreamUnavailableError` and marks `streamStatusStore` unavailable; any other non-2xx is a plain `Error` carrying the problem `detail`.
- **Steps and chunks:** step ladder (seconds) `1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 10800, 21600, 43200, 86400`, chosen so one bucket is about 4 px (StreamView's `BIN`, line 993) and rounded up. A chunk is `500 × step`, aligned to multiples of its width since the epoch; the neighbour chunk is added when the view is within 25 % of a chunk edge; chunks in the future are never requested. 500 buckets per request stays well under the server's 2,000.
- **Density vs events:** a lane draws markers when (a) the events in view across all lanes are ≤ 2,000 (≤ 1,600 to switch back while live, StreamView's hysteresis, line 1007), (b) every events chunk covering the view is loaded, error-free and not truncated, and (c) that lane has at most `width / 4` events in view (no overlapping marks, line 1008). Otherwise it draws its density strip. Lanes switch independently.
- **Lanes:** at most 50 drawn; the rest collapse into one `other (N values)` lane. Order: pinned (in pin order), then manual order (drag), then count in the window, then name. Hidden lanes are not drawn and are listed in the toolbar as restorable chips.
- **Time window:** the shared 3b store (`timeWindowStore`, `?from=&to=`). This plan widens its URL bounds to 1 s … 400 days (`URL_SPAN_BOUNDS`) so the timeline can zoom to individual events and show a year of entity history; the metrics page keeps its own 5 min … 90 d clamp because it calls `setWindow` without bounds.
- **Live:** pinned to now; scrolling or panning back unpins; the Live button re-pins (the `TimeWindowBar` button). While the pointer is over the canvas a live view holds still (StreamView's `liveHeld`, lines 888–905).
- **Design:** tokens only (`ui/src/design/tokens.css`); dark mode via `:root[data-theme="dark"]`, `:root.dark` and `prefers-color-scheme`. Tabular numerals on counts, offsets and times. Colour is always doubled with text (the lane name, the tooltip). Respect `prefers-reduced-motion` (no glide, no lane animation).
- **Repo rules:**
  - UI uses **pnpm only**, never npm; never commit `package-lock.json`.
  - TS is strict with `noUnusedLocals`, `noUnusedParameters`, `verbatimModuleSyntax`: use `import type` for types.
  - Vitest files that need a DOM start with `// @vitest-environment jsdom`; Playwright files are `ui/e2e/*.e2e.ts`.
  - Use Awaitility-style waiting only: in Vitest `await waitFor(...)` / `vi.advanceTimersByTimeAsync`, in Playwright `expect.poll` / `toHaveURL`; never a raw sleep before an assertion.
  - Playwright runs its own Vite on **port 5179** (`ui/playwright.config.ts`); never touch the user's dev server on 5173 or the live Joxette on 8080 (the e2e mocks `http://localhost:8080` with `page.route`, so nothing reaches it).
- **Commits:** stage exact paths only; never commit `claude-session.txt`, `claude_session.txt`, `package-lock.json`, `ui/test-results`, `ui/playwright-report`; do not push. Every commit message ends with exactly:
  ```
  Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
  Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4
  ```
- **Commands** run from `ui/`: `pnpm exec vitest run <files>`, `pnpm exec tsc --noEmit`, `pnpm build` (also regenerates `src/routeTree.gen.ts`), `pnpm exec playwright test e2e/stream-timeline.e2e.ts`.

---

## File Structure

```
ui/src/components/stream/LICENSE                 Apache-2.0, verbatim from StreamView
ui/src/components/stream/NOTICE                  StreamView NOTICE verbatim + Joxette modification note
ui/src/api/streamTimeline.ts (+ .test.ts)        types mirroring the backend DTOs, fetchers, follow URL, full-value fetch
ui/src/stores/streamStatus.ts                    available / unavailable for stream reads
ui/src/stores/timeWindow.ts (modify)             SpanBounds, URL_SPAN_BOUNDS
ui/src/components/TimeWindowUrlSync.tsx (modify) URL → store uses URL_SPAN_BOUNDS
ui/src/components/stream/streamLayout.ts (+ .test.ts)    pure layout, steps, chunks, lanes, nav, trace
ui/src/components/stream/streamUrlState.ts (+ .test.ts)  URL (de)serialisation
ui/src/hooks/useStreamUrlState.ts                 router glue for streamUrlState
ui/src/hooks/useStreamFollow.ts (+ .test.tsx)     one follow EventSource with backoff
ui/src/hooks/useStreamData.ts (+ .test.tsx)       chunks, density/events switch, live merge, gap + recovery refetch
ui/src/components/stream/streamDraw.ts (+ .test.ts)      canvas drawing functions (port)
ui/src/components/stream/StreamCanvas.tsx         canvases, frame loop, pointer/wheel, tooltip (port)
ui/src/components/stream/StreamLanes.tsx          lane gutter: colour, pin, hide, drag reorder, status, errors (port)
ui/src/components/stream/stream.css               StreamView spacing/type on Joxette tokens
ui/src/components/stream/StreamToolbar.tsx        source, lanes/colour pickers, chips, Find, window bar, Fit, Back
ui/src/components/stream/StreamSidePanel.tsx      resizable event panel, JSON → chips, trace steps
ui/src/components/stream/StreamTimeline.tsx (+ .test.tsx)  composition
ui/src/components/JsonView.tsx (modify)           optional onSelect + token theme
ui/src/routes/timeline.tsx                          /stream
ui/src/routes/topics/$topic_.timeline.tsx         (replace) StreamTimeline, single topic, lanesBy=partition
ui/src/routes/entities/$entityType/$entityId_.timeline.tsx  (replace) StreamTimeline, entity, lanesBy=topic
ui/src/components/Layout.tsx (modify)             "Timeline" nav link, g i
ui/src/routeTree.gen.ts                           regenerated
ui/src/components/CassetteTimeline.tsx, CassetteTimeline.themeColors.test.ts   (delete)
ui/src/design/tokens.css (modify)                 comment that named CassetteTimeline
ui/e2e/stream-timeline.e2e.ts                     Playwright, mocked backend
```

**Contract with the backend plan** (must match `docs/openapi.json`):

| Endpoint / event | TS type |
|---|---|
| `GET /v1/timeline/density` | `DensityResponse {from, to, stepSeconds, lanesBy, colourBy: string\|null, lanes: DensityLane[], other: OtherLane\|null}` |
| | `DensityLane {lane, total, pinned, buckets: DensityBucket[]}`; `OtherLane {total, values, buckets}`; `DensityBucket {t /* epoch ms */, count, byColour: Record<string, number>}` |
| `GET /v1/timeline/events` | `StreamEventPage {events: StreamEvent[], cursor: string\|null, hasMore}` |
| | `StreamEvent {topic, partition, offset, timestamp, recordedAt, key: string\|null, messageType: string\|null, lane, colour: string\|null, entity: StreamEntityRef\|null, preview: string\|null}`; `StreamEntityRef {type, id}` |
| `GET /v1/timeline/follow` | `event` → `StreamEvent`; `lane-status` → `LaneStatusEvent {topic, state: 'recording'\|'paused'\|'removed'}`; `unavailable` → `{detail}`; `available` → `{}` |

---

### Task 1: Licence files, API client, stream status store, wider URL window bounds

**Files:**
- Create: `ui/src/components/stream/LICENSE`, `ui/src/components/stream/NOTICE`, `ui/src/api/streamTimeline.ts`, `ui/src/stores/streamStatus.ts`
- Modify: `ui/src/stores/timeWindow.ts`, `ui/src/components/TimeWindowUrlSync.tsx`
- Test: `ui/src/api/streamTimeline.test.ts`, `ui/src/stores/timeWindow.test.ts` (one new test)

**Interfaces:**
- Consumes: `API_V1_BASE` and `cassettesApi.getTopicRecords/getEntityRecords` from `ui/src/api/client.ts`; `tryParseValue` from `ui/src/lib/encoding.ts`.
- Produces:
  - `export const NONE_LANE = '(none)'`
  - `export type LaneDimension = 'topic' | 'partition' | 'messageType' | \`header:${string}\` | \`json:${string}\``, `export type FilterKey = LaneDimension | 'key'`, `export type FilterMode = 'dim' | 'hide'`, `export interface FilterChip { mode: FilterMode; key: FilterKey; value: string }`
  - `export type StreamSource = { kind: 'topics'; topics: string[] } | { kind: 'entity'; type: string; id: string }`
  - `export interface StreamQueryParams { source: StreamSource; lanesBy: LaneDimension; colourBy: LaneDimension | null; hide: FilterChip[]; pinned: string[] }`
  - the DTO interfaces of the contract table, `export type LaneState = LaneStatusEvent['state']`
  - `export class StreamUnavailableError extends Error`
  - `export function encodeFilter(c: FilterChip): string`, `export function queryParams(q: StreamQueryParams, withPinned: boolean): [string, string][]`, `export function streamQueryId(q: StreamQueryParams): string`
  - `export const streamTimelineApi = { density(q, fromMs, toMs, stepSeconds, signal?), events(q, fromMs, toMs, opts: { limit?: number; cursor?: string | null; find?: string | null }, signal?), followUrl(q), eventValue(ev, source) }`
  - `streamStatusStore`, `markStreamUnavailable(detail)`, `markStreamAvailable()`, `useStreamStatus()`
  - `timeWindow.ts`: `export interface SpanBounds { minSpanMs?: number; maxSpanMs?: number }`, `ABS_MIN_SPAN_MS = 1000`, `ABS_MAX_SPAN_MS = 400 days`, `URL_SPAN_BOUNDS`, `clampSpan(ms, bounds?)`, `setWindow(from, to, bounds?)`, `goLive(spanMs?, bounds?)`.

- [ ] **Step 1: Fetch the licence files (verbatim) and add the Joxette note.**
```bash
cd /Users/schrepfler/repos/joxette/ui
mkdir -p src/components/stream
gh api 'repos/event-catalog/streamview/contents/LICENSE?ref=959269664357cc957e9755136abe45b34ce01737' --jq .content | base64 -d > src/components/stream/LICENSE
gh api 'repos/event-catalog/streamview/contents/NOTICE?ref=959269664357cc957e9755136abe45b34ce01737' --jq .content | base64 -d > src/components/stream/NOTICE
shasum -a 256 src/components/stream/LICENSE src/components/stream/NOTICE
```
Expected: `cfc7749b96f63bd31c3c42b5c471bf756814053e847c10f3eb003417bc523d30  src/components/stream/LICENSE` and `e1697adb520dff3a3f90845b1694bec30a85abe780360f4f87295e0cb2bbc6b1  src/components/stream/NOTICE`.

Then append to `src/components/stream/NOTICE` (after the hash check, so the check is on the verbatim file):
```text

-----------------------------------------------------------------------------
Joxette modifications

The files in this directory whose header names event-catalog/streamview were adapted
from streamview's server/ui/index.html (commit 959269664357cc957e9755136abe45b34ce01737):
the canvas lane renderer, its interactions and its visual design were ported to
TypeScript React modules and changed to read Joxette's recordings and design tokens.
Joxette does not use streamview's fonts, logos or broker icons.
```

- [ ] **Step 2: Write the failing API test.** `ui/src/api/streamTimeline.test.ts`:
```ts
import { afterEach, describe, expect, it, vi } from 'vitest'
import {
  encodeFilter, queryParams, streamQueryId, streamTimelineApi, StreamUnavailableError,
  type StreamQueryParams,
} from './streamTimeline'
import { streamStatusStore } from '../stores/streamStatus'

const q: StreamQueryParams = {
  source: { kind: 'topics', topics: ['orders', 'payments'] },
  lanesBy: 'topic',
  colourBy: 'header:__TypeId__',
  hide: [{ mode: 'hide', key: 'json:$.note', value: 'a,b' }],
  pinned: ['ghost'],
}

function mockFetch(status: number, body: unknown) {
  const fn = vi.fn(async () => new Response(JSON.stringify(body), {
    status, headers: { 'Content-Type': status >= 400 ? 'application/problem+json' : 'application/json' },
  }))
  vi.stubGlobal('fetch', fn)
  return fn
}

afterEach(() => {
  vi.unstubAllGlobals()
  streamStatusStore.setState(() => ({ available: true, detail: null }))
})

describe('streamTimeline api', () => {
  it('encodes filters and the query, sending only hide chips', () => {
    expect(encodeFilter({ mode: 'hide', key: 'header:k', value: 'x:y' })).toBe('hide:header:k:x:y')
    const dims: StreamQueryParams = { ...q, hide: [...q.hide, { mode: 'dim', key: 'partition', value: '1' }] }
    expect(queryParams(dims, true)).toEqual([
      ['topics', 'orders,payments'], ['lanesBy', 'topic'], ['colourBy', 'header:__TypeId__'],
      ['filter', 'hide:json:$.note:a,b'], ['pinned', 'ghost'],
    ])
    expect(queryParams({ ...q, source: { kind: 'entity', type: 'order', id: 'o:1' }, colourBy: null }, false)).toEqual([
      ['entity', 'order:o:1'], ['lanesBy', 'topic'], ['filter', 'hide:json:$.note:a,b'],
    ])
  })

  it('gives the same id to equal queries and ignores dim chips', () => {
    const withDim = { ...q, hide: [...q.hide, { mode: 'dim' as const, key: 'partition' as const, value: '1' }] }
    expect(streamQueryId(withDim)).toBe(streamQueryId(q))
    expect(streamQueryId({ ...q, lanesBy: 'partition' })).not.toBe(streamQueryId(q))
  })

  it('requests density with an ISO window and the step', async () => {
    const fetchFn = mockFetch(200, { from: '', to: '', stepSeconds: 60, lanesBy: 'topic', colourBy: null, lanes: [], other: null })
    await streamTimelineApi.density(q, Date.UTC(2026, 11, 6, 10), Date.UTC(2026, 11, 6, 11), 60)
    const url = new URL(String(fetchFn.mock.calls[0][0]))
    expect(url.pathname).toBe('/v1/timeline/density')
    expect(url.searchParams.get('from')).toBe('2026-12-06T10:00:00.000Z')
    expect(url.searchParams.get('step')).toBe('60')
    expect(url.searchParams.getAll('filter')).toEqual(['hide:json:$.note:a,b'])
    expect(url.searchParams.getAll('pinned')).toEqual(['ghost'])
  })

  it('turns a 503 ERR_UPSTREAM_UNAVAILABLE into StreamUnavailableError and marks the store', async () => {
    mockFetch(503, { status: 503, errorCode: 'ERR_UPSTREAM_UNAVAILABLE', detail: 'Database unavailable: stream query timed out after 10000 ms' })
    await expect(streamTimelineApi.events(q, 0, 1000, {})).rejects.toBeInstanceOf(StreamUnavailableError)
    expect(streamStatusStore.state).toEqual({ available: false, detail: 'Database unavailable: stream query timed out after 10000 ms' })
    mockFetch(200, { events: [], cursor: null, hasMore: false })
    await streamTimelineApi.events(q, 0, 1000, { limit: 10, cursor: 'c', find: 'key:k' })
    expect(streamStatusStore.state.available).toBe(true)
  })

  it('reports other problems with their detail', async () => {
    mockFetch(404, { status: 404, errorCode: 'ERR_NOT_FOUND', detail: "Topic 'nope' not found" })
    await expect(streamTimelineApi.density(q, 0, 1000, 1)).rejects.toThrow("HTTP 404: Topic 'nope' not found")
    expect(streamStatusStore.state.available).toBe(true)
  })

  it('builds the follow URL without a window', () => {
    const url = new URL(streamTimelineApi.followUrl(q))
    expect(url.pathname).toBe('/v1/timeline/follow')
    expect(url.searchParams.has('from')).toBe(false)
    expect(url.searchParams.getAll('pinned')).toEqual([])
  })
})
```
Append to `ui/src/stores/timeWindow.test.ts` (inside its top-level `describe`, or at the end of the file if it has none):
```ts
import { setWindow as setWindowWithBounds, timeWindowStore as windowStore, URL_SPAN_BOUNDS } from './timeWindow'

it('accepts a 2 s window with URL bounds but widens it to 5 min without', () => {
  setWindowWithBounds(10_000, 12_000, URL_SPAN_BOUNDS)
  expect(windowStore.state.spanMs).toBe(2_000)
  setWindowWithBounds(10_000, 12_000)
  expect(windowStore.state.spanMs).toBe(5 * 60_000)
})
```

- [ ] **Step 3: Run them; they fail.**
Run: `pnpm exec vitest run src/api/streamTimeline.test.ts src/stores/timeWindow.test.ts`
Expected: FAIL — `Failed to resolve import "./streamTimeline"` and `URL_SPAN_BOUNDS` is not exported.

- [ ] **Step 4: Write the status store.** `ui/src/stores/streamStatus.ts`:
```ts
import { Store } from '@tanstack/store'
import { useSyncExternalStore } from 'react'

/** Whether the last stream timeline read (GET or follow event) reached the catalog. */
export interface StreamStatus {
  available: boolean
  detail: string | null
}

export const streamStatusStore = new Store<StreamStatus>({ available: true, detail: null })

export function markStreamUnavailable(detail: string): void {
  const s = streamStatusStore.state
  if (!s.available && s.detail === detail) return
  streamStatusStore.setState(() => ({ available: false, detail }))
}

export function markStreamAvailable(): void {
  if (streamStatusStore.state.available) return
  streamStatusStore.setState(() => ({ available: true, detail: null }))
}

export function useStreamStatus(): StreamStatus {
  return useSyncExternalStore(
    cb => streamStatusStore.subscribe(cb).unsubscribe,
    () => streamStatusStore.state,
  )
}
```

- [ ] **Step 5: Write the API client.** `ui/src/api/streamTimeline.ts`:
```ts
import { API_V1_BASE, cassettesApi } from './client'
import { markStreamAvailable, markStreamUnavailable } from '../stores/streamStatus'

/** The lane of a NULL dimension value; the backend uses the same literal. */
export const NONE_LANE = '(none)'

export type LaneDimension = 'topic' | 'partition' | 'messageType' | `header:${string}` | `json:${string}`
export type FilterKey = LaneDimension | 'key'
export type FilterMode = 'dim' | 'hide'
export interface FilterChip { mode: FilterMode; key: FilterKey; value: string }

export type StreamSource = { kind: 'topics'; topics: string[] } | { kind: 'entity'; type: string; id: string }

export interface StreamQueryParams {
  source: StreamSource
  lanesBy: LaneDimension
  colourBy: LaneDimension | null
  /** Chips; only mode 'hide' is sent to the server. */
  hide: FilterChip[]
  pinned: string[]
}

// ---- DTOs (backend plan, Task 5) -------------------------------------------------
export interface DensityBucket { t: number; count: number; byColour: Record<string, number> }
export interface DensityLane { lane: string; total: number; pinned: boolean; buckets: DensityBucket[] }
export interface OtherLane { total: number; values: number; buckets: DensityBucket[] }
export interface DensityResponse {
  from: string
  to: string
  stepSeconds: number
  lanesBy: string
  colourBy: string | null
  lanes: DensityLane[]
  other: OtherLane | null
}
export interface StreamEntityRef { type: string; id: string }
export interface StreamEvent {
  topic: string
  partition: number
  offset: number
  timestamp: string
  recordedAt: string
  key: string | null
  messageType: string | null
  lane: string
  colour: string | null
  entity: StreamEntityRef | null
  preview: string | null
}
export interface StreamEventPage { events: StreamEvent[]; cursor: string | null; hasMore: boolean }
export interface LaneStatusEvent { topic: string; state: 'recording' | 'paused' | 'removed' }
export type LaneState = LaneStatusEvent['state']

/** The catalog read failed or timed out (503 ERR_UPSTREAM_UNAVAILABLE). */
export class StreamUnavailableError extends Error {
  constructor(message: string) {
    super(message)
    this.name = 'StreamUnavailableError'
  }
}

export function encodeFilter(c: FilterChip): string {
  return `${c.mode}:${c.key}:${c.value}`
}

/** Query parameters common to the three endpoints; `pinned` only for density. */
export function queryParams(q: StreamQueryParams, withPinned: boolean): [string, string][] {
  const out: [string, string][] = q.source.kind === 'topics'
    ? [['topics', q.source.topics.join(',')]]
    : [['entity', `${q.source.type}:${q.source.id}`]]
  out.push(['lanesBy', q.lanesBy])
  if (q.colourBy) out.push(['colourBy', q.colourBy])
  for (const c of q.hide) if (c.mode === 'hide') out.push(['filter', encodeFilter(c)])
  if (withPinned) for (const p of q.pinned) out.push(['pinned', p])
  return out
}

/** Stable identity of what the server is asked; dim chips are not part of it. */
export function streamQueryId(q: StreamQueryParams): string {
  return JSON.stringify(queryParams(q, true))
}

interface Problem { detail?: string; errorCode?: string }

function url(path: string, params: [string, string][]): string {
  const u = new URL(`${API_V1_BASE}${path}`)
  for (const [k, v] of params) u.searchParams.append(k, v)
  return u.toString()
}

async function getJson<T>(href: string, signal?: AbortSignal): Promise<T> {
  const res = await fetch(href, { headers: { Accept: 'application/json' }, signal })
  if (res.ok) {
    markStreamAvailable()
    return res.json() as Promise<T>
  }
  let problem: Problem = {}
  try {
    problem = (await res.json()) as Problem
  } catch {
    // body is not JSON
  }
  if (res.status === 503 && problem.errorCode === 'ERR_UPSTREAM_UNAVAILABLE') {
    const detail = problem.detail ?? 'Recordings unavailable'
    markStreamUnavailable(detail)
    throw new StreamUnavailableError(detail)
  }
  throw new Error(`HTTP ${res.status}: ${problem.detail ?? res.statusText}`)
}

const iso = (ms: number) => new Date(ms).toISOString()

export const streamTimelineApi = {
  density(q: StreamQueryParams, fromMs: number, toMs: number, stepSeconds: number, signal?: AbortSignal): Promise<DensityResponse> {
    return getJson(url('/timeline/density', [...queryParams(q, true), ['from', iso(fromMs)], ['to', iso(toMs)], ['step', String(stepSeconds)]]), signal)
  },

  events(q: StreamQueryParams, fromMs: number, toMs: number,
    opts: { limit?: number; cursor?: string | null; find?: string | null }, signal?: AbortSignal): Promise<StreamEventPage> {
    const p: [string, string][] = [...queryParams(q, false), ['from', iso(fromMs)], ['to', iso(toMs)]]
    if (opts.limit !== undefined) p.push(['limit', String(opts.limit)])
    if (opts.cursor) p.push(['cursor', opts.cursor])
    if (opts.find) p.push(['find', opts.find])
    return getJson(url('/timeline/events', p), signal)
  },

  followUrl(q: StreamQueryParams): string {
    return url('/timeline/follow', queryParams(q, false))
  },

  /** The full value (base64url or text) through the existing cassette replay endpoints. */
  async eventValue(ev: StreamEvent, source: StreamSource): Promise<string | null> {
    if (source.kind === 'entity') {
      const t = Date.parse(ev.timestamp)
      const page = await cassettesApi.getEntityRecords(source.type, source.id, { from: iso(t), to: iso(t + 1), limit: 50, order: 'asc' })
      const hit = page.data.find(r => r.topic === ev.topic && r.partition === ev.partition && r.offset === ev.offset)
      return hit?.value ?? null
    }
    const page = await cassettesApi.getTopicRecords(ev.topic, { partition: ev.partition, offset_from: ev.offset, offset_to: ev.offset, limit: 1 })
    return page.data[0]?.value ?? null
  },
}
```

- [ ] **Step 6: Widen the window bounds for URL loads.** In `ui/src/stores/timeWindow.ts` replace
```ts
export function clampSpan(ms: number): number {
  return Math.min(MAX_SPAN_MS, Math.max(MIN_SPAN_MS, ms))
}

/** Shows [from, to] and unpins the live edge. */
export function setWindow(from: number, to: number): void {
  const span = clampSpan(to - from)
  timeWindowStore.setState(() => ({ live: false, from: to - span, to, spanMs: span }))
}

/** Pins the right edge to now; keeps (or sets) the span. */
export function goLive(spanMs?: number): void {
  timeWindowStore.setState(s => ({ live: true, from: null, to: null, spanMs: clampSpan(spanMs ?? s.spanMs) }))
}
```
with
```ts
/** Per-call span limits; defaults are the metrics limits (5 min … 90 d). */
export interface SpanBounds { minSpanMs?: number; maxSpanMs?: number }

/** The stream timeline zooms to single events and shows a year of entity history. */
export const ABS_MIN_SPAN_MS = 1000
export const ABS_MAX_SPAN_MS = 400 * 24 * 60 * 60 * 1000
/** Bounds for windows that come from a URL or from the stream timeline. */
export const URL_SPAN_BOUNDS: Required<SpanBounds> = { minSpanMs: ABS_MIN_SPAN_MS, maxSpanMs: ABS_MAX_SPAN_MS }

export function clampSpan(ms: number, bounds: SpanBounds = {}): number {
  return Math.min(bounds.maxSpanMs ?? MAX_SPAN_MS, Math.max(bounds.minSpanMs ?? MIN_SPAN_MS, ms))
}

/** Shows [from, to] and unpins the live edge. */
export function setWindow(from: number, to: number, bounds: SpanBounds = {}): void {
  const span = clampSpan(to - from, bounds)
  timeWindowStore.setState(() => ({ live: false, from: to - span, to, spanMs: span }))
}

/** Pins the right edge to now; keeps (or sets) the span. */
export function goLive(spanMs?: number, bounds: SpanBounds = {}): void {
  timeWindowStore.setState(s => ({ live: true, from: null, to: null, spanMs: clampSpan(spanMs ?? s.spanMs, bounds) }))
}
```
In `ui/src/components/TimeWindowUrlSync.tsx`:
- change the import to `import { applyWindowToSearch, parseWindowSearch, setWindow, timeWindowStore, URL_SPAN_BOUNDS, type TimeWindowState } from '../stores/timeWindow'`;
- replace both occurrences of `setWindow(parsed.from, parsed.to)` with `setWindow(parsed.from, parsed.to, URL_SPAN_BOUNDS)`.

- [ ] **Step 7: Run the tests and the type check.**
Run: `pnpm exec vitest run src/api/streamTimeline.test.ts src/stores/timeWindow.test.ts src/components/TimeWindowUrlSync.test.tsx && pnpm exec tsc --noEmit`
Expected: PASS; tsc exits 0.

- [ ] **Step 8: Commit.**
```bash
git add ui/src/components/stream/LICENSE ui/src/components/stream/NOTICE ui/src/api/streamTimeline.ts \
        ui/src/api/streamTimeline.test.ts ui/src/stores/streamStatus.ts ui/src/stores/timeWindow.ts \
        ui/src/stores/timeWindow.test.ts ui/src/components/TimeWindowUrlSync.tsx
git commit -m "Stream timeline UI: StreamView licence, API client, status store, URL window bounds

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---
### Task 2: `streamLayout.ts`: pure layout, steps, chunks, lanes, keyboard stepping and trace

**Files:**
- Create: `ui/src/components/stream/streamLayout.ts`
- Test: `ui/src/components/stream/streamLayout.test.ts`

**Interfaces:**
- Consumes: `StreamEvent` (type only) from Task 1.
- Produces (all pure):
  - constants `AXIS_H = 28`, `BIN_PX = 4`, `EVENT_MODE_MAX = 2000`, `LIVE_HYSTERESIS = 0.8`, `MAX_LANES = 50`, `CHUNK_BUCKETS = 500`, `EDGE_MARGIN = 0.25`, `STEP_LADDER_S`, `LANE_H_MIN = 44`, `LANE_H_MAX = 76`, `LANE_H_COMPACT = 26`
  - `interface View { t0: number; t1: number }`, `interface SpanLimits { minMs: number; maxMs: number }`
  - `msPerPx(v, w)`, `timeAt(x, v, w)`, `xAt(t, v, w)`, `zoomView(v, factor, anchorX, width, limits): View`, `panView(v, dxPx, width): View`, `wheelFactor(deltaY): number`, `laneHeight(heightPx, laneCount, compact): number`
  - `chooseStreamStep(spanMs, widthPx): number`, `chunkWidthMs(step)`, `chunkStartFor(tMs, step)`, `chunkEndFor(chunkStart, step, nowMs)`, `streamChunks(fromMs, toMs, step, nowMs): number[]`
  - `interface LaneTotal { lane: string; total: number }`, `interface LaneOrderState { pinned: string[]; hidden: string[]; order: string[] }`, `orderLanes(lanes, state): string[]`, `capLanes(ordered, max?): { visible: string[]; overflow: string[] }`, `moveLane(order, lane, before): string[]`
  - `wantsEvents(visibleTotal, wasEvents, live): boolean`, `laneMode(laneCountInView, widthPx, globalEvents, eventsReady): 'events' | 'density'`, `niceCeil(n): number`
  - `eventKey(e)`, `eventTime(e)`, `compareEvents(a, b)`, `mergeEvents(lists): StreamEvent[]`, `nearestEvent(sortedLaneEvents, t, toleranceMs)`, `nextEvent(sorted, selectedKey, dir)`, `adjacentLaneEvent(sorted, selected, laneOrder, dir)`
  - `interface TraceStep { event: StreamEvent; t: number; sinceFirstMs: number; sincePrevMs: number }`, `buildTrace(events): TraceStep[]`

- [ ] **Step 1: Write the failing tests.** `ui/src/components/stream/streamLayout.test.ts`:
```ts
import { describe, expect, it } from 'vitest'
import type { StreamEvent } from '../../api/streamTimeline'
import {
  adjacentLaneEvent, buildTrace, capLanes, chooseStreamStep, chunkEndFor, chunkStartFor, chunkWidthMs, eventKey,
  laneHeight, laneMode, mergeEvents, moveLane, nearestEvent, nextEvent, niceCeil, orderLanes, panView, streamChunks,
  timeAt, wantsEvents, xAt, zoomView, EVENT_MODE_MAX, STEP_LADDER_S,
} from './streamLayout'

const T0 = Date.UTC(2026, 11, 6, 10)
const ev = (lane: string, ms: number, offset: number, topic = 'orders', entity: string | null = null): StreamEvent => ({
  topic, partition: 0, offset, timestamp: new Date(T0 + ms).toISOString(), recordedAt: new Date(T0 + ms + 5).toISOString(),
  key: `k${offset}`, messageType: null, lane, colour: null, entity: entity ? { type: 'order', id: entity } : null, preview: '{}',
})

describe('time ↔ x and navigation', () => {
  const v = { t0: T0, t1: T0 + 1000 }
  it('maps time to x and back', () => {
    expect(xAt(T0 + 250, v, 1000)).toBe(250)
    expect(timeAt(500, v, 1000)).toBe(T0 + 500)
  })
  it('zooms around the anchor and respects the limits', () => {
    const z = zoomView(v, 0.5, 250, 1000, { minMs: 100, maxMs: 10_000 })
    expect(z.t1 - z.t0).toBe(500)
    expect(timeAt(250, z, 1000)).toBeCloseTo(T0 + 250)
    expect(zoomView(v, 0.001, 0, 1000, { minMs: 100, maxMs: 10_000 }).t1 - T0).toBe(100)
    expect(zoomView(v, 1000, 0, 1000, { minMs: 100, maxMs: 10_000 }).t1 - T0).toBe(10_000)
  })
  it('pans by pixels', () => {
    expect(panView(v, 100, 1000)).toEqual({ t0: T0 + 100, t1: T0 + 1100 })
  })
  it.each([[100, 1000, 44], [400, 3, 76], [2000, 3, 76], [100, 40, 44], [300, 40, 26]])(
    'lane height for %ipx and %i lanes', (h, n, expected) => {
      expect(laneHeight(h, n, h === 300)).toBe(expected)
    })
})

describe('steps and chunks', () => {
  it.each([
    [60_000, 1000, 1],         // 1 min over 250 bins → 0.24 s → 1 s
    [3_600_000, 1000, 15],     // 1 h → 14.4 s → 15 s
    [86_400_000, 1200, 300],   // 1 d over 300 bins → 288 s → 300 s
    [400 * 86_400_000, 1000, 86_400],
  ])('chooses step for span %i over %ipx', (span, width, step) => {
    expect(chooseStreamStep(span, width)).toBe(step)
    expect(STEP_LADDER_S).toContain(step)
  })
  it('aligns chunks to the epoch and never asks the future', () => {
    const step = 60
    const w = chunkWidthMs(step)
    expect(w).toBe(30_000_000)
    expect(chunkStartFor(w * 3 + 5, step)).toBe(w * 3)
    const now = w * 10 + 1_000_000
    expect(chunkEndFor(w * 10, step, now)).toBe(w * 10 + 1_020_000)   // the bucket after now
    expect(chunkEndFor(w * 9, step, now)).toBe(w * 10)
    const chunks = streamChunks(w * 9 + w / 2, now, step, now)
    expect(chunks).toEqual([w * 9, w * 10])
    expect(streamChunks(now + w, now + 2 * w, step, now)).toEqual([])
  })
  it('adds the neighbour chunk near an edge', () => {
    const step = 60
    const w = chunkWidthMs(step)
    expect(streamChunks(w * 5 + w * 0.1, w * 5 + w * 0.5, step, w * 100)).toEqual([w * 4, w * 5])
    expect(streamChunks(w * 5 + w * 0.5, w * 5 + w * 0.9, step, w * 100)).toEqual([w * 5, w * 6])
  })
})

describe('lanes', () => {
  const totals = [{ lane: 'b', total: 5 }, { lane: 'a', total: 9 }, { lane: 'c', total: 5 }, { lane: 'd', total: 1 }]
  it('orders pinned, then manual order, then count, then name, and drops hidden', () => {
    expect(orderLanes(totals, { pinned: [], hidden: [], order: [] })).toEqual(['a', 'b', 'c', 'd'])
    expect(orderLanes(totals, { pinned: ['d', 'ghost'], hidden: ['a'], order: ['c'] })).toEqual(['d', 'ghost', 'c', 'b'])
  })
  it('caps at 50 and collapses the rest', () => {
    const many = Array.from({ length: 53 }, (_, i) => `l${i}`)
    const { visible, overflow } = capLanes(many)
    expect(visible).toHaveLength(50)
    expect(overflow).toEqual(['l50', 'l51', 'l52'])
  })
  it('moves a lane before another or to the end', () => {
    expect(moveLane(['a', 'b', 'c'], 'c', 'a')).toEqual(['c', 'a', 'b'])
    expect(moveLane(['a', 'b', 'c'], 'a', null)).toEqual(['b', 'c', 'a'])
  })
})

describe('density vs events', () => {
  it.each([
    [2000, false, false, true],
    [2001, false, false, false],
    [1700, false, true, false],   // live, coming from density: needs ≤ 1600
    [1700, true, true, true],     // live, already events: stays until 2000
  ])('%i visible, wasEvents=%s, live=%s → events=%s', (n, was, live, expected) => {
    expect(wantsEvents(n, was, live)).toBe(expected)
  })
  it('switches each lane independently', () => {
    expect(laneMode(100, 1000, true, true)).toBe('events')
    expect(laneMode(300, 1000, true, true)).toBe('density')   // > width / 4
    expect(laneMode(10, 1000, true, false)).toBe('density')   // events not loaded
    expect(laneMode(10, 1000, false, true)).toBe('density')
    expect(EVENT_MODE_MAX).toBe(2000)
  })
  it('rounds scales up to 1, 2 or 5 × 10^n', () => {
    expect([1, 3, 7, 12, 4000].map(niceCeil)).toEqual([1, 5, 10, 20, 5000])
  })
})

describe('events, keyboard and trace', () => {
  const events = mergeEvents([[ev('p0', 10, 1), ev('p1', 20, 2)], [ev('p0', 30, 3), ev('p1', 20, 2), ev('p2', 25, 4)]])
  it('merges, de-duplicates and sorts', () => {
    expect(events.map(e => e.offset)).toEqual([1, 2, 4, 3])
  })
  it('picks the nearest event in a lane within the tolerance', () => {
    const lane = events.filter(e => e.lane === 'p0')
    expect(nearestEvent(lane, T0 + 14, 5)?.offset).toBe(1)
    expect(nearestEvent(lane, T0 + 21, 5)).toBeNull()
  })
  it('steps ← → across lanes in time order', () => {
    expect(nextEvent(events, null, 1)?.offset).toBe(1)
    expect(nextEvent(events, null, -1)?.offset).toBe(3)
    expect(nextEvent(events, eventKey(events[1]), 1)?.offset).toBe(4)
    expect(nextEvent(events, eventKey(events[3]), 1)).toBeNull()
  })
  it('moves ↑ ↓ to the nearest event in the next lane that has one', () => {
    const order = ['p0', 'empty', 'p2', 'p1']
    expect(adjacentLaneEvent(events, events[0], order, 1)?.offset).toBe(4)   // skips the empty lane
    expect(adjacentLaneEvent(events, events[2], order, 1)?.offset).toBe(2)
    expect(adjacentLaneEvent(events, events[0], order, -1)).toBeNull()
  })
  it('builds a trace with the time since the first and the previous step', () => {
    const trace = buildTrace([ev('a', 50, 9, 'pay', 'o1'), ev('b', 10, 1, 'orders', 'o1'), ev('b', 10, 1, 'orders', 'o1')])
    expect(trace.map(s => [s.event.offset, s.sinceFirstMs, s.sincePrevMs])).toEqual([[1, 0, 0], [9, 40, 40]])
  })
})
```

- [ ] **Step 2: Run it; it fails.**
Run: `pnpm exec vitest run src/components/stream/streamLayout.test.ts`
Expected: FAIL — `Failed to resolve import "./streamLayout"`.

- [ ] **Step 3: Write the module.** `ui/src/components/stream/streamLayout.ts`:
```ts
// Adapted from event-catalog/streamview (server/ui/index.html at 959269664357cc957e9755136abe45b34ce01737,
// and engine/src/lib.rs for pick/visible), Copyright 2026 EventCatalog Ltd, Apache License 2.0 — see ./LICENSE and ./NOTICE.
// Modified for Joxette: pure TypeScript; server-side density chunks replace the WASM engine's binning.
import type { StreamEvent } from '../../api/streamTimeline'

export const AXIS_H = 28                 // index.html 662
export const BIN_PX = 4                  // index.html 993: one density bar every 4 px
export const EVENT_MODE_MAX = 2000       // spec; StreamView used 3000 (index.html 661)
export const LIVE_HYSTERESIS = 0.8       // index.html 1007
export const MAX_LANES = 50
export const CHUNK_BUCKETS = 500
export const EDGE_MARGIN = 0.25
export const LANE_H_MIN = 44             // index.html 867-871
export const LANE_H_MAX = 76
export const LANE_H_COMPACT = 26
export const STEP_LADDER_S = [1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 10800, 21600, 43200, 86400] as const

export interface View { t0: number; t1: number }
export interface SpanLimits { minMs: number; maxMs: number }

// ---- time ↔ x (index.html 841-843) ------------------------------------------------
export const msPerPx = (v: View, w: number): number => (v.t1 - v.t0) / Math.max(1, w)
export const timeAt = (x: number, v: View, w: number): number => v.t0 + x * msPerPx(v, w)
export const xAt = (t: number, v: View, w: number): number => (t - v.t0) / msPerPx(v, w)

/** index.html 874-886: zoom by `factor` keeping the time under `anchorX` in place. */
export function zoomView(v: View, factor: number, anchorX: number, width: number, limits: SpanLimits): View {
  const anchor = timeAt(anchorX, v, width)
  const span = Math.min(limits.maxMs, Math.max(limits.minMs, (v.t1 - v.t0) * factor))
  const t0 = anchor - (anchorX / Math.max(1, width)) * span
  return { t0, t1: t0 + span }
}

/** index.html 1842-1843: a drag of `dxPx` to the left moves the view later. */
export function panView(v: View, dxPx: number, width: number): View {
  const shift = dxPx * msPerPx(v, width)
  return { t0: v.t0 + shift, t1: v.t1 + shift }
}

/** index.html 1824: wheel delta → zoom factor. */
export const wheelFactor = (deltaY: number): number => Math.exp(deltaY * 0.0018)

/** index.html 867-871: rows share the height within limits; compact rows are as small as stays readable. */
export function laneHeight(heightPx: number, laneCount: number, compact: boolean): number {
  if (compact) return LANE_H_COMPACT
  return Math.max(LANE_H_MIN, Math.min(LANE_H_MAX, Math.floor((heightPx - AXIS_H) / Math.max(1, laneCount))))
}

// ---- steps and chunks --------------------------------------------------------------
/** About one bucket every BIN_PX pixels, rounded up to the ladder. */
export function chooseStreamStep(spanMs: number, widthPx: number): number {
  const wanted = spanMs / 1000 / Math.max(1, widthPx / BIN_PX)
  for (const s of STEP_LADDER_S) if (s >= wanted) return s
  return STEP_LADDER_S[STEP_LADDER_S.length - 1]
}

export const chunkWidthMs = (step: number): number => step * 1000 * CHUNK_BUCKETS
export const chunkStartFor = (tMs: number, step: number): number => Math.floor(tMs / chunkWidthMs(step)) * chunkWidthMs(step)

/** End of a chunk request; the chunk holding now stops at the bucket after now. */
export function chunkEndFor(chunkStart: number, step: number, nowMs: number): number {
  const end = chunkStart + chunkWidthMs(step)
  if (nowMs >= end) return end
  const bucket = step * 1000
  return Math.max(chunkStart + bucket, Math.floor(nowMs / bucket) * bucket + bucket)
}

/** Chunk starts covering [fromMs, toMs) up to now, plus the neighbour chunk near an edge. */
export function streamChunks(fromMs: number, toMs: number, step: number, nowMs: number): number[] {
  if (fromMs > nowMs) return []
  const w = chunkWidthMs(step)
  const end = Math.max(fromMs + 1, Math.min(toMs, nowMs))
  const starts: number[] = []
  for (let s = chunkStartFor(fromMs, step); s < end; s += w) starts.push(s)
  const first = starts[0]
  if (fromMs - first < w * EDGE_MARGIN) starts.unshift(first - w)
  const last = starts[starts.length - 1]
  if (last + w - end < w * EDGE_MARGIN && last + w <= nowMs) starts.push(last + w)
  return starts
}

// ---- lanes (index.html 2373-2379, 2493-2513) ------------------------------------------
export interface LaneTotal { lane: string; total: number }
export interface LaneOrderState { pinned: string[]; hidden: string[]; order: string[] }

const cmp = (a: number, b: number): number => (a < b ? -1 : a > b ? 1 : 0)

/** Pinned first (in pin order), then the manual order, then count, then name; hidden removed. */
export function orderLanes(lanes: LaneTotal[], s: LaneOrderState): string[] {
  const hidden = new Set(s.hidden)
  const pin = new Map(s.pinned.map((l, i) => [l, i]))
  const manual = new Map(s.order.map((l, i) => [l, i]))
  const totals = new Map(lanes.map(l => [l.lane, l.total]))
  for (const p of s.pinned) if (!totals.has(p)) totals.set(p, 0)
  return [...totals.keys()]
    .filter(l => !hidden.has(l))
    .sort((a, b) =>
      cmp(pin.get(a) ?? Infinity, pin.get(b) ?? Infinity)
      || cmp(manual.get(a) ?? Infinity, manual.get(b) ?? Infinity)
      || cmp(totals.get(b) ?? 0, totals.get(a) ?? 0)
      || a.localeCompare(b))
}

export function capLanes(ordered: string[], max = MAX_LANES): { visible: string[]; overflow: string[] } {
  return { visible: ordered.slice(0, max), overflow: ordered.slice(max) }
}

/** The order after dragging `lane` before `before` (null: to the end). */
export function moveLane(order: string[], lane: string, before: string | null): string[] {
  const rest = order.filter(l => l !== lane)
  const at = before === null ? rest.length : rest.indexOf(before)
  rest.splice(at < 0 ? rest.length : at, 0, lane)
  return rest
}

// ---- density vs events (index.html 1000-1008) ------------------------------------------
/** A live view near the limit would flip back and forth, so it returns to events only clearly below it. */
export function wantsEvents(visibleTotal: number, wasEvents: boolean, live: boolean): boolean {
  const factor = live && !wasEvents ? LIVE_HYSTERESIS : 1
  return visibleTotal <= EVENT_MODE_MAX * factor
}

/** Marks only while they would not overlap: at most one every BIN_PX pixels in the lane. */
export function laneMode(laneCountInView: number, widthPx: number, globalEvents: boolean, eventsReady: boolean): 'events' | 'density' {
  return globalEvents && eventsReady && laneCountInView <= widthPx / BIN_PX ? 'events' : 'density'
}

/** index.html 982-985. */
export function niceCeil(n: number): number {
  if (n <= 0) return 1
  const power = Math.pow(10, Math.floor(Math.log10(n)))
  const lead = n / power
  return (lead <= 1 ? 1 : lead <= 2 ? 2 : lead <= 5 ? 5 : 10) * power
}

// ---- events -----------------------------------------------------------------------------
export const eventKey = (e: Pick<StreamEvent, 'topic' | 'partition' | 'offset'>): string => `${e.topic}:${e.partition}:${e.offset}`
export const eventTime = (e: StreamEvent): number => Date.parse(e.timestamp)

export function compareEvents(a: StreamEvent, b: StreamEvent): number {
  return cmp(eventTime(a), eventTime(b)) || a.topic.localeCompare(b.topic) || cmp(a.partition, b.partition) || cmp(a.offset, b.offset)
}

export function mergeEvents(lists: StreamEvent[][]): StreamEvent[] {
  const byKey = new Map<string, StreamEvent>()
  for (const list of lists) for (const e of list) byKey.set(eventKey(e), e)
  return [...byKey.values()].sort(compareEvents)
}

/** engine/src/lib.rs `pick`: the event of one lane nearest to `t`, within `toleranceMs`. */
export function nearestEvent(sortedLaneEvents: StreamEvent[], t: number, toleranceMs: number): StreamEvent | null {
  let lo = 0
  let hi = sortedLaneEvents.length
  while (lo < hi) {
    const mid = (lo + hi) >> 1
    if (eventTime(sortedLaneEvents[mid]) < t) lo = mid + 1
    else hi = mid
  }
  let best: StreamEvent | null = null
  let bestDistance = Infinity
  for (const i of [lo - 1, lo]) {
    const e = sortedLaneEvents[i]
    if (!e) continue
    const d = Math.abs(eventTime(e) - t)
    if (d <= toleranceMs && d < bestDistance) {
      best = e
      bestDistance = d
    }
  }
  return best
}

/** ← → : the previous / next event across lanes in time order. */
export function nextEvent(sorted: StreamEvent[], selectedKey: string | null, dir: 1 | -1): StreamEvent | null {
  if (sorted.length === 0) return null
  if (selectedKey === null) return dir > 0 ? sorted[0] : sorted[sorted.length - 1]
  const i = sorted.findIndex(e => eventKey(e) === selectedKey)
  if (i < 0) return dir > 0 ? sorted[0] : sorted[sorted.length - 1]
  return sorted[i + dir] ?? null
}

/** ↑ ↓ : the event nearest in time in the next lane (in display order) that has one. */
export function adjacentLaneEvent(sorted: StreamEvent[], selected: StreamEvent, laneOrder: string[], dir: 1 | -1): StreamEvent | null {
  const t = eventTime(selected)
  for (let i = laneOrder.indexOf(selected.lane) + dir; i >= 0 && i < laneOrder.length; i += dir) {
    const lane = sorted.filter(e => e.lane === laneOrder[i])
    if (lane.length === 0) continue
    return nearestEvent(lane, t, Infinity)
  }
  return null
}

// ---- trace (index.html 1596-1607, 1703-1708) ---------------------------------------------
export interface TraceStep { event: StreamEvent; t: number; sinceFirstMs: number; sincePrevMs: number }

export function buildTrace(events: StreamEvent[]): TraceStep[] {
  const sorted = mergeEvents([events])
  const first = sorted.length ? eventTime(sorted[0]) : 0
  return sorted.map((event, i) => {
    const t = eventTime(event)
    return { event, t, sinceFirstMs: t - first, sincePrevMs: i === 0 ? 0 : t - eventTime(sorted[i - 1]) }
  })
}
```

- [ ] **Step 4: Run the tests.**
Run: `pnpm exec vitest run src/components/stream/streamLayout.test.ts && pnpm exec tsc --noEmit`
Expected: PASS.

- [ ] **Step 5: Commit.**
```bash
git add ui/src/components/stream/streamLayout.ts ui/src/components/stream/streamLayout.test.ts
git commit -m "Stream timeline UI: pure layout, steps, chunks, lane order, keyboard stepping and trace

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---
### Task 3: `streamUrlState.ts`: shareable view links

**Files:**
- Create: `ui/src/components/stream/streamUrlState.ts`, `ui/src/hooks/useStreamUrlState.ts`
- Test: `ui/src/components/stream/streamUrlState.test.ts`

**Interfaces:**
- Consumes: `FilterChip`, `FilterKey`, `LaneDimension`, `StreamSource`, `StreamEvent` (types) from Task 1.
- Produces:
  - `interface SelectedRef { topic: string; partition: number; offset: number }`
  - `interface StreamUrlState { source: StreamSource | null; lanesBy: LaneDimension | null; colourBy: LaneDimension | null; filters: FilterChip[]; pinned: string[]; hidden: string[]; order: string[]; colours: Record<string, string>; selected: SelectedRef | null }`, `EMPTY_STREAM_URL_STATE`
  - `parseDimension(raw)`, `parseFilterKey(raw)`, `parseFilter(raw)`, `encodeSource(s)`, `parseSource(raw)`, `parseSelected(raw)`, `selectedRefOf(e)`, `parseStreamSearch(search)`, `applyStreamToSearch(search, state)`
  - `useStreamUrlState(): [StreamUrlState, (update: (s: StreamUrlState) => StreamUrlState) => void]`
- URL params (each value `encodeURIComponent`-ed; repeated params keep their order):

| Param | Meaning | Example |
|---|---|---|
| `src` | source | `topics:orders,payments` or `entity:order:o:1` |
| `lanes` / `colour` | `lanesBy` / `colourBy` | `header:__TypeId__` |
| `f` (repeat) | filter chip `<mode>:<key>:<value>` | `dim:json:$.status:PAID` |
| `pin`, `hide`, `ord` (repeat) | pinned, hidden, manual order | `pin=orders` |
| `lc` (repeat) | lane colour `<rrggbb>:<lane>` | `lc=e53e3e:payments` |
| `sel` | selected event `topic:partition:offset` | `sel=orders:3:4567` |

`from`/`to` stay owned by `TimeWindowUrlSync`; every segment this module does not own is kept byte-for-byte.

- [ ] **Step 1: Write the failing test.** `ui/src/components/stream/streamUrlState.test.ts`:
```ts
import { describe, expect, it } from 'vitest'
import {
  applyStreamToSearch, EMPTY_STREAM_URL_STATE, parseDimension, parseFilter, parseSelected, parseSource, parseStreamSearch,
  type StreamUrlState,
} from './streamUrlState'

const full: StreamUrlState = {
  source: { kind: 'topics', topics: ['orders.events', 'payments'] },
  lanesBy: 'json:$.order.id',
  colourBy: 'header:__TypeId__',
  filters: [{ mode: 'dim', key: 'json:$.status', value: 'PAID: yes & more' }, { mode: 'hide', key: 'partition', value: '3' }],
  pinned: ['a,b', 'c'],
  hidden: ['(none)'],
  order: ['x', 'y z'],
  colours: { payments: '#e53e3e', 'a,b': '#3182ce' },
  selected: { topic: 'orders.events', partition: 3, offset: 4567 },
}

describe('streamUrlState', () => {
  it('round-trips the whole view and keeps from/to and unknown params byte-for-byte', () => {
    const base = '?from=2026-12-06T10:00:00.000Z&to=2026-12-06T11:00:00.000Z&x=%7Bkeep%7D'
    const written = applyStreamToSearch(base, full)
    expect(written.startsWith(base)).toBe(true)
    expect(parseStreamSearch(written)).toEqual(full)
    expect(applyStreamToSearch(written, full)).toBe(written)
    expect(applyStreamToSearch(written, EMPTY_STREAM_URL_STATE)).toBe(base)
  })

  it('parses an entity source whose id contains colons', () => {
    expect(parseSource('entity:order:o:1')).toEqual({ kind: 'entity', type: 'order', id: 'o:1' })
    expect(parseSource('topics:a,,b')).toEqual({ kind: 'topics', topics: ['a', 'b'] })
    expect(parseSource('entity:Order:1')).toBeNull()
    expect(parseSource('topics:a b')).toBeNull()
  })

  it.each([
    ['topic', 'topic'], ['messageType', 'messageType'], ['header:x-id', 'header:x-id'], ['json:$.a[0].b', 'json:$.a[0].b'],
    ['json:$..a', null], ['header:a:b', null], ['key', null], ['nope', null],
  ])('parses dimension %s', (raw, expected) => {
    expect(parseDimension(raw)).toBe(expected)
  })

  it('parses filters like the server and rejects bad ones', () => {
    expect(parseFilter('hide:header:k:v:w')).toEqual({ mode: 'hide', key: 'header:k', value: 'v:w' })
    expect(parseFilter('dim:key:k1')).toEqual({ mode: 'dim', key: 'key', value: 'k1' })
    expect(parseFilter('show:key:k1')).toBeNull()
    expect(parseFilter('hide:offset:1')).toBeNull()
  })

  it('parses the selected event from the right', () => {
    expect(parseSelected('feed.a.b:2:99')).toEqual({ topic: 'feed.a.b', partition: 2, offset: 99 })
    expect(parseSelected('x:y')).toBeNull()
  })

  it('ignores garbage params', () => {
    const s = parseStreamSearch('?src=bogus&lanes=offset&f=zzz&lc=nothex:a&lc=00ff00:ok&sel=a')
    expect(s).toEqual({ ...EMPTY_STREAM_URL_STATE, colours: { ok: '#00ff00' } })
  })
})
```

- [ ] **Step 2: Run it; it fails.**
Run: `pnpm exec vitest run src/components/stream/streamUrlState.test.ts`
Expected: FAIL — `Failed to resolve import "./streamUrlState"`.

- [ ] **Step 3: Write the module and the hook.** `ui/src/components/stream/streamUrlState.ts`:
```ts
import type { FilterChip, FilterKey, LaneDimension, StreamEvent, StreamSource } from '../../api/streamTimeline'

// Shareable links: StreamView's syncUrl / restoreShared (index.html 2784-2843) carry the set, range,
// filters and event; here the window stays in from/to (TimeWindowUrlSync) and the rest is below.

export interface SelectedRef { topic: string; partition: number; offset: number }

export interface StreamUrlState {
  source: StreamSource | null
  lanesBy: LaneDimension | null
  colourBy: LaneDimension | null
  filters: FilterChip[]
  pinned: string[]
  hidden: string[]
  order: string[]
  colours: Record<string, string>
  selected: SelectedRef | null
}

export const EMPTY_STREAM_URL_STATE: StreamUrlState = {
  source: null, lanesBy: null, colourBy: null, filters: [], pinned: [], hidden: [], order: [], colours: {}, selected: null,
}

const OWNED = new Set(['src', 'lanes', 'colour', 'f', 'pin', 'hide', 'ord', 'lc', 'sel'])
// The same allowlists as the backend's StreamLimits.
const TOPIC = /^[A-Za-z0-9._-]{1,249}$/
const HEADER_KEY = /^[A-Za-z0-9._-]{1,128}$/
const JSON_PATH = /^\$(\.[A-Za-z_][A-Za-z0-9_-]{0,63}|\[[0-9]{1,4}\]){1,16}$/
const ENTITY_TYPE = /^[a-z][a-z0-9_]*$/
const HEX6 = /^[0-9a-fA-F]{6}$/

export function parseDimension(raw: string | null): LaneDimension | null {
  if (raw === null) return null
  if (raw === 'topic' || raw === 'partition' || raw === 'messageType') return raw
  if (raw.startsWith('header:') && HEADER_KEY.test(raw.slice(7))) return raw as LaneDimension
  if (raw.startsWith('json:') && JSON_PATH.test(raw.slice(5))) return raw as LaneDimension
  return null
}

export function parseFilterKey(raw: string): FilterKey | null {
  return raw === 'key' ? 'key' : parseDimension(raw)
}

/** `<mode>:<key>:<value>`; header/json keys contain one ':' of their own. */
export function parseFilter(raw: string): FilterChip | null {
  const first = raw.indexOf(':')
  if (first < 0) return null
  const mode = raw.slice(0, first)
  if (mode !== 'dim' && mode !== 'hide') return null
  const rest = raw.slice(first + 1)
  const keyEnd = rest.startsWith('header:') || rest.startsWith('json:') ? rest.indexOf(':', rest.indexOf(':') + 1) : rest.indexOf(':')
  if (keyEnd < 0) return null
  const key = parseFilterKey(rest.slice(0, keyEnd))
  return key ? { mode, key, value: rest.slice(keyEnd + 1) } : null
}

export function encodeSource(s: StreamSource): string {
  return s.kind === 'topics' ? `topics:${s.topics.join(',')}` : `entity:${s.type}:${s.id}`
}

export function parseSource(raw: string | null): StreamSource | null {
  if (!raw) return null
  if (raw.startsWith('topics:')) {
    const topics = raw.slice(7).split(',').map(t => t.trim()).filter(Boolean)
    if (topics.length === 0 || topics.length > 20 || !topics.every(t => TOPIC.test(t))) return null
    return { kind: 'topics', topics: [...new Set(topics)] }
  }
  if (raw.startsWith('entity:')) {
    const rest = raw.slice(7)
    const colon = rest.indexOf(':')
    if (colon <= 0 || colon === rest.length - 1) return null
    const type = rest.slice(0, colon)
    return ENTITY_TYPE.test(type) ? { kind: 'entity', type, id: rest.slice(colon + 1) } : null
  }
  return null
}

export function parseSelected(raw: string | null): SelectedRef | null {
  if (!raw) return null
  const last = raw.lastIndexOf(':')
  const mid = raw.lastIndexOf(':', last - 1)
  if (mid <= 0) return null
  const partition = Number(raw.slice(mid + 1, last))
  const offset = Number(raw.slice(last + 1))
  if (!Number.isInteger(partition) || !Number.isInteger(offset)) return null
  return { topic: raw.slice(0, mid), partition, offset }
}

export const selectedRefOf = (e: Pick<StreamEvent, 'topic' | 'partition' | 'offset'>): SelectedRef =>
  ({ topic: e.topic, partition: e.partition, offset: e.offset })

function segments(search: string): string[] {
  return search.replace(/^\?/, '').split('&').filter(s => s !== '')
}

function decode(v: string): string {
  try {
    return decodeURIComponent(v)
  } catch {
    return v
  }
}

export function parseStreamSearch(search: string): StreamUrlState {
  const s: StreamUrlState = { ...EMPTY_STREAM_URL_STATE, filters: [], pinned: [], hidden: [], order: [], colours: {} }
  for (const seg of segments(search)) {
    const eq = seg.indexOf('=')
    if (eq < 0) continue
    const name = seg.slice(0, eq)
    const value = decode(seg.slice(eq + 1))
    switch (name) {
      case 'src': s.source = parseSource(value); break
      case 'lanes': s.lanesBy = parseDimension(value); break
      case 'colour': s.colourBy = parseDimension(value); break
      case 'f': { const f = parseFilter(value); if (f) s.filters.push(f); break }
      case 'pin': s.pinned.push(value); break
      case 'hide': s.hidden.push(value); break
      case 'ord': s.order.push(value); break
      case 'lc': {
        const hex = value.slice(0, 6)
        if (value[6] === ':' && HEX6.test(hex) && value.length > 7) s.colours[value.slice(7)] = `#${hex.toLowerCase()}`
        break
      }
      case 'sel': s.selected = parseSelected(value); break
      default: break
    }
  }
  return s
}

/** Rewrites only the params this module owns, in a fixed order, after every other segment. */
export function applyStreamToSearch(search: string, s: StreamUrlState): string {
  const kept = segments(search).filter(seg => !OWNED.has(seg.split('=')[0]))
  const add = (name: string, value: string) => kept.push(`${name}=${encodeURIComponent(value)}`)
  if (s.source) add('src', encodeSource(s.source))
  if (s.lanesBy) add('lanes', s.lanesBy)
  if (s.colourBy) add('colour', s.colourBy)
  for (const f of s.filters) add('f', `${f.mode}:${f.key}:${f.value}`)
  for (const p of s.pinned) add('pin', p)
  for (const h of s.hidden) add('hide', h)
  for (const o of s.order) add('ord', o)
  for (const [lane, colour] of Object.entries(s.colours)) add('lc', `${colour.replace(/^#/, '').toLowerCase()}:${lane}`)
  if (s.selected) add('sel', `${s.selected.topic}:${s.selected.partition}:${s.selected.offset}`)
  return kept.length ? `?${kept.join('&')}` : ''
}
```
`ui/src/hooks/useStreamUrlState.ts`:
```ts
import { useCallback, useMemo } from 'react'
import { useRouter, useRouterState } from '@tanstack/react-router'
import { applyStreamToSearch, parseStreamSearch, type StreamUrlState } from '../components/stream/streamUrlState'

/** The stream view's URL state; writes replace the history entry, like TimeWindowUrlSync. */
export function useStreamUrlState(): [StreamUrlState, (update: (s: StreamUrlState) => StreamUrlState) => void] {
  const router = useRouter()
  const searchStr = useRouterState({ select: s => s.location.searchStr })
  const state = useMemo(() => parseStreamSearch(searchStr), [searchStr])
  const set = useCallback((update: (s: StreamUrlState) => StreamUrlState) => {
    const loc = router.history.location
    const next = applyStreamToSearch(loc.search, update(parseStreamSearch(loc.search)))
    if (next !== loc.search) router.history.replace(`${loc.pathname}${next}${loc.hash}`)
  }, [router])
  return [state, set]
}
```

- [ ] **Step 4: Run the tests.**
Run: `pnpm exec vitest run src/components/stream/streamUrlState.test.ts && pnpm exec tsc --noEmit`
Expected: PASS.

- [ ] **Step 5: Commit.**
```bash
git add ui/src/components/stream/streamUrlState.ts ui/src/components/stream/streamUrlState.test.ts ui/src/hooks/useStreamUrlState.ts
git commit -m "Stream timeline UI: URL state for shareable view links

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---
### Task 4: `useStreamFollow` and `useStreamData`: chunks, density/events switch, live merge, gap and recovery refetch

**Files:**
- Create: `ui/src/hooks/useStreamFollow.ts`, `ui/src/hooks/useStreamData.ts`
- Test: `ui/src/hooks/useStreamFollow.test.tsx`, `ui/src/hooks/useStreamData.test.tsx`

**Interfaces:**
- Consumes: `streamTimelineApi`, `streamQueryId`, `NONE_LANE`, DTO types (Task 1); `streamStatusStore`, `markStreamAvailable`, `markStreamUnavailable` (Task 1); `chooseStreamStep`, `chunkStartFor`, `chunkEndFor`, `streamChunks`, `chunkWidthMs`, `wantsEvents`, `laneMode`, `mergeEvents`, `eventTime`, `MAX_LANES`, `View` (Task 2); `FakeEventSource` (`ui/src/test/fakeEventSource.ts`).
- Produces:
  - `FOLLOW_EVENTS = ['event', 'lane-status', 'unavailable', 'available'] as const`, `interface FollowHandlers { onEvent(e: StreamEvent): void; onLaneStatus(s: LaneStatusEvent): void; onReconnect(): void }`, `useStreamFollow(url: string | null, handlers: FollowHandlers): { connected: boolean }`, `FOLLOW_RECONNECT_BASE_MS = 1000`, `FOLLOW_RECONNECT_MAX_MS = 30_000`
  - `densityChunkKey(queryId, step, chunkStart)` = `['stream', 'density', queryId, step, chunkStart] as const`; `eventsChunkKey(queryId, step, chunkStart)` = `['stream', 'events', queryId, step, chunkStart] as const`; `MAX_EVENT_PAGES = 5`; `LIVE_BUFFER_MAX = 20_000`
  - `interface DensityChunk { response: DensityResponse; fetchedAtMs: number }`, `interface EventsChunk { events: StreamEvent[]; truncated: boolean; fetchedAtMs: number }`
  - `mergeDensity(chunks: DensityChunk[], live: StreamEvent[], stepSeconds: number, withColour: boolean): MergedDensity` with `interface MergedDensity { lanes: Map<string, { pinned: boolean; buckets: DensityBucket[] }>; other: { values: number; buckets: DensityBucket[] } | null }`
  - `totalInView(buckets: DensityBucket[], view: View, stepSeconds: number): number`
  - `interface StreamDataInput { query: StreamQueryParams | null; view: View; live: boolean; widthPx: number; nowMs: number }`
  - `interface LaneData { lane: string; total: number; pinned: boolean; buckets: DensityBucket[]; events: StreamEvent[]; mode: 'density' | 'events'; status: LaneState | null }`
  - `interface StreamData { step: number; lanes: LaneData[]; other: { total: number; values: number; buckets: DensityBucket[] } | null; events: StreamEvent[]; visibleTotal: number; eventsMode: boolean; loading: boolean; error: Error | null; failedChunks: number[]; retry(): void; connected: boolean; laneStatus: Map<string, LaneState> }`
  - `useStreamData(input: StreamDataInput): StreamData`

- [ ] **Step 1: Write the failing tests.** `ui/src/hooks/useStreamFollow.test.tsx`:
```tsx
// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { act, renderHook } from '@testing-library/react'
import { useStreamFollow } from './useStreamFollow'
import { FakeEventSource } from '../test/fakeEventSource'
import { streamStatusStore } from '../stores/streamStatus'

beforeEach(() => {
  FakeEventSource.install()
  vi.useFakeTimers()
})
afterEach(() => {
  vi.useRealTimers()
  vi.unstubAllGlobals()
  streamStatusStore.setState(() => ({ available: true, detail: null }))
})

describe('useStreamFollow', () => {
  it('parses events, lane-status and status, and reconnects with backoff', async () => {
    const onEvent = vi.fn()
    const onLaneStatus = vi.fn()
    const onReconnect = vi.fn()
    const { result, unmount } = renderHook(() => useStreamFollow('http://x/follow', { onEvent, onLaneStatus, onReconnect }))
    const first = FakeEventSource.latest()
    act(() => first.open())
    expect(result.current.connected).toBe(true)
    act(() => first.emit('event', { topic: 'a', partition: 0, offset: 1 }))
    expect(onEvent).toHaveBeenCalledWith(expect.objectContaining({ topic: 'a', offset: 1 }))
    act(() => first.emit('lane-status', { topic: 'a', state: 'paused' }))
    expect(onLaneStatus).toHaveBeenCalledWith({ topic: 'a', state: 'paused' })
    act(() => first.emit('unavailable', { detail: 'Database unavailable: boom' }))
    expect(streamStatusStore.state).toEqual({ available: false, detail: 'Database unavailable: boom' })
    act(() => first.emit('available', {}))
    expect(streamStatusStore.state.available).toBe(true)
    expect(onReconnect).toHaveBeenCalledTimes(1)

    act(() => first.fail(true))
    expect(result.current.connected).toBe(false)
    await act(async () => { await vi.advanceTimersByTimeAsync(1000) })
    const second = FakeEventSource.latest()
    expect(second).not.toBe(first)
    act(() => second.open())
    expect(onReconnect).toHaveBeenCalledTimes(2)
    unmount()
    expect(second.closed).toBe(true)
  })

  it('opens nothing without a URL', () => {
    renderHook(() => useStreamFollow(null, { onEvent: vi.fn(), onLaneStatus: vi.fn(), onReconnect: vi.fn() }))
    expect(FakeEventSource.instances).toHaveLength(0)
  })
})
```
`ui/src/hooks/useStreamData.test.tsx`:
```tsx
// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { act, renderHook, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { ReactNode } from 'react'
import {
  streamQueryId, streamTimelineApi, StreamUnavailableError,
  type DensityResponse, type StreamEvent, type StreamQueryParams,
} from '../api/streamTimeline'
import { densityChunkKey, mergeDensity, totalInView, useStreamData, type StreamDataInput } from './useStreamData'
import { chunkStartFor, chunkWidthMs } from '../components/stream/streamLayout'
import { FakeEventSource } from '../test/fakeEventSource'
import { markStreamAvailable, markStreamUnavailable, streamStatusStore } from '../stores/streamStatus'

const Q: StreamQueryParams = { source: { kind: 'topics', topics: ['a', 'b'] }, lanesBy: 'topic', colourBy: 'partition', hide: [], pinned: [] }
const STEP = 15                                   // 1 h over 1000 px
const W = chunkWidthMs(STEP)
const NOW = W * 1000 + W / 2                      // half-way through a chunk
const VIEW = { t0: NOW - 3_600_000, t1: NOW }

const density = (lanes: Record<string, number[]>, extra: Partial<DensityResponse> = {}): DensityResponse => ({
  from: '', to: '', stepSeconds: STEP, lanesBy: 'topic', colourBy: 'partition', other: null,
  lanes: Object.entries(lanes).map(([lane, ts]) => ({
    lane, pinned: false, total: ts.length,
    buckets: ts.map(t => ({ t, count: 1, byColour: { '0': 1 } })),
  })),
  ...extra,
})

const event = (lane: string, t: number, offset: number): StreamEvent => ({
  topic: lane, partition: 0, offset, timestamp: new Date(t).toISOString(), recordedAt: new Date(t).toISOString(),
  key: null, messageType: null, lane, colour: '0', entity: null, preview: '{}',
})

let qc: QueryClient
function wrapper({ children }: { children: ReactNode }) {
  return <QueryClientProvider client={qc}>{children}</QueryClientProvider>
}

beforeEach(() => {
  qc = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  FakeEventSource.install()
})
afterEach(() => {
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
  streamStatusStore.setState(() => ({ available: true, detail: null }))
})

describe('pure helpers', () => {
  it('merges chunks and adds live events after the newest fetch, by lane and colour', () => {
    const merged = mergeDensity([
      { response: density({ a: [0, 15_000] }), fetchedAtMs: 20_000 },
      { response: density({ b: [W] }), fetchedAtMs: 40_000 },
    ], [event('a', 10_000, 1), event('a', 45_000, 2), event('c', 46_000, 3)], STEP, true)
    expect(merged.lanes.get('a')!.buckets.map(b => [b.t, b.count])).toEqual([[0, 1], [15_000, 1], [45_000, 1]])
    expect(merged.lanes.get('c')!.buckets[0].byColour).toEqual({ '0': 1 })
    expect(totalInView(merged.lanes.get('a')!.buckets, { t0: 15_000, t1: 50_000 }, STEP)).toBe(2)   // [0, 15 s) ends at t0
    expect(totalInView(merged.lanes.get('a')!.buckets, { t0: 10_000, t1: 50_000 }, STEP)).toBe(3)   // a partly visible bucket counts
  })
})

describe('useStreamData', () => {
  it('keys density chunks by query, step and chunk start — never by now', async () => {
    const spy = vi.spyOn(streamTimelineApi, 'density').mockResolvedValue(density({ a: [NOW - 60_000], b: [] }))
    vi.spyOn(streamTimelineApi, 'events').mockResolvedValue({ events: [event('a', NOW - 60_000, 1)], cursor: null, hasMore: false })
    const input: StreamDataInput = { query: Q, view: VIEW, live: false, widthPx: 1000, nowMs: NOW }
    const { result, rerender } = renderHook((p: StreamDataInput) => useStreamData(p), { wrapper, initialProps: input })
    await waitFor(() => expect(result.current.lanes.map(l => l.lane)).toContain('a'))
    expect(result.current.step).toBe(STEP)
    const id = streamQueryId(Q)
    expect(qc.getQueryData(densityChunkKey(id, STEP, chunkStartFor(NOW, STEP)))).toBeDefined()
    const calls = spy.mock.calls.length
    rerender({ ...input, nowMs: NOW + 5_000, view: { t0: VIEW.t0 + 5_000, t1: VIEW.t1 + 5_000 } })
    await waitFor(() => expect(result.current.loading).toBe(false))
    expect(qc.getQueryCache().findAll({ queryKey: ['stream', 'density', id, STEP] }).length).toBeLessThanOrEqual(3)
    expect(spy.mock.calls.length - calls).toBeLessThanOrEqual(1)   // at most the newest chunk refetches
  })

  it('draws events when at most 2000 are in view, and density otherwise', async () => {
    vi.spyOn(streamTimelineApi, 'density').mockResolvedValue(density({ a: [NOW - 60_000, NOW - 30_000] }))
    const events = vi.spyOn(streamTimelineApi, 'events').mockResolvedValue({
      events: [event('a', NOW - 60_000, 1), event('a', NOW - 30_000, 2)], cursor: null, hasMore: false,
    })
    const { result } = renderHook(() => useStreamData({ query: Q, view: VIEW, live: false, widthPx: 1000, nowMs: NOW }), { wrapper })
    await waitFor(() => expect(result.current.lanes.find(l => l.lane === 'a')?.mode).toBe('events'))
    expect(result.current.eventsMode).toBe(true)
    expect(result.current.events.map(e => e.offset)).toEqual([1, 2])
    expect(events).toHaveBeenCalled()

    const busy = Array.from({ length: 2001 }, (_, i) => NOW - 3_000_000 + i * 1000)
    vi.spyOn(streamTimelineApi, 'density').mockResolvedValue(density({ a: busy }))
    const dense = renderHook(() => useStreamData({ query: { ...Q, lanesBy: 'partition' }, view: VIEW, live: false, widthPx: 1000, nowMs: NOW }), { wrapper })
    await waitFor(() => expect(dense.result.current.visibleTotal).toBe(2001))
    expect(dense.result.current.eventsMode).toBe(false)
    expect(dense.result.current.lanes[0].mode).toBe('density')
  })

  it('merges follow events into the newest chunk and refetches the gap on reconnect', async () => {
    const densitySpy = vi.spyOn(streamTimelineApi, 'density').mockResolvedValue(density({ a: [] }))
    vi.spyOn(streamTimelineApi, 'events').mockResolvedValue({ events: [], cursor: null, hasMore: false })
    const { result } = renderHook(() => useStreamData({ query: Q, view: VIEW, live: true, widthPx: 1000, nowMs: NOW }), { wrapper })
    await waitFor(() => expect(result.current.loading).toBe(false))
    const es = FakeEventSource.latest()
    expect(es.url).toContain('/v1/timeline/follow')
    act(() => es.open())
    act(() => es.emit('event', event('b', Date.now() + 1, 9)))
    await waitFor(() => expect(result.current.lanes.find(l => l.lane === 'b')?.buckets[0]?.count).toBe(1))
    act(() => es.emit('lane-status', { topic: 'b', state: 'paused' }))
    await waitFor(() => expect(result.current.lanes.find(l => l.lane === 'b')?.status).toBe('paused'))

    const before = densitySpy.mock.calls.length
    act(() => es.fail(true))
    await waitFor(() => expect(FakeEventSource.instances.length).toBeGreaterThan(1), { timeout: 3000 })
    act(() => FakeEventSource.latest().open())
    await waitFor(() => expect(densitySpy.mock.calls.length).toBeGreaterThan(before))
  })

  it('refetches failed chunks when the catalog is available again', async () => {
    const spy = vi.spyOn(streamTimelineApi, 'density')
      .mockImplementation(async () => {
        markStreamUnavailable('Database unavailable: boom')
        throw new StreamUnavailableError('Database unavailable: boom')
      })
    vi.spyOn(streamTimelineApi, 'events').mockResolvedValue({ events: [], cursor: null, hasMore: false })
    const { result } = renderHook(() => useStreamData({ query: Q, view: VIEW, live: false, widthPx: 1000, nowMs: NOW }), { wrapper })
    await waitFor(() => expect(result.current.error).toBeInstanceOf(StreamUnavailableError))
    expect(result.current.failedChunks.length).toBeGreaterThan(0)
    spy.mockResolvedValue(density({ a: [NOW - 1000] }))
    act(() => markStreamAvailable())
    await waitFor(() => expect(result.current.error).toBeNull())
    expect(result.current.lanes.map(l => l.lane)).toEqual(['a'])
  })
})
```

- [ ] **Step 2: Run them; they fail.**
Run: `pnpm exec vitest run src/hooks/useStreamFollow.test.tsx src/hooks/useStreamData.test.tsx`
Expected: FAIL — `Failed to resolve import "./useStreamFollow"` / `"./useStreamData"`.

- [ ] **Step 3: Write `useStreamFollow`.** `ui/src/hooks/useStreamFollow.ts`:
```ts
import { useEffect, useRef, useState } from 'react'
import type { LaneStatusEvent, StreamEvent } from '../api/streamTimeline'
import { markStreamAvailable, markStreamUnavailable } from '../stores/streamStatus'

export const FOLLOW_EVENTS = ['event', 'lane-status', 'unavailable', 'available'] as const
export const FOLLOW_RECONNECT_BASE_MS = 1000
export const FOLLOW_RECONNECT_MAX_MS = 30_000
const EVENT_SOURCE_CLOSED = 2

export interface FollowHandlers {
  onEvent(e: StreamEvent): void
  onLaneStatus(s: LaneStatusEvent): void
  /** After a reconnect or an `available` event: refetch the gap from the end of the loaded data. */
  onReconnect(): void
}

function parse<T>(data: string): T | null {
  try {
    return JSON.parse(data) as T
  } catch {
    return null
  }
}

/**
 * One /v1/timeline/follow connection, the same shape as useTelemetryStream: the browser retries while
 * CONNECTING; once it gives up (CLOSED) we reopen with capped exponential backoff, reset on open.
 * Never relies on Last-Event-ID. Updates streamStatusStore, not the telemetry banner.
 */
export function useStreamFollow(url: string | null, handlers: FollowHandlers): { connected: boolean } {
  const [connected, setConnected] = useState(false)
  const ref = useRef(handlers)
  ref.current = handlers
  const timerRef = useRef<number | undefined>(undefined)

  useEffect(() => {
    if (!url) {
      setConnected(false)
      return
    }
    let opened = false
    let attempt = 0
    let disposed = false
    let detach: () => void = () => {}

    const connect = () => {
      const es = new EventSource(url)
      es.onopen = () => {
        attempt = 0
        setConnected(true)
        if (opened) ref.current.onReconnect()
        opened = true
      }
      const listeners = FOLLOW_EVENTS.map(name => {
        const listener = (e: MessageEvent) => {
          const data = String(e.data)
          if (name === 'event') {
            const ev = parse<StreamEvent>(data)
            if (ev) ref.current.onEvent(ev)
          } else if (name === 'lane-status') {
            const s = parse<LaneStatusEvent>(data)
            if (s) ref.current.onLaneStatus(s)
          } else if (name === 'unavailable') {
            markStreamUnavailable(parse<{ detail?: string }>(data)?.detail ?? 'Recordings unavailable')
          } else {
            markStreamAvailable()
            ref.current.onReconnect()
          }
        }
        es.addEventListener(name, listener as EventListener)
        return [name, listener] as const
      })
      detach = () => {
        listeners.forEach(([name, listener]) => es.removeEventListener(name, listener as EventListener))
        es.onopen = null
        es.onerror = null
        es.close()
      }
      es.onerror = () => {
        setConnected(false)
        if (es.readyState === EVENT_SOURCE_CLOSED && !disposed) {
          detach()
          const delay = Math.min(FOLLOW_RECONNECT_BASE_MS * 2 ** attempt, FOLLOW_RECONNECT_MAX_MS)
          attempt += 1
          window.clearTimeout(timerRef.current)
          timerRef.current = window.setTimeout(connect, delay)
        }
      }
    }
    connect()

    return () => {
      disposed = true
      window.clearTimeout(timerRef.current)
      detach()
    }
  }, [url])

  return { connected }
}
```

- [ ] **Step 4: Write `useStreamData`.** `ui/src/hooks/useStreamData.ts`:
```ts
import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { useQueries, useQueryClient } from '@tanstack/react-query'
import {
  NONE_LANE, streamQueryId, streamTimelineApi,
  type DensityBucket, type DensityResponse, type LaneState, type LaneStatusEvent, type StreamEvent, type StreamQueryParams,
} from '../api/streamTimeline'
import {
  chooseStreamStep, chunkEndFor, chunkStartFor, chunkWidthMs, eventTime, laneMode, mergeEvents, streamChunks, wantsEvents,
  MAX_LANES, type View,
} from '../components/stream/streamLayout'
import { useStreamFollow } from './useStreamFollow'
import { streamStatusStore } from '../stores/streamStatus'

export const MAX_EVENT_PAGES = 5
export const LIVE_BUFFER_MAX = 20_000

export const densityChunkKey = (queryId: string, step: number, chunkStart: number) =>
  ['stream', 'density', queryId, step, chunkStart] as const
export const eventsChunkKey = (queryId: string, step: number, chunkStart: number) =>
  ['stream', 'events', queryId, step, chunkStart] as const

export interface DensityChunk { response: DensityResponse; fetchedAtMs: number }
export interface EventsChunk { events: StreamEvent[]; truncated: boolean; fetchedAtMs: number }

export interface MergedDensity {
  lanes: Map<string, { pinned: boolean; buckets: DensityBucket[] }>
  other: { values: number; buckets: DensityBucket[] } | null
}

/** Chunks never overlap; live events newer than the newest fetch are counted on the client. */
export function mergeDensity(chunks: DensityChunk[], live: StreamEvent[], stepSeconds: number, withColour: boolean): MergedDensity {
  const lanes = new Map<string, { pinned: boolean; byT: Map<number, DensityBucket> }>()
  const other = new Map<number, DensityBucket>()
  let otherValues = 0
  let liveAfter = -Infinity
  for (const c of chunks) {
    liveAfter = Math.max(liveAfter, c.fetchedAtMs)
    for (const l of c.response.lanes) {
      const entry = lanes.get(l.lane) ?? { pinned: l.pinned, byT: new Map() }
      entry.pinned = entry.pinned || l.pinned
      for (const b of l.buckets) entry.byT.set(b.t, b)
      lanes.set(l.lane, entry)
    }
    if (c.response.other) {
      otherValues = Math.max(otherValues, c.response.other.values)
      for (const b of c.response.other.buckets) other.set(b.t, b)
    }
  }
  const stepMs = stepSeconds * 1000
  for (const e of live) {
    const t = eventTime(e)
    if (t < liveAfter) continue
    const bucketT = Math.floor(t / stepMs) * stepMs
    let target: Map<number, DensityBucket>
    const lane = lanes.get(e.lane)
    if (lane) target = lane.byT
    else if (lanes.size < MAX_LANES) {
      const created = { pinned: false, byT: new Map<number, DensityBucket>() }
      lanes.set(e.lane, created)
      target = created.byT
    } else {
      target = other
    }
    const prev = target.get(bucketT)
    const byColour = { ...(prev?.byColour ?? {}) }
    if (withColour) {
      const c = e.colour ?? NONE_LANE
      byColour[c] = (byColour[c] ?? 0) + 1
    }
    target.set(bucketT, { t: bucketT, count: (prev?.count ?? 0) + 1, byColour })
  }
  const sorted = (m: Map<number, DensityBucket>) => [...m.values()].sort((a, b) => a.t - b.t)
  return {
    lanes: new Map([...lanes].map(([k, v]) => [k, { pinned: v.pinned, buckets: sorted(v.byT) }])),
    other: other.size || otherValues ? { values: otherValues, buckets: sorted(other) } : null,
  }
}

export function totalInView(buckets: DensityBucket[], view: View, stepSeconds: number): number {
  const stepMs = stepSeconds * 1000
  let n = 0
  for (const b of buckets) if (b.t + stepMs > view.t0 && b.t < view.t1) n += b.count
  return n
}

export interface StreamDataInput {
  query: StreamQueryParams | null
  view: View
  live: boolean
  widthPx: number
  /** Ticks while live (at least once per second); only its chunk index reaches a cache key decision. */
  nowMs: number
}

export interface LaneData {
  lane: string
  total: number
  pinned: boolean
  buckets: DensityBucket[]
  events: StreamEvent[]
  mode: 'density' | 'events'
  status: LaneState | null
}

export interface StreamData {
  step: number
  lanes: LaneData[]
  other: { total: number; values: number; buckets: DensityBucket[] } | null
  events: StreamEvent[]
  visibleTotal: number
  eventsMode: boolean
  loading: boolean
  error: Error | null
  failedChunks: number[]
  retry(): void
  connected: boolean
  laneStatus: Map<string, LaneState>
}

export function useStreamData({ query, view, live, widthPx, nowMs }: StreamDataInput): StreamData {
  const qc = useQueryClient()
  const id = query ? streamQueryId(query) : ''
  const step = chooseStreamStep(view.t1 - view.t0, widthPx)
  const chunkStarts = query ? streamChunks(view.t0, view.t1, step, nowMs) : []
  const newest = chunkStartFor(nowMs, step)

  // ---- density chunks ----------------------------------------------------------
  const densityResults = useQueries({
    queries: chunkStarts.map(start => ({
      queryKey: densityChunkKey(id, step, start),
      queryFn: async ({ signal }: { signal: AbortSignal }): Promise<DensityChunk> => {
        const fetchedAtMs = Date.now()
        const response = await streamTimelineApi.density(query!, start, chunkEndFor(start, step, fetchedAtMs), step, signal)
        return { response, fetchedAtMs }
      },
      staleTime: start === newest ? 0 : Infinity,
      gcTime: 10 * 60_000,
      retry: false,
      enabled: query !== null,
    })),
  })

  // ---- live buffer + lane status --------------------------------------------------
  const liveRef = useRef<StreamEvent[]>([])
  const [liveVersion, setLiveVersion] = useState(0)
  const [laneStatus, setLaneStatus] = useState<Map<string, LaneState>>(new Map())
  useEffect(() => {
    liveRef.current = []
    setLaneStatus(new Map())
    setLiveVersion(v => v + 1)
  }, [id])

  const densityChunks = densityResults.map(r => r.data).filter((d): d is DensityChunk => d != null)
  const densityStamp = densityResults.map(r => `${r.dataUpdatedAt}:${r.errorUpdatedAt}`).join(',')
  const merged = useMemo(
    () => mergeDensity(densityChunks, liveRef.current, step, query?.colourBy != null),
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [densityStamp, liveVersion, step, query?.colourBy])

  const laneTotals = new Map<string, number>()
  let visibleTotal = 0
  for (const [lane, l] of merged.lanes) {
    const n = totalInView(l.buckets, view, step)
    laneTotals.set(lane, n)
    visibleTotal += n
  }
  const otherTotal = merged.other ? totalInView(merged.other.buckets, view, step) : 0
  visibleTotal += otherTotal

  // ---- events chunks ---------------------------------------------------------------
  const wasEventsRef = useRef(false)
  const densityLoaded = densityResults.length > 0 && densityResults.every(r => r.data || r.error)
  const eventsWanted = query !== null && densityLoaded && wantsEvents(visibleTotal, wasEventsRef.current, live)
  const eventStarts = eventsWanted ? chunkStarts.filter(s => s + chunkWidthMs(step) > view.t0 && s < view.t1) : []
  const eventsResults = useQueries({
    queries: eventStarts.map(start => ({
      queryKey: eventsChunkKey(id, step, start),
      queryFn: async ({ signal }: { signal: AbortSignal }): Promise<EventsChunk> => {
        const fetchedAtMs = Date.now()
        const end = chunkEndFor(start, step, fetchedAtMs)
        const all: StreamEvent[] = []
        let cursor: string | null = null
        for (let page = 0; page < MAX_EVENT_PAGES; page++) {
          const res = await streamTimelineApi.events(query!, start, end, { limit: 2000, cursor }, signal)
          all.push(...res.events)
          if (!res.hasMore) return { events: all, truncated: false, fetchedAtMs }
          cursor = res.cursor
        }
        return { events: all, truncated: true, fetchedAtMs }
      },
      staleTime: start === newest ? 0 : Infinity,
      gcTime: 10 * 60_000,
      retry: false,
    })),
  })
  const eventsReady = eventsWanted && eventsResults.length > 0
    && eventsResults.every(r => r.data && !r.data.truncated && !r.error)
  wasEventsRef.current = eventsReady
  const eventsStamp = eventsResults.map(r => `${r.dataUpdatedAt}:${r.errorUpdatedAt}`).join(',')
  const events = useMemo(() => {
    if (!eventsReady) return []
    const lists = eventsResults.map(r => r.data?.events ?? [])
    return mergeEvents([...lists, liveRef.current]).filter(e => {
      const t = eventTime(e)
      return t >= view.t0 && t < view.t1
    })
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [eventsStamp, eventsReady, liveVersion, view.t0, view.t1])

  // ---- follow --------------------------------------------------------------------------
  const refetchGap = useCallback(() => {
    if (!query) return
    let loadedUpTo = -Infinity
    for (const [key, data] of qc.getQueriesData<DensityChunk>({ queryKey: ['stream', 'density', id, step] })) {
      if (data) loadedUpTo = Math.max(loadedUpTo, Math.min(data.fetchedAtMs, (key[4] as number) + chunkWidthMs(step)))
    }
    const from = Number.isFinite(loadedUpTo) ? chunkStartFor(loadedUpTo - 1, step) : newest
    const predicate = (q: { queryKey: readonly unknown[] }) =>
      q.queryKey[2] === id && q.queryKey[3] === step && (q.queryKey[4] as number) >= from
    void qc.invalidateQueries({ queryKey: ['stream', 'density'], predicate })
    void qc.invalidateQueries({ queryKey: ['stream', 'events'], predicate })
  }, [qc, query, id, step, newest])

  const { connected } = useStreamFollow(live && query ? streamTimelineApi.followUrl(query) : null, {
    onEvent: e => {
      const buf = liveRef.current
      buf.push(e)
      if (buf.length > LIVE_BUFFER_MAX) buf.splice(0, buf.length - LIVE_BUFFER_MAX)
      setLiveVersion(v => v + 1)
    },
    onLaneStatus: (s: LaneStatusEvent) => setLaneStatus(prev => new Map(prev).set(s.topic, s.state)),
    onReconnect: refetchGap,
  })

  // ---- recovery: refetch errored chunks when the catalog answers again -----------------
  useEffect(() => {
    let wasAvailable = streamStatusStore.state.available
    const sub = streamStatusStore.subscribe(() => {
      const available = streamStatusStore.state.available
      if (available && !wasAvailable) {
        void qc.refetchQueries({ queryKey: ['stream'], type: 'active', predicate: q => q.state.status === 'error' }, { cancelRefetch: false })
      }
      wasAvailable = available
    })
    return () => sub.unsubscribe()
  }, [qc])

  // ---- lanes ---------------------------------------------------------------------------
  const lanes: LaneData[] = [...merged.lanes].map(([lane, l]) => {
    const total = laneTotals.get(lane) ?? 0
    const laneEvents = eventsReady ? events.filter(e => e.lane === lane) : []
    return {
      lane, total, pinned: l.pinned, buckets: l.buckets, events: laneEvents,
      mode: laneMode(total, widthPx, eventsWanted, eventsReady),
      status: query?.lanesBy === 'topic' ? laneStatus.get(lane) ?? null : null,
    }
  }).sort((a, b) => Number(b.pinned) - Number(a.pinned) || b.total - a.total || a.lane.localeCompare(b.lane))

  const failed = [...densityResults.map((r, i) => (r.error ? chunkStarts[i] : null)),
    ...eventsResults.map((r, i) => (r.error ? eventStarts[i] : null))].filter((s): s is number => s !== null)
  const firstError = (densityResults.find(r => r.error)?.error ?? eventsResults.find(r => r.error)?.error ?? null) as Error | null

  const retry = useCallback(() => {
    void qc.refetchQueries({ queryKey: ['stream'], type: 'active', predicate: q => q.state.status === 'error' }, { cancelRefetch: false })
  }, [qc])

  return {
    step,
    lanes,
    other: merged.other ? { total: otherTotal, values: merged.other.values, buckets: merged.other.buckets } : null,
    events,
    visibleTotal,
    eventsMode: eventsReady,
    loading: densityResults.some(r => r.isLoading) || eventsResults.some(r => r.isLoading),
    error: firstError,
    failedChunks: [...new Set(failed)],
    retry,
    connected,
    laneStatus,
  }
}
```

- [ ] **Step 5: Run the tests.**
Run: `pnpm exec vitest run src/hooks/useStreamFollow.test.tsx src/hooks/useStreamData.test.tsx && pnpm exec tsc --noEmit`
Expected: PASS.

- [ ] **Step 6: Commit.**
```bash
git add ui/src/hooks/useStreamFollow.ts ui/src/hooks/useStreamFollow.test.tsx ui/src/hooks/useStreamData.ts ui/src/hooks/useStreamData.test.tsx
git commit -m "Stream timeline UI: chunked density/events data, multiplexed follow, gap and recovery refetch

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---
### Task 5: The canvas port: `streamDraw.ts`, `StreamCanvas.tsx`, `StreamLanes.tsx`, `stream.css`

**Files:**
- Create: `ui/src/components/stream/streamDraw.ts`, `ui/src/components/stream/StreamCanvas.tsx`, `ui/src/components/stream/StreamLanes.tsx`, `ui/src/components/stream/stream.css`
- Test: `ui/src/components/stream/streamDraw.test.ts`, `ui/src/components/stream/StreamCanvas.test.tsx`

**Interfaces:**
- Consumes: `AXIS_H`, `BIN_PX`, `View`, `SpanLimits`, `TraceStep`, `xAt`, `timeAt`, `msPerPx`, `zoomView`, `panView`, `wheelFactor`, `niceCeil`, `nearestEvent`, `eventKey`, `eventTime` (Task 2); `DensityBucket`, `StreamEvent`, `LaneState`, `NONE_LANE` (Task 1).
- Produces:
  - `streamDraw.ts`: `interface StreamColors { bg; surface; grid; rule; text; muted; faint; accent; error; palette: string[] }`, `readStreamColors(el?)`, `softOf(colour, alpha?)`, `colourIndex(value, n)`, `AXIS_STEPS`, `axisStep(msPerPx)`, `clock(t, precision)`, `duration(ms)`, `rate(count, spanMs)`, `short(n)`, `snap(x, dpr)`, `interface Size { w: number; h: number; dpr: number }`, `drawAxis(ctx, view, size, colors)`, `interface DrawLane { top: number; height: number; colour: string; buckets: DensityBucket[]; events: StreamEvent[]; colourOf(value: string | null): string; isDimmed(e: StreamEvent): boolean }`, `drawLaneDensity(ctx, lane, view, size, stepMs, colors, compact): number` (returns the scale), `drawLaneMarkers(ctx, lane, view, size)`, `drawLaneMessage(ctx, lane, size, text, colour)`, `drawTrace(ctx, points, colors)`, `drawSelection(ctx, x, y, colors)`, `drawCrosshair(octx, x, size, colors)`, `drawBrush(octx, x0, x1, view, size, colors)`.
  - `StreamCanvas.tsx`: `interface CanvasLane { key: string; label: string; colour: string; mode: 'density' | 'events'; buckets: DensityBucket[]; events: StreamEvent[]; message: string | null }`, `interface StreamCanvasProps { lanes; view; live; stepSeconds; laneHeight; scrollTop; limits; compact; selectedKey; trace; isDimmed; colourOfValue; onView(v, how: { remember: boolean; unpin: boolean }); onSelect(e: StreamEvent | null) }`, `export function StreamCanvas(props)`. DOM contract for e2e: `data-testid="stream-canvas"` with `data-view-from`, `data-view-to` (epoch ms), `data-step`, `data-mode` (`events` | `density` | `mixed`), `data-lane-height`, `data-lanes`.
  - `StreamLanes.tsx`: `interface GutterLane { key: string; label: string; colour: string; total: number; spanMs: number; pinned: boolean; status: LaneState | null; error: boolean; isOther: boolean; otherValues: number }`, `export function StreamLanes(props: { lanes: GutterLane[]; laneHeight: number; scrollTop: number; onScroll(top: number): void; palette: string[]; onColour(lane: string, colour: string | null): void; onPin(lane: string): void; onHide(lane: string): void; onReorder(lane: string, before: string | null): void; onRetry(): void })`. Rows have `data-testid="stream-lane-<key>"`.

How the port maps (every function below is complete; the cited ranges are in `streamview-src/index.html`):

| Ported unit | StreamView source | Changes |
|---|---|---|
| `readStreamColors` | 688–695 (`readColors`) | Joxette tokens (`--surface-paper`, `--rule`, `--ink-*`, `--accent`, `--chart-cat-1..10`) |
| `softOf` | 800–806 | accepts `#rgb`, `#rrggbb`, `rgb()`; falls back to `color-mix` |
| `short`, `clock`, `duration`, `rate` | 810–832 | `clock` uses the local zone through `Date` |
| `AXIS_STEPS`, `axisStep`, `drawAxis` | 968–980 | unchanged logic; token colours |
| `drawLaneDensity` | 1040–1085 | bars from server buckets (one per step, not per 4 px); stacked by colour share instead of the failure overlay; square-root scale and `max N/s` label kept; no animated rescale |
| `drawLaneMarkers` | 1087–1097 | colour from `colourBy`; dimmed events at 25 % alpha (the old highlight predicate) |
| `drawTrace`, `drawSelection` | 1164–1187 | lane centres by lane key instead of channel index |
| `drawCrosshair` | 1154–1162 | — |
| `drawBrush` | 1189–1204 | accent from tokens |
| canvas setup, `resize` | 684–687, 938–949 | `ResizeObserver`; DPR transform |
| frame loop / live follow | 3061–3083, 888–905 | the view advances by whole device pixels; holds while the pointer is over the stage |
| hover tooltip | 1206–1284 | event: lane · time; density: lane · time · count in step |
| pointer, wheel, dblclick | 1820–1876 | drag pans (the spec's "drag to pan"); **shift**-drag selects a range (StreamView has these the other way round) |
| lane rows, colour menu, pin | 2299–2330, 2383–2438 | React; hide button added; one region (pinned lanes are ordered first instead of a separate sticky region) |
| drag reorder | 2459–2517 | pointer events on the row; drop line; no auto-scroll |
| CSS | 21–360 | tokens instead of StreamView's palette; Joxette fonts |

- [ ] **Step 1: Write the failing tests.** `ui/src/components/stream/streamDraw.test.ts`:
```ts
// @vitest-environment jsdom
import { describe, expect, it } from 'vitest'
import { axisStep, clock, colourIndex, drawLaneDensity, duration, rate, short, softOf, type StreamColors } from './streamDraw'

const colors: StreamColors = {
  bg: '#ffffff', surface: '#f9fafb', grid: '#e5e7eb', rule: '#d1d5db', text: '#030712', muted: '#4b5563', faint: '#9ca3af',
  accent: '#166df8', error: '#dc2626', palette: ['#3182ce', '#38a169', '#d69e2e'],
}

/** Records fill colours and rect heights per fill. */
function recordingContext() {
  const fills: { style: string; rects: number[][] }[] = []
  let pending: number[][] = []
  const ctx = {
    fillStyle: '', strokeStyle: '', lineWidth: 1, font: '', textAlign: 'left', textBaseline: 'top', globalAlpha: 1,
    beginPath: () => { pending = [] },
    rect: (x: number, y: number, w: number, h: number) => { pending.push([x, y, w, h]) },
    fill: () => { fills.push({ style: String(ctx.fillStyle), rects: pending }) },
    fillRect: () => {}, fillText: () => {}, moveTo: () => {}, lineTo: () => {}, stroke: () => {}, arc: () => {},
    save: () => {}, restore: () => {}, clip: () => {},
  }
  return { ctx: ctx as unknown as CanvasRenderingContext2D, fills }
}

describe('formatting (index.html 810-832)', () => {
  it('formats durations, rates and short numbers', () => {
    expect(duration(1500)).toBe('1.5 s')
    expect(duration(90_000)).toBe('1.5 min')
    expect(duration(7_200_000)).toBe('2.0 h')
    expect(rate(30, 60_000)).toBe('30.0/min')
    expect(rate(120, 60_000)).toBe('2.0/s')
    expect(short(300_809)).toBe('300.8K')
  })
  it('prints local clock times at three precisions', () => {
    const t = new Date(2026, 11, 6, 9, 5, 7, 42).getTime()
    expect(clock(t, 'minute')).toBe('09:05')
    expect(clock(t, 'second')).toBe('09:05:07')
    expect(clock(t, 'milli')).toBe('09:05:07.042')
  })
  it('picks axis steps at least 110 px apart', () => {
    expect(axisStep(1)).toBe(200)
    expect(axisStep(1000)).toBe(120_000)
  })
})

describe('colour', () => {
  it('softens hex and rgb colours', () => {
    expect(softOf('#3182ce')).toBe('rgba(49, 130, 206, 0.42)')
    expect(softOf('#fff', 0.5)).toBe('rgba(255, 255, 255, 0.5)')
    expect(softOf('rgb(1, 2, 3)')).toBe('rgba(1, 2, 3, 0.42)')
    expect(softOf('var(--x)')).toBe('color-mix(in srgb, var(--x) 42%, transparent)')
  })
  it('gives a value the same palette slot every time', () => {
    expect(colourIndex('OrderCreated', 10)).toBe(colourIndex('OrderCreated', 10))
    expect(colourIndex('a', 3)).toBeGreaterThanOrEqual(0)
  })
})

describe('drawLaneDensity (index.html 1040-1085)', () => {
  it('stacks each bar by colour share on a square-root scale', () => {
    const { ctx, fills } = recordingContext()
    const view = { t0: 0, t1: 100_000 }
    const scale = drawLaneDensity(ctx, {
      top: 28, height: 44, colour: '#3182ce', events: [], isDimmed: () => false,
      colourOf: v => (v === 'x' ? '#38a169' : '#d69e2e'),
      buckets: [{ t: 0, count: 4, byColour: { x: 3, y: 1 } }, { t: 10_000, count: 1, byColour: {} }],
    }, view, { w: 1000, h: 400, dpr: 1 }, 10_000, colors, false)
    expect(scale).toBe(5)                                   // niceCeil(4)
    const room = 44 - 16
    const tall = Math.sqrt(4 / 5) * room
    const green = fills.find(f => f.style === softOf('#38a169'))!
    const amber = fills.find(f => f.style === softOf('#d69e2e'))!
    expect(green.rects[0][3]).toBeCloseTo(tall * 0.75)
    expect(amber.rects[0][3]).toBeCloseTo(tall * 0.25)
    const plain = fills.find(f => f.style === softOf('#3182ce'))!
    expect(plain.rects).toHaveLength(1)                    // the bucket without colours uses the lane colour
    expect(plain.rects[0][2]).toBe(99)                     // 10 s at 100 ms/px, minus the 1 px gap
  })
})
```
`ui/src/components/stream/StreamCanvas.test.tsx`:
```tsx
// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { fireEvent, render, screen } from '@testing-library/react'
import { StreamCanvas, type CanvasLane } from './StreamCanvas'
import type { StreamEvent } from '../../api/streamTimeline'

const ev = (offset: number, t: number): StreamEvent => ({
  topic: 'orders', partition: 0, offset, timestamp: new Date(t).toISOString(), recordedAt: new Date(t).toISOString(),
  key: null, messageType: null, lane: '0', colour: null, entity: null, preview: null,
})

const lanes: CanvasLane[] = [
  { key: '0', label: 'partition 0', colour: '#3182ce', mode: 'events', buckets: [], events: [ev(1, 500), ev(2, 900)], message: null },
  { key: '1', label: 'partition 1', colour: '#38a169', mode: 'density', buckets: [{ t: 0, count: 3, byColour: {} }], events: [], message: null },
]

beforeEach(() => {
  vi.stubGlobal('ResizeObserver', class { observe() {} disconnect() {} })
  vi.spyOn(HTMLElement.prototype, 'getBoundingClientRect').mockReturnValue(
    { x: 0, y: 0, left: 0, top: 0, width: 1000, height: 400, right: 1000, bottom: 400, toJSON: () => ({}) } as DOMRect)
})
afterEach(() => {
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
})

function setup(live = false) {
  const onView = vi.fn()
  const onSelect = vi.fn()
  render(<StreamCanvas lanes={lanes} view={{ t0: 0, t1: 1000 }} live={live} stepSeconds={1} laneHeight={44} scrollTop={0}
    limits={{ minMs: 100, maxMs: 1e9 }} compact={false} selectedKey={null} trace={[]} isDimmed={() => false}
    colourOfValue={() => '#000000'} onView={onView} onSelect={onSelect} />)
  return { onView, onSelect, canvas: screen.getByTestId('stream-canvas') }
}

describe('StreamCanvas interactions (index.html 1820-1876)', () => {
  it('exposes the view and modes for tests', () => {
    const { canvas } = setup()
    expect(canvas.dataset.viewFrom).toBe('0')
    expect(canvas.dataset.viewTo).toBe('1000')
    expect(canvas.dataset.mode).toBe('mixed')
    expect(canvas.dataset.laneHeight).toBe('44')
  })
  it('zooms around the cursor on wheel', () => {
    const { onView, canvas } = setup()
    fireEvent.wheel(canvas, { deltaY: -500, clientX: 250, clientY: 100 })
    const [v, how] = onView.mock.calls[0]
    expect(v.t1 - v.t0).toBeLessThan(1000)
    expect(v.t0 + (250 / 1000) * (v.t1 - v.t0)).toBeCloseTo(250)
    expect(how).toEqual({ remember: false, unpin: false })
  })
  it('pans on drag', () => {
    const { onView, canvas } = setup()
    fireEvent.pointerDown(canvas, { clientX: 500, clientY: 100, button: 0, pointerId: 1 })
    fireEvent.pointerMove(canvas, { clientX: 400, clientY: 100, pointerId: 1 })
    fireEvent.pointerUp(canvas, { clientX: 400, clientY: 100, pointerId: 1 })
    expect(onView).toHaveBeenLastCalledWith({ t0: 100, t1: 1100 }, { remember: false, unpin: true })
  })
  it('unpins a live view on drag and keeps its span', () => {
    const { onView, canvas } = setup(true)
    fireEvent.pointerDown(canvas, { clientX: 500, clientY: 100, button: 0, pointerId: 1 })
    fireEvent.pointerMove(canvas, { clientX: 400, clientY: 100, pointerId: 1 })
    const [v, how] = onView.mock.calls.at(-1)!
    expect(v.t1 - v.t0).toBeCloseTo(1000)
    expect(how.unpin).toBe(true)
  })
  it('zooms to a shift-dragged range and remembers the old view for Back', () => {
    const { onView, canvas } = setup()
    fireEvent.pointerDown(canvas, { clientX: 200, clientY: 100, button: 0, shiftKey: true, pointerId: 1 })
    fireEvent.pointerMove(canvas, { clientX: 600, clientY: 100, pointerId: 1 })
    fireEvent.pointerUp(canvas, { clientX: 600, clientY: 100, pointerId: 1 })
    expect(onView).toHaveBeenLastCalledWith({ t0: 200, t1: 600 }, { remember: true, unpin: true })
  })
  it('selects the event under a click in an events lane', () => {
    const { onSelect, canvas } = setup()
    const y = 28 + 22   // AXIS_H + half the first lane
    fireEvent.pointerDown(canvas, { clientX: 502, clientY: y, button: 0, pointerId: 1 })
    fireEvent.pointerUp(canvas, { clientX: 502, clientY: y, pointerId: 1 })
    expect(onSelect).toHaveBeenCalledWith(expect.objectContaining({ offset: 1 }))
    fireEvent.pointerDown(canvas, { clientX: 700, clientY: y, button: 0, pointerId: 1 })
    fireEvent.pointerUp(canvas, { clientX: 700, clientY: y, pointerId: 1 })
    expect(onSelect).toHaveBeenLastCalledWith(null)
  })
})
```
- [ ] **Step 2: Run them; they fail.**
Run: `pnpm exec vitest run src/components/stream/streamDraw.test.ts src/components/stream/StreamCanvas.test.tsx`
Expected: FAIL — `Failed to resolve import "./streamDraw"` / `"./StreamCanvas"`.

- [ ] **Step 3: Write `streamDraw.ts`.** `ui/src/components/stream/streamDraw.ts`:
```ts
// Adapted from event-catalog/streamview (server/ui/index.html at 959269664357cc957e9755136abe45b34ce01737),
// Copyright 2026 EventCatalog Ltd, Apache License 2.0 — see ./LICENSE and ./NOTICE.
// Modified for Joxette: Joxette tokens; density bars come from server buckets and stack by colour share.
import type { DensityBucket, StreamEvent } from '../../api/streamTimeline'
import { AXIS_H, msPerPx, niceCeil, xAt, type View } from './streamLayout'

const MINUTE = 60_000
const HOUR = 3_600_000

export interface StreamColors {
  bg: string; surface: string; grid: string; rule: string; text: string; muted: string; faint: string
  accent: string; error: string; palette: string[]
}

/** index.html 688-695: the colours come from the styles, so both themes have one source. */
export function readStreamColors(el: Element = document.documentElement): StreamColors {
  const style = getComputedStyle(el)
  const css = (name: string, fallback: string) => style.getPropertyValue(name).trim() || fallback
  return {
    bg: css('--surface-paper', '#ffffff'),
    surface: css('--surface-raised', '#f9fafb'),
    grid: css('--rule', '#e5e7eb'),
    rule: css('--rule-strong', '#d1d5db'),
    text: css('--ink-primary', '#030712'),
    muted: css('--ink-secondary', '#4b5563'),
    faint: css('--ink-tertiary', '#9ca3af'),
    accent: css('--accent', '#166df8'),
    error: css('--signal-error', '#dc2626'),
    palette: Array.from({ length: 10 }, (_, i) => css(`--chart-cat-${i + 1}`, '#3182ce')),
  }
}

const softShades = new Map<string, string>()
/** index.html 800-806: the bar body is the lane colour at 42 %. */
export function softOf(colour: string, alpha = 0.42): string {
  const cacheKey = `${colour}|${alpha}`
  const hit = softShades.get(cacheKey)
  if (hit) return hit
  let out: string
  const hex = /^#([0-9a-f]{3}|[0-9a-f]{6})$/i.exec(colour)
  const rgb = /^rgba?\(\s*(\d+)\s*,\s*(\d+)\s*,\s*(\d+)/i.exec(colour)
  if (hex) {
    const h = hex[1].length === 3 ? hex[1].split('').map(c => c + c).join('') : hex[1]
    const n = parseInt(h, 16)
    out = `rgba(${n >> 16}, ${(n >> 8) & 255}, ${n & 255}, ${alpha})`
  } else if (rgb) {
    out = `rgba(${rgb[1]}, ${rgb[2]}, ${rgb[3]}, ${alpha})`
  } else {
    out = `color-mix(in srgb, ${colour} ${Math.round(alpha * 100)}%, transparent)`
  }
  softShades.set(cacheKey, out)
  return out
}

/** A stable palette slot for a dimension value (FNV-1a), so colours do not move between chunks. */
export function colourIndex(value: string, n: number): number {
  let h = 0x811c9dc5
  for (let i = 0; i < value.length; i++) {
    h ^= value.charCodeAt(i)
    h = Math.imul(h, 0x01000193)
  }
  return (h >>> 0) % Math.max(1, n)
}

// ---- formatting (index.html 810-832) ------------------------------------------------------
const NUMBER = new Intl.NumberFormat('en-US')
const COMPACT = new Intl.NumberFormat('en-US', { notation: 'compact', maximumFractionDigits: 1 })
const int = (n: number) => NUMBER.format(Math.round(n))
export const short = (n: number): string => (n < 1000 ? int(n) : COMPACT.format(n))
const pad = (n: number, width = 2) => String(n).padStart(width, '0')

export function clock(t: number, precision: 'minute' | 'second' | 'milli'): string {
  const d = new Date(t)
  const base = `${pad(d.getHours())}:${pad(d.getMinutes())}`
  if (precision === 'minute') return base
  const seconds = `${base}:${pad(d.getSeconds())}`
  return precision === 'second' ? seconds : `${seconds}.${pad(d.getMilliseconds(), 3)}`
}

export function duration(ms: number): string {
  if (ms >= HOUR) return `${(ms / HOUR).toFixed(ms >= 10 * HOUR ? 0 : 1)} h`
  if (ms >= MINUTE) return `${(ms / MINUTE).toFixed(ms >= 10 * MINUTE ? 0 : 1)} min`
  if (ms >= 1000) return `${(ms / 1000).toFixed(ms >= 10_000 ? 0 : 1)} s`
  return `${ms.toFixed(ms >= 10 ? 0 : 1)} ms`
}

export function rate(count: number, spanMs: number): string {
  const perSecond = count / (spanMs / 1000)
  if (perSecond >= 100) return `${int(perSecond)}/s`
  if (perSecond >= 1) return `${perSecond.toFixed(1)}/s`
  return `${(perSecond * 60).toFixed(1)}/min`
}

/** index.html 951: the nearest whole device pixel keeps lines sharp while a live view moves. */
export const snap = (x: number, dpr: number): number => Math.round(x * dpr) / dpr

export interface Size { w: number; h: number; dpr: number }

// ---- axis (index.html 968-980) -------------------------------------------------------------
export const AXIS_STEPS = [1, 2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000, 5000, 10_000, 30_000, MINUTE, 2 * MINUTE,
  5 * MINUTE, 10 * MINUTE, 30 * MINUTE, HOUR, 2 * HOUR, 4 * HOUR, 12 * HOUR, 24 * HOUR, 7 * 24 * HOUR]

export const axisStep = (perPx: number): number => AXIS_STEPS.find(s => s / perPx >= 110) ?? AXIS_STEPS[AXIS_STEPS.length - 1]

export function drawAxis(ctx: CanvasRenderingContext2D, view: View, size: Size, colors: StreamColors, font: string): void {
  const perPx = msPerPx(view, size.w)
  const step = axisStep(perPx)
  const precision = step >= MINUTE ? 'minute' : step >= 1000 ? 'second' : 'milli'
  const tz = new Date(view.t0).getTimezoneOffset() * -MINUTE     // ticks on round local times
  ctx.font = font
  ctx.textBaseline = 'middle'
  ctx.strokeStyle = colors.grid
  ctx.fillStyle = colors.faint
  ctx.lineWidth = 1
  ctx.beginPath()
  for (let t = Math.ceil((view.t0 + tz) / step) * step - tz; t <= view.t1; t += step) {
    const x = snap(xAt(t, view, size.w), size.dpr) + 0.5
    ctx.moveTo(x, AXIS_H - 6)
    ctx.lineTo(x, size.h)
    ctx.fillText(step >= 24 * HOUR ? new Date(t).toLocaleDateString(undefined, { month: 'short', day: 'numeric' }) : clock(t, precision), x + 6, AXIS_H / 2)
  }
  ctx.stroke()
  ctx.strokeStyle = colors.rule
  ctx.beginPath()
  ctx.moveTo(0, AXIS_H - 0.5)
  ctx.lineTo(size.w, AXIS_H - 0.5)
  ctx.stroke()
}

// ---- lanes ---------------------------------------------------------------------------------
export interface DrawLane {
  top: number
  height: number
  colour: string
  buckets: DensityBucket[]
  events: StreamEvent[]
  colourOf(value: string | null): string
  isDimmed(e: StreamEvent): boolean
}

/**
 * index.html 1040-1085. One bar per server bucket, square-root scaled to the lane's own nice
 * maximum, stacked bottom-up by colour share (sorted by value so stacks do not reorder between
 * frames), with a bright 1.5 px top edge in the lane colour. Returns the scale (events per bar).
 */
export function drawLaneDensity(ctx: CanvasRenderingContext2D, lane: DrawLane, view: View, size: Size, stepMs: number,
  colors: StreamColors, compact: boolean): number {
  const perPx = msPerPx(view, size.w)
  const visible = lane.buckets.filter(b => b.t + stepMs > view.t0 && b.t < view.t1)
  let peak = 0
  for (const b of visible) peak = Math.max(peak, b.count)
  if (!peak) return 0
  const full = niceCeil(peak)
  const bottom = lane.top + lane.height - 3
  const room = lane.height - (compact ? 7 : 16)
  const width = Math.max(1, stepMs / perPx - 1)
  const byFill = new Map<string, number[][]>()
  const edges: number[][] = []
  const add = (style: string, r: number[]) => {
    const list = byFill.get(style) ?? []
    list.push(r)
    byFill.set(style, list)
  }
  for (const b of visible) {
    const x = snap(xAt(b.t, view, size.w), size.dpr)
    const height = Math.max(1.5, Math.min(room, Math.sqrt(b.count / full) * room))
    const shares = Object.entries(b.byColour).sort(([a], [c]) => a.localeCompare(c))
    if (shares.length === 0) {
      add(softOf(lane.colour), [x, bottom - height, width, height])
    } else {
      let y = bottom
      for (const [value, n] of shares) {
        const h = height * (n / b.count)
        add(softOf(lane.colourOf(value)), [x, y - h, width, h])
        y -= h
      }
    }
    edges.push([x, bottom - height, width, 1.5])
  }
  for (const [style, rects] of byFill) {
    ctx.beginPath()
    for (const [x, y, w, h] of rects) ctx.rect(x, y, w, h)
    ctx.fillStyle = style
    ctx.fill()
  }
  ctx.beginPath()
  for (const [x, y, w, h] of edges) ctx.rect(x, y, w, h)
  ctx.fillStyle = lane.colour
  ctx.fill()
  if (!compact) {
    ctx.fillStyle = colors.faint
    ctx.textAlign = 'right'
    ctx.textBaseline = 'top'
    ctx.fillText(`max ${rate(full, stepMs)}`, size.w - 8, lane.top + 4)
    ctx.textAlign = 'left'
  }
  return full
}

/** index.html 1087-1097: a 2 px mark per event, half the lane tall; dimmed events at 25 %. */
export function drawLaneMarkers(ctx: CanvasRenderingContext2D, lane: DrawLane, view: View, size: Size): void {
  const markH = Math.min(24, Math.round(lane.height * 0.5))
  const y = lane.top + (lane.height - markH) / 2
  for (const e of lane.events) {
    const t = Date.parse(e.timestamp)
    if (t < view.t0 || t >= view.t1) continue
    ctx.globalAlpha = lane.isDimmed(e) ? 0.25 : 1
    ctx.fillStyle = e.colour === null ? lane.colour : lane.colourOf(e.colour)
    ctx.fillRect(snap(xAt(t, view, size.w), size.dpr) - 1, y, 2, markH)
  }
  ctx.globalAlpha = 1
}

/** An inline note in the lane: an error with Retry in the gutter, or "not recording". */
export function drawLaneMessage(ctx: CanvasRenderingContext2D, lane: Pick<DrawLane, 'top' | 'height'>, size: Size, text: string, colour: string): void {
  ctx.fillStyle = colour
  ctx.textAlign = 'right'
  ctx.textBaseline = 'bottom'
  ctx.fillText(text, size.w - 8, lane.top + lane.height - 4)
  ctx.textAlign = 'left'
}

/** index.html 1164-1182: the steps joined by a line, each a ring. */
export function drawTrace(ctx: CanvasRenderingContext2D, points: { x: number; y: number }[], colors: StreamColors): void {
  if (points.length < 2) return
  ctx.strokeStyle = colors.accent
  ctx.lineWidth = 1.5
  ctx.beginPath()
  points.forEach((p, i) => (i ? ctx.lineTo(p.x, p.y) : ctx.moveTo(p.x, p.y)))
  ctx.stroke()
  for (const p of points) {
    ctx.beginPath()
    ctx.arc(p.x, p.y, 3.5, 0, Math.PI * 2)
    ctx.fillStyle = colors.bg
    ctx.fill()
    ctx.stroke()
  }
  ctx.lineWidth = 1
}

/** index.html 1183-1186. */
export function drawSelection(ctx: CanvasRenderingContext2D, x: number, y: number, colors: StreamColors): void {
  ctx.beginPath()
  ctx.arc(x, y, 5, 0, Math.PI * 2)
  ctx.fillStyle = colors.accent
  ctx.fill()
}

/** index.html 1154-1162. */
export function drawCrosshair(octx: CanvasRenderingContext2D, x: number, size: Size, colors: StreamColors): void {
  octx.strokeStyle = colors.faint
  octx.globalAlpha = 0.6
  octx.lineWidth = 1
  octx.beginPath()
  octx.moveTo(x + 0.5, AXIS_H)
  octx.lineTo(x + 0.5, size.h)
  octx.stroke()
  octx.globalAlpha = 1
}

/** index.html 1189-1204: the range being dragged out, with its times and span. */
export function drawBrush(octx: CanvasRenderingContext2D, x0: number, x1: number, view: View, size: Size, colors: StreamColors, font: string): void {
  const left = Math.min(x0, x1)
  const right = Math.max(x0, x1)
  const span = (right - left) * msPerPx(view, size.w)
  octx.fillStyle = softOf(colors.accent, 0.14)
  octx.fillRect(left, AXIS_H, right - left, size.h - AXIS_H)
  octx.strokeStyle = colors.accent
  octx.lineWidth = 1
  octx.beginPath()
  octx.moveTo(Math.round(left) + 0.5, AXIS_H)
  octx.lineTo(Math.round(left) + 0.5, size.h)
  octx.moveTo(Math.round(right) + 0.5, AXIS_H)
  octx.lineTo(Math.round(right) + 0.5, size.h)
  octx.stroke()
  const precision = span >= 10 * MINUTE ? 'minute' : span >= 5000 ? 'second' : 'milli'
  const t0 = view.t0 + left * msPerPx(view, size.w)
  const t1 = view.t0 + right * msPerPx(view, size.w)
  const label = `${clock(t0, precision)} → ${clock(t1, precision)}  ·  ${duration(span)}`
  octx.font = font
  octx.textBaseline = 'middle'
  const width = octx.measureText(label).width + 16
  const x = Math.max(4, Math.min(size.w - width - 4, (left + right) / 2 - width / 2))
  octx.fillStyle = colors.surface
  octx.beginPath()
  octx.roundRect(x + 0.5, AXIS_H + 6.5, width, 22, 5)
  octx.fill()
  octx.stroke()
  octx.fillStyle = colors.text
  octx.fillText(label, x + 8, AXIS_H + 18)
}
```

- [ ] **Step 4: Write `StreamCanvas.tsx`.** `ui/src/components/stream/StreamCanvas.tsx`:
```tsx
// Adapted from event-catalog/streamview (server/ui/index.html at 959269664357cc957e9755136abe45b34ce01737),
// Copyright 2026 EventCatalog Ltd, Apache License 2.0 — see ./LICENSE and ./NOTICE.
// Modified for Joxette: React component over server data; drag pans and shift-drag selects a range.
import { useCallback, useEffect, useRef, useState } from 'react'
import type { DensityBucket, StreamEvent } from '../../api/streamTimeline'
import {
  AXIS_H, eventKey, eventTime, msPerPx, nearestEvent, panView, timeAt, wheelFactor, xAt, zoomView,
  type SpanLimits, type TraceStep, type View,
} from './streamLayout'
import {
  clock, drawAxis, drawBrush, drawCrosshair, drawLaneDensity, drawLaneMarkers, drawLaneMessage, drawSelection, drawTrace,
  duration, readStreamColors, type Size, type StreamColors,
} from './streamDraw'

export interface CanvasLane {
  key: string
  label: string
  colour: string
  mode: 'density' | 'events'
  buckets: DensityBucket[]
  events: StreamEvent[]
  /** An inline note drawn in the lane ("not recording", "could not load"). */
  message: string | null
}

export interface StreamCanvasProps {
  lanes: CanvasLane[]
  view: View
  live: boolean
  stepSeconds: number
  laneHeight: number
  scrollTop: number
  limits: SpanLimits
  compact: boolean
  selectedKey: string | null
  trace: TraceStep[]
  isDimmed: (e: StreamEvent) => boolean
  colourOfValue: (value: string) => string
  onView: (v: View, how: { remember: boolean; unpin: boolean }) => void
  onSelect: (e: StreamEvent | null) => void
}

interface Press { x: number; y: number; view: View; shift: boolean; dragging: boolean }

const MONO = () => getComputedStyle(document.documentElement).getPropertyValue('--font-mono').trim() || 'ui-monospace, monospace'

export function StreamCanvas(props: StreamCanvasProps) {
  const stageRef = useRef<HTMLDivElement>(null)
  const baseRef = useRef<HTMLCanvasElement>(null)
  const overlayRef = useRef<HTMLCanvasElement>(null)
  const tipRef = useRef<HTMLDivElement>(null)
  const [size, setSize] = useState<Size>({ w: 0, h: 0, dpr: 1 })
  const [colors, setColors] = useState<StreamColors>(() => readStreamColors())
  const [hover, setHover] = useState<{ x: number; y: number } | null>(null)
  const [brush, setBrush] = useState<{ x0: number; x1: number } | null>(null)
  const [over, setOver] = useState(false)
  const press = useRef<Press | null>(null)
  const propsRef = useRef(props)
  propsRef.current = props
  const drawnView = useRef<View>(props.view)

  // index.html 938-949: canvas size follows the stage; backing store in device pixels.
  useEffect(() => {
    const stage = stageRef.current
    if (!stage) return
    const measure = () => {
      const box = stage.getBoundingClientRect()
      setSize({ w: Math.max(50, Math.floor(box.width)), h: Math.max(50, Math.floor(box.height)), dpr: window.devicePixelRatio || 1 })
    }
    measure()
    const ro = new ResizeObserver(measure)
    ro.observe(stage)
    return () => ro.disconnect()
  }, [])

  // Theme: re-read token colours when <html> class / data-theme or the OS scheme changes.
  useEffect(() => {
    const reread = () => setColors(readStreamColors())
    const mo = new MutationObserver(reread)
    mo.observe(document.documentElement, { attributes: true, attributeFilter: ['class', 'data-theme'] })
    const mq = window.matchMedia?.('(prefers-color-scheme: dark)')
    mq?.addEventListener?.('change', reread)
    return () => {
      mo.disconnect()
      mq?.removeEventListener?.('change', reread)
    }
  }, [])

  useEffect(() => {
    for (const c of [baseRef.current, overlayRef.current]) {
      if (!c) continue
      c.width = size.w * size.dpr
      c.height = size.h * size.dpr
      c.getContext('2d')?.setTransform(size.dpr, 0, 0, size.dpr, 0, 0)
    }
  }, [size])

  /** index.html 3061-3071: a live view advances by whole device pixels; it holds while the pointer is over it. */
  const currentView = useCallback((): View => {
    const p = propsRef.current
    if (!p.live || over) return p.view
    const span = p.view.t1 - p.view.t0
    const pixel = span / Math.max(1, Math.round(size.w * size.dpr))
    const t0 = Math.floor((Date.now() - span) / pixel) * pixel
    return { t0, t1: t0 + span }
  }, [over, size])

  const laneTop = useCallback((i: number) => AXIS_H + i * propsRef.current.laneHeight - propsRef.current.scrollTop, [])

  // ---- base layer (index.html 987-1140) ----------------------------------------------------
  const draw = useCallback(() => {
    const ctx = baseRef.current?.getContext('2d')
    const p = propsRef.current
    const view = currentView()
    drawnView.current = view
    if (!ctx || size.w === 0) return
    const font = `11px ${MONO()}`
    ctx.fillStyle = colors.bg
    ctx.fillRect(0, 0, size.w, size.h)
    drawAxis(ctx, view, size, colors, font)
    ctx.save()
    ctx.beginPath()
    ctx.rect(0, AXIS_H, size.w, size.h - AXIS_H)
    ctx.clip()
    ctx.font = `10px ${MONO()}`
    const centre = new Map<string, number>()
    p.lanes.forEach((lane, i) => {
      const top = laneTop(i)
      centre.set(lane.key, top + p.laneHeight / 2)
      if (top + p.laneHeight <= AXIS_H || top >= size.h) return
      ctx.fillStyle = colors.grid
      ctx.fillRect(0, top + p.laneHeight - 1, size.w, 1)
      const drawLane = {
        top, height: p.laneHeight, colour: lane.colour, buckets: lane.buckets, events: lane.events,
        colourOf: (v: string | null) => (v === null ? lane.colour : p.colourOfValue(v)), isDimmed: p.isDimmed,
      }
      if (lane.mode === 'events') drawLaneMarkers(ctx, drawLane, view, size)
      else drawLaneDensity(ctx, drawLane, view, size, p.stepSeconds * 1000, colors, p.compact)
      if (lane.message) drawLaneMessage(ctx, drawLane, size, lane.message, colors.error)
    })
    const points = p.trace
      .filter(s => centre.has(s.event.lane))
      .map(s => ({ x: xAt(s.t, view, size.w), y: centre.get(s.event.lane)! }))
    drawTrace(ctx, points, colors)
    if (p.selectedKey) {
      for (const lane of p.lanes) {
        const e = lane.events.find(ev => eventKey(ev) === p.selectedKey)
        if (e) drawSelection(ctx, xAt(eventTime(e), view, size.w), centre.get(lane.key)!, colors)
      }
    }
    ctx.restore()
  }, [colors, currentView, laneTop, size])

  // ---- overlay (index.html 1154-1162, 1189-1204, 1206-1284) ------------------------------------
  const laneAt = useCallback((y: number) => {
    const p = propsRef.current
    if (y < AXIS_H) return -1
    const i = Math.floor((y - AXIS_H + p.scrollTop) / p.laneHeight)
    return i >= 0 && i < p.lanes.length ? i : -1
  }, [])

  const pickAt = useCallback((x: number, y: number): StreamEvent | null => {
    const p = propsRef.current
    const i = laneAt(y)
    if (i < 0 || p.lanes[i].mode !== 'events') return null
    const view = drawnView.current
    return nearestEvent(p.lanes[i].events, timeAt(x, view, size.w), 6 * msPerPx(view, size.w))
  }, [laneAt, size.w])

  const drawOverlay = useCallback(() => {
    const octx = overlayRef.current?.getContext('2d')
    const tip = tipRef.current
    const view = drawnView.current
    if (octx) {
      octx.clearRect(0, 0, size.w, size.h)
      if (brush) drawBrush(octx, brush.x0, brush.x1, view, size, colors, `11.5px ${MONO()}`)
      if (hover && !press.current?.dragging) drawCrosshair(octx, hover.x, size, colors)
    }
    if (!tip) return
    const i = hover ? laneAt(hover.y) : -1
    if (!hover || i < 0 || press.current?.dragging) {
      tip.style.display = 'none'
      return
    }
    const p = propsRef.current
    const lane = p.lanes[i]
    let text: string | null
    if (lane.mode === 'events') {
      const e = pickAt(hover.x, hover.y)
      text = e ? `${lane.label} · ${clock(eventTime(e), 'milli')}${e.messageType ? ` · ${e.messageType}` : ''}` : null
    } else {
      const stepMs = p.stepSeconds * 1000
      const t = timeAt(hover.x, view, size.w)
      const b = lane.buckets.find(x => t >= x.t && t < x.t + stepMs)
      text = `${lane.label} · ${clock(t, msPerPx(view, size.w) >= 1000 ? 'second' : 'milli')} · ${b?.count ?? 0} events in ${duration(stepMs)}`
    }
    if (!text) {
      tip.style.display = 'none'
      return
    }
    tip.textContent = text
    tip.style.display = 'block'
    const y = Math.max(AXIS_H + 2, hover.y - 34)
    tip.style.transform = hover.x > size.w * 0.6
      ? `translate(${hover.x - 12}px, ${y}px) translateX(-100%)`
      : `translate(${hover.x + 12}px, ${y}px)`
  }, [brush, colors, hover, laneAt, pickAt, size])

  // Draw whenever inputs change; while live and not held, keep a frame loop running.
  useEffect(() => {
    draw()
    drawOverlay()
    if (!props.live || over) return
    let raf = 0
    const tick = () => {
      draw()
      drawOverlay()
      raf = requestAnimationFrame(tick)
    }
    raf = requestAnimationFrame(tick)
    return () => cancelAnimationFrame(raf)
  }, [draw, drawOverlay, props, over])

  // ---- pointer and wheel (index.html 1820-1876) ------------------------------------------------
  const at = (e: { clientX: number; clientY: number }) => {
    const box = baseRef.current!.getBoundingClientRect()
    return { x: e.clientX - box.left, y: e.clientY - box.top }
  }

  useEffect(() => {
    const canvas = baseRef.current
    if (!canvas) return
    const onWheel = (e: WheelEvent) => {
      e.preventDefault()
      const p = propsRef.current
      const view = drawnView.current
      const { x } = at(e)
      if (Math.abs(e.deltaX) > Math.abs(e.deltaY)) {
        p.onView(panView(view, e.deltaX, size.w), { remember: false, unpin: true })
        return
      }
      const z = zoomView(view, wheelFactor(e.deltaY), p.live ? size.w : x, size.w, p.limits)
      p.onView(p.live ? { t0: view.t1 - (z.t1 - z.t0), t1: view.t1 } : z, { remember: false, unpin: false })
    }
    canvas.addEventListener('wheel', onWheel, { passive: false })
    return () => canvas.removeEventListener('wheel', onWheel)
  }, [size.w])

  const onPointerDown = (e: React.PointerEvent<HTMLCanvasElement>) => {
    if (e.button !== 0 || e.ctrlKey) return
    const { x, y } = at(e)
    press.current = { x, y, view: drawnView.current, shift: e.shiftKey, dragging: false }
    try {
      e.currentTarget.setPointerCapture(e.pointerId)
    } catch {
      // pointer already gone
    }
  }

  const onPointerMove = (e: React.PointerEvent<HTMLCanvasElement>) => {
    const point = at(e)
    setHover(point)
    const pr = press.current
    if (!pr) return
    if (!pr.dragging && Math.abs(point.x - pr.x) <= 3) return
    pr.dragging = true
    if (pr.shift) {
      setBrush({ x0: pr.x, x1: Math.max(0, Math.min(size.w, point.x)) })
    } else {
      propsRef.current.onView(panView(pr.view, pr.x - point.x, size.w), { remember: false, unpin: true })
    }
  }

  const onPointerUp = (e: React.PointerEvent<HTMLCanvasElement>) => {
    const pr = press.current
    press.current = null
    const p = propsRef.current
    const point = at(e)
    if (pr && !pr.dragging) {
      const ev = pickAt(point.x, point.y)
      p.onSelect(ev)
    }
    if (pr?.shift && brush && Math.abs(brush.x1 - brush.x0) >= 4) {
      const view = drawnView.current
      p.onView({ t0: timeAt(Math.min(brush.x0, brush.x1), view, size.w), t1: timeAt(Math.max(brush.x0, brush.x1), view, size.w) },
        { remember: true, unpin: true })
    } else if (pr?.shift && pr.dragging) {
      const view = drawnView.current
      const x0 = Math.min(pr.x, point.x)
      const x1 = Math.max(pr.x, point.x)
      if (x1 - x0 >= 4) p.onView({ t0: timeAt(x0, view, size.w), t1: timeAt(x1, view, size.w) }, { remember: true, unpin: true })
    }
    setBrush(null)
  }

  const onDoubleClick = (e: React.MouseEvent<HTMLCanvasElement>) => {
    const p = propsRef.current
    const { x, y } = at(e)
    const i = laneAt(y)
    if (i >= 0 && p.lanes[i].mode === 'events') return
    p.onView(zoomView(drawnView.current, 0.2, x, size.w, p.limits), { remember: true, unpin: true })
  }

  const modes = new Set(props.lanes.map(l => l.mode))
  const mode = modes.size === 0 ? 'density' : modes.size === 1 ? [...modes][0] : 'mixed'

  return (
    <div ref={stageRef} className="sv-stage" onPointerEnter={() => setOver(true)} onPointerLeave={() => { setOver(false); setHover(null) }}>
      <canvas
        ref={baseRef}
        className="sv-canvas"
        role="img"
        aria-label="Timeline of events per lane"
        data-testid="stream-canvas"
        data-view-from={String(Math.round(props.view.t0))}
        data-view-to={String(Math.round(props.view.t1))}
        data-step={String(props.stepSeconds)}
        data-mode={mode}
        data-lane-height={String(props.laneHeight)}
        data-lanes={String(props.lanes.length)}
        onPointerDown={onPointerDown}
        onPointerMove={onPointerMove}
        onPointerUp={onPointerUp}
        onPointerCancel={() => { press.current = null; setBrush(null) }}
        onDoubleClick={onDoubleClick}
      />
      <canvas ref={overlayRef} className="sv-canvas sv-overlay" aria-hidden="true" />
      <div ref={tipRef} className="sv-tip" role="tooltip" />
    </div>
  )
}
```
- [ ] **Step 5: Write `StreamLanes.tsx`.** `ui/src/components/stream/StreamLanes.tsx`:
```tsx
// Adapted from event-catalog/streamview (server/ui/index.html at 959269664357cc957e9755136abe45b34ce01737),
// Copyright 2026 EventCatalog Ltd, Apache License 2.0 — see ./LICENSE and ./NOTICE.
// Modified for Joxette: React lane gutter; hide button; recorder status and per-lane errors.
import { useEffect, useRef, useState } from 'react'
import type { LaneState } from '../../api/streamTimeline'
import { rate, short } from './streamDraw'

export interface GutterLane {
  key: string
  label: string
  colour: string
  total: number
  spanMs: number
  pinned: boolean
  status: LaneState | null
  error: boolean
  isOther: boolean
  otherValues: number
}

interface StreamLanesProps {
  lanes: GutterLane[]
  laneHeight: number
  scrollTop: number
  onScroll(top: number): void
  palette: string[]
  onColour(lane: string, colour: string | null): void
  onPin(lane: string): void
  onHide(lane: string): void
  onReorder(lane: string, before: string | null): void
  onRetry(): void
}

/** index.html 2459-2517: drag a lane by its label and drop it between two others. */
interface Drag { lane: string; startY: number; dy: number; active: boolean; before: string | null }

export function StreamLanes(props: StreamLanesProps) {
  const scroller = useRef<HTMLDivElement>(null)
  const [menu, setMenu] = useState<{ lane: string; left: number; top: number } | null>(null)
  const [drag, setDrag] = useState<Drag | null>(null)
  const dragRef = useRef<Drag | null>(null)
  dragRef.current = drag

  useEffect(() => {
    if (scroller.current && Math.abs(scroller.current.scrollTop - props.scrollTop) > 1) scroller.current.scrollTop = props.scrollTop
  }, [props.scrollTop])

  // index.html 2311-2319: close the colour menu on an outside click or Esc.
  useEffect(() => {
    if (!menu) return
    const close = (e: Event) => {
      if (e instanceof KeyboardEvent && e.key !== 'Escape') return
      if (e instanceof PointerEvent && (e.target as Element).closest('.sv-colour-menu, .sv-lane-colour')) return
      setMenu(null)
    }
    document.addEventListener('pointerdown', close)
    document.addEventListener('keydown', close, true)
    return () => {
      document.removeEventListener('pointerdown', close)
      document.removeEventListener('keydown', close, true)
    }
  }, [menu])

  useEffect(() => {
    if (!drag) return
    const move = (e: PointerEvent) => {
      const d = dragRef.current
      if (!d) return
      const dy = e.clientY - d.startY
      if (!d.active && Math.abs(dy) < 5) return
      const rows = [...(scroller.current?.querySelectorAll<HTMLElement>('.sv-lane[data-lane]') ?? [])]
        .filter(r => r.dataset.lane !== d.lane)
      const before = rows.find(r => {
        const box = r.getBoundingClientRect()
        return e.clientY < box.top + box.height / 2
      })?.dataset.lane ?? null
      setDrag({ ...d, dy, active: true, before })
    }
    const up = () => {
      const d = dragRef.current
      if (d?.active) props.onReorder(d.lane, d.before)
      setDrag(null)
    }
    const cancel = () => setDrag(null)
    window.addEventListener('pointermove', move)
    window.addEventListener('pointerup', up)
    window.addEventListener('pointercancel', cancel)
    return () => {
      window.removeEventListener('pointermove', move)
      window.removeEventListener('pointerup', up)
      window.removeEventListener('pointercancel', cancel)
    }
  }, [drag !== null, props])   // eslint-disable-line react-hooks/exhaustive-deps

  return (
    <div className={`sv-gutter${drag?.active ? ' reordering' : ''}`}>
      <div className="sv-axis-gap"><span>Lanes</span></div>
      <div ref={scroller} className="sv-lanes-scroll" onScroll={e => props.onScroll(e.currentTarget.scrollTop)}>
        {props.lanes.map(lane => {
          const dragging = drag?.active && drag.lane === lane.key
          const dropBefore = drag?.active && drag.before === lane.key
          return (
            <div
              key={lane.key}
              className={`sv-lane${dragging ? ' dragging' : ''}${dropBefore ? ' drop-before' : ''}`}
              data-lane={lane.isOther ? undefined : lane.key}
              data-testid={`stream-lane-${lane.key}`}
              style={{ height: props.laneHeight, transform: dragging ? `translateY(${drag!.dy}px)` : undefined }}
              onPointerDown={e => {
                if (lane.isOther || e.button !== 0 || (e.target as Element).closest('button')) return
                setDrag({ lane: lane.key, startY: e.clientY, dy: 0, active: false, before: null })
              }}
            >
              {!lane.isOther && (
                <button type="button" className="sv-lane-colour" aria-label={`Choose a colour for ${lane.label}`}
                  onClick={e => {
                    const box = e.currentTarget.getBoundingClientRect()
                    setMenu({ lane: lane.key, left: box.left, top: box.bottom + 6 })
                  }}>
                  <span className="sv-swatch" style={{ background: lane.colour }} />
                </button>
              )}
              {!lane.isOther && (
                <svg className="sv-grip" viewBox="0 0 8 14" fill="currentColor" aria-hidden="true">
                  <circle cx="2" cy="2" r="1.1" /><circle cx="6" cy="2" r="1.1" /><circle cx="2" cy="7" r="1.1" />
                  <circle cx="6" cy="7" r="1.1" /><circle cx="2" cy="12" r="1.1" /><circle cx="6" cy="12" r="1.1" />
                </svg>
              )}
              <div className="sv-lane-text" title={lane.label}>
                <span className="sv-name">{lane.isOther ? `other (${lane.otherValues} values)` : lane.label}</span>
                <span className="sv-rate">
                  {rate(lane.total, lane.spanMs)} · {short(lane.total)}
                  {lane.status && lane.status !== 'recording' && (
                    <span className="sv-badge warn">{lane.status === 'paused' ? 'not recording' : 'removed'}</span>
                  )}
                </span>
              </div>
              {lane.error && (
                <button type="button" className="sv-lane-retry" onClick={props.onRetry} title="Could not load; retry">Retry</button>
              )}
              {!lane.isOther && (
                <span className="sv-lane-actions">
                  <button type="button" className="sv-lane-pin" aria-pressed={lane.pinned}
                    aria-label={`${lane.pinned ? 'Unpin' : 'Pin'} ${lane.label}`} title={lane.pinned ? 'Unpin' : 'Pin to the top'}
                    onClick={() => props.onPin(lane.key)}>
                    <svg width="12" height="12" viewBox="0 0 16 16" fill={lane.pinned ? 'currentColor' : 'none'} stroke="currentColor"
                      strokeWidth="1.4" strokeLinejoin="round" strokeLinecap="round" aria-hidden="true">
                      <path d="M5.5 2h5l-.7 4.2 2.2 2.3v1H4v-1l2.2-2.3z" /><path d="M8 9.5V14" />
                    </svg>
                  </button>
                  <button type="button" className="sv-lane-pin" aria-label={`Hide ${lane.label}`} title="Hide this lane"
                    onClick={() => props.onHide(lane.key)}>
                    <svg width="12" height="12" viewBox="0 0 16 16" fill="none" stroke="currentColor" strokeWidth="1.4"
                      strokeLinecap="round" aria-hidden="true"><path d="M2 8s2.2-4 6-4 6 4 6 4-2.2 4-6 4-6-4-6-4z" /><path d="M3 13L13 3" /></svg>
                  </button>
                </span>
              )}
            </div>
          )
        })}
      </div>
      {menu && (
        <div className="sv-colour-menu" role="dialog" aria-label="Lane colour" style={{ left: menu.left, top: menu.top }}>
          <div className="sv-colour-title">Colour for <b>{menu.lane}</b></div>
          <div className="sv-swatches">
            <button type="button" aria-label="Default" title="Default" className="sv-default"
              onClick={() => { props.onColour(menu.lane, null); setMenu(null) }} />
            {props.palette.map((c, i) => (
              <button key={c + i} type="button" aria-label={`Colour ${i + 1}`} style={{ background: c }}
                onClick={() => { props.onColour(menu.lane, c); setMenu(null) }} />
            ))}
          </div>
        </div>
      )}
    </div>
  )
}
```

- [ ] **Step 6: Write `stream.css`.** `ui/src/components/stream/stream.css`:
```css
/* Adapted from event-catalog/streamview (server/ui/index.html lines 21-360 at 959269664357cc957e9755136abe45b34ce01737),
   Copyright 2026 EventCatalog Ltd, Apache License 2.0 — see ./LICENSE and ./NOTICE.
   Modified for Joxette: Joxette design tokens and fonts instead of streamview's palette and Geist. */

.sv-root { display: flex; flex-direction: column; min-height: 0; height: 100%; background: var(--surface-paper);
  color: var(--ink-primary); font: 0.875rem/1.45 var(--font-body); border: 1px solid var(--rule); border-radius: var(--radius-md); overflow: hidden; }
.sv-root * { box-sizing: border-box; }
.sv-root button { font: 500 0.8125rem/1 var(--font-body); color: var(--ink-secondary); background: var(--surface-paper);
  border: 1px solid var(--rule-strong); border-radius: var(--radius-sm); height: 32px; padding: 0 12px; cursor: pointer;
  transition: background var(--duration-quick), color var(--duration-quick), border-color var(--duration-quick); }
.sv-root button:hover { background: var(--ink-wash); color: var(--ink-primary); }
.sv-root button:focus-visible { outline: 2px solid var(--focus-ring); outline-offset: 2px; }
.sv-root button:disabled { opacity: 0.5; cursor: default; }

/* toolbar (index.html 101-160) */
.sv-toolbar { display: flex; flex-wrap: wrap; align-items: center; gap: 8px 12px; padding: 10px 16px;
  border-bottom: 1px solid var(--rule); background: var(--surface-raised); }
.sv-toolbar label { display: inline-flex; align-items: center; gap: 6px; font-size: 0.75rem; color: var(--ink-tertiary); }
.sv-toolbar select, .sv-toolbar input { height: 32px; padding: 0 8px; border: 1px solid var(--rule-strong); border-radius: var(--radius-sm);
  background: var(--surface-paper); color: var(--ink-primary); font: 0.8125rem var(--font-mono); }
.sv-search { position: relative; flex: 1 1 320px; max-width: 640px; display: flex; flex-wrap: wrap; align-items: center; gap: 5px;
  min-height: 36px; padding: 3px 8px 3px 10px; border: 1px solid var(--rule-strong); border-radius: var(--radius-md); background: var(--surface-paper); }
.sv-search:focus-within { border-color: var(--ink-tertiary); box-shadow: 0 0 0 1px var(--ink-tertiary); }
.sv-search input { flex: 1 1 140px; min-width: 100px; height: 24px; border: 0; outline: 0; background: none; padding: 0; }
.sv-chip { display: inline-flex; align-items: center; height: 22px; padding: 0 2px 0 7px; border: 1px solid var(--accent);
  border-radius: 5px; background: var(--accent-wash); color: var(--ink-primary); font: 0.75rem var(--font-mono); white-space: nowrap; }
.sv-chip.dim { border-style: dashed; }
.sv-chip .k { color: var(--ink-secondary); }
.sv-root .sv-chip button { width: 20px; height: 18px; margin-left: 2px; padding: 0; border: 0; background: none; font-size: 0.6875rem; }
.sv-suggest { position: absolute; top: calc(100% + 6px); left: 0; z-index: 20; width: min(560px, 92vw); max-height: 360px; overflow: auto;
  margin: 0; padding: 6px; list-style: none; background: var(--surface-raised); border: 1px solid var(--rule-strong);
  border-radius: var(--radius-lg); box-shadow: var(--shadow-lg); }
.sv-suggest li { display: flex; align-items: center; gap: 10px; min-height: 34px; padding: 5px 10px; border-radius: var(--radius-sm);
  cursor: pointer; font: 0.8125rem var(--font-mono); }
.sv-suggest li:hover, .sv-suggest li[aria-selected="true"] { background: var(--ink-wash); }
.sv-suggest .hint { margin-left: auto; font: 0.75rem var(--font-body); color: var(--ink-tertiary); font-variant-numeric: tabular-nums; }
.sv-live { display: inline-flex; align-items: center; gap: 8px; }
.sv-error { color: var(--signal-error); font-size: 0.8125rem; }

/* main: gutter + stage + panel (index.html 161-190, 337-360) */
.sv-main { flex: 1; min-height: 0; display: flex; position: relative; }
.sv-gutter { width: 264px; flex: none; border-right: 1px solid var(--rule); display: flex; flex-direction: column; }
.sv-axis-gap { height: 28px; flex: none; border-bottom: 1px solid var(--rule); display: flex; align-items: center; padding: 0 16px;
  color: var(--ink-tertiary); font: 600 0.6875rem var(--font-body); text-transform: uppercase; letter-spacing: 0.06em; }
.sv-lanes-scroll { flex: 1; min-height: 0; overflow-y: auto; scrollbar-width: thin; }
.sv-lane { position: relative; flex: none; display: flex; align-items: center; gap: 10px; padding: 0 12px 0 20px;
  border-bottom: 1px solid var(--rule); overflow: hidden; cursor: grab; background: var(--surface-paper); }
.sv-lane.dragging { z-index: 3; background: var(--surface-raised); box-shadow: 0 0 0 1px var(--rule-strong), var(--shadow-md); }
.sv-lane.drop-before { box-shadow: inset 0 2px 0 var(--accent); }
.sv-gutter.reordering, .sv-gutter.reordering .sv-lane { cursor: grabbing; user-select: none; }
.sv-grip { position: absolute; left: 5px; top: 50%; width: 8px; height: 14px; margin-top: -7px; opacity: 0; color: var(--ink-tertiary);
  transition: opacity var(--duration-quick); pointer-events: none; }
.sv-lane:hover .sv-grip { opacity: 1; }
.sv-lane-text { flex: 1; min-width: 0; display: flex; flex-direction: column; gap: 3px; }
.sv-name { font: 500 0.8125rem/1.2 var(--font-mono); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.sv-rate { font: 0.71875rem/1.2 var(--font-mono); color: var(--ink-tertiary); white-space: nowrap; font-variant-numeric: tabular-nums;
  display: inline-flex; gap: 6px; align-items: center; }
.sv-root .sv-lane-colour { all: unset; cursor: pointer; display: inline-flex; border-radius: var(--radius-sm); }
.sv-lane-colour:focus-visible { outline: 2px solid var(--focus-ring); outline-offset: 2px; }
.sv-swatch { display: inline-block; width: 14px; height: 14px; border-radius: 4px; border: 1px solid var(--rule-strong); }
.sv-lane-actions { display: inline-flex; gap: 2px; opacity: 0; }
.sv-lane:hover .sv-lane-actions, .sv-lane-actions:focus-within, .sv-lane-actions:has([aria-pressed="true"]) { opacity: 1; }
.sv-root .sv-lane-pin { width: 22px; height: 22px; padding: 0; border: 0; display: inline-flex; align-items: center; justify-content: center; }
.sv-root .sv-lane-retry { height: 22px; padding: 0 8px; color: var(--signal-error); border-color: var(--signal-error); }
.sv-badge { display: inline-flex; align-items: center; gap: 4px; border-radius: var(--radius-full); padding: 1px 7px; font: 500 0.6875rem var(--font-body); }
.sv-badge.warn { color: var(--signal-warn-ink); background: color-mix(in srgb, var(--signal-warn) 18%, transparent); }
.sv-colour-menu { position: fixed; z-index: 30; display: flex; flex-direction: column; gap: 10px; padding: 12px; background: var(--surface-raised);
  border: 1px solid var(--rule-strong); border-radius: var(--radius-lg); box-shadow: var(--shadow-lg); }
.sv-colour-title { font-size: 0.75rem; color: var(--ink-secondary); }
.sv-colour-title b { color: var(--ink-primary); font: 500 0.78rem var(--font-mono); }
.sv-swatches { display: flex; flex-wrap: wrap; gap: 8px; max-width: 220px; }
.sv-root .sv-swatches button, .sv-swatches button { width: 24px; height: 24px; padding: 0; border-radius: 50%; border: 1px solid var(--rule-strong); }
.sv-swatches .sv-default { background: linear-gradient(135deg, var(--surface-paper) 45%, var(--ink-tertiary) 45%, var(--ink-tertiary) 55%, var(--surface-paper) 55%); }

.sv-stage { flex: 1; min-width: 0; position: relative; }
.sv-canvas { position: absolute; inset: 0; width: 100%; height: 100%; display: block; cursor: crosshair; touch-action: none; }
.sv-overlay { pointer-events: none; }
.sv-tip { position: absolute; left: 0; top: 0; display: none; z-index: 2; pointer-events: none; background: var(--surface-raised);
  border: 1px solid var(--rule-strong); border-radius: var(--radius-md); padding: 7px 10px; font: 0.71875rem/1.3 var(--font-mono);
  white-space: nowrap; box-shadow: var(--shadow-md); font-variant-numeric: tabular-nums; }
.sv-empty { position: absolute; inset: 28px 0 0; display: flex; flex-direction: column; align-items: center; justify-content: center;
  gap: 8px; color: var(--ink-secondary); font-size: 0.8125rem; pointer-events: none; }

/* side panel (index.html 191-240, 1614-1650) */
.sv-resizer { flex: none; width: 0; position: relative; z-index: 5; outline: 0; }
.sv-resizer::before { content: ""; position: absolute; top: 0; bottom: 0; left: -5px; width: 11px; cursor: col-resize; }
.sv-resizer::after { content: ""; position: absolute; top: 0; bottom: 0; left: 0; width: 2px; background: transparent; pointer-events: none;
  transition: background var(--duration-quick); }
.sv-resizer:hover::after, .sv-resizer.active::after, .sv-resizer:focus-visible::after { background: var(--accent); }
.sv-panel { flex: none; min-height: 0; display: flex; flex-direction: column; border-left: 1px solid var(--rule); background: var(--surface-raised); }
.sv-m-head { display: flex; align-items: flex-start; gap: 12px; padding: 20px 20px 14px; border-bottom: 1px solid var(--rule); }
.sv-m-title { flex: 1; min-width: 0; }
.sv-m-title h2 { margin: 0 0 6px; font: 600 1.0625rem/1.2 var(--font-display); overflow-wrap: anywhere; }
.sv-m-sub { color: var(--ink-secondary); font: 0.78rem var(--font-mono); }
.sv-m-body { flex: 1; min-height: 0; overflow: auto; padding: 0 20px 20px; }
.sv-m-body h3 { font: 600 0.75rem/1 var(--font-body); color: var(--ink-tertiary); text-transform: uppercase; letter-spacing: 0.05em;
  margin: 22px 0 10px; display: flex; align-items: center; justify-content: space-between; gap: 8px; }
.sv-meta { display: grid; grid-template-columns: repeat(auto-fit, minmax(140px, 1fr)); gap: 1px; background: var(--rule);
  border: 1px solid var(--rule); border-radius: var(--radius-md); overflow: hidden; margin-top: 16px; }
.sv-meta div { background: var(--surface-raised); padding: 10px 12px; min-width: 0; }
.sv-meta dt { font-size: 0.75rem; color: var(--ink-tertiary); margin-bottom: 4px; }
.sv-meta dd { margin: 0; font: 0.8125rem var(--font-mono); overflow-wrap: anywhere; font-variant-numeric: tabular-nums; }
.sv-trace { list-style: none; margin: 0; padding: 0; border: 1px solid var(--rule); border-radius: var(--radius-md); overflow: hidden; }
.sv-trace li + li { border-top: 1px solid var(--rule); }
.sv-root .sv-trace button { width: 100%; height: auto; border: 0; border-radius: 0; background: transparent; display: grid;
  grid-template-columns: 14px minmax(0, 1fr) auto auto; align-items: center; gap: 8px; padding: 9px 10px; text-align: left;
  font: 0.8125rem var(--font-mono); color: var(--ink-secondary); font-variant-numeric: tabular-nums; }
.sv-trace .node { width: 8px; height: 8px; border-radius: 50%; border: 1.5px solid var(--ink-tertiary); justify-self: center; }
.sv-root .sv-trace .current { color: var(--ink-primary); background: var(--surface-sunken); }
.sv-trace .current .node { background: var(--accent); border-color: var(--accent); }
.sv-hint { margin: -2px 0 10px; font-size: 0.75rem; color: var(--ink-tertiary); }
.sv-footer { display: flex; flex-wrap: wrap; gap: 4px 20px; justify-content: space-between; align-items: center; min-height: 32px;
  padding: 0 16px; border-top: 1px solid var(--rule); color: var(--ink-tertiary); font-size: 0.75rem; }
.sv-footer kbd { font: 0.6875rem var(--font-mono); color: var(--ink-secondary); border: 1px solid var(--rule-strong); border-radius: 5px;
  padding: 1px 5px; background: var(--surface-raised); }

@media (max-width: 1000px) {
  .sv-resizer { display: none; }
  .sv-panel { position: absolute; top: 0; right: 0; bottom: 0; width: min(440px, 100vw) !important; z-index: 4; box-shadow: var(--shadow-xl); }
}
@media (max-width: 860px) { .sv-gutter { width: 160px; } }
@media (prefers-reduced-motion: reduce) { .sv-root * { transition: none !important; animation: none !important; } }
```

- [ ] **Step 7: Run the tests and the type check.**
Run: `pnpm exec vitest run src/components/stream/streamDraw.test.ts src/components/stream/StreamCanvas.test.tsx && pnpm exec tsc --noEmit`
Expected: PASS. (jsdom returns `null` from `getContext('2d')`, so the component skips drawing and the interaction tests exercise only the pointer logic.)

- [ ] **Step 8: Commit.**
```bash
git add ui/src/components/stream/streamDraw.ts ui/src/components/stream/streamDraw.test.ts \
        ui/src/components/stream/StreamCanvas.tsx ui/src/components/stream/StreamCanvas.test.tsx \
        ui/src/components/stream/StreamLanes.tsx ui/src/components/stream/stream.css
git commit -m "Stream timeline UI: port StreamView's canvas renderer, interactions and lane gutter onto Joxette tokens

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---
### Task 6: `StreamToolbar`, `StreamSidePanel` and `StreamTimeline`

**Files:**
- Create: `ui/src/components/stream/StreamToolbar.tsx`, `ui/src/components/stream/StreamSidePanel.tsx`, `ui/src/components/stream/StreamTimeline.tsx`, `ui/src/components/stream/streamView.ts`
- Modify: `ui/src/components/JsonView.tsx` (optional `onSelect`, token theme)
- Test: `ui/src/components/stream/streamView.test.ts`

**Interfaces:**
- Consumes: Tasks 1–5; `useTimeWindowState`, `resolveWindow`, `setWindow`, `goLive`, `URL_SPAN_BOUNDS`, `ABS_MIN_SPAN_MS`, `ABS_MAX_SPAN_MS` (`ui/src/stores/timeWindow.ts`); `TimeWindowBar` (`{ onLive?: () => void }`); `useElementWidth(ref)`; `topicsApi.list()`, `cassettesApi.getTopicSummary/getEntitySummary`; `tryParseValue`; `JsonView`; `DatasetSummarySelection`.
- Produces:
  - `streamView.ts` (pure, tested): `chipMatches(e: StreamEvent, chip: FilterChip, lanesBy: LaneDimension, colourBy: LaneDimension | null): boolean | null` (null = cannot tell on the client), `isDimmedBy(dims: FilterChip[], lanesBy, colourBy): (e: StreamEvent) => boolean`, `toJsonPath(path: (string | number)[]): string | null`, `chipForJsonSelect(path: (string | number)[], value: unknown): FilterChip | null`, `summarySelectionOf(chips: FilterChip[]): DatasetSummarySelection | null`, `toggleSummaryChip(chips: FilterChip[], dimension: string, value: string | null): FilterChip[]`, `keyAction(key: string, events: StreamEvent[], selected: StreamEvent | null, laneOrder: string[]): StreamEvent | null | 'close' | undefined`, `fitRange(source: StreamSource): Promise<View | null>`
  - `JsonView` props gain `onSelect?: (path: (string | number)[], value: unknown) => void` and `themed?: boolean`.
  - `StreamToolbar(props: StreamToolbarProps)`, `StreamSidePanel(props: StreamSidePanelProps)` (props below).
  - `interface SummaryContext { from: string; to: string; selected: DatasetSummarySelection | null; onSelect: (dimension: string, value: string | null) => void }`
  - `interface StreamTimelineProps { initialSource: StreamSource | null; defaultLanesBy: LaneDimension; summary?: (ctx: SummaryContext) => ReactNode; lockSource?: boolean }`, `export function StreamTimeline(props)`. Test ids: `stream-timeline`, `stream-toolbar`, `stream-side-panel`, `stream-trace-step`, `stream-chip`, `stream-find-result`, `stream-fit`, `stream-back`, `stream-summary`.

- [ ] **Step 1: Write the failing tests.** `ui/src/components/stream/streamView.test.ts`:
```ts
import { describe, expect, it, vi } from 'vitest'
import type { FilterChip, StreamEvent } from '../../api/streamTimeline'
import {
  chipForJsonSelect, chipMatches, fitRange, isDimmedBy, keyAction, summarySelectionOf, toggleSummaryChip, toJsonPath,
} from './streamView'
import { cassettesApi } from '../../api/client'

const e = (lane: string, ms: number, offset: number, extra: Partial<StreamEvent> = {}): StreamEvent => ({
  topic: 'orders', partition: 1, offset, timestamp: new Date(ms).toISOString(), recordedAt: new Date(ms).toISOString(),
  key: 'k1', messageType: 'Created', lane, colour: null, entity: null, preview: '{"status":"PAID","n":{"v":2}}', ...extra,
})

describe('filter chips on the client', () => {
  it.each<[FilterChip, boolean | null]>([
    [{ mode: 'dim', key: 'partition', value: '1' }, true],
    [{ mode: 'dim', key: 'topic', value: 'payments' }, false],
    [{ mode: 'dim', key: 'messageType', value: 'Created' }, true],
    [{ mode: 'dim', key: 'key', value: 'k1' }, true],
    [{ mode: 'dim', key: 'json:$.status', value: 'PAID' }, true],
    [{ mode: 'dim', key: 'json:$.n.v', value: '2' }, true],
    [{ mode: 'dim', key: 'header:x', value: 'y' }, null],
  ])('%o matches → %s', (chip, expected) => {
    expect(chipMatches(e('1', 0, 1), chip, 'partition', null)).toBe(expected)
  })
  it('matches header chips through the lane or colour dimension', () => {
    const ev = e('com.x.Order', 0, 1, { colour: 'eu' })
    expect(chipMatches(ev, { mode: 'dim', key: 'header:__TypeId__', value: 'com.x.Order' }, 'header:__TypeId__', null)).toBe(true)
    expect(chipMatches(ev, { mode: 'dim', key: 'header:region', value: 'eu' }, 'topic', 'header:region')).toBe(true)
  })
  it('dims events that miss any dim chip; unknown matches never dim', () => {
    const dimmed = isDimmedBy([{ mode: 'dim', key: 'messageType', value: 'Paid' }, { mode: 'dim', key: 'header:x', value: 'y' }], 'topic', null)
    expect(dimmed(e('orders', 0, 1))).toBe(true)
    expect(dimmed(e('orders', 0, 1, { messageType: 'Paid' }))).toBe(false)
    expect(isDimmedBy([], 'topic', null)(e('orders', 0, 1))).toBe(false)
  })
})

describe('json values → chips', () => {
  it('builds JSON paths from react-json-view namespaces', () => {
    expect(toJsonPath(['order', 'lines', 0, 'sku'])).toBe('$.order.lines[0].sku')
    expect(toJsonPath(['order', '3'])).toBe('$.order[3]')
    expect(toJsonPath(['bad key'])).toBeNull()
    expect(chipForJsonSelect(['status'], 'PAID')).toEqual({ mode: 'dim', key: 'json:$.status', value: 'PAID' })
    expect(chipForJsonSelect(['n'], 2)).toEqual({ mode: 'dim', key: 'json:$.n', value: '2' })
    expect(chipForJsonSelect(['o'], { a: 1 })).toBeNull()
  })
})

describe('dataset summary ↔ dim chips', () => {
  it('maps the summary selection to one dim chip and back', () => {
    const chips = toggleSummaryChip([], 'sourceTopic', 'orders')
    expect(chips).toEqual([{ mode: 'dim', key: 'topic', value: 'orders' }])
    expect(summarySelectionOf(chips)).toEqual({ dimension: 'sourceTopic', value: 'orders' })
    expect(toggleSummaryChip(chips, 'sourceTopic', 'orders')).toEqual([])
    expect(toggleSummaryChip([], 'messageType', null)).toEqual([{ mode: 'dim', key: 'messageType', value: '(none)' }])
  })
})

describe('keyboard (← → ↑ ↓ Esc)', () => {
  const events = [e('p0', 10, 1), e('p1', 20, 2), e('p0', 30, 3)]
  it('steps across lanes in time order and changes lane', () => {
    expect(keyAction('ArrowRight', events, null, ['p0', 'p1'])).toBe(events[0])
    expect(keyAction('ArrowRight', events, events[0], ['p0', 'p1'])).toBe(events[1])
    expect(keyAction('ArrowLeft', events, events[1], ['p0', 'p1'])).toBe(events[0])
    expect(keyAction('ArrowDown', events, events[0], ['p0', 'p1'])).toBe(events[1])
    expect(keyAction('ArrowUp', events, events[1], ['p0', 'p1'])).toBe(events[0])   // tie: the earlier one
    expect(keyAction('Escape', events, events[1], ['p0', 'p1'])).toBe('close')
    expect(keyAction('x', events, events[1], ['p0', 'p1'])).toBeUndefined()
  })
})

describe('Fit', () => {
  it('spans the union of the topic summaries', async () => {
    vi.spyOn(cassettesApi, 'getTopicSummary')
      .mockResolvedValueOnce({ totalRecords: 1, from: '2026-12-01T00:00:00Z', to: '2026-12-02T00:00:00Z', dimensions: {} })
      .mockResolvedValueOnce({ totalRecords: 1, from: '2026-11-30T00:00:00Z', to: '2026-12-01T12:00:00Z', dimensions: {} })
    const v = await fitRange({ kind: 'topics', topics: ['a', 'b'] })
    expect(v!.t0).toBeLessThan(Date.parse('2026-11-30T00:00:00Z'))
    expect(v!.t1).toBeGreaterThan(Date.parse('2026-12-02T00:00:00Z'))
  })
})
```

- [ ] **Step 2: Run it; it fails.**
Run: `pnpm exec vitest run src/components/stream/streamView.test.ts`
Expected: FAIL — `Failed to resolve import "./streamView"`.

- [ ] **Step 3: Write `streamView.ts`.** `ui/src/components/stream/streamView.ts`:
```ts
import { cassettesApi } from '../../api/client'
import { NONE_LANE, type FilterChip, type LaneDimension, type StreamEvent, type StreamSource } from '../../api/streamTimeline'
import type { DatasetSummarySelection } from '../DatasetSummaryPanel'
import { adjacentLaneEvent, eventKey, nextEvent, type View } from './streamLayout'
import { parseDimension } from './streamUrlState'

function jsonValue(preview: string | null, path: string): string | null | undefined {
  if (!preview) return undefined
  let node: unknown
  try {
    node = JSON.parse(preview)
  } catch {
    return undefined                     // a truncated or non-JSON preview cannot answer
  }
  for (const step of path.slice(1).match(/\.[^.[]+|\[\d+\]/g) ?? []) {
    if (node === null || typeof node !== 'object') return null
    node = step.startsWith('[') ? (node as unknown[])[Number(step.slice(1, -1))] : (node as Record<string, unknown>)[step.slice(1)]
    if (node === undefined) return null
  }
  if (node === null || node === undefined) return null
  return typeof node === 'object' ? JSON.stringify(node) : String(node)
}

/** Does an event match a chip, judged from what the event carries? null when the client cannot tell. */
export function chipMatches(e: StreamEvent, chip: FilterChip, lanesBy: LaneDimension, colourBy: LaneDimension | null): boolean | null {
  const norm = (v: string | null | undefined) => (v === null || v === undefined ? NONE_LANE : v)
  if (chip.key === lanesBy) return e.lane === chip.value
  if (colourBy !== null && chip.key === colourBy) return norm(e.colour) === chip.value
  switch (chip.key) {
    case 'topic': return e.topic === chip.value
    case 'partition': return String(e.partition) === chip.value
    case 'messageType': return norm(e.messageType) === chip.value
    case 'key': return norm(e.key) === chip.value
    default: break
  }
  if (chip.key.startsWith('json:')) {
    const v = jsonValue(e.preview, chip.key.slice(5))
    return v === undefined ? null : norm(v) === chip.value
  }
  return null
}

/** Dim chips highlight: an event is dimmed when it misses any dim chip it can be judged on. */
export function isDimmedBy(dims: FilterChip[], lanesBy: LaneDimension, colourBy: LaneDimension | null): (e: StreamEvent) => boolean {
  const active = dims.filter(c => c.mode === 'dim')
  if (active.length === 0) return () => false
  return e => active.some(c => chipMatches(e, c, lanesBy, colourBy) === false)
}

export function toJsonPath(path: (string | number)[]): string | null {
  let out = '$'
  for (const step of path) {
    if (typeof step === 'number' || /^\d+$/.test(step)) out += `[${step}]`
    else out += `.${step}`
  }
  return parseDimension(`json:${out}`) ? out : null
}

/** Clicking a scalar JSON value in the side panel adds a dim chip for it. */
export function chipForJsonSelect(path: (string | number)[], value: unknown): FilterChip | null {
  if (value !== null && typeof value === 'object') return null
  const p = toJsonPath(path)
  return p ? { mode: 'dim', key: `json:${p}` as FilterChip['key'], value: value === null ? NONE_LANE : String(value) } : null
}

const SUMMARY_KEYS: Record<string, FilterChip['key']> = { partition: 'partition', messageType: 'messageType', sourceTopic: 'topic' }
const SUMMARY_DIMENSIONS: Record<string, string> = { partition: 'partition', messageType: 'messageType', topic: 'sourceTopic' }

export function summarySelectionOf(chips: FilterChip[]): DatasetSummarySelection | null {
  const c = chips.find(x => x.mode === 'dim' && SUMMARY_DIMENSIONS[x.key])
  return c ? { dimension: SUMMARY_DIMENSIONS[c.key], value: c.value === NONE_LANE ? null : c.value } : null
}

/** The dataset summary panel drives one dim chip (the old highlight predicate). */
export function toggleSummaryChip(chips: FilterChip[], dimension: string, value: string | null): FilterChip[] {
  const key = SUMMARY_KEYS[dimension]
  if (!key) return chips
  const v = value ?? NONE_LANE
  const rest = chips.filter(c => !(c.mode === 'dim' && SUMMARY_DIMENSIONS[c.key]))
  const same = chips.some(c => c.mode === 'dim' && c.key === key && c.value === v)
  return same ? rest : [...rest, { mode: 'dim', key, value: v }]
}

/** ← → ↑ ↓ Esc on the loaded events (time-sorted); undefined: not ours. */
export function keyAction(key: string, events: StreamEvent[], selected: StreamEvent | null, laneOrder: string[]):
  StreamEvent | null | 'close' | undefined {
  switch (key) {
    case 'ArrowRight': return nextEvent(events, selected ? eventKey(selected) : null, 1)
    case 'ArrowLeft': return nextEvent(events, selected ? eventKey(selected) : null, -1)
    case 'ArrowDown': return selected ? adjacentLaneEvent(events, selected, laneOrder, 1) : nextEvent(events, null, 1)
    case 'ArrowUp': return selected ? adjacentLaneEvent(events, selected, laneOrder, -1) : nextEvent(events, null, 1)
    case 'Escape': return 'close'
    default: return undefined
  }
}

/** Fit: the whole recorded range of the source, with 2 % room either side (index.html 758-770). */
export async function fitRange(source: StreamSource): Promise<View | null> {
  const summaries = source.kind === 'topics'
    ? await Promise.all(source.topics.map(t => cassettesApi.getTopicSummary(t)))
    : [await cassettesApi.getEntitySummary(source.type, source.id)]
  const froms = summaries.map(s => (s.from ? Date.parse(s.from) : NaN)).filter(Number.isFinite)
  const tos = summaries.map(s => (s.to ? Date.parse(s.to) : NaN)).filter(Number.isFinite)
  if (froms.length === 0 || tos.length === 0) return null
  const first = Math.min(...froms)
  const last = Math.max(...tos)
  const room = Math.max(2000, (last - first) * 0.02)
  return { t0: first - room, t1: last + room }
}
```

- [ ] **Step 4: Give `JsonView` an `onSelect` and a token theme.** Replace `ui/src/components/JsonView.tsx` with:
```tsx
import ReactJson, { type OnSelectProps } from '@microlink/react-json-view'

interface JsonViewProps {
  src: object
  /** Collapse depth — default 2 */
  collapsed?: number | boolean
  /** Called with the path (keys / indices) and value of a clicked entry. */
  onSelect?: (path: (string | number)[], value: unknown) => void
  /** Use the design tokens (follows dark mode) instead of the fixed light theme. */
  themed?: boolean
}

// Custom base16 theme for a light background.
// Slot→role mapping discovered from the source:
//   base00 → background
//   base02 → object borders, datatype badge bg
//   base04 → objectSize count
//   base07 → OBJECT KEYS + braces  ← must be dark on light bg
//   base08 → NaN
//   base09 → STRINGS + ellipsis
//   base0A → null / regexp
//   base0B → floats
//   base0C → ARRAY indices
//   base0D → expand/collapse icons, dates, functions
//   base0E → booleans + collapse icon
//   base0F → INTEGERS + clipboard icon
const JOXETTE_THEME = {
  base00: '#f3f4f6', // background — surface-sunken
  base01: '#e5e7eb', // slightly elevated surface
  base02: '#d1d5db', // borders / badge backgrounds
  base03: '#9ca3af', // muted text — ink-tertiary
  base04: '#6b7280', // objectSize count — ink-secondary
  base05: '#374151', // default text
  base06: '#1f2937', // light foreground
  base07: '#111827', // KEYS + braces — ink-primary (dark, must contrast light bg)
  base08: '#dc2626', // NaN — signal-error
  base09: '#0369a1', // STRINGS — dark blue, readable on light
  base0A: '#6d28d9', // null / regexp — purple
  base0B: '#15803d', // floats — dark green
  base0C: '#6b7280', // array indices — muted ink
  base0D: '#166DF8', // icons, dates, functions — accent
  base0E: '#7c3aed', // booleans — violet
  base0F: '#0f766e', // INTEGERS — dark teal
}

/** The same slots on design tokens, so the viewer follows dark mode (inline styles accept var()). */
const TOKEN_THEME = {
  base00: 'var(--surface-sunken)',
  base01: 'var(--surface-raised)',
  base02: 'var(--rule-strong)',
  base03: 'var(--ink-tertiary)',
  base04: 'var(--ink-secondary)',
  base05: 'var(--ink-secondary)',
  base06: 'var(--ink-primary)',
  base07: 'var(--ink-primary)',
  base08: 'var(--signal-error)',
  base09: 'var(--chart-cat-1)',
  base0A: 'var(--chart-cat-5)',
  base0B: 'var(--chart-cat-2)',
  base0C: 'var(--ink-tertiary)',
  base0D: 'var(--accent)',
  base0E: 'var(--chart-cat-5)',
  base0F: 'var(--chart-cat-9)',
}

export function JsonView({ src, collapsed = 2, onSelect, themed = false }: JsonViewProps) {
  const handleSelect = onSelect
    ? (s: OnSelectProps) => {
        const path = [...(s.namespace ?? []), s.name].filter((p): p is string => typeof p === 'string' && p !== '')
        onSelect(path.map(p => (/^\d+$/.test(p) ? Number(p) : p)), s.value)
      }
    : false
  return (
    <div style={wrap}>
      <ReactJson
        src={src}
        name={null}
        collapsed={collapsed}
        indentWidth={2}
        displayDataTypes={false}
        displayObjectSize={false}
        enableClipboard
        theme={themed ? TOKEN_THEME : JOXETTE_THEME}
        style={{ ...style, background: themed ? 'var(--surface-sunken)' : '#f3f4f6' }}
        onSelect={handleSelect}
      />
    </div>
  )
}

const wrap: React.CSSProperties = {
  borderRadius: 'var(--radius-sm)',
  overflow: 'hidden',
  border: '1px solid var(--rule-strong)',
}

const style: React.CSSProperties = {
  fontFamily: 'var(--font-mono)',
  fontSize: 'var(--type-mono-size)',
  lineHeight: 1.5,
  letterSpacing: 'normal',
  wordSpacing: 'normal',
  fontFeatureSettings: 'normal',
  textRendering: 'auto',
  WebkitFontSmoothing: 'auto',
  padding: '8px 12px',
}
```
(Existing callers pass neither prop and keep the light theme and behaviour.)

- [ ] **Step 5: Write `StreamToolbar.tsx`.** `ui/src/components/stream/StreamToolbar.tsx`:
```tsx
import { useState, type FormEvent } from 'react'
import { useQuery } from '@tanstack/react-query'
import { topicsApi } from '../../api/client'
import type { FilterChip, LaneDimension, StreamEvent, StreamSource } from '../../api/streamTimeline'
import { TimeWindowBar } from '../TimeWindowBar'
import { clock } from './streamDraw'
import { parseDimension, parseFilter, parseSource } from './streamUrlState'
import { eventKey } from './streamLayout'

export interface StreamToolbarProps {
  source: StreamSource | null
  lockSource: boolean
  onSource(s: StreamSource): void
  lanesBy: LaneDimension
  colourBy: LaneDimension | null
  onLanesBy(d: LaneDimension): void
  onColourBy(d: LaneDimension | null): void
  filters: FilterChip[]
  onFilters(f: FilterChip[]): void
  hidden: string[]
  onUnhide(lane: string): void
  onFind(find: string): void
  findResults: StreamEvent[] | null
  findError: string | null
  onPickFind(e: StreamEvent): void
  canBack: boolean
  onBack(): void
  onFit(): void
  onLive(): void
  error: string | null
}

const BASIC: { value: string; label: string }[] = [
  { value: 'topic', label: 'Topic' }, { value: 'partition', label: 'Partition' }, { value: 'messageType', label: 'Message type' },
  { value: 'header:', label: 'Header…' }, { value: 'json:', label: 'JSON path…' },
]

/** A lanes / colour dimension: a select, plus a text box for a header key or JSON path. */
function DimensionPicker({ label, value, optional, onChange }: {
  label: string; value: LaneDimension | null; optional: boolean; onChange(d: LaneDimension | null): void
}) {
  const kind = value === null ? '' : value.startsWith('header:') ? 'header:' : value.startsWith('json:') ? 'json:' : value
  const [arg, setArg] = useState(value && (kind === 'header:' || kind === 'json:') ? value.slice(kind.length) : '')
  const [pending, setPending] = useState<string | null>(null)
  const current = pending ?? kind
  const commit = (k: string, a: string) => {
    if (k === '') return onChange(null)
    const d = parseDimension(k === 'header:' || k === 'json:' ? k + a : k)
    if (d) {
      setPending(null)
      onChange(d)
    }
  }
  return (
    <label>
      {label}
      <select aria-label={label} value={current} onChange={e => {
        const k = e.target.value
        if (k === 'header:' || k === 'json:') setPending(k)
        else commit(k, '')
      }}>
        {optional && <option value="">None</option>}
        {BASIC.map(o => <option key={o.value} value={o.value}>{o.label}</option>)}
      </select>
      {(current === 'header:' || current === 'json:') && (
        <input aria-label={`${label} ${current === 'header:' ? 'header key' : 'JSON path'}`} value={arg}
          placeholder={current === 'header:' ? '__TypeId__' : '$.order.id'} size={14}
          onChange={e => setArg(e.target.value)}
          onBlur={() => commit(current, arg)}
          onKeyDown={e => { if (e.key === 'Enter') commit(current, arg) }} />
      )}
    </label>
  )
}

function SourcePicker({ source, onSource }: { source: StreamSource | null; onSource(s: StreamSource): void }) {
  const topics = useQuery({ queryKey: ['topics'], queryFn: topicsApi.list, staleTime: 30_000 })
  const [open, setOpen] = useState(false)
  const [entity, setEntity] = useState(source?.kind === 'entity' ? `${source.type}:${source.id}` : '')
  const chosen = source?.kind === 'topics' ? source.topics : []
  const toggle = (t: string) => {
    const next = chosen.includes(t) ? chosen.filter(x => x !== t) : [...chosen, t].slice(0, 20)
    if (next.length) onSource({ kind: 'topics', topics: next })
  }
  return (
    <span className="sv-source">
      <button type="button" aria-expanded={open} onClick={() => setOpen(o => !o)} data-testid="stream-source">
        {source?.kind === 'topics' ? `${source.topics.length} topic${source.topics.length === 1 ? '' : 's'}`
          : source?.kind === 'entity' ? `${source.type} / ${source.id}` : 'Choose topics…'}
      </button>
      {open && (
        <ul className="sv-suggest" role="listbox" aria-label="Recorded topics" aria-multiselectable="true">
          {(topics.data ?? []).filter(t => t.mode !== 'entity_only').map(t => (
            <li key={t.topic} role="option" aria-selected={chosen.includes(t.topic)} onClick={() => toggle(t.topic)}>
              <input type="checkbox" readOnly checked={chosen.includes(t.topic)} tabIndex={-1} /> {t.topic}
              {t.paused && <span className="hint">paused</span>}
            </li>
          ))}
          <li className="hint" aria-disabled="true">
            <form onSubmit={(e: FormEvent) => {
              e.preventDefault()
              const s = parseSource(`entity:${entity}`)
              if (s) {
                onSource(s)
                setOpen(false)
              }
            }}>
              <input aria-label="Entity type:id" placeholder="entity type:id" value={entity} onChange={e => setEntity(e.target.value)} />
              <button type="submit">Open entity</button>
            </form>
          </li>
        </ul>
      )}
    </span>
  )
}

export function StreamToolbar(p: StreamToolbarProps) {
  const [chipText, setChipText] = useState('')
  const [chipMode, setChipMode] = useState<'dim' | 'hide'>('dim')
  const [findKind, setFindKind] = useState<'key' | 'entity' | 'json' | 'text'>('key')
  const [findPath, setFindPath] = useState('$.')
  const [findText, setFindText] = useState('')

  const addChip = () => {
    const chip = parseFilter(`${chipMode}:${chipText}`)
    if (!chip) return
    p.onFilters([...p.filters.filter(c => !(c.key === chip.key && c.value === chip.value)), chip])
    setChipText('')
  }
  const find = () => {
    if (!findText) return
    p.onFind(findKind === 'json' ? `json:${findPath}:${findText}` : `${findKind}:${findText}`)
  }

  return (
    <div className="sv-toolbar" data-testid="stream-toolbar">
      {!p.lockSource && <SourcePicker source={p.source} onSource={p.onSource} />}
      <DimensionPicker label="Lanes" value={p.lanesBy} optional={false} onChange={d => d && p.onLanesBy(d)} />
      <DimensionPicker label="Colour" value={p.colourBy} optional onChange={p.onColourBy} />

      <div className="sv-search" role="group" aria-label="Filters">
        {p.filters.map(c => (
          <span key={`${c.mode}:${c.key}:${c.value}`} className={`sv-chip ${c.mode}`} data-testid="stream-chip">
            <span className="k">{c.key}:</span>{c.value}
            <button type="button" aria-label={`Switch ${c.key} to ${c.mode === 'dim' ? 'hide' : 'dim'}`}
              title={c.mode === 'dim' ? 'Dim: other events fade. Click to hide matching events instead.' : 'Hide: matching events are removed. Click to dim instead.'}
              onClick={() => p.onFilters(p.filters.map(x => (x === c ? { ...x, mode: x.mode === 'dim' ? 'hide' : 'dim' } : x)))}>
              {c.mode}
            </button>
            <button type="button" aria-label={`Remove ${c.key}:${c.value}`} onClick={() => p.onFilters(p.filters.filter(x => x !== c))}>×</button>
          </span>
        ))}
        {p.hidden.map(l => (
          <span key={`hidden:${l}`} className="sv-chip dim">
            <span className="k">hidden lane:</span>{l}
            <button type="button" aria-label={`Show lane ${l}`} onClick={() => p.onUnhide(l)}>×</button>
          </span>
        ))}
        <select aria-label="New filter mode" value={chipMode} onChange={e => setChipMode(e.target.value as 'dim' | 'hide')}>
          <option value="dim">dim</option>
          <option value="hide">hide</option>
        </select>
        <input aria-label="Add filter" placeholder="messageType:OrderPaid  ·  json:$.status:PAID" value={chipText}
          onChange={e => setChipText(e.target.value)} onKeyDown={e => { if (e.key === 'Enter') addChip() }} />
      </div>

      <div className="sv-search" role="search" aria-label="Find">
        <select aria-label="Find by" value={findKind} onChange={e => setFindKind(e.target.value as typeof findKind)}>
          <option value="key">key</option>
          <option value="entity">entity ID</option>
          <option value="json">JSON path</option>
          <option value="text">text</option>
        </select>
        {findKind === 'json' && <input aria-label="Find JSON path" value={findPath} size={12} onChange={e => setFindPath(e.target.value)} />}
        <input aria-label="Find" placeholder="Find in this window" value={findText}
          onChange={e => setFindText(e.target.value)} onKeyDown={e => { if (e.key === 'Enter') find() }} />
        {p.findError && <span className="sv-error">{p.findError}</span>}
        {p.findResults && (
          <ul className="sv-suggest" role="listbox" aria-label="Find results">
            {p.findResults.length === 0 && <li aria-disabled="true">No matches in this window</li>}
            {p.findResults.map(e => (
              <li key={eventKey(e)} role="option" aria-selected="false" data-testid="stream-find-result" onClick={() => p.onPickFind(e)}>
                {e.topic}:{e.partition}:{e.offset}<span className="hint">{clock(Date.parse(e.timestamp), 'milli')} · {e.lane}</span>
              </li>
            ))}
          </ul>
        )}
      </div>

      <button type="button" className="sv-back" onClick={p.onBack} disabled={!p.canBack} aria-label="Back to the previous view"
        title="Back to the previous view" data-testid="stream-back">←</button>
      <button type="button" onClick={p.onFit} data-testid="stream-fit" title="Fit the whole recording">Fit</button>
      <TimeWindowBar onLive={p.onLive} />
      {p.error && <span className="sv-error" role="alert">{p.error}</span>}
    </div>
  )
}
```

- [ ] **Step 6: Write `StreamSidePanel.tsx`.** `ui/src/components/stream/StreamSidePanel.tsx`:
```tsx
// Adapted from event-catalog/streamview (server/ui/index.html 1596-1780 at 959269664357cc957e9755136abe45b34ce01737),
// Copyright 2026 EventCatalog Ltd, Apache License 2.0 — see ./LICENSE and ./NOTICE.
// Modified for Joxette: React; Joxette's JsonView; trace from the entity cassette; "filter by this key".
import { useEffect, useRef } from 'react'
import { useQuery } from '@tanstack/react-query'
import { streamTimelineApi, type FilterChip, type StreamEvent, type StreamSource } from '../../api/streamTimeline'
import { tryParseValue } from '../../lib/encoding'
import { JsonView } from '../JsonView'
import { clock, duration } from './streamDraw'
import { eventKey, type TraceStep } from './streamLayout'
import { chipForJsonSelect } from './streamView'

export const PANEL_DEFAULT = 440
export const PANEL_MIN = 320
const PANEL_KEY = 'joxette.stream.panelWidth'

export interface StreamSidePanelProps {
  event: StreamEvent
  source: StreamSource
  trace: TraceStep[]
  traceLoading: boolean
  width: number
  onWidth(width: number): void
  onClose(): void
  onAddChip(chip: FilterChip): void
  onSelect(e: StreamEvent): void
}

/** index.html 1614-1620: keep room for the timeline. */
export function clampPanelWidth(width: number): number {
  const most = Math.max(PANEL_MIN, Math.min(960, window.innerWidth - 420))
  return Math.round(Math.max(PANEL_MIN, Math.min(most, width)))
}

export function storedPanelWidth(): number {
  try {
    const n = Number(localStorage.getItem(PANEL_KEY))
    return n >= PANEL_MIN ? clampPanelWidth(n) : PANEL_DEFAULT
  } catch {
    return PANEL_DEFAULT
  }
}

export function StreamSidePanel(p: StreamSidePanelProps) {
  const handle = useRef<HTMLDivElement>(null)
  const drag = useRef<{ x: number; width: number } | null>(null)
  const value = useQuery({
    queryKey: ['stream', 'value', eventKey(p.event)],
    queryFn: () => streamTimelineApi.eventValue(p.event, p.source),
    staleTime: Infinity,
    retry: 1,
  })
  const parsed = tryParseValue(value.data ?? null)

  // index.html 1622-1650: drag the left edge; arrows step by 24 px; double-click resets.
  useEffect(() => {
    const el = handle.current
    if (!el) return
    const save = (w: number) => {
      try {
        localStorage.setItem(PANEL_KEY, String(w))
      } catch {
        // storage unavailable
      }
    }
    const down = (e: PointerEvent) => {
      if (e.button !== 0) return
      drag.current = { x: e.clientX, width: p.width }
      el.classList.add('active')
      el.setPointerCapture?.(e.pointerId)
      e.preventDefault()
    }
    const move = (e: PointerEvent) => {
      if (drag.current) p.onWidth(clampPanelWidth(drag.current.width + (drag.current.x - e.clientX)))
    }
    const up = () => {
      if (!drag.current) return
      drag.current = null
      el.classList.remove('active')
      save(p.width)
    }
    const key = (e: KeyboardEvent) => {
      const step = e.key === 'ArrowLeft' ? 24 : e.key === 'ArrowRight' ? -24 : 0
      if (step) {
        e.preventDefault()
        e.stopPropagation()
        const w = clampPanelWidth(p.width + step)
        p.onWidth(w)
        save(w)
      }
    }
    const reset = () => {
      p.onWidth(PANEL_DEFAULT)
      save(PANEL_DEFAULT)
    }
    el.addEventListener('pointerdown', down)
    el.addEventListener('pointermove', move)
    el.addEventListener('pointerup', up)
    el.addEventListener('pointercancel', up)
    el.addEventListener('keydown', key)
    el.addEventListener('dblclick', reset)
    return () => {
      el.removeEventListener('pointerdown', down)
      el.removeEventListener('pointermove', move)
      el.removeEventListener('pointerup', up)
      el.removeEventListener('pointercancel', up)
      el.removeEventListener('keydown', key)
      el.removeEventListener('dblclick', reset)
    }
  }, [p])

  const e = p.event
  const t = Date.parse(e.timestamp)
  const place = p.trace.findIndex(s => eventKey(s.event) === eventKey(e))
  const cell = (name: string, v: string | number | null) => (
    <div><dt>{name}</dt><dd>{v === null || v === '' ? <span style={{ color: 'var(--ink-tertiary)' }}>none</span> : v}</dd></div>
  )

  return (
    <>
      <div ref={handle} className="sv-resizer" role="separator" aria-orientation="vertical" aria-label="Resize event panel"
        aria-valuenow={p.width} tabIndex={0} />
      <aside className="sv-panel" style={{ width: p.width }} aria-label="Selected event" data-testid="stream-side-panel">
        <div className="sv-m-head">
          <div className="sv-m-title">
            <h2>{e.messageType ?? e.topic}</h2>
            <div className="sv-m-sub">{e.topic} · p{e.partition} · {e.offset}</div>
          </div>
          <button type="button" aria-label="Close" onClick={p.onClose}>×</button>
        </div>
        <div className="sv-m-body">
          <dl className="sv-meta">
            {cell('Time', clock(t, 'milli'))}
            {cell('Recorded', clock(Date.parse(e.recordedAt), 'milli'))}
            {cell('Key', e.key)}
            {cell('Lane', e.lane)}
            {cell('Colour', e.colour)}
            {cell('Entity', e.entity ? `${e.entity.type} / ${e.entity.id}` : null)}
          </dl>

          {e.entity ? (
            <>
              <h3>
                <span>Trace · {p.traceLoading ? 'loading…' : `${p.trace.length} events`}
                  {p.trace.length > 1 && ` · ${duration(p.trace[p.trace.length - 1].t - p.trace[0].t)}`}</span>
                {place >= 0 && <span style={{ fontFamily: 'var(--font-mono)' }}>{place + 1} / {p.trace.length}</span>}
              </h3>
              <ol className="sv-trace">
                {p.trace.map(step => {
                  const current = eventKey(step.event) === eventKey(e)
                  return (
                    <li key={eventKey(step.event)}>
                      <button type="button" className={current ? 'current' : undefined} aria-current={current || undefined}
                        data-testid="stream-trace-step" onClick={() => p.onSelect(step.event)}>
                        <span className="node" />
                        <span title={step.event.lane}>{step.event.lane}</span>
                        <span>{clock(step.t, 'milli')}</span>
                        <span>+{duration(step.sincePrevMs)}</span>
                      </button>
                    </li>
                  )
                })}
              </ol>
            </>
          ) : (
            <>
              <h3><span>Trace</span></h3>
              <p className="sv-hint" title="This topic has no entity routing, so its events cannot be traced">
                <button type="button" disabled aria-disabled="true" title="This topic has no entity routing">Trace</button>{' '}
                No entity routing for <code>{e.topic}</code>.
              </p>
              {e.key !== null && (
                <button type="button" onClick={() => p.onAddChip({ mode: 'dim', key: 'key', value: e.key! })}>
                  Filter by this key
                </button>
              )}
            </>
          )}

          <h3><span>Value</span></h3>
          <p className="sv-hint">Click a value to add it as a filter chip.</p>
          {value.isLoading && <p className="sv-hint">Loading the event…</p>}
          {value.error && <p className="sv-error">The full value could not be loaded: {(value.error as Error).message}</p>}
          {parsed && typeof parsed.parsed === 'object' && parsed.parsed !== null ? (
            <JsonView src={parsed.parsed as object} collapsed={false} themed
              onSelect={(path, v) => {
                const chip = chipForJsonSelect(path, v)
                if (chip) p.onAddChip(chip)
              }} />
          ) : value.data ? (
            <pre className="sv-meta" style={{ padding: 12, whiteSpace: 'pre-wrap' }}>{parsed?.raw ?? value.data}</pre>
          ) : !value.isLoading && !value.error ? (
            <p className="sv-hint">{e.preview ?? 'No value'}</p>
          ) : null}
        </div>
      </aside>
    </>
  )
}
```

- [ ] **Step 7: Write `StreamTimeline.tsx`.** `ui/src/components/stream/StreamTimeline.tsx`:
```tsx
import { useCallback, useEffect, useMemo, useRef, useState, type ReactNode } from 'react'
import { useQuery } from '@tanstack/react-query'
import './stream.css'
import {
  streamTimelineApi, type FilterChip, type LaneDimension, type StreamEvent, type StreamSource, type StreamQueryParams,
} from '../../api/streamTimeline'
import {
  ABS_MAX_SPAN_MS, ABS_MIN_SPAN_MS, goLive, resolveWindow, setWindow, URL_SPAN_BOUNDS, useTimeWindowState,
} from '../../stores/timeWindow'
import type { DatasetSummarySelection } from '../DatasetSummaryPanel'
import { useElementWidth } from '../../hooks/useElementWidth'
import { useStreamData } from '../../hooks/useStreamData'
import { useStreamUrlState } from '../../hooks/useStreamUrlState'
import { StreamCanvas, type CanvasLane } from './StreamCanvas'
import { StreamLanes, type GutterLane } from './StreamLanes'
import { StreamSidePanel, storedPanelWidth } from './StreamSidePanel'
import { StreamToolbar } from './StreamToolbar'
import { colourIndex, readStreamColors, type StreamColors } from './streamDraw'
import { buildTrace, capLanes, eventKey, eventTime, laneHeight, moveLane, orderLanes, type View } from './streamLayout'
import { selectedRefOf } from './streamUrlState'
import { fitRange, isDimmedBy, keyAction, summarySelectionOf, toggleSummaryChip } from './streamView'

export interface SummaryContext {
  from: string
  to: string
  selected: DatasetSummarySelection | null
  onSelect: (dimension: string, value: string | null) => void
}

export interface StreamTimelineProps {
  initialSource: StreamSource | null
  defaultLanesBy: LaneDimension
  /** The collapsible dataset summary panel, driven by the same window and chips. */
  summary?: (ctx: SummaryContext) => ReactNode
  /** Topic and entity pages fix their source; /timeline lets the user choose. */
  lockSource?: boolean
}

const LIMITS = { minMs: ABS_MIN_SPAN_MS, maxMs: ABS_MAX_SPAN_MS }

function useStreamColors(): StreamColors {
  const [colors, setColors] = useState<StreamColors>(() => readStreamColors())
  useEffect(() => {
    const reread = () => setColors(readStreamColors())
    const mo = new MutationObserver(reread)
    mo.observe(document.documentElement, { attributes: true, attributeFilter: ['class', 'data-theme'] })
    const mq = window.matchMedia?.('(prefers-color-scheme: dark)')
    mq?.addEventListener?.('change', reread)
    return () => {
      mo.disconnect()
      mq?.removeEventListener?.('change', reread)
    }
  }, [])
  return colors
}

export function StreamTimeline({ initialSource, defaultLanesBy, summary, lockSource = false }: StreamTimelineProps) {
  const [url, setUrl] = useStreamUrlState()
  const source = lockSource ? initialSource : url.source ?? initialSource
  const lanesBy = url.lanesBy ?? defaultLanesBy
  const colourBy = url.colourBy
  const colors = useStreamColors()

  // ---- window (shared 3b store) ----------------------------------------------------------
  const win = useTimeWindowState()
  const [nowMs, setNowMs] = useState(() => Date.now())
  useEffect(() => {
    if (!win.live) return
    const id = window.setInterval(() => setNowMs(Date.now()), 1000)
    return () => window.clearInterval(id)
  }, [win.live])
  const resolved = resolveWindow(win, nowMs)
  const view: View = { t0: resolved.from, t1: resolved.to }
  const [history, setHistory] = useState<View[]>([])

  const stageRef = useRef<HTMLDivElement>(null)
  const width = useElementWidth(stageRef)
  const [stageHeight, setStageHeight] = useState(400)
  useEffect(() => {
    const el = stageRef.current
    if (!el) return
    const ro = new ResizeObserver(entries => setStageHeight(Math.round(entries[0].contentRect.height)))
    ro.observe(el)
    return () => ro.disconnect()
  }, [])

  // ---- data -------------------------------------------------------------------------------
  const query: StreamQueryParams | null = useMemo(() => (source ? {
    source, lanesBy, colourBy, hide: url.filters.filter(f => f.mode === 'hide'), pinned: url.pinned,
  } : null), [source, lanesBy, colourBy, url.filters, url.pinned])
  const data = useStreamData({ query, view, live: resolved.live, widthPx: Math.max(1, width), nowMs })

  // ---- lanes --------------------------------------------------------------------------------
  const ordered = orderLanes(data.lanes.map(l => ({ lane: l.lane, total: l.total })),
    { pinned: url.pinned, hidden: url.hidden, order: url.order })
  const { visible, overflow } = capLanes(ordered)
  const byLane = new Map(data.lanes.map(l => [l.lane, l]))
  const laneColour = (lane: string) => url.colours[lane] ?? colors.palette[colourIndex(lane, colors.palette.length)]
  const colourOfValue = useCallback((v: string) => colors.palette[colourIndex(v, colors.palette.length)], [colors])
  const failed = data.failedChunks.length > 0
  const spanMs = view.t1 - view.t0

  const canvasLanes: CanvasLane[] = visible.map(key => {
    const l = byLane.get(key)
    const status = l?.status
    return {
      key, label: key, colour: laneColour(key), mode: l?.mode ?? 'density', buckets: l?.buckets ?? [], events: l?.events ?? [],
      message: failed ? 'some data could not be loaded' : status === 'paused' ? 'not recording' : status === 'removed' ? 'removed' : null,
    }
  })
  const otherBuckets = [...(data.other?.buckets ?? []), ...overflow.flatMap(k => byLane.get(k)?.buckets ?? [])]
  const otherValues = (data.other?.values ?? 0) + overflow.length
  if (otherValues > 0) {
    canvasLanes.push({ key: '__other__', label: `other (${otherValues} values)`, colour: colors.faint, mode: 'density',
      buckets: otherBuckets, events: [], message: null })
  }
  const gutterLanes: GutterLane[] = canvasLanes.map(l => ({
    key: l.key, label: l.label, colour: l.colour, spanMs, pinned: url.pinned.includes(l.key),
    total: l.key === '__other__' ? (data.other?.total ?? 0) + overflow.reduce((n, k) => n + (byLane.get(k)?.total ?? 0), 0) : byLane.get(l.key)?.total ?? 0,
    status: byLane.get(l.key)?.status ?? null, error: failed, isOther: l.key === '__other__', otherValues,
  }))
  const lh = laneHeight(stageHeight, canvasLanes.length, false)
  const [scrollTop, setScrollTop] = useState(0)

  // ---- selection, trace, keyboard -------------------------------------------------------------
  const [selected, setSelected] = useState<StreamEvent | null>(null)
  useEffect(() => {
    if (!url.selected) return setSelected(null)
    const hit = data.events.find(e => eventKey(e) === eventKey(url.selected!))
    if (hit) setSelected(hit)
  }, [url.selected, data.events])

  const select = useCallback((e: StreamEvent | null) => {
    setSelected(e)
    setUrl(s => ({ ...s, selected: e ? selectedRefOf(e) : null }))
    if (e && resolved.live) setWindow(view.t0, view.t1, URL_SPAN_BOUNDS)   // clicking an event unpins (index.html 1857)
  }, [setUrl, resolved.live, view.t0, view.t1])

  const traceQuery = useQuery({
    queryKey: ['stream', 'trace', selected?.entity?.type, selected?.entity?.id, lanesBy, colourBy, Math.floor(view.t0), Math.floor(view.t1)],
    enabled: !!selected?.entity,
    queryFn: async () => {
      const entity = selected!.entity!
      const page = await streamTimelineApi.events({ source: { kind: 'entity', type: entity.type, id: entity.id }, lanesBy, colourBy, hide: [], pinned: [] },
        view.t0 - spanMs, view.t1 + spanMs, { limit: 2000 })
      return buildTrace(page.events)
    },
    staleTime: 60_000,
    retry: false,
  })
  const trace = selected?.entity ? traceQuery.data ?? [] : []

  const remember = useCallback(() => setHistory(h => [...h.slice(-49), view]), [view])
  const showEvent = useCallback((e: StreamEvent) => {
    const t = eventTime(e)
    if (t < view.t0 || t >= view.t1) {
      remember()
      setWindow(t - spanMs / 2, t + spanMs / 2, URL_SPAN_BOUNDS)
    }
    select(e)
  }, [view.t0, view.t1, spanMs, remember, select])

  useEffect(() => {
    const onKey = (ev: KeyboardEvent) => {
      const target = ev.target as HTMLElement | null
      if (target && ['INPUT', 'TEXTAREA', 'SELECT'].includes(target.tagName)) return
      const action = keyAction(ev.key, data.events, selected, visible)
      if (action === undefined) return
      ev.preventDefault()
      if (action === 'close') select(null)
      else if (action) showEvent(action)
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [data.events, selected, visible, select, showEvent])

  // ---- view changes ---------------------------------------------------------------------------
  const onView = useCallback((v: View, how: { remember: boolean; unpin: boolean }) => {
    if (how.remember) remember()
    if (resolved.live && !how.unpin) goLive(v.t1 - v.t0, URL_SPAN_BOUNDS)
    else setWindow(v.t0, v.t1, URL_SPAN_BOUNDS)
  }, [remember, resolved.live])

  const back = () => {
    const previous = history[history.length - 1]
    if (!previous) return
    setHistory(h => h.slice(0, -1))
    setWindow(previous.t0, previous.t1, URL_SPAN_BOUNDS)
  }
  const fit = async () => {
    if (!source) return
    const v = await fitRange(source)
    if (v) {
      remember()
      setWindow(v.t0, v.t1, URL_SPAN_BOUNDS)
    }
  }

  // ---- find --------------------------------------------------------------------------------------
  const [findResults, setFindResults] = useState<StreamEvent[] | null>(null)
  const [findError, setFindError] = useState<string | null>(null)
  const onFind = async (find: string) => {
    if (!query) return
    setFindError(null)
    try {
      const page = await streamTimelineApi.events(query, view.t0, view.t1, { limit: 50, find })
      setFindResults(page.events)
    } catch (e) {
      setFindResults(null)
      setFindError((e as Error).message)
    }
  }

  // ---- chips and summary -----------------------------------------------------------------------
  const setFilters = (filters: FilterChip[]) => setUrl(s => ({ ...s, filters }))
  const isDimmed = useMemo(() => isDimmedBy(url.filters, lanesBy, colourBy), [url.filters, lanesBy, colourBy])
  const [summaryOpen, setSummaryOpen] = useState(true)
  const [panelWidth, setPanelWidth] = useState(storedPanelWidth)

  const empty = source !== null && !data.loading && !data.error && canvasLanes.length === 0

  return (
    <div className="sv-root" data-testid="stream-timeline">
      <StreamToolbar
        source={source} lockSource={lockSource} onSource={s => setUrl(u => ({ ...u, source: s, pinned: [], hidden: [], order: [], selected: null }))}
        lanesBy={lanesBy} colourBy={colourBy}
        onLanesBy={d => setUrl(u => ({ ...u, lanesBy: d, pinned: [], hidden: [], order: [], colours: {} }))}
        onColourBy={d => setUrl(u => ({ ...u, colourBy: d }))}
        filters={url.filters} onFilters={setFilters}
        hidden={url.hidden} onUnhide={l => setUrl(u => ({ ...u, hidden: u.hidden.filter(x => x !== l) }))}
        onFind={find => void onFind(find)} findResults={findResults} findError={findError}
        onPickFind={e => { setFindResults(null); showEvent(e) }}
        canBack={history.length > 0} onBack={back} onFit={() => void fit()} onLive={() => setHistory([])}
        error={data.error && !failed ? data.error.message : data.error && failed && canvasLanes.length === 0 ? data.error.message : null}
      />
      <div className="sv-main">
        <StreamLanes
          lanes={gutterLanes} laneHeight={lh} scrollTop={scrollTop} onScroll={setScrollTop} palette={colors.palette}
          onColour={(lane, c) => setUrl(u => {
            const colours = { ...u.colours }
            if (c) colours[lane] = c
            else delete colours[lane]
            return { ...u, colours }
          })}
          onPin={lane => setUrl(u => ({ ...u, pinned: u.pinned.includes(lane) ? u.pinned.filter(x => x !== lane) : [...u.pinned, lane].slice(0, 50) }))}
          onHide={lane => setUrl(u => ({ ...u, hidden: [...u.hidden, lane] }))}
          onReorder={(lane, before) => setUrl(u => ({ ...u, order: moveLane(visible, lane, before === '__other__' ? null : before) }))}
          onRetry={data.retry}
        />
        <div ref={stageRef} style={{ flex: 1, minWidth: 0, position: 'relative', display: 'flex' }}>
          <StreamCanvas
            lanes={canvasLanes} view={view} live={resolved.live} stepSeconds={data.step} laneHeight={lh} scrollTop={scrollTop}
            limits={LIMITS} compact={false} selectedKey={selected ? eventKey(selected) : null} trace={trace}
            isDimmed={isDimmed} colourOfValue={colourOfValue} onView={onView} onSelect={select}
          />
          {source === null && <div className="sv-empty">Choose one or more recorded topics to begin.</div>}
          {empty && <div className="sv-empty">No events in this range. Zoom out or press Fit.</div>}
        </div>
        {selected && source && (
          <StreamSidePanel
            event={selected} source={source} trace={trace} traceLoading={traceQuery.isLoading}
            width={panelWidth} onWidth={setPanelWidth} onClose={() => select(null)}
            onAddChip={chip => setFilters([...url.filters.filter(c => !(c.key === chip.key && c.value === chip.value)), chip])}
            onSelect={showEvent}
          />
        )}
        {summary && source && (
          <div className="sv-panel" style={{ width: summaryOpen ? 260 : 36 }} data-testid="stream-summary">
            <button type="button" aria-expanded={summaryOpen} aria-label={summaryOpen ? 'Collapse dataset summary' : 'Expand dataset summary'}
              onClick={() => setSummaryOpen(o => !o)}>{summaryOpen ? '›' : '‹'}</button>
            {summaryOpen && summary({
              from: new Date(view.t0).toISOString(), to: new Date(view.t1).toISOString(),
              selected: summarySelectionOf(url.filters),
              onSelect: (dimension, value) => setFilters(toggleSummaryChip(url.filters, dimension, value)),
            })}
          </div>
        )}
      </div>
      <footer className="sv-footer">
        <span>{data.visibleTotal.toLocaleString()} events in view · {data.eventsMode ? 'events' : `density, ${data.step} s buckets`}
          {resolved.live && (data.connected ? ' · live' : ' · reconnecting…')}</span>
        <span className="hints"><kbd>drag</kbd> pan <kbd>shift</kbd> <kbd>drag</kbd> zoom to a range <kbd>scroll</kbd> zoom
          {' '}<kbd>click</kbd> inspect <kbd>←</kbd><kbd>→</kbd> events <kbd>↑</kbd><kbd>↓</kbd> lanes <kbd>Esc</kbd> close</span>
      </footer>
    </div>
  )
}
```

- [ ] **Step 8: Run the tests and the type check.**
Run: `pnpm exec vitest run src/components/stream/ src/components/DatasetSummaryPanel.test.tsx && pnpm exec tsc --noEmit`
Expected: PASS; tsc exits 0.

- [ ] **Step 9: Commit.**
```bash
git add ui/src/components/stream/StreamToolbar.tsx ui/src/components/stream/StreamSidePanel.tsx \
        ui/src/components/stream/StreamTimeline.tsx ui/src/components/stream/streamView.ts \
        ui/src/components/stream/streamView.test.ts ui/src/components/JsonView.tsx
git commit -m "Stream timeline UI: toolbar, side panel with JSON chips and trace, and the composed StreamTimeline

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---
### Task 7: `/timeline` route and nav link; both timeline routes on `StreamTimeline`; delete `CassetteTimeline`

**Files:**
- Create: `ui/src/routes/timeline.tsx`, `ui/src/routes/streamRoutes.test.ts`
- Replace: `ui/src/routes/topics/$topic_.timeline.tsx`, `ui/src/routes/entities/$entityType/$entityId_.timeline.tsx`
- Modify: `ui/src/components/Layout.tsx`, `ui/src/design/tokens.css` (line 156 comment), `ui/src/routeTree.gen.ts` (regenerated)
- Delete: `ui/src/components/CassetteTimeline.tsx`, `ui/src/components/CassetteTimeline.themeColors.test.ts`

**Interfaces:**
- Consumes: `StreamTimeline`, `SummaryContext` (Task 6); `DatasetSummaryPanel` (`kind`, `topic`, `entityType`, `entityId`, `from`, `to`, `selected`, `onSelect`); `Layout`.
- Produces: route `/timeline` (`createFileRoute('/timeline')`), nav link "Timeline" (`data-testid="nav-link-timeline"`, shortcut `g i`, the first free letter that reads as "tImeline"; `g t` is Topics).

- [ ] **Step 1: Write the failing route test.** `ui/src/routes/streamRoutes.test.ts`:
```ts
import { describe, expect, it } from 'vitest'
import topicTimeline from './topics/$topic_.timeline.tsx?raw'
import entityTimeline from './entities/$entityType/$entityId_.timeline.tsx?raw'
import layout from '../components/Layout.tsx?raw'

describe('stream timeline routes', () => {
  it('serves /timeline', async () => {
    const { Route } = await import('./timeline')
    expect(Route.options.component).toBeDefined()
  })
  it('puts both timeline pages on StreamTimeline with their default lanes', () => {
    expect(topicTimeline).toContain('<StreamTimeline')
    expect(topicTimeline).toContain('defaultLanesBy="partition"')
    expect(entityTimeline).toContain('<StreamTimeline')
    expect(entityTimeline).toContain('defaultLanesBy="topic"')
    expect(topicTimeline + entityTimeline).not.toContain('CassetteTimeline')
  })
  it('links /timeline from the nav', () => {
    expect(layout).toContain("{ to: '/timeline',     label: 'Timeline',   shortcut: 'g i' }")
    expect(layout).toContain("sequence: ['G', 'I']")
  })
})
```

- [ ] **Step 2: Run it; it fails.**
Run: `pnpm exec vitest run src/routes/streamRoutes.test.ts`
Expected: FAIL — `Failed to resolve import "./timeline"` and the source assertions fail.

- [ ] **Step 3: Add the `/timeline` route.** `ui/src/routes/timeline.tsx`:
```tsx
import { createFileRoute } from '@tanstack/react-router'
import { Layout } from '../components/Layout'
import { StreamTimeline } from '../components/stream/StreamTimeline'

export const Route = createFileRoute('/timeline')({
  component: StreamPage,
})

/** Many recorded topics on one timeline; the source, lanes, chips and selection live in the URL. */
function StreamPage() {
  return (
    <Layout>
      <div style={{ display: 'flex', flexDirection: 'column', gap: 'var(--space-3)', height: 'calc(100vh - 96px)', minHeight: 0 }}>
        <h1 className="type-h2" style={{ margin: 0 }}>Timeline</h1>
        <div style={{ flex: 1, minHeight: 0, display: 'flex', flexDirection: 'column' }}>
          <StreamTimeline initialSource={null} defaultLanesBy="topic" />
        </div>
      </div>
    </Layout>
  )
}
```

- [ ] **Step 4: Replace the topic timeline page.** `ui/src/routes/topics/$topic_.timeline.tsx`:
```tsx
import { createFileRoute, Link } from '@tanstack/react-router'
import { useMemo } from 'react'
import type { StreamSource } from '../../api/streamTimeline'
import { DatasetSummaryPanel } from '../../components/DatasetSummaryPanel'
import { Layout } from '../../components/Layout'
import { StreamTimeline } from '../../components/stream/StreamTimeline'

export const Route = createFileRoute('/topics/$topic_/timeline')({
  component: TopicTimelinePage,
})

function TopicTimelinePage() {
  const { topic } = Route.useParams()
  const source = useMemo<StreamSource>(() => ({ kind: 'topics', topics: [topic] }), [topic])
  return (
    <Layout>
      <div style={{ display: 'flex', flexDirection: 'column', height: 'calc(100vh - 80px)', minHeight: 0 }}>
        <div style={{ display: 'flex', alignItems: 'center', gap: 10, padding: 'var(--space-3) 0', flexShrink: 0 }}>
          <Link to="/topics/$topic" params={{ topic }} style={{ fontSize: 13, color: 'var(--accent)', textDecoration: 'none' }}>
            ← {topic}
          </Link>
          <span style={{ fontSize: 12, color: 'var(--ink-tertiary)' }}>/</span>
          <span style={{ fontSize: 14, fontWeight: 700, color: 'var(--ink-primary)' }}>Timeline</span>
        </div>
        <div style={{ flex: 1, minHeight: 0, display: 'flex', flexDirection: 'column' }}>
          <StreamTimeline
            initialSource={source}
            defaultLanesBy="partition"
            lockSource
            summary={ctx => (
              <DatasetSummaryPanel kind="topic" topic={topic} from={ctx.from} to={ctx.to}
                selected={ctx.selected} onSelect={ctx.onSelect} />
            )}
          />
        </div>
      </div>
    </Layout>
  )
}
```

- [ ] **Step 5: Replace the entity timeline page.** `ui/src/routes/entities/$entityType/$entityId_.timeline.tsx`:
```tsx
import { createFileRoute, Link } from '@tanstack/react-router'
import { useMemo } from 'react'
import type { StreamSource } from '../../../api/streamTimeline'
import { DatasetSummaryPanel } from '../../../components/DatasetSummaryPanel'
import { Layout } from '../../../components/Layout'
import { StreamTimeline } from '../../../components/stream/StreamTimeline'

export const Route = createFileRoute('/entities/$entityType/$entityId_/timeline')({
  component: EntityTimelinePage,
})

function EntityTimelinePage() {
  const { entityType, entityId } = Route.useParams()
  const source = useMemo<StreamSource>(() => ({ kind: 'entity', type: entityType, id: entityId }), [entityType, entityId])
  return (
    <Layout>
      <div style={{ display: 'flex', flexDirection: 'column', height: 'calc(100vh - 80px)', minHeight: 0 }}>
        <div style={{ display: 'flex', alignItems: 'center', gap: 10, padding: 'var(--space-3) 0', flexShrink: 0 }}>
          <Link to="/entities/$entityType/$entityId" params={{ entityType, entityId }}
            style={{ fontSize: 13, color: 'var(--accent)', textDecoration: 'none' }}>
            ← {entityType} / {entityId}
          </Link>
          <span style={{ fontSize: 12, color: 'var(--ink-tertiary)' }}>/</span>
          <span style={{ fontSize: 14, fontWeight: 700, color: 'var(--ink-primary)' }}>Timeline</span>
        </div>
        <div style={{ flex: 1, minHeight: 0, display: 'flex', flexDirection: 'column' }}>
          <StreamTimeline
            initialSource={source}
            defaultLanesBy="topic"
            lockSource
            summary={ctx => (
              <DatasetSummaryPanel kind="entity" entityType={entityType} entityId={entityId} from={ctx.from} to={ctx.to}
                selected={ctx.selected} onSelect={ctx.onSelect} />
            )}
          />
        </div>
      </div>
    </Layout>
  )
}
```

- [ ] **Step 6: Add the nav link.** In `ui/src/components/Layout.tsx`:
  - after the line `  { to: '/streams',    label: 'Streams',    shortcut: 'g m' },` insert `  { to: '/timeline',     label: 'Timeline',   shortcut: 'g i' },`
  - after the line `    { sequence: ['G', 'M'], callback: () => { void navigate({ to: '/streams' }) } },` insert `    { sequence: ['G', 'I'], callback: () => { void navigate({ to: '/timeline' }) } },`

- [ ] **Step 7: Delete `CassetteTimeline` now that nothing imports it.**
```bash
cd /Users/schrepfler/repos/joxette/ui
grep -rln "CassetteTimeline\|colorForKey\|resolveThemeColors\|TimelineRecord\|GroupByMode" src --include='*.ts' --include='*.tsx' | grep -v 'components/CassetteTimeline' || echo "no importers"
git rm src/components/CassetteTimeline.tsx src/components/CassetteTimeline.themeColors.test.ts
sed -i '' 's|chart categorical palette — CassetteTimeline canvas + legend|chart categorical palette — stream timeline lanes and charts|' src/design/tokens.css
```
Expected: the `grep` prints `no importers` (the two routes were replaced in Steps 4–5; `routeTree.gen.ts` references routes, not components).

- [ ] **Step 8: Regenerate the route tree, run the tests and build.**
Run: `pnpm build && pnpm exec vitest run src/routes/streamRoutes.test.ts src/components src/hooks src/stores src/api && pnpm exec tsc --noEmit`
Expected: build succeeds and `git diff --stat src/routeTree.gen.ts` shows the `/timeline` route added; all Vitest suites PASS; tsc exits 0. `grep -rn "CassetteTimeline" src` prints nothing.

- [ ] **Step 9: Commit.**
```bash
cd /Users/schrepfler/repos/joxette
git add ui/src/routes/timeline.tsx ui/src/routes/streamRoutes.test.ts ui/src/routes/topics/\$topic_.timeline.tsx \
        "ui/src/routes/entities/\$entityType/\$entityId_.timeline.tsx" ui/src/components/Layout.tsx \
        ui/src/design/tokens.css ui/src/routeTree.gen.ts
git status --short ui/src/components/CassetteTimeline.tsx ui/src/components/CassetteTimeline.themeColors.test.ts   # D (staged by git rm)
git commit -m "Stream timeline UI: /stream page and nav link; topic and entity timelines on StreamTimeline; remove CassetteTimeline

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

---
### Task 8: Playwright end-to-end tests (mocked backend) and the manual visual check

**Files:**
- Create: `ui/e2e/stream-timeline.e2e.ts`

**Interfaces:**
- Consumes: the DOM contract from Tasks 5–7 (`stream-canvas` data attributes, `stream-lane-<key>`, `stream-side-panel`, `stream-chip`, `stream-trace-step`, `time-window-live`, `stream-timeline`); `ui/playwright.config.ts` (Vite on **5179**, `reuseExistingServer` locally). All backend calls go to `http://localhost:8080` and are fulfilled by `page.route`, so the live Joxette on 8080 and the dev server on 5173 are never touched.
- Produces: no interfaces.

- [ ] **Step 1: Write the e2e suite.** `ui/e2e/stream-timeline.e2e.ts`:
```ts
import { expect, test, type Page } from '@playwright/test'

const API = 'http://localhost:8080'
const FROM = Date.UTC(2026, 11, 6, 10, 0, 0)
const HOUR = 3_600_000
const RATE = 1                                   // events per second per lane
const AXIS_H = 28

interface Mock { density: URL[]; events: URL[] }

const sse = (body: string) => ({ status: 200, headers: { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache' }, body })

function lanesFor(u: URL): string[] {
  const lanesBy = u.searchParams.get('lanesBy') ?? 'topic'
  const topics = (u.searchParams.get('topics') ?? '').split(',').filter(Boolean)
  const entity = u.searchParams.get('entity')
  if (lanesBy === 'partition') return ['0', '1']
  return entity ? ['orders', 'payments'] : topics
}

function eventFor(lane: string, t: number, lanesBy: string, colourBy: string | null) {
  const topic = lanesBy === 'partition' ? 'orders' : lane
  const partition = lanesBy === 'partition' ? Number(lane) : 0
  const n = Math.floor(t / 1000)
  return {
    topic, partition, offset: n, timestamp: new Date(t).toISOString(), recordedAt: new Date(t + 5).toISOString(),
    key: `k${n % 7}`, messageType: n % 2 ? 'OrderPaid' : 'OrderCreated', lane,
    colour: colourBy ? (n % 2 ? 'OrderPaid' : 'OrderCreated') : null,
    entity: topic === 'orders' || topic === 'payments' ? { type: 'order', id: `o-${n % 3}` } : null,
    preview: `{"order_id":"o-${n % 3}","status":"PAID"}`,
  }
}

async function mockBackend(page: Page): Promise<Mock> {
  const mock: Mock = { density: [], events: [] }
  await page.route(`${API}/**`, route => route.fulfill({ json: [] }))      // registered first, matches last
  await page.route(`${API}/v1/topics`, route => route.fulfill({ json: [
    { topic: 'orders', mode: 'both', paused: false, active: true },
    { topic: 'payments', mode: 'general', paused: false, active: true },
  ] }))
  await page.route(`${API}/v1/timeline/density**`, route => {
    const u = new URL(route.request().url())
    mock.density.push(u)
    const from = Date.parse(u.searchParams.get('from')!)
    const to = Date.parse(u.searchParams.get('to')!)
    const step = Number(u.searchParams.get('step')) * 1000
    const colourBy = u.searchParams.get('colourBy')
    const lanes = lanesFor(u).map(lane => {
      const buckets = []
      for (let t = Math.floor(from / step) * step; t < to; t += step) {
        const count = Math.round((step / 1000) * RATE)
        if (count > 0) buckets.push({ t, count, byColour: colourBy ? { OrderCreated: Math.ceil(count / 2), OrderPaid: Math.floor(count / 2) } : {} })
      }
      return { lane, total: buckets.reduce((n, b) => n + b.count, 0), pinned: false, buckets }
    })
    return route.fulfill({ json: { from: new Date(from).toISOString(), to: new Date(to).toISOString(), stepSeconds: step / 1000,
      lanesBy: u.searchParams.get('lanesBy'), colourBy, lanes, other: null } })
  })
  await page.route(`${API}/v1/timeline/events**`, route => {
    const u = new URL(route.request().url())
    mock.events.push(u)
    const from = Date.parse(u.searchParams.get('from')!)
    const to = Date.parse(u.searchParams.get('to')!)
    const lanesBy = u.searchParams.get('lanesBy') ?? 'topic'
    const colourBy = u.searchParams.get('colourBy')
    const all = []
    for (let t = Math.ceil(from / 1000) * 1000; t < to; t += 1000 / RATE) {
      for (const lane of lanesFor(u)) all.push(eventFor(lane, t, lanesBy, colourBy))
    }
    const find = u.searchParams.get('find')
    const filtered = find ? all.filter(e => find === `key:${e.key}`) : all
    const limit = Number(u.searchParams.get('limit') ?? 2000)
    const start = Number(u.searchParams.get('cursor') ?? 0)
    const page = filtered.slice(start, start + limit)
    const more = start + limit < filtered.length
    return route.fulfill({ json: { events: page, cursor: more ? String(start + limit) : null, hasMore: more } })
  })
  await page.route(`${API}/v1/timeline/follow**`, route => route.fulfill(sse(
    `: ok\n\nevent: lane-status\ndata: ${JSON.stringify({ topic: 'orders', state: 'recording' })}\n\n`
    + `event: lane-status\ndata: ${JSON.stringify({ topic: 'payments', state: 'paused' })}\n\n`)))
  await page.route(`${API}/v1/cassettes/topics/*/summary**`, route => route.fulfill({ json: {
    totalRecords: 100, from: new Date(FROM - 2 * HOUR).toISOString(), to: new Date(FROM + 2 * HOUR).toISOString(),
    dimensions: { partition: [{ value: '0', count: 50 }, { value: '1', count: 50 }] } } }))
  await page.route(`${API}/v1/cassettes/entities/*/*/summary**`, route => route.fulfill({ json: {
    totalRecords: 10, from: new Date(FROM).toISOString(), to: new Date(FROM + HOUR).toISOString(), dimensions: {} } }))
  await page.route(/\/v1\/cassettes\/topics\/(orders|payments)\?/, route => {
    const u = new URL(route.request().url())
    const offset = Number(u.searchParams.get('offset_from'))
    return route.fulfill({ json: { data: [{ topic: 'orders', partition: Number(u.searchParams.get('partition')), offset,
      timestamp: new Date(offset * 1000).toISOString(), recordedAt: new Date(offset * 1000).toISOString(), key: 'k1',
      value: '{"order_id":"o-1","status":"PAID","amount":99.5}', headers: [], messageType: 'OrderPaid' }], hasMore: false } })
  })
  return mock
}

const windowQuery = (from: number, to: number) => `from=${new Date(from).toISOString()}&to=${new Date(to).toISOString()}`

async function canvasInfo(page: Page) {
  const c = page.getByTestId('stream-canvas')
  const box = (await c.boundingBox())!
  const attr = async (n: string) => Number(await c.getAttribute(`data-${n}`))
  return { c, box, from: await attr('view-from'), to: await attr('view-to'), laneHeight: await attr('lane-height'), mode: await c.getAttribute('data-mode') }
}

/** Clicks the marker of the event at time `t` in lane `index`. */
async function clickEvent(page: Page, t: number, index: number) {
  const { box, from, to, laneHeight } = await canvasInfo(page)
  const x = box.x + ((t - from) / (to - from)) * box.width
  const y = box.y + AXIS_H + index * laneHeight + laneHeight / 2
  await page.mouse.click(x, y)
}

test('zooming in switches lanes from density to events', async ({ page }) => {
  await mockBackend(page)
  await page.goto(`/stream?${windowQuery(FROM, FROM + HOUR)}&src=${encodeURIComponent('topics:orders,payments')}`)
  const { c, box } = await canvasInfo(page)
  await expect(c).toHaveAttribute('data-mode', 'density')
  await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2)
  for (let i = 0; i < 4; i++) await page.mouse.wheel(0, -500)
  await expect.poll(async () => c.getAttribute('data-mode')).toBe('events')
})

test('panning loads the adjacent chunk', async ({ page }) => {
  const mock = await mockBackend(page)
  await page.goto(`/stream?${windowQuery(FROM, FROM + HOUR)}&src=${encodeURIComponent('topics:orders,payments')}`)
  const { box } = await canvasInfo(page)
  await expect.poll(() => mock.density.length).toBeGreaterThan(0)
  const before = new Set(mock.density.map(u => u.searchParams.get('from')))
  await page.mouse.move(box.x + 100, box.y + 100)
  await page.mouse.down()
  await page.mouse.move(box.x + box.width - 50, box.y + 100, { steps: 10 })   // drag right: view moves earlier
  await page.mouse.up()
  await expect.poll(() => mock.density.some(u => !before.has(u.searchParams.get('from')))).toBe(true)
  await expect(page).toHaveURL(/from=/)
})

test('Live re-pins the window after scrolling back', async ({ page }) => {
  await mockBackend(page)
  await page.goto(`/stream?src=${encodeURIComponent('topics:orders,payments')}`)
  await expect(page).not.toHaveURL(/from=/)
  const { box } = await canvasInfo(page)
  await page.mouse.move(box.x + 300, box.y + 100)
  await page.mouse.down()
  await page.mouse.move(box.x + 600, box.y + 100, { steps: 5 })
  await page.mouse.up()
  await expect(page).toHaveURL(/from=/)
  await page.getByTestId('time-window-live').click()
  await expect(page).not.toHaveURL(/from=/)
})

test('a click opens the side panel, a JSON value adds a chip, and the trace spans lanes', async ({ page }) => {
  await mockBackend(page)
  await page.goto(`/stream?${windowQuery(FROM, FROM + 10_000)}&src=${encodeURIComponent('topics:orders,payments')}`)
  await expect(page.getByTestId('stream-canvas')).toHaveAttribute('data-mode', 'events')
  await clickEvent(page, FROM + 4000, 0)
  const panel = page.getByTestId('stream-side-panel')
  await expect(panel).toBeVisible()
  await expect(page).toHaveURL(/sel=orders%3A0%3A/)
  await panel.getByText('"PAID"').click()
  await expect(page.getByTestId('stream-chip').filter({ hasText: 'json:$.status' })).toContainText('PAID')
  const steps = panel.getByTestId('stream-trace-step')
  await expect.poll(() => steps.count()).toBeGreaterThan(1)
  await expect(steps.filter({ hasText: 'orders' }).first()).toBeVisible()
  await expect(steps.filter({ hasText: 'payments' }).first()).toBeVisible()
})

test('a copied URL reopens the same view', async ({ page, context }) => {
  await mockBackend(page)
  await page.goto(`/stream?${windowQuery(FROM, FROM + 10_000)}&src=${encodeURIComponent('topics:orders,payments')}`)
  await page.getByLabel('Add filter').fill('messageType:OrderPaid')
  await page.getByLabel('Add filter').press('Enter')
  await clickEvent(page, FROM + 3000, 1)
  await expect(page.getByTestId('stream-side-panel')).toBeVisible()
  const url = page.url()
  const title = await page.getByTestId('stream-side-panel').locator('h2').textContent()

  const other = await context.newPage()
  await mockBackend(other)
  await other.goto(url)
  await expect(other.getByTestId('stream-chip').filter({ hasText: 'messageType' })).toContainText('OrderPaid')
  await expect(other.getByTestId('stream-side-panel').locator('h2')).toHaveText(title!)
  const a = await canvasInfo(page)
  const b = await canvasInfo(other)
  expect([b.from, b.to]).toEqual([a.from, a.to])
})

test('the topic and entity timeline pages render the new component', async ({ page }) => {
  await mockBackend(page)
  await page.goto(`/topics/orders/timeline?${windowQuery(FROM, FROM + HOUR)}`)
  await expect(page.getByTestId('stream-timeline')).toBeVisible()
  await expect(page.getByTestId('stream-lane-0')).toBeVisible()          // lanesBy=partition
  await expect(page.getByTestId('stream-lane-1')).toBeVisible()
  await expect(page.getByTestId('stream-summary')).toBeVisible()

  await page.goto(`/entities/order/o-1/timeline?${windowQuery(FROM, FROM + HOUR)}`)
  await expect(page.getByTestId('stream-timeline')).toBeVisible()
  await expect(page.getByTestId('stream-lane-orders')).toBeVisible()     // lanesBy=topic
  await expect(page.getByTestId('stream-lane-payments')).toBeVisible()
})
```

- [ ] **Step 2: Run the suite.**
Run (from `ui/`): `pnpm exec playwright test e2e/stream-timeline.e2e.ts`
Expected: 6 passed. Playwright starts its own Vite on 5179 (`reuseExistingServer` reuses only a server already on 5179). If a test fails, open the trace (`pnpm exec playwright show-trace test-results/<dir>/trace.zip`), fix the component, not the test, unless the test contradicts the Global Constraints. Do not commit `ui/test-results` or `ui/playwright-report`.

- [ ] **Step 3: Run every UI check.**
Run: `pnpm exec vitest run && pnpm exec tsc --noEmit && pnpm build && pnpm exec playwright test`
Expected: all green, including the existing `telemetry-metrics.e2e.ts`.

- [ ] **Step 4: Commit the e2e suite.**
```bash
cd /Users/schrepfler/repos/joxette
git add ui/e2e/stream-timeline.e2e.ts
git status --short ui | grep -E 'test-results|playwright-report|package-lock' && echo "STOP: do not commit these" || true
git commit -m "Stream timeline UI: Playwright coverage with a mocked backend

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
Claude-Session: https://claude.ai/code/session_01PykTRTyj47FBFHYSrD7XF4"
```

- [ ] **Step 5: Manual visual check on the running stack (light and dark).**
The live Joxette on 8080 runs whatever build the user started; do not restart, stop or reconfigure it, and do not open `joxette-service/data/joxette.ducklake`. Ask the user to restart their Joxette from this branch (backend plan merged) when convenient, then:
1. Start a separate UI on 5179: `cd ui && pnpm exec vite --port 5179 --strictPort` (run it in the background; the dev server on 5173 is left alone).
2. Open `http://localhost:5179/topics/feed.betgenius.fixture.v1/timeline` (about 428 k recorded rows).
3. Check, in light mode and then in dark mode (Settings → theme, or `document.documentElement.dataset.theme = 'dark'`):
   - lanes per partition with density strips; the `max N/s` label is legible; tokens (not StreamView's black) colour the background, grid and text;
   - set Lanes = Header `__TypeId__`, Colour = Partition: strips stack by colour share and the gutter shows `other (N values)` only when there are more than 50 values;
   - zoom in (wheel) until lanes switch to markers; hover shows the tooltip; click opens the side panel; click a JSON value adds a dim chip and other events fade;
   - press ← → ↑ ↓ and Esc;
   - Fit spans the recording; Back returns; Live re-pins and new events arrive (the follow connection shows "· live" in the footer);
   - open `/timeline`, choose two topics, copy the URL into a new tab: same view;
   - open an entity timeline from `/entities`: lanes per topic and a trace across lanes for a selected event.
4. Take screenshots of the topic timeline in both themes and attach them to the PR description; report anything that looks unlike StreamView's layout (spacing, lane header, tooltip, side panel) as a follow-up rather than silently changing the spec.
5. Stop the 5179 Vite server.

---

## Spec coverage

| Spec item | Task |
|---|---|
| Port StreamView's canvas renderer, interactions and visual design to TypeScript React modules; no Rust/WASM | 2 (engine logic), 5 (renderer, CSS), 6 |
| Licence: StreamView `LICENSE` and `NOTICE` in `ui/src/components/stream/`; origin + "modified" header per ported file; no fonts or logos | 1, header in 2/5/6, Global Constraints |
| Density zoomed out from server buckets, events zoomed in, in chunks | 4 (`useStreamData`), 2 (`streamChunks`, `chooseStreamStep`) |
| `lanesBy` (`topic`, `partition`, `messageType`, `header:<k>`, `json:<path>`) replacing "Group by" | 1 (types), 3 (URL), 6 (`DimensionPicker`) |
| `colourBy` optional, replacing "And by"; no failure/changed-payload flags | 5 (`drawLaneDensity` stacks by colour share; markers coloured), 6 |
| Trace: clicking an entity event loads the entity cassette, highlights and joins its events across lanes | 6 (`traceQuery`, side panel), 5 (`drawTrace`, `drawSelection`), 8 |
| Live from recordings via the multiplexed follow SSE | 4 (`useStreamFollow`, `useStreamData`) |
| `StreamCanvas`: lane headers, density cells stacked by colour share, markers, trace line, crosshair, tooltip; colours via `getComputedStyle`; dark mode | 5 |
| `streamLayout`: lane order (pinned, count; user order in URL), time↔x, marker placement, density/events switch per lane and chunk | 2 |
| `useStreamData`: density or events by zoom; chunks keyed `(query, step, chunkStart)`, never raw now while live; follow merged into the newest chunk; reconnect gap refetch; recovery refetch | 4 |
| `streamUrlState`: source, lanesBy, colourBy, filters, pinned/hidden/order, lane colours, selected event; window in `from`/`to` | 3 |
| `StreamToolbar`: source picker, lanes/colour pickers (header and JSON inputs), chips (dim/hide), Find, time range, Fit, Back; `TimeWindowBar` Live | 6 |
| `StreamSidePanel`: resizable, `JsonView`, values add chips, trace steps with time between them and links | 6 (`JsonView` `onSelect`) |
| `StreamTimeline` props `initialSource`, `defaultLanesBy`, summary slot | 6 |
| `/timeline` route + nav | 7 |
| `/topics/$topic/timeline` → single-topic source, `lanesBy=partition`; `/entities/$type/$id/timeline` → entity source, `lanesBy=topic` | 7 |
| `CassetteTimeline.tsx` and its tests deleted once unused | 7 |
| Density vs events: ≤ 2,000 visible events → markers; lanes switch independently | 2 (`wantsEvents`, `laneMode`), 4 |
| Live: one follow connection; append to newest chunk; client-side density increment; scrolling back unpins; Live re-pins | 4, 5 (unpin on pan), 6, 8 |
| Navigation: drag pan, wheel/pinch zoom around the cursor, time-range picker, Fit, Back | 5, 6 (`TimeWindowBar` presets, `fitRange`, history) |
| Keyboard ← → ↑ ↓ Esc | 2 (`nextEvent`, `adjacentLaneEvent`), 6 (`keyAction`) |
| Lane headers: value, count, colour swatch; pin, hide, drag reorder; cap 50 + "other (N values)" | 2 (`orderLanes`, `capLanes`, `moveLane`), 5 (`StreamLanes`), 6 |
| Filter chips `key:value` dim/hide; JSON click adds a chip | 3, 6 (`chipMatches`, `chipForJsonSelect`) |
| Find by key, entity ID, JSON-path value, full text; results listed; click jumps and selects | 6 (toolbar + `events?find=`), backend plan Task 3 |
| Trace disabled with a tooltip without entity routing; "filter by this key" offered | 6 (`StreamSidePanel`) |
| Dataset summary: collapsible right panel with `DatasetSummaryPanel`, same window and filters | 6 (`summary` slot, `toggleSummaryChip`), 7 |
| Carried over: partition colouring, topic colouring, Group by / And by, JSON panel, ← → stepping, pan/zoom/Fit, progressive loading, density charts → strips, highlight → dim chips, summary panel | 2–7 |
| Failure: 503 → inline lane error with Retry, other lanes keep working, refetch on recovery | 1 (`StreamUnavailableError`, status store), 4 (`failedChunks`, recovery), 5 (`StreamLanes` Retry, lane message) |
| Failure: unknown topic / entity → 404 / 400 shown in the toolbar | 1 (`getJson`), 6 (`error` prop) |
| Failure: recorder paused/removed → lane "not recording", history stays | 4 (`laneStatus`), 5, 6 |
| Failure: slow follow client closed → reconnect and fill the gap | 4 (`useStreamFollow` backoff, `refetchGap`) |
| Failure: many lane values → top 50 + other; pinned always included | 2, 6 (server folding in the backend plan) |
| Testing: Vitest for `streamLayout`, `streamUrlState`, chunk keys (no raw now), filter chips, keyboard, trace | 2, 3, 4, 6 |
| Testing: Playwright — density→events zoom, pan loads adjacent chunk, Live re-pin, click opens panel, value adds chip, trace across lanes, copied URL reopens, both routes render | 8 |
| Testing: manual visual check on `feed.betgenius.fixture.v1`, light and dark | 8 Step 5 |
